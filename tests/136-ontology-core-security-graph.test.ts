import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import type { z } from 'zod';
import { Conflict, NotFound, PermissionDenied } from '../packages/core/identity.js';
import { scenarioInterface, scenarioObjectType } from '../packages/ontology/scenario-definition.js';
import type { ontologySchema } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { initializeAccounts } from '../packages/runtime/accounts.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { initializeAutomation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { EditHistory } from '../packages/runtime/edit-history.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { Metadata, type PublishedOntology } from '../packages/runtime/metadata.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects, querySchema } from '../packages/runtime/objects.js';
import { Organizations, SHARED_PUBLIC_SCOPE } from '../packages/runtime/organizations.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios } from '../packages/runtime/scenarios.js';

type OntologyInput = z.input<typeof ontologySchema>;

let managedContainer: string | undefined;
let pgUrl = process.env.EIGOS_TEST_DATABASE_URL ?? '';

before(async () => {
  if (!pgUrl) {
    managedContainer = 'eigos-test-' + randomUUID();
    execFileSync(
      'docker',
      [
        'run',
        '--detach',
        '--rm',
        '--name',
        managedContainer,
        '--publish',
        '127.0.0.1::5432',
        '--env',
        'POSTGRES_PASSWORD=synthetic-only',
        'postgres:17',
      ],
      { stdio: 'ignore' },
    );
    const address = execFileSync('docker', ['port', managedContainer, '5432/tcp'], { encoding: 'utf8' }).trim();
    pgUrl = `postgres://postgres:synthetic-only@${address}/postgres`;
    process.env.EIGOS_TEST_DATABASE_URL = pgUrl;
  }
  const endpoint = new URL(pgUrl);
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.equal(endpoint.password, 'synthetic-only');
  const deadline = Date.now() + 60_000;
  for (;;) {
    const client = new pg.Client({ connectionString: pgUrl, connectionTimeoutMillis: 1000 });
    client.on('error', () => {});
    try {
      await client.connect();
      await client.end();
      break;
    } catch (error) {
      await client.end().catch(() => {});
      if (Date.now() >= deadline) throw error;
      await delay(100);
    }
  }
});

after(async () => {
  if (managedContainer) {
    execFileSync('docker', ['stop', managedContainer], { stdio: 'ignore' });
  }
});

const emptyBindings = {
  describe: () => ({ functions: {}, sources: {} }),
};

async function createEnv(doc: OntologyInput, opts?: { rls?: boolean; extraDocs?: OntologyInput[] }) {
  const schema = 'eigos_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const adminDb = new Database(pgUrl, schema);
  await adminDb.initialize();
  await initializeAccounts(adminDb);
  await initializeActionUndo(adminDb);
  await initializeEffects(adminDb);
  await initializeAutomation(adminDb);
  const metadata = new Metadata(adminDb);
  const publisherPrincipal = { owner: 'publisher', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] };
  await setGrants(adminDb, publisherPrincipal.owner, [
    { resource: doc.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'view_definition' },
    ...(opts?.extraDocs ?? []).flatMap(extra => [
      { resource: extra.id, permission: 'manage_definition' as const },
      { resource: extra.id, permission: 'view_definition' as const },
    ]),
  ]);
  const publisherAccess = await Access.load(adminDb, publisherPrincipal);
  const model = await metadata.publish(doc, emptyBindings, publisherAccess);
  const extraModels: PublishedOntology[] = [];
  for (const extra of opts?.extraDocs ?? []) {
    extraModels.push(await metadata.publish(extra, emptyBindings, publisherAccess));
  }

  let db = adminDb;
  let rlsRole: string | undefined;
  if (opts?.rls) {
    rlsRole = `app_${schema}`;
    const rolePassword = 'synthetic-only';
    await installOwnerIsolation(adminDb);
    await adminDb.query(`
      CREATE ROLE "${rlsRole}" LOGIN PASSWORD '${rolePassword}' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
    `);
    const appUrl = new URL(pgUrl);
    appUrl.username = rlsRole;
    appUrl.password = rolePassword;
    db = new Database(appUrl.toString(), schema, undefined, undefined, true);
  }

  const organizations = new Organizations(db);
  const runtime = assembleRuntime(db, [], new Map());
  const { functions, actions } = runtime;
  const scenarios = new Scenarios(db);
  const objectSets = new ObjectSets(db);
  const editHistory = new EditHistory(db);

  const close = async () => {
    if (db !== adminDb) await db.close();
    await adminDb.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    if (rlsRole) await adminDb.query(`DROP ROLE IF EXISTS ${rlsRole}`).catch(() => {});
    await adminDb.close();
  };

  return {
    schema,
    adminDb,
    db,
    metadata,
    model,
    extraModels,
    organizations,
    functions,
    actions,
    scenarios,
    objectSets,
    editHistory,
    publisherAccess,
    close,
  };
}

const classificationSchema = {
  type: 'object',
  properties: {
    sensitivity: { type: 'string', enum: ['PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'] },
    compartments: { type: 'array', items: { type: 'string' } },
  },
  required: ['sensitivity'],
  additionalProperties: false,
} as const;

test('1. P0 #1 Unified CBAC compartments (no modelClearance) + nullable classificationProperty + non-array markings + shared-property security inheritance', async () => {
  const doc: OntologyInput = {
    id: 'CbacCore',
    version: '1.0.0',
    sharedProperties: [
      {
        apiName: 'SecretNote',
        description: 'Shared secret note property',
        schema: { type: 'string' },
        required: false,
      },
      {
        apiName: 'FinCompartmentNote',
        description: 'Shared compartment-classified property',
        schema: { type: 'string' },
        required: false,
        classification: { sensitivity: 'CONFIDENTIAL', compartments: ['FIN'] },
      },
    ],
    objectTypes: [
      {
        apiName: 'CaseFile',
        displayName: 'Case File',
        description: 'Case file with nullable classificationProperty, markings, and shared properties',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'cls',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          cls: {
            description: 'Nullable row classification',
            schema: { anyOf: [classificationSchema, { type: 'null' }] },
            required: false,
          },
          markings: {
            description: 'Row markings array',
            schema: { type: 'array', items: { type: 'string' } },
            required: false,
          },
          secret: { sharedProperty: 'SecretNote', description: 'Shared secret', schema: { type: 'string' }, required: false },
          finNote: { sharedProperty: 'FinCompartmentNote', description: 'Shared FIN note', schema: { type: 'string' }, required: false },
        },
        interfaces: { ClassifiedSummary: { properties: { title: 'title' }, links: {}, actions: {} } },
      },
      {
        apiName: 'TopSecretVault',
        displayName: 'Top Secret Vault',
        description: 'ObjectType classified with EXEC compartment',
        primaryKey: 'id',
        titleProperty: 'name',
        classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] },
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [
      {
        apiName: 'ClassifiedSummary',
        description: 'Interface gated by LEGAL compartment',
        classification: { sensitivity: 'CONFIDENTIAL', compartments: ['LEGAL'] },
        properties: {
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'CaseLinks',
        description: 'Compartment-gated link type with compartment-gated property',
        classification: { sensitivity: 'CONFIDENTIAL', compartments: ['OPS'] },
        from: { type: 'CaseFile', name: 'related', cardinality: 'many' },
        to: { type: 'CaseFile', name: 'backlinks', cardinality: 'many' },
        properties: {
          tag: { description: 'Public tag', schema: { type: 'string' }, required: false },
          execMemo: {
            description: 'EXEC-only link memo',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] },
          },
        },
      },
    ],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };

  // Second ontology with Ontology-level compartment classification.
  const gatedDoc: OntologyInput = {
    id: 'GatedOntology',
    version: '1.0.0',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['EYES_ONLY'] },
    objectTypes: [
      {
        apiName: 'Brief',
        displayName: 'Brief',
        description: 'Brief inside compartment-gated ontology',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      scenarioObjectType,
    ],
    interfaceTypes: [scenarioInterface],
    linkTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };

  const env = await createEnv(doc, { extraDocs: [gatedDoc] });
  try {
    const gatedModel = env.extraModels[0]!;
    await setGrants(env.adminDb, 'alice', [
      ...businessGrants(env.model, true),
      ...businessGrants(gatedModel, true),
    ]);
    await setGrants(env.adminDb, 'bob', [
      ...businessGrants(env.model, true),
      ...businessGrants(gatedModel, true),
    ]);

    // Configure markingsProperty on CaseFile and shared-property policy on SecretNote (P2 #13).
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.object_policies(ontology, type, policy) VALUES ($1, 'CaseFile', $2::jsonb)`,
      [env.model.document.id, JSON.stringify({ markingsProperty: 'markings' })],
    );
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.property_security(ontology, type, property) VALUES ($1, 'sharedProperty', 'SecretNote')`,
      [env.model.document.id],
    );
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.resource_grants(subject, resource, permission) VALUES ('alice', $1, 'view_property')`,
      [`${env.model.document.id}/sharedProperty/SecretNote`],
    );
    // Grant alice all compartment markings; bob gets ZERO markings!
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.security_memberships(subject, kind, name) VALUES
         ('alice', 'marking', 'FIN'),
         ('alice', 'marking', 'EXEC'),
         ('alice', 'marking', 'LEGAL'),
         ('alice', 'marking', 'OPS'),
         ('alice', 'marking', 'EYES_ONLY')`,
    );

    const aliceAccess = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
    const bobAccess = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
    const aliceGraph = new Objects(env.db, env.model, aliceAccess);
    const bobGraph = new Objects(env.db, env.model, bobAccess);

    // 1A. Nullable `classificationProperty: null` does NOT crash rowClassification or rowModelSql!
    await aliceGraph.create({ type: 'CaseFile', id: 'case-null-cls' }, {
      id: 'case-null-cls',
      title: 'Null Classification Case',
      cls: null,
      markings: [],
      secret: 'top-secret-shared-value',
      finNote: 'Q4 revenue $9M',
    });
    await aliceGraph.create({ type: 'CaseFile', id: 'case-fin' }, {
      id: 'case-fin',
      title: 'FIN Compartment Case',
      cls: { sensitivity: 'CONFIDENTIAL', compartments: ['FIN'] },
      markings: [],
      secret: 'fin-secret',
      finNote: 'M&A price',
    });
    // Non-array JSONB in `markings` must NOT crash PG `<@` operator in `rowSql`!
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.objects(projection, owner, type, id, revision, properties)
       VALUES ($1, 'bob', 'CaseFile', 'case-bad-markings', 1, $2::jsonb),
              ($1, 'bob', 'CaseFile', 'case-bob-null-cls', 1, $3::jsonb),
              ($1, 'bob', 'CaseFile', 'case-bob-fin', 1, $4::jsonb)`,
      [
        env.model.projection,
        JSON.stringify({ id: 'case-bad-markings', title: 'Bad Markings', cls: null, markings: { invalid: true } }),
        JSON.stringify({ id: 'case-bob-null-cls', title: 'Bob Null Cls', cls: null, markings: [], secret: 'hidden-shared', finNote: 'hidden-fin' }),
        JSON.stringify({ id: 'case-bob-fin', title: 'Bob Fin Row', cls: { sensitivity: 'CONFIDENTIAL', compartments: ['FIN'] }, markings: [] }),
      ],
    );

    // Bob queries WITHOUT any `modelClearance()` set!
    // - `case-bad-markings` is safely filtered out (no PG 22023/type error!).
    // - `case-bob-fin` is DENIED because bob lacks `'FIN'` marking even without modelClearance!
    // - `case-bob-null-cls` succeeds (null cls passes!), with BOTH `finNote` (CBAC compartment) AND `secret` (shared-property security policy inheritance!) masked to `null`!
    const bobCases = await bobGraph.query(querySchema.parse({ type: 'CaseFile', limit: 20 }));
    assert.deepEqual(bobCases.items.map(i => i.ref.id), ['case-bob-null-cls']);
    assert.equal(bobCases.items[0]!.properties.finNote, null);
    assert.equal(bobCases.items[0]!.properties.secret, null);
    await assert.rejects(bobGraph.read({ type: 'CaseFile', id: 'case-bob-fin' }), PermissionDenied);

    // Alice (who holds `'FIN'` and `'SecretNote'` grant) sees both cases and unmasked shared properties!
    const aliceCases = await aliceGraph.query(querySchema.parse({ type: 'CaseFile', limit: 20 }));
    assert.equal(aliceCases.items.length, 2);
    const aliceNullCase = aliceCases.items.find(i => i.ref.id === 'case-null-cls')!;
    assert.equal(aliceNullCase.properties.secret, 'top-secret-shared-value');
    assert.equal(aliceNullCase.properties.finNote, 'Q4 revenue $9M');

    // 1B. ObjectType-level CBAC without modelClearance
    await aliceGraph.create({ type: 'TopSecretVault', id: 'v1' }, { id: 'v1', name: 'Nuclear Codes' });
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.objects(projection, owner, type, id, revision, properties)
       VALUES ($1, 'bob', 'TopSecretVault', 'v-bob', 1, '{"id":"v-bob","name":"Bob Vault"}'::jsonb)`,
      [env.model.projection],
    );
    const bobVaults = await bobGraph.query(querySchema.parse({ type: 'TopSecretVault', limit: 10 }));
    assert.deepEqual(bobVaults.items, []);
    await assert.rejects(bobGraph.read({ type: 'TopSecretVault', id: 'v-bob' }), PermissionDenied);

    // 1C. Interface-level CBAC without modelClearance
    const bobIface = await bobGraph.query(querySchema.parse({ type: 'ClassifiedSummary', limit: 10 }));
    assert.deepEqual(bobIface.items, []);
    const bobSetEval = await env.objectSets.evaluate(bobAccess, env.model, {
      set: { op: 'query', query: { type: 'CaseFile' } },
      view: 'ClassifiedSummary',
      limit: 10,
    });
    assert.deepEqual(bobSetEval.items, []);
    const aliceIface = await aliceGraph.query(querySchema.parse({ type: 'ClassifiedSummary', limit: 10 }));
    assert.equal(aliceIface.items.length, 2);

    // 1D. LinkType-level & link-property CBAC without modelClearance
    await aliceGraph.link({
      type: 'CaseLinks',
      from: { type: 'CaseFile', id: 'case-null-cls' },
      to: { type: 'CaseFile', id: 'case-fin' },
      properties: { tag: 'linked', execMemo: 'exec-eyes-only' },
    });
    const aliceLinks = await aliceGraph.readLinks({ type: 'CaseFile', id: 'case-null-cls' }, 'related');
    assert.equal(aliceLinks.length, 1);
    assert.deepEqual(aliceLinks[0]!.properties, { tag: 'linked', execMemo: 'exec-eyes-only' });

    // Remove EXEC marking from alice (keep OPS + FIN): link still traverses, but `execMemo` is masked to `null` even without modelClearance!
    await env.adminDb.query(`DELETE FROM ${env.schema}.security_memberships WHERE subject='alice' AND name='EXEC'`);
    const aliceNoExec = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
    const aliceLinksNoExec = await new Objects(env.db, env.model, aliceNoExec).readLinks({ type: 'CaseFile', id: 'case-null-cls' }, 'related');
    assert.equal(aliceLinksNoExec.length, 1);
    assert.deepEqual(aliceLinksNoExec[0]!.properties, { tag: 'linked', execMemo: null });

    // Remove OPS marking from alice: link traversal itself is denied by CBAC!
    await env.adminDb.query(`DELETE FROM ${env.schema}.security_memberships WHERE subject='alice' AND name='OPS'`);
    const aliceNoOps = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
    assert.deepEqual(await new Objects(env.db, env.model, aliceNoOps).follow({ type: 'CaseFile', id: 'case-null-cls' }, 'related'), []);

    // 1E. Ontology-level CBAC (`GatedOntology` requires `EYES_ONLY`) without modelClearance
    const aliceGated = new Objects(env.db, gatedModel, aliceAccess);
    await aliceGated.create({ type: 'Brief', id: 'b1' }, { id: 'b1', title: 'Classified Brief' });
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.objects(projection, owner, type, id, revision, properties)
       VALUES ($1, 'bob', 'Brief', 'b-bob', 1, '{"id":"b-bob","title":"Bob Brief"}'::jsonb)`,
      [gatedModel.projection],
    );
    const bobGated = new Objects(env.db, gatedModel, bobAccess);
    assert.deepEqual((await bobGated.query(querySchema.parse({ type: 'Brief', limit: 10 }))).items, []);
    await assert.rejects(bobGated.read({ type: 'Brief', id: 'b-bob' }), PermissionDenied);
    const bobGatedSet = await env.objectSets.evaluate(bobAccess, gatedModel, {
      set: { op: 'query', query: { type: 'Brief' } },
      limit: 10,
    });
    assert.deepEqual(bobGatedSet.items, []);
    assert.equal((await aliceGated.read({ type: 'Brief', id: 'b1' })).properties.title, 'Classified Brief');
  } finally {
    await env.close();
  }
});

test('2. P0 #3 & #4 Cross-ontology shared:public isolation, PG RLS memberAccess, shared private Scenario view/inspect & reviewDiff principal preservation', async () => {
  const makeDoc = (id: string): OntologyInput => ({
    id,
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Item',
        displayName: 'Item',
        description: 'Scoped item',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      scenarioObjectType,
    ],
    interfaceTypes: [scenarioInterface],
    linkTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  });

  const env = await createEnv(makeDoc('OntAlpha'), { rls: true, extraDocs: [makeDoc('OntBeta')] });
  try {
    const ontAlpha = env.model;
    const ontBeta = env.extraModels[0]!;

    // Seed accounts for memberAccess check & orgs (`acme` non-collab, `coord_team` collab).
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.accounts(owner, status, approved_at) VALUES
         ('alice', 'active', now()),
         ('bob', 'active', now()),
         ('admin', 'active', now())
       ON CONFLICT DO NOTHING`,
    );

    // Grant alice `manage_definition` (which grants shared catalog write) ONLY on OntAlpha (NOT on OntBeta!).
    await setGrants(env.adminDb, 'alice', [
      ...businessGrants(ontAlpha, true),
      ...businessGrants(ontBeta, true),
      { resource: ontAlpha.document.id, permission: 'manage_definition' },
    ]);
    await setGrants(env.adminDb, 'bob', [
      ...businessGrants(ontAlpha, true),
      ...businessGrants(ontBeta, true),
    ]);
    await setGrants(env.adminDb, 'admin', [
      ...businessGrants(ontAlpha, true),
      { resource: ontAlpha.document.id, permission: 'manage_definition' },
    ]);

    await env.db.withOwner('admin', async () => {
      const adminAccess = await Access.load(env.db, { owner: 'admin', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] });
      await env.organizations.create(adminAccess, { id: 'acme', displayName: 'Acme Corp' });
      await env.organizations.create(adminAccess, { id: 'coord_team', displayName: 'Collab Team' });
      await env.organizations.setMember(adminAccess, { organizationId: 'acme', memberOwner: 'alice', role: 'editor' });
      await env.organizations.setMember(adminAccess, { organizationId: 'coord_team', memberOwner: 'alice', role: 'editor' });
    });

    // 2A. Cross-ontology `shared:public` write isolation (TS Access + PG RLS)
    await env.db.withOwner('alice', async () => {
      const alice = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
      assert.equal(alice.canWriteScope(SHARED_PUBLIC_SCOPE, ontAlpha.document.id), true);
      assert.equal(alice.canWriteScope(SHARED_PUBLIC_SCOPE, ontBeta.document.id), false);

      // OntAlpha shared:public write SUCCEEDS
      await new Objects(env.db, ontAlpha, alice.forSharedCatalog()).create(
        { type: 'Item', id: 'pub-a1' },
        { id: 'pub-a1', name: 'Alpha Public' },
      );

      // OntBeta shared:public write FAILS in TS Access!
      await assert.rejects(
        new Objects(env.db, ontBeta, alice.forSharedCatalog()).create(
          { type: 'Item', id: 'pub-b1' },
          { id: 'pub-b1', name: 'Beta Escalation Attempt' },
        ),
        PermissionDenied,
      );

      // Even a direct raw SQL INSERT into `objects` for OntBeta's projection under PG RLS MUST FAIL!
      await assert.rejects(
        env.db.transaction(client =>
          env.db.query(
            `INSERT INTO ${env.schema}.objects(projection, owner, type, id, revision, properties)
             VALUES ($1, 'shared:public', 'Item', 'raw-sql-b1', 1, '{"id":"raw-sql-b1","name":"Bypass"}'::jsonb)`,
            [ontBeta.projection],
            client,
          ),
        ),
        /row-level security policy/,
      );
    }, { ontology: ontAlpha.document.id });

    // Seed one object in `org:acme` and one in `org:coord_team` as full-access alice.
    await env.db.withOwner('alice', async () => {
      const alice = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
      await new Objects(env.db, ontAlpha, alice.forOrganization('acme')).create(
        { type: 'Item', id: 'acme-secret' },
        { id: 'acme-secret', name: 'Acme Confidential' },
      );
      await new Objects(env.db, ontAlpha, alice.forOrganization('coord_team')).create(
        { type: 'Item', id: 'collab-item' },
        { id: 'collab-item', name: 'Collab Shared' },
      );
    });

    // 2B. PG RLS enforces `eigos.member_access = 'true'` at the SQL layer!
    await env.db.withOwner('alice', async () => {
      const { rows } = await env.db.query<{ owner: string; id: string }>(
        `SELECT owner, id FROM ${env.schema}.objects WHERE projection=$1 ORDER BY id`,
        [ontAlpha.projection],
      );
      const ids = rows.map(r => r.id);
      assert.ok(ids.includes('collab-item'), 'memberAccess should still see collab org prefix (coord_)');
      assert.ok(ids.includes('pub-a1'), 'memberAccess should still see shared:public');
      assert.ok(!ids.includes('acme-secret'), 'PG RLS MUST hide non-collab org:acme rows when eigos.member_access=true');

      // Under memberAccess=true, PG RLS MUST also block direct writes to shared:public even though alice has manage_shared_catalog!
      await assert.rejects(
        env.db.transaction(client =>
          env.db.query(
            `INSERT INTO ${env.schema}.objects(projection, owner, type, id, revision, properties)
             VALUES ($1, 'shared:public', 'Item', 'member-pub-bypass', 1, '{"id":"member-pub-bypass","name":"No"}'::jsonb)`,
            [ontAlpha.projection],
            client,
          ),
        ),
        /row-level security policy/,
      );
    }, { memberAccess: true, ontology: ontAlpha.document.id });

    // 2C. Shared private Scenario under PG RLS: invited reader `bob` can `view()`, `inspect()`, and read STAGED objects,
    //     while NEVER seeing `alice`'s UNSTAGED private objects!
    let privScenarioId = '';
    await env.db.withOwner('alice', async () => {
      const alice = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
      await new Objects(env.db, ontAlpha, alice).create(
        { type: 'Item', id: 'alice-unstaged-secret' },
        { id: 'alice-unstaged-secret', name: 'Alice Unstaged Private Secret' },
      );
      const scn = await env.scenarios.create(alice, ontAlpha, { requestId: 'priv-rls-1', name: 'Alice Shared Private' });
      privScenarioId = scn.id;
      const scnView = await env.scenarios.view(alice, ontAlpha, scn.id);
      await new Objects(env.db, scnView, alice).create(
        { type: 'Item', id: 'alice-staged-visible' },
        { id: 'alice-staged-visible', name: 'Alice Staged Proposal' },
      );
      const shared = await env.scenarios.share(alice, ontAlpha, scn.id, scn.revision + 1, ['bob']);
      await env.scenarios.inviteReviewers(alice, ontAlpha, scn.id, shared.revision, ['bob']);
    });

    await env.db.withOwner('bob', async () => {
      const bob = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
      const bobView = await env.scenarios.view(bob, ontAlpha, privScenarioId);
      const bobInspect = await env.scenarios.inspect(bob, ontAlpha, privScenarioId);
      assert.equal(bobInspect.id, privScenarioId);
      // Bob reads alice's STAGED item in the shared private Scenario under PG RLS!
      const stagedItem = await new Objects(env.db, bobView, bob).read({ type: 'Item', id: 'alice-staged-visible' });
      assert.equal(stagedItem.properties.name, 'Alice Staged Proposal');
      // Bob NEVER sees alice's UNSTAGED live private item!
      await assert.rejects(
        new Objects(env.db, bobView, bob).read({ type: 'Item', id: 'alice-unstaged-secret' }),
        NotFound,
      );
      // Bob CANNOT write to alice's private Scenario!
      await assert.rejects(
        new Objects(env.db, bobView, bob).create({ type: 'Item', id: 'bob-write' }, { id: 'bob-write', name: 'No' }),
        PermissionDenied,
      );
      // Full `bob` can inspect review and see `alice-staged-visible`:
      const fullDiff = await env.scenarios.inspectReview(bob, ontAlpha, privScenarioId);
      assert.equal(fullDiff.objects.length, 1);
      assert.equal(fullDiff.objects[0]!.ref.id, 'alice-staged-visible');

      // `reviewDiff` MUST preserve `memberAccess: true` (must NOT escalate to `bob`'s direct `view_objects` grant!):
      // Grant `member` ONLY `view_definition` (NOT `view_objects` on `Item`), while `bob` directly has `view_objects`.
      await setGrants(env.adminDb, 'member', [{ resource: ontAlpha.document.id, permission: 'view_definition' }]);
      const bobMember = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read'], memberAccess: true });
      await assert.rejects(
        env.scenarios.inspectReview(bobMember, ontAlpha, privScenarioId),
        PermissionDenied,
      );
    });
  } finally {
    await env.close();
  }
});

test('3. P1 #7 & #8 Cross-scope link cardinality, cascade deletion journaling, readLinks row-policy, Scenario link delta, addLink properties & Action Undo', async () => {
  const doc: OntologyInput = {
    id: 'GraphIntegrity',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Hub',
        displayName: 'Hub',
        description: 'Hub node',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          tier: { description: 'Tier for row policy', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'Spoke',
        displayName: 'Spoke',
        description: 'Spoke node',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          visibleTo: { description: 'Row policy owner', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
      scenarioObjectType,
    ],
    interfaceTypes: [scenarioInterface],
    linkTypes: [
      {
        apiName: 'PrimarySpoke',
        description: 'Single-valued outgoing link from Hub to Spoke',
        from: { type: 'Hub', name: 'primarySpoke', cardinality: 'one' },
        to: { type: 'Spoke', name: 'hubs', cardinality: 'many' },
        properties: {
          weight: { description: 'Edge weight', schema: { type: 'number' }, required: false },
          note: { description: 'Edge note', schema: { type: 'string' }, required: false },
        },
      },
      {
        apiName: 'HubSpokes',
        description: 'Many-to-many link with properties',
        from: { type: 'Hub', name: 'spokes', cardinality: 'many' },
        to: { type: 'Spoke', name: 'allHubs', cardinality: 'many' },
        properties: {
          weight: { description: 'Edge weight', schema: { type: 'number' }, required: false },
          note: { description: 'Edge note', schema: { type: 'string' }, required: false },
        },
      },
    ],
    functionTypes: [],
    actionTypes: [
      {
        apiName: 'ConnectWithProps',
        description: 'Declarative addLink with properties and optional object parameter',
        parameters: {
          type: 'object',
          properties: {
            hub: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
            spoke: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
            optionalHub: { anyOf: [{ type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] }, { type: 'null' }] },
            weight: { type: 'number' },
            note: { type: 'string' },
          },
          required: ['hub', 'spoke', 'weight'],
          additionalProperties: false,
        },
        objectParameters: { hub: 'Hub', spoke: 'Spoke', optionalHub: 'Hub' },
        submissionCriteria: [],
        rules: [
          {
            op: 'addLink',
            link: 'HubSpokes',
            from: { type: 'Hub', id: { parameter: 'hub', path: ['id'] } },
            to: { type: 'Spoke', id: { parameter: 'spoke', path: ['id'] } },
            properties: {
              weight: { parameter: 'weight' },
              note: { parameter: 'note' },
            },
          },
        ],
        result: { type: 'Hub', id: { parameter: 'hub', path: ['id'] } },
      },
      {
        apiName: 'DisconnectLink',
        description: 'Declarative removeLink',
        parameters: {
          type: 'object',
          properties: {
            hub: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
            spoke: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
          },
          required: ['hub', 'spoke'],
          additionalProperties: false,
        },
        objectParameters: { hub: 'Hub', spoke: 'Spoke' },
        submissionCriteria: [],
        rules: [
          {
            op: 'removeLink',
            link: 'HubSpokes',
            from: { type: 'Hub', id: { parameter: 'hub', path: ['id'] } },
            to: { type: 'Spoke', id: { parameter: 'spoke', path: ['id'] } },
          },
        ],
        result: { type: 'Hub', id: { parameter: 'hub', path: ['id'] } },
      },
      {
        apiName: 'EditHubName',
        description: 'Hot-editable single-object edit for actor attribution check',
        parameters: {
          type: 'object',
          properties: {
            hub: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
            expectedRevision: { type: 'integer' },
            name: { type: 'string' },
          },
          required: ['hub', 'expectedRevision', 'name'],
          additionalProperties: false,
        },
        objectParameters: { hub: 'Hub' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'hub' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { name: { parameter: 'name' } },
          },
        ],
        result: { type: 'Hub', id: { parameter: 'hub', path: ['id'] } },
      },
    ],
    dataSources: [],
  };

  const env = await createEnv(doc);
  try {
    await setGrants(env.adminDb, 'alice', [
      ...businessGrants(env.model, true),
      { resource: env.model.document.id, permission: 'manage_definition' },
    ]);
    await setGrants(env.adminDb, 'bob', businessGrants(env.model, true));

    const aliceAccess = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] });
    await env.organizations.create(aliceAccess, { id: 'acme', displayName: 'Acme' });
    await env.organizations.setMember(aliceAccess, { organizationId: 'acme', memberOwner: 'bob', role: 'editor' });
    await aliceAccess.refresh();
    const bobAccess = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });

    const pubGraph = new Objects(env.db, env.model, aliceAccess.forSharedCatalog());
    const orgGraph = new Objects(env.db, env.model, aliceAccess.forOrganization('acme'));
    const alicePriv = new Objects(env.db, env.model, aliceAccess);
    const bobPriv = new Objects(env.db, env.model, bobAccess);

    // 3A. Cross-scope cardinality: 'one' on shared:public Hub!
    await pubGraph.create({ type: 'Hub', id: 'hub-shared' }, { id: 'hub-shared', name: 'Shared Hub' });
    await pubGraph.create({ type: 'Spoke', id: 'spoke-pub' }, { id: 'spoke-pub', name: 'Public Spoke', visibleTo: 'all' });
    await orgGraph.create({ type: 'Spoke', id: 'spoke-org' }, { id: 'spoke-org', name: 'Org Spoke', visibleTo: 'all' });

    // Link shared Hub -> org Spoke (stored in org:acme with from_scope='shared:public')
    await orgGraph.link({
      type: 'PrimarySpoke',
      from: { type: 'Hub', id: 'hub-shared' },
      to: { type: 'Spoke', id: 'spoke-org' },
      properties: { weight: 10 },
    });
    // Attempting a SECOND outgoing PrimarySpoke link from the SAME shared Hub in shared:public MUST fail with Conflict!
    await assert.rejects(
      pubGraph.link({
        type: 'PrimarySpoke',
        from: { type: 'Hub', id: 'hub-shared' },
        to: { type: 'Spoke', id: 'spoke-pub' },
      }),
      Conflict,
    );

    // Private shadowing is preserved: alice and bob each have their own private Hub with id='priv-hub'!
    await alicePriv.create({ type: 'Hub', id: 'priv-hub' }, { id: 'priv-hub', name: 'Alice Priv Hub' });
    await bobPriv.create({ type: 'Hub', id: 'priv-hub' }, { id: 'priv-hub', name: 'Bob Priv Hub' });
    await alicePriv.link({ type: 'PrimarySpoke', from: { type: 'Hub', id: 'priv-hub' }, to: { type: 'Spoke', id: 'spoke-pub' } });
    await bobPriv.link({ type: 'PrimarySpoke', from: { type: 'Hub', id: 'priv-hub' }, to: { type: 'Spoke', id: 'spoke-org' } });

    // 3B. Cross-scope cascade deletion integrity: deleting `hub-shared` explicitly journals `link_history` + `change_commits` for `org:acme`!
    const beforeOrgSeq = Number(
      (await env.db.query<{ seq: string }>(`SELECT COALESCE(max(commit_seq), 0)::text AS seq FROM ${env.schema}.change_commits WHERE owner='org:acme'`)).rows[0]!.seq,
    );
    await pubGraph.remove({ type: 'Hub', id: 'hub-shared' }, 1);
    const afterOrgSeq = Number(
      (await env.db.query<{ seq: string }>(`SELECT COALESCE(max(commit_seq), 0)::text AS seq FROM ${env.schema}.change_commits WHERE owner='org:acme'`)).rows[0]!.seq,
    );
    assert.ok(afterOrgSeq > beforeOrgSeq, 'Deleting shared:public Hub MUST advance org:acme change_commits for cascaded cross-scope link');
    const histRows = (
      await env.db.query<{ operation: string; from_scope: string | null; to_scope: string | null; valid_from: Date | null; actor: string }>(
        `SELECT operation, from_scope, to_scope, valid_from, actor FROM ${env.schema}.link_history
         WHERE owner='org:acme' AND type='PrimarySpoke' AND from_id='hub-shared' AND to_id='spoke-org' ORDER BY sequence ASC`,
      )
    ).rows;
    assert.equal(histRows.length, 2);
    assert.equal(histRows[0]!.operation, 'link');
    assert.equal(histRows[0]!.from_scope, 'shared:public');
    assert.ok(histRows[0]!.valid_from instanceof Date);
    assert.equal(histRows[0]!.actor, 'alice', 'link_history.actor must record actorOwner alice, not org:acme');
    assert.equal(histRows[1]!.operation, 'unlink');
    assert.equal(histRows[1]!.from_scope, 'shared:public');
    assert.equal(histRows[1]!.actor, 'alice');

    // 3C. Hidden-link guard scope mismatch + `sameScopeGraph.unlink` + `readLinks` target row-policy check
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.object_policies(ontology, type, policy) VALUES ($1, 'Spoke', $2::jsonb)`,
      [
        env.model.document.id,
        JSON.stringify({
          read: {
            all: [],
            any: [
              { op: 'equals', property: 'visibleTo', value: 'all' },
              { op: 'subject', property: 'visibleTo' },
            ],
          },
        }),
      ],
    );
    const aliceFresh = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] });
    const bobFresh = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
    const pubGraph2 = new Objects(env.db, env.model, aliceFresh.forSharedCatalog());
    const orgGraph2 = new Objects(env.db, env.model, aliceFresh.forOrganization('acme'));
    const alicePriv2 = new Objects(env.db, env.model, aliceFresh);

    await orgGraph2.create({ type: 'Hub', id: 'hub-org-guard' }, { id: 'hub-org-guard', name: 'Org Guard Hub' });
    await orgGraph2.create({ type: 'Spoke', id: 'spoke-hidden' }, { id: 'spoke-hidden', name: 'Hidden For Bob', visibleTo: 'alice' });
    // Link hub-org-guard -> spoke-pub (visible to bob) AND hub-org-guard -> spoke-hidden (HIDDEN from bob!)
    await orgGraph2.link({ type: 'HubSpokes', from: { type: 'Hub', id: 'hub-org-guard' }, to: { type: 'Spoke', id: 'spoke-pub' }, properties: { weight: 1 } });
    await orgGraph2.link({ type: 'HubSpokes', from: { type: 'Hub', id: 'hub-org-guard' }, to: { type: 'Spoke', id: 'spoke-hidden' }, properties: { weight: 2 } });

    // Bob (org:acme editor) sees 1 visible link (spoke-pub) and 1 hidden link (spoke-hidden): remove MUST be rejected!
    const bobOrg = new Objects(env.db, env.model, bobFresh.forOrganization('acme'));
    await assert.rejects(bobOrg.remove({ type: 'Hub', id: 'hub-org-guard' }, 1), PermissionDenied);

    // `readLinks` DISTINCT ON target row-policy check:
    // Create a shadowing `spoke-pub` in `org:acme` that is HIDDEN from bob (`visibleTo: 'alice'`), while `shared:public` `spoke-pub` is visible!
    await orgGraph2.create({ type: 'Spoke', id: 'spoke-pub' }, { id: 'spoke-pub', name: 'Org Shadow Hidden', visibleTo: 'alice' });
    await orgGraph2.link({
      type: 'HubSpokes',
      from: { type: 'Hub', id: 'hub-org-guard' },
      to: { type: 'Spoke', id: 'spoke-pub' },
      properties: { weight: 99, note: 'org-shadow-note' },
    });
    // Wait: both org link and pub link exist; create a separate hub in shared:public linked to spoke-pub in shared:public AND org:acme!
    await pubGraph2.create({ type: 'Hub', id: 'hub-rl' }, { id: 'hub-rl', name: 'ReadLinks Hub' });
    await pubGraph2.link({
      type: 'HubSpokes',
      from: { type: 'Hub', id: 'hub-rl' },
      to: { type: 'Spoke', id: 'spoke-pub' },
      properties: { weight: 5, note: 'public-visible-note' },
    });
    // Org link points from shared hub-rl -> org shadow spoke-pub (hidden from bob) with weight 77!
    await orgGraph2.link({
      type: 'HubSpokes',
      from: { type: 'Hub', id: 'hub-rl' },
      to: { type: 'Spoke', id: 'spoke-pub' },
      properties: { weight: 77, note: 'hidden-org-shadow-note' },
    });
    // Bob can only see the `shared:public` spoke-pub target, so `readLinks` MUST return `{ weight: 5, note: 'public-visible-note' }` (NOT 77)!
    const bobRl = await bobOrg.readLinks({ type: 'Hub', id: 'hub-rl' }, 'spokes');
    assert.equal(bobRl.length, 1);
    assert.equal(bobRl[0]!.target.properties.name, 'Public Spoke');
    assert.deepEqual(bobRl[0]!.properties, { weight: 5, note: 'public-visible-note' });

    // 3D. Scenario add-then-remove and remove-then-readd link delta filter!
    await alicePriv2.create({ type: 'Hub', id: 'hub-delta' }, { id: 'hub-delta', name: 'Delta Hub' });
    await alicePriv2.create({ type: 'Spoke', id: 's-existing' }, { id: 's-existing', name: 'Existing Spoke', visibleTo: 'all' });
    await alicePriv2.create({ type: 'Spoke', id: 's-new' }, { id: 's-new', name: 'New Spoke', visibleTo: 'all' });
    await alicePriv2.link({ type: 'HubSpokes', from: { type: 'Hub', id: 'hub-delta' }, to: { type: 'Spoke', id: 's-existing' }, properties: { weight: 1 } });

    const deltaScn = await env.scenarios.create(aliceFresh, env.model, { requestId: 'delta-scn', name: 'Delta Test' });
    const deltaView = await env.scenarios.view(aliceFresh, env.model, deltaScn.id);
    const deltaGraph = new Objects(env.db, deltaView, aliceFresh);
    // Add then remove `s-new`
    await deltaGraph.link({ type: 'HubSpokes', from: { type: 'Hub', id: 'hub-delta' }, to: { type: 'Spoke', id: 's-new' } });
    await deltaGraph.unlink({ type: 'HubSpokes', from: { type: 'Hub', id: 'hub-delta' }, to: { type: 'Spoke', id: 's-new' } });
    // Remove then re-add `s-existing`
    await deltaGraph.unlink({ type: 'HubSpokes', from: { type: 'Hub', id: 'hub-delta' }, to: { type: 'Spoke', id: 's-existing' } });
    await deltaGraph.link({ type: 'HubSpokes', from: { type: 'Hub', id: 'hub-delta' }, to: { type: 'Spoke', id: 's-existing' }, properties: { weight: 1 } });

    const deltaTargets = await deltaGraph.follow({ type: 'Hub', id: 'hub-delta' }, 'spokes');
    assert.deepEqual(deltaTargets.map(t => t.ref.id), ['s-existing']);

    // 3E. P1 #8 Declarative `addLink` with properties + optional `objectParameters` + Action Undo restoring link properties!
    await env.actions.apply(
      aliceFresh,
      env.model,
      'ConnectWithProps',
      {
        hub: { type: 'Hub', id: 'hub-delta' },
        spoke: { type: 'Spoke', id: 's-new' },
        optionalHub: null,
        weight: 42,
        note: 'initial',
      },
      'act-add-link-1',
    );
    let links = await alicePriv2.readLinks({ type: 'Hub', id: 'hub-delta' }, 'spokes');
    assert.deepEqual(links.find(l => l.target.ref.id === 's-new')?.properties, { weight: 42, note: 'initial' });

    // Edit the SAME link's properties via another Action (weight 42 -> 99, note 'initial' -> 'updated')
    await env.actions.apply(
      aliceFresh,
      env.model,
      'ConnectWithProps',
      {
        hub: { type: 'Hub', id: 'hub-delta' },
        spoke: { type: 'Spoke', id: 's-new' },
        weight: 99,
        note: 'updated',
      },
      'act-edit-link-2',
    );
    links = await alicePriv2.readLinks({ type: 'Hub', id: 'hub-delta' }, 'spokes');
    assert.deepEqual(links.find(l => l.target.ref.id === 's-new')?.properties, { weight: 99, note: 'updated' });

    // Undo `act-edit-link-2`: MUST restore `{ weight: 42, note: 'initial' }` (NOT delete the link!)
    await env.actions.undo(aliceFresh, env.model, 'act-edit-link-2', 'undo-edit-link-2');
    links = await alicePriv2.readLinks({ type: 'Hub', id: 'hub-delta' }, 'spokes');
    assert.deepEqual(links.find(l => l.target.ref.id === 's-new')?.properties, { weight: 42, note: 'initial' });

    // Remove the link via Action, then undo: MUST restore the link WITH `{ weight: 42, note: 'initial' }`!
    await env.actions.apply(
      aliceFresh,
      env.model,
      'DisconnectLink',
      { hub: { type: 'Hub', id: 'hub-delta' }, spoke: { type: 'Spoke', id: 's-new' } },
      'act-rm-link-3',
    );
    links = await alicePriv2.readLinks({ type: 'Hub', id: 'hub-delta' }, 'spokes');
    assert.equal(links.find(l => l.target.ref.id === 's-new'), undefined);

    await env.actions.undo(aliceFresh, env.model, 'act-rm-link-3', 'undo-rm-link-3');
    links = await alicePriv2.readLinks({ type: 'Hub', id: 'hub-delta' }, 'spokes');
    assert.deepEqual(links.find(l => l.target.ref.id === 's-new')?.properties, { weight: 42, note: 'initial' });

    // 3F. P1 #10 Multi-scope EditHistory + `actorOwner` attribution (including HotEditBuffer!)
    await env.actions.apply(
      aliceFresh.forOrganization('acme'),
      env.model,
      'EditHubName',
      { hub: { type: 'Hub', id: 'hub-org-guard' }, expectedRevision: 1, name: 'Renamed Org Hub' },
      'act-hot-org-edit',
    );
    const orgHist = await env.editHistory.read(orgGraph2, { type: 'Hub', id: 'hub-org-guard' });
    assert.ok(orgHist.items.length >= 2);
    assert.ok(orgHist.items.every(item => item.actor === 'alice'), `Expected actor='alice' on org edit_history, got ${JSON.stringify(orgHist.items.map(i => i.actor))}`);

    // 3G. P1 #8 `actions.undo()` MUST reject when `model.release` is no longer the active publication!
    const v2Doc = structuredClone(doc);
    v2Doc.version = '1.1.0';
    const v2Model = await env.metadata.publish(v2Doc, emptyBindings, env.publisherAccess);
    assert.notEqual(v2Model.release, env.model.release);
    await assert.rejects(
      env.actions.undo(aliceFresh, env.model, 'act-add-link-1', 'undo-on-retired-release'),
      /Historical and prepared Actions are read-only/,
    );
  } finally {
    await env.close();
  }
});

test('4. P1 #11 Bitemporal link_history valid_from/scopes, Derived Properties in asOf, and desc NULLS LAST', async () => {
  const doc: OntologyInput = {
    id: 'BitemporalDerived',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Bitemporal order with derived total and linked item sum',
        primaryKey: 'id',
        titleProperty: 'name',
        bitemporal: true,
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          baseFee: { description: 'Base fee', schema: { type: 'number' }, required: true },
          score: { description: 'Nullable score for desc NULLS LAST', schema: { anyOf: [{ type: 'number' }, { type: 'null' }] }, required: false },
          lineTotal: {
            description: 'Sum of linked line item prices',
            schema: { anyOf: [{ type: 'number' }, { type: 'null' }] },
            required: false,
            derived: { op: 'linked', path: [{ link: 'lines' }], property: 'price', aggregate: 'sum' },
          },
          grandTotal: {
            description: 'baseFee + lineTotal',
            schema: { anyOf: [{ type: 'number' }, { type: 'null' }] },
            required: false,
            derived: {
              op: 'add',
              left: { op: 'property', property: 'baseFee' },
              right: { op: 'property', property: 'lineTotal' },
            },
          },
        },
        interfaces: {},
      },
      {
        apiName: 'LineItem',
        displayName: 'Line Item',
        description: 'Bitemporal line item',
        primaryKey: 'id',
        titleProperty: 'sku',
        bitemporal: true,
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          sku: { description: 'SKU', schema: { type: 'string' }, required: true },
          price: { description: 'Price', schema: { type: 'number' }, required: true },
        },
        interfaces: {},
      },
      scenarioObjectType,
    ],
    interfaceTypes: [scenarioInterface],
    linkTypes: [
      {
        apiName: 'OrderLines',
        description: 'Order to LineItem link',
        from: { type: 'Order', name: 'lines', cardinality: 'many' },
        to: { type: 'LineItem', name: 'orders', cardinality: 'many' },
      },
    ],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };

  const env = await createEnv(doc);
  try {
    await setGrants(env.adminDb, 'alice', [
      ...businessGrants(env.model, true),
      { resource: env.model.document.id, permission: 'manage_definition' },
    ]);
    const aliceAccess = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] });
    await env.organizations.create(aliceAccess, { id: 'acme', displayName: 'Acme' });
    await aliceAccess.refresh();

    const pubGraph = new Objects(env.db, env.model, aliceAccess.forSharedCatalog());
    const orgGraph = new Objects(env.db, env.model, aliceAccess.forOrganization('acme'));

    // Cross-scope: LineItem in `shared:public`, Orders in `org:acme`!
    await pubGraph.create({ type: 'LineItem', id: 'sku-1' }, { id: 'sku-1', sku: 'A', price: 100 });
    await pubGraph.create({ type: 'LineItem', id: 'sku-2' }, { id: 'sku-2', sku: 'B', price: 50 });

    await orgGraph.create({ type: 'Order', id: 'ord-1' }, { id: 'ord-1', name: 'Order 1', baseFee: 10, score: 5 });
    await orgGraph.create({ type: 'Order', id: 'ord-2' }, { id: 'ord-2', name: 'Order 2', baseFee: 20, score: null });
    await orgGraph.create({ type: 'Order', id: 'ord-3' }, { id: 'ord-3', name: 'Order 3', baseFee: 30, score: 15 });

    await orgGraph.link({ type: 'OrderLines', from: { type: 'Order', id: 'ord-1' }, to: { type: 'LineItem', id: 'sku-1' } });
    await delay(25);
    const t1 = new Date().toISOString();
    await delay(25);

    // Later at t2: add sku-2 to ord-1 and edit sku-1 price from 100 -> 200!
    await orgGraph.link({ type: 'OrderLines', from: { type: 'Order', id: 'ord-1' }, to: { type: 'LineItem', id: 'sku-2' } });
    await pubGraph.edit({ type: 'LineItem', id: 'sku-1' }, 1, { price: 200 });
    await delay(25);
    const t2 = new Date().toISOString();

    // 4A. `readObjectAsOf` evaluates Derived Properties at t1 (sku-1=100 only -> lineTotal=100, grandTotal=110) AND at t2 (sku-1=200 + sku-2=50 -> lineTotal=250, grandTotal=260)!
    const ord1AtT1 = await orgGraph.read({ type: 'Order', id: 'ord-1' }, { knowledgeAt: t1, validAt: t1 });
    assert.equal(ord1AtT1.properties.lineTotal, 100);
    assert.equal(ord1AtT1.properties.grandTotal, 110);

    const ord1AtT2 = await orgGraph.read({ type: 'Order', id: 'ord-1' }, { knowledgeAt: t2, validAt: t2 });
    assert.equal(ord1AtT2.properties.lineTotal, 250);
    assert.equal(ord1AtT2.properties.grandTotal, 260);

    // 4B. `followLinksAsOf` across scopes (`org:acme` Order -> `shared:public` LineItem) respects `from_scope`/`to_scope` and `validAt`!
    const linesAtT1 = await orgGraph.follow({ type: 'Order', id: 'ord-1' }, 'lines', 'Order', 10, { knowledgeAt: t1, validAt: t1 });
    assert.deepEqual(linesAtT1.map(l => [l.ref.id, l.properties.price]), [['sku-1', 100]]);
    const linesAtT2 = await orgGraph.follow({ type: 'Order', id: 'ord-1' }, 'lines', 'Order', 10, { knowledgeAt: t2, validAt: t2 });
    assert.deepEqual(linesAtT2.map(l => [l.ref.id, l.properties.price]), [['sku-1', 200], ['sku-2', 50]]);

    // 4C. `queryObjectsAsOf` evaluates Derived Properties AND sorts `desc NULLS LAST`!
    const queriedDesc = await orgGraph.query(
      querySchema.parse({
        type: 'Order',
        orderBy: [{ property: 'score', direction: 'desc' }],
        asOf: { knowledgeAt: t1, validAt: t1 },
        limit: 10,
      }),
    );
    assert.deepEqual(queriedDesc.items.map(i => [i.ref.id, i.properties.score]), [
      ['ord-3', 15],
      ['ord-1', 5],
      ['ord-2', null],
    ]);
    assert.equal(queriedDesc.items.find(i => i.ref.id === 'ord-1')!.properties.grandTotal, 110);

    // Filtering by derived property in `queryObjectsAsOf` works too!
    const filteredDerived = await orgGraph.query(
      querySchema.parse({
        type: 'Order',
        filter: { op: 'gte', property: 'grandTotal', value: 200 },
        asOf: { knowledgeAt: t2, validAt: t2 },
        limit: 10,
      }),
    );
    assert.deepEqual(filteredDerived.items.map(i => i.ref.id), ['ord-1']);
  } finally {
    await env.close();
  }
});
