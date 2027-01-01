import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import type { z } from 'zod';
import { Conflict, InvalidInput, LimitExceededError, NotFound, PermissionDenied } from '../packages/core/identity.js';
import { mediaRefFormat, mediaRefJsonSchema } from '../packages/ontology/media.js';
import { Ontology, validator } from '../packages/ontology/model.js';
import { scenarioInterface, scenarioObjectType } from '../packages/ontology/scenario-definition.js';
import type { ontologySchema } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { initializeAccounts } from '../packages/runtime/accounts.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { initializeAutomation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { FullTextSearch } from '../packages/runtime/full-text-search.js';
import { MediaSets } from '../packages/runtime/media-sets.js';
import { Metadata } from '../packages/runtime/metadata.js';
import type { PublishedOntology } from '../packages/runtime/published-ontology.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { querySchema } from '../packages/runtime/query-contract.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import {
  matchesFullTextQuery,
  matchesPhraseQuery,
  matchesPrefixQuery,
  tokenizeFullText,
} from '../packages/runtime/query-filter.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';

type OntologyInput = z.input<typeof ontologySchema>;

let managedContainer: string | undefined;
let pgUrl = process.env.EIGOS_TEST_DATABASE_URL ?? '';

before(async () => {
  if (!pgUrl) {
    managedContainer = 'eigos-w2-ont-' + randomUUID();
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

const classificationJsonSchema = {
  type: 'object',
  properties: {
    sensitivity: { type: 'string', enum: ['PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'] },
    compartments: { type: 'array', items: { type: 'string' } },
  },
  required: ['sensitivity', 'compartments'],
  additionalProperties: false,
};

async function createEnv(doc: OntologyInput, opts?: { rls?: boolean }) {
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
  ]);
  const publisherAccess = await Access.load(adminDb, publisherPrincipal);
  const model = await metadata.publish(doc, emptyBindings, publisherAccess);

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
    await assertOwnerIsolation(db);
  }

  const organizations = new Organizations(db);
  const runtime = assembleRuntime(db, [], new Map());
  const { actions } = runtime;
  const scenarios = new Scenarios(db);
  const objectSets = new ObjectSets(db);
  const fullTextSearch = new FullTextSearch(db);
  const mediaSets = new MediaSets(db);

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
    organizations,
    actions,
    scenarios,
    objectSets,
    fullTextSearch,
    mediaSets,
    publisherAccess,
    close,
  };
}

test('1. OSv2 Full-Text Inverted Search: tokenizer, GIN predicates, ranking, pagination, multi-scope shadowing, Scenarios, and zero-leak security', async () => {
  // 1A. Pure tokenizer & matcher parity checks.
  assert.deepEqual(tokenizeFullText('Rocket_Launch-v2.0 Café!'), ['rocket', 'launch', 'v2', '0', 'café']);
  assert.equal(matchesFullTextQuery('Apollo rocket launch control', 'rocket control', 'all'), true);
  assert.equal(matchesFullTextQuery('Apollo rocket launch control', 'rocket mars', 'all'), false);
  assert.equal(matchesFullTextQuery('Apollo rocket launch control', 'rocket mars', 'any'), true);
  assert.equal(matchesPhraseQuery('Apollo rocket launch control', 'rocket launch'), true);
  assert.equal(matchesPhraseQuery('Apollo rocket launch control', 'rocket control'), false);
  assert.equal(matchesPrefixQuery('Automated shipment pipeline', 'auto ship'), true);
  assert.equal(matchesPrefixQuery('Automated shipment pipeline', 'auto mars'), false);
  assert.equal(matchesFullTextQuery('anything', '!!! ---', 'all'), false);

  const doc: OntologyInput = {
    id: 'FullTextSearchOnt',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Article',
        displayName: 'Article',
        description: 'Searchable article with classified secretNote and row classificationProperty',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'cls',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          body: { description: 'Body', schema: { type: 'string' }, required: false },
          category: { description: 'Category', schema: { type: 'string' }, required: false },
          secretNote: {
            description: 'EXEC compartment secret note',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] },
          },
          restrictedMemo: {
            description: 'Cell-policy gated memo',
            schema: { type: 'string' },
            required: false,
          },
          cls: {
            description: 'Row classification',
            schema: { anyOf: [classificationJsonSchema, { type: 'null' }] },
            required: false,
          },
          meta: {
            description: 'Nested metadata object for dotted-path search',
            schema: {
              type: 'object',
              properties: {
                tag: { type: 'string' },
                summary: { type: 'string' },
              },
              additionalProperties: false,
            },
            required: false,
          },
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

  const env = await createEnv(doc, { rls: true });
  try {
    await setGrants(env.adminDb, 'alice', [
      ...businessGrants(env.model, true),
      { resource: env.model.document.id, permission: 'manage_definition' },
    ]);
    await setGrants(env.adminDb, 'bob', businessGrants(env.model, true));
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.security_memberships(subject, kind, name) VALUES
         ('alice', 'marking', 'EXEC'),
         ('alice', 'marking', 'FIN')`,
    );
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.object_policies(ontology, type, policy) VALUES ($1, 'Article', $2::jsonb)`,
      [
        env.model.document.id,
        JSON.stringify({
          properties: {
            restrictedMemo: { all: [{ op: 'equals', property: 'category', value: 'open' }] },
          },
        }),
      ],
    );

    const aliceAccess = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] });
    await env.organizations.create(aliceAccess, { id: 'acme', displayName: 'Acme' });
    await env.organizations.setMember(aliceAccess, { organizationId: 'acme', memberOwner: 'bob', role: 'editor' });
    await aliceAccess.refresh();
    const bobAccess = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });

    const pubGraph = new Objects(env.db, env.model, aliceAccess.forSharedCatalog());
    const orgGraph = new Objects(env.db, env.model, aliceAccess.forOrganization('acme'));

    // Seed shared:public and org:acme articles (trigger keeps object_search_index synced atomically under Owner RLS!).
    await env.db.withOwner(aliceAccess.actorOwner, async () => {
      await pubGraph.create(
        { type: 'Article', id: 'art-1' },
        {
          id: 'art-1',
          title: 'Supply chain telemetry overview',
          body: 'Telemetry telemetry telemetry sensors track supply chain latency across regions.',
          category: 'open',
          secretNote: 'Top secret nuclear launch protocol omega',
          restrictedMemo: 'Open memo visible everywhere',
          cls: null,
          meta: { tag: 'orbital-alpha', summary: 'Nested satellite relay notes' },
        },
      );
      await pubGraph.create(
        { type: 'Article', id: 'art-2' },
        {
          id: 'art-2',
          title: 'Warehouse automation notes',
          body: 'Single mention of telemetry and café robotics_pipeline.',
          category: 'locked',
          secretNote: 'Another classified nuclear note',
          restrictedMemo: 'Cell-hidden cobalt directive',
          cls: null,
        },
      );
      await pubGraph.create(
        { type: 'Article', id: 'art-3' },
        {
          id: 'art-3',
          title: 'Financial telemetry ledger',
          body: 'Quarterly telemetry revenue report.',
          category: 'open',
          cls: { sensitivity: 'CONFIDENTIAL', compartments: ['FIN'] },
        },
      );
      await pubGraph.create(
        { type: 'Article', id: 'art-shadow' },
        {
          id: 'art-shadow',
          title: 'Legacy catalog widget',
          body: 'Deprecated zeppelin airship specification.',
          category: 'open',
          cls: null,
        },
      );
      // Shadow `art-shadow` in `org:acme` with completely new text!
      await orgGraph.create(
        { type: 'Article', id: 'art-shadow' },
        {
          id: 'art-shadow',
          title: 'Modernized acme widget',
          body: 'Hydrofoil maritime telemetry vehicle.',
          category: 'open',
          cls: null,
        },
      );
    }, { ontology: env.model.document.id });

    // Verify trigger populated object_search_index atomically!
    const idxCount = Number(
      (await env.adminDb.query<{ c: string }>(
        `SELECT count(*)::text AS c FROM ${env.schema}.object_search_index WHERE projection=$1`,
        [env.model.projection],
      )).rows[0]!.c,
    );
    assert.equal(idxCount, 5);

    // 1B. Objects.query with fullText, phrase, prefix predicates (PG SQL pushdown + JS Unicode fallback under RLS).
    await env.db.withOwner(aliceAccess.actorOwner, async () => {
      const qAll = await orgGraph.query(querySchema.parse({
        type: 'Article',
        filter: { op: 'fullText', property: 'body', value: 'supply telemetry', match: 'all' },
        limit: 10,
      }));
      assert.deepEqual(qAll.items.map(i => i.ref.id), ['art-1']);

      const qAny = await orgGraph.query(querySchema.parse({
        type: 'Article',
        filter: { op: 'fullText', property: 'body', value: 'hydrofoil robotics', match: 'any' },
        limit: 10,
      }));
      assert.deepEqual(qAny.items.map(i => i.ref.id).sort(), ['art-2', 'art-shadow']);

      const qPhrase = await orgGraph.query(querySchema.parse({
        type: 'Article',
        filter: { op: 'phrase', property: 'body', value: 'supply chain latency' },
        limit: 10,
      }));
      assert.deepEqual(qPhrase.items.map(i => i.ref.id), ['art-1']);

      const qPhraseMiss = await orgGraph.query(querySchema.parse({
        type: 'Article',
        filter: { op: 'phrase', property: 'body', value: 'supply latency' },
        limit: 10,
      }));
      assert.deepEqual(qPhraseMiss.items, []);

      const qPrefix = await orgGraph.query(querySchema.parse({
        type: 'Article',
        filter: { op: 'prefix', property: 'body', value: 'robot pipe' },
        limit: 10,
      }));
      assert.deepEqual(qPrefix.items.map(i => i.ref.id), ['art-2']);

      // Unicode fallback (café):
      const qUnicode = await orgGraph.query(querySchema.parse({
        type: 'Article',
        filter: { op: 'fullText', property: 'body', value: 'café' },
        limit: 10,
      }));
      assert.deepEqual(qUnicode.items.map(i => i.ref.id), ['art-2']);
    }, { ontology: env.model.document.id });

    // 1C. FullTextSearch ranking, cursor pagination, and both argument-order overloads!
    const bobOrgAccess = bobAccess.forOrganization('acme');
    const page1 = await env.fullTextSearch.search(bobOrgAccess, env.model, {
      query: 'telemetry',
      limit: 2,
      highlight: true,
    });
    assert.equal(page1.items.length, 2);
    assert.equal(page1.items[0]!.ref.id, 'art-1', 'Higher term frequency art-1 must rank first');
    assert.ok(page1.items[0]!.score >= page1.items[1]!.score);
    assert.ok(page1.items[0]!.highlights?.body?.includes('<mark>'), 'Visible property highlight must wrap hit in <mark>');
    assert.equal(page1.items[0]!.properties.secretNote, null, 'CBAC EXEC secretNote must be masked to null for bob');
    assert.equal(page1.items[0]!.highlights?.secretNote, undefined, 'Hidden property must NEVER appear in highlights');
    assert.ok(page1.cursor);

    const page2 = await env.fullTextSearch.search(env.model, bobOrgAccess, {
      query: 'telemetry',
      limit: 2,
      cursor: page1.cursor,
    });
    assert.equal(page2.items.length, 1);
    assert.equal(page2.cursor, undefined);
    const allBobIds = [...page1.items, ...page2.items].map(i => i.ref.id).sort();
    // art-3 (FIN compartment) MUST be excluded for bob!
    assert.deepEqual(allBobIds, ['art-1', 'art-2', 'art-shadow']);

    // Cursor mismatch must throw Conflict.
    await assert.rejects(
      env.fullTextSearch.search(bobOrgAccess, env.model, { query: 'warehouse', cursor: page1.cursor }),
      Conflict,
    );

    // 1D. ZERO-LEAK security checks:
    //     Bob searches for term ONLY in CBAC-restricted `secretNote` ('nuclear') -> 0 hits!
    const bobNuclear = await env.fullTextSearch.search(bobOrgAccess, env.model, { query: 'nuclear' });
    assert.deepEqual(bobNuclear.items, [], 'Searching masked CBAC property must leak 0 hits');
    //     Bob searches for term ONLY in cell-policy-hidden `restrictedMemo` ('cobalt') -> 0 hits!
    const bobCobalt = await env.fullTextSearch.search(bobOrgAccess, env.model, { query: 'cobalt' });
    assert.deepEqual(bobCobalt.items, [], 'Searching cell-policy-denied property must leak 0 hits');
    //     Alice (who holds EXEC + FIN markings) DOES find 'nuclear' & 'art-3' with highlights!
    const aliceNuclear = await env.fullTextSearch.search(aliceAccess.forOrganization('acme'), env.model, { query: 'nuclear' });
    assert.deepEqual(aliceNuclear.items.map(i => i.ref.id).sort(), ['art-1', 'art-2']);
    assert.ok(aliceNuclear.items[0]!.highlights?.secretNote?.includes('<mark>nuclear</mark>'));

    // 1E. Multi-scope precedence: `art-shadow` in `org:acme` shadows `shared:public`'s 'zeppelin'!
    const zeppelinOrg = await env.fullTextSearch.search(bobOrgAccess, env.model, { query: 'zeppelin' });
    assert.deepEqual(zeppelinOrg.items, [], 'Shadowed shared:public text must NOT match in org:acme');
    const hydroOrg = await env.fullTextSearch.search(bobOrgAccess, env.model, { query: 'hydrofoil' });
    assert.deepEqual(hydroOrg.items.map(i => i.ref.id), ['art-shadow']);

    // 1F. Scenario overlay: created/edited rows match, deleted rows disappear, live untouched!
    const scn = await env.scenarios.create(aliceAccess.forOrganization('acme'), env.model, {
      requestId: 'ft-scn-1',
      name: 'FTS Overlay',
    });
    const scnView = await env.scenarios.view(aliceAccess.forOrganization('acme'), env.model, scn.id);
    const scnGraph = new Objects(env.db, scnView, aliceAccess.forOrganization('acme'));
    await env.db.withOwner(aliceAccess.actorOwner, async () => {
      await scnGraph.create(
        { type: 'Article', id: 'art-scn-new' },
        { id: 'art-scn-new', title: 'Quantum satellite uplink', body: 'Staged quantum beacon.', category: 'open', cls: null },
      );
      await scnGraph.remove({ type: 'Article', id: 'art-shadow' }, 1);
    }, { ontology: env.model.document.id });

    const scnQuantum = await env.fullTextSearch.search(aliceAccess.forOrganization('acme'), env.model, {
      query: 'quantum',
      scenarioId: scn.id,
    });
    assert.deepEqual(scnQuantum.items.map(i => i.ref.id), ['art-scn-new']);
    const liveQuantum = await env.fullTextSearch.search(aliceAccess.forOrganization('acme'), env.model, {
      query: 'quantum',
    });
    assert.deepEqual(liveQuantum.items, []);
    const scnHydro = await env.fullTextSearch.search(aliceAccess.forOrganization('acme'), env.model, {
      query: 'hydrofoil',
      scenarioId: scn.id,
    });
    assert.deepEqual(scnHydro.items, [], 'Scenario-deleted object must not match in Scenario FTS');

    // 1G. Phrase mode respects property boundaries (must NOT match across title -> body boundary!)
    //     and nested property path restriction (`properties: ['meta.summary']`) excludes sibling `meta.tag`.
    const crossPropPhrase = await env.fullTextSearch.search(bobOrgAccess, env.model, {
      query: 'overview telemetry',
      mode: 'phrase',
    });
    assert.deepEqual(crossPropPhrase.items, [], 'Phrase search must not falsely bridge separate properties');

    const nestedSummaryHit = await env.fullTextSearch.search(bobOrgAccess, env.model, {
      query: 'satellite',
      properties: ['meta.summary'],
    });
    assert.deepEqual(nestedSummaryHit.items.map(i => i.ref.id), ['art-1']);
    assert.ok(nestedSummaryHit.items[0]!.highlights?.['meta.summary']?.includes('<mark>satellite</mark>'));
    const nestedSummaryMiss = await env.fullTextSearch.search(bobOrgAccess, env.model, {
      query: 'orbital',
      properties: ['meta.summary'],
    });
    assert.deepEqual(nestedSummaryMiss.items, [], 'Restricting to meta.summary must NOT match sibling meta.tag');

    // 1H. Reindex rebuilds & prunes stale index rows cleanly under Owner RLS.
    await env.adminDb.query(`DELETE FROM ${env.schema}.object_search_index WHERE projection=$1 AND owner='org:acme'`, [env.model.projection]);
    const reindexed = await env.fullTextSearch.reindex(aliceAccess.forOrganization('acme'), env.model);
    assert.equal(reindexed.indexed, 1);
  } finally {
    await env.close();
  }
});

test('2. First-Class foundry-media-ref Validation & MediaSets Runtime (RLS, CBAC, SHA-256, MIME/size limits, commit lifecycle, reference checks & GC)', async () => {
  // 2A. Schema format validation (`foundry-media-ref`) across direct, nullable, anyOf, arrays, and maps.
  const validRef = {
    mediaSetRid: 'ri.foundry.main.media-set.00000000-0000-4000-8000-000000000001',
    mediaItemRid: 'ri.foundry.main.media-item.00000000-0000-4000-8000-000000000002',
    mimeType: 'application/pdf',
    sha256: 'a'.repeat(64),
    byteSize: 128,
    filename: 'spec.pdf',
  };
  const nullableRefValidator = validator({
    type: ['object', 'null'],
    format: mediaRefFormat,
  });
  assert.deepEqual(nullableRefValidator.parse(validRef), validRef);
  assert.equal(nullableRefValidator.parse(null), null);
  assert.throws(() => nullableRefValidator.parse({ ...validRef, sha256: 'NOT-HEX' }));
  assert.throws(() => nullableRefValidator.parse({ ...validRef, byteSize: -1 }));
  assert.throws(() => nullableRefValidator.parse({ ...validRef, extraField: true }));

  const nestedValidator = validator({
    type: 'object',
    properties: {
      items: { type: 'array', items: mediaRefJsonSchema },
      alt: { anyOf: [mediaRefJsonSchema, { type: 'string' }] },
    },
  });
  nestedValidator.parse({ items: [validRef], alt: validRef });
  nestedValidator.parse({ items: [], alt: 'plain-text' });
  assert.throws(() => nestedValidator.parse({ items: [{ ...validRef, sha256: 'short' }] }));
  assert.throws(() => validator({ type: 'string', format: mediaRefFormat }), /object type/i);

  // 2B. Live PG 17 + Active Owner RLS (`NOSUPERUSER NOBYPASSRLS`) MediaSets lifecycle!
  const doc: OntologyInput = {
    id: 'MediaSetOnt',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'CaseDoc',
        displayName: 'Case Document',
        description: 'Document carrying a foundry-media-ref attachment',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          attachment: {
            description: 'Media attachment',
            schema: { anyOf: [mediaRefJsonSchema, { type: 'null' }] },
            required: false,
          },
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

  const env = await createEnv(doc, { rls: true });
  try {
    await setGrants(env.adminDb, 'alice', [
      ...businessGrants(env.model, true),
      { resource: env.model.document.id, permission: 'manage_definition' },
    ]);
    await setGrants(env.adminDb, 'bob', businessGrants(env.model, true));
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'EXEC')`,
    );

    let orgSetRid = '';
    let pubExecSetRid = '';
    let item1Rid = '';
    let item2Rid = '';

    await env.db.withOwner('alice', async () => {
      const alice = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] });
      await env.organizations.create(alice, { id: 'acme', displayName: 'Acme' });
      await alice.refresh();

      const orgSet = await env.mediaSets.createMediaSet(alice, env.model, {
        apiName: 'EvidenceFiles',
        displayName: 'Evidence Files',
        allowedMimeTypes: ['image/*', 'application/pdf'],
        maxItemBytes: 1024,
        organizationId: 'acme',
      });
      orgSetRid = orgSet.rid;
      assert.equal(orgSet.owner, 'org:acme');

      const pubExecSet = await env.mediaSets.createMediaSet(alice, env.model, {
        apiName: 'ExecBriefings',
        allowedMimeTypes: ['application/pdf'],
        classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] },
        shared: true,
      });
      pubExecSetRid = pubExecSet.rid;

      // Reject disallowed MIME type, oversized payload, wrong sha256, and traversal filename!
      await assert.rejects(
        env.mediaSets.uploadMediaItem(alice, env.model, {
          mediaSetRid: orgSetRid,
          mimeType: 'text/plain',
          contentBase64: Buffer.from('nope').toString('base64'),
        }),
        InvalidInput,
      );
      await assert.rejects(
        env.mediaSets.uploadMediaItem(alice, env.model, {
          mediaSetRid: orgSetRid,
          mimeType: 'application/pdf',
          content: Buffer.alloc(2048, 0x41),
        }),
        LimitExceededError,
      );
      await assert.rejects(
        env.mediaSets.uploadMediaItem(alice, env.model, {
          mediaSetRid: orgSetRid,
          mimeType: 'application/pdf',
          content: Buffer.from('hello pdf'),
          sha256: '0'.repeat(64),
        }),
        InvalidInput,
      );
      await assert.rejects(
        env.mediaSets.uploadMediaItem(alice, env.model, {
          mediaSetRid: orgSetRid,
          mimeType: 'application/pdf',
          filename: '../escape.pdf',
          content: Buffer.from('hello pdf'),
        }),
      );

      // Transactional upload (`commit: false` -> `commitMediaItem`) + content-addressed dedup!
      const payload = Buffer.from('%PDF-1.7 synthetic evidence payload');
      const expectedSha = createHash('sha256').update(payload).digest('hex');

      const staged = await env.mediaSets.uploadMediaItem(alice, env.model, {
        mediaSetRid: orgSetRid,
        filename: 'evidence-1.pdf',
        mimeType: 'application/pdf',
        contentBase64: payload.toString('base64'),
        sha256: expectedSha,
        commit: false,
      });
      item1Rid = staged.item.rid;
      assert.equal(staged.item.state, 'open');
      assert.equal(staged.mediaRef.sha256, expectedSha);
      assert.equal((await env.mediaSets.listMediaItems(alice, env.model, { mediaSetRid: orgSetRid })).items.length, 0);
      assert.equal(
        (await env.mediaSets.listMediaItems(alice, env.model, { mediaSetRid: orgSetRid, includeUncommitted: true })).items.length,
        1,
      );

      const committed = await env.mediaSets.commitMediaItem(alice, env.model, {
        mediaSetRid: orgSetRid,
        mediaItemRid: item1Rid,
      });
      assert.equal(committed.item.state, 'committed');
      await assert.rejects(
        env.mediaSets.commitMediaItem(alice, env.model, { mediaSetRid: orgSetRid, mediaItemRid: item1Rid }),
        Conflict,
      );

      // Second item with identical bytes shares the same owner-scoped blob row!
      const second = await env.mediaSets.uploadMediaItem(alice, env.model, {
        mediaSetRid: orgSetRid,
        filename: 'evidence-copy.png',
        mimeType: 'image/png',
        content: payload,
      });
      item2Rid = second.item.rid;

      // Read back content & verify bytes match!
      const loaded = await env.mediaSets.getMediaItem(alice, env.model, {
        mediaSetRid: orgSetRid,
        mediaItemRid: item1Rid,
        includeContent: true,
      });
      assert.deepEqual(loaded.content, payload);
      assert.equal(loaded.contentBase64, payload.toString('base64'));

      // Attach item1's mediaRef to a live Ontology object (`CaseDoc`) -> deletion must be blocked while referenced!
      const orgGraph = new Objects(env.db, env.model, alice.forOrganization('acme'));
      await orgGraph.create(
        { type: 'CaseDoc', id: 'doc-1' },
        { id: 'doc-1', title: 'Evidence Brief', attachment: committed.mediaRef },
      );
      await assert.rejects(
        env.mediaSets.deleteMediaItem(alice, env.model, { mediaSetRid: orgSetRid, mediaItemRid: item1Rid }),
        Conflict,
      );

      // Deleting unreferenced item2 leaves shared blob intact (item1 still references it)!
      const del2 = await env.mediaSets.deleteMediaItem(alice, env.model, {
        mediaSetRid: orgSetRid,
        mediaItemRid: item2Rid,
      });
      assert.equal(del2.deleted, true);
      assert.equal(del2.blobGarbageCollected, false);

      // Clear object reference -> now item1 deletes cleanly AND orphan blob is garbage collected!
      await orgGraph.edit({ type: 'CaseDoc', id: 'doc-1' }, 1, { attachment: null });
      const del1 = await env.mediaSets.deleteMediaItem(alice, env.model, {
        mediaSetRid: orgSetRid,
        mediaItemRid: item1Rid,
      });
      assert.equal(del1.deleted, true);
      assert.equal(del1.blobGarbageCollected, true);
    });

    // Cross-tenant Owner RLS & CBAC: Bob (not in org:acme, no EXEC marking) sees ZERO media sets!
    await env.db.withOwner('bob', async () => {
      const bob = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
      const bobSets = await env.mediaSets.listMediaSets(bob, env.model);
      assert.deepEqual(bobSets.items, [], 'Bob must see neither org:acme media sets nor EXEC-classified shared sets');
      await assert.rejects(env.mediaSets.getMediaSet(bob, env.model, { mediaSetRid: orgSetRid }), NotFound);
      await assert.rejects(env.mediaSets.getMediaSet(bob, env.model, { mediaSetRid: pubExecSetRid }), PermissionDenied);
    });
  } finally {
    await env.close();
  }
});

test('3. Action ObjectReferenceList (`objectListParameters` + `forEachObject`): validation, dedup, bounds, Interface polymorphism, atomic CBAC & Undo', async () => {
  const refSchema = {
    type: 'object',
    properties: { type: { type: 'string' }, id: { type: 'string' } },
    required: ['type', 'id'],
    additionalProperties: false,
  };

  const doc: OntologyInput = {
    id: 'BulkActionOnt',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Project',
        displayName: 'Project',
        description: 'Project container',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Bug',
        displayName: 'Bug',
        description: 'Bug work item',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'cls',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string' }, required: true },
          cls: { description: 'Classification', schema: { anyOf: [classificationJsonSchema, { type: 'null' }] }, required: false },
        },
        interfaces: {
          WorkItem: { properties: { title: 'title', status: 'status' }, links: {}, actions: {} },
        },
      },
      {
        apiName: 'Story',
        displayName: 'Story',
        description: 'Story work item',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string' }, required: true },
        },
        interfaces: {
          WorkItem: { properties: { title: 'title', status: 'status' }, links: {}, actions: {} },
        },
      },
      scenarioObjectType,
    ],
    interfaceTypes: [
      {
        apiName: 'WorkItem',
        description: 'Assignable work item interface',
        properties: {
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {},
      },
      scenarioInterface,
    ],
    linkTypes: [
      {
        apiName: 'ProjectBugs',
        description: 'Project to Bug link',
        from: { type: 'Project', name: 'bugs', cardinality: 'many' },
        to: { type: 'Bug', name: 'project', cardinality: 'many' },
        properties: {
          priority: { description: 'Priority', schema: { type: 'string' }, required: true },
        },
      },
    ],
    functionTypes: [],
    actionTypes: [
      {
        apiName: 'TriageBugs',
        description: 'Bulk edit status and link a list of Bugs to a Project',
        parameters: {
          type: 'object',
          properties: {
            project: refSchema,
            bugs: { type: 'array', items: refSchema },
            newStatus: { type: 'string' },
            priority: { type: 'string' },
          },
          required: ['project', 'bugs', 'newStatus', 'priority'],
          additionalProperties: false,
        },
        objectParameters: { project: 'Project' },
        objectListParameters: { bugs: 'Bug' },
        submissionCriteria: [],
        rules: [
          {
            op: 'forEachObject',
            list: 'bugs',
            itemParameter: 'bug',
            rules: [
              { op: 'editObject', object: { parameter: 'bug' }, properties: { status: { parameter: 'newStatus' } } },
              {
                op: 'addLink',
                link: 'ProjectBugs',
                from: { parameter: 'project' },
                to: { parameter: 'bug' },
                properties: { priority: { parameter: 'priority' } },
              },
            ],
          },
        ],
        result: { type: 'Project', id: { parameter: 'project', path: ['id'] } },
      },
      {
        apiName: 'BulkCloseWorkItems',
        description: 'Polymorphic Interface objectListParameters bulk close across Bug & Story',
        parameters: {
          type: 'object',
          properties: {
            anchor: refSchema,
            items: { type: 'array', items: refSchema },
          },
          required: ['anchor', 'items'],
          additionalProperties: false,
        },
        objectParameters: { anchor: 'Project' },
        objectListParameters: { items: 'WorkItem' },
        submissionCriteria: [],
        rules: [
          {
            op: 'forEachObject',
            list: 'items',
            rules: [
              { op: 'editObject', object: { parameter: 'item' }, properties: { status: { literal: 'closed' } } },
            ],
          },
        ],
        result: { type: 'Project', id: { parameter: 'anchor', path: ['id'] } },
      },
    ],
    dataSources: [],
  };

  // 3A. Compile-time ontology validation rejects invalid objectListParameters / forEachObject declarations!
  assert.throws(
    () =>
      new Ontology({
        ...doc,
        actionTypes: [
          {
            ...doc.actionTypes[0]!,
            objectListParameters: { project: 'Project' }, // collides with objectParameters.project!
          },
        ],
      }),
    /both objectParameters and objectListParameters/,
  );
  assert.throws(
    () =>
      new Ontology({
        ...doc,
        actionTypes: [
          {
            ...doc.actionTypes[0]!,
            rules: [{ op: 'forEachObject', list: 'missingList', rules: [{ op: 'deleteObject', object: { parameter: 'item' } }] }],
          },
        ],
      }),
    /unknown objectListParameter/,
  );

  const env = await createEnv(doc);
  try {
    await setGrants(env.adminDb, 'alice', businessGrants(env.model, true));
    await setGrants(env.adminDb, 'bob', businessGrants(env.model, true));
    await env.adminDb.query(`INSERT INTO ${env.schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'EXEC')`);

    const aliceAccess = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
    const bobAccess = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
    const aliceGraph = new Objects(env.db, env.model, aliceAccess);

    await aliceGraph.create({ type: 'Project', id: 'p1' }, { id: 'p1', name: 'Apollo' });
    await aliceGraph.create({ type: 'Bug', id: 'b1' }, { id: 'b1', title: 'Crash 1', status: 'open', cls: null });
    await aliceGraph.create({ type: 'Bug', id: 'b2' }, { id: 'b2', title: 'Crash 2', status: 'open', cls: null });
    await aliceGraph.create({ type: 'Story', id: 's1' }, { id: 's1', title: 'Feature 1', status: 'open' });

    // 3B. Bulk edit + link with duplicate ref deduplication!
    await env.actions.apply(
      aliceAccess,
      env.model,
      'TriageBugs',
      {
        project: { type: 'Project', id: 'p1' },
        bugs: [
          { type: 'Bug', id: 'b1' },
          { type: 'Bug', id: 'b1' }, // duplicate deduplicated cleanly!
          { type: 'Bug', id: 'b2' },
        ],
        newStatus: 'triaged',
        priority: 'P0',
      },
      'triage-req-1',
    );

    assert.equal((await aliceGraph.read({ type: 'Bug', id: 'b1' })).properties.status, 'triaged');
    assert.equal((await aliceGraph.read({ type: 'Bug', id: 'b2' })).properties.status, 'triaged');
    const links = await aliceGraph.readLinks({ type: 'Project', id: 'p1' }, 'bugs');
    assert.equal(links.length, 2);
    assert.equal(links[0]!.properties?.priority, 'P0');

    // 3C. Full Action Undo reverses ALL bulk edits & bulk links atomically!
    await env.actions.undo(aliceAccess, env.model, 'triage-req-1', 'triage-undo-1');
    assert.equal((await aliceGraph.read({ type: 'Bug', id: 'b1' })).properties.status, 'open');
    assert.equal((await aliceGraph.read({ type: 'Bug', id: 'b2' })).properties.status, 'open');
    assert.equal((await aliceGraph.readLinks({ type: 'Project', id: 'p1' }, 'bugs')).length, 0);

    // 3D. Polymorphic Interface objectListParameters closes heterogeneous Bug + Story in one Action!
    await env.actions.apply(
      aliceAccess,
      env.model,
      'BulkCloseWorkItems',
      {
        anchor: { type: 'Project', id: 'p1' },
        items: [
          { type: 'Bug', id: 'b1' },
          { type: 'Story', id: 's1' },
        ],
      },
      'close-poly-1',
    );
    assert.equal((await aliceGraph.read({ type: 'Bug', id: 'b1' })).properties.status, 'closed');
    assert.equal((await aliceGraph.read({ type: 'Story', id: 's1' })).properties.status, 'closed');

    // 3E. Contract violation (Story passed to Bug list) & max bound (>500) rejected cleanly!
    await assert.rejects(
      env.actions.apply(
        aliceAccess,
        env.model,
        'TriageBugs',
        {
          project: { type: 'Project', id: 'p1' },
          bugs: [{ type: 'Story', id: 's1' }],
          newStatus: 'triaged',
          priority: 'P1',
        },
        'triage-bad-type',
      ),
      InvalidInput,
    );
    await assert.rejects(
      env.actions.apply(
        aliceAccess,
        env.model,
        'TriageBugs',
        {
          project: { type: 'Project', id: 'p1' },
          bugs: Array.from({ length: 501 }, (_, i) => ({ type: 'Bug', id: `b-${i}` })),
          newStatus: 'triaged',
          priority: 'P1',
        },
        'triage-too-many',
      ),
      LimitExceededError,
    );

    // 3F. CBAC enforcement: bob has a readable bug AND an EXEC-classified bug -> bulk Action MUST fail atomically!
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.objects(projection, owner, type, id, revision, properties) VALUES
         ($1, 'bob', 'Project', 'bp1', 1, '{"id":"bp1","name":"Bob Proj"}'::jsonb),
         ($1, 'bob', 'Bug', 'bb-ok', 1, '{"id":"bb-ok","title":"OK","status":"open","cls":null}'::jsonb),
         ($1, 'bob', 'Bug', 'bb-exec', 1, '{"id":"bb-exec","title":"Secret","status":"open","cls":{"sensitivity":"RESTRICTED","compartments":["EXEC"]}}'::jsonb)`,
      [env.model.projection],
    );
    await assert.rejects(
      env.actions.apply(
        bobAccess,
        env.model,
        'TriageBugs',
        {
          project: { type: 'Project', id: 'bp1' },
          bugs: [
            { type: 'Bug', id: 'bb-ok' },
            { type: 'Bug', id: 'bb-exec' },
          ],
          newStatus: 'triaged',
          priority: 'P0',
        },
        'bob-cbac-fail',
      ),
      PermissionDenied,
    );
    // Verify bb-ok was NOT modified (atomic rollback)!
    assert.equal((await new Objects(env.db, env.model, bobAccess).read({ type: 'Bug', id: 'bb-ok' })).properties.status, 'open');
  } finally {
    await env.close();
  }
});

test('4. Runtime SharedProperty Queries & Discovery: polymorphic evaluate/aggregate, { kind: "sharedProperty" }, chaining, inherited policy & CBAC, and saved dynamic sets', async () => {
  const doc: OntologyInput = {
    id: 'SharedPropQueryOnt',
    version: '1.0.0',
    sharedProperties: [
      { apiName: 'BaseTag', description: 'Root tag shared property', schema: { type: 'string' }, required: false },
      { apiName: 'WorkTag', sharedProperty: 'BaseTag', description: 'Chained tag shared property', schema: { type: 'string' }, required: false },
      { apiName: 'MoneyAmount', description: 'Polymorphic monetary amount', schema: { type: 'number' }, required: false },
      {
        apiName: 'ExecNote',
        description: 'EXEC-compartment shared property',
        schema: { type: 'string' },
        required: false,
        classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] },
      },
    ],
    objectTypes: [
      {
        apiName: 'Customer',
        displayName: 'Customer',
        description: 'Customer with local label (WorkTag) & creditLimit (MoneyAmount)',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
          label: { sharedProperty: 'WorkTag', description: 'Customer tag', schema: { type: 'string' }, required: false },
          creditLimit: { sharedProperty: 'MoneyAmount', description: 'Credit limit', schema: { type: 'number' }, required: false },
          secret: { sharedProperty: 'ExecNote', description: 'Exec note', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'Invoice',
        displayName: 'Invoice',
        description: 'Invoice with local tagCode (BaseTag) & totalAmount (MoneyAmount)',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
          tagCode: { sharedProperty: 'BaseTag', description: 'Invoice tag', schema: { type: 'string' }, required: false },
          totalAmount: { sharedProperty: 'MoneyAmount', description: 'Invoice total', schema: { type: 'number' }, required: false },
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

  const env = await createEnv(doc);
  try {
    // 4A. Discovery finds both direct (`Invoice.tagCode`) and chained (`Customer.label` via `WorkTag -> BaseTag`)!
    assert.deepEqual(env.model.sharedPropertyImplementations('BaseTag'), [
      { objectType: 'Customer', property: 'label' },
      { objectType: 'Invoice', property: 'tagCode' },
    ]);
    assert.deepEqual(env.model.sharedPropertyImplementations('MoneyAmount'), [
      { objectType: 'Customer', property: 'creditLimit' },
      { objectType: 'Invoice', property: 'totalAmount' },
    ]);

    await setGrants(env.adminDb, 'alice', businessGrants(env.model, true));
    await setGrants(env.adminDb, 'bob', businessGrants(env.model, true));
    await env.adminDb.query(`INSERT INTO ${env.schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'EXEC')`);

    // Attach inherited sharedProperty policy on `MoneyAmount`: only visible when `region === 'US'`!
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.object_policies(ontology, type, policy) VALUES ($1, 'sharedProperty', $2::jsonb)`,
      [
        env.model.document.id,
        JSON.stringify({
          properties: {
            MoneyAmount: { all: [{ op: 'equals', property: 'region', value: 'US' }] },
          },
        }),
      ],
    );

    const aliceAccess = await Access.load(env.db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] });
    const bobAccess = await Access.load(env.db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
    const aliceGraph = new Objects(env.db, env.model, aliceAccess);

    await aliceGraph.create(
      { type: 'Customer', id: 'c1' },
      { id: 'c1', name: 'Acme', region: 'US', label: 'priority-gold', creditLimit: 500, secret: 'board-level-memo' },
    );
    await aliceGraph.create(
      { type: 'Customer', id: 'c2' },
      { id: 'c2', name: 'EuroCo', region: 'EU', label: 'standard', creditLimit: 900, secret: 'eu-memo' },
    );
    await aliceGraph.create(
      { type: 'Invoice', id: 'inv1' },
      { id: 'inv1', title: 'INV-100', region: 'US', tagCode: 'priority-urgent', totalAmount: 250 },
    );
    await aliceGraph.create(
      { type: 'Invoice', id: 'inv2' },
      { id: 'inv2', title: 'INV-200', region: 'EU', tagCode: 'normal', totalAmount: 400 },
    );

    // 4B. `{ kind: 'sharedProperty', ... }` base kind in ObjectSets.evaluate with `prefix` filter & `orderBy`!
    const evalKind = await env.objectSets.evaluate(aliceAccess, env.model, {
      set: {
        kind: 'sharedProperty',
        sharedProperty: 'BaseTag',
        filter: { op: 'prefix', property: 'BaseTag', value: 'prior' },
        orderBy: [{ property: 'BaseTag', direction: 'asc' }],
      },
      limit: 10,
    });
    assert.equal(evalKind.total, 2);
    assert.deepEqual(
      evalKind.items.map(item => [item.ref.type, item.ref.id, item.properties.BaseTag]),
      [
        ['Customer', 'c1', 'priority-gold'],
        ['Invoice', 'inv1', 'priority-urgent'],
      ],
    );

    // 4C. `evaluateSharedProperty` & `aggregateSharedProperty` enforce inherited sharedProperty policy (`region === 'US'`)!
    //     c2 (EU, 900) and inv2 (EU, 400) have MoneyAmount masked to `null` by inherited `sharedProperty` policy!
    const moneyEval = await env.objectSets.evaluateSharedProperty(aliceAccess, env.model, {
      sharedProperty: 'MoneyAmount',
      orderBy: [{ property: 'MoneyAmount', direction: 'desc' }],
    });
    assert.equal(moneyEval.total, 4);
    assert.deepEqual(
      moneyEval.items.map(i => [i.ref.id, i.properties.MoneyAmount]),
      [
        ['c1', 500],
        ['inv1', 250],
        ['c2', null],
        ['inv2', null],
      ],
    );

    const moneyAgg = await env.objectSets.aggregateSharedProperty(aliceAccess, env.model, {
      sharedProperty: 'MoneyAmount',
      metrics: {
        totalVisible: { op: 'sum', property: 'MoneyAmount' },
        visibleCount: { op: 'count', property: 'MoneyAmount' },
        rowCount: { op: 'count' },
      },
    });
    assert.equal(moneyAgg.count, 4);
    assert.deepEqual(moneyAgg.items[0]!.metrics, {
      totalVisible: 750, // ONLY c1 (500) + inv1 (250); EU rows (900 + 400) masked to null!
      visibleCount: 2,
      rowCount: 4,
    });

    // 4D. CBAC on sharedProperty (`ExecNote` requires `EXEC` marking): bob gets 0 items, alice gets 2!
    await env.adminDb.query(
      `INSERT INTO ${env.schema}.objects(projection, owner, type, id, revision, properties)
       VALUES ($1, 'bob', 'Customer', 'bc1', 1, '{"id":"bc1","name":"BobCust","region":"US","secret":"classified"}'::jsonb)`,
      [env.model.projection],
    );
    const bobExec = await env.objectSets.evaluateSharedProperty(bobAccess, env.model, { sharedProperty: 'ExecNote' });
    assert.deepEqual(bobExec.items, [], 'Principal without EXEC marking must get 0 items for EXEC sharedProperty');
    const aliceExec = await env.objectSets.evaluateSharedProperty(aliceAccess, env.model, { sharedProperty: 'ExecNote' });
    assert.equal(aliceExec.total, 2);

    // 4E. Saved dynamic ObjectSet with `{ kind: 'sharedProperty' }` preserves projection, `orderBy`,
    //     and `aggregate(groupBy: [spName])`, AND survives compatible Metadata upgrade (`object-set-compatibility.ts`)!
    const saved = await env.objectSets.save(aliceAccess, env.model, {
      requestId: 'save-sp-1',
      name: 'All BaseTag Objects',
      mode: 'dynamic',
      set: {
        kind: 'sharedProperty',
        sharedProperty: 'BaseTag',
        orderBy: [{ property: 'BaseTag', direction: 'desc' }],
      },
    });
    assert.ok(saved.id);
    const evalSaved = await env.objectSets.evaluate(aliceAccess, env.model, {
      set: { op: 'saved', id: saved.id },
      limit: 10,
    });
    assert.equal(evalSaved.total, 4);
    assert.deepEqual(
      evalSaved.items.map(i => i.properties.BaseTag),
      ['standard', 'priority-urgent', 'priority-gold', 'normal'],
      'evaluate on saved dynamic sharedProperty set must project BaseTag and honor orderBy',
    );
    const aggSaved = await env.objectSets.aggregate(aliceAccess, env.model, {
      set: { op: 'saved', id: saved.id },
      groupBy: ['BaseTag'],
      metrics: { count: { op: 'count' } },
    });
    assert.equal(aggSaved.count, 4);
    assert.equal(aggSaved.items.length, 4, 'aggregate on saved dynamic sharedProperty set must resolve BaseTag across polymorphic types');

    // Publish a compatible v1.0.1 release -> checkSavedObjectSets validates the saved sharedProperty set cleanly!
    const v2Doc: OntologyInput = { ...doc, version: '1.0.1' };
    const v2Model = await env.metadata.publish(v2Doc, emptyBindings, env.publisherAccess);
    assert.equal(v2Model.document.version, '1.0.1');
  } finally {
    await env.close();
  }
});

test('5. Verifier #130 regressions: paginated FTS filter scan, pg_trgm fuzzy pagination/zero-leak/Unicode, Scenario validation, truncated >64KB/depth>6 GIN guard, online upgrade trigger/grants/scoped RLS, and function-backed Action objectListParameters pre-check', async () => {
  const doc: OntologyInput = {
    id: 'VerifierRegOnt',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Doc',
        displayName: 'Doc',
        description: 'Document for FTS, truncation, pg_trgm, and Action objectListParameters regressions',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          body: { description: 'Body', schema: { type: 'string' }, required: false },
          tag: { description: 'Tag', schema: { type: 'string' }, required: false },
          secret: {
            description: 'EXEC-only secret',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] },
          },
          deepMeta: {
            description: 'Deeply nested metadata (>6 levels)',
            schema: {
              type: 'object',
              properties: {
                l1: {
                  type: 'object',
                  properties: {
                    l2: {
                      type: 'object',
                      properties: {
                        l3: {
                          type: 'object',
                          properties: {
                            l4: {
                              type: 'object',
                              properties: {
                                l5: {
                                  type: 'object',
                                  properties: {
                                    l6: {
                                      type: 'object',
                                      properties: {
                                        l7: {
                                          type: 'object',
                                          properties: {
                                            note: { type: 'string' },
                                          },
                                        },
                                      },
                                    },
                                  },
                                },
                              },
                            },
                          },
                        },
                      },
                    },
                  },
                },
              },
            },
            required: false,
          },
        },
        interfaces: {},
      },
      {
        apiName: 'Other',
        displayName: 'Other',
        description: 'Unrelated type for objectListParameters type mismatch check',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      scenarioObjectType,
    ],
    interfaceTypes: [scenarioInterface],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'bulkTouchDocs',
        description: 'Function-backed bulk edit handler',
        edits: true,
        parameters: {
          type: 'object',
          properties: {
            docs: { type: 'array', items: { type: 'object' } },
          },
          required: ['docs'],
          additionalProperties: false,
        },
        returns: {
          type: 'object',
          properties: { type: { type: 'string' }, id: { type: 'string' } },
          required: ['type', 'id'],
          additionalProperties: false,
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'BulkTouchDocs',
        description: 'Function-backed Action declaring objectListParameters',
        parameters: {
          type: 'object',
          properties: {
            docs: { type: 'array', items: { type: 'object' } },
          },
          required: ['docs'],
          additionalProperties: false,
        },
        objectParameters: {},
        objectListParameters: { docs: 'Doc' },
        submissionCriteria: [],
        function: 'bulkTouchDocs',
      },
    ],
    dataSources: [],
  };

  let spyFunctionCalls = 0;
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
  ]);
  const publisherAccess = await Access.load(adminDb, publisherPrincipal);
  const spyHandlers = new Map([
    [
      'bulkTouchDocs',
      async (input: Record<string, unknown>, ctx: { edit?: (result: { type: string; id: string }, write: () => Promise<void>) => { type: string; id: string } }) => {
        spyFunctionCalls++;
        const docs = (input as { docs: { type: string; id: string }[] }).docs;
        const first = docs[0] ?? { type: 'Doc', id: 'none' };
        return ctx.edit!(first, async () => {});
      },
    ],
  ]);
  const publishRuntime = assembleRuntime(adminDb, new Ontology(doc).document.functionTypes, spyHandlers);
  const model = await metadata.publish(doc, publishRuntime, publisherAccess);

  // Install pg_trgm in the test DB for Regression (2)
  await adminDb.query('CREATE EXTENSION IF NOT EXISTS pg_trgm');

  // Install Owner RLS + non-superuser app role so we test online upgrade + runtime execution under real RLS!
  const rlsRole = `app_${schema}`;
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
  const db = new Database(appUrl.toString(), schema, undefined, undefined, true);
  await assertOwnerIsolation(db);

  try {
    await setGrants(adminDb, 'alice', [
      ...businessGrants(model, true),
      { resource: model.document.id, permission: 'manage_definition' },
    ]);
    await setGrants(adminDb, 'bob', businessGrants(model, true));
    await adminDb.query(`INSERT INTO ${schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'EXEC')`);

    const aliceAccess = await Access.load(db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write', 'ontology:admin'] });
    const bobAccess = await Access.load(db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] });
    const fullTextSearch = new FullTextSearch(db);
    const scenarios = new Scenarios(db);
    const { actions } = assembleRuntime(db, model.document.functionTypes, spyHandlers);

    // 5A (Defect #5): Online upgrade installs search sync trigger, propagates function EXECUTE, and installs exact scoped RLS!
    await adminDb.query(`
      DROP TRIGGER IF EXISTS eigos_sync_object_search_index ON ${adminDb.schema}.objects;
      DROP FUNCTION IF EXISTS ${adminDb.schema}.sync_object_search_index();
      DROP FUNCTION IF EXISTS ${adminDb.schema}.jsonb_extract_search_text(jsonb, integer);
      DROP FUNCTION IF EXISTS ${adminDb.schema}.jsonb_extract_search_info(jsonb, integer);
      DROP TABLE IF EXISTS ${adminDb.schema}.object_search_index;
      DROP TABLE IF EXISTS ${adminDb.schema}.media_items;
      DROP TABLE IF EXISTS ${adminDb.schema}.media_blobs;
      DROP TABLE IF EXISTS ${adminDb.schema}.media_sets;
      DELETE FROM ${adminDb.schema}.schema_migrations WHERE id IN ('osv2-full-text-search-v1', 'osv2-media-sets-v1');
    `);
    const upgradeRes = await upgradePublicationStorage(adminDb, { mode: 'online' });
    assert.ok(upgradeRes.applied.includes('osv2-full-text-search-v1'));
    assert.ok(upgradeRes.applied.includes('osv2-media-sets-v1'));

    const trgCheck = await adminDb.query<{ exists: boolean }>(
      `SELECT EXISTS (
         SELECT 1 FROM pg_catalog.pg_trigger
          WHERE tgrelid = to_regclass($1) AND tgname = 'eigos_sync_object_search_index' AND NOT tgisinternal
       ) AS exists`,
      [`${adminDb.schema}.objects`],
    );
    assert.equal(trgCheck.rows[0]?.exists, true, 'Online upgrade must attach eigos_sync_object_search_index trigger');

    for (const fnSig of [
      `${adminDb.schema}.jsonb_extract_search_info(jsonb, integer)`,
      `${adminDb.schema}.jsonb_extract_search_text(jsonb, integer)`,
      `${adminDb.schema}.sync_object_search_index()`,
    ]) {
      const priv = await adminDb.query<{ ok: boolean }>(
        `SELECT has_function_privilege($1, $2, 'EXECUTE') AS ok`,
        [rlsRole, fnSig],
      );
      assert.equal(priv.rows[0]?.ok, true, `Online upgrade must grant EXECUTE on ${fnSig} to runtime role`);
    }

    const polCheck = await adminDb.query<{ tablename: string; policyname: string; with_check: string | null }>(
      `SELECT tablename, policyname, with_check
         FROM pg_policies
        WHERE schemaname = $1
          AND tablename IN ('object_search_index', 'media_sets', 'media_items')
          AND policyname = 'eigos_owner_isolation_write'`,
      [schema],
    );
    const polByTable = new Map(polCheck.rows.map(r => [r.tablename, r.with_check ?? '']));
    assert.ok(polByTable.get('object_search_index')?.includes('rls_can_write_projection_scope'), 'object_search_index must use projection-scoped RLS');
    assert.ok(polByTable.get('media_sets')?.includes('rls_can_write_ontology_scope'), 'media_sets must use ontology-scoped RLS');
    assert.ok(polByTable.get('media_items')?.includes('rls_can_write_ontology_scope'), 'media_items must use ontology-scoped RLS');

    // Verify live write via non-superuser RLS role fires the online-installed trigger!
    const aliceGraph = new Objects(db, model, aliceAccess);
    const bobGraph = new Objects(db, model, bobAccess);
    await db.withOwner(aliceAccess.actorOwner, async () => {
      // 5B (Defect #1): Seed 60 high-ranking noise rows + 2 lower-ranking target rows so batch 1 (size 50) has 0 filter matches!
      const batch: { ref: { type: string; id: string }; properties: Record<string, unknown> }[] = [];
      for (let i = 0; i < 60; i++) {
        batch.push({
          ref: { type: 'Doc', id: `noise-${String(i).padStart(3, '0')}` },
          properties: {
            id: `noise-${String(i).padStart(3, '0')}`,
            title: 'Beacon signal beacon signal beacon',
            body: 'beacon beacon beacon high rank noise row',
            tag: 'noise',
          },
        });
      }
      batch.push({
        ref: { type: 'Doc', id: 'target-1' },
        properties: { id: 'target-1', title: 'Alpha note', body: 'single beacon mention here', tag: 'target' },
      });
      batch.push({
        ref: { type: 'Doc', id: 'target-2' },
        properties: { id: 'target-2', title: 'Beta note', body: 'another single beacon entry', tag: 'target' },
      });
      // 5C (Defect #4): >65536 char string + depth > 6 nested object!
      batch.push({
        ref: { type: 'Doc', id: 'long-str' },
        properties: {
          id: 'long-str',
          title: 'Oversized body',
          body: `${'filler '.repeat(10_500)} tailbeacon`,
          tag: 'trunc',
        },
      });
      batch.push({
        ref: { type: 'Doc', id: 'deep-obj' },
        properties: {
          id: 'deep-obj',
          title: 'Deeply nested',
          body: 'ordinary surface text',
          tag: 'trunc',
          deepMeta: { l1: { l2: { l3: { l4: { l5: { l6: { l7: { note: 'deepbeacon' } } } } } } } },
        },
      });
      await aliceGraph.createBatch(batch);
    }, { ontology: model.document.id });

    // Confirm trigger ran and marked `truncated = true` on both oversized string and deep nested object!
    const truncRows = await adminDb.query<{ id: string; truncated: boolean }>(
      `SELECT id, truncated FROM ${adminDb.schema}.object_search_index
        WHERE projection = $1 AND owner = 'alice' AND id IN ('long-str', 'deep-obj', 'target-1')
        ORDER BY id`,
      [model.projection],
    );
    const truncMap = new Map(truncRows.rows.map(r => [r.id, r.truncated]));
    assert.equal(truncMap.get('long-str'), true, '>65536 string must set truncated=true');
    assert.equal(truncMap.get('deep-obj'), true, 'depth>6 nested JSON must set truncated=true');
    assert.equal(truncMap.get('target-1'), false);

    // Confirm `Objects.query` finds both >65536 string and depth>6 nested value despite GIN prefilter!
    await db.withOwner(aliceAccess.actorOwner, async () => {
      const longHit = await aliceGraph.query(querySchema.parse({
        type: 'Doc',
        filter: { op: 'fullText', property: 'body', value: 'tailbeacon' },
        limit: 10,
      }));
      assert.deepEqual(longHit.items.map(i => i.ref.id), ['long-str'], 'Objects.query must NOT drop >65536 char string matches');

      const deepHit = await aliceGraph.query(querySchema.parse({
        type: 'Doc',
        filter: { op: 'fullText', property: 'deepMeta.l1.l2.l3.l4.l5.l6.l7.note', value: 'deepbeacon' },
        limit: 10,
      }));
      assert.deepEqual(deepHit.items.map(i => i.ref.id), ['deep-obj'], 'Objects.query must NOT drop depth>6 nested matches');
    }, { ontology: model.document.id });

    // Confirm Defect #1 fix: paginated scan finds BOTH `target-1` and `target-2` past 60 higher-ranked noise rows!
    const p1 = await fullTextSearch.search(aliceAccess, model, {
      query: 'beacon',
      filter: { op: 'eq', property: 'tag', value: 'target' },
      limit: 1,
    });
    assert.equal(p1.items.length, 1, 'Batch loop must continue past 60 filtered noise rows');
    assert.ok(p1.cursor, 'Must emit cursor for second matching filtered row');
    const p2 = await fullTextSearch.search(aliceAccess, model, {
      query: 'beacon',
      filter: { op: 'eq', property: 'tag', value: 'target' },
      limit: 1,
      cursor: p1.cursor,
    });
    assert.equal(p2.items.length, 1);
    assert.equal(p2.cursor, undefined);
    assert.deepEqual([p1.items[0]!.ref.id, p2.items[0]!.ref.id].sort(), ['target-1', 'target-2']);

    // 5D (Defect #2): pg_trgm fuzzy fallback — hidden field dilution zero-leak, cursor Page 2, and non-ASCII fuzzy hit!
    await db.withOwner(bobAccess.actorOwner, async () => {
      await bobGraph.create(
        { type: 'Doc', id: 'fuzzy-1' },
        {
          id: 'fuzzy-1',
          title: 'kubernetes',
          // Huge hidden EXEC-only secret that would dilute whole-object idx.search_text similarity < 0.3!
          secret: Array.from({ length: 120 }, (_, i) => `unrelatedsecretword${i}`).join(' '),
        },
      );
      await bobGraph.create(
        { type: 'Doc', id: 'fuzzy-2' },
        { id: 'fuzzy-2', title: 'kubernetess' },
      );
      await bobGraph.create(
        { type: 'Doc', id: 'fuzzy-unicode' },
        { id: 'fuzzy-unicode', title: 'cafétéria' },
      );
    }, { ontology: model.document.id });

    const fp1 = await fullTextSearch.search(bobAccess, model, { query: 'kubernetez', limit: 1 });
    assert.equal(fp1.items.length, 1, 'Fuzzy search must match visible title even when hidden secret is huge');
    assert.ok(fp1.cursor, 'Fuzzy search must emit cursor when more fuzzy hits exist');
    const fp2 = await fullTextSearch.search(bobAccess, model, { query: 'kubernetez', limit: 1, cursor: fp1.cursor });
    assert.equal(fp2.items.length, 1, 'Fuzzy search Page 2 must return second fuzzy hit instead of []');
    assert.deepEqual([fp1.items[0]!.ref.id, fp2.items[0]!.ref.id].sort(), ['fuzzy-1', 'fuzzy-2']);

    const fuzzyUnicode = await fullTextSearch.search(bobAccess, model, { query: 'cafétéri', limit: 5 });
    assert.deepEqual(fuzzyUnicode.items.map(i => i.ref.id), ['fuzzy-unicode'], 'Non-ASCII pg_trgm fuzzy hit must not be dropped by exact matchesInText');

    // 5E (Defect #3): Conflicting `scenarioId` throws Conflict, and closed/discarded Scenario view throws Conflict!
    const scnA = await scenarios.create(aliceAccess, model, { requestId: 'reg-scn-a', name: 'Scn A' });
    const scnB = await scenarios.create(aliceAccess, model, { requestId: 'reg-scn-b', name: 'Scn B' });
    const scnAView = await scenarios.view(aliceAccess, model, scnA.id);
    await assert.rejects(
      fullTextSearch.search(aliceAccess, scnAView, { query: 'beacon', scenarioId: scnB.id }),
      Conflict,
      'Conflicting scenarioId must throw Conflict',
    );
    await scenarios.discard(aliceAccess, model, scnA.id, scnA.revision);
    await assert.rejects(
      fullTextSearch.search(aliceAccess, scnAView, { query: 'beacon' }),
      Conflict,
      'Searching against a discarded Scenario view must fail with Conflict',
    );

    // 5F (Defect #6a): Function-backed Action with `objectListParameters` MUST validate before invoking `action.function`!
    spyFunctionCalls = 0;
    await db.withOwner(aliceAccess.actorOwner, async () => {
      await assert.rejects(
        actions.apply(aliceAccess, model, 'BulkTouchDocs', {
          docs: [{ type: 'Other', id: 'wrong-type' }],
        }, 'bad-list-1'),
        InvalidInput,
      );
      assert.equal(spyFunctionCalls, 0, 'action.function must NOT be invoked when objectListParameters fails checkInput');

      await assert.rejects(
        actions.apply(aliceAccess, model, 'BulkTouchDocs', {
          docs: [{ type: 'Doc', id: 'nonexistent-doc' }],
        }, 'bad-list-2'),
        NotFound,
      );
      assert.equal(spyFunctionCalls, 0, 'action.function must NOT be invoked when objectListParameters object is missing/unauthorized');

      // Valid call DOES invoke action.function!
      const okRes = await actions.apply(aliceAccess, model, 'BulkTouchDocs', {
        docs: [{ type: 'Doc', id: 'target-1' }],
      }, 'ok-list-1');
      assert.deepEqual(okRes, { type: 'Doc', id: 'target-1' });
      assert.equal(spyFunctionCalls, 1);
    }, { ontology: model.document.id });
  } finally {
    await db.close();
    await adminDb.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`).catch(() => {});
    await adminDb.query(`DROP ROLE IF EXISTS ${rlsRole}`).catch(() => {});
    await adminDb.close();
  }
});
