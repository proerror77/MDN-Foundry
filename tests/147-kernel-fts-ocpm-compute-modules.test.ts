import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { InvalidInput, LimitExceededError, PermissionDenied, Conflict, type Principal } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import {
  ComputeRegistry,
  LocalComputeModuleRunner,
  initializeComputeRegistry,
  resolveComputeModuleHealthUrl,
} from '../packages/runtime/compute-registry.js';
import { Database } from '../packages/runtime/database.js';
import { Effects } from '../packages/runtime/effects.js';
import { KernelClient, versionOf } from '../packages/runtime/kernel/client.js';
import { compileSet, type KernelPlan, type KernelPredicate } from '../packages/runtime/kernel/plan.js';
import { KernelRegistry } from '../packages/runtime/kernel/registry.js';
import {
  discoverOcpmFromCases,
  evaluateTokenReplayConformance,
  mineOcpm,
  type OcpmEvent,
} from '../packages/runtime/machinery-ocpm.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ModelEgressDenied, ModelEgressGateway, setModelClearance } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { initializeSolutionPackages } from '../packages/runtime/solution-packages.js';
import { installedSolutionViews, listWorkshopApps, saveWorkshopApp } from '../packages/runtime/solution-views.js';
import { fixture, principal } from './platform-fixture.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

function sha256(text: string): string {
  return createHash('sha256').update(text).digest('hex');
}

async function grantMarkings(db: Database, subject: string, markings: string[]) {
  await db.query(`DELETE FROM ${db.schema}.security_memberships WHERE subject=$1 AND kind='marking'`, [subject]);
  for (const name of markings) {
    await db.query(
      `INSERT INTO ${db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', $2)`,
      [subject, name],
    );
  }
}

async function openRlsRoleDatabase(adminDb: Database) {
  const rlsRole = 'eigos_rls_147_' + randomUUID().replaceAll('-', '').slice(0, 12);
  const schemaName = adminDb.schema.slice(1, -1);
  await adminDb.query(`
    CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${adminDb.schema} TO "${rlsRole}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} TO "${rlsRole}";
  `);
  const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  rlsUrl.username = rlsRole;
  rlsUrl.password = 'synthetic-only';
  const rlsDb = new Database(rlsUrl.toString(), schemaName, adminDb.runtimeId, undefined, true);
  await assertOwnerIsolation(rlsDb);
  return {
    rlsDb,
    close: async () => {
      await rlsDb.close().catch(() => {});
      await adminDb.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`REVOKE USAGE ON SCHEMA ${adminDb.schema} FROM "${rlsRole}"`).catch(() => {});
      await adminDb.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    },
  };
}

// ============================================================================
// 1. Rust Query Kernel BM25 Full-Text Index & Ontology SQL ft_match / ft_score
// ============================================================================

test('1. Rust Kernel BM25 full-text predicates (fullText/phrase/prefix), PG incremental updates, Scenario overlays, and pre-query masked SQL UDFs', async t => {
  const binary = resolveKernelBinary();
  if (!binary) {
    if (process.env.EIGOS_KERNEL_BIN || process.env.FOUNDRY_KERNEL_BIN) {
      assert.fail(`Configured eigos-kernel binary does not exist: ${process.env.EIGOS_KERNEL_BIN ?? process.env.FOUNDRY_KERNEL_BIN}`);
    }
    t.skip('eigos-kernel binary is not built');
    return;
  }

  const f = await fixture();
  const kernels = new KernelRegistry(undefined, binary);
  t.after(async () => {
    await kernels.stop();
    await f.close();
  });

  const doc: OntologyDocument = {
    id: 'KernelFtsOnt',
    version: '1.0.0',
    interfaceTypes: [scenarioInterface],
    dataSources: [],
    functionTypes: [],
    linkTypes: [],
    actionTypes: [
      ...scenarioReviewDefinitions,
      {
        apiName: 'EditArticle',
        description: 'Edit article text inside live or Scenario view',
        objectParameters: { article: 'Article' },
        parameters: {
          type: 'object',
          required: ['article', 'body'],
          properties: {
            article: { type: 'object' },
            body: { type: 'string' },
          },
        },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'article' },
          expectedRevision: { parameter: 'article', path: ['revision'] },
          properties: { body: { parameter: 'body' } },
        }],
        result: { type: 'Article', id: { parameter: 'article', path: ['id'] } },
      },
    ],
    objectTypes: [
      {
        apiName: 'Article',
        displayName: 'Article',
        description: 'Searchable technical article',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          body: { description: 'Article body text', schema: { type: 'string' }, required: true },
          secretNotes: {
            description: 'Compartment-classified notes',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'CONFIDENTIAL', compartments: ['ALPHA'] },
          },
        },
      },
      scenarioObjectType,
    ],
  };

  const metadata = new Metadata(f.db, doc.id);
  const caps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(doc, caps, publisher);

  await setGrants(f.db, principal.owner, businessGrants(model));
  await grantMarkings(f.db, principal.owner, ['ALPHA']);
  const clearedAccess = await Access.load(f.db, principal, undefined, [doc.id]);

  // Separate reader without ALPHA compartment (same owner data via shared principal owner without marking?
  // Use a separate owner with identical docs, OR verify compartment-restricted reader on its own data!)
  const limitedPrincipal: Principal = {
    owner: 'limited-reader',
    scopes: ['ontology:read', 'ontology:write'],
  };
  await setGrants(f.db, limitedPrincipal.owner, businessGrants(model));
  // Seed limited-reader's own Article WITH secretNotes using a cleared setup handle, then revoke ALPHA!
  await grantMarkings(f.db, limitedPrincipal.owner, ['ALPHA']);
  const limitedSeedAccess = await Access.load(f.db, limitedPrincipal, undefined, [doc.id]);
  const limitedSeedObjects = new Objects(f.db, model, limitedSeedAccess);
  await limitedSeedObjects.create(
    { type: 'Article', id: 'sec-1' },
    { id: 'sec-1', title: 'Classified Doc', body: 'Public summary text.', secretNotes: 'classified alpha blueprint' },
  );
  await grantMarkings(f.db, limitedPrincipal.owner, []);
  const limitedAccess = await Access.load(f.db, limitedPrincipal, undefined, [doc.id]);

  const objects = new Objects(f.db, model, clearedAccess);
  await objects.create(
    { type: 'Article', id: 'art-1' },
    {
      id: 'art-1',
      title: 'Jet Engine Guide',
      body: 'Turbo engine diagnostics for turbine engines. Engine turbo maintenance schedule and turbo telemetry.',
      secretNotes: 'classified alpha blueprint',
    },
  );
  await objects.create(
    { type: 'Article', id: 'art-2' },
    {
      id: 'art-2',
      title: 'Hydraulic Pumps',
      body: 'Engine coolant pump inspection and hydraulic pressure valve replacement.',
      secretNotes: 'classified alpha valve',
    },
  );
  await objects.create(
    { type: 'Article', id: 'art-3' },
    {
      id: 'art-3',
      title: 'Avionics Telemetry',
      body: 'Satellite telemetry streaming and turboprop navigation checklist.',
      secretNotes: 'public note',
    },
  );
  await objects.create(
    { type: 'Article', id: 'art-4' },
    {
      id: 'art-4',
      title: 'Legacy Manual',
      body: 'Deprecated turbo engine manual scheduled for removal.',
      secretNotes: 'classified alpha legacy',
    },
  );

  const kernel = await kernels.kernelFor(f.db, model, true);
  assert.ok(kernel instanceof KernelClient, 'Expected live KernelClient');
  assert.equal(await kernel.supportsSql(), true);

  // Helper running direct KernelPlan scans against live eigos-kernel binary (covering fullText/phrase/prefix wire format)
  const runPredicatePage = async (pred: KernelPredicate) => {
    const plan: KernelPlan = {
      set: { op: 'scan', type: 'Article', filter: pred },
      types: new Set(['Article']),
      rows: {},
      derived: {},
      members: new Map([['Article', { type: 'Article', track: false }]]),
      parentFilters: {},
      parentFields: new Map(),
      enriched: new Map(),
    };
    const ver = await versionOf(kernel, model, clearedAccess, objects);
    const page = await kernel.page(principal.owner, plan, 0, 20, ver);
    assert.ok(page, 'Expected kernel page response');
    return page.refs.map(r => r.id).sort();
  };

  assert.equal(
    await compileSet(
      model,
      clearedAccess,
      objects,
      { op: 'sharedProperty', sharedProperty: 'AnyShared' } as unknown as Parameters<typeof compileSet>[3],
      undefined,
      { protocol: 4 },
    ),
    undefined,
    'compileSet must return undefined (PG fallback) on sharedProperty set op',
  );

  // 1a. Kernel predicate queries: fullText (all vs any), phrase, prefix
  assert.deepEqual(
    await runPredicatePage({ op: 'fullText', column: 'body', value: 'engine turbo' }),
    ['art-1', 'art-4'],
    'fullText (default all) must match docs with both engine and turbo',
  );
  assert.deepEqual(
    await runPredicatePage({ op: 'fullText', column: 'body', value: 'hydraulic avionics', match: 'any' }),
    ['art-2'],
    'fullText (any) matches body containing hydraulic',
  );
  assert.deepEqual(
    await runPredicatePage({ op: 'phrase', column: 'body', value: 'engine turbo' }),
    ['art-1'],
    'phrase must require adjacent token order "engine turbo" (not "turbo engine")',
  );
  assert.deepEqual(
    await runPredicatePage({ op: 'prefix', column: 'body', value: 'turbopr' }),
    ['art-3'],
    'prefix must match turboprop',
  );

  // 1b. Incremental PG commit catch-up (edit + delete): zero stale postings!
  const art2 = await objects.read({ type: 'Article', id: 'art-2' });
  await objects.edit({ type: 'Article', id: 'art-2' }, art2.revision, {
    body: 'Upgraded propulsion unit with quantum injector calibration.',
  });
  const art4 = await objects.read({ type: 'Article', id: 'art-4' });
  await objects.remove({ type: 'Article', id: 'art-4' }, art4.revision);

  assert.deepEqual(
    await runPredicatePage({ op: 'fullText', column: 'body', value: 'quantum injector' }),
    ['art-2'],
    'incremental update indexes newly written tokens',
  );
  assert.deepEqual(
    await runPredicatePage({ op: 'fullText', column: 'body', value: 'hydraulic' }),
    [],
    'incremental update removes old postings for edited doc',
  );
  assert.deepEqual(
    await runPredicatePage({ op: 'fullText', column: 'body', value: 'deprecated' }),
    [],
    'incremental delete removes deleted doc from FTS index',
  );

  // 1c. Scenario overlay: edited & deleted documents evaluated accurately against overlay
  const scenarios = new Scenarios(f.db);
  const scenario = await scenarios.create(clearedAccess, model, { name: 'FTS Scenario Test', requestId: randomUUID() });
  const scenView = await scenarios.view(clearedAccess, model, scenario.id);
  const scenObjects = new Objects(f.db, scenView, clearedAccess);
  const art3Scen = await scenObjects.read({ type: 'Article', id: 'art-3' });
  await scenObjects.edit({ type: 'Article', id: 'art-3' }, art3Scen.revision, {
    body: 'Scenario override: engine turbo booster verification.',
  });
  const art1Scen = await scenObjects.read({ type: 'Article', id: 'art-1' });
  await scenObjects.remove({ type: 'Article', id: 'art-1' }, art1Scen.revision);

  const scenSql = await executeOntologySql({
    db: f.db,
    model: scenView,
    access: clearedAccess,
    graph: scenObjects,
    kernel,
    query: `SELECT "id", ft_score("body", 'engine turbo') AS "score" FROM "Article" WHERE ft_match("body", 'engine turbo') ORDER BY "score" DESC`,
  });
  assert.deepEqual(
    scenSql.rows.map(r => r.id),
    ['art-3'],
    'Scenario SQL ft_match must reflect overlay edit (art-3) and exclude overlay delete (art-1)',
  );
  assert.ok(typeof scenSql.rows[0]?.score === 'number' && (scenSql.rows[0].score as number) > 0);

  // 1d. Live Ontology SQL BM25 ranking + pre-query CBAC column masking (zero side-channel!)
  await objects.create(
    { type: 'Article', id: 'art-5' },
    {
      id: 'art-5',
      title: 'Single Mention',
      body: 'Routine quarterly report mentioning engine and turbo once.',
      secretNotes: 'classified alpha report',
    },
  );
  const sqlRanked = await executeOntologySql({
    db: f.db,
    model,
    access: clearedAccess,
    graph: objects,
    kernel,
    query: `SELECT "id", ft_score("body", 'engine turbo') AS "score" FROM "Article" WHERE ft_match("body", 'engine turbo') ORDER BY "score" DESC`,
  });
  assert.equal(sqlRanked.rows.length, 2);
  assert.equal(sqlRanked.rows[0]!.id, 'art-1', 'Higher TF doc (art-1) must outrank single mention (art-5) by BM25 score');
  assert.equal(sqlRanked.rows[1]!.id, 'art-5');
  assert.ok((sqlRanked.rows[0]!.score as number) > (sqlRanked.rows[1]!.score as number));

  // Cleared caller CAN match secretNotes; limited caller (no ALPHA compartment) MUST get 0 rows and NULL score!
  const sqlClearedSecret = await executeOntologySql({
    db: f.db,
    model,
    access: clearedAccess,
    graph: objects,
    kernel,
    query: `SELECT "id", ft_score("secretNotes", 'classified alpha') AS "score" FROM "Article" WHERE ft_match("secretNotes", 'classified alpha') ORDER BY "id"`,
  });
  assert.deepEqual(sqlClearedSecret.rows.map(r => r.id), ['art-1', 'art-2', 'art-5']);

  const limitedGraph = new Objects(f.db, model, limitedAccess);
  const sqlMaskedWhere = await executeOntologySql({
    db: f.db,
    model,
    access: limitedAccess,
    graph: limitedGraph,
    kernel,
    query: `SELECT "id" FROM "Article" WHERE ft_match("secretNotes", 'classified alpha')`,
  });
  assert.equal(sqlMaskedWhere.rows.length, 0, 'Pre-query CBAC masking must prevent ft_match side-channel on hidden column');

  const sqlMaskedScore = await executeOntologySql({
    db: f.db,
    model,
    access: limitedAccess,
    graph: limitedGraph,
    kernel,
    query: `SELECT "id", ft_score("secretNotes", 'classified alpha') AS "score" FROM "Article" ORDER BY "id"`,
  });
  assert.equal(sqlMaskedScore.rows.length, 1);
  assert.equal(sqlMaskedScore.rows[0]!.score, null, 'Pre-query CBAC masking must force ft_score on hidden column to NULL');
});

// ============================================================================
// 2. True Multi-Object OCPM, AND/XOR Gateways, Token-Replay Conformance & RLS
// ============================================================================

test('2. OCPM multi-object mining, AND/XOR gateway discovery, token-replay conformance, bottlenecks, CBAC, eventLimit, and NOSUPERUSER NOBYPASSRLS', async t => {
  // 2a. Deterministic unit verification of AND vs XOR gateways, short loops, and token-replay conformance
  const mkEvent = (
    objectType: string,
    objectId: string,
    toState: string,
    tsMs: number,
    seq: number,
  ): OcpmEvent => ({
    objectType,
    objectId,
    eventId: `${objectType}-${objectId}-${seq}`,
    activity: `${objectType}:${toState}`,
    fromState: null,
    toState,
    timestampMs: tsMs,
    recordedAt: new Date(tsMs).toISOString(),
    observedAt: new Date(tsMs).toISOString(),
    sequence: seq,
    action: null,
    source: null,
  });

  const t0 = Date.parse('2026-06-01T10:00:00.000Z');
  const syntheticCases = [
    // Case 1: Order:Created -> Payment:Authorized -> Shipment:Packed -> Order:Review -> Order:Approved -> Order:Completed
    {
      caseId: 'Order:o1',
      objects: { Order: ['o1'], Payment: ['p1'], Shipment: ['s1'] },
      events: [
        mkEvent('Order', 'o1', 'Created', t0, 1),
        mkEvent('Payment', 'p1', 'Authorized', t0 + 1_000, 2),
        mkEvent('Shipment', 's1', 'Packed', t0 + 3_000, 3),
        mkEvent('Order', 'o1', 'Review', t0 + 5_000, 4),
        mkEvent('Order', 'o1', 'Approved', t0 + 8_000, 5),
        mkEvent('Order', 'o1', 'Completed', t0 + 10_000, 6),
      ],
    },
    // Case 2: Reversed parallel order (Shipment:Packed BEFORE Payment:Authorized!) + XOR branch Rejected
    {
      caseId: 'Order:o2',
      objects: { Order: ['o2'], Payment: ['p2'], Shipment: ['s2'] },
      events: [
        mkEvent('Order', 'o2', 'Created', t0 + 20_000, 7),
        mkEvent('Shipment', 's2', 'Packed', t0 + 22_000, 8),
        mkEvent('Payment', 'p2', 'Authorized', t0 + 26_000, 9),
        mkEvent('Order', 'o2', 'Review', t0 + 30_000, 10),
        mkEvent('Order', 'o2', 'Rejected', t0 + 34_000, 11),
        mkEvent('Order', 'o2', 'Completed', t0 + 36_000, 12),
      ],
    },
    // Case 3: Short loop Review -> Rework -> Review + Approved
    {
      caseId: 'Order:o3',
      objects: { Order: ['o3'], Payment: ['p3'], Shipment: ['s3'] },
      events: [
        mkEvent('Order', 'o3', 'Created', t0 + 40_000, 13),
        mkEvent('Payment', 'p3', 'Authorized', t0 + 41_000, 14),
        mkEvent('Shipment', 's3', 'Packed', t0 + 43_000, 15),
        mkEvent('Order', 'o3', 'Review', t0 + 45_000, 16),
        mkEvent('Order', 'o3', 'Rework', t0 + 49_000, 17),
        mkEvent('Order', 'o3', 'Review', t0 + 55_000, 18),
        mkEvent('Order', 'o3', 'Approved', t0 + 58_000, 19),
        mkEvent('Order', 'o3', 'Completed', t0 + 60_000, 20),
      ],
    },
  ];

  const minedUnit = discoverOcpmFromCases({
    ontology: 'OcpmUnit',
    release: 'rel-1',
    from: new Date(t0 - 1000).toISOString(),
    to: new Date(t0 + 100_000).toISOString(),
    objectTypes: ['Order', 'Payment', 'Shipment'],
    processTypes: { Order: 'OrderStatusLog', Payment: 'PaymentStatusLog', Shipment: 'ShipmentStatusLog' },
    cases: syntheticCases,
    linkEdgesByCase: new Map(),
    minSupport: 1,
    parallelThreshold: 0.1,
    caseLimit: 50,
  });

  // AND-split at Order:Created -> {Payment:Authorized, Shipment:Packed}
  const andSplit = minedUnit.gateways.find(g => g.activity === 'Order:Created' && g.direction === 'split');
  assert.ok(andSplit, 'Expected split gateway at Order:Created');
  assert.equal(andSplit.kind, 'AND', 'Payment:Authorized || Shipment:Packed appearing in both orders must be discovered as AND split');
  assert.equal(andSplit.coOccurrenceRate, 1);

  // AND-join at Order:Review <- {Payment:Authorized, Shipment:Packed}
  const andJoin = minedUnit.gateways.find(g => g.activity === 'Order:Review' && g.direction === 'join');
  assert.ok(andJoin, 'Expected join gateway at Order:Review');
  assert.equal(andJoin.kind, 'AND');

  // XOR-join at Order:Completed <- {Order:Approved, Order:Rejected}
  const xorJoin = minedUnit.gateways.find(g => g.activity === 'Order:Completed' && g.direction === 'join');
  assert.ok(xorJoin, 'Expected join gateway at Order:Completed');
  assert.equal(xorJoin.kind, 'XOR', 'Approved vs Rejected are mutually exclusive -> XOR join');
  assert.equal(xorJoin.coOccurrenceRate, 0);

  // Short-loop classification on Review <-> Rework
  const reworkTransition = minedUnit.transitions.find(tr => tr.from === 'Order:Review' && tr.to === 'Order:Rework');
  assert.ok(reworkTransition);
  assert.equal(reworkTransition.relation, 'short_loop', 'Length-2 Review->Rework->Review must be classified as short_loop, not parallel');

  // Token-replay conformance: exact conforming model -> fitness 1.0; deviating trace -> fitness < 1.0
  const referenceModel = {
    startActivities: ['Order:Created'],
    endActivities: ['Order:Completed'],
    transitions: [
      { from: 'Order:Created', to: 'Payment:Authorized' },
      { from: 'Order:Created', to: 'Shipment:Packed' },
      { from: 'Payment:Authorized', to: 'Order:Review' },
      { from: 'Shipment:Packed', to: 'Order:Review' },
      { from: 'Order:Review', to: 'Order:Approved' },
      { from: 'Order:Review', to: 'Order:Rejected' },
      { from: 'Order:Approved', to: 'Order:Completed' },
      { from: 'Order:Rejected', to: 'Order:Completed' },
    ],
    gateways: [
      { activity: 'Order:Created', direction: 'split' as const, kind: 'AND' as const, branches: ['Payment:Authorized', 'Shipment:Packed'] },
      { activity: 'Order:Review', direction: 'join' as const, kind: 'AND' as const, branches: ['Payment:Authorized', 'Shipment:Packed'] },
      { activity: 'Order:Review', direction: 'split' as const, kind: 'XOR' as const, branches: ['Order:Approved', 'Order:Rejected'] },
      { activity: 'Order:Completed', direction: 'join' as const, kind: 'XOR' as const, branches: ['Order:Approved', 'Order:Rejected'] },
    ],
  };
  const confGood = evaluateTokenReplayConformance(syntheticCases.slice(0, 2), referenceModel);
  assert.equal(confGood.fitness, 1, 'Conforming AND+XOR traces must achieve token-replay fitness 1.0');
  assert.equal(confGood.conformingCases, 2);
  assert.ok(confGood.precision > 0 && confGood.precision <= 1);

  const deviatingCase = {
    caseId: 'Order:o-bad',
    objects: { Order: ['o-bad'], Payment: ['p-bad'] },
    events: [
      mkEvent('Order', 'o-bad', 'Created', t0, 100),
      mkEvent('Order', 'o-bad', 'Completed', t0 + 1000, 101),
    ],
  };
  const confBad = evaluateTokenReplayConformance([deviatingCase], referenceModel);
  assert.ok(confBad.fitness < 1, 'Deviating trace must have token-replay fitness < 1');
  assert.ok(confBad.tokens.missing > 0 || confBad.tokens.remaining > 0);

  // 2b. Full PostgreSQL + real Objects + Links + ProcessLogs + CBAC + eventLimit + NOSUPERUSER NOBYPASSRLS
  const f = await fixture();
  t.after(f.close);

  const ocpmDoc: OntologyDocument = {
    id: 'OcpmLiveOnt',
    version: '1.0.0',
    interfaceTypes: [],
    dataSources: [],
    functionTypes: [],
    actionTypes: [],
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Customer Order',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {},
        properties: {
          id: { description: 'Order ID', schema: { type: 'string' }, required: true },
          status: {
            description: 'Order status',
            schema: { type: 'string', enum: ['Created', 'Review', 'Approved', 'Rejected', 'Completed'] },
            required: true,
          },
        },
      },
      {
        apiName: 'Payment',
        displayName: 'Payment',
        description: 'Order Payment',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {},
        properties: {
          id: { description: 'Payment ID', schema: { type: 'string' }, required: true },
          status: {
            description: 'Payment status',
            schema: { type: 'string', enum: ['Pending', 'Authorized', 'Settled'] },
            required: true,
          },
        },
      },
      {
        apiName: 'Shipment',
        displayName: 'Shipment',
        description: 'Order Shipment',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {},
        properties: {
          id: { description: 'Shipment ID', schema: { type: 'string' }, required: true },
          status: {
            description: 'Shipment status',
            schema: { type: 'string', enum: ['Queued', 'Packed', 'Dispatched'] },
            required: true,
          },
        },
      },
      {
        apiName: 'SecretCase',
        displayName: 'Secret Case',
        description: 'Compartment-classified process',
        primaryKey: 'id',
        titleProperty: 'id',
        classification: { sensitivity: 'RESTRICTED', compartments: ['TOP_SECRET'] },
        interfaces: {},
        properties: {
          id: { description: 'Secret ID', schema: { type: 'string' }, required: true },
          status: {
            description: 'Secret status',
            schema: { type: 'string', enum: ['Open', 'Closed'] },
            required: true,
          },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'HasPayment',
        description: 'Order -> Payment',
        from: { type: 'Order', name: 'payments', cardinality: 'many' },
        to: { type: 'Payment', name: 'order', cardinality: 'one' },
      },
      {
        apiName: 'HasShipment',
        description: 'Order -> Shipment',
        from: { type: 'Order', name: 'shipments', cardinality: 'many' },
        to: { type: 'Shipment', name: 'order', cardinality: 'one' },
      },
    ],
  };
  addProcessLogs(ocpmDoc, [
    { type: 'Order', property: 'status' },
    { type: 'Payment', property: 'status' },
    { type: 'Shipment', property: 'status' },
    { type: 'SecretCase', property: 'status' },
  ]);

  const metadata = new Metadata(f.db, ocpmDoc.id);
  const caps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: ocpmDoc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(ocpmDoc, caps, publisher);

  const alice: Principal = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
  const bob: Principal = { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, alice.owner, businessGrants(model));
  await setGrants(f.db, bob.owner, businessGrants(model));

  await installOwnerIsolation(f.db);
  const { rlsDb, close: closeRls } = await openRlsRoleDatabase(f.db);
  t.after(closeRls);

  const aliceAccess = await Access.load(rlsDb, alice, undefined, [ocpmDoc.id]);
  const bobAccess = await Access.load(rlsDb, bob, undefined, [ocpmDoc.id]);
  const aliceGraph = new Objects(rlsDb, model, aliceAccess);

  const windowFrom = new Date(Date.now() - 60_000).toISOString();

  // Create 2 correlated Order+Payment+Shipment cases under real NOSUPERUSER NOBYPASSRLS!
  await rlsDb.withOwner(alice.owner, async () => {
    await aliceGraph.create({ type: 'Order', id: 'ord-A' }, { id: 'ord-A', status: 'Created' });
    await aliceGraph.create({ type: 'Payment', id: 'pay-A' }, { id: 'pay-A', status: 'Pending' });
    await aliceGraph.create({ type: 'Shipment', id: 'shp-A' }, { id: 'shp-A', status: 'Queued' });
    await aliceGraph.link({ type: 'HasPayment', from: { type: 'Order', id: 'ord-A' }, to: { type: 'Payment', id: 'pay-A' } });
    await aliceGraph.link({ type: 'HasShipment', from: { type: 'Order', id: 'ord-A' }, to: { type: 'Shipment', id: 'shp-A' } });
    await aliceGraph.edit({ type: 'Payment', id: 'pay-A' }, 1, { status: 'Authorized' });
    await aliceGraph.edit({ type: 'Shipment', id: 'shp-A' }, 1, { status: 'Packed' });
    await aliceGraph.edit({ type: 'Order', id: 'ord-A' }, 1, { status: 'Review' });
    await aliceGraph.edit({ type: 'Order', id: 'ord-A' }, 2, { status: 'Approved' });
    await aliceGraph.edit({ type: 'Order', id: 'ord-A' }, 3, { status: 'Completed' });

    await aliceGraph.create({ type: 'Order', id: 'ord-B' }, { id: 'ord-B', status: 'Created' });
    await aliceGraph.create({ type: 'Payment', id: 'pay-B' }, { id: 'pay-B', status: 'Pending' });
    await aliceGraph.create({ type: 'Shipment', id: 'shp-B' }, { id: 'shp-B', status: 'Queued' });
    await aliceGraph.link({ type: 'HasPayment', from: { type: 'Order', id: 'ord-B' }, to: { type: 'Payment', id: 'pay-B' } });
    await aliceGraph.link({ type: 'HasShipment', from: { type: 'Order', id: 'ord-B' }, to: { type: 'Shipment', id: 'shp-B' } });
    await aliceGraph.edit({ type: 'Shipment', id: 'shp-B' }, 1, { status: 'Packed' });
    await aliceGraph.edit({ type: 'Payment', id: 'pay-B' }, 1, { status: 'Authorized' });
    await aliceGraph.edit({ type: 'Order', id: 'ord-B' }, 1, { status: 'Review' });
    await aliceGraph.edit({ type: 'Order', id: 'ord-B' }, 2, { status: 'Rejected' });
    await aliceGraph.edit({ type: 'Order', id: 'ord-B' }, 3, { status: 'Completed' });
  });

  const windowTo = new Date(Date.now() + 60_000).toISOString();

  const liveReport = await mineOcpm(rlsDb, aliceAccess, model, {
    objectTypes: ['Order', 'Payment', 'Shipment'],
    linkPaths: [
      { fromType: 'Order', link: 'HasPayment', toType: 'Payment', forward: true },
      { fromType: 'Order', link: 'HasShipment', toType: 'Shipment', forward: true },
    ],
    from: windowFrom,
    to: windowTo,
    reference: referenceModel,
  });
  assert.equal(liveReport.totalCases, 2, 'Union-Find must correlate Order+Payment+Shipment into 2 multi-object cases');
  const linkedNames = [...new Set(liveReport.interactions.map(i => i.link).filter(l => l === 'HasPayment' || l === 'HasShipment'))].sort();
  assert.deepEqual(linkedNames, ['HasPayment', 'HasShipment'], 'Expected HasPayment and HasShipment link interactions');
  assert.ok(liveReport.interactions.length >= 2, 'Expected cross-object interactions including linked handoffs');
  assert.ok(liveReport.bottlenecks.every(b => b.p50Ms <= b.p90Ms && b.p90Ms <= b.p99Ms));
  assert.ok(liveReport.conformance, 'Expected conformance report');

  // Strict RLS isolation: bob (different owner under NOSUPERUSER NOBYPASSRLS) must see 0 of alice's cases!
  const bobReport = await mineOcpm(rlsDb, bobAccess, model, {
    objectTypes: ['Order', 'Payment', 'Shipment'],
    linkPaths: [
      { fromType: 'Order', link: 'HasPayment', toType: 'Payment', forward: true },
      { fromType: 'Order', link: 'HasShipment', toType: 'Shipment', forward: true },
    ],
    from: windowFrom,
    to: windowTo,
  });
  assert.equal(bobReport.totalCases, 0, 'NOSUPERUSER NOBYPASSRLS must isolate alice process cases from bob');
  assert.equal(bobReport.totalEvents, 0);

  // eventLimit enforcement
  await assert.rejects(
    () => mineOcpm(rlsDb, aliceAccess, model, {
      objectTypes: ['Order', 'Payment', 'Shipment'],
      linkPaths: [{ fromType: 'Order', link: 'HasPayment', toType: 'Payment', forward: true }],
      from: windowFrom,
      to: windowTo,
      eventLimit: 3,
    }),
    LimitExceededError,
  );

  // CBAC compartment enforcement
  await assert.rejects(
    () => mineOcpm(rlsDb, aliceAccess, model, {
      objectTypes: ['SecretCase'],
      linkPaths: [],
      from: windowFrom,
      to: windowTo,
    }),
    PermissionDenied,
  );
});

// ============================================================================
// 3. Compute Module Runner + Canary & Shadow Traffic Splitting
// ============================================================================

test('3. Compute Modules (pinned OCI digest, health probe, maxConcurrency, stop) & Canary/Shadow traffic splitting + regression detection', async t => {
  const f = await fixture();
  t.after(f.close);
  await initializeComputeRegistry(f.db);
  await setGrants(f.db, principal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  f.access = await Access.load(f.db, principal, undefined, [f.model.document.id]);

  // Local HTTP server simulating primary (v1), canary (v2), and shadow (v3) models
  let canaryFailMode = false;
  const server = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', c => chunks.push(c));
    req.on('end', () => {
      const urlPath = req.url ?? '/';
      if (req.method === 'GET' && urlPath === '/health') {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ ok: true }));
        return;
      }
      const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString('utf8')) as Record<string, unknown> : {};
      const modelDigest = (req.headers['x-mdn-model-artifact-digest'] as string | undefined)
        ?? (typeof body.modelArtifactDigest === 'string' ? body.modelArtifactDigest : null);

      if (urlPath === '/canary' && canaryFailMode) {
        res.writeHead(500, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'canary model regression boom' }));
        return;
      }
      const inputObj = (body.input && typeof body.input === 'object') ? body.input as Record<string, unknown> : body;
      const x = Number(inputObj.x ?? 1);
      res.writeHead(200, {
        'content-type': 'application/json',
        ...(modelDigest ? { 'x-mdn-served-model-digest': modelDigest } : {}),
      });
      res.end(JSON.stringify({ score: x * 2, route: urlPath === '/shadow' ? '/primary' : urlPath }));
    });
  });
  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  const port = (server.address() as AddressInfo).port;
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));

  // 3a. Compute Module Runner lifecycle, pinned OCI digest, healthCheck fallback, maxConcurrency, stop
  let releaseBlocker!: () => void;
  const blocker = new Promise<void>(r => { releaseBlocker = r; });
  let slowMode = false;
  const moduleRunner = new LocalComputeModuleRunner({
    allowLocalHttp: true,
    dnsLookup: async () => [{ address: '127.0.0.1', family: 4 }],
    handler: async (_ep, spec, input) => {
      if (slowMode) await blocker;
      return { doubled: Number(input.n ?? 0) * 2, image: spec.ociImage };
    },
  });
  const compute = new ComputeRegistry(f.db, {
    allowLocalHttp: true,
    dnsLookup: async () => [{ address: '127.0.0.1', family: 4 }],
    moduleRunner,
  });
  t.after(() => compute.close());

  // Unpinned OCI image tag (:latest) MUST be rejected!
  await assert.rejects(
    () => compute.register(f.access, f.model, {
      name: 'bad-module',
      kind: 'compute_module',
      endpointUrl: `http://127.0.0.1:${port}/module`,
      moduleSpec: {
        ociImage: 'registry.example.com/team/scorer:latest',
        cpuMillis: 500,
        memoryMb: 256,
        maxConcurrency: 2,
      },
    }),
    /ociImage|Invalid|sha256/i,
    'Unpinned OCI tag must be rejected for compute_module',
  );

  const pinnedImage = `registry.example.com/team/scorer@sha256:${sha256('scorer-v1')}`;
  const modEp = await compute.register(f.access, f.model, {
    name: 'risk-scorer-module',
    kind: 'compute_module',
    endpointUrl: `http://127.0.0.1:${port}/module`,
    moduleSpec: {
      ociImage: pinnedImage,
      cpuMillis: 1000,
      memoryMb: 512,
      maxConcurrency: 1,
      healthPath: '/health',
      envAllowlist: ['LOG_LEVEL'],
    },
  });
  assert.equal(modEp.kind, 'compute_module');
  assert.equal(modEp.moduleSpec?.ociImage, pinnedImage);

  // Health probe falls back to moduleRunner.healthCheck when healthUrl omitted
  const probe = await compute.probeEndpoint(f.access, f.model, { endpointId: modEp.id });
  assert.equal(probe.healthy, true);
  assert.equal(probe.statusCode, 200);

  // Normal invocation succeeds
  const modInv = await compute.invoke(f.access, f.model, {
    endpointId: modEp.id,
    input: { n: 21 },
  });
  assert.equal(modInv.status, 'succeeded');
  assert.deepEqual(modInv.result, { doubled: 42, image: pinnedImage });

  // maxConcurrency = 1 enforcement: concurrent second call fails cleanly
  slowMode = true;
  const firstPending = compute.invoke(f.access, f.model, { endpointId: modEp.id, input: { n: 1 } });
  await new Promise(r => setTimeout(r, 25));
  const secondOverflow = await compute.invoke(f.access, f.model, { endpointId: modEp.id, input: { n: 2 } });
  assert.equal(secondOverflow.status, 'failed');
  assert.match(secondOverflow.error ?? '', /maxConcurrency/i);
  slowMode = false;
  releaseBlocker();
  const firstDone = await firstPending;
  assert.equal(firstDone.status, 'succeeded');

  // Lifecycle status + stop
  const statusRunning = await compute.getComputeModuleStatus(f.access, f.model, modEp.id);
  assert.equal(statusRunning.instance?.state, 'running');
  assert.equal(statusRunning.instance?.activeConcurrency, 0);
  const stopped = await compute.stopComputeModule(f.access, f.model, modEp.id);
  assert.equal(stopped.stopped, true);
  const statusStopped = await compute.getComputeModuleStatus(f.access, f.model, modEp.id);
  assert.equal(statusStopped.instance?.state, 'stopped');

  // 3b. Canary & Shadow traffic splitting on an ml_model endpoint
  const mlEp = await compute.register(f.access, f.model, {
    name: 'fraud-classifier',
    kind: 'ml_model',
    endpointUrl: `http://127.0.0.1:${port}/primary`,
    healthUrl: `http://127.0.0.1:${port}/health`,
  });

  const primaryArt = await compute.registerModelArtifact(f.access, f.model, {
    modelName: 'fraud-net',
    modelVersion: '1.0.0',
    artifactDigest: sha256('fraud-net-v1'),
    artifactUri: 'oci://registry.example.com/fraud-net@sha256:' + sha256('fraud-net-v1'),
    artifactKind: 'onnx_model',
  });
  const canaryArt = await compute.registerModelArtifact(f.access, f.model, {
    modelName: 'fraud-net',
    modelVersion: '2.0.0-rc1',
    artifactDigest: sha256('fraud-net-v2'),
    artifactUri: 'oci://registry.example.com/fraud-net@sha256:' + sha256('fraud-net-v2'),
    artifactKind: 'onnx_model',
  });
  const shadowArt = await compute.registerModelArtifact(f.access, f.model, {
    modelName: 'fraud-net',
    modelVersion: '3.0.0-shadow',
    artifactDigest: sha256('fraud-net-v3'),
    artifactUri: 'oci://registry.example.com/fraud-net@sha256:' + sha256('fraud-net-v3'),
    artifactKind: 'onnx_model',
  });
  await compute.bindEndpointModel(f.access, f.model, {
    endpointId: mlEp.id,
    artifactId: primaryArt.id,
  });

  // Invalid weight sum (primary 60 + canary 30 = 90 !== 100) MUST fail
  await assert.rejects(
    () => compute.setEndpointTrafficSplit(f.access, f.model, {
      endpointId: mlEp.id,
      routes: [
        { artifactId: primaryArt.id, weight: 60, role: 'primary' },
        { artifactId: canaryArt.id, weight: 30, role: 'canary' },
      ],
    }),
    InvalidInput,
  );

  // LLM endpoint with uncleared canary model MUST fail closed via ModelEgress.decide!
  const llmGateway = new ModelEgressGateway({ db: f.db });
  const llmCompute = new ComputeRegistry(f.db, {
    allowLocalHttp: true,
    dnsLookup: async () => [{ address: '127.0.0.1', family: 4 }],
    modelEgress: llmGateway,
  });
  t.after(() => llmCompute.close());
  const llmEp = await llmCompute.register(f.access, f.model, {
    name: 'llm-router',
    kind: 'llm_model',
    endpointUrl: `http://127.0.0.1:${port}/primary`,
  });
  await setModelClearance(f.db, {
    owner: f.access.principal.owner,
    provider: 'compute_registry',
    model: 'fraud-net',
    active: true,
    clearance: { sensitivity: 'CONFIDENTIAL', compartments: [] },
  });
  const unclearedArt = await llmCompute.registerModelArtifact(f.access, f.model, {
    modelName: 'uncleared-llm',
    modelVersion: '1.0.0',
    artifactDigest: sha256('uncleared-llm-v1'),
    artifactUri: 'oci://registry.example.com/uncleared@sha256:' + sha256('uncleared-llm-v1'),
    artifactKind: 'weights_bundle',
  });
  await assert.rejects(
    () => llmCompute.setEndpointTrafficSplit(f.access, f.model, {
      endpointId: llmEp.id,
      routes: [
        { artifactId: primaryArt.id, weight: 80, role: 'primary' },
        { artifactId: unclearedArt.id, weight: 20, role: 'canary' },
      ],
    }),
    ModelEgressDenied,
  );

  // Configure valid 60% primary / 40% canary / 100% shadow split
  const splitEp = await compute.setEndpointTrafficSplit(f.access, f.model, {
    endpointId: mlEp.id,
    routingKeyField: 'customerId',
    routes: [
      { artifactId: primaryArt.id, weight: 60, role: 'primary', endpointUrl: `http://127.0.0.1:${port}/primary` },
      { artifactId: canaryArt.id, weight: 40, role: 'canary', endpointUrl: `http://127.0.0.1:${port}/canary` },
      { artifactId: shadowArt.id, weight: 100, role: 'shadow', endpointUrl: `http://127.0.0.1:${port}/shadow` },
    ],
  });
  assert.equal(splitEp.trafficSplit?.routes.length, 3);

  // Invoke deterministically across 20 keys + verify sticky routing on repeated key
  const sticky1 = await compute.invoke(f.access, f.model, {
    endpointId: mlEp.id,
    input: { customerId: 'cust-sticky', x: 7 },
  });
  const sticky2 = await compute.invoke(f.access, f.model, {
    endpointId: mlEp.id,
    input: { customerId: 'cust-sticky', x: 7 },
  });
  assert.equal(sticky1.modelArtifactDigest, sticky2.modelArtifactDigest, 'Deterministic routingKey must always map to same artifact');

  let primaryHits = 0;
  let canaryHits = 0;
  for (let i = 0; i < 20; i++) {
    const rec = await compute.invoke(f.access, f.model, {
      endpointId: mlEp.id,
      input: { customerId: `cust-${i}`, x: i + 1 },
    });
    assert.equal(rec.status, 'succeeded');
    if (rec.modelArtifactDigest === primaryArt.artifactDigest) primaryHits++;
    if (rec.modelArtifactDigest === canaryArt.artifactDigest) canaryHits++;
  }
  await compute.flushShadowTasks();

  assert.ok(primaryHits > 0 && canaryHits > 0, `Expected both primary (${primaryHits}) and canary (${canaryHits}) traffic`);
  const shadowInvocations = await compute.listComputeInvocationsPage(f.access, f.model, {
    endpointId: mlEp.id,
    modelArtifactDigest: shadowArt.artifactDigest,
    limit: 100,
  });
  assert.equal(shadowInvocations.items.length, 22, '100% shadow sampling must persist 22 async shadow invocations');
  assert.ok(shadowInvocations.items.every(inv => inv.trafficRole === 'shadow'));

  // Healthy canary comparison + shadow parity
  const healthyReport = await compute.compareCanaryOutcomes(f.access, f.model, {
    endpointId: mlEp.id,
    maxLatencyP95Ratio: 100,
  });
  assert.equal(healthyReport.verdict, 'healthy');
  assert.equal(healthyReport.primary.failed, 0);
  assert.equal(healthyReport.canary.failed, 0);
  assert.equal(healthyReport.shadowComparison.pairedCount, 22);
  assert.ok(healthyReport.shadowComparison.outputMatchRate !== null && healthyReport.shadowComparison.outputMatchRate > 0);

  // Flip canary into 500 error regression mode and verify automated regression detection!
  canaryFailMode = true;
  for (let i = 0; i < 15; i++) {
    await compute.invoke(f.access, f.model, {
      endpointId: mlEp.id,
      input: { customerId: `cust-reg-${i}`, x: i + 1 },
    });
  }
  await compute.flushShadowTasks();
  const regReport = await compute.compareCanaryOutcomes(f.access, f.model, {
    endpointId: mlEp.id,
    maxErrorRateDelta: 0.05,
  });
  assert.equal(regReport.verdict, 'regression', 'High canary error rate must trigger automated regression verdict');
  assert.ok(regReport.canary.errorRate > regReport.primary.errorRate + 0.05);
  assert.ok(regReport.reasons.length > 0);
});

// ============================================================================
// 4. Reactive WorkshopApp Schema/Persistence + Wave 2 services.ts Wiring
// ============================================================================

test('4. Reactive WorkshopApp DAG validation/cycle detection/CBAC redaction & Wave 2 services.ts wiring (OCPM, Canary, Compute Modules, optional Datasets/Media/FTS hooks)', async t => {
  const f = await fixture();
  t.after(f.close);
  await initializeSolutionPackages(f.db);
  await initializeComputeRegistry(f.db);

  const appDoc: OntologyDocument = {
    id: 'WorkshopWave2Ont',
    version: '1.0.0',
    interfaceTypes: [],
    dataSources: [],
    functionTypes: [],
    linkTypes: [],
    objectTypes: [
      {
        apiName: 'Invoice',
        displayName: 'Invoice',
        description: 'Billing invoice',
        primaryKey: 'id',
        titleProperty: 'customer',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          customer: { description: 'Customer', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string', enum: ['Open', 'Approved'] }, required: true },
          margin: {
            description: 'Classified finance margin',
            schema: { type: 'number' },
            required: false,
            classification: { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] },
          },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'ApproveInvoice',
        description: 'Approve an open invoice',
        objectParameters: { invoice: 'Invoice' },
        parameters: {
          type: 'object',
          required: ['invoice'],
          properties: { invoice: { type: 'object' } },
        },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'invoice' },
          expectedRevision: { parameter: 'invoice', path: ['revision'] },
          properties: { status: { literal: 'Approved' } },
        }],
        result: { type: 'Invoice', id: { parameter: 'invoice', path: ['id'] } },
      },
    ],
  };
  addProcessLogs(appDoc, [{ type: 'Invoice', property: 'status' }]);

  const metadata = new Metadata(f.db, appDoc.id);
  const caps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: appDoc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(appDoc, caps, publisher);

  await setGrants(f.db, principal.owner, [
    ...businessGrants(model),
    { resource: appDoc.id, permission: 'edit_definition' },
  ]);
  await grantMarkings(f.db, principal.owner, ['FINANCE']);
  const adminAccess = await Access.load(f.db, principal, undefined, [appDoc.id]);

  // Optional Wave 2 service stubs verifying exact contract wiring in ontologyServices
  const hookCalls: string[] = [];
  const stubDatasets = {
    createDataset: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('createDataset'); return { ok: 'createDataset', raw }; },
    listDatasets: async () => { hookCalls.push('listDatasets'); return { items: [] }; },
    getDataset: async (_a: Access, _m: unknown, id: string) => { hookCalls.push(`getDataset:${id}`); return { id }; },
    createBranch: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('createBranch'); return { raw }; },
    listBranches: async (_a: Access, _m: unknown, id: string) => { hookCalls.push(`listBranches:${id}`); return { items: [] }; },
    mergeBranch: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('mergeBranch'); return { raw }; },
    openTransaction: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('openTransaction'); return { raw }; },
    commitTransaction: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('commitTransaction'); return { raw }; },
    abortTransaction: async (_a: Access, _m: unknown, txId: string) => { hookCalls.push(`abortTransaction:${txId}`); return { txId }; },
    listTransactions: async (_a: Access, _m: unknown, id: string, branch?: string) => { hookCalls.push(`listTransactions:${id}:${branch ?? ''}`); return { items: [] }; },
    readBranchView: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('readBranchView'); return { raw }; },
    previewRows: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('previewRows'); return { raw }; },
    diffSchemas: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('diffSchemas'); return { raw }; },
  };
  const stubMediaSets = {
    createMediaSet: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('createMediaSet'); return { raw }; },
    listMediaSets: async () => { hookCalls.push('listMediaSets'); return { items: [] }; },
    getMediaSet: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('getMediaSet'); return { raw }; },
    uploadMediaItem: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('uploadMediaItem'); return { raw }; },
    commitMediaItem: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('commitMediaItem'); return { raw }; },
    getMediaItem: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('getMediaItem'); return { raw }; },
    listMediaItems: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('listMediaItems'); return { raw }; },
    deleteMediaItem: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('deleteMediaItem'); return { raw }; },
  };
  const stubFts = {
    search: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('ftsSearch'); return { hits: [], raw }; },
    reindex: async (_a: Access, _m: unknown, raw: unknown) => { hookCalls.push('ftsReindex'); return { reindexed: true, raw }; },
  };

  const effects = new Effects(f.db, new Map());
  const actions = new Actions(f.db, caps.functions, effects);
  const services = ontologyServices(
    f.db,
    metadata,
    { ...caps, projectTaskResult: (v: unknown) => v },
    caps.functions,
    effects,
    actions,
    appDoc.id,
    {
      datasets: stubDatasets,
      mediaSets: stubMediaSets,
      fullTextSearch: stubFts,
    },
  );

  // Verify all Wave 2 services are registered
  for (const op of [
    'ocpm_mine',
    'set_endpoint_traffic_split',
    'compare_canary_outcomes',
    'get_compute_module_status',
    'stop_compute_module',
    'save_workshop_app',
    'list_workshop_apps',
    'create_dataset',
    'list_datasets',
    'get_dataset',
    'create_dataset_branch',
    'list_dataset_branches',
    'merge_dataset_branch',
    'open_dataset_transaction',
    'commit_dataset_transaction',
    'abort_dataset_transaction',
    'list_dataset_transactions',
    'read_dataset_view',
    'preview_dataset_rows',
    'diff_dataset_schemas',
    'create_media_set',
    'list_media_sets',
    'get_media_set',
    'upload_media_item',
    'commit_media_item',
    'get_media_item',
    'list_media_items',
    'delete_media_item',
    'full_text_search',
    'reindex_full_text_search',
  ]) {
    assert.ok(services.has(op), `Expected Wave 2 service "${op}" to be registered`);
  }

  // 4a. Save & list valid multi-widget reactive WorkshopApp
  const saved = await services.get('save_workshop_app')!.invoke(principal, {
    id: 'invoice-cockpit',
    title: 'Invoice Cockpit',
    version: '1.0.0',
    description: 'Reactive invoice triage app',
    variables: [
      { name: 'invoiceFilter', kind: 'filter', objectType: 'Invoice', defaultValue: {} },
      {
        name: 'invoices',
        kind: 'objectSet',
        objectType: 'Invoice',
        filterVar: 'invoiceFilter',
        orderBy: { property: 'customer', direction: 'asc' },
        limit: 100,
      },
      { name: 'selectedInvoice', kind: 'objectRef', objectType: 'Invoice' },
      { name: 'invoiceCount', kind: 'derived', expression: { op: 'count', source: 'invoices' } },
      { name: 'totalMargin', kind: 'derived', expression: { op: 'sum', source: 'invoices', property: 'margin' } },
    ],
    widgets: [
      {
        id: 'filters',
        title: 'Filter Invoices',
        kind: 'filter-bar',
        objectType: 'Invoice',
        bindings: {},
        outputs: { filter: 'invoiceFilter' },
        config: { filterFields: ['customer', 'status', 'margin'] },
      },
      {
        id: 'table',
        title: 'Invoices',
        kind: 'table',
        objectType: 'Invoice',
        columns: ['id', 'customer', 'status', 'margin'],
        bindings: { input: 'invoices' },
        outputs: { selected: 'selectedInvoice' },
        config: { pageSize: 25 },
      },
      {
        id: 'kpi-count',
        title: 'Total Invoices',
        kind: 'metric-card',
        bindings: { value: 'invoiceCount' },
        config: { format: 'number' },
      },
      {
        id: 'kpi-margin',
        title: 'Total Margin (Classified)',
        kind: 'metric-card',
        bindings: { value: 'totalMargin' },
        config: { format: 'currency', unit: 'USD' },
      },
      {
        id: 'approve-btn',
        title: 'Approve Selected',
        kind: 'action-button',
        action: 'ApproveInvoice',
        bindings: { target: 'selectedInvoice' },
        config: { label: 'Approve', refreshVars: ['invoices'] },
      },
    ],
    layout: { columns: 12, gap: 16 },
  }) as { installationId: string; id: string; variableOrder: string[]; packageDigest: string };

  assert.equal(saved.id, 'invoice-cockpit');
  assert.ok(saved.variableOrder.indexOf('invoiceFilter') < saved.variableOrder.indexOf('invoices'));
  assert.ok(saved.variableOrder.indexOf('invoices') < saved.variableOrder.indexOf('invoiceCount'));

  // Backward compatibility: installed_solution_views must NOT return workshop-app rows
  const legacyViews = await installedSolutionViews(f.db, adminAccess, model);
  assert.equal(legacyViews.items.length, 0, 'installedSolutionViews must remain 100% isolated from customer_id=workshop-app');

  // Admin with FINANCE + write sees all 5 widgets and all columns including margin
  const adminApps = await listWorkshopApps(f.db, adminAccess, model);
  assert.equal(adminApps.items.length, 1);
  assert.equal(adminApps.items[0]!.app.widgets.length, 5);
  assert.ok(adminApps.items[0]!.app.widgets.find(w => w.id === 'table')!.columns!.includes('margin'));

  // Read-only principal (same owner, revoked FINANCE marking + read-only scope) gets CBAC & Action redaction!
  await grantMarkings(f.db, principal.owner, []);
  const readOnlyPrincipal: Principal = { owner: principal.owner, scopes: ['ontology:read'] };
  const readOnlyAccess = await Access.load(f.db, readOnlyPrincipal, undefined, [appDoc.id]);
  const analystApps = await listWorkshopApps(f.db, readOnlyAccess, model);
  assert.equal(analystApps.items.length, 1);
  const redactedApp = analystApps.items[0]!.app;
  assert.equal(redactedApp.variables.some(v => v.name === 'totalMargin'), false, 'Derived var touching classified margin must be pruned');
  assert.equal(redactedApp.widgets.some(w => w.id === 'kpi-margin'), false, 'Widget bound to pruned classified var must be removed');
  assert.equal(redactedApp.widgets.some(w => w.id === 'approve-btn'), false, 'Action button must be removed for read-only principal');
  assert.equal(
    redactedApp.widgets.find(w => w.id === 'table')!.columns!.includes('margin'),
    false,
    'Classified margin column must be stripped from table widget',
  );
  assert.equal(
    redactedApp.widgets.find(w => w.id === 'filters')!.config!.filterFields!.includes('margin'),
    false,
    'Classified margin filterField must be stripped from filter-bar widget',
  );

  // Restore FINANCE marking for subsequent calls
  await grantMarkings(f.db, principal.owner, ['FINANCE']);

  // Cycle detection: varA <-> varB MUST fail closed with InvalidInput
  await assert.rejects(
    () => saveWorkshopApp(f.db, adminAccess, model, {
      id: 'cyclic-app',
      title: 'Cyclic App',
      variables: [
        { name: 'varA', kind: 'derived', dependsOn: ['varB'], expression: { op: 'coalesce', args: ['varB'] } },
        { name: 'varB', kind: 'derived', dependsOn: ['varA'], expression: { op: 'coalesce', args: ['varA'] } },
      ],
      widgets: [{ id: 'w1', title: 'W1', kind: 'metric-card', bindings: { value: 'varA' } }],
    }),
    InvalidInput,
    'Variable dependency cycle must be rejected with InvalidInput',
  );

  // Unknown property reference MUST fail closed with InvalidInput
  await assert.rejects(
    () => saveWorkshopApp(f.db, adminAccess, model, {
      id: 'bad-prop-app',
      title: 'Bad Prop App',
      variables: [{ name: 'inv', kind: 'objectSet', objectType: 'Invoice' }],
      widgets: [{ id: 't1', title: 'Table', kind: 'table', objectType: 'Invoice', columns: ['nonExistentCol'], bindings: { input: 'inv' } }],
    }),
    InvalidInput,
  );

  // 4b. Invoke ocpm_mine and optional Datasets/MediaSets/FTS hooks via ontologyServices
  const ocpmSvcRes = await services.get('ocpm_mine')!.invoke(principal, {
    objectTypes: ['Invoice'],
    linkPaths: [],
    from: new Date(Date.now() - 60_000).toISOString(),
    to: new Date(Date.now() + 60_000).toISOString(),
  }) as { totalCases: number };
  assert.equal(ocpmSvcRes.totalCases, 0);

  await services.get('create_dataset')!.invoke(principal, { name: 'orders_ds' });
  await services.get('get_dataset')!.invoke(principal, { datasetId: 'ds-123' });
  await services.get('list_dataset_transactions')!.invoke(principal, { datasetId: 'ds-123', branch: 'main' });
  await services.get('create_media_set')!.invoke(principal, { name: 'manuals' });
  await services.get('full_text_search')!.invoke(principal, { query: 'engine' });
  await services.get('reindex_full_text_search')!.invoke(principal, {});

  assert.deepEqual(hookCalls, [
    'createDataset',
    'getDataset:ds-123',
    'listTransactions:ds-123:main',
    'createMediaSet',
    'ftsSearch',
    'ftsReindex',
  ]);
});

// ============================================================================
// 5. Verifier Security & Correctness Regression Suite (Findings 1–4)
// ============================================================================

test('5. Verifier regressions: OCPM parent row/cell/property/scenario/doc-CBAC auth, healthPath SSRF guard, traffic_role isolation, and WorkshopApp inherited objectType & filterEquals CBAC', async t => {
  const f = await fixture();
  t.after(f.close);
  await initializeComputeRegistry(f.db);
  await initializeSolutionPackages(f.db);

  // --- 5.1 Finding 1: OCPM property denial, doc classification, Scenario rejection, parent row/dynamic-CBAC/cell filtering ---
  const ocpmSecDoc: OntologyDocument = {
    id: 'OcpmSecOnt',
    version: '1.0.0',
    interfaceTypes: [scenarioInterface],
    dataSources: [],
    functionTypes: [],
    linkTypes: [],
    actionTypes: [...scenarioReviewDefinitions],
    objectTypes: [
      {
        apiName: 'Ticket',
        displayName: 'Ticket',
        description: 'Governed ticket with row policy, dynamic classification, and cell-guarded status',
        primaryKey: 'id',
        titleProperty: 'id',
        classificationProperty: 'rowClass',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
          tier: { description: 'Tier', schema: { type: 'string' }, required: true },
          rowClass: { description: 'Dynamic row classification', schema: { type: 'object' }, required: false },
          status: {
            description: 'Ticket status',
            schema: { type: 'string', enum: ['Open', 'Triaged', 'Closed'] },
            required: true,
          },
        },
      },
      scenarioObjectType,
    ],
  };
  addProcessLogs(ocpmSecDoc, [{ type: 'Ticket', property: 'status' }]);

  const ocpmMeta = new Metadata(f.db, ocpmSecDoc.id);
  const ocpmCaps = assembleRuntime(f.db, [], new Map(), new Map());
  await setGrants(f.db, 'publisher', [{ resource: ocpmSecDoc.id, permission: 'manage_definition' }]);
  const ocpmPub = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const ocpmModel = await ocpmMeta.publish(ocpmSecDoc, ocpmCaps, ocpmPub);

  await setGrants(f.db, principal.owner, businessGrants(ocpmModel));
  await grantMarkings(f.db, principal.owner, ['SECRET_ROW']);
  const seedAccess = await Access.load(f.db, principal, undefined, [ocpmSecDoc.id]);
  const seedGraph = new Objects(f.db, ocpmModel, seedAccess);

  const winFrom = new Date(Date.now() - 60_000).toISOString();
  // Ticket 1: visible US standard row with public classification
  await seedGraph.create({ type: 'Ticket', id: 'tk-visible' }, {
    id: 'tk-visible', region: 'US', tier: 'standard',
    rowClass: { sensitivity: 'INTERNAL', compartments: [] }, status: 'Open',
  });
  await seedGraph.edit({ type: 'Ticket', id: 'tk-visible' }, 1, { status: 'Triaged' });
  // Ticket 2: row-policy denied (region = 'EU')
  await seedGraph.create({ type: 'Ticket', id: 'tk-denied-row' }, {
    id: 'tk-denied-row', region: 'EU', tier: 'standard',
    rowClass: { sensitivity: 'INTERNAL', compartments: [] }, status: 'Open',
  });
  await seedGraph.edit({ type: 'Ticket', id: 'tk-denied-row' }, 1, { status: 'Closed' });
  // Ticket 3: dynamic classificationProperty requires SECRET_ROW compartment
  await seedGraph.create({ type: 'Ticket', id: 'tk-denied-cbac' }, {
    id: 'tk-denied-cbac', region: 'US', tier: 'standard',
    rowClass: { sensitivity: 'RESTRICTED', compartments: ['SECRET_ROW'] }, status: 'Open',
  });
  await seedGraph.edit({ type: 'Ticket', id: 'tk-denied-cbac' }, 1, { status: 'Closed' });
  // Ticket 4: cell-policy denied on status (tier = 'vip' fails cell policy tier === 'standard')
  await seedGraph.create({ type: 'Ticket', id: 'tk-denied-cell' }, {
    id: 'tk-denied-cell', region: 'US', tier: 'vip',
    rowClass: { sensitivity: 'INTERNAL', compartments: [] }, status: 'Open',
  });
  await seedGraph.edit({ type: 'Ticket', id: 'tk-denied-cell' }, 1, { status: 'Closed' });
  const winTo = new Date(Date.now() + 60_000).toISOString();

  // Install parent ObjectPolicy: row read requires region === 'US', cell read on status requires tier === 'standard'
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'Ticket', $2)`,
    [
      ocpmSecDoc.id,
      objectPolicySchema.parse({
        read: { all: [{ property: 'region', op: 'equals', value: 'US' }] },
        properties: {
          status: { all: [{ property: 'tier', op: 'equals', value: 'standard' }] },
        },
      }),
    ],
  );
  // Revoke SECRET_ROW marking so tk-denied-cbac must be filtered out
  await grantMarkings(f.db, principal.owner, []);
  const filteredAccess = await Access.load(f.db, principal, undefined, [ocpmSecDoc.id]);

  // Scenario model MUST be rejected with Conflict
  const scenarios = new Scenarios(f.db);
  const sc = await scenarios.create(filteredAccess, ocpmModel, { name: 'OCPM Scenario Reject', requestId: randomUUID() });
  const scModel = await scenarios.view(filteredAccess, ocpmModel, sc.id);
  await assert.rejects(
    () => mineOcpm(f.db, filteredAccess, scModel, { objectTypes: ['Ticket'], linkPaths: [], from: winFrom, to: winTo }),
    Conflict,
    'mineOcpm must reject Scenario views with Conflict',
  );

  // Only tk-visible may appear in OCPM cases; tk-denied-row, tk-denied-cbac, tk-denied-cell MUST be excluded!
  const parentFiltered = await mineOcpm(f.db, filteredAccess, ocpmModel, {
    objectTypes: ['Ticket'],
    linkPaths: [],
    from: winFrom,
    to: winTo,
  });
  assert.equal(parentFiltered.totalCases, 1, 'Parent row policy, dynamic classificationProperty, and cell policy must filter unreadable tickets');
  assert.deepEqual(parentFiltered.cases.map(c => c.caseId), ['Ticket:tk-visible']);

  // Property-security denial on Ticket.status MUST throw PermissionDenied (never silently ignored!)
  await f.db.query(
    `INSERT INTO ${f.db.schema}.property_security(ontology, type, property) VALUES ($1, 'Ticket', 'status')`,
    [ocpmSecDoc.id],
  );
  // Grant everything EXCEPT view_property on Ticket/status
  const grantsWithoutStatus = businessGrants(ocpmModel).filter(
    g => !(g.permission === 'view_property' && g.resource === `${ocpmSecDoc.id}/property/Ticket/status`),
  );
  await setGrants(f.db, principal.owner, grantsWithoutStatus);
  const noPropAccess = await Access.load(f.db, principal, undefined, [ocpmSecDoc.id]);
  await assert.rejects(
    () => mineOcpm(f.db, noPropAccess, ocpmModel, { objectTypes: ['Ticket'], linkPaths: [], from: winFrom, to: winTo }),
    PermissionDenied,
    'mineOcpm must fail closed with PermissionDenied when state property view_property is denied',
  );

  // Ontology-level document.classification compartment denial MUST throw PermissionDenied
  const docClassOnt: OntologyDocument = {
    id: 'OcpmDocClassOnt',
    version: '1.0.0',
    classification: { sensitivity: 'CONFIDENTIAL', compartments: ['ONT_SECRET'] },
    interfaceTypes: [],
    dataSources: [],
    functionTypes: [],
    linkTypes: [],
    actionTypes: [],
    objectTypes: [{
      apiName: 'CaseObj',
      displayName: 'CaseObj',
      description: 'Case',
      primaryKey: 'id',
      titleProperty: 'id',
      interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        status: { description: 'Status', schema: { type: 'string', enum: ['A', 'B'] }, required: true },
      },
    }],
  };
  addProcessLogs(docClassOnt, [{ type: 'CaseObj', property: 'status' }]);
  const dcMeta = new Metadata(f.db, docClassOnt.id);
  await setGrants(f.db, 'publisher', [{ resource: docClassOnt.id, permission: 'manage_definition' }]);
  const dcPub = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const dcModel = await dcMeta.publish(docClassOnt, ocpmCaps, dcPub);
  await setGrants(f.db, principal.owner, businessGrants(dcModel));
  const unmarkedDocAccess = await Access.load(f.db, principal, undefined, [docClassOnt.id]);
  await assert.rejects(
    () => mineOcpm(f.db, unmarkedDocAccess, dcModel, { objectTypes: ['CaseObj'], linkPaths: [], from: winFrom, to: winTo }),
    PermissionDenied,
    'mineOcpm must enforce ontology-level document.classification CBAC',
  );

  // --- 5.2 Finding 2: computeModuleSpecSchema.healthPath protocol-relative SSRF / origin hijack ---
  await setGrants(f.db, principal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  const compAccess = await Access.load(f.db, principal, undefined, [f.model.document.id]);
  const compute = new ComputeRegistry(f.db, {
    allowLocalHttp: true,
    dnsLookup: async () => [{ address: '127.0.0.1', family: 4 }],
  });
  t.after(() => compute.close());
  const validImage = `registry.example.com/team/mod@sha256:${sha256('mod-ssrf-test')}`;

  for (const badPath of ['//evil.com/health', '/../admin', '/v1/../secret', '/v1/..']) {
    await assert.rejects(
      () => compute.register(compAccess, f.model, {
        name: 'ssrf-mod',
        kind: 'compute_module',
        endpointUrl: 'http://127.0.0.1:9999/run',
        moduleSpec: { ociImage: validImage, healthPath: badPath },
      }),
      /healthPath|single-slash|origin/i,
      `Expected malicious healthPath "${badPath}" to be rejected`,
    );
    assert.throws(() => resolveComputeModuleHealthUrl('https://api.internal.example/v1/run', badPath));
  }
  assert.equal(
    resolveComputeModuleHealthUrl('https://api.internal.example/v1/run', '/health'),
    'https://api.internal.example/health',
  );

  // --- 5.3 Finding 3: compareCanaryOutcomes strict traffic_role separation (reused/promoted artifact never mixes roles) ---
  let hitCount = 0;
  const splitServer = http.createServer((req, res) => {
    const chunks: Buffer[] = [];
    req.on('data', c => chunks.push(c));
    req.on('end', () => {
      hitCount++;
      const role = req.headers['x-mdn-traffic-role'];
      const digestHdr = req.headers['x-mdn-model-artifact-digest'] as string | undefined;
      if (role === 'canary') {
        res.writeHead(500, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'canary role failure' }));
        return;
      }
      res.writeHead(200, {
        'content-type': 'application/json',
        ...(digestHdr ? { 'x-mdn-served-model-digest': digestHdr } : {}),
      });
      res.end(JSON.stringify({ ok: true, hitCount }));
    });
  });
  await new Promise<void>(r => splitServer.listen(0, '127.0.0.1', r));
  const splitPort = (splitServer.address() as AddressInfo).port;
  t.after(() => new Promise<void>(r => splitServer.close(() => r())));

  const roleEp = await compute.register(compAccess, f.model, {
    name: 'role-isolation-ep',
    kind: 'ml_model',
    endpointUrl: `http://127.0.0.1:${splitPort}/infer`,
  });
  const sharedArt = await compute.registerModelArtifact(compAccess, f.model, {
    modelName: 'shared-model',
    modelVersion: '1.0.0',
    artifactDigest: sha256('shared-model-v1'),
    artifactUri: 'oci://registry.example.com/shared@sha256:' + sha256('shared-model-v1'),
    artifactKind: 'onnx_model',
  });
  const otherArt = await compute.registerModelArtifact(compAccess, f.model, {
    modelName: 'shared-model',
    modelVersion: '2.0.0',
    artifactDigest: sha256('shared-model-v2'),
    artifactUri: 'oci://registry.example.com/shared@sha256:' + sha256('shared-model-v2'),
    artifactKind: 'onnx_model',
  });
  // First invoke sharedArt as a normal primary (traffic_role IS NULL) -> succeeds
  await compute.bindEndpointModel(compAccess, f.model, { endpointId: roleEp.id, artifactId: sharedArt.id });
  const preSplit1 = await compute.invoke(compAccess, f.model, { endpointId: roleEp.id, input: { v: 1 } });
  const preSplit2 = await compute.invoke(compAccess, f.model, { endpointId: roleEp.id, input: { v: 2 } });
  assert.equal(preSplit1.status, 'succeeded');
  assert.equal(preSplit2.status, 'succeeded');

  // Now put sharedArt in the CANARY slot (0% primary / 100% canary) where canary fails with 500
  await compute.setEndpointTrafficSplit(compAccess, f.model, {
    endpointId: roleEp.id,
    routes: [
      { artifactId: otherArt.id, weight: 0, role: 'primary' },
      { artifactId: sharedArt.id, weight: 100, role: 'canary' },
    ],
  });
  const canaryFail = await compute.invoke(compAccess, f.model, { endpointId: roleEp.id, input: { v: 3 } });
  assert.equal(canaryFail.status, 'failed');

  // compareCanaryOutcomes MUST count ONLY canary-role invocations for canary (1 failed, 0 succeeded — NOT the 2 prior NULL/primary rows!)
  const roleReport = await compute.compareCanaryOutcomes(compAccess, f.model, { endpointId: roleEp.id });
  assert.equal(roleReport.canary.invocationCount, 1, 'Canary stats must filter by traffic_role="canary" and not mix prior primary/NULL invocations');
  assert.equal(roleReport.canary.failed, 1);
  assert.equal(roleReport.canary.errorRate, 1);

  // --- 5.4 Finding 4: WorkshopApp inherited widget objectType & filterEquals validation + CBAC redaction ---
  const wsDoc: OntologyDocument = {
    id: 'WorkshopFinding4Ont',
    version: '1.0.0',
    interfaceTypes: [],
    dataSources: [],
    functionTypes: [],
    linkTypes: [],
    actionTypes: [],
    objectTypes: [{
      apiName: 'Deal',
      displayName: 'Deal',
      description: 'Commercial deal',
      primaryKey: 'id',
      titleProperty: 'title',
      interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        secretCommission: {
          description: 'Classified commission',
          schema: { type: 'number' },
          required: false,
          classification: { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] },
        },
      },
    }],
  };
  const wsMeta = new Metadata(f.db, wsDoc.id);
  await setGrants(f.db, 'publisher', [{ resource: wsDoc.id, permission: 'manage_definition' }]);
  const wsPub = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const wsModel = await wsMeta.publish(wsDoc, ocpmCaps, wsPub);
  await setGrants(f.db, principal.owner, [
    ...businessGrants(wsModel),
    { resource: wsDoc.id, permission: 'edit_definition' },
  ]);
  await grantMarkings(f.db, principal.owner, ['FINANCE']);
  const wsAdmin = await Access.load(f.db, principal, undefined, [wsDoc.id]);

  // Reject widget with OMITTED objectType referencing unknown column via bound objectSet variable!
  await assert.rejects(
    () => saveWorkshopApp(f.db, wsAdmin, wsModel, {
      id: 'bad-untyped-table',
      title: 'Bad Untyped Table',
      variables: [{ name: 'deals', kind: 'objectSet', objectType: 'Deal' }],
      widgets: [{
        id: 't1',
        title: 'Deals',
        kind: 'table',
        columns: ['id', 'nonExistentField'],
        bindings: { input: 'deals' },
      }],
    }),
    InvalidInput,
    'Widget omitting objectType must still validate columns against bound objectSet variable objectType',
  );

  // Reject filterEquals variable referencing unknown property consumed via filterVar!
  await assert.rejects(
    () => saveWorkshopApp(f.db, wsAdmin, wsModel, {
      id: 'bad-filter-equals',
      title: 'Bad FilterEquals',
      variables: [
        { name: 'badFilter', kind: 'derived', expression: { op: 'filterEquals', property: 'ghostProp', value: 'x' } },
        { name: 'deals', kind: 'objectSet', objectType: 'Deal', filterVar: 'badFilter' },
      ],
      widgets: [{ id: 't1', title: 'Deals', kind: 'table', columns: ['id'], bindings: { input: 'deals' } }],
    }),
    InvalidInput,
    'filterEquals variable consumed via filterVar must validate property against consumer objectSet objectType',
  );

  // Save valid app with: (a) untyped table referencing classified secretCommission,
  // (b) untyped chart referencing yField: secretCommission, and (c) filterEquals on secretCommission
  await saveWorkshopApp(f.db, wsAdmin, wsModel, {
    id: 'inherited-cbac-app',
    title: 'Inherited CBAC App',
    variables: [
      { name: 'allDeals', kind: 'objectSet', objectType: 'Deal' },
      { name: 'secretFilter', kind: 'derived', expression: { op: 'filterEquals', property: 'secretCommission', value: 100 } },
      { name: 'secretFilteredDeals', kind: 'objectSet', objectType: 'Deal', filterVar: 'secretFilter' },
    ],
    widgets: [
      {
        id: 'untyped-table',
        title: 'Deals Table (No Explicit Widget objectType)',
        kind: 'table',
        columns: ['id', 'title', 'secretCommission'],
        bindings: { input: 'allDeals' },
      },
      {
        id: 'untyped-chart',
        title: 'Secret Commission Chart (No Explicit Widget objectType)',
        kind: 'chart',
        bindings: { input: 'allDeals' },
        config: { chartType: 'bar', xField: 'title', yField: 'secretCommission', aggOp: 'sum' },
      },
      {
        id: 'filtered-table',
        title: 'Secret-Filtered Deals',
        kind: 'table',
        columns: ['id', 'title'],
        bindings: { input: 'secretFilteredDeals' },
      },
    ],
  });

  // Unmarked analyst MUST see: secretCommission stripped from untyped-table, untyped-chart dropped,
  // and secretFilter + secretFilteredDeals + filtered-table pruned!
  await grantMarkings(f.db, principal.owner, []);
  const wsUnmarked = await Access.load(f.db, { owner: principal.owner, scopes: ['ontology:read'] }, undefined, [wsDoc.id]);
  const redacted = await listWorkshopApps(f.db, wsUnmarked, wsModel);
  assert.equal(redacted.items.length, 1);
  const app = redacted.items[0]!.app;
  assert.equal(app.variables.some(v => v.name === 'secretFilter'), false, 'filterEquals on classified prop must be pruned');
  assert.equal(app.variables.some(v => v.name === 'secretFilteredDeals'), false, 'objectSet depending on pruned filterVar must be pruned');
  assert.equal(app.widgets.some(w => w.id === 'filtered-table'), false, 'Widget bound to pruned secretFilteredDeals must be removed');
  assert.equal(app.widgets.some(w => w.id === 'untyped-chart'), false, 'Untyped chart referencing classified yField must be removed');
  const untypedTable = app.widgets.find(w => w.id === 'untyped-table');
  assert.ok(untypedTable, 'Untyped table with remaining readable columns should survive');
  assert.deepEqual(untypedTable.columns, ['id', 'title'], 'Classified column must be stripped even when widget omits objectType');
});
