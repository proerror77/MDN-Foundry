import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import type { Principal } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { flushFunctionInvocations, FunctionInvocations } from '../packages/runtime/function-invocations.js';
import {
  compactIndexTransactionPayloads,
  compactSupersededPipelineOutcomes,
} from '../packages/runtime/log-retention.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { scenarioEvaluationTimeoutMs } from '../packages/runtime/scenario-evaluation.js';
import { initializeSemantic, SemanticSearch } from '../packages/runtime/semantic.js';
import { compactOperationalStorage } from '../packages/runtime/snapshot-retention.js';
import type { VersionedFunction } from '../packages/runtime/functions.js';

const publisher: Principal = {
  owner: 'user:pub-155',
  scopes: ['ontology:read', 'ontology:write', 'ontology:publish', 'ontology:admin'],
};
const operator: Principal = {
  owner: 'user:op-155',
  scopes: ['ontology:read', 'ontology:write'],
};

async function createIsolatedDb() {
  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection, 'EIGOS_TEST_DATABASE_URL is required');
  const schema = `eigos_155_${randomUUID().replace(/-/g, '').slice(0, 12)}`;
  const db = new Database(connection, schema);
  await initializeDatabase(db);
  await initializeSemantic(db);
  return {
    db,
    schema,
    async cleanup() {
      await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
      await db.close();
    },
  };
}

function buildOntology155(): OntologyDocument {
  return {
    id: 'FoundryOpt155',
    version: '1.0.0',
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'Account',
        displayName: 'Account',
        description: 'Account with structured linked.where derived properties and local coalesce/case',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          baseScore: { description: 'Base score', schema: { type: 'number' }, required: true },
          overrideScore: { description: 'Optional override score', schema: { type: 'number' }, required: false },
          effectiveScore: {
            description: 'Local coalesce over stored scores',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'coalesce',
              value: { op: 'property', property: 'overrideScore' },
              fallback: { op: 'property', property: 'baseScore' },
            },
          },
          scoreBand: {
            description: 'Local case over effectiveScore (zero-PG-readback Kernel Arrow hydration)',
            schema: { type: 'string', enum: ['gold', 'silver', 'bronze'] },
            required: false,
            derived: {
              op: 'case',
              branches: [
                {
                  when: { op: 'compare', comparator: 'gte', left: { op: 'property', property: 'effectiveScore' }, right: { op: 'literal', value: 80 } },
                  then: { op: 'literal', value: 'gold' },
                },
                {
                  when: { op: 'compare', comparator: 'gte', left: { op: 'property', property: 'effectiveScore' }, right: { op: 'literal', value: 50 } },
                  then: { op: 'literal', value: 'silver' },
                },
              ],
              else: { op: 'literal', value: 'bronze' },
            },
          },
          activeDealCount: {
            description: 'Count of non-closed deals using NOT(IN(...)) structured predicate',
            schema: { type: 'integer', minimum: 0 },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'deals' }],
              aggregate: 'count',
              where: { op: 'not', predicate: { op: 'in', field: 'stage', values: ['won', 'lost'] } },
            },
          },
          openPipelineAmount: {
            description: 'Sum of non-closed deal amounts with coalesce 0 fallback',
            schema: { type: 'number', minimum: 0 },
            required: false,
            derived: {
              op: 'coalesce',
              value: {
                op: 'linked',
                path: [{ link: 'deals' }],
                aggregate: 'sum',
                property: 'amount',
                where: { op: 'not', predicate: { op: 'in', field: 'stage', values: ['won', 'lost'] } },
              },
              fallback: { op: 'literal', value: 0 },
            },
          },
          midMarketActiveCount: {
            description: 'Count of open deals with 50k <= amount < 500k using ALL(gte, lt, ne)',
            schema: { type: 'integer', minimum: 0 },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'deals' }],
              aggregate: 'count',
              where: {
                op: 'all',
                predicates: [
                  { op: 'gte', field: 'amount', value: 50_000 },
                  { op: 'lt', field: 'amount', value: 500_000 },
                  { op: 'ne', field: 'stage', value: 'lost' },
                  { op: 'ne', field: 'stage', value: 'won' },
                ],
              },
            },
          },
        },
        interfaces: {},
      },
      {
        apiName: 'Deal',
        displayName: 'Deal',
        description: 'Commercial deal linked to an Account',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          stage: { description: 'Stage', schema: { type: 'string', enum: ['lead', 'proposal', 'negotiation', 'won', 'lost'] }, required: true },
          amount: { description: 'Amount', schema: { type: 'number', minimum: 0 }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Article',
        displayName: 'Article',
        description: 'Searchable article for Rust Kernel SIMD vector search',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
          body: { description: 'Body', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'DealAccount',
        description: 'Deal belongs to Account',
        from: { type: 'Deal', name: 'account', cardinality: 'one' },
        to: { type: 'Account', name: 'deals', cardinality: 'many' },
      },
    ],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };
}

function deterministicEmbed8(text: string): number[] {
  const lower = text.toLowerCase();
  return [
    lower.includes('rust') ? 1.0 : 0.05,
    lower.includes('vector') ? 1.0 : 0.05,
    lower.includes('simd') ? 1.0 : 0.05,
    lower.includes('ontology') ? 1.0 : 0.05,
    lower.includes('pipeline') ? 1.0 : 0.05,
    lower.includes('storage') ? 1.0 : 0.05,
    lower.includes('apollo') ? 1.0 : 0.05,
    lower.includes('finance') ? 1.0 : 0.05,
  ];
}

test('155.1 batched function_invocations rollup and lock-safe online operational storage compaction', async () => {
  const { db, schema, cleanup } = await createIsolatedDb();
  try {
    const doc = buildOntology155();
    const metadata = new Metadata(db, doc.id);
    const runtime = assembleRuntime(db, doc.functionTypes, new Map(), new Map());
    await setGrants(db, publisher.owner, [{ resource: doc.id, permission: 'manage_definition' }]);
    const pubAccess = await Access.load(db, publisher);
    const model = await metadata.publish(doc, runtime, pubAccess);

    const inv = new FunctionInvocations(db);
    // 1. Record 1 batched invocation representing 500 transformed rows + 1 regular row
    inv.recordBatch(model, 'NormalizePipelineRow', '1.0.0', operator, {
      startedAt: new Date(Date.now() - 30 * 86_400_000),
      durationMs: 42,
      rowCount: 500,
      failedCount: 3,
      errorCode: null,
    });
    inv.recordBatch(model, 'KeepRecentQuery', '1.0.0', operator, {
      startedAt: new Date(),
      durationMs: 10,
      rowCount: 1,
      failedCount: 0,
      errorCode: null,
    });
    await flushFunctionInvocations(db);

    // 2. Seed index_transactions: 2 old applied/canceled (heavy input), 1 recent applied, 1 old pending
    const heavyPayload = JSON.stringify({
      rows: Array.from({ length: 40 }, (_, i) => ({ i, payload: 'x'.repeat(200) })),
    });
    const txIds = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    await db.query(
      `INSERT INTO ${schema}.index_transactions
         (id, owner, ontology, release, source, stream, offset_value, mode, digest, input, scopes, state, submitted_at, applied_at)
       VALUES
         ($4::uuid, $1, 'FoundryOpt155', $2, 'SrcA', 'default', 1, 'upsert', 'd1', $3::jsonb, '[]'::jsonb, 'applied', now() - interval '20 days', now() - interval '20 days'),
         ($5::uuid, $1, 'FoundryOpt155', $2, 'SrcA', 'default', 2, 'upsert', 'd2', $3::jsonb, '[]'::jsonb, 'canceled', now() - interval '20 days', now() - interval '20 days'),
         ($6::uuid, $1, 'FoundryOpt155', $2, 'SrcA', 'default', 3, 'upsert', 'd3', $3::jsonb, '[]'::jsonb, 'applied', now() - interval '1 day', now() - interval '1 day'),
         ($7::uuid, $1, 'FoundryOpt155', $2, 'SrcA', 'default', 4, 'upsert', 'd4', $3::jsonb, '[]'::jsonb, 'pending', now() - interval '20 days', null)`,
      [operator.owner, model.release, heavyPayload, txIds[0], txIds[1], txIds[2], txIds[3]],
    );

    // 3. Seed pipeline_definitions + pipeline_builds + pipeline_row_outcomes across 4 builds (2 old superseded, 2 recent)
    const pipeId = randomUUID();
    const snapId = randomUUID();
    await db.query(
      `INSERT INTO ${schema}.pipeline_definitions
         (id, owner, ontology, name, version, definition_digest, definition, target_datasource, created_by)
       VALUES ($1::uuid, $2, 'FoundryOpt155', 'PipeOne', '1.0.0', 'pdig', '{}'::jsonb, 'SrcA', $2)`,
      [pipeId, operator.owner],
    );
    const buildIds = [randomUUID(), randomUUID(), randomUUID(), randomUUID()];
    for (let b = 0; b < 4; b++) {
      const daysAgo = b < 2 ? 20 - b : 2 - (b - 2);
      await db.query(
        `INSERT INTO ${schema}.pipeline_builds
           (id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state, expectation_report, output_classification, started_by, started_at, finished_at)
         VALUES ($1::uuid, $2, 'FoundryOpt155', $3, $4::uuid, ARRAY[$5::uuid], 'incremental', 'succeeded',
                 '{}'::jsonb, '{}'::jsonb, $2,
                 now() - ($6::int || ' days')::interval, now() - ($6::int || ' days')::interval)`,
        [buildIds[b], operator.owner, model.release, pipeId, snapId, daysAgo],
      );
      await db.query(
        `INSERT INTO ${schema}.pipeline_row_outcomes
           (id, build_id, owner, ontology, input_snapshot_id, row_locator, outcome, object_type, object_id, created_at)
         VALUES
           ($1::uuid, $3::uuid, $4, 'FoundryOpt155', $5::uuid, 'row:0', 'emitted', 'Account', 'acc-shared', now() - ($6::int || ' days')::interval),
           ($2::uuid, $3::uuid, $4, 'FoundryOpt155', $5::uuid, 'row:1', 'quarantined', 'Account', 'acc-bad', now() - ($6::int || ' days')::interval)`,
        [randomUUID(), randomUUID(), buildIds[b], operator.owner, snapId, daysAgo],
      );
    }
    // Insert an object that ONLY existed in build 0 (latest object lineage MUST survive!)
    await db.query(
      `INSERT INTO ${schema}.pipeline_row_outcomes
         (id, build_id, owner, ontology, input_snapshot_id, row_locator, outcome, object_type, object_id, created_at)
       VALUES ($1::uuid, $2::uuid, $3, 'FoundryOpt155', $4::uuid, 'row:99', 'emitted', 'Account', 'acc-unique-old', now() - interval '19 days')`,
      [randomUUID(), buildIds[0], operator.owner, snapId],
    );

    // Build 1 is not recent and has no unique lineage. Its release still needs the emitted row.
    const pin = 'b'.repeat(64);
    await db.query(
      `INSERT INTO ${schema}.candidate_bundles
         (bundle_digest,owner,ontology,name,ontology_release,projection_fingerprint,manifest,state,created_by)
       VALUES ($1,$2,'FoundryOpt155','pinned',$3,'fingerprint',$4,'approved',$2)`,
      [pin, operator.owner, model.release, JSON.stringify({ pipelines: {
        PipeOne: { pipelineId: pipeId, buildId: buildIds[1] },
        mismatch: { pipelineId: randomUUID(), buildId: buildIds[0] },
      } })],
    );
    const compact = { days: 7, keepBuildsPerPipeline: 2 };
    await db.transaction(async tx => {
      await db.query(`LOCK TABLE ${schema}.candidate_bundles IN ROW EXCLUSIVE MODE`, [], tx);
      await assert.rejects(compactSupersededPipelineOutcomes(db, compact), { code: '55P03' });
      assert.equal((await compactSupersededPipelineOutcomes(db, { ...compact, dryRun: true })).deletedOutcomes, 1);
    });
    await db.query(`UPDATE ${schema}.candidate_bundles SET state='superseded' WHERE bundle_digest=$1`, [pin]);
    assert.equal((await compactSupersededPipelineOutcomes(db, { ...compact, dryRun: true })).deletedOutcomes, 2);
    await db.query(
      `INSERT INTO ${schema}.bundle_activation_receipts
         (release,bundle_digest,projection_fingerprint,verified_policies) VALUES ($1,$2,'fingerprint','[]')`,
      [model.release, pin],
    );

    // Dry-run first: zero mutations!
    const dryReport = await compactOperationalStorage(db, undefined, {
      dryRun: true,
      days: 30,
      payloadDays: 30,
      supersededOutcomeDays: 7,
      keepBuildsPerPipeline: 2,
      indexPayloadDays: 7,
      functionInvocationDays: 7,
    });
    assert.equal(dryReport.indexPayloads.compactedTransactions, 2);
    assert.ok(dryReport.indexPayloads.reclaimedPayloadBytes > 0);
    assert.equal(dryReport.supersededOutcomes.deletedOutcomes, 1); // Only build 0 acc-shared
    assert.equal(dryReport.prunedFunctionInvocations, 1);

    // Apply compaction
    const applied = await compactOperationalStorage(db, undefined, {
      dryRun: false,
      days: 30,
      payloadDays: 30,
      supersededOutcomeDays: 7,
      keepBuildsPerPipeline: 2,
      indexPayloadDays: 7,
      functionInvocationDays: 7,
    });
    assert.equal(applied.indexPayloads.compactedTransactions, 2);
    assert.equal(applied.supersededOutcomes.deletedOutcomes, 1);
    assert.equal(applied.prunedFunctionInvocations, 1);

    // Verify invariants:
    const fnRows = (await db.query<{ function_name: string }>(`SELECT function_name FROM ${schema}.function_invocations`)).rows;
    assert.deepEqual(fnRows.map(r => r.function_name), ['KeepRecentQuery']);

    const txRows = (await db.query<{ id: string; digest: string; input: Record<string, unknown> }>(
      `SELECT id::text AS id, digest, input FROM ${schema}.index_transactions`,
    )).rows;
    const byId = Object.fromEntries(txRows.map(r => [r.id, r]));
    assert.equal(byId[txIds[0]!]!.input._compacted, true);
    assert.equal(byId[txIds[0]!]!.digest, 'd1');
    assert.equal(byId[txIds[1]!]!.input._compacted, true);
    assert.equal(byId[txIds[2]!]!.input._compacted, undefined);
    assert.equal(byId[txIds[3]!]!.input._compacted, undefined);

    const outcomeRows = (await db.query<{ outcome: string; object_id: string; build_id: string }>(
      `SELECT outcome, object_id, build_id FROM ${schema}.pipeline_row_outcomes`,
    )).rows;
    assert.ok(outcomeRows.some(r => r.object_id === 'acc-unique-old'), 'Unique older object lineage must survive');
    assert.equal(outcomeRows.filter(r => r.outcome === 'quarantined').length, 4, 'All quarantined rows must survive');
    assert.deepEqual(
      outcomeRows.filter(r => r.object_id === 'acc-shared').map(r => r.build_id).sort(),
      buildIds.slice(1).sort(), 'The activated bundle and latest two builds retain their emitted rows',
    );

    // Direct helper idempotence check
    const secondTx = await compactIndexTransactionPayloads(db, { days: 7 });
    assert.equal(secondTx.compactedTransactions, 0);
    const secondOut = await compactSupersededPipelineOutcomes(db, { days: 7, keepBuildsPerPipeline: 2 });
    assert.equal(secondOut.deletedOutcomes, 0);
  } finally {
    await cleanup();
  }
});

test('155.2 structured linked.where DerivedFilterPredicate and zero-readback local coalesce/case parity', async () => {
  const { db, cleanup } = await createIsolatedDb();
  try {
    const doc = buildOntology155();
    const metadata = new Metadata(db, doc.id);
    const runtime = assembleRuntime(db, doc.functionTypes, new Map(), new Map());
    await setGrants(db, publisher.owner, [{ resource: doc.id, permission: 'manage_definition' }]);
    const pubAccess = await Access.load(db, publisher);
    const model = await metadata.publish(doc, runtime, pubAccess);

    await setGrants(db, operator.owner, businessGrants(model));
    const opAccess = await Access.load(db, operator);
    const objects = new Objects(db, model, opAccess);

    await objects.create({ type: 'Account', id: 'acct-1' }, { id: 'acct-1', name: 'Acme', baseScore: 40, overrideScore: 92 });
    await objects.create({ type: 'Account', id: 'acct-2' }, { id: 'acct-2', name: 'Beta', baseScore: 60 });
    await objects.create({ type: 'Account', id: 'acct-3' }, { id: 'acct-3', name: 'Gamma', baseScore: 20 });

    const deals = [
      { id: 'd1', acct: 'acct-1', stage: 'proposal', amount: 120_000 }, // active + mid-market
      { id: 'd2', acct: 'acct-1', stage: 'negotiation', amount: 600_000 }, // active, NOT mid-market (>=500k)
      { id: 'd3', acct: 'acct-1', stage: 'won', amount: 250_000 }, // closed -> excluded
      { id: 'd4', acct: 'acct-1', stage: 'lost', amount: 80_000 }, // closed -> excluded
      { id: 'd5', acct: 'acct-1', stage: 'lead', amount: 20_000 }, // active, <50k -> excluded from mid-market
      { id: 'd6', acct: 'acct-2', stage: 'won', amount: 100_000 }, // closed -> 0 active, coalesce 0
    ];
    for (const d of deals) {
      await objects.create({ type: 'Deal', id: d.id }, { id: d.id, name: d.id, stage: d.stage, amount: d.amount });
      await objects.link({ type: 'DealAccount', from: { type: 'Deal', id: d.id }, to: { type: 'Account', id: d.acct } });
    }

    const page = await objects.query({
      type: 'Account',
      orderBy: [{ property: 'id', direction: 'asc' }],
      limit: 10,
    });
    assert.equal(page.items.length, 3);

    const byId = Object.fromEntries(page.items.map(o => [o.ref.id, o.properties]));
    assert.equal(byId['acct-1']!.effectiveScore, 92);
    assert.equal(byId['acct-1']!.scoreBand, 'gold');
    assert.equal(byId['acct-1']!.activeDealCount, 3);
    assert.equal(byId['acct-1']!.openPipelineAmount, 740_000);
    assert.equal(byId['acct-1']!.midMarketActiveCount, 1);

    assert.equal(byId['acct-2']!.effectiveScore, 60);
    assert.equal(byId['acct-2']!.scoreBand, 'silver');
    assert.equal(byId['acct-2']!.activeDealCount, 0);
    assert.equal(byId['acct-2']!.openPipelineAmount, 0);
    assert.equal(byId['acct-2']!.midMarketActiveCount, 0);

    assert.equal(byId['acct-3']!.effectiveScore, 20);
    assert.equal(byId['acct-3']!.scoreBand, 'bronze');
    assert.equal(byId['acct-3']!.activeDealCount, 0);
    assert.equal(byId['acct-3']!.openPipelineAmount, 0);
    assert.equal(byId['acct-3']!.midMarketActiveCount, 0);

    // Filter directly on derived properties (exercises both Reference and Rust DataFusion Kernel!)
    const highPipeline = await objects.query({
      type: 'Account',
      filter: {
        op: 'all',
        predicates: [
          { op: 'eq', property: 'scoreBand', value: 'gold' },
          { op: 'gte', property: 'openPipelineAmount', value: 500_000 },
          { op: 'eq', property: 'midMarketActiveCount', value: 1 },
        ],
      },
      limit: 10,
    });
    assert.deepEqual(highPipeline.items.map(i => i.ref.id), ['acct-1']);
  } finally {
    await cleanup();
  }
});

test('155.3 Rust Kernel native contiguous-f32 SIMD vector search with structured pre-filter and freshness invalidation', async () => {
  const { db, cleanup } = await createIsolatedDb();
  try {
    const doc = buildOntology155();
    const embedFn: VersionedFunction = {
      definition: {
        apiName: 'EmbedArticle',
        version: '1.0.0',
        description: 'Deterministic 8-dim embedding',
        parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
        returns: { type: 'array', items: { type: 'number' } },
      },
      implementationId: 'embed-155-v1',
      handler: (input) => deterministicEmbed8(String(input.text ?? '')),
    };
    doc.functionTypes.push(embedFn.definition);
    const runtime = assembleRuntime(db, doc.functionTypes, new Map(), new Map(), {
      functions: [embedFn],
    });
    const metadata = new Metadata(db, doc.id);
    await setGrants(db, publisher.owner, [{ resource: doc.id, permission: 'manage_definition' }]);
    const pubAccess = await Access.load(db, publisher);
    const model = await metadata.publish(doc, runtime, pubAccess);

    await setGrants(db, operator.owner, businessGrants(model));
    const opAccess = await Access.load(db, operator);
    const objects = new Objects(db, model, opAccess);
    const semantic = new SemanticSearch(db, runtime.functions, {
      localEmbeddingFunctions: ['EmbedArticle'],
    });

    await semantic.configure(pubAccess, model, {
      name: 'ArticleBodyVec',
      type: 'Article',
      property: 'body',
      embeddingFunction: 'EmbedArticle',
      dimensions: 8,
    });

    const seed = [
      { id: 'a1', title: 'Rust SIMD Vector', region: 'us', body: 'rust vector simd kernel acceleration' },
      { id: 'a2', title: 'Ontology Graph', region: 'eu', body: 'ontology derived properties graph' },
      { id: 'a3', title: 'Storage Pipeline', region: 'eu', body: 'pipeline storage compaction batch' },
      { id: 'a4', title: 'Apollo Rollout', region: 'us', body: 'apollo engine release vector' },
    ];
    for (const a of seed) {
      await objects.create({ type: 'Article', id: a.id }, a);
    }
    const indexed = await semantic.index(opAccess, model, {
      name: 'ArticleBodyVec',
      objects: seed.map(a => ({ type: 'Article', id: a.id })),
    });
    assert.equal(indexed.indexed, 4);

    // Search 1 (cold vector cache when kernel is enabled)
    const r1 = await semantic.search(opAccess, model, {
      name: 'ArticleBodyVec',
      text: 'rust vector simd',
      limit: 2,
    });
    assert.equal(r1.items[0]!.object.ref.id, 'a1');
    assert.ok(r1.items[0]!.score > 0.99);

    const kernelEnabled = Objects.kernels().mode !== 'off' && process.env.EIGOS_TEST_PGVECTOR !== 'true';
    if (kernelEnabled) {
      assert.equal(r1.backend, 'jsonb');
      assert.equal(r1.accelerator, 'kernel_simd');
      assert.equal(r1.vectorCacheHit, false);

      // Search 2: warm in-memory contiguous f32 cache hit!
      const r2 = await semantic.search(opAccess, model, {
        name: 'ArticleBodyVec',
        text: 'rust vector simd',
        limit: 2,
      });
      assert.equal(r2.accelerator, 'kernel_simd');
      assert.equal(r2.vectorCacheHit, true);
      assert.equal(r2.items[0]!.object.ref.id, 'a1');
      assert.equal(r2.items[0]!.score, r1.items[0]!.score);
    }

    // Structured pre-filter pushdown: restrict to region='eu' (excludes a1 & a4)
    const euOnly = await semantic.search(opAccess, model, {
      name: 'ArticleBodyVec',
      text: 'ontology',
      filter: { op: 'eq', property: 'region', value: 'eu' },
      limit: 5,
    });
    assert.equal(euOnly.items.length, 2);
    assert.equal(euOnly.items[0]!.object.ref.id, 'a2');
    assert.ok(euOnly.items.every(hit => hit.object.properties.region === 'eu'));

    // Freshness invalidation: mutate a3 to match 'rust vector simd' and re-index
    const a3Current = await objects.read({ type: 'Article', id: 'a3' });
    await objects.edit(
      { type: 'Article', id: 'a3' },
      a3Current.revision,
      { body: 'rust vector simd finance' },
    );
    await semantic.index(opAccess, model, {
      name: 'ArticleBodyVec',
      objects: [{ type: 'Article', id: 'a3' }],
    });
    const afterReindex = await semantic.search(opAccess, model, {
      name: 'ArticleBodyVec',
      text: 'rust vector simd',
      filter: { op: 'eq', property: 'region', value: 'eu' },
      limit: 2,
    });
    assert.equal(afterReindex.items[0]!.object.ref.id, 'a3');
    if (kernelEnabled) {
      assert.equal(afterReindex.accelerator, 'kernel_simd');
      assert.equal(afterReindex.vectorCacheHit, false); // auto-refreshed on max(indexed_at) change!
    }
  } finally {
    await cleanup();
  }
});

test('155.4 scenarioEvaluationTimeoutMs defaults to 45s and honors clamped env override', () => {
  const prev = process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS;
  try {
    delete process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS;
    assert.equal(scenarioEvaluationTimeoutMs(), 45_000);

    process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS = '60000';
    assert.equal(scenarioEvaluationTimeoutMs(), 60_000);

    process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS = '999999';
    assert.equal(scenarioEvaluationTimeoutMs(), 300_000);

    process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS = '500';
    assert.equal(scenarioEvaluationTimeoutMs(), 45_000);

    process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS = 'not-a-number';
    assert.equal(scenarioEvaluationTimeoutMs(), 45_000);
  } finally {
    if (prev === undefined) delete process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS;
    else process.env.EIGOS_SCENARIO_EVAL_TIMEOUT_MS = prev;
  }
});
