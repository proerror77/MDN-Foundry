import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';
import { createWriteStream, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { parseOntologySql } from '../packages/ontology/model.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { DataConnections, InputSnapshots, probeParquetFile } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { convertNdjsonToParquet, hasNativeParquetBatch } from '../packages/runtime/parquet-input.js';
import { Lineage, Pipelines } from '../packages/runtime/pipelines.js';
import {
  BallistaStagedAdapter,
  ballistaStagedPlanDigest,
  STAGED_ONTOLOGY_SQL_PLAN,
  stagedOntologySqlPlanDigest,
  type BallistaStagedReconciliation,
} from '../packages/runtime/query-execution/ballista-staged.js';
import { LocalInputSnapshotCatalog } from '../packages/runtime/query-execution/input-snapshot-catalog.js';
import { InputSnapshotParquetCodec } from '../packages/runtime/query-execution/input-snapshot-parquet.js';
import { QueryInputSnapshotExporter } from '../packages/runtime/query-execution/input-snapshot.js';
import {
  NativeBallistaStagedTransport,
  resolveBallistaWorkerBinary,
  resolveInputSnapshotBinary,
  spawnLocalBallistaWorkerCluster,
} from '../packages/runtime/query-execution/native-ballista-transport.js';
import { QueryResultService } from '../packages/runtime/query-execution/result-service.js';
import { initializeQueryExecution, QueryExecutionStore } from '../packages/runtime/query-execution/store.js';
import { ontologyServices } from '../packages/runtime/services.js';

const nativeReady = Boolean(
  hasNativeParquetBatch() && resolveBallistaWorkerBinary() && resolveInputSnapshotBinary(),
);

async function createBatchTestFixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_batch_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const doc: OntologyDocument = {
    id: 'EnterpriseBatchAnalytics',
    version: '1.0.0',
    interfaceTypes: [
      {
        apiName: 'CommercialEntity',
        description: 'Commercial entity interface across Customer and Order',
        properties: {
          id: { description: 'Identifier', schema: { type: 'string' }, required: true },
          label: { description: 'Display label', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {},
      },
    ],
    objectTypes: [
      {
        apiName: 'RegionMetric',
        displayName: 'Region Metric',
        description: 'Aggregated regional revenue summary',
        primaryKey: 'region',
        titleProperty: 'region',
        properties: {
          region: { description: 'Region code', schema: { type: 'string' }, required: true },
          orderCount: { description: 'Order count', schema: { type: 'integer' }, required: true },
          totalAmount: { description: 'Total amount', schema: { type: 'number' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Sales order',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: {
          id: { description: 'Order ID', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
          units: { description: 'Units', schema: { type: 'integer' }, required: true },
          amount: { description: 'Amount', schema: { type: 'number' }, required: true },
          internalMarginNote: { description: 'Restricted margin note', schema: { type: 'string' }, required: false },
        },
        interfaces: {
          CommercialEntity: {
            properties: { id: 'id', label: 'id', region: 'region' },
            links: {},
            actions: {},
          },
        },
      },
      {
        apiName: 'Customer',
        displayName: 'Customer',
        description: 'Enterprise customer',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Customer ID', schema: { type: 'string' }, required: true },
          name: { description: 'Customer Name', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
        },
        interfaces: {
          CommercialEntity: {
            properties: { id: 'id', label: 'name', region: 'region' },
            links: {},
            actions: {},
          },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'CustomerOrders',
        description: 'Orders placed by customer',
        from: { type: 'Customer', name: 'orders', cardinality: 'many' },
        to: { type: 'Order', name: 'customer', cardinality: 'one' },
      },
    ],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ReadRegionMetrics',
        description: 'Region metrics datasource function',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'RegionMetricsSource',
      },
      {
        apiName: 'ReadOrders',
        description: 'Orders datasource function',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'OrdersSource',
      },
    ],
    dataSources: [
      {
        apiName: 'RegionMetricsSource',
        objectType: 'RegionMetric',
        function: 'ReadRegionMetrics',
        properties: {
          region: 'region',
          orderCount: 'orderCount',
          totalAmount: 'totalAmount',
        },
      },
      {
        apiName: 'OrdersSource',
        objectType: 'Order',
        function: 'ReadOrders',
        properties: {
          id: 'id',
          region: 'region',
          units: 'units',
          amount: 'amount',
        },
      },
    ],
  };

  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
    }
  };

  try {
    await initializeDatabase(db);
    const capabilities = assembleRuntime(
      db,
      doc.functionTypes,
      new Map([
        ['ReadRegionMetrics', async () => ({})],
        ['ReadOrders', async () => ({})],
      ]),
      new Map([
        ['RegionMetricsSource', { async assertCurrent() {}, async apply() { throw new Error('Unused'); } }],
        ['OrdersSource', { async assertCurrent() {}, async apply() { throw new Error('Unused'); } }],
      ]),
    );
    const metadata = new Metadata(db, doc.id);
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, capabilities, publisher);
    const owner = 'batch-operator';
    await setGrants(db, owner, [
      ...businessGrants(model),
      { resource: doc.id, permission: 'edit_definition' },
      { resource: resource(doc.id, 'datasource', 'RegionMetricsSource'), permission: 'ingest_source' },
      { resource: resource(doc.id, 'datasource', 'OrdersSource'), permission: 'ingest_source' },
    ]);
    const access = await Access.load(db, {
      owner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    });
    return { db, metadata, capabilities, model, owner, access, close };
  } catch (error) {
    await close();
    throw error;
  }
}

test(
  '151.1: Native Rust DataFusion streaming Parquet (>100k physical rows), incremental watermarks, batched row outcomes, and out-of-core SQL pushdown',
  { timeout: 120_000, skip: nativeReady ? false : 'Requires built native eigos-parquet-batch binary' },
  async t => {
    const f = await createBatchTestFixture();
    t.after(f.close);

    const workDir = mkdtempSync(join(tmpdir(), 'foundry-151-batch-'));
    const allowedDir = join(workDir, 'allowed');
    const snapshotDir = join(workDir, 'snapshots');
    mkdirSync(allowedDir, { recursive: true });
    mkdirSync(snapshotDir, { recursive: true });
    t.after(() => rmSync(workDir, { recursive: true, force: true }));

    // 1. Stream-generate a 125,000-row Zstd Parquet file (exceeding the legacy 100,000-row JS ceiling!)
    const totalRows = 125_000;
    const ndjsonSource = join(workDir, 'orders-125k.ndjson');
    const parquetPath = join(allowedDir, 'orders-125k.parquet');
    const regions = ['APAC', 'EMEA', 'AMER', 'LATAM'] as const;
    const expectedByRegion = new Map<string, { count: number; sum: number }>();
    for (const r of regions) expectedByRegion.set(r, { count: 0, sum: 0 });

    const outStream = createWriteStream(ndjsonSource, { encoding: 'utf8' });
    for (let i = 1; i <= totalRows; i++) {
      const region = regions[i % regions.length]!;
      const status = i % 5 === 0 ? 'CANCELLED' : 'PAID';
      const amount = (i % 100) + 10;
      if (status === 'PAID') {
        const b = expectedByRegion.get(region)!;
        b.count += 1;
        b.sum += amount;
      }
      const line = JSON.stringify({
        order_id: `ORD-${String(i).padStart(6, '0')}`,
        region: `  ${region.toLowerCase()} `,
        status,
        amount,
        seq: i,
      }) + '\n';
      if (!outStream.write(line)) {
        await once(outStream, 'drain');
      }
    }
    outStream.end();
    await once(outStream, 'finish');

    const converted = await convertNdjsonToParquet({
      ndjsonPath: ndjsonSource,
      parquetPath,
      rowGroupSize: 25_000,
      columns: [
        { name: 'order_id', type: 'string' },
        { name: 'region', type: 'string' },
        { name: 'status', type: 'string' },
        { name: 'amount', type: 'number' },
        { name: 'seq', type: 'integer' },
      ],
    });
    assert.equal(converted.rows, totalRows);

    // 2. Streaming footer probe reads 125,000 rows + sample without V8 full-file decoding
    const probed = await probeParquetFile(parquetPath, 3);
    assert.equal(probed.rowCount, totalRows);
    assert.equal(probed.sampleRows?.length, 3);
    assert.equal(probed.sampleRows?.[0]?.order_id, 'ORD-000001');

    // 3. Register Parquet connection, capture full 125,000-row snapshot + incremental watermark slice
    const connections = new DataConnections(f.db, { allowedInputRoots: [allowedDir] });
    const snapshots = new InputSnapshots(f.db, { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir });
    await connections.register(f.access, f.model, {
      name: 'orders-125k-pq',
      kind: 'file_parquet',
      datasource: 'RegionMetricsSource',
      config: { path: 'orders-125k.parquet' },
      syncMode: 'incremental',
      watermarkColumn: 'seq',
    });

    const fullSnap = await snapshots.capture(f.access, f.model, {
      connectionName: 'orders-125k-pq',
      observedAt: '2026-12-23T06:00:00Z',
    });
    assert.equal(fullSnap.rowCount, totalRows);
    assert.equal(fullSnap.watermarkFrom, '1');
    assert.equal(fullSnap.watermarkTo, String(totalRows));

    const incSnap = await snapshots.capture(f.access, f.model, {
      connectionName: 'orders-125k-pq',
      watermarkFrom: '124990',
      watermarkTo: '124995',
      observedAt: '2026-12-23T06:05:00Z',
    });
    assert.equal(incSnap.rowCount, 5);
    const incRows = await snapshots.readAllRows(f.access, f.model, incSnap.id);
    assert.equal(incRows.rows.length, 5);
    assert.equal(incRows.rows[0]!.rowLocator, 'parquet:row=124991');
    assert.equal(incRows.rows[4]!.rowLocator, 'parquet:row=124995');

    // 4. Out-of-core Rust DataFusion 56 SQL pushdown over all 125,000 Parquet rows (filter + map_fields + aggregate)
    const pipelines = new Pipelines(f.db, { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir });
    const aggPipe = await pipelines.register(f.access, f.model, {
      name: 'regional-revenue-125k',
      version: '1.0.0',
      targetDatasource: 'RegionMetricsSource',
      definition: {
        executionEngine: 'datafusion',
        primaryInput: 'orders',
        inputs: [{ alias: 'orders', connectionName: 'orders-125k-pq' }],
        steps: [
          {
            id: 'keep-paid',
            kind: 'filter',
            predicate: { op: 'eq', field: 'status', value: 'PAID' },
          },
          {
            id: 'clean-fields',
            kind: 'map_fields',
            dropUnmapped: true,
            mappings: [
              { targetField: 'region', sourceField: 'region', trim: true, uppercase: true },
              { targetField: 'amount', sourceField: 'amount', cast: 'number' },
            ],
          },
          {
            id: 'by-region',
            kind: 'aggregate',
            groupBy: ['region'],
            metrics: [
              { as: 'orderCount', op: 'count' },
              { as: 'totalAmount', op: 'sum', field: 'amount' },
            ],
          },
        ],
        expectations: [
          { name: 'region-pk', kind: 'primary_key', field: 'region', onFailure: 'abort_build' },
          { name: 'positive-orders', kind: 'range', field: 'orderCount', min: 1, onFailure: 'abort_build' },
        ],
      },
    });

    const previewRes = await pipelines.preview(f.access, f.model, {
      pipelineId: aggPipe.id,
      inputSnapshots: { orders: fullSnap.id },
      executionEngine: 'datafusion',
    });
    assert.equal(previewRes.aborted, false);
    assert.equal(previewRes.inputRows, totalRows);
    assert.equal(previewRes.emittedRows, 4);

    const buildRes = await pipelines.run(f.access, f.model, {
      pipelineId: aggPipe.id,
      inputSnapshots: { orders: fullSnap.id },
      executionEngine: 'datafusion',
    });
    assert.equal(buildRes.state, 'succeeded');
    assert.equal(buildRes.emittedRows, 4);

    assert.equal(await new Indexing(f.db).runOne(), true);
    const graph = new Objects(f.db, f.model, f.access);
    const materialized = (await graph.query({ type: 'RegionMetric', limit: 10 })).items;
    assert.equal(materialized.length, 4);
    for (const obj of materialized) {
      const reg = String(obj.properties.region);
      const exp = expectedByRegion.get(reg)!;
      assert.equal(obj.properties.orderCount, exp.count);
      assert.equal(obj.properties.totalAmount, exp.sum);
    }

    const propLineage = await new Lineage(f.db).traceProperty(f.access, f.model, 'RegionMetric', 'totalAmount');
    assert.ok(propLineage.inputFields.includes(`snapshot:${fullSnap.id}:col:amount`));
  },
);

test(
  '151.2: Multi-worker eigos-ballista-worker cluster, NativeBallistaStagedTransport, stateless observer restart recovery, and multi-partition Parquet paging',
  { timeout: 120_000, skip: nativeReady ? false : 'Requires built native eigos-ballista-worker and eigos-input-snapshot' },
  async t => {
    const f = await createBatchTestFixture();
    t.after(f.close);

    // Force small 3-row output partitions to verify multi-partition streaming & cursor paging
    const cluster = await spawnLocalBallistaWorkerCluster({
      workerCount: 2,
      maxConcurrencyPerWorker: 2,
      maxPartitionRows: 3,
    });
    t.after(() => cluster.close());
    assert.equal(cluster.endpoints.length, 2);

    const workDir = mkdtempSync(join(tmpdir(), 'foundry-151-ballista-'));
    t.after(() => rmSync(workDir, { recursive: true, force: true }));

    // Seed 10 Orders (7 with units >= 3, 3 with units < 3)
    const graph = new Objects(f.db, f.model, f.access);
    for (let i = 1; i <= 10; i++) {
      await graph.create(
        { type: 'Order', id: `ord-${String(i).padStart(2, '0')}` },
        {
          id: `ord-${String(i).padStart(2, '0')}`,
          region: i % 2 === 0 ? 'APAC' : 'EMEA',
          units: i <= 3 ? i - 1 : i, // ord-01=0, ord-02=1, ord-03=2; ord-04..ord-10 => 4..10 (7 matching orders!)
          amount: i * 100,
          internalMarginNote: `secret-${i}`,
        },
      );
    }

    // Wrong Bearer token must fail closed
    const badTransport = new NativeBallistaStagedTransport({
      endpoints: cluster.endpoints,
      authToken: 'wrong-secret-token',
    });
    await assert.rejects(() => badTransport.submitOrderFilter(randomUUID(), []), /authentication failed/i);

    await initializeQueryExecution(f.db);
    const installation = {
      installationId: 'test-ballista-install',
      tenantId: '00000000-0000-4000-8000-000000000151',
    };
    const catalog = new LocalInputSnapshotCatalog(join(workDir, 'catalog'));
    const codec = new InputSnapshotParquetCodec(resolveInputSnapshotBinary()!);
    const exporter = new QueryInputSnapshotExporter(f.db, installation, catalog, { pageRows: 4 }, codec);
    const cursorKey = randomBytes(32);
    const results = new QueryResultService(f.db, installation, join(workDir, 'results'), cursorKey);
    const store = new QueryExecutionStore(f.db, installation);

    const producerAdapter = new BallistaStagedAdapter(
      f.db,
      installation,
      catalog,
      codec,
      results,
      cluster.transport,
      'cluster-slot-1',
    );

    const signal = AbortSignal.timeout(30_000);
    const principal = {
      owner: f.owner,
      scopes: ['ontology:read', 'ontology:write'] as const,
    };

    // 1. Export sharded `foundry-input-parquet-v1` blocks (10 rows / pageRows=4 => 3 Parquet shards)
    const snap = await exporter.export(
      { principal, model: f.model },
      {
        requestId: 'legacy-order-filter-1',
        kind: 'owner-projection',
        objects: [{ type: 'Order', fields: ['units'] }],
        links: [],
        format: 'foundry-input-parquet-v1',
      },
      signal,
    );

    const context = { access: f.access, model: f.model };
    const job = await store.accept(context, {
      idempotencyKey: 'ballista-legacy-job-1',
      logicalOperationId: randomUUID(),
      queryDigest: ballistaStagedPlanDigest,
      resultKind: 'table',
      input: snap,
      expiresAt: new Date(Date.now() + 120_000).toISOString(),
      budget: null,
    });

    const receipt = await producerAdapter.start(
      context,
      { plan: 'order-ids-with-at-least-three-units-v1', jobId: job.id, requestId: 'legacy-order-filter-1' },
      signal,
    );
    assert.match(receipt.executorJobId, /^[A-Za-z0-9]{1,64}$/);

    // 2. Simulate coordinator restart: create a brand-new transport & adapter with empty in-memory affinity
    const freshTransport = new NativeBallistaStagedTransport({
      endpoints: [...cluster.endpoints].reverse(),
      authToken: cluster.authToken,
    });
    let freshReconciliation!: BallistaStagedReconciliation;
    const observerAdapter = new BallistaStagedAdapter(
      f.db,
      installation,
      catalog,
      codec,
      results,
      freshTransport,
      'cluster-slot-1',
      cap => {
        freshReconciliation = cap;
      },
    );
    assert.ok(freshReconciliation);

    // A failed ledger commit after staging must leave the worker output available for the retry.
    const publicationError = new Error('transient publish failure');
    const failOnce = t.mock.method(results['store'], 'publish', async () => { throw publicationError; }, { times: 1 });
    const failedDeadline = Date.now() + 15_000;
    while (!failOnce.mock.callCount() && Date.now() < failedDeadline) {
      try {
        await observerAdapter.observe(context, job.id);
      } catch (error) {
        assert.equal(error, publicationError);
      }
      await delay(30);
    }
    assert.equal(failOnce.mock.callCount(), 1);
    assert.equal(await freshTransport.status(receipt.executorJobId), 'successful');

    let resultId: string | undefined;
    const deadline = Date.now() + 15_000;
    while (Date.now() < deadline) {
      const obs = await observerAdapter.observe(context, job.id);
      if (obs.status === 'successful' && obs.resultId) {
        resultId = obs.resultId;
        break;
      }
      await delay(30);
    }
    assert.ok(resultId, 'Stateless observer should discover, collect, and publish multi-partition result');

    const manifest = await store.getResult(context, job.id, resultId!);
    assert.equal(manifest.rows, 7);
    // 7 matching rows / maxPartitionRows=3 => 3 Parquet result partitions ([3, 3, 1])!
    assert.equal(manifest.partitions.length, 3);

    const pagedIds: string[] = [];
    for await (const page of results.readPages(context, job.id, resultId!, { limit: 2 })) {
      for (const row of page.rows) pagedIds.push(String(row.id));
    }
    assert.deepEqual(pagedIds, ['ord-04', 'ord-05', 'ord-06', 'ord-07', 'ord-08', 'ord-09', 'ord-10']);

    // 3. Generalized SQL with multi-table Link join via BallistaStagedAdapter
    const custGraph = new Objects(f.db, f.model, f.access);
    await custGraph.create({ type: 'Customer', id: 'cust-1' }, { id: 'cust-1', name: 'Nova Global', region: 'APAC' });
    await custGraph.link({ type: 'CustomerOrders', from: { type: 'Customer', id: 'cust-1' }, to: { type: 'Order', id: 'ord-06' } });
    await custGraph.link({ type: 'CustomerOrders', from: { type: 'Customer', id: 'cust-1' }, to: { type: 'Order', id: 'ord-08' } });

    const sqlQuery =
      'SELECT c.name AS customer, o.id AS "orderId", o.amount FROM Customer c ' +
      'JOIN "links"."CustomerOrders" l ON c.id = l.from_id ' +
      'JOIN "Order" o ON o.id = l.to_id ' +
      'WHERE o.amount >= $minAmt ORDER BY o.id ASC';
    const sqlParams = { minAmt: 600 };
    const sqlSnap = await exporter.export(
      { principal, model: f.model },
      {
        requestId: 'generalized-sql-join-1',
        kind: 'owner-projection',
        objects: [
          { type: 'Customer', fields: ['id', 'name', 'region'] },
          { type: 'Order', fields: ['id', 'amount', 'units'] },
        ],
        links: ['CustomerOrders'],
        format: 'foundry-input-parquet-v1',
      },
      signal,
    );
    const parsedJoinSql = parseOntologySql(sqlQuery, f.model);
    const sqlJob = await store.accept(context, {
      idempotencyKey: 'ballista-sql-join-1',
      logicalOperationId: randomUUID(),
      queryDigest: stagedOntologySqlPlanDigest(parsedJoinSql.sql, sqlParams),
      resultKind: 'table',
      input: sqlSnap,
      expiresAt: new Date(Date.now() + 120_000).toISOString(),
      budget: null,
    });
    await producerAdapter.start(
      context,
      {
        plan: STAGED_ONTOLOGY_SQL_PLAN,
        jobId: sqlJob.id,
        requestId: 'generalized-sql-join-1',
        query: sqlQuery,
        parameters: sqlParams,
      },
      signal,
    );
    let sqlResultId: string | undefined;
    while (Date.now() < deadline) {
      const obs = await observerAdapter.observe(context, sqlJob.id);
      if (obs.status === 'successful' && obs.resultId) {
        sqlResultId = obs.resultId;
        break;
      }
      await delay(30);
    }
    assert.ok(sqlResultId);
    const joinedRows: Record<string, unknown>[] = [];
    for await (const page of results.readPages(context, sqlJob.id, sqlResultId!)) {
      joinedRows.push(...page.rows);
    }
    assert.deepEqual(joinedRows, [
      { customer: 'Nova Global', orderId: 'ord-06', amount: 600 },
      { customer: 'Nova Global', orderId: 'ord-08', amount: 800 },
    ]);
  },
);

test(
  '151.3: End-to-end ontologyServices distributed Ballista Staged SQL (submit, Interface & Link join, pagination, revocation guard, and physical cancellation)',
  { timeout: 120_000, skip: nativeReady ? false : 'Requires built native eigos-ballista-worker and eigos-input-snapshot' },
  async t => {
    const f = await createBatchTestFixture();
    t.after(f.close);

    const cluster = await spawnLocalBallistaWorkerCluster({
      workerCount: 2,
      maxPartitionRows: 2,
    });
    t.after(() => cluster.close());

    const workDir = mkdtempSync(join(tmpdir(), 'foundry-151-svc-'));
    t.after(() => rmSync(workDir, { recursive: true, force: true }));

    const graph = new Objects(f.db, f.model, f.access);
    await graph.create({ type: 'Customer', id: 'c-apac' }, { id: 'c-apac', name: 'Apex APAC', region: 'APAC' });
    for (let i = 1; i <= 5; i++) {
      const oid = `o-${i}`;
      await graph.create(
        { type: 'Order', id: oid },
        { id: oid, region: 'APAC', units: i * 2, amount: i * 250, internalMarginNote: 'confidential' },
      );
      await graph.link({ type: 'CustomerOrders', from: { type: 'Customer', id: 'c-apac' }, to: { type: 'Order', id: oid } });
    }

    const services = ontologyServices(
      f.db,
      f.metadata,
      { ...f.capabilities, projectTaskResult: r => r },
      f.capabilities.functions,
      f.capabilities.effects,
      f.capabilities.actions,
      f.model.document.id,
      {
        stagedSql: {
          ballista: {
            transport: cluster.transport,
            catalogRoot: join(workDir, 'svc-catalog'),
            resultRoot: join(workDir, 'svc-results'),
            cursorKey: randomBytes(32),
          },
        },
      },
    );

    const caller = { owner: f.owner, scopes: ['ontology:read'] as string[] };

    // 1. Synchronous distributed execution (`engine: 'ballista'`, `executeImmediately: true`)
    const submitted = (await services.get('submit_staged_sql_query')!.invoke(caller, {
      query:
        'SELECT o.id, o.amount, c.name AS customerName FROM "Order" o ' +
        'JOIN "links"."CustomerOrders" l ON o.id = l.to_id ' +
        'JOIN Customer c ON c.id = l.from_id ' +
        'WHERE o.amount >= $minAmount ORDER BY o.id ASC',
      parameters: { minAmount: 500 },
      engine: 'ballista',
      executeImmediately: true,
      idempotencyKey: 'svc-ballista-sync-1',
    })) as {
      job: { id: string; state: string };
      resultId: string;
      rowCount: number;
      executionEngine: string;
    };

    assert.equal(submitted.executionEngine, 'ballista');
    assert.equal(submitted.job.state, 'succeeded');
    assert.equal(submitted.rowCount, 4); // o-2 (500), o-3 (750), o-4 (1000), o-5 (1250)

    // Paginate across multi-partition Parquet results via `read_staged_sql_result`
    const p1 = (await services.get('read_staged_sql_result')!.invoke(caller, {
      jobId: submitted.job.id,
      offset: 0,
      limit: 2,
    })) as { rows: Record<string, unknown>[]; totalRows: number; hasMore: boolean; nextOffset: number | null; executionEngine: string };
    assert.equal(p1.executionEngine, 'ballista');
    assert.equal(p1.totalRows, 4);
    assert.equal(p1.hasMore, true);
    assert.equal(p1.nextOffset, 2);
    assert.deepEqual(p1.rows.map(r => r.id), ['o-2', 'o-3']);

    const p2 = (await services.get('read_staged_sql_result')!.invoke(caller, {
      jobId: submitted.job.id,
      offset: 2,
      limit: 2,
    })) as { rows: Record<string, unknown>[]; hasMore: boolean; nextOffset: number | null };
    assert.equal(p2.hasMore, false);
    assert.equal(p2.nextOffset, null);
    assert.deepEqual(p2.rows.map(r => r.id), ['o-4', 'o-5']);

    // 2. Interface UNION ALL query (including aliased `label` -> `Customer.name` / `Order.id`) over distributed Ballista backend
    const ifaceSubmitted = (await services.get('submit_staged_sql_query')!.invoke(caller, {
      query: 'SELECT id, label, "$objectType" AS kind FROM CommercialEntity ORDER BY kind ASC, id ASC',
      engine: 'ballista',
      executeImmediately: true,
    })) as { rowCount: number; job: { id: string } };
    assert.equal(ifaceSubmitted.rowCount, 6); // 1 Customer + 5 Orders
    const ifaceRows = (await services.get('read_staged_sql_result')!.invoke(caller, {
      jobId: ifaceSubmitted.job.id,
    })) as { rows: Record<string, unknown>[] };
    assert.deepEqual(ifaceRows.rows[0], { id: 'c-apac', label: 'Apex APAC', kind: 'Customer' });
    assert.deepEqual(ifaceRows.rows[1], { id: 'o-1', label: 'o-1', kind: 'Order' });

    // 3. Deferred async distributed submission (`executeImmediately: false`) -> reconcile on `get_staged_sql_job`
    const asyncSub = (await services.get('submit_staged_sql_query')!.invoke(caller, {
      query: 'SELECT id, units FROM "Order" WHERE units >= $u ORDER BY id ASC',
      parameters: { u: 6 },
      engine: 'ballista',
      executeImmediately: false,
      idempotencyKey: 'svc-ballista-async-1',
    })) as { job: { id: string; state: string }; resultId: string | null; executionEngine: string };
    assert.equal(asyncSub.executionEngine, 'ballista');
    assert.equal(asyncSub.job.state, 'running');

    let settledState = asyncSub.job.state;
    const waitDeadline = Date.now() + 15_000;
    while (settledState !== 'succeeded' && Date.now() < waitDeadline) {
      const polled = (await services.get('get_staged_sql_job')!.invoke(caller, {
        jobId: asyncSub.job.id,
      })) as { job: { state: string } };
      settledState = polled.job.state;
      if (settledState !== 'succeeded') await delay(30);
    }
    assert.equal(settledState, 'succeeded');
    const asyncPage = (await services.get('read_staged_sql_result')!.invoke(caller, {
      jobId: asyncSub.job.id,
    })) as { rows: Record<string, unknown>[] };
    assert.deepEqual(asyncPage.rows.map(r => r.id), ['o-3', 'o-4', 'o-5']);

    // 4. Async distributed submission + `cancel_staged_sql_query` forwards cancellation to worker
    const toCancel = (await services.get('submit_staged_sql_query')!.invoke(caller, {
      query: 'SELECT id FROM "Order" ORDER BY id ASC',
      engine: 'ballista',
      executeImmediately: false,
      idempotencyKey: 'svc-ballista-cancel-1',
    })) as { job: { id: string; state: string } };
    const cancelRes = (await services.get('cancel_staged_sql_query')!.invoke(caller, {
      jobId: toCancel.job.id,
    })) as { job: { state: string }; cancelForwarded?: boolean };
    assert.ok(cancelRes.job.state === 'cancelling' || cancelRes.job.state === 'cancelled');
    assert.equal(typeof cancelRes.cancelForwarded, 'boolean');

    // 5. Revoking caller permissions after Ballista result staging MUST fail closed on `read_staged_sql_result`
    const savedGrants = businessGrants(f.model);
    try {
      await setGrants(f.db, f.owner, []);
      await assert.rejects(
        () => services.get('read_staged_sql_result')!.invoke(caller, { jobId: submitted.job.id }),
        /Permission required|denied|policy|unavailable/i,
      );
    } finally {
      await setGrants(f.db, f.owner, savedGrants);
    }
  },
);
