import assert from 'node:assert/strict';
import { createHash, createHmac, randomBytes, randomUUID } from 'node:crypto';
import { createWriteStream, existsSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { open, stat } from 'node:fs/promises';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import { once } from 'node:events';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import {
  HttpS3CompatibleBlobStore,
  LocalFsBlobStore,
} from '../packages/runtime/blob-store.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Datasets } from '../packages/runtime/datasets.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { evaluateWithKernel, KernelClient } from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { Organizations, SHARED_PUBLIC_SCOPE } from '../packages/runtime/organizations.js';
import { convertNdjsonToParquet, hasNativeParquetBatch } from '../packages/runtime/parquet-input.js';
import { Lineage, Pipelines } from '../packages/runtime/pipelines.js';
import { BlobBackedInputSnapshotCatalog } from '../packages/runtime/query-execution/input-snapshot-catalog.js';
import {
  encodeBallistaBinaryFrame,
  resolveBallistaWorkerBinary,
  resolveInputSnapshotBinary,
  spawnLocalBallistaWorkerCluster,
} from '../packages/runtime/query-execution/native-ballista-transport.js';
import { StagedOntologySqlService } from '../packages/runtime/query-execution/staged-sql.js';
import { NotFound } from '../packages/core/identity.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  return undefined;
}

const kernelBinary = resolveKernelBinary();
const nativeReady = Boolean(
  hasNativeParquetBatch() && resolveBallistaWorkerBinary() && resolveInputSnapshotBinary() && kernelBinary,
);

/**
 * Local in-memory S3/OSS-compatible HTTP server that strictly verifies AWS Signature Version 4
 * (`AWS4-HMAC-SHA256`) canonical requests & signatures on every `PUT`, `GET`, `HEAD`, `DELETE`, and `ListObjectsV2`.
 */
async function startMockSigV4S3Server(params: {
  bucket: string;
  region: string;
  accessKeyId: string;
  secretAccessKey: string;
}) {
  const objects = new Map<string, { bytes: Buffer; contentType: string; sha256Meta?: string; lastModified: Date }>();
  let verifiedRequests = 0;

  const hmac = (key: Buffer | string, data: string) => createHmac('sha256', key).update(data, 'utf8').digest();
  const sha256 = (data: Buffer | string) => createHash('sha256').update(data).digest('hex');
  const rfc3986 = (s: string) =>
    encodeURIComponent(s).replace(/[!'()*]/g, c => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);

  const verifySigV4 = (req: IncomingMessage, body: Buffer): boolean => {
    const auth = req.headers.authorization;
    const amzDate = req.headers['x-amz-date'];
    const payloadHash = req.headers['x-amz-content-sha256'];
    if (typeof auth !== 'string' || typeof amzDate !== 'string' || typeof payloadHash !== 'string') {
      return false;
    }
    if (req.method === 'PUT' && sha256(body) !== payloadHash) {
      return false;
    }
    const match =
      /^AWS4-HMAC-SHA256 Credential=([^/]+)\/(\d{8})\/([^/]+)\/s3\/aws4_request, SignedHeaders=([^,]+), Signature=([0-9a-f]{64})$/.exec(
        auth,
      );
    if (!match) return false;
    const [, credKey, dateStamp, region, signedHeadersRaw, providedSig] = match;
    if (credKey !== params.accessKeyId || region !== params.region) return false;

    const parsedUrl = new URL(req.url ?? '/', `http://${req.headers.host}`);
    const canonicalUri = parsedUrl.pathname
      .split('/')
      .map(seg => rfc3986(decodeURIComponent(seg)))
      .join('/');
    const qPairs: [string, string][] = [];
    parsedUrl.searchParams.forEach((v, k) => qPairs.push([rfc3986(k), rfc3986(v)]));
    qPairs.sort((a, b) => (a[0] === b[0] ? a[1].localeCompare(b[1]) : a[0].localeCompare(b[0])));
    const canonicalQuery = qPairs.map(([k, v]) => `${k}=${v}`).join('&');

    const signedHeaderList = signedHeadersRaw!.split(';');
    const canonicalHeaders = signedHeaderList
      .map(h => {
        const val = req.headers[h];
        const str = Array.isArray(val) ? val.join(',') : (val ?? '');
        return `${h}:${str.trim().replace(/\s+/g, ' ')}\n`;
      })
      .join('');

    const canonicalReq = [
      req.method ?? 'GET',
      canonicalUri,
      canonicalQuery,
      canonicalHeaders,
      signedHeadersRaw!,
      payloadHash,
    ].join('\n');

    const scope = `${dateStamp}/${region}/s3/aws4_request`;
    const stringToSign = ['AWS4-HMAC-SHA256', amzDate, scope, sha256(canonicalReq)].join('\n');
    const kDate = hmac(`AWS4${params.secretAccessKey}`, dateStamp!);
    const kRegion = hmac(kDate, region!);
    const kService = hmac(kRegion, 's3');
    const kSigning = hmac(kService, 'aws4_request');
    const expectedSig = createHmac('sha256', kSigning).update(stringToSign, 'utf8').digest('hex');
    return expectedSig === providedSig;
  };

  const server = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) {
      chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    }
    const body = Buffer.concat(chunks);
    if (!verifySigV4(req, body)) {
      res.writeHead(403, { 'content-type': 'text/plain' });
      res.end('SignatureDoesNotMatch');
      return;
    }
    verifiedRequests += 1;

    const url = new URL(req.url ?? '/', `http://${req.headers.host}`);
    const prefix = `/${params.bucket}`;
    if (!url.pathname.startsWith(prefix)) {
      res.writeHead(404);
      res.end('NoSuchBucket');
      return;
    }
    const rawKey = url.pathname
      .slice(prefix.length)
      .replace(/^\/+/, '')
      .split('/')
      .map(decodeURIComponent)
      .join('/');

    if (req.method === 'GET' && !rawKey && url.searchParams.get('list-type') === '2') {
      const filterPrefix = url.searchParams.get('prefix') ?? '';
      const matched = [...objects.entries()]
        .filter(([k]) => !filterPrefix || k.startsWith(filterPrefix))
        .sort(([a], [b]) => a.localeCompare(b));
      const xmlItems = matched
        .map(
          ([k, obj]) =>
            `<Contents><Key>${k}</Key><Size>${obj.bytes.byteLength}</Size><LastModified>${obj.lastModified.toISOString()}</LastModified></Contents>`,
        )
        .join('');
      const xml = `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>${xmlItems}</ListBucketResult>`;
      res.writeHead(200, { 'content-type': 'application/xml' });
      res.end(xml);
      return;
    }

    if (req.method === 'PUT') {
      objects.set(rawKey, {
        bytes: body,
        contentType: String(req.headers['content-type'] ?? 'application/octet-stream'),
        sha256Meta: typeof req.headers['x-amz-meta-sha256'] === 'string' ? req.headers['x-amz-meta-sha256'] : undefined,
        lastModified: new Date(),
      });
      res.writeHead(200);
      res.end();
      return;
    }

    const found = objects.get(rawKey);
    if (!found) {
      res.writeHead(404);
      res.end('NoSuchKey');
      return;
    }

    if (req.method === 'HEAD') {
      res.writeHead(200, {
        'content-length': String(found.bytes.byteLength),
        'content-type': found.contentType,
        'last-modified': found.lastModified.toUTCString(),
        ...(found.sha256Meta ? { 'x-amz-meta-sha256': found.sha256Meta } : {}),
      });
      res.end();
      return;
    }

    if (req.method === 'GET') {
      res.writeHead(200, {
        'content-length': String(found.bytes.byteLength),
        'content-type': found.contentType,
        'last-modified': found.lastModified.toUTCString(),
      });
      res.end(found.bytes);
      return;
    }

    if (req.method === 'DELETE') {
      objects.delete(rawKey);
      res.writeHead(204);
      res.end();
      return;
    }

    res.writeHead(405);
    res.end();
  });

  await new Promise<void>(resolveListen => server.listen(0, '127.0.0.1', () => resolveListen()));
  const addr = server.address();
  assert(addr && typeof addr === 'object');
  return {
    endpoint: `http://127.0.0.1:${addr.port}`,
    objects,
    getVerifiedRequests: () => verifiedRequests,
    close: () => new Promise<void>(r => server.close(() => r())),
  };
}

async function createPhase2Fixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_p2_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);

  const doc: OntologyDocument = {
    id: 'LakehouseUnifiedArch',
    version: '1.0.0',
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'RegionSummary',
        displayName: 'Region Summary',
        description: 'Regional rollup emitted from multi-hop Dataset DAG',
        primaryKey: 'region',
        titleProperty: 'region',
        properties: {
          region: { description: 'Region code', schema: { type: 'string' }, required: true },
          orderCount: { description: 'Total orders', schema: { type: 'integer' }, required: true },
          totalRevenue: { description: 'Total revenue', schema: { type: 'number' }, required: true },
          revenueRank: { description: 'Revenue rank', schema: { type: 'integer' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'BulkOrder',
        displayName: 'Bulk Order',
        description: 'High-volume batch order',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: {
          id: { description: 'Order ID', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
          amount: { description: 'Amount', schema: { type: 'number' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'OrgDeal',
        displayName: 'Organization Deal',
        description: 'Organization-shared commercial deal',
        primaryKey: 'id',
        titleProperty: 'title',
        scope: 'organization',
        properties: {
          id: { description: 'Deal ID', schema: { type: 'string' }, required: true },
          title: { description: 'Deal title', schema: { type: 'string' }, required: true },
          amount: { description: 'Deal value', schema: { type: 'number' }, required: true },
          secretMargin: { description: 'Restricted margin note', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'CatalogSku',
        displayName: 'Shared Catalog SKU',
        description: 'Shared public catalog product',
        primaryKey: 'sku',
        titleProperty: 'name',
        scope: 'shared',
        properties: {
          sku: { description: 'SKU code', schema: { type: 'string' }, required: true },
          name: { description: 'SKU name', schema: { type: 'string' }, required: true },
          unitCost: { description: 'Unit cost', schema: { type: 'number' }, required: true },
        },
        interfaces: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'DealSku',
        description: 'Links an org-scoped Deal to a shared:public CatalogSku',
        from: { type: 'OrgDeal', name: 'skus', cardinality: 'many' },
        to: { type: 'CatalogSku', name: 'deals', cardinality: 'many' },
      },
    ],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ingestRegionSummary',
        description: 'Ingest RegionSummary',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'RegionSummaryFeed',
      },
      {
        apiName: 'ingestBulkOrder',
        description: 'Ingest BulkOrder',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'BulkOrderFeed',
      },
    ],
    dataSources: [
      {
        apiName: 'RegionSummaryFeed',
        objectType: 'RegionSummary',
        function: 'ingestRegionSummary',
        properties: {
          region: 'region',
          orderCount: 'orderCount',
          totalRevenue: 'totalRevenue',
          revenueRank: 'revenueRank',
        },
      },
      {
        apiName: 'BulkOrderFeed',
        objectType: 'BulkOrder',
        function: 'ingestBulkOrder',
        properties: {
          id: 'id',
          region: 'region',
          amount: 'amount',
        },
      },
    ],
  };

  await initializeDatabase(db);
  const capabilities = assembleRuntime(
    db,
    doc.functionTypes,
    new Map([
      ['ingestRegionSummary', async () => ({})],
      ['ingestBulkOrder', async () => ({})],
    ]),
    new Map([
      ['RegionSummaryFeed', { async assertCurrent() {}, async apply() { throw new Error('Unused'); } }],
      ['BulkOrderFeed', { async assertCurrent() {}, async apply() { throw new Error('Unused'); } }],
    ]),
  );
  const metadata = new Metadata(db, doc.id);
  await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
  const activeModel = await metadata.publish(doc, capabilities, publisher);

  const workRoot = mkdtempSync(join(tmpdir(), 'foundry-p2-suite-'));

  const grantFullOwner = async (owner: string) => {
    await setGrants(db, owner, [
      ...businessGrants(activeModel),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
      { resource: resource(doc.id, 'datasource', 'RegionSummaryFeed'), permission: 'ingest_source' },
      { resource: resource(doc.id, 'datasource', 'BulkOrderFeed'), permission: 'ingest_source' },
    ]);
  };

  return {
    url,
    db,
    doc,
    metadata,
    model: activeModel,
    workRoot,
    grantFullOwner,
    async close() {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
      await db.close();
      rmSync(workRoot, { recursive: true, force: true });
    },
  };
}

test(
  '152.1: HttpS3CompatibleBlobStore AWS SigV4 + Datasets columnar Zstd Parquet commits (0 JSONB rows in PG) + multi-node DAG DataFusion pushdown',
  { skip: !nativeReady, timeout: 120_000 },
  async t => {
    const fx = await createPhase2Fixture();
    const s3Server = await startMockSigV4S3Server({
      bucket: 'foundry-lakehouse',
      region: 'cn-hangzhou',
      accessKeyId: 'AKIAFOUNDRYTEST',
      secretAccessKey: 'foundry-sigv4-secret-key-2026',
    });
    t.after(async () => {
      await s3Server.close();
      await fx.close();
    });

    const owner = 'user:lakehouse';
    await fx.grantFullOwner(owner);
    const access = await Access.load(fx.db, { owner, scopes: ['ontology:read', 'ontology:write'] });

    const s3BlobStore = new HttpS3CompatibleBlobStore({
      endpoint: s3Server.endpoint,
      bucket: 'foundry-lakehouse',
      region: 'cn-hangzhou',
      accessKeyId: 'AKIAFOUNDRYTEST',
      secretAccessKey: 'foundry-sigv4-secret-key-2026',
      keyPrefix: 'datasets-v1',
    });

    const datasets = new Datasets(fx.db, {
      blobStore: s3BlobStore,
      storageRoot: join(fx.workRoot, 'ds-cache'),
      storageBackend: 'parquet',
    });

    // 1. Commit a 6,000-row Dataset SNAPSHOT (including nested JSON metadata) + feature branch merge
    const ordersDs = await datasets.createDataset(access, fx.model, {
      name: 'raw-lake-orders',
      primaryKey: ['orderId'],
    });
    const rawRows = Array.from({ length: 6_000 }, (_, i) => ({
      orderId: `ORD-${String(i + 1).padStart(6, '0')}`,
      custId: `CUST-${(i % 200) + 1}`,
      regionInput: i % 3 === 0 ? '  apac ' : i % 3 === 1 ? ' emea ' : ' amer ',
      amount: (i % 50) + 10.5,
      active: i % 10 !== 0,
      meta: { channel: i % 2 === 0 ? 'enterprise' : 'self_serve', batch: 1 },
    }));
    const snapTx = await datasets.commitTransaction(access, fx.model, {
      datasetId: ordersDs.id,
      kind: 'SNAPSHOT',
      rows: rawRows,
    });
    assert.ok(snapTx.parquetBlobKey, 'Expected dataset_transactions.parquet_blob_key to be populated');
    assert.ok(snapTx.parquetSha256 && snapTx.parquetSha256.length === 64);
    assert.ok(s3Server.getVerifiedRequests() >= 1, 'Expected AWS SigV4 PUT verified by S3 server');

    // Verify ZERO rows were written into PostgreSQL `dataset_rows` JSONB table!
    const pgRowCount = await fx.db.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt FROM ${fx.db.schema}.dataset_rows WHERE dataset_id = $1`,
      [ordersDs.id],
    );
    assert.equal(pgRowCount.rows[0]!.cnt, 0, 'Columnar Parquet dataset commits must write 0 rows to dataset_rows');

    // Streaming slice read verifies exact typed fields & nested `arrow.json` round-trip
    const slicedView = await datasets.readBranchView(access, fx.model, {
      datasetId: ordersDs.id,
      offset: 100,
      limit: 3,
    });
    assert.equal(slicedView.totalRows, 6_000);
    assert.equal(slicedView.rows.length, 3);
    assert.equal(slicedView.rows[0]!.orderId, 'ORD-000101');
    assert.deepEqual(slicedView.rows[0]!.meta, { channel: 'enterprise', batch: 1 });

    // Branch + APPEND + snapshot_merge also stores merged SNAPSHOT as Zstd Parquet in S3!
    await datasets.createBranch(access, fx.model, {
      datasetId: ordersDs.id,
      branch: 'feat-extra',
    });
    await datasets.commitTransaction(access, fx.model, {
      datasetId: ordersDs.id,
      branch: 'feat-extra',
      kind: 'APPEND',
      rows: [
        {
          orderId: 'ORD-999999',
          custId: 'CUST-1',
          regionInput: ' apac ',
          amount: 500,
          active: true,
          meta: { channel: 'vip', batch: 2 },
        },
      ],
    });
    await datasets.commitTransaction(access, fx.model, {
      datasetId: ordersDs.id,
      branch: 'master',
      kind: 'APPEND',
      rows: [
        {
          orderId: 'ORD-888888',
          custId: 'CUST-2',
          regionInput: ' emea ',
          amount: 250,
          active: true,
          meta: { channel: 'vip', batch: 2 },
        },
      ],
    });
    // A later conversion must not truncate an inode still being read by an earlier build.
    const first = await datasets.resolveBranchParquetInput(access, fx.model, { datasetId: ordersDs.id });
    assert.ok(first);
    const reader = await open(first.parquetPath, 'r');
    try {
      const second = await datasets.resolveBranchParquetInput(access, fx.model, { datasetId: ordersDs.id });
      assert.equal(second?.parquetPath, first.parquetPath);
      assert.notEqual((await reader.stat()).ino, (await stat(first.parquetPath)).ino);
    } finally {
      await reader.close();
    }
    const merged = await datasets.mergeBranch(access, fx.model, {
      datasetId: ordersDs.id,
      sourceBranch: 'feat-extra',
      targetBranch: 'master',
    });
    assert.equal(merged.strategy, 'snapshot_merge');
    const pgRowCountAfterMerge = await fx.db.query<{ cnt: number }>(
      `SELECT count(*)::int AS cnt FROM ${fx.db.schema}.dataset_rows WHERE dataset_id = $1`,
      [ordersDs.id],
    );
    assert.equal(pgRowCountAfterMerge.rows[0]!.cnt, 0, 'Merged SNAPSHOT must also store purely in Parquet');

    // 2. Write a Parquet lookup Connection file (`customers.parquet`) and run a multi-node DAG pushed down to DataFusion!
    const inputRoot = join(fx.workRoot, 'parquet-inputs');
    const snapRoot = join(fx.workRoot, 'snapshots');
    mkdirSync(inputRoot, { recursive: true });
    mkdirSync(snapRoot, { recursive: true });
    const custNdjson = join(inputRoot, 'customers.ndjson');
    const custParquet = join(inputRoot, 'customers.parquet');
    const ws = createWriteStream(custNdjson);
    for (let c = 1; c <= 200; c++) {
      ws.write(`${JSON.stringify({ custId: `CUST-${c}`, tierMultiplier: c % 2 === 0 ? 1 : 1 })}\n`);
    }
    ws.end();
    await once(ws, 'finish');
    await convertNdjsonToParquet({
      ndjsonPath: custNdjson,
      parquetPath: custParquet,
      columns: [
        { name: 'custId', type: 'string' },
        { name: 'tierMultiplier', type: 'integer' },
      ],
    });

    const connOpts = { allowedInputRoots: [inputRoot], snapshotStorageRoot: snapRoot };
    const connections = new DataConnections(fx.db, connOpts);
    const snapshots = new InputSnapshots(fx.db, connOpts);
    const pipelines = new Pipelines(fx.db, { ...connOpts, datasets });
    const indexing = new Indexing(fx.db);
    const lineage = new Lineage(fx.db);

    await connections.register(access, fx.model, {
      name: 'cust-tier-parquet',
      kind: 'file_parquet',
      config: { path: custParquet },
    });
    const custSnap = await snapshots.capture(access, fx.model, {
      connectionName: 'cust-tier-parquet',
    });

    const curatedDs = await datasets.createDataset(access, fx.model, {
      name: 'curated-regional-rollup',
      primaryKey: ['region'],
    });

    // Multi-node DAG: (Dataset raw-lake-orders JOIN Connection cust-tier-parquet) -> filter -> normalize -> aggregate -> window -> map_fields -> [dataset_output + ontology_output]
    const dagPipe = await pipelines.register(access, fx.model, {
      name: 'lakehouse-multihop-dag',
      version: '1.0.0',
      targetDatasource: 'RegionSummaryFeed',
      definition: {
        executionEngine: 'datafusion',
        inputs: [
          { alias: 'orders', kind: 'dataset', datasetId: ordersDs.id, branch: 'master' },
          { alias: 'custs', kind: 'connection', connectionName: 'cust-tier-parquet' },
        ],
        dag: {
          nodes: [
            { id: 'in_orders', kind: 'input', inputAlias: 'orders' },
            { id: 'in_custs', kind: 'input', inputAlias: 'custs' },
            {
              id: 'flt_active',
              kind: 'filter',
              predicate: { op: 'eq', field: 'active', value: true },
            },
            {
              id: 'join_cust',
              kind: 'join',
              how: 'inner',
              leftKey: 'custId',
              rightKey: 'custId',
              selectRight: { tierMultiplier: 'tierMultiplier' },
            },
            {
              id: 'norm_reg',
              kind: 'normalize',
              rules: [{ field: 'regionInput', targetField: 'region', trim: true, uppercase: true }],
            },
            {
              id: 'agg_reg',
              kind: 'aggregate',
              groupBy: ['region'],
              metrics: [
                { as: 'orderCount', op: 'count' },
                { as: 'totalRevenue', op: 'sum', field: 'amount' },
              ],
            },
            {
              id: 'win_rank',
              kind: 'window',
              partitionBy: [],
              orderBy: [{ field: 'totalRevenue', direction: 'desc' }],
              op: 'rank',
              as: 'revenueRank',
            },
            {
              id: 'proj_cols',
              kind: 'map_fields',
              dropUnmapped: true,
              mappings: [
                { targetField: 'region', sourceField: 'region' },
                { targetField: 'orderCount', sourceField: 'orderCount', cast: 'integer' },
                { targetField: 'totalRevenue', sourceField: 'totalRevenue', cast: 'number' },
                { targetField: 'revenueRank', sourceField: 'revenueRank', cast: 'integer' },
              ],
            },
            {
              id: 'save_curated',
              kind: 'dataset_output',
              datasetId: curatedDs.id,
              branch: 'master',
              transactionKind: 'SNAPSHOT',
              primaryKey: ['region'],
            },
            {
              id: 'emit_onto',
              kind: 'ontology_output',
              targetDatasource: 'RegionSummaryFeed',
            },
          ],
          edges: [
            { from: 'in_orders', to: 'flt_active' },
            { from: 'flt_active', to: 'join_cust', port: 'left' },
            { from: 'in_custs', to: 'join_cust', port: 'right' },
            { from: 'join_cust', to: 'norm_reg' },
            { from: 'norm_reg', to: 'agg_reg' },
            { from: 'agg_reg', to: 'win_rank' },
            { from: 'win_rank', to: 'proj_cols' },
            { from: 'proj_cols', to: 'save_curated' },
            { from: 'save_curated', to: 'emit_onto' },
          ],
        },
      },
    });

    const build = await pipelines.run(access, fx.model, {
      pipelineId: dagPipe.id,
      inputSnapshots: { custs: custSnap.id },
      executionEngine: 'datafusion',
    });
    assert.equal(build.state, 'succeeded');
    assert.equal(build.datasetOutputs?.length, 1);
    assert.equal(build.datasetOutputs![0]!.rowCount, 3);

    const curatedView = await datasets.readBranchView(access, fx.model, { datasetId: curatedDs.id });
    assert.equal(curatedView.totalRows, 3);
    assert.deepEqual(
      curatedView.rows.map(r => r.region).sort(),
      ['AMER', 'APAC', 'EMEA'],
    );

    while (await indexing.runOne()) {
      // drain
    }
    const objects = new Objects(fx.db, fx.model, access);
    const apac = await objects.read({ type: 'RegionSummary', id: 'APAC' });
    assert.ok(Number(apac.properties.orderCount) > 1500);
    assert.ok(Number(apac.properties.totalRevenue) > 50_000);

    // Multi-hop column lineage preserved across DataFusion DAG pushdown!
    const propLin = await lineage.traceProperty(access, fx.model, 'RegionSummary', 'totalRevenue');
    assert.ok(
      propLin.inputFields.some(f => f.includes(`dataset:${ordersDs.id}@master:tx:`) && f.endsWith(':col:amount')),
      `Expected upstream raw dataset column in lineage, got ${JSON.stringify(propLin.inputFields)}`,
    );
  },
);

test(
  '152.2 & 152.3: Org + shared:public distributed Ballista Staged SQL over FBW1 binary framing + BlobBackedInputSnapshotCatalog + automatic TTL reaper',
  { skip: !nativeReady, timeout: 120_000 },
  async t => {
    const fx = await createPhase2Fixture();
    const s3Server = await startMockSigV4S3Server({
      bucket: 'foundry-staged-sql',
      region: 'us-east-1',
      accessKeyId: 'AKIASTAGEDSQL',
      secretAccessKey: 'staged-sql-sigv4-secret-key',
    });
    const cluster = await spawnLocalBallistaWorkerCluster({
      workerCount: 2,
      maxPartitionRows: 2,
      jobTtlSeconds: 1,
    });
    t.after(async () => {
      await cluster.close();
      await s3Server.close();
      await fx.close();
    });

    // Verify FBW1 binary frame header magic directly
    const sampleFrame = encodeBallistaBinaryFrame({ attemptId: 'att1' }, [new Uint8Array([1, 2, 3])]);
    assert.equal(sampleFrame.subarray(0, 4).toString('ascii'), 'FBW1');

    // Set up Organization `org:acme-analytics` with Alice (owner) & Bob (viewer), plus shared:public CatalogSkus
    const aliceOwner = 'user:alice-org';
    const bobOwner = 'user:bob-org';
    await fx.grantFullOwner(aliceOwner);
    await fx.grantFullOwner(bobOwner);
    await fx.grantFullOwner('org:acme-analytics');

    // Restrict `OrgDeal.secretMargin` via property_security so Bob cannot read it
    await fx.db.query(
      `INSERT INTO ${fx.db.schema}.property_security VALUES ($1, 'OrgDeal', 'secretMargin')`,
      [fx.doc.id],
    );

    const alicePrivateAccess = await Access.load(fx.db, {
      owner: aliceOwner,
      scopes: ['ontology:read', 'ontology:write'],
    });
    const orgs = new Organizations(fx.db);
    await orgs.create(alicePrivateAccess, { id: 'acme-analytics', displayName: 'Acme Analytics Org' });
    await orgs.setMember(alicePrivateAccess, {
      organizationId: 'acme-analytics',
      memberOwner: bobOwner,
      role: 'viewer',
    });

    // Populate `shared:public` CatalogSku objects and `org:acme-analytics` OrgDeal objects + cross-scope DealSku links
    const aliceSharedAccess = (
      await Access.load(fx.db, { owner: aliceOwner, scopes: ['ontology:read', 'ontology:write'] })
    ).forSharedCatalog();
    // Grant shared:public write to alice
    await setGrants(fx.db, SHARED_PUBLIC_SCOPE, businessGrants(fx.model));
    await fx.db.query(
      `INSERT INTO ${fx.db.schema}.objects(projection, owner, type, id, revision, properties)
       VALUES
         ($1, 'shared:public', 'CatalogSku', 'SKU-GPU', 1, '{"sku":"SKU-GPU","name":"H200 Node","unitCost":25000}'::jsonb),
         ($1, 'shared:public', 'CatalogSku', 'SKU-STO', 1, '{"sku":"SKU-STO","name":"NVMe Array","unitCost":5000}'::jsonb)`,
      [fx.model.projection],
    );
    void aliceSharedAccess;

    const aliceOrgAccess = (
      await Access.load(fx.db, { owner: aliceOwner, scopes: ['ontology:read', 'ontology:write'] })
    ).forOrganization('acme-analytics');
    const orgObjects = new Objects(fx.db, fx.model, aliceOrgAccess);
    await orgObjects.create(
      { type: 'OrgDeal', id: 'DEAL-1' },
      { id: 'DEAL-1', title: ' Sovereign AI Cluster ', amount: 120_000, secretMargin: 'TOP-SECRET-42%' },
    );
    await orgObjects.create(
      { type: 'OrgDeal', id: 'DEAL-2' },
      { id: 'DEAL-2', title: ' Storage Expansion ', amount: 35_000, secretMargin: 'TOP-SECRET-18%' },
    );
    await fx.db.query(
      `INSERT INTO ${fx.db.schema}.links
         (projection, owner, type, from_type, from_id, to_type, to_id, single_from, single_to, from_scope, to_scope)
       VALUES
         ($1, 'org:acme-analytics', 'DealSku', 'OrgDeal', 'DEAL-1', 'CatalogSku', 'SKU-GPU', false, false, 'org:acme-analytics', 'shared:public'),
         ($1, 'org:acme-analytics', 'DealSku', 'OrgDeal', 'DEAL-2', 'CatalogSku', 'SKU-STO', false, false, 'org:acme-analytics', 'shared:public')`,
      [fx.model.projection],
    );

    const s3BlobStore = new HttpS3CompatibleBlobStore({
      endpoint: s3Server.endpoint,
      bucket: 'foundry-staged-sql',
      region: 'us-east-1',
      accessKeyId: 'AKIASTAGEDSQL',
      secretAccessKey: 'staged-sql-sigv4-secret-key',
    });
    const blobCatalog = new BlobBackedInputSnapshotCatalog(s3BlobStore);
    const resultRoot = join(fx.workRoot, 'staged-results');
    mkdirSync(resultRoot, { recursive: true });

    const stagedSql = new StagedOntologySqlService(fx.db, {
      ballista: {
        transport: cluster.transport,
        catalog: blobCatalog,
        resultRoot,
        cursorKey: randomBytes(32),
      },
    });

    // Bob (acting inside `org:acme-analytics` with `actorOwner='user:bob-org'`, `owner='org:acme-analytics'`, `memberAccess=true`)
    // executes a distributed Ballista Staged SQL query joining `org:acme-analytics` OrgDeal with `shared:public` CatalogSku!
    const bobBase = await Access.load(fx.db, { owner: bobOwner, scopes: ['ontology:read'] });
    const bobOrgAccess = bobBase.forOrganization('acme-analytics');
    assert.equal(bobOrgAccess.principal.owner, 'org:acme-analytics');
    assert.equal(bobOrgAccess.actorOwner, bobOwner);

    const bobGraph = new Objects(fx.db, fx.model, bobOrgAccess);
    const submitted = await stagedSql.submit(bobOrgAccess, fx.model, bobGraph, {
      engine: 'ballista',
      ttlSeconds: 60,
      query: `
        SELECT d."id" AS "dealId",
               s."sku" AS "sku",
               s."name" AS "skuName",
               d."amount" - s."unitCost" AS "netSpread",
               d."secretMargin" AS "maskedMargin"
        FROM "OrgDeal" d
        JOIN "links"."DealSku" l ON d."id" = l."from_id"
        JOIN "CatalogSku" s ON l."to_id" = s."sku"
        ORDER BY d."id" ASC
      `,
    });
    assert.equal(submitted.executionEngine, 'ballista');
    assert.equal(submitted.job.state, 'succeeded');
    assert.equal(submitted.rowCount, 2);

    const page = await stagedSql.readResult(bobOrgAccess, fx.model, {
      jobId: submitted.job.id,
      offset: 0,
      limit: 10,
    });
    assert.equal(page.executionEngine, 'ballista');
    assert.deepEqual(page.rows, [
      {
        dealId: 'DEAL-1',
        sku: 'SKU-GPU',
        skuName: 'H200 Node',
        netSpread: 95_000,
        maskedMargin: null, // Restricted property masked to NULL!
      },
      {
        dealId: 'DEAL-2',
        sku: 'SKU-STO',
        skuName: 'NVMe Array',
        netSpread: 30_000,
        maskedMargin: null,
      },
    ]);
    assert.ok(s3Server.objects.size > 0, 'Snapshot blocks & manifest must be stored in S3 BlobStore');

    // --- 152.3: Automatic TTL / GC Reaper ---
    // Verify worker released/reaped completed job directories automatically (releaseOnCollect + 1s background TTL sweep)
    await delay(1_300);
    for (const ep of cluster.endpoints) {
      const hRes = await fetch(`${ep}/health`, {
        headers: { Authorization: `Bearer ${cluster.authToken}` },
      });
      const hJson = (await hRes.json()) as { trackedJobs: number; reapedJobs: number };
      assert.equal(hJson.trackedJobs, 0, `Worker ${ep} must have 0 trackedJobs after release/TTL sweep`);
      assert.ok(hJson.reapedJobs >= 0);
    }

    // Run `stagedSql.reapExpired` past the 60s TTL window -> purges staged_ballista_jobs, query_jobs, dispatches, and S3 snapshot blobs!
    const futureNow = new Date(Date.now() + 120_000);
    const reapRes = await stagedSql.reapExpired({
      now: futureNow,
      jobRetentionMs: 0,
      snapshotTtlMs: 0,
    });
    assert.equal(reapRes.deleted.stagedBallistaJobs, 1);
    assert.equal(reapRes.deleted.terminalQueryJobs, 1);
    assert.equal(reapRes.deleted.inputSnapshots, 1);
    assert.equal(s3Server.objects.size, 0, 'Expired input snapshot blobs must be deleted from S3 BlobStore');

    await assert.rejects(
      () => stagedSql.getJob(bobOrgAccess, fx.model, { jobId: submitted.job.id }),
      NotFound,
    );
  },
);

test(
  '152.4: Online Query Kernel hot-warm owner tiering & LRU eviction + lazy reload under tight FOUNDRY_KERNEL_MAX_BYTES',
  { skip: !nativeReady, timeout: 120_000 },
  async t => {
    const fx = await createPhase2Fixture();
    let lazyKernel: KernelClient | undefined;
    let eagerKernel: KernelClient | undefined;
    t.after(async () => {
      await lazyKernel?.stop();
      await eagerKernel?.stop();
      await fx.close();
    });

    const tenants = ['user:t-alpha', 'user:t-beta', 'user:t-gamma', 'user:t-delta'];
    for (const tenant of tenants) {
      await fx.grantFullOwner(tenant);
      const acc = await Access.load(fx.db, { owner: tenant, scopes: ['ontology:read', 'ontology:write'] });
      const graph = new Objects(fx.db, fx.model, acc);
      for (let i = 0; i < 60; i++) {
        await graph.create(
          { type: 'BulkOrder', id: `${tenant}-ord-${i}` },
          {
            id: `${tenant}-ord-${i}`,
            region: `${tenant}-reg-${'X'.repeat(320)}`,
            amount: i + 1,
          },
        );
      }
    }

    // Measure single-tenant footprint vs 4-tenant footprint using an unbounded probe kernel
    const probe = await KernelClient.start(kernelBinary!, { FOUNDRY_KERNEL_POLL_MS: '0' });
    const fullLoad = await probe.load(fx.db, fx.model, fx.url);
    await probe.stop();
    // Set memory budget to ~62% of full 4-tenant size: holds at most 2 tenants in RAM at once, never all 4!
    const tightBudget = Math.floor(fullLoad.bytes * 0.62);
    assert.ok(tightBudget > 8_192);

    // --- Part A: Demand-paged lazy tiering (`FOUNDRY_KERNEL_LAZY_OWNERS=1`) across 4 tenants ---
    lazyKernel = await KernelClient.start(kernelBinary!, {
      FOUNDRY_KERNEL_MAX_BYTES: String(tightBudget),
      FOUNDRY_KERNEL_LAZY_OWNERS: '1',
      FOUNDRY_KERNEL_POLL_MS: '0',
    });
    const initialLazyLoad = await lazyKernel.load(fx.db, fx.model, fx.url);
    assert.equal(initialLazyLoad.bytes, 0, 'Lazy owner load must initialize in 0 object bytes');

    for (const tenant of tenants) {
      const acc = await Access.load(fx.db, { owner: tenant, scopes: ['ontology:read'] });
      const graph = new Objects(fx.db, fx.model, acc);
      const res = await evaluateWithKernel(lazyKernel, fx.model, acc, graph, {
        set: { op: 'query', query: { type: 'BulkOrder' } },
        limit: 5,
      });
      assert.ok(res, `Expected kernel to serve ${tenant} via LRU eviction without fallback`);
      assert.equal(res.items.length, 5);

      const sqlRes = await executeOntologySql({
        db: fx.db,
        model: fx.model,
        access: acc,
        graph,
        kernel: lazyKernel,
        query: 'SELECT COUNT(*) AS cnt FROM "BulkOrder"',
      });
      assert.equal(Number(sqlRes.rows[0]!.cnt), 60);

      const h = await lazyKernel.health();
      assert.ok((h.bytes ?? 0) <= tightBudget, `Resident bytes ${h.bytes} must stay <= budget ${tightBudget}`);
      assert.equal(h.overBudget, false);
    }

    const afterFourHealth = await lazyKernel.health();
    assert.ok((afterFourHealth.evictions ?? 0) >= 2, `Expected >= 2 LRU evictions, got ${afterFourHealth.evictions}`);
    assert.ok((afterFourHealth.evictedOwners ?? 0) >= 1);

    // Commit a new row to evicted `user:t-alpha` while it is evicted, then query it -> must reload fresh state!
    const alphaWriteAcc = await Access.load(fx.db, {
      owner: 'user:t-alpha',
      scopes: ['ontology:read', 'ontology:write'],
    });
    const alphaGraph = new Objects(fx.db, fx.model, alphaWriteAcc);
    await alphaGraph.create(
      { type: 'BulkOrder', id: 'user:t-alpha-ord-new' },
      { id: 'user:t-alpha-ord-new', region: 'FRESH-AFTER-EVICTION', amount: 999 },
    );
    const alphaSql = await executeOntologySql({
      db: fx.db,
      model: fx.model,
      access: alphaWriteAcc,
      graph: alphaGraph,
      kernel: lazyKernel,
      query: 'SELECT COUNT(*) AS cnt FROM "BulkOrder"',
    });
    assert.equal(Number(alphaSql.rows[0]!.cnt), 61, 'Evicted owner must reload fresh committed rows on next query');
    await lazyKernel.stop();
    lazyKernel = undefined;

    // --- Part B: Default eager `/load` + post-load growth LRU eviction during `catch_up` ---
    const postGrowthProbe = await KernelClient.start(kernelBinary!, { FOUNDRY_KERNEL_POLL_MS: '0' });
    const loaded4 = await postGrowthProbe.load(fx.db, fx.model, fx.url);
    await postGrowthProbe.stop();

    const eagerBudget = loaded4.bytes + 4_096;
    eagerKernel = await KernelClient.start(kernelBinary!, {
      FOUNDRY_KERNEL_MAX_BYTES: String(eagerBudget),
      FOUNDRY_KERNEL_POLL_MS: '0',
    });
    await eagerKernel.load(fx.db, fx.model, fx.url);

    // Touch `user:t-delta` so `user:t-alpha`/`user:t-beta` remain older in LRU, then grow `user:t-delta` past `eagerBudget`
    const deltaAcc = await Access.load(fx.db, {
      owner: 'user:t-delta',
      scopes: ['ontology:read', 'ontology:write'],
    });
    const deltaGraph = new Objects(fx.db, fx.model, deltaAcc);
    await evaluateWithKernel(eagerKernel, fx.model, deltaAcc, deltaGraph, {
      set: { op: 'query', query: { type: 'BulkOrder' } },
      limit: 2,
    });
    for (let extra = 0; extra < 40; extra++) {
      await deltaGraph.create(
        { type: 'BulkOrder', id: `delta-burst-${extra}` },
        { id: `delta-burst-${extra}`, region: 'Z'.repeat(500), amount: extra },
      );
    }

    // `catch_up` on `user:t-delta` evicts cold tenants instead of returning 409 stale!
    const deltaAfterBurst = await evaluateWithKernel(eagerKernel, fx.model, deltaAcc, deltaGraph, {
      set: { op: 'query', query: { type: 'BulkOrder' } },
      limit: 5,
    });
    assert.ok(deltaAfterBurst, 'catch_up must evict cold unpinned owners instead of failing with 409 stale');
    const eagerHealth = await eagerKernel.health();
    assert.ok((eagerHealth.evictions ?? 0) >= 1, 'Expected catch_up to evict at least 1 cold owner');
    assert.equal(eagerHealth.overBudget, false);
  },
);

test(
  '152.5: Bulk coalesced batch indexing channel ingests 25,000 pipeline objects in a single coalesced commit',
  { skip: !nativeReady, timeout: 120_000 },
  async t => {
    const fx = await createPhase2Fixture();
    t.after(async () => {
      await fx.close();
    });

    const owner = 'user:bulk-indexer';
    await fx.grantFullOwner(owner);
    const access = await Access.load(fx.db, { owner, scopes: ['ontology:read', 'ontology:write'] });

    const localBlobStore = new LocalFsBlobStore(join(fx.workRoot, 'local-blobs'));
    const datasets = new Datasets(fx.db, {
      blobStore: localBlobStore,
      storageRoot: join(fx.workRoot, 'local-ds-cache'),
    });
    const pipelines = new Pipelines(fx.db, {
      snapshotStorageRoot: join(fx.workRoot, 'bulk-snaps'),
      datasets,
    });
    const indexing = new Indexing(fx.db);

    const srcDs = await datasets.createDataset(access, fx.model, {
      name: 'bulk-25k-source',
      primaryKey: ['id'],
    });
    const rows25k = Array.from({ length: 25_000 }, (_, i) => ({
      id: `BULK-${String(i + 1).padStart(6, '0')}`,
      region: i % 2 === 0 ? 'APAC' : 'EMEA',
      amount: (i % 100) + 1.25,
    }));
    await datasets.commitTransaction(access, fx.model, {
      datasetId: srcDs.id,
      kind: 'SNAPSHOT',
      rows: rows25k,
    });

    const bulkPipe = await pipelines.register(access, fx.model, {
      name: 'bulk-25k-ingest',
      version: '1.0.0',
      targetDatasource: 'BulkOrderFeed',
      definition: {
        executionEngine: 'datafusion',
        inputs: [{ alias: 'src', kind: 'dataset', datasetId: srcDs.id }],
        dag: {
          nodes: [
            { id: 'in_src', kind: 'input', inputAlias: 'src' },
            {
              id: 'pass_map',
              kind: 'map_fields',
              dropUnmapped: true,
              mappings: [
                { targetField: 'id', sourceField: 'id' },
                { targetField: 'region', sourceField: 'region' },
                { targetField: 'amount', sourceField: 'amount' },
              ],
            },
            { id: 'out_onto', kind: 'ontology_output', targetDatasource: 'BulkOrderFeed' },
          ],
          edges: [
            { from: 'in_src', to: 'pass_map' },
            { from: 'pass_map', to: 'out_onto' },
          ],
        },
      },
    });

    const commitsBefore = Number(
      (
        await fx.db.query<{ c: string }>(
          `SELECT count(*)::text AS c FROM ${fx.db.schema}.change_commits WHERE owner = $1`,
          [owner],
        )
      ).rows[0]!.c,
    );

    const build = await pipelines.run(access, fx.model, {
      pipelineId: bulkPipe.id,
      executionEngine: 'datafusion',
    });
    assert.equal(build.state, 'succeeded');
    assert.equal(build.emittedRows, 25_000);
    // 25,000 rows chunked at 10,000 rows/batch -> 3 index_transactions (instead of 25!)
    assert.equal(build.indexTxIds.length, 3);

    // ONE single `indexing.runOne()` call must coalesce and apply ALL 3 pending batch offsets (all 25,000 objects)!
    const appliedOnce = await indexing.runOne();
    assert.equal(appliedOnce, true);
    const anyMore = await indexing.runOne();
    assert.equal(anyMore, false, 'All 3 batch index_transactions must have been coalesced in the first runOne()');

    const commitsAfter = Number(
      (
        await fx.db.query<{ c: string }>(
          `SELECT count(*)::text AS c FROM ${fx.db.schema}.change_commits WHERE owner = $1`,
          [owner],
        )
      ).rows[0]!.c,
    );
    assert.equal(
      commitsAfter - commitsBefore,
      1,
      'Coalesced 25,000-row batch indexing must record exactly 1 change_commits entry',
    );

    const storedObjectsCount = Number(
      (
        await fx.db.query<{ c: string }>(
          `SELECT count(*)::text AS c FROM ${fx.db.schema}.objects WHERE projection = $1 AND owner = $2 AND type = 'BulkOrder'`,
          [fx.model.projection, owner],
        )
      ).rows[0]!.c,
    );
    assert.equal(storedObjectsCount, 25_000);
  },
);
