import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { isDeepStrictEqual } from 'node:util';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { InvalidInput, ServiceUnavailable, type Principal } from '../packages/core/identity.js';
import type { Classification } from '../packages/ontology/classification.js';
import { Ontology, parseOntologySql } from '../packages/ontology/model.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { KernelClient, KernelFailed } from '../packages/runtime/kernel/client.js';
import { defaultKernels } from '../packages/runtime/kernel/registry.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { OntologyClient } from '../packages/sdk/client.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

const sqlSuiteDoc: OntologyDocument = new Ontology({
  id: 'SqlOps',
  version: '1',
  interfaceTypes: [
    scenarioInterface,
    {
      apiName: 'DeniedInterface', description: 'Classified interface',
      classification: { sensitivity: 'CONFIDENTIAL', compartments: ['CONTRACT'] },
      properties: { id: { description: 'Identifier', schema: { type: 'string' }, required: true } },
      optionalProperties: [], links: {}, actions: {},
    },
    {
      apiName: 'Auditable',
      description: 'Common auditable interface across Order and Item',
      properties: {
        id: { description: 'Identifier', schema: { type: 'string' }, required: true },
        label: { description: 'Display label', schema: { type: 'string' }, required: true },
        secretBadge: {
          description: 'Classified badge',
          schema: { type: 'string' },
          required: false,
          classification: { sensitivity: 'CONFIDENTIAL', compartments: ['SEC'] },
        },
      },
      optionalProperties: ['secretBadge'],
      links: {},
      actions: {},
    },
  ],
  dataSources: [],
  functionTypes: [{
    apiName: 'ListItems', version: '1.0.0', description: 'Items with SQL column metadata', parameters: { type: 'object' }, returns: { type: 'object' },
    implementation: { kind: 'ontology_sql', sql: 'SELECT * FROM "Item"' },
  }],
  objectTypes: [
    {
      apiName: 'Order',
      displayName: 'Order',
      description: 'Customer order',
      primaryKey: 'id',
      titleProperty: 'region',
      interfaces: {
        Auditable: {
          properties: { id: 'id', label: 'region', secretBadge: 'classifiedTag' },
          links: {},
          actions: {},
        },
      },
      properties: {
        id: { description: 'Order ID', schema: { type: 'string' }, required: true },
        region: { description: 'Region', schema: { type: 'string' }, required: true },
        amount: { description: 'Order amount', schema: { type: 'integer' }, required: true },
        secretCode: { description: 'Property-security guarded secret', schema: { type: 'string' }, required: false },
        tier: { description: 'Cell-policy guarded tier', schema: { type: 'string' }, required: false },
        markings: { description: 'Row markings', schema: { type: 'array', items: { type: 'string' } }, required: false },
        classifiedTag: {
          description: 'Classified stored field',
          schema: { type: 'string' },
          required: false,
          classification: { sensitivity: 'CONFIDENTIAL', compartments: ['SEC'] },
        },
      },
    },
    {
      apiName: 'Item',
      displayName: 'Item',
      description: 'Order line item',
      primaryKey: 'id',
      titleProperty: 'title',
      interfaces: {
        DeniedInterface: { properties: { id: 'id' }, links: {}, actions: {} },
        Auditable: {
          properties: { id: 'id', label: 'title' },
          links: {},
          actions: {},
        },
      },
      properties: {
        id: { description: 'Item ID', schema: { type: 'string' }, required: true },
        title: { description: 'Item title', schema: { type: 'string' }, required: true },
        restrictedCost: { description: 'Hidden cost', schema: { type: 'number' }, required: false,
          classification: { sensitivity: 'CONFIDENTIAL', compartments: ['COST'] } },
        price: { description: 'Item price', schema: { type: 'number' }, required: true },
      },
    },
    {
      apiName: 'DeniedSummary', displayName: 'Summary', description: 'Classified type', primaryKey: 'id', titleProperty: 'id',
      classification: { sensitivity: 'CONFIDENTIAL', compartments: ['SUMMARY'] }, interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        detail: { description: 'Detail', schema: { type: 'string' }, required: false,
          classification: { sensitivity: 'RESTRICTED', compartments: ['DETAIL'] } },
      },
    },
    scenarioObjectType,
  ],
  linkTypes: [
    {
      apiName: 'DeniedLink', description: 'Classified relation',
      classification: { sensitivity: 'CONFIDENTIAL', compartments: ['RELATION'] },
      from: { type: 'Order', name: 'relatedItems', cardinality: 'many' },
      to: { type: 'Item', name: 'relatedOrders', cardinality: 'many' },
    },
    {
      apiName: 'HasItem',
      description: 'Order contains Item',
      from: { type: 'Order', name: 'items', cardinality: 'many' },
      to: { type: 'Item', name: 'order', cardinality: 'one' },
    },
  ],
  actionTypes: [
    ...scenarioReviewDefinitions,
    {
      apiName: 'UpdateOrderAmount',
      description: 'Update order amount',
      parameters: {
        type: 'object',
        properties: {
          order: { type: 'object', properties: { type: { const: 'Order' }, id: { type: 'string' } }, required: ['type', 'id'] },
          revision: { type: 'integer' },
          amount: { type: 'integer' },
        },
        required: ['order', 'revision', 'amount'],
      },
      objectParameters: { order: 'Order' },
      submissionCriteria: [],
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'order' },
          expectedRevision: { parameter: 'revision' },
          properties: { amount: { parameter: 'amount' } },
        },
      ],
      result: { type: 'Order', id: { parameter: 'order', path: ['id'] } },
    },
  ],
}).document;

test('73a: Ontology SQL parser (expression FROM, DECLARE/@param, backticks) and SQLi/DDL/DML rejection', () => {
  const model = new Ontology(sqlSuiteDoc);
  const exprFrom = parseOntologySql(
    `SELECT EXTRACT(YEAR FROM CAST('2026-01-01' AS DATE)) AS yr, TRIM(BOTH ' ' FROM "region") AS r FROM "Order"`,
    model,
  );
  assert.deepEqual(exprFrom.objectTypes, ['Order']);
  assert.deepEqual(exprFrom.linkTypes, []);

  for (const badSql of [
    'DROP TABLE "Order"',
    `INSERT INTO "Order" VALUES ('x', 'US', 1, '', '', '')`,
    `DELETE FROM "Order"`,
    'SELECT "id" FROM "Order"; DROP TABLE "Order"',
    'SELECT * FROM information_schema.tables',
    'SELECT * FROM pg_catalog.pg_tables',
    `COPY "Order" TO '/tmp/leak.csv'`,
  ]) {
    assert.throws(() => parseOntologySql(badSql, model), (err: unknown) => err instanceof InvalidInput);
  }
});

test('73: Ontology SQL Engine (DataFusion 56), pre-query masking side-channel proof, Scenario overlay, HTTP/MCP/SDK', async t => {
  const binary = resolveKernelBinary();
  if (!binary) {
    t.skip('eigos-kernel binary is not built');
    return;
  }
  process.env.EIGOS_KERNEL_BIN = binary;
  t.after(() => defaultKernels().stop());

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  const schema = 'eigos_sql_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  t.after(async () => {
    try {
      await flushFunctionInvocations(db);
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally { await db.close(); }
  });
  await initializeDatabase(db);

  const metadata = new Metadata(db, sqlSuiteDoc.id);
  const runtime = assembleRuntime(db, new Ontology(sqlSuiteDoc).resolvedDocument.functionTypes, new Map(), new Map());
  await setGrants(db, 'sql-publisher', [{ resource: sqlSuiteDoc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(db, { owner: 'sql-publisher', scopes: [] });
  const model = await metadata.publish(sqlSuiteDoc, runtime, publisher);

  // Configure property security:
  // - Order.secretCode requires view_property (alice does NOT have it; admin DOES)
  // - Order.tier has conditional cell policy: visible only when region == 'US'
  const baseGrants = [
    { resource: sqlSuiteDoc.id + '/object/DeniedSummary', permission: 'view_objects' as const },
    { resource: sqlSuiteDoc.id + '/function/ListItems', permission: 'execute_function' as const },
    { resource: sqlSuiteDoc.id, permission: 'view_definition' as const },
    { resource: `${sqlSuiteDoc.id}/object/Order`, permission: 'view_objects' as const },
    { resource: `${sqlSuiteDoc.id}/object/Item`, permission: 'view_objects' as const },
    { resource: `${sqlSuiteDoc.id}/object/OntologyScenario`, permission: 'view_objects' as const },
    { resource: `${sqlSuiteDoc.id}/interface/Auditable`, permission: 'view_definition' as const },
    { resource: `${sqlSuiteDoc.id}/link/HasItem`, permission: 'view_definition' as const },
    { resource: `${sqlSuiteDoc.id}/action/UpdateOrderAmount`, permission: 'apply_action' as const },
  ];
  await setGrants(db, 'alice', baseGrants);
  await setGrants(db, 'bob', baseGrants);
  await setGrants(db, 'admin', [
    ...baseGrants,
    { resource: `${sqlSuiteDoc.id}/property/Order/secretCode`, permission: 'view_property' as const },
  ]);

  const alicePrincipal: Principal = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
  const bobPrincipal: Principal = { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] };

  // Seed base objects & links before installing property security & markings policies
  const seedAlice = await Access.load(db, alicePrincipal, undefined, [sqlSuiteDoc.id]);
  const seedAliceObj = new Objects(db, model, seedAlice);
  await seedAliceObj.create({ type: 'Order', id: 'o1' }, { id: 'o1', region: 'US', amount: 120, secretCode: 'SEC-999', tier: 'gold', markings: ['MK-OK'], classifiedTag: 'TOP' });
  await seedAliceObj.create({ type: 'Order', id: 'o2' }, { id: 'o2', region: 'EU', amount: 300, secretCode: 'SEC-500', tier: 'basic', markings: ['MK-OK'], classifiedTag: 'TOP' });
  await seedAliceObj.create({ type: 'Order', id: 'o_hidden' }, { id: 'o_hidden', region: 'US', amount: 777, markings: ['MK-SECRET'] });
  await seedAliceObj.create({ type: 'Item', id: 'i1' }, { id: 'i1', title: 'Widget', price: 25.5 });
  await seedAliceObj.create({ type: 'Item', id: 'i2' }, { id: 'i2', title: 'HiddenWidget', price: 99.0 });
  await seedAliceObj.link({ type: 'HasItem', from: { type: 'Order', id: 'o1' }, to: { type: 'Item', id: 'i1' } });
  await seedAliceObj.link({ type: 'HasItem', from: { type: 'Order', id: 'o_hidden' }, to: { type: 'Item', id: 'i2' } });

  const seedBob = await Access.load(db, bobPrincipal, undefined, [sqlSuiteDoc.id]);
  const seedBobObj = new Objects(db, model, seedBob);
  await seedBobObj.create({ type: 'Order', id: 'b1' }, { id: 'b1', region: 'APAC', amount: 999, secretCode: 'BOB-SECRET', tier: 'vip', markings: ['MK-OK'] });

  // Install property security, markings memberships, and row/cell object policy
  await db.query(
    `INSERT INTO ${db.schema}.property_security(ontology, type, property) VALUES ($1, 'Order', 'secretCode')`,
    [sqlSuiteDoc.id],
  );
  await db.query(
    `INSERT INTO ${db.schema}.security_memberships(subject, kind, name) VALUES ('alice', 'marking', 'MK-OK'), ('bob', 'marking', 'MK-OK')`,
  );
  await db.query(
    `INSERT INTO ${db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'Order', $2)`,
    [
      sqlSuiteDoc.id,
      objectPolicySchema.parse({
        markingsProperty: 'markings',
        properties: {
          tier: { all: [{ property: 'region', op: 'equals', value: 'US' }] },
        },
      }),
    ],
  );

  const aliceAccess = await Access.load(db, alicePrincipal, undefined, [sqlSuiteDoc.id]);
  const aliceObjects = new Objects(db, model, aliceAccess);
  const bobAccess = await Access.load(db, bobPrincipal, undefined, [sqlSuiteDoc.id]);
  const bobObjects = new Objects(db, model, bobAccess);

  // 1. Fail-closed check when kernel is unavailable
  await assert.rejects(
    () => executeOntologySql({
      db, model, access: aliceAccess, graph: aliceObjects,
      query: 'SELECT "id" FROM "Order"',
      kernels: { kernelFor: async () => undefined },
    }),
    (err: unknown) => err instanceof ServiceUnavailable && /native DataFusion Query Kernel/i.test(err.message),
  );
  let lostCalled = false;
  await assert.rejects(
    () => executeOntologySql({
      db, model, access: aliceAccess, graph: aliceObjects,
      query: 'SELECT "id" FROM "Order"',
      kernels: {
        kernelFor: async () => ({
          supportsSql: async () => true,
          supports: async () => true,
          sqlQuery: async () => { throw new KernelFailed('Kernel crashed', true); },
        } as unknown as KernelClient),
        lost: () => { lostCalled = true; },
      },
    }),
    (err: unknown) => err instanceof ServiceUnavailable,
  );
  assert.equal(lostCalled, true, 'KernelFailed(lost=true) must invalidate dead kernel in registry');

  // Start native DataFusion Query Kernel
  const kernel = await KernelClient.start(binary);
  t.after(() => kernel.stop());
  const health = await kernel.health();
  assert.equal(health.protocol, 4);
  assert.equal(health.sql, true);
  await kernel.load(db, model, url);

  // Request metadata must not change admission to a model running inside Foundry.
  for (const relation of ['Item', 'DeniedSummary']) {
    await t.test('preserve model egress for ' + relation, async () => {
      const access = await Access.load(db, alicePrincipal, undefined, [sqlSuiteDoc.id]);
      const clearance: Classification = { sensitivity: 'INTERNAL', compartments: [] };
      let requestLabel: Classification | undefined;
      const measured = await Access.measureRequest(db, alicePrincipal, () => access.measureEgress(() => executeOntologySql({
        db, model, access, graph: new Objects(db, model, access), kernel,
        query: 'SELECT * FROM "' + relation + '"',
      }), clearance), label => { requestLabel = label; });
      if (relation === 'Item') {
        assert.equal(measured.result.rows.length, 2);
        assert.ok(measured.result.rows.every(row => row.restrictedCost === null));
      } else {
        assert.deepEqual(measured.result.rows, []);
      }
      assert.deepEqual(measured.classification, clearance);
      assert.deepEqual(requestLabel, relation === 'Item' ? clearance : { sensitivity: 'CONFIDENTIAL', compartments: ['SUMMARY'] });
    });
  }

  // 2. ObjectType + backtick normalization + GROUP BY + window function
  const aggRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: 'SELECT "region", SUM("amount") AS total, ROW_NUMBER() OVER (ORDER BY SUM("amount") DESC) AS rn FROM `SqlOps`.`Order` GROUP BY "region" ORDER BY rn',
  });
  assert.equal(aggRes.rowCount, 2);
  assert.equal(aggRes.truncated, false);
  assert.equal(aggRes.rows[0]?.region, 'EU');
  assert.equal(aggRes.rows[0]?.total, 300);
  assert.equal(aggRes.rows[0]?.rn, 1);
  assert.deepEqual(aggRes.readEvidence.objectTypes, ['Order']);

  // 3. Interface "$objectType" UNION ALL + LinkType JOIN
  const ifaceRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: 'SELECT "id", "label", "$objectType" FROM "Auditable" ORDER BY "id"',
  });
  assert.equal(ifaceRes.rowCount, 4);
  assert.deepEqual(
    ifaceRes.rows.map(r => [r.id, r.$objectType]),
    [['i1', 'Item'], ['i2', 'Item'], ['o1', 'Order'], ['o2', 'Order']],
  );
  assert.deepEqual(ifaceRes.readEvidence.interfaces, ['Auditable']);

  const joinRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: 'SELECT o."id" AS orderId, i."title", i."price" FROM "Order" o JOIN "links"."HasItem" l ON o."id" = l."from_id" JOIN "Item" i ON l."to_id" = i."id"',
  });
  assert.equal(joinRes.rowCount, 1);
  assert.equal(joinRes.rows[0]?.orderid ?? joinRes.rows[0]?.orderId, 'o1');
  assert.equal(joinRes.rows[0]?.title, 'Widget');
  assert.deepEqual(joinRes.readEvidence.linkTypes, ['HasItem']);

  // 3b. Link view semi-joins against readable endpoint rows (o_hidden edge must NOT leak!)
  const rawLinksRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: 'SELECT "from_id", "to_id" FROM "links"."HasItem" ORDER BY "from_id"',
  });
  assert.equal(rawLinksRes.rowCount, 1, 'Edges to/from hidden objects must be filtered out of links.* views');
  assert.equal(rawLinksRes.rows[0]?.from_id, 'o1');

  // 3c. Expression FROM (EXTRACT / TRIM) works without misparsing as a table reference
  const exprFromRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: `SELECT EXTRACT(YEAR FROM CAST('2026-01-01' AS DATE)) AS yr, TRIM(BOTH ' ' FROM "region") AS r FROM "Order" WHERE "id" = 'o1'`,
  });
  assert.equal(exprFromRes.rowCount, 1);
  assert.equal(Number(exprFromRes.rows[0]?.yr), 2026);
  assert.equal(exprFromRes.rows[0]?.r, 'US');

  // 3d. Aggregate query propagates row markings even when markings column is not selected
  const freshMarkAccess = await Access.load(db, alicePrincipal, undefined, [sqlSuiteDoc.id]);
  await freshMarkAccess.measureEgress(() => executeOntologySql({
    db, model, access: freshMarkAccess, graph: new Objects(db, model, freshMarkAccess), kernel,
    query: 'SELECT COUNT(*) AS cnt FROM "Order"',
  }));
  assert.ok(freshMarkAccess.readMarkingsSnapshot().includes('MK-OK'), 'Aggregate SQL must propagate scanned row markings to Access');

  // 4. DECLARE @param + $param binding + explain: true + maxRows truncation
  const declRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: 'DECLARE @minAmt INT = 150; SELECT "id", "amount" FROM "Order" WHERE "amount" >= @minAmt ORDER BY "amount" DESC',
    explain: true,
  });
  assert.equal(declRes.rowCount, 1);
  assert.equal(declRes.rows[0]?.id, 'o2');
  assert.ok(declRes.explainPlan && declRes.explainPlan.includes('logical_plan'));

  const overrideRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: 'DECLARE @minAmt INT = 150; SELECT "id" FROM "Order" WHERE "amount" >= @minAmt ORDER BY "id"',
    parameters: { minAmt: 100 },
    maxRows: 1,
  });
  assert.equal(overrideRes.rowCount, 1);
  assert.equal(overrideRes.truncated, true);

  // 5. HIDDEN-COLUMN SIDE-CHANNEL PROOF (pre-query masking!)
  const sideChannel = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: `SELECT COUNT(*) AS cnt FROM "Order" WHERE "secretCode" > 'A'`,
  });
  assert.equal(sideChannel.rows[0]?.cnt, 0, 'Hidden column WHERE predicate must match 0 rows (no side-channel leak)');

  // Conditional cell policy proof: EU row's tier is masked to NULL BEFORE WHERE!
  const cellSideChannel = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: `SELECT "id", "tier" FROM "Order" WHERE "tier" = 'basic'`,
  });
  assert.equal(cellSideChannel.rowCount, 0, 'Conditional cell-masked value must not match WHERE predicate');

  const cellVisible = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: `SELECT "id", "tier" FROM "Order" ORDER BY "id"`,
  });
  assert.equal(cellVisible.rows[0]?.tier, 'gold');
  assert.equal(cellVisible.rows[1]?.tier, null);

  // 6. Cross-owner isolation
  const bobRes = await executeOntologySql({
    db, model, access: bobAccess, graph: bobObjects, kernel,
    query: 'SELECT "id", "region" FROM "Order"',
  });
  assert.equal(bobRes.rowCount, 1);
  assert.equal(bobRes.rows[0]?.id, 'b1');

  // 7. SQL injection / DDL / DML / system-table rejection
  for (const badSql of [
    'DROP TABLE "Order"',
    `INSERT INTO "Order" VALUES ('x', 'US', 1, '', '', '')`,
    `DELETE FROM "Order"`,
    'SELECT "id" FROM "Order"; DROP TABLE "Order"',
    'SELECT * FROM information_schema.tables',
    'SELECT * FROM pg_catalog.pg_tables',
    `COPY "Order" TO '/tmp/leak.csv'`,
  ]) {
    await assert.rejects(
      () => executeOntologySql({ db, model, access: aliceAccess, graph: aliceObjects, kernel, query: badSql }),
      (err: unknown) => err instanceof InvalidInput,
      `Expected InvalidInput for: ${badSql}`,
    );
  }

  // 8. Read-after-write freshness
  await aliceObjects.create({ type: 'Order', id: 'o3' }, { id: 'o3', region: 'US', amount: 555, markings: ['MK-OK'] });
  const freshRes = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: `SELECT "id", "amount" FROM "Order" WHERE "id" = 'o3'`,
  });
  assert.equal(freshRes.rowCount, 1);
  assert.equal(freshRes.rows[0]?.amount, 555);

  // 9. Scenario overlay isolation
  const scenarios = new Scenarios(db);
  const sc = await scenarios.create(aliceAccess, model, { name: 'What-if pricing', requestId: randomUUID() });
  const scModel = await scenarios.view(aliceAccess, model, sc.id);
  const scObjects = new Objects(db, scModel, aliceAccess);
  await scObjects.edit({ type: 'Order', id: 'o1' }, 1, { amount: 9999 });

  const scSql = await executeOntologySql({
    db, model: scModel, access: aliceAccess, graph: scObjects, kernel,
    query: `SELECT "amount" FROM "Order" WHERE "id" = 'o1'`,
  });
  assert.equal(scSql.rows[0]?.amount, 9999);
  assert.equal(scSql.readEvidence.scenarioId, sc.id);

  const liveSql = await executeOntologySql({
    db, model, access: aliceAccess, graph: aliceObjects, kernel,
    query: `SELECT "amount" FROM "Order" WHERE "id" = 'o1'`,
  });
  assert.equal(liveSql.rows[0]?.amount, 120);
  assert.equal(liveSql.readEvidence.scenarioId, null);

  // 10. Gateway HTTP + MCP + SDK end-to-end


  const devToken = 'sql-suite-token-'.repeat(2);
  const cappedToken = devToken + '-limited';
  const internal: Classification = { sensitivity: 'INTERNAL', compartments: [] };
  await db.query(`INSERT INTO ${db.schema}.client_clearances(client_id,clearance) VALUES('sql-limited',$1)`, [internal]);
  const config = readConfig({
    DATABASE_URL: url,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
  });
  const host = createHostApp(
    config,
    db,
    { ...runtime, projectTaskResult: (v: unknown) => v },
    sqlSuiteDoc.id,
    async token => {
      if (token === devToken) return alicePrincipal;
      if (token === cappedToken) return { ...alicePrincipal, clientId: 'sql-limited' };
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // SDK client .sql()
  const sdk = new OntologyClient({ baseUrl, token: devToken, ontology: sqlSuiteDoc.id });
  const sdkRes = await sdk.sql('SELECT "id", "amount" FROM "Order" WHERE "amount" >= $min ORDER BY "amount" DESC', {
    parameters: { min: 200 },
  });
  assert.equal(sdkRes.rowCount, 2);
  assert.equal(sdkRes.rows[0]?.id, 'o3');
  assert.equal(sdkRes.readEvidence.ontology, sqlSuiteDoc.id);

  // MCP tools/list + query_ontology_sql + describe_ontology SQL hints
  const mcpCall = async (method: string, params: Record<string, unknown>, path = '/mcp', bearer = devToken) => {
    const r = await fetch(baseUrl + path, {
      method: 'POST',
      headers: {
        authorization: `Bearer ${bearer}`,
        'content-type': 'application/json',
        accept: 'application/json, text/event-stream',
      },
      body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method, params }),
    });
    assert.equal(r.status, 200);
    return await r.json() as { result?: { tools?: { name: string }[]; content?: { text: string }[]; isError?: boolean; _meta?: Record<string, Classification> } };
  };

  const tools = new Set((await mcpCall('tools/list', {})).result?.tools?.map(x => x.name));
  assert.ok(tools.has('query_ontology_sql'), 'MCP must register query_ontology_sql');

  const descPayload = JSON.parse((await mcpCall('tools/call', { name: 'describe_ontology', arguments: { ontology: sqlSuiteDoc.id } })).result!.content![0]!.text);
  assert.ok(descPayload.sql, 'describe_ontology must include compact SQL hints');
  assert.ok(descPayload.sql.objectTypes.includes('"Order"'));
  assert.ok(descPayload.sql.linkTypes.some((s: string) => s.includes('"links"."HasItem"')));

  const mcpSqlPayload = JSON.parse((await mcpCall('tools/call', {
    name: 'query_ontology_sql',
    arguments: { ontology: sqlSuiteDoc.id, query: 'SELECT COUNT(*) AS total FROM "Order"' },
  })).result!.content![0]!.text);
  const failures: string[] = [];
  for (const [type, field] of [['Order', 'classifiedTag'], ['Auditable', 'secretBadge']] as const) {
    const { result } = await mcpCall('tools/call', {
      name: 'query_ontology_sql', arguments: { ontology: sqlSuiteDoc.id, query: 'SELECT * FROM "' + type + '"' },
    });
    assert.ok(result && !result.isError, result?.content?.[0]?.text);
    const { columns, rows } = JSON.parse(result.content![0]!.text);
    assert.ok(columns.some((column: { name: string }) => column.name === field), field);
    assert.ok(rows.length > 0 && rows.every((row: Record<string, unknown>) => row[field] === null), field);
    const label = result._meta?.['mdn.foundry/classification'];
    if (!label || label.compartments.includes('SEC')) failures.push(field);
  }
  const denied = (await mcpCall('tools/call', {
    name: 'query_ontology_sql', arguments: { query: 'SELECT * FROM "DeniedSummary"' },
  })).result!;
  assert.ok(!denied.isError, denied.content?.[0]?.text);
  const empty = JSON.parse(denied.content![0]!.text);
  assert.deepEqual(empty.rows, []);
  assert.ok(empty.columns.some((column: { name: string }) => column.name === 'detail'));
  if (!isDeepStrictEqual(denied._meta?.['mdn.foundry/classification'],
    { sensitivity: 'CONFIDENTIAL', compartments: ['SUMMARY'] })) failures.push('denied type');
  assert.equal(mcpSqlPayload.rows[0]?.total, 3);
  const counts = [
    ['objectTypes', 'Item', internal],
    ['objectTypes', 'DeniedSummary', { sensitivity: 'CONFIDENTIAL', compartments: ['SUMMARY'] }],
    ['interfaces', 'DeniedInterface', { sensitivity: 'CONFIDENTIAL', compartments: ['CONTRACT'] }],
    ['linkTypes', 'DeniedLink', { sensitivity: 'CONFIDENTIAL', compartments: ['RELATION'] }],
  ] as const;
  for (const bearer of [devToken, cappedToken]) for (const transport of ['HTTP', 'MCP']) {
    const sql = async (args: { query: string; explain?: boolean }, error = false) => {
      let content: string, label: Classification | undefined;
      if (transport === 'HTTP') {
        const response = await fetch(baseUrl + '/api/v2/ontologies/' + sqlSuiteDoc.id + '/sql/query', {
          method: 'POST', headers: { authorization: 'Bearer ' + bearer, 'content-type': 'application/json' },
          body: JSON.stringify(args),
        });
        content = await response.text();
        assert.equal(response.status, error ? 400 : 200, content.slice(0, 200));
        label = JSON.parse(response.headers.get('mdn-classification') ?? 'null') ?? undefined;
      } else {
        const { result } = await mcpCall('tools/call', { name: 'query_ontology_sql', arguments: args }, '/mcp', bearer);
        assert.ok(result);
        assert.equal(Boolean(result.isError), error, result.content?.[0]?.text);
        content = result.content![0]!.text;
        label = result._meta?.['mdn.foundry/classification'];
      }
      return { content, label };
    };
    for (const [field, name, classification] of counts) {
      const relation = (field === 'linkTypes' ? '"links".' : '') + '"' + name + '"';
      const { content, label } = await sql({ query: 'SELECT COUNT(*) AS total FROM ' + relation });
      const { readEvidence, rows } = JSON.parse(content);
      assert.deepEqual(readEvidence[field], [name]);
      assert.equal(rows[0].total, name === 'Item' ? 2 : 0);
      const expected = bearer === cappedToken && name !== 'Item' ? undefined : classification;
      if (!isDeepStrictEqual(label, expected)) failures.push(transport + (bearer === cappedToken ? ' capped count ' : ' count ') + name + ' ' + JSON.stringify(label));
    }
    for (const [kind, args] of Object.entries({
      star: { query: 'SELECT * FROM "Item"' },
      visible: { query: 'SELECT "id" FROM "Item"' },
      plan: { query: 'SELECT "restrictedCost" AS "amount" FROM "Item"', explain: true },
      error: { query: 'SELECT "unknownField" FROM "Item"' },
    })) {
      const { content, label } = await sql(args, kind === 'error');
      if (kind === 'visible') assert.doesNotMatch(content, /restrictedCost/);
      else assert.match(content, /restrictedCost/);
      if (kind === 'plan') assert.match(JSON.parse(content).explainPlan, /restrictedCost/);
      // A null cell, plan or error can include a masked property name without its value.
      const expected = internal;
      if (!isDeepStrictEqual(label, expected)) failures.push(transport + (bearer === cappedToken ? ' capped ' : ' uncapped ') + kind + ' ' + JSON.stringify(label));
    }
  }
  const fn = (await mcpCall('tools/call', { name: 'evaluate_ontology', arguments: { function: 'ListItems', input: {} } }, '/mcp/admin')).result!;
  assert.ok(!fn.isError, fn.content?.[0]?.text);
  assert.match(fn.content![0]!.text, /restrictedCost/);
  if (!isDeepStrictEqual(fn._meta?.['mdn.foundry/classification'], internal)) failures.push('SQL Function');
  const masked = (await mcpCall('tools/call', { name: 'evaluate_ontology', arguments: { function: 'ListItems', input: {} } }, '/mcp/admin', cappedToken)).result!;
  assert.ok(!masked.isError, masked.content?.[0]?.text);
  assert.match(masked.content![0]!.text, /restrictedCost/);
  assert.deepEqual(masked._meta?.['mdn.foundry/classification'], internal);
  assert.deepEqual(failures, []);
});
