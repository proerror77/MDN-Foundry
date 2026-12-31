import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { resolve } from 'node:path';
import { test } from 'node:test';
import type { QueryResultRow } from 'pg';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, FunctionFailed, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import { ontologySchema, type OntologyDocument } from '../packages/ontology/schema.js';
import { Access, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database, type Sql } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { defaultKernels } from '../packages/runtime/kernel/registry.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { OntologyClient } from '../packages/sdk/client.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

const sqlRowsReturnSchema = {
  type: 'object',
  properties: {
    columns: {
      type: 'array',
      items: {
        type: 'object',
        properties: { name: { type: 'string' }, dataType: { type: 'string' } },
        required: ['name', 'dataType'],
      },
    },
    rows: { type: 'array', items: { type: 'object' } },
    rowCount: { type: 'integer' },
    truncated: { type: 'boolean' },
  },
  required: ['columns', 'rows', 'rowCount', 'truncated'],
};

function makeSqlFunctionsDoc(version: string, sql: string, returns: Record<string, unknown> = sqlRowsReturnSchema): OntologyDocument {
  return new Ontology({
    id: 'SqlFnOps',
    version,
    interfaceTypes: [scenarioInterface],
    dataSources: [],
    objectTypes: [
      {
        apiName: 'Order',
        displayName: 'Order',
        description: 'Customer order',
        primaryKey: 'id',
        titleProperty: 'region',
        interfaces: {},
        properties: {
          id: { description: 'Order ID', schema: { type: 'string' }, required: true },
          region: { description: 'Region', schema: { type: 'string' }, required: true },
          amount: { description: 'Order amount', schema: { type: 'integer' }, required: true },
        },
      },
      scenarioObjectType,
    ],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'TopOrdersByRegion',
        description: 'Declarative Ontology SQL function returning high-value orders by region',
        version: version === '1' ? '1.0.0' : '1.1.0',
        parameters: {
          type: 'object',
          properties: {
            region: { type: 'string' },
            minAmount: { type: 'integer' },
          },
          required: ['region', 'minAmount'],
        },
        returns,
        implementation: {
          kind: 'ontology_sql',
          sql,
          maxRows: 50,
        },
      },
    ],
    actionTypes: [...scenarioReviewDefinitions],
  }).document;
}

async function dropTestSchema(db: Database) {
  try {
    // Invocation inserts reference releases. Drain them before DROP takes exclusive locks.
    await flushFunctionInvocations(db);
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
  } finally {
    await db.close();
  }
}

test('74: publication history reads a bounded snapshot and checks distinct bodies across pages', async t => {
  const db = new Database(process.env.EIGOS_TEST_DATABASE_URL!, 'eigos_history_' + randomUUID().replaceAll('-', ''));
  t.after(() => dropTestSchema(db));
  await initializeDatabase(db);
  const doc = {
    ...makeSqlFunctionsDoc('1', 'SELECT "id", "amount" FROM "Order" WHERE "region" = $region AND "amount" >= $minAmount'),
    valueTypes: [{ apiName: 'Label', description: 'Order label', version: '1', schema: { type: 'string' } }],
  };
  const metadata = new Metadata(db, doc.id);
  const runtime = assembleRuntime(db, new Ontology(doc).resolvedDocument.functionTypes, new Map(), new Map());
  await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
  await metadata.publish(doc, runtime, publisher);

  // The final retired release shares a digest hint with the others. Its body can still differ.
  const old = { ...doc, version: 'retired' };
  await db.query(`INSERT INTO ${db.schema}.releases (digest, definition_digest, body, state)
    SELECT 'history-' || i, 'same-hint', $1::jsonb, 'retired' FROM generate_series(1, 6) i`, [old]);
  const differentFunction = { ...old, functionTypes: [{ ...old.functionTypes[0]!, description: 'Changed function' }] };
  const differentType = { ...old, valueTypes: [{ ...old.valueTypes[0]!, schema: { type: 'string', minLength: 1 } }] };
  const update = `UPDATE ${db.schema}.releases SET body=$1 WHERE digest='history-6'`;

  await db.transaction(async client => {
    const prepare = () => metadata.prepare(doc, runtime, publisher, undefined, undefined, { client });
    const query = db.query.bind(db);
    const pages: number[] = [];
    const parse = t.mock.method(ontologySchema, 'parse');
    const checkClosed = async () => {
      const cursors = await query('SELECT name FROM pg_cursors WHERE statement LIKE $1', ['%' + db.schema + '.releases%'], client);
      assert.deepEqual(cursors.rows, []);
    };
    db.query = async <T extends QueryResultRow>(sql: string, params?: unknown[], tx?: Sql) => {
      const result = await query<T>(sql, params, tx);
      if (/^FETCH /i.test(sql) || (/^SELECT body FROM/i.test(sql) && sql.includes("'active','retired'"))) {
        assert.equal(tx, client);
        pages.push(result.rows.length);
        // Another connection changes a still-unread release. Only the next prepare can see it.
        if (pages.length === 1) await query(update, [differentFunction]);
      }
      return result;
    };
    await prepare();
    await checkClosed();
    assert.deepEqual(pages, [2, 2, 2, 1]);
    const retired = parse.mock.calls.filter(call => (call.arguments[0] as OntologyDocument).version === old.version);
    assert.equal(retired.length, 1, 'compile identical retired bodies only once across pages');
    parse.mock.restore();
    await assert.rejects(prepare, (e: unknown) => e instanceof Conflict && /Function versions are immutable/.test(e.message));
    await checkClosed();
    await query(update, [differentType], client);
    await assert.rejects(prepare, (e: unknown) => e instanceof Conflict && /Value Type constraints/.test(e.message));
    await checkClosed();
    await query(update, [old], client);
    await prepare();
    await checkClosed();

    // A failed FETCH aborts the transaction. CLOSE must not replace that error with 25P02.
    await query('SAVEPOINT history_error', [], client);
    db.query = (sql, params, tx) => query(sql.startsWith('FETCH ') ? 'SELECT 1/0' : sql, params, tx);
    await assert.rejects(prepare, { code: '22012' });
    db.query = query;
    await query('ROLLBACK TO SAVEPOINT history_error', [], client);
    await checkClosed();
  });
});

test('74: Declarative ontology_sql Functions — validation, immutable versioning, Gateway/MCP/SDK execution, Scenario support', async t => {
  const binary = resolveKernelBinary();

  // 1. Model-level validation at new Ontology(...)
  assert.throws(
    () => makeSqlFunctionsDoc('1', 'DELETE FROM "Order"'),
    /read-only|Forbidden/i,
    'DDL/DML in ontology_sql Function must be rejected at Ontology construction',
  );
  assert.throws(
    () => makeSqlFunctionsDoc('1', 'SELECT * FROM "NonExistentTable"'),
    /Unknown Ontology table/i,
    'Unknown ObjectType in ontology_sql Function must be rejected at Ontology construction',
  );
  assert.throws(
    () => new Ontology({
      ...makeSqlFunctionsDoc('1', 'SELECT "id" FROM "Order"'),
      functionTypes: [{
        apiName: 'BadEditSql',
        description: 'Edit SQL function must fail',
        version: '1.0.0',
        edits: true,
        parameters: { type: 'object', properties: {} },
        returns: sqlRowsReturnSchema,
        implementation: { kind: 'ontology_sql', sql: 'SELECT "id" FROM "Order"' },
      }],
    }),
    /read-only/i,
    'ontology_sql Function with edits: true must be rejected by schema',
  );

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_sqlfn_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  let closeGateway: (() => Promise<void>) | undefined;
  t.after(async () => {
    // One hook owns teardown so a failed cleanup cannot skip later resources.
    try {
      await closeGateway?.();
    } finally {
      try {
        if (binary) await defaultKernels().stop();
      } finally {
        await dropTestSchema(db);
      }
    }
  });
  await initializeDatabase(db);

  const v1Doc = makeSqlFunctionsDoc(
    '1',
    'SELECT "id", "amount" FROM "Order" WHERE "region" = $region AND "amount" >= $minAmount ORDER BY "amount" DESC',
  );
  const metadata = new Metadata(db, v1Doc.id);
  const runtime = assembleRuntime(db, new Ontology(v1Doc).resolvedDocument.functionTypes, new Map(), new Map());
  await setGrants(db, 'fn-publisher', [{ resource: v1Doc.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(db, { owner: 'fn-publisher', scopes: [] });
  const modelV1 = await metadata.publish(v1Doc, runtime, publisher);

  // 2. Versioning immutability check: changing SQL without bumping function version must fail
  const tamperedV1 = {
    ...v1Doc,
    version: '2',
    functionTypes: [{
      ...v1Doc.functionTypes[0]!,
      implementation: {
        kind: 'ontology_sql' as const,
        sql: 'SELECT "id" FROM "Order" WHERE "region" = $region AND "amount" >= $minAmount',
        maxRows: 50,
      },
    }],
  };
  await assert.rejects(
    () => metadata.publish(tamperedV1, runtime, publisher),
    (err: unknown) => err instanceof Conflict && /immutable/i.test(err.message),
  );

  // Bumping function version to 1.1.0 succeeds
  const v2Doc = makeSqlFunctionsDoc(
    '2',
    'SELECT "id", "region", "amount" FROM "Order" WHERE "region" = $region AND "amount" >= $minAmount ORDER BY "amount" DESC',
  );
  const modelV2 = await metadata.publish(v2Doc, runtime, publisher);

  // Seed data & grants
  const alicePrincipal: Principal = { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(db, 'alice', [
    { resource: v2Doc.id, permission: 'view_definition' },
    { resource: `${v2Doc.id}/object/Order`, permission: 'view_objects' },
    { resource: `${v2Doc.id}/object/OntologyScenario`, permission: 'view_objects' },
    { resource: `${v2Doc.id}/function/TopOrdersByRegion`, permission: 'execute_function' },
  ]);
  const aliceAccess = await Access.load(db, alicePrincipal, undefined, [v2Doc.id]);
  const aliceObjects = new Objects(db, modelV2, aliceAccess);
  await aliceObjects.create({ type: 'Order', id: 'ord-1' }, { id: 'ord-1', region: 'US', amount: 150 });
  await aliceObjects.create({ type: 'Order', id: 'ord-2' }, { id: 'ord-2', region: 'US', amount: 420 });
  await aliceObjects.create({ type: 'Order', id: 'ord-3' }, { id: 'ord-3', region: 'EU', amount: 900 });





  // Verify ontology_sql Functions fail closed for offline transaction-local ScenarioEvaluations
  assert.equal(runtime.functions.supportsScenarioEvaluation(modelV2, 'TopOrdersByRegion'), false);

  if (!binary) {
    t.skip('eigos-kernel binary is not built (validated schema, model, immutable versioning, and ScenarioEvaluation guard)');
    return;
  }
  process.env.EIGOS_KERNEL_BIN = binary;

  // 3. Start Gateway and invoke via SDK evaluate() + MCP evaluate_ontology + Scenario
  const devToken = 'sql-fn-suite-token-'.repeat(2);
  const config = readConfig({
    DATABASE_URL: url,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: devToken,
  });
  const host = createHostApp(
    config,
    db,
    { ...runtime, projectTaskResult: (v: unknown) => v },
    v2Doc.id,
    async token => {
      if (token === devToken) return alicePrincipal;
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  closeGateway = () => new Promise<void>(resolveClose => server.close(() => resolveClose()));
  await once(server, 'listening');
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const sdk = new OntologyClient({ baseUrl, token: devToken, ontology: v2Doc.id });
  const fnResult = await sdk.evaluate<{
    columns: { name: string; dataType: string }[];
    rows: { id: string; region: string; amount: number }[];
    rowCount: number;
    truncated: boolean;
  }>('TopOrdersByRegion', { region: 'US', minAmount: 200 });
  assert.equal(fnResult.rowCount, 1);
  assert.equal(fnResult.truncated, false);
  assert.equal(fnResult.rows[0]?.id, 'ord-2');
  assert.equal(fnResult.rows[0]?.amount, 420);

  // Scenario execution of published ontology_sql Function
  const scenarios = new Scenarios(db);
  const sc = await scenarios.create(aliceAccess, modelV2, { name: 'SQL Function Scenario', requestId: randomUUID() });
  const scModel = await scenarios.view(aliceAccess, modelV2, sc.id);
  const scObjects = new Objects(db, scModel, aliceAccess);
  await scObjects.edit({ type: 'Order', id: 'ord-1' }, 1, { amount: 888 });

  const scResult = await sdk.evaluate<{ rows: { id: string; amount: number }[]; rowCount: number }>(
    'TopOrdersByRegion',
    { region: 'US', minAmount: 200 },
    { scenarioId: sc.id },
  );
  assert.equal(scResult.rowCount, 2);
  assert.equal(scResult.rows[0]?.id, 'ord-1');
  assert.equal(scResult.rows[0]?.amount, 888);

  // MCP evaluate_ontology invocation (admin profile)
  const mcpRes = await fetch(`${baseUrl}/mcp/admin`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${devToken}`,
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({
      jsonrpc: '2.0',
      id: randomUUID(),
      method: 'tools/call',
      params: {
        name: 'evaluate_ontology',
        arguments: { ontology: v2Doc.id, function: 'TopOrdersByRegion', input: { region: 'EU', minAmount: 100 } },
      },
    }),
  });
  assert.equal(mcpRes.status, 200);
  const mcpBody = await mcpRes.json() as { result?: { content?: { text: string }[] } };
  const mcpParsed = JSON.parse(mcpBody.result!.content![0]!.text);
  assert.equal(mcpParsed.rowCount, 1);
  assert.equal(mcpParsed.rows[0]?.id, 'ord-3');

  // Contract violation check: return schema mismatch fails with FunctionFailed
  const badReturnDoc = new Ontology({
    ...v2Doc,
    version: '3',
    functionTypes: [{
      ...v2Doc.functionTypes[0]!,
      version: '2.0.0',
      returns: { type: 'object', properties: { impossibleField: { type: 'string' } }, required: ['impossibleField'] },
    }],
  }).document;
  const modelV3 = await metadata.publish(badReturnDoc, runtime, publisher);
  await assert.rejects(
    () => runtime.functions.invoke(
      modelV3,
      'TopOrdersByRegion',
      { region: 'US', minAmount: 100 },
      { principal: alicePrincipal, objects: new Objects(db, modelV3, aliceAccess), signal: AbortSignal.timeout(10_000) },
    ),
    (err: unknown) => err instanceof FunctionFailed,
  );
});
