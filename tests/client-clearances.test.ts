import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { digest, NotFound, PermissionDenied } from '../packages/core/identity.js';
import { foundryDataSourceRid, foundryObjectTypeRid, foundryPipelineRid, foundryPropertyRid } from '../packages/core/rid.js';
import type { Classification } from '../packages/ontology/classification.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Applications } from '../packages/runtime/applications.js';
import { Effects } from '../packages/runtime/effects.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { getHotReadCacheStats, ontologyServices } from '../packages/runtime/services.js';
import { DataHealthEngine } from '../packages/runtime/data-health.js';
import { NotificationEgressDispatcher } from '../packages/runtime/notification-egress.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import type { Database, Sql } from '../packages/runtime/database.js';
import { defaultKernels } from '../packages/runtime/kernel/registry.js';
import type { FunctionHandler } from '../packages/runtime/functions.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { ResourceCatalog } from '../packages/runtime/resource-catalog.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { fixture, principal } from './platform-fixture.js';

const limited = { ...principal, clientId: 'reader' };
const other = { ...principal, clientId: 'other' };
const internal: Classification = { sensitivity: 'INTERNAL', compartments: [] };
const confidential: Classification = { sensitivity: 'CONFIDENTIAL', compartments: [] };
const high: Classification = { sensitivity: 'RESTRICTED', compartments: ['HR', 'IT'] };

async function cap(db: Database, label = internal, client?: Sql) {
  await db.query(`INSERT INTO ${db.schema}.client_clearances VALUES ($1,$2)
    ON CONFLICT (client_id) DO UPDATE SET clearance=EXCLUDED.clearance`, [limited.clientId, label], client);
}

for (const mode of ['online', 'maintenance'] as const) {
  test(`client clearances upgrade in ${mode} mode and invalidate cached grants`, async t => {
    const { db, close } = await fixture();
    t.after(close);
    await db.query(`DROP TABLE IF EXISTS ${db.schema}.client_clearances`);
    await db.query(`DELETE FROM ${db.schema}.schema_migrations WHERE id='0.20.3-client-clearances'`);
    for (const table of ['pipeline_sync_schedules', 'data_health_checks', 'data_health_alerts']) {
      await db.query(`ALTER TABLE ${db.schema}.${table} DROP COLUMN IF EXISTS client_id`);
    }
    const workerTables = ['index_transactions', 'inbound_listeners', 'observation_interests', 'process_notifications', 'object_rules'];
    for (const table of workerTables) {
      await db.query(`ALTER TABLE ${db.schema}.${table} DROP COLUMN IF EXISTS client_id, DROP COLUMN IF EXISTS member_access`);
    }
    await upgradePublicationStorage(db, { mode });
    for (const table of workerTables) {
      await db.query(`SELECT client_id, member_access FROM ${db.schema}.${table} LIMIT 0`);
    }
    for (const table of ['pipeline_sync_schedules', 'data_health_checks', 'data_health_alerts']) {
      await db.query(`SELECT client_id FROM ${db.schema}.${table} LIMIT 0`);
    }
    const visible = async () => (await Access.load(db, limited)).canSeeModelData(confidential);
    assert.equal(await visible(), true);
    await cap(db);
    assert.equal(await visible(), false);
    await cap(db, high);
    assert.equal(await visible(), true);
    await cap(db);
    assert.equal(await visible(), false);
    await db.query(`DELETE FROM ${db.schema}.client_clearances`);
    assert.equal(await visible(), true);
    await upgradePublicationStorage(db, { mode });
  });
}

for (const memberAccess of [false, true]) {
  for (const cappedFirst of [false, true]) {
    test(`client cache isolation, member=${memberAccess}, capped first=${cappedFirst}`, async t => {
      const { db, close } = await fixture();
      t.after(close);
      await cap(db);
      const inputs = [limited, other, principal].map(p => ({ ...p, ...(memberAccess ? { memberAccess: true as const } : {}) }));
      if (!cappedFirst) inputs.reverse();
      const check = (views: Access[]) => {
        for (const view of views) assert.equal(view.canSeeModelData(confidential), view.principal.clientId !== limited.clientId);
      };
      const views: Access[] = [];
      for (const p of inputs) views.push(await Access.load(db, p));
      check(views);
      await db.transaction(async client => {
        await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
        await Access.refreshGroup(views, client);
        check(views);
        await cap(db, high, client);
        for (const v of views) await v.refresh(client);
        assert.ok(views.every(v => v.canSeeModelData(confidential)));
        await cap(db, internal, client);
        await Access.refreshGroup(views.reverse(), client);
        check(views);
      });
    });
  }
}

test('model and client limits intersect through nested measurements and derived access', async t => {
  const { db, close } = await fixture();
  t.after(close);
  await db.query(`INSERT INTO ${db.schema}.security_memberships VALUES ($1,'marking','HR'),($1,'marking','IT')`, [principal.owner]);
  await db.query(`INSERT INTO ${db.schema}.organizations(id,display_name,created_by) VALUES ('team','Team',$1)`, [principal.owner]);
  await db.query(`INSERT INTO ${db.schema}.organization_members(organization_id,member_owner,role,added_by) VALUES ('team',$1,'admin',$1)`, [principal.owner]);
  await cap(db, { sensitivity: 'CONFIDENTIAL', compartments: ['HR'] });
  const access = await Access.load(db, limited);
  await access.measureEgress(async () => {
    for (const view of [access, await access.fork(), access.forSharedCatalog(), access.forOrganization('team'), await access.forOrganization('team').asActor()]) {
      assert.ok(view.canSeeModelData({ ...confidential, compartments: ['HR'] }));
      assert.equal(view.canSeeModelData({ ...internal, compartments: ['IT'] }), false);
      assert.equal(view.canSeeModelData({ ...high, compartments: [] }), false);
      await view.measureEgress(async () => {
        await view.measureEgress(async () => {
          assert.equal(view.canSeeModelData(confidential), false);
          assert.equal(view.canSeeModelData({ ...internal, compartments: ['HR'] }), false);
        }, high);
      }, { ...internal, compartments: ['IT'] });
    }
  }, high);
});

async function catalog(t: TestContext) {
  const { db, close, metadata, publisher } = await fixture();
  t.after(async () => {
    await flushFunctionInvocations(db);
    await close();
  });
  const text = { description: 'Text', schema: { type: 'string' }, required: true };
  const base = { displayName: 'Record', description: 'Test record', primaryKey: 'id', titleProperty: 'name', interfaces: {} };
  const document: OntologyDocument = {
    id: 'PlatformFixture', version: '2', interfaceTypes: [], linkTypes: [], dataSources: [],
    objectTypes: [
      { ...base, apiName: 'TestRecord', classificationProperty: 'label', properties: {
        id: text, name: text, note: { ...text, required: false, classification: confidential },
        label: { description: 'Row label', required: false, schema: { type: 'object', properties: {
          sensitivity: { type: 'string' }, compartments: { type: 'array', items: { type: 'string' } },
        }, required: ['sensitivity'] } },
      } },
      { ...base, apiName: 'PrivateRecord', classification: confidential, properties: { id: text, name: text } },
    ],
    functionTypes: [{ apiName: 'ListRecords', description: 'Records', parameters: { type: 'object' }, returns: { type: 'object' },
      dependencies: { objectTypes: ['TestRecord'] } }],
    actionTypes: [{
      apiName: 'CopyRecord', description: 'Copy', parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
      objectParameters: {}, submissionCriteria: [],
      rules: [{ op: 'createObject', object: { type: 'TestRecord', id: { parameter: 'id' } },
        properties: { id: { parameter: 'id' }, name: { literal: 'copy' } } }],
      result: { type: 'TestRecord', id: { parameter: 'id' } },
    }],
  };
  document.functionTypes.push({ ...document.functionTypes[0]!, apiName: 'ListPrivate', dependencies: { objectTypes: ['PrivateRecord'] } });
  document.functionTypes.push({ ...document.functionTypes[0]!, apiName: 'PrivateConstant', classification: confidential, dependencies: {} });
  const runtime = assembleRuntime(db, document.functionTypes, new Map<string, FunctionHandler>([
    ['ListRecords', async (_, ctx) => ctx.objects.query({ type: 'TestRecord' })],
    ['ListPrivate', async (_, ctx) => ctx.objects.query({ type: 'PrivateRecord' })],
    ['PrivateConstant', async () => ({ value: 'classified-constant' })],
  ]));
  const model = await metadata.publish(document, runtime, publisher);
  await setGrants(db, principal.owner, businessGrants(model));
  const graph = new Objects(db, model, await Access.load(db, other));
  await graph.create({ type: 'TestRecord', id: 'one' }, { id: 'one', name: 'visible', note: 'classified-field', label: internal });
  await graph.create({ type: 'TestRecord', id: 'two' }, { id: 'two', name: 'classified-row', label: confidential });
  await graph.create({ type: 'PrivateRecord', id: 'three' }, { id: 'three', name: 'classified-type' });
  await cap(db);
  return { db, model, runtime, metadata };
}

test('resource discovery and lineage use the same capped definitions as describe_ontology', async t => {
  const { db, model } = await catalog(t);
  const resources = new ResourceCatalog(db);
  const id = model.document.id;
  const hidden = [foundryObjectTypeRid(id, 'PrivateRecord'), foundryPropertyRid(id, 'TestRecord', 'note')];
  const root = foundryObjectTypeRid(id, 'TestRecord');
  for (const p of [other, limited]) {
    const access = await Access.load(db, p);
    const description = access.describe(model);
    const { items } = await resources.listResources(access, model);
    const record = items.find(entry => entry.rid === root)!;
    const visible = description.objectTypes.find(type => type.apiName === 'TestRecord')!;
    assert.equal(record.metadata.propertyCount, Object.keys(visible.properties).length);
    assert.equal(items.find(item => item.kind === 'ontology')!.metadata.objectTypeCount, description.objectTypes.length);
    const lineage = await resources.getResourceLineage(access, model, { rid: root });
    for (const rid of hidden) {
      if (p === other) {
        assert.ok(items.some(entry => entry.rid === rid));
        assert.equal((await resources.getResourceLineage(access, model, { rid })).root.rid, rid);
      } else {
        assert.ok(!JSON.stringify([items, lineage]).includes(rid));
        await assert.rejects(resources.getResourceLineage(access, model, { rid }), NotFound);
      }
    }
  }
  assert.ok(model.objects.get('TestRecord')!.properties.note);
});

test('a saved automation rule and queued run use the original client clearance', async t => {
  const { db, model, runtime, metadata } = await catalog(t);
  const automation = new Automation(db, metadata, runtime.actions);
  const access = await Access.load(db, limited);
  const workflow = await automation.workflow(access, model, {
    name: 'Copy', steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' } } }],
  });
  const rule = await automation.rule(access, model, { name: 'Records', workflow: workflow.id, query: { type: 'TestRecord' }, enabled: true });
  assert.equal(await automation.scanOne(), true);
  const runs = await db.query(`SELECT scopes,object_ref FROM ${db.schema}.workflow_runs WHERE rule_id=$1`, [rule.id]);
  assert.deepEqual(runs.rows.map(row => row.object_ref.id), ['one']);
  assert.equal(runs.rows[0]!.scopes.clientId, limited.clientId);
});

test('object sets respect the calling client', async t => {
  const { db, model } = await catalog(t);
  const read = async (p: typeof principal, type = 'TestRecord') => new ObjectSets(db).evaluate(await Access.load(db, p), model,
    { set: { op: 'query', query: { type } }, view: type });
  const full = await read(other);
  assert.equal(full.items.length, 2);
  assert.match(JSON.stringify(full.items), /classified-field/);
  const filtered = await read(limited);
  assert.equal(filtered.items.length, 1);
  assert.doesNotMatch(JSON.stringify(filtered.items), /classified-/);
  assert.equal((await read(other, 'PrivateRecord')).items.length, 1);
  assert.equal((await read(limited, 'PrivateRecord')).items.length, 0);
});

for (const [name, args, privateType = false] of [
  ['query_ontology', { query: { type: 'TestRecord' } }],
  ['query_ontology', { query: { type: 'PrivateRecord' } }, true],
  ['evaluate_ontology', { function: 'ListPrivate', input: {} }, true],
  ['execute_ontology', { code: "async ({query}) => (await query({type:'PrivateRecord'})).items" }, true],
  ['query_ontology_sql', { query: 'SELECT "id", "name" FROM "PrivateRecord"' }, true],
  ['evaluate_ontology', { function: 'ListRecords', input: {} }],
  ['execute_ontology', { code: "async ({query}) => (await query({type:'TestRecord'})).items" }],
  ['query_ontology_sql', { query: 'SELECT "id", "name", "note" FROM "TestRecord"' }],
] as const) {
  const sql = name === 'query_ontology_sql';
  test(`${name} applies a client cap to ${privateType ? 'types' : 'rows and properties'}`, { skip: sql && !process.env.EIGOS_KERNEL_BIN }, async t => {
    const { db, model, runtime } = await catalog(t);
    const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: 'fixture-token-'.repeat(3) });
    const host = createHostApp(config, db, { ...runtime, projectTaskResult: (value: unknown) => value },
      model.document.id, async token => token === limited.clientId ? limited : other);
    const server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(done => server.close(() => done())));
    if (sql) t.after(() => defaultKernels().stop());
    const read = async (clientId: string) => {
      const response = await fetch(`http://127.0.0.1:${(server.address() as AddressInfo).port}/mcp/admin`, {
        method: 'POST', headers: { authorization: 'Bearer ' + clientId, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
        body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method: 'tools/call', params: { name, arguments: args } }),
      });
      assert.equal(response.status, 200);
      const { result } = await response.json() as { result: { content: { text: string }[]; isError?: boolean } };
      return result.content[0]!.text;
    };
    const full = await read(other.clientId);
    assert.match(full, privateType ? /classified-type/ : /classified-row/);
    if (!privateType) assert.match(full, /classified-field/);
    const filtered = await read(limited.clientId);
    assert.doesNotMatch(filtered, /classified-/);
    if (!privateType) assert.match(filtered, /visible/);
    await cap(db, high);
    assert.match(await read(limited.clientId), privateType ? /classified-type/ : /classified-row/);
  });
}

test('installation admin sets, shows and removes only the requested client clearance', async t => {
  const { db, model, schema, close } = await fixture();
  t.after(close);
  const { manageInstallation } = await import('../scripts/manage-installation.js');
  const saved = process.env;
  process.env = { ...saved, DATABASE_URL: saved.EIGOS_TEST_DATABASE_URL!, ADMIN_DATABASE_URL: saved.EIGOS_TEST_DATABASE_URL!,
    FOUNDRY_PG_SCHEMA: schema, QUERY_DATABASE_URL: saved.EIGOS_TEST_DATABASE_URL! };
  t.after(() => { process.env = saved; });
  const output = t.mock.method(console, 'log', () => {});
  const command = async (...args: string[]) => {
    await manageInstallation({ model, runtimeId: id => id, assemble() { throw new Error(); }, driver() { throw new Error(); } },
      ['client-clearance', ...args]);
    return JSON.parse(output.mock.calls.at(-1)!.arguments[0]);
  };
  await assert.rejects(command('set', limited.clientId, '{"sensitivity":"UNKNOWN"}'));
  await command('set', limited.clientId, JSON.stringify(internal));
  assert.equal((await Access.load(db, limited)).canSeeModelData(confidential), false);
  assert.deepEqual(await command('show', limited.clientId), { clientId: limited.clientId, clearance: internal });
  assert.equal((await command('show', other.clientId)).clearance, null);
  await command('set', limited.clientId, JSON.stringify({ ...internal, compartments: ['IT', 'HR', 'IT'] }));
  assert.deepEqual((await command('show', limited.clientId)).clearance.compartments, ['HR', 'IT']);
  await command('remove', limited.clientId);
  assert.equal((await command('show', limited.clientId)).clearance, null);
  assert.ok((await Access.load(db, limited)).canSeeModelData(confidential));
});

test('a data health worker reloads its scheduled client after a cap change', async t => {
  const { db, close, metadata, model } = await fixture();
  t.after(close);
  const { DataHealthEngine, DataHealthScheduler } = await import('../packages/runtime/data-health.js');
  const engine = new DataHealthEngine(db);
  await setGrants(db, principal.owner, [...businessGrants(model), { resource: model.document.id, permission: 'manage_definition' }]);
  const access = await Access.load(db, limited);
  await engine.registerCheck(access, model, {
    name: 'freshness', kind: 'freshness', target: { kind: 'object_type', objectType: 'TestRecord' },
    config: { maxStalenessSeconds: 60 },
  });
  await cap(db);
  const evaluate = t.mock.method(engine, 'evaluateCheck');
  await new DataHealthScheduler(db, { engine }).tickOne(metadata);
  const worker = evaluate.mock.calls[0]!.arguments[0];
  assert.equal(worker.principal.clientId, limited.clientId);
  assert.equal(worker.canSeeModelData(confidential), false);
});

test('a malformed stored cap cannot become an uncapped client', async t => {
  const { db, close } = await fixture();
  t.after(close);
  await cap(db);
  await db.query(`UPDATE ${db.schema}.client_clearances SET clearance='null'::jsonb`);
  await assert.rejects(Access.load(db, limited), { name: 'ZodError' });
  assert.ok((await Access.load(db, other)).canSeeModelData(confidential));
});

test('a capped HTTP metadata read is forbidden and health lists omit only inaccessible targets', async t => {
  const { db, model, runtime } = await catalog(t);
  const engine = new DataHealthEngine(db);
  await setGrants(db, principal.owner, [...businessGrants(model), { resource: model.document.id, permission: 'manage_definition' }]);
  const admin = await Access.load(db, other);
  for (const objectType of ['PrivateRecord', 'TestRecord']) {
    await engine.registerCheck(admin, model, { name: objectType, kind: 'freshness',
      target: { kind: 'object_type', objectType }, config: { maxStalenessSeconds: 60 } });
  }
  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: 'fixture-token-'.repeat(3) });
  const host = createHostApp(config, db, { ...runtime, projectTaskResult: (value: unknown) => value }, model.document.id, async () => limited);
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  const response = await fetch('http://127.0.0.1:' + (server.address() as AddressInfo).port + '/ontology/services/object_view', {
    method: 'POST', headers: { authorization: 'Bearer reader', 'content-type': 'application/json' }, body: JSON.stringify({ type: 'PrivateRecord' }),
  });
  assert.equal(response.status, 403);
  assert.deepEqual((await engine.listCheckPage(await Access.load(db, limited), model)).items.map(check => check.name), ['TestRecord']);
});

test('a saved classified function without object reads is private across clients of one owner', async t => {
  const { db, model } = await catalog(t);
  const author = await Access.load(db, other);
  author.function(model, 'PrivateConstant');
  const saved = JSON.parse(JSON.stringify(await author.finalDataRequirements()));
  assert.equal(await (await Access.load(db, limited)).canReturn(saved), false);
  assert.equal(await (await Access.load(db, other)).canReturn(saved), true);
  await cap(db, high);
  assert.equal(await (await Access.load(db, limited)).canReturn(saved), true);
});

test('derived Access refreshes a raised client cap while retaining the inherited model limit', async t => {
  const { db, close } = await fixture();
  t.after(close);
  await db.query(`INSERT INTO ${db.schema}.organizations(id,display_name,created_by) VALUES ('team','Team',$1)`, [principal.owner]);
  await db.query(`INSERT INTO ${db.schema}.organization_members(organization_id,member_owner,role,added_by) VALUES ('team',$1,'admin',$1)`, [principal.owner]);
  await cap(db);
  const access = await Access.load(db, limited);
  const { result: children } = await access.measureEgress(async () =>
    [await access.fork(), access.forSharedCatalog(), access.forOrganization('team'), await access.forOrganization('team').asActor()], confidential);
  await cap(db, high);
  for (const child of children) {
    assert.equal(child.canSeeModelData(confidential), false);
    await child.refresh();
    assert.equal(child.canSeeModelData(confidential), true);
    assert.equal(child.canSeeModelData({ ...high, compartments: [] }), false);
  }
});

test('default and saved object views hide classified fields', async t => {
  const { db, model } = await catalog(t);
  const app = new Applications(db);
  const read = async (actor: typeof limited) => (await app.view(await Access.load(db, actor), model, 'TestRecord')).properties;
  assert.ok((await read(other)).includes('note'));
  assert.ok(!(await read(limited)).includes('note'));
  await app.saveView(await Access.load(db, other), model, { type: 'TestRecord', title: 'Saved', properties: ['id', 'note'], links: [], actions: [], revision: 0 });
  assert.deepEqual(await read(limited), ['id']);
});

for (const mode of ['dataset', 'node', 'mixed'] as const) {
  test(`the capped resource catalogue matches pipeline reads for ${mode} outputs`, async t => {
    const { db, model, close } = await fixture();
    t.after(close);
    const target = 'TestInventory';
    await setGrants(db, principal.owner, [...businessGrants(model),
      { resource: model.document.id, permission: 'edit_definition' },
      { resource: `${model.document.id}/datasource/${target}`, permission: 'ingest_source' },
    ]);
    await cap(db);
    const uncapped = await Access.load(db, other);
    const capped = await Access.load(db, limited);
    const pipelines = new Pipelines(db, { snapshotStorageRoot: tmpdir() });
    const outputs = [
      ...(mode === 'node' ? [] : [{ kind: 'dataset_output', id: 'dataset', datasetId: randomUUID(),
        classification: mode === 'mixed' ? confidential : internal }]),
      ...(mode === 'dataset' ? [] : [{ kind: 'ontology_output', id: 'ontology', targetDatasource: target }]),
    ];
    const pipeline = await pipelines.register(uncapped, model, {
      name: 'report-' + mode, version: '1.0.0', ...(mode === 'mixed' && { targetDatasource: target }),
      definition: { inputs: [{ alias: 'source', connectionName: 'input' }], dag: {
        nodes: [{ kind: 'input', id: 'source', inputAlias: 'source' }, ...outputs],
        edges: outputs.map(output => ({ from: 'source', to: output.id })),
      } },
    });
    const resources = new ResourceCatalog(db);
    const rid = foundryPipelineRid(pipeline.id);
    const sourceRid = foundryDataSourceRid(model.document.id, target);
    for (const reader of [uncapped, capped]) {
      const visible = reader === uncapped || mode !== 'mixed';
      const listed = (await pipelines.list(reader, model)).map(p => foundryPipelineRid(p.id));
      assert.deepEqual(listed, visible ? [rid] : []);
      const { items } = await resources.listResources(reader, model);
      assert.deepEqual(items.filter(item => item.kind === 'pipeline').map(item => item.rid), listed);
      if (visible) {
        assert.equal((await resources.getResourceLineage(reader, model, { rid })).root.rid, rid);
      } else {
        await assert.rejects(resources.getResourceLineage(reader, model, { rid }), NotFound);
        const lineage = await resources.getResourceLineage(reader, model, { rid: sourceRid });
        const answer = JSON.stringify([items, lineage]);
        assert.ok(!answer.includes(pipeline.id));
        assert.ok(!answer.includes(pipeline.name));
      }
    }
  });
}

test('a classified pipeline output is hidden in list, get and the warmed cache of another client', async t => {
  const { db, model, close, publisher, metadata, capabilities } = await fixture();
  t.after(close);
  const pipelines = new Pipelines(db, { snapshotStorageRoot: tmpdir() });
  const pipeline = await pipelines.register(publisher, model, { name: 'classified', version: '1.0.0',
    definition: { inputs: [{ alias: 'source', connectionName: 'input' }], dag: {
      nodes: [{ kind: 'input', id: 'source', inputAlias: 'source' }, { kind: 'dataset_output', id: 'out', datasetId: randomUUID(), classification: confidential }],
      edges: [{ from: 'source', to: 'out' }],
    } } });
  await cap(db);
  const reader = await Access.load(db, { ...limited, owner: publisher.actorOwner });
  assert.equal((await pipelines.list(publisher, model)).length, 1);
  assert.deepEqual(await pipelines.list(reader, model), []);
  await assert.rejects(pipelines.get(reader, model, pipeline.id), PermissionDenied);
  const list = ontologyServices(db, metadata, { ...capabilities, projectTaskResult: value => value },
    capabilities.functions, capabilities.effects, capabilities.actions, model.document.id,
    { dataConnections: { snapshotStorageRoot: tmpdir() } }).get('list_pipelines')!;
  const read = (clientId: string) => list.invoke({ ...principal, owner: publisher.actorOwner, clientId }, {});
  assert.match(JSON.stringify(await read(other.clientId)), /classified/);
  const hits = getHotReadCacheStats(db).hits;
  assert.match(JSON.stringify(await read(other.clientId)), /classified/);
  assert.equal(getHotReadCacheStats(db).hits, hits + 1);
  assert.deepEqual(await read(limited.clientId), { items: [] });
  assert.equal(getHotReadCacheStats(db).hits, hits + 1);
});

for (const lane of ['legacy', 'legacy-revoked', 'f3', 'f3-secret'] as const) {
  test('queued health alerts reauthorize the saved client before delivery via ' + lane, async t => {
    const { db, metadata, model } = await catalog(t);
    await cap(db, high);
    await setGrants(db, principal.owner, [...businessGrants(model), { resource: model.document.id, permission: 'manage_definition' }]);
    const actor = await Access.load(db, limited);
    let calls = 0;
    const server = createServer((_req, res) => {
      calls++;
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, receiptId: 'test-receipt' }));
    }).listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(done => server.close(() => done())));
    const dispatcher = new NotificationEgressDispatcher(db, { allowLocalHttp: true, secrets: { async get() { return 'synthetic'; } } });
    const egressTarget = 'webhook:fixture';
    await dispatcher.registerTarget(actor, model, { name: egressTarget, egressType: 'webhook',
      url: 'http://127.0.0.1:' + (server.address() as AddressInfo).port + '/test',
      ...(lane === 'f3-secret' ? { bearerTokenSecretRef: 'test-ref' } : {}),
    });
    const engine = new DataHealthEngine(db, { externalEgressOwner: lane.startsWith('legacy') ? 'legacy' : 'f3' });
    const check = await engine.registerCheck(actor, model, { name: 'health', kind: 'freshness',
      target: { kind: 'object_type', objectType: 'PrivateRecord' }, config: { maxStalenessSeconds: 1 }, egressTarget });
    const result = await engine.evaluateCheck(actor, model, { checkId: check.id }, { now: new Date(Date.now() + 60000) });
    assert.equal(result.alert.action, 'emitted');
    if (lane === 'legacy-revoked') await setGrants(db, principal.owner, []);
    else if (lane !== 'f3-secret') await cap(db);
    const sweep = () => lane.startsWith('legacy') ? engine.sweepPendingAlertsForWorker(metadata, {
      async deliver() { calls++; return { attemptId: randomUUID(), outcome: 'delivered', receiptId: 'test-receipt' }; },
    }) : dispatcher.sweepPendingDeliveriesForWorker(metadata, { now: new Date(Date.now() + 120000) });
    const outcome = await sweep();
    assert.equal(calls, lane === 'f3-secret' ? 1 : 0);
    if (lane === 'legacy-revoked') {
      assert.equal(outcome.rejected, 1);
      assert.equal((await sweep()).swept, 0);
      await setGrants(db, principal.owner, businessGrants(model));
    }
    assert.equal((await engine.listAlerts(await Access.load(db, other), model, { checkId: check.id }))[0]!.deliveryState,
      lane === 'f3-secret' ? 'delivered' : 'rejected');
    assert.equal((await sweep()).swept, 0);
    const notification = (await db.query(`SELECT scopes,client_id FROM ${db.schema}.process_notifications WHERE rule_id=$1`, [check.id])).rows[0]!;
    assert.deepEqual(notification.scopes, limited.scopes);
    assert.equal(notification.client_id, limited.clientId);
  });
}

async function produceCappedWork(t: TestContext, clearance: Classification) {
  const { db, model, metadata, runtime } = await catalog(t);
  await cap(db, clearance);
  const author = await Access.load(db, limited);
  const graph = new Objects(db, model, author);
  await graph.read({ type: 'TestRecord', id: 'one' });
  const saved = await author.finalDataRequirements();
  const tasks = new Tasks(db, metadata);
  const task = await tasks.submit(limited, { requestId: randomUUID(), message: 'Read one record' });
  const claimed = await tasks.claim();
  assert.equal(claimed?.id, task.id);
  await tasks.finish(claimed!, 'completed', { value: 1 }, undefined, saved);
  const requestId = randomUUID();
  await runtime.actions.apply(author, model, 'CopyRecord', { id: 'copied' }, requestId);
  let delivered = 0;
  const handlers = new Map([['RecordUpdated', async () => { delivered++; }]]);
  const effects = new Effects(db, handlers);
  await db.transaction(tx => effects.enqueue(tx, author, model, 'CopyRecord', requestId,
    [{ name: 'RecordUpdated', handler: 'RecordUpdated', payload: {} }]));
  const row = async () => (await db.query(`SELECT requirements, state, attempts, error FROM ${db.schema}.action_effects WHERE request_id=$1`, [requestId])).rows[0]!;
  return { db, model, metadata, task, saved, author, tasks, effects, handlers, row, calls: () => delivered };
}

test('capped object evidence preserves the previous policy digest for queued effects and task results', async t => {
  const { db, saved, tasks, task, row, effects, calls } = await produceCappedWork(t, internal);
  const previousDigest = digest({ policies: [], security: { subject: limited.owner, groups: [], markings: [] } });
  for (const requirements of [saved, (await row()).requirements]) {
    const evidence = requirements.find((r: { security?: string }) => r.security);
    assert.equal(evidence.security, previousDigest);
    assert.deepEqual(evidence.clientClearance, internal);
  }
  assert.deepEqual((await tasks.get(limited, task.id)).result, { value: 1 });
  assert.ok(await effects.runOne());
  assert.equal((await row()).state, 'completed');
  assert.equal(calls(), 1);
  await cap(db, { sensitivity: 'PUBLIC', compartments: [] });
  assert.equal((await tasks.get(limited, task.id)).result, null);
  assert.equal(await (await Access.load(db, limited)).canReturn((await row()).requirements), false);
});

test('queued effects and cached visibility treat clearance compartments as a set', async t => {
  const { db, saved, author, row, effects, calls } = await produceCappedWork(t, { ...internal, compartments: ['IT', 'HR', 'IT'] });
  await cap(db, { ...internal, compartments: ['HR', 'IT'] });
  const reader = await Access.load(db, limited);
  assert.ok(await effects.runOne());
  assert.equal((await row()).state, 'completed');
  assert.equal(calls(), 1);
  assert.equal(reader.visibilityDigest, author.visibilityDigest);
  assert.ok(await reader.canReturn(saved));
  assert.deepEqual(saved.find(r => r.security)?.clientClearance?.compartments, ['HR', 'IT']);
  await cap(db, { ...internal, compartments: ['IT'] });
  assert.equal(await reader.canReturn(saved), false);
  assert.notEqual(reader.visibilityDigest, author.visibilityDigest);
});

test('uncapped object views retain the property names shown by describe for secured values', async t => {
  const { db, close, model } = await fixture();
  t.after(close);
  const app = new Applications(db);
  await db.query(`INSERT INTO ${db.schema}.property_security(ontology,type,property) VALUES ($1,'TestRecord','name')`, [model.document.id]);
  const reader = await Access.load(db, other);
  assert.equal(reader.cellVisibility(model, 'TestRecord', 'name').visible, false);
  const columns = Object.keys(reader.describe(model).objectTypes[0]!.properties);
  assert.deepEqual(columns, ['id', 'name']);
  assert.deepEqual((await app.view(reader, model, 'TestRecord')).properties, columns);
  await app.saveView(reader, model, { type: 'TestRecord', title: 'Saved', properties: columns, links: [], actions: [], revision: 0 });
  assert.deepEqual((await app.view(reader, model, 'TestRecord')).properties, columns);
});

test('function_versions excludes functions above the caller cap', async t => {
  const { db, metadata, runtime, model } = await catalog(t);
  const versions = ontologyServices(db, metadata, { ...runtime, projectTaskResult: value => value },
    runtime.functions, runtime.effects, runtime.actions, model.document.id).get('function_versions')!;
  assert.match(JSON.stringify(await versions.invoke(other, {})), /PrivateConstant/);
  const list = JSON.stringify(await versions.invoke(limited, {}));
  assert.match(list, /ListRecords/);
  assert.doesNotMatch(list, /PrivateConstant/);
});

for (const transport of ['HTTP', 'MCP']) {
  test(transport + ' keeps the label of a capped object with a masked null property', async t => {
    const { db, model, runtime } = await catalog(t);
    const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: 'fixture-token-'.repeat(3) });
    const host = createHostApp(config, db, { ...runtime, projectTaskResult: value => value },
      model.document.id, async token => token === limited.clientId ? limited : other);
    const server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    t.after(() => new Promise<void>(done => server.close(() => done())));
    const input = { object: { type: 'TestRecord', id: 'one' } };
    const mcp = transport === 'MCP';
    const url = 'http://127.0.0.1:' + (server.address() as AddressInfo).port + (mcp ? '/mcp/admin' : '/ontology/services/read_object');
    for (const client of [limited, other]) {
      const response = await fetch(url, {
        method: 'POST', headers: { authorization: 'Bearer ' + client.clientId, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
        body: JSON.stringify(mcp ? { jsonrpc: '2.0', id: randomUUID(), method: 'tools/call',
          params: { name: 'ontology_read_object', arguments: input } } : input),
      });
      assert.equal(response.status, 200);
      const body = await response.json();
      const data = mcp ? JSON.parse(body.result.content[0].text) : body;
      const label = mcp ? body.result._meta?.['mdn.foundry/classification'] : JSON.parse(response.headers.get('mdn-classification') ?? 'null');
      assert.equal(data.properties.name, 'visible');
      assert.equal(data.properties.note, client === limited ? null : 'classified-field');
      assert.deepEqual(label, client === limited ? internal : confidential);
    }
  });
}

test('discovery withholds labels above the client cap on cache hits and selected contracts', async t => {
  const { db, model, runtime } = await catalog(t);
  const host = createHostApp(readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: 'fixture-token-'.repeat(3) }), db,
    { ...runtime, projectTaskResult: value => value }, model.document.id,
    async token => token === limited.clientId ? limited : other);
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  const url = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const read = async (clientId: string, capped: boolean) => {
    const headers = { authorization: 'Bearer ' + clientId, 'content-type': 'application/json', accept: 'application/json, text/event-stream' };
    const response = await fetch(url + '/ontology', { headers });
    assert.equal(response.status, 200);
    const definition = await response.json() as OntologyDocument;
    assert.equal(definition.objectTypes.some(item => item.apiName === 'PrivateRecord'), !capped);
    assert.deepEqual(definition.functionTypes.find(fn => fn.apiName === 'ListPrivate')?.dependencies?.objectTypes, ['PrivateRecord']);
    assert.deepEqual(JSON.parse(response.headers.get('mdn-classification') ?? 'null'), capped ? null : confidential);
    for (const contract of ['ListRecords', 'ListPrivate']) {
      const response = await fetch(url + '/mcp/admin', { method: 'POST', headers, body: JSON.stringify({
        jsonrpc: '2.0', id: randomUUID(), method: 'tools/call', params: { name: 'describe_ontology', arguments: { names: [contract] } },
      }) });
      const { result } = await response.json();
      assert.equal(JSON.parse(result.content[0].text).resources[0].apiName, contract);
      assert.deepEqual(result._meta?.['mdn.foundry/classification'], !capped ? confidential : contract === 'ListPrivate' ? undefined : internal);
    }
  };
  await read(other.clientId, false);
  await read(limited.clientId, true);
  await read(limited.clientId, true);
  await cap(db, confidential);
  await read(limited.clientId, false);
});
