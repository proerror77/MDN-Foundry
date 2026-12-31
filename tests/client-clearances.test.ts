import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { NotFound } from '../packages/core/identity.js';
import { foundryObjectTypeRid, foundryPropertyRid } from '../packages/core/rid.js';
import type { Classification } from '../packages/ontology/classification.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import type { Database, Sql } from '../packages/runtime/database.js';
import { defaultKernels } from '../packages/runtime/kernel/registry.js';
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
  t.after(close);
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
  const runtime = assembleRuntime(db, document.functionTypes, new Map([
    ['ListRecords', async (_, ctx) => ctx.objects.query({ type: 'TestRecord' })],
    ['ListPrivate', async (_, ctx) => ctx.objects.query({ type: 'PrivateRecord' })],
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
