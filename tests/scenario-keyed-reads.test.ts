import assert from 'node:assert/strict';
import test from 'node:test';
import { digest, LimitExceededError, NotFound } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Objects } from '../packages/runtime/objects.js';
import { SHARED_PUBLIC_SCOPE } from '../packages/runtime/organizations.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { fixture, principal } from './platform-fixture.js';

test('scenario key lookups preserve scope and policy without scanning all live objects', async t => {
  const { db, schema, metadata, model, publisher, capabilities, close } = await fixture();
  t.after(close);
  const type = 'TestRecord', ref = (id: string) => ({ type, id });
  const published = await metadata.publish({
    ...model.document, version: '2',
    linkTypes: [{
      apiName: 'Related', description: 'Test relation',
      from: { type, name: 'children', cardinality: 'many' },
      to: { type, name: 'parents', cardinality: 'many' },
    }],
  }, capabilities, publisher);
  await setGrants(db, principal.owner, businessGrants(published));
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES ($1,$2,$3)`,
    [published.document.id, type, JSON.stringify({
      read: { any: [{ op: 'equals', property: 'name', value: 'visible' }, { op: 'equals', property: 'name', value: 'updated' }] },
      properties: { name: { all: [{ op: 'equals', property: 'name', value: 'updated' }] } },
    })]);
  const access = await Access.load(db, principal);
  const params = [published.projection, principal.owner, type];
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1,$2,$3,n::text,jsonb_build_object('id',n::text,'name',CASE WHEN n=3 THEN 'hidden' ELSE 'visible' END)
    FROM generate_series(1,5000) n`, params);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    VALUES ($1,$2,$3,'2','{"id":"2","name":"visible"}'),($1,$2,$3,'3','{"id":"3","name":"visible"}')`,
    [published.projection, SHARED_PUBLIC_SCOPE, type]);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'Related',$3,'1',$3,id,false,false FROM unnest(ARRAY['2','3','4']) id`, params);
  const scenarios = new Scenarios(db);
  const trial = await scenarios.create(access, published, { requestId: 'lookup', name: 'Lookup' });
  const view = await scenarios.view(access, published, trial.id);
  await db.query(`INSERT INTO ${db.schema}.scenario_objects(scenario_id,owner,type,id,base_revision,base_properties,base_links,revision,properties)
    SELECT $4,owner,type,id,revision,properties,'[]',revision+1,
      CASE WHEN id='2' THEN properties || '{"name":"updated"}'::jsonb END
    FROM ${db.schema}.objects WHERE projection=$1 AND owner=$2 AND type=$3 AND id IN ('2','4')`, [...params, trial.id]);
  await db.query(`ANALYZE ${db.schema}.objects`);

  await db.transaction(async client => {
    const graph = new Objects(db, view, access, client);
    const scans = async () => (await db.query(
      `SELECT seq_scan,idx_scan FROM pg_stat_xact_user_tables WHERE schemaname=$1 AND relname='objects'`, [schema], client,
    )).rows[0]!;
    const before = await scans();
    const visible = await graph.propertyVisibility(['1','2','3','4','2'].map(id => ({ ref: ref(id), names: ['name'] })));
    assert.deepEqual(visible, new Map([[digest([ref('1'), 'name']), false], [digest([ref('2'), 'name']), true]]));
    assert.equal((await scans()).seq_scan, before.seq_scan, 'property visibility');
    await assert.rejects(graph.link({ type: 'Related', from: ref('1'), to: ref('4') }), NotFound);
    await graph.link({ type: 'Related', from: ref('1'), to: ref('10') });
    assert.equal((await scans()).seq_scan, before.seq_scan, 'link endpoint checks');
    const children = await graph.follow(ref('1'), 'children');
    assert.deepEqual(children.map(child => child.ref.id), ['10','2']);
    assert.equal(children[1]!.properties.name, 'updated');
    assert.deepEqual((await graph.follow(ref('10'), 'parents')).map(parent => parent.ref.id), ['1']);
    await assert.rejects(graph.follow(ref('1'), 'children', type, 1), LimitExceededError);
    assert.equal((await scans()).seq_scan, before.seq_scan, 'relationship traversal');
    const among = ['1','2','3','4'];
    const page = await graph.queryStored({ type, limit: 1 }, among);
    assert.deepEqual(page.items.map(item => item.ref.id), ['1']);
    assert.ok(page.cursor);
    const last = await graph.queryStored({ type, limit: 1, cursor: page.cursor }, among);
    assert.deepEqual(last.items.map(item => item.properties.name), ['updated']);
    assert.equal(last.cursor, undefined);
    const after = await scans();
    assert.equal(after.seq_scan, before.seq_scan, 'multi-scope shadow check');
    assert.ok(Number(after.idx_scan) > Number(before.idx_scan), 'live index probes must be recorded');

    // Bulk joins must apply the same masking, deletion and owner precedence.
    const bulk = await graph.propertyVisibility(Array.from({ length: 150 }, (_, i) => ({ ref: ref(String(i + 1)), names: ['name'] })));
    assert.equal(bulk.size, 148);
    for (const id of among) {
      const key = digest([ref(id), 'name']);
      assert.equal(bulk.get(key), visible.get(key));
    }
  });
});
