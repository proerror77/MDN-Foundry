import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { PublishedOntology } from '../packages/runtime/published-ontology.js';
import { Objects } from '../packages/runtime/objects.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { fixture, principal } from './platform-fixture.js';

const type = 'TestRecord';
const byName = { type, orderBy: [{ property: 'name' }], limit: 20, select: ['name'] };

test('sorted pages return just the page, bind the full snapshot, and enforce the matching limit', async t => {
  const { db, model, access, close } = await fixture();
  t.after(close);
  t.mock.method(Objects, 'kernels', () => ({ mode: 'off' }));
  const graph = new Objects(db, model, access);
  const insert = (start: number, end: number) => db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1,$2,$3,g::text,jsonb_build_object('id',g::text,'name',lpad((10002-g)::text,5,'0'))
    FROM generate_series($4::int,$5::int) g`, [model.projection, principal.owner, type, start, end]);
  await insert(1, 5000);
  const read = t.mock.method(db, 'readQuery');
  const first = await graph.query(byName);
  const second = await graph.query({ ...byName, limit: 7, cursor: first.cursor });
  assert.deepEqual([...first.items, ...second.items].map(item => item.ref.id), Array.from({length:27}, (_, i) => String(5000-i)));
  assert.equal(read.mock.calls.length, 2);
  for (const [index, call] of read.mock.calls.entries()) {
    const result = await call.result!;
    assert.equal(result.rows.length, 1);
    assert.equal(result.rows[0]!.total, 5000);
    assert.equal(result.rows[0]!.page.length, index ? 7 : 20);
  }
  assert.ok(first.cursor);
  await assert.rejects(graph.query({ ...byName, select: ['id'], cursor: first.cursor }));
  const byId = { type, orderBy: [{ property: 'id' }], select: ['id'], limit: 1 };
  const original = await graph.query(byId);
  assert.ok(original.cursor);
  // Simulate replacement with the same id and revision. Only an unselected field on a later page changes.
  await db.query(`UPDATE ${db.schema}.objects SET properties=properties || '{"name":"99999"}'::jsonb WHERE id='2'`);
  await assert.rejects(graph.query({ ...byId, cursor: original.cursor }), /cursor expired/);
  await insert(5001, 10000);
  assert.equal((await graph.query(byName)).items.length, 20);
  await insert(10001, 10001);
  await assert.rejects(graph.query(byName), /exceeds 10000 matching objects/);
});

test('sorted pages match complete evaluation for UTF-16, ties, missing/null values and mixed sort keys', async t => {
  const f = await fixture();
  t.after(f.close);
  t.mock.method(Objects, 'kernels', () => ({ mode: 'off' }));
  const document = structuredClone(f.model.document);
  const props = document.objectTypes.find(o => o.apiName === type)!.properties;
  props.key = { description: 'Optional key', schema: {type:['string','null']}, required:false };
  props.priority = { description: 'Priority', schema: {type:'integer'}, required:false };
  props.detail = { description: 'Non-sortable', schema: {type:'object'}, required:false };
  const model = new PublishedOntology(document, f.model.release, f.model.projection, f.model.runtimeId, f.model.bindings);
  const graph = new Objects(f.db, model, f.access);
  const keys = ['😀', '中', 'A', '😀', '\uE000', '\uFFFF', '\uD7FF', '😀😀', '😀\uE000', '\uE001😀', null, undefined];
  for (const [i, key] of keys.entries()) {
    const id = String(i);
    await graph.create({ type, id }, { id, name: id, ...(key === undefined ? {} : {key}), priority:i % 2 });
  }
  for (const direction of ['asc','desc'] as const) {
    const query = { type, orderBy: [{ property:'key', direction }, { property:'priority' }], select: ['key','priority'], limit:3 };
    const expected = await graph.queryAll(query);
    const items = [];
    let cursor: string | undefined;
    do {
      const page = await graph.query({ ...query, cursor });
      items.push(...page.items);
      cursor = page.cursor;
    } while (cursor);
    assert.deepEqual(items, expected);
  }
  const mixed = { type, orderBy: [{ property:'key' }, { property:'detail' }] };
  assert.deepEqual((await graph.query(mixed)).items, await graph.queryAll(mixed));
});

test('row and column policies and full read capture retain the established query path', async t => {
  const { db, model, access, close } = await fixture();
  t.after(close);
  t.mock.method(Objects, 'kernels', () => ({ mode: 'off' }));
  const graph = new Objects(db, model, access);
  for (const [id, name] of [['b', 'Amy'], ['a', 'Ben'], ['c', 'Amy']] as const) {
    await graph.create({ type, id }, { id, name });
  }
  const query = { ...byName, limit: 1 };
  const first = await graph.query(query);
  assert.equal(first.items[0]!.ref.id, 'b');
  const captured = await Access.load(db, principal);
  captured.enableObjectReadCapture();
  const legacy = await new Objects(db, model, captured).query(query);
  assert.equal(captured.capturedObjectReadsSnapshot().length, 3);
  assert.deepEqual(legacy.items, first.items);
  assert.ok(legacy.cursor);
  assert.equal((await graph.query({ ...query, cursor: legacy.cursor })).items[0]!.ref.id, 'c');
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES($1,$2,$3)`, [
    model.document.id, type, objectPolicySchema.parse({ read: { all: [{ op:'equals', property:'name', value:'Amy' }] } }),
  ]);
  await db.query(`INSERT INTO ${db.schema}.property_security(ontology,type,property) VALUES($1,$2,'name')`, [model.document.id,type]);
  await setGrants(db,principal.owner,businessGrants(model));
  const restricted = new Objects(db, model, await Access.load(db, principal));
  assert.deepEqual((await restricted.query(byName)).items.map(i => [i.ref.id, i.properties.name]), [['b',null],['c',null]]);
  await assert.rejects(restricted.query({ ...query, cursor: first.cursor }));
});
