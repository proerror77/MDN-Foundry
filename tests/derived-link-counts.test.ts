import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import { digest, LimitExceededError, PermissionDenied } from '../packages/core/identity.js';
import type { ObjectData, ObjectRef, OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { createBoundedReadsScope } from '../packages/runtime/functions.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { SHARED_PUBLIC_SCOPE } from '../packages/runtime/organizations.js';
import { fixture, principal } from './platform-fixture.js';

const count = {
  description: 'Visible children', required: false, schema: { type: 'integer' },
  derived: { op: 'linked', path: [{ link: 'children' }], aggregate: 'count' },
} satisfies OntologyDocument['objectTypes'][number]['properties'][string];
const refs = (type: string, size: number) => Array.from({ length: size }, (_, index) => ({ type, id: String(index + 1) }));
const permissions = (access: Access) => access.dataRequirements().map(item => digest(item)).sort();

async function seed(t: TestContext, sumField = 'double', extendedPath = false) {
  const { db, publisher, close } = await fixture();
  t.after(close);
  const doc: OntologyDocument = {
    id: 'LinkedReads', version: '1', interfaceTypes: [], actionTypes: [], functionTypes: [], dataSources: [],
    objectTypes: ['Root', 'Parent', 'Mixed', 'Child'].map((apiName): OntologyDocument['objectTypes'][number] => ({
      apiName, displayName: apiName, description: apiName, primaryKey: 'id', titleProperty: 'label', interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        label: { description: 'Label', schema: { type: 'string' }, required: true },
        value: { description: 'Value', schema: { type: 'number' }, required: true },
        ...(apiName === 'Parent' || apiName === 'Mixed' ? { total: count } : {}),
        ...(apiName === 'Mixed' ? { sum: {
          description: 'Sum', schema: { type: 'number' }, required: false,
          derived: { op: 'linked', path: [{ link: 'children' }], property: sumField, aggregate: 'sum' },
        } } : {}),
        ...(apiName === 'Mixed' && extendedPath ? { viaChildren: {
          description: 'Related roots', schema: { type: 'number' }, required: false,
          derived: { op: 'linked', path: [{ link: 'children' }, { link: 'roots' }], property: 'value', aggregate: 'sum' },
        } } : {}),
        ...(apiName === 'Child' ? { double: {
          description: 'Double', schema: { type: 'number' }, required: false,
          derived: { op: 'multiply', left: { op: 'property', property: 'value' }, right: { op: 'literal', value: 2 } },
        } } : {}),
      },
    })),
    linkTypes: ['Root', 'Parent', 'Mixed'].map(type => ({
      apiName: type + 'Children', description: 'Linked children',
      from: { type, name: 'children', cardinality: 'many' },
      to: { type: 'Child', name: type.toLowerCase() + 's', cardinality: 'many' },
    })),
  };
  doc.linkTypes.push({
    apiName: 'ParentRoots', description: 'Reverse links to parents',
    from: { type: 'Parent', name: 'roots', cardinality: 'many' },
    to: { type: 'Root', name: 'parents', cardinality: 'many' },
  }, {
    apiName: 'RootMixed', description: 'Roots of linked sums',
    from: { type: 'Root', name: 'mixed', cardinality: 'many' },
    to: { type: 'Mixed', name: 'roots', cardinality: 'many' },
  });
  await setGrants(db, 'publisher', [{ resource: 'PlatformFixture', permission: 'manage_definition' }, { resource: doc.id, permission: 'manage_definition' }]);
  await publisher.refresh();
  const model = await new Metadata(db, doc.id).publish(doc, assembleRuntime(db, [], new Map(), new Map()), publisher);
  await setGrants(db, principal.owner, businessGrants(model));
  const bind = [model.projection, principal.owner];
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy)
    SELECT $1, kind,$2::jsonb FROM unnest(ARRAY['Root','Child']) kind`,
    [doc.id, JSON.stringify({ read: { any: [{ op: 'equals', property: 'label', value: 'visible' }] }, properties: {} })]);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1, $2, kind, n::text, jsonb_build_object('id',n::text, 'value',n,
      'label',CASE WHEN n=0 THEN 'hidden' ELSE 'visible' END)
    FROM unnest(ARRAY['Root','Parent','Mixed','Child']) kind, generate_series(0,153) n`, bind);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,kind||'Children',kind,src,'Child',dst,false,false
    FROM unnest(ARRAY['Root','Parent','Mixed']) kind, (VALUES ('1','0'), ('1','2'), ('1','10'), ('2','2')) v(src,dst)`, bind);
  const graph = async () => new Objects(db, model, await Access.load(db, principal));
  return { db, graph, bind };
}

test('count-only links to a derived type batch visible targets and include empty roots', async t => {
  const { db, graph } = await seed(t);
  const old = await graph(), next = await graph();
  const roots = refs('Parent', 153);
  const reads = t.mock.method(db, 'readQuery');
  const sql = t.mock.method(db, 'query');
  const expected: ObjectData[] = [];
  for (const root of roots) expected.push(await old.read(root));
  const prior = reads.mock.callCount(), statements = sql.mock.callCount();
  reads.mock.resetCalls();
  sql.mock.resetCalls();
  const result = await next.readBatch(roots);
  t.diagnostic(`153 count roots: individual SELECTs=${prior}, batch SELECTs=${reads.mock.callCount()}, db.query=${statements} -> ${sql.mock.callCount()}`);
  assert.deepEqual(result, expected.sort((a, b) => Buffer.compare(Buffer.from(a.ref.id), Buffer.from(b.ref.id))));
  assert.deepEqual(permissions(next.access), permissions(old.access));
  assert.deepEqual(roots.slice(0, 3).map(root => result.find(item => item.ref.id === root.id)?.properties.total), [2, 1, 0]);
  assert.ok(reads.mock.callCount() > 0 && reads.mock.callCount() <= 6, 'count SELECTs should not scale with root count');
});

test('two-argument linkedTargets returns complete, ordered derived objects with follow permissions', async t => {
  const { db, graph } = await seed(t);
  const old = await graph(), next = await graph();
  const roots = refs('Root', 153);
  const reads = t.mock.method(db, 'readQuery');
  const sql = t.mock.method(db, 'query');
  const expected = new Map<string, ObjectData[]>();
  for (const root of roots) expected.set(digest(root), await old.follow(root, 'children'));
  const prior = reads.mock.callCount(), statements = sql.mock.callCount();
  reads.mock.resetCalls();
  sql.mock.resetCalls();
  const scope = createBoundedReadsScope(next);
  t.after(() => scope.close());
  const result = await scope.objects.linkedTargets([...roots, roots[0]!], 'children');
  t.diagnostic(`153 linked roots: individual SELECTs=${prior}, batch SELECTs=${reads.mock.callCount()}, db.query=${statements} -> ${sql.mock.callCount()}`);
  assert.ok(result);
  assert.deepEqual([...result], [...expected]);
  assert.deepEqual(permissions(next.access), permissions(old.access));
  assert.deepEqual(result.get(digest(roots[0]!))!.map(item => item.properties.double), [20, 4]);
  assert.notEqual(result.get(digest(roots[0]!))![1], result.get(digest(roots[1]!))![0]);
  assert.ok(reads.mock.callCount() > 0 && reads.mock.callCount() <= 6, 'follow SELECTs should not scale with root count');
});

test('count prefetch never supplies incomplete records to a value path or a captured read', async t => {
  const { graph, db } = await seed(t);
  const g = await graph();
  const [first] = await g.readBatch(refs('Mixed', 1));
  assert.equal(first?.properties.total, 2);
  assert.equal(first?.properties.sum, 24);
  const roots = refs('Root', 2);
  assert.equal(await g.linkedTargets(roots, 'children', undefined, []), undefined);
  await db.transaction(async client => {
    const tx = new Objects(db, g.model, g.access, client);
    const queries = t.mock.method(tx, 'queryStored');
    assert.equal(await tx.linkedTargets(roots, 'children'), undefined);
    const parents = await tx.readBatch(refs('Parent', 2));
    assert.deepEqual(parents.map(row => row.properties.total), [2, 1]);
    assert.equal(queries.mock.callCount(), 2);
  });
  g.access.enableObjectReadCapture();
  assert.equal(await g.linkedTargets(roots, 'children'), undefined);
  const [parent] = await g.readBatch(refs('Parent', 1));
  assert.equal(parent?.properties.total, 2);
  assert.ok(g.access.capturedObjectReadsSnapshot().some(item => item.type === 'Child'));
});

test('a missing or denied source cannot silently look like an empty relationship', async t => {
  const { graph } = await seed(t);
  const g = await graph();
  const read = async (ref: ObjectRef) => {
    const result = await g.linkedTargets([ref], 'children');
    return result ? result.get(digest(ref)) : g.follow(ref, 'children');
  };
  await assert.rejects(read({ type: 'Root', id: '0' }), PermissionDenied);
  await assert.rejects(read({ type: 'Root', id: 'missing' }), /unavailable/);
});

test('a cross-scope source edge cannot be attributed to a same-id local root', async t => {
  const { db, graph, bind } = await seed(t);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT projection,$3,type,id,properties FROM ${db.schema}.objects
    WHERE projection=$1 AND owner=$2 AND type IN ('Root','Parent') AND id='3'`, [...bind, SHARED_PUBLIC_SCOPE]);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,from_scope)
    SELECT $1,$2,kind||'Children',kind,'3','Child','2',false,false,$3 FROM unnest(ARRAY['Root','Parent']) kind`,
    [...bind, SHARED_PUBLIC_SCOPE]);
  const g = await graph();
  assert.equal((await g.readBatch(refs('Parent', 3)))[2]!.properties.total, 0);
  assert.equal(await g.linkedTargets(refs('Root', 3), 'children'), undefined);
  const projected = await g.followBatch(refs('Root', 3), 'children', 'Root', 'Root', { targetFields: ['label'] });
  assert.deepEqual(projected.bySource.get('3'), []);
  assert.deepEqual(projected.bySource.get('1')!.map(item => item.properties), [{ label: 'visible' }, { label: 'visible' }]);
});

test('batching keeps the complete relationship limit', async t => {
  const { db, graph, bind } = await seed(t);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1,$2,'Child',n::text,jsonb_build_object('id',n::text,'label','visible','value',n)
    FROM generate_series(154,1001) n`, bind);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'RootChildren','Root','3','Child',n::text,false,false FROM generate_series(1,1001) n`, bind);
  const g = await graph(), root = { type: 'Root', id: '3' };
  await assert.rejects(async () => (await g.linkedTargets([root], 'children')) ?? g.follow(root, 'children'), LimitExceededError);
});

test('an entirely empty frontier still batches and records the original permissions', async t => {
  const { db, graph } = await seed(t);
  const expected = await graph(), next = await graph();
  const roots = refs('Parent', 153).slice(2);
  for (const root of roots) await expected.read(root);
  const reads = t.mock.method(db, 'readQuery');
  const rows = await next.readBatch(roots);
  t.diagnostic(`151 empty count roots: batch SELECTs=${reads.mock.callCount()}`);
  assert.equal(rows.length, roots.length);
  assert.ok(rows.every(row => row.properties.total === 0));
  assert.deepEqual(permissions(next.access), permissions(expected.access));
  assert.ok(reads.mock.callCount() <= 6);
  const source = await graph(), batched = await graph();
  const empty = refs('Root', 153).slice(2);
  for (const root of empty) await source.follow(root, 'children');
  reads.mock.resetCalls();
  const targets = await batched.linkedTargets(empty, 'children');
  assert.ok(targets);
  assert.deepEqual([...targets], empty.map(ref => [digest(ref), []]));
  assert.deepEqual(permissions(batched.access), permissions(source.access));
  assert.ok(reads.mock.callCount() <= 5);
});

test('reverse traversal enriches nested counts while respecting a masked derived field', async t => {
  const { db, graph, bind } = await seed(t);
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES ('LinkedReads','Parent',$1::jsonb)`,
    [JSON.stringify({ properties: { total: { all: [{ op: 'equals', property: 'id', value: '2' }] } } })]);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'ParentRoots','Parent',src,'Root',dst,false,false FROM (VALUES ('1','1'),('2','1'),('2','2')) v(src,dst)`, bind);
  const old = await graph(), next = await graph(), roots = refs('Root', 3);
  const expected = new Map<string, ObjectData[]>();
  for (const root of roots) expected.set(digest(root), await old.follow(root, 'parents'));
  const result = await next.linkedTargets(roots, 'parents');
  assert.ok(result);
  assert.deepEqual([...result], [...expected]);
  assert.deepEqual(result.get(digest(roots[0]!))!.map(item => item.properties.total), [null, 1]);
  assert.deepEqual(permissions(next.access), permissions(old.access));
  assert.equal(await next.linkedTargets(refs('Parent', 2), 'children'), undefined);
  // The first hop is still local, but the count now spans owners on the next hop.
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT projection,$3,type,id,properties FROM ${db.schema}.objects
    WHERE projection=$1 AND owner=$2 AND type='Child' AND id='2'`, [...bind, SHARED_PUBLIC_SCOPE]);
  await db.query(`UPDATE ${db.schema}.links SET to_scope=$3
    WHERE projection=$1 AND owner=$2 AND type='ParentChildren' AND from_id='2' AND to_id='2'`, [...bind, SHARED_PUBLIC_SCOPE]);
  assert.equal(await next.linkedTargets(roots, 'parents'), undefined);
});

test('a nonlocal target, changed access, or an oversized batch cannot return partial targets', async t => {
  const { db, graph, bind } = await seed(t);
  const roots = refs('Root', 153);
  const denied = await graph(), fork = await denied.access.fork();
  t.mock.method(denied.access, 'fork', async () => fork);
  t.mock.method(fork, 'canReturn', async () => false);
  await assert.rejects(denied.linkedTargets(roots, 'children'), /permissions changed/);
  const g = await graph();
  assert.equal(await g.linkedTargets(refs('Root', 10001), 'children'), undefined);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT projection,$3,type,id,properties FROM ${db.schema}.objects
    WHERE projection=$1 AND owner=$2 AND type='Child' AND id='2'`, [...bind, SHARED_PUBLIC_SCOPE]);
  await db.query(`UPDATE ${db.schema}.links SET to_scope=$3
    WHERE projection=$1 AND owner=$2 AND type='RootChildren' AND to_id='2'`, [...bind, SHARED_PUBLIC_SCOPE]);
  assert.equal(await g.linkedTargets(roots, 'children'), undefined);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'RootChildren','Root',src::text,'Child',dst::text,false,false
    FROM generate_series(3,153) src, generate_series(3,69) dst`, bind);
  assert.equal(await g.linkedTargets(roots.slice(2), 'children'), undefined);
});

test('linked sums cannot share a derived child value across owners and pages', async t => {
  const { db, graph, bind } = await seed(t);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'RootMixed','Root',id,'Mixed',id,false,false FROM unnest(ARRAY['1','2']) id`, bind);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1,owner,'Child',id,jsonb_build_object('id',id,'value',value,'label','visible')
    FROM (SELECT $3::text AS owner,'2' AS id,7 AS value
      UNION ALL SELECT $2,n::text,0 FROM generate_series(1000,1099) n) children`, [...bind, SHARED_PUBLIC_SCOPE]);
  // One local and one shared Child/2, with the latter sorted after a whole page of zeroes.
  await db.query(`UPDATE ${db.schema}.links SET from_id='3'
    WHERE projection=$1 AND owner=$2 AND type='MixedChildren' AND from_id='1' AND to_id='10'`, bind);
  await db.query(`UPDATE ${db.schema}.links SET to_scope=$3
    WHERE projection=$1 AND owner=$2 AND type='MixedChildren' AND from_id='2' AND to_id='2'`, [...bind, SHARED_PUBLIC_SCOPE]);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'MixedChildren','Mixed','2','Child',n::text,false,false FROM generate_series(1000,1099) n`, bind);
  const old = await graph(), next = await graph(), roots = refs('Root', 2);
  const expected: ObjectData[][] = [], result: ObjectData[][] = [];
  for (const root of roots) expected.push(await old.follow(root, 'mixed'));
  assert.deepEqual(expected.map(items => items[0]!.properties.sum), [4, 14]);
  const batch = await next.linkedTargets(roots, 'mixed');
  for (const root of roots) result.push(batch ? batch.get(digest(root))! : await next.follow(root, 'mixed'));
  assert.deepEqual(result, expected);
  assert.deepEqual(permissions(next.access), permissions(old.access));
});

test('47 projected follows return only masked stored fields without reverse reads for linked sums', async t => {
  const { db, graph, bind } = await seed(t);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'RootMixed','Root',n::text,'Mixed',n::text,false,false FROM generate_series(1,47) n`, bind);
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES ('LinkedReads','Mixed',$1::jsonb)`,
    [JSON.stringify({ properties: { value: { all: [{ op: 'equals', property: 'id', value: '2' }] } } })]);
  const old = await graph(), g = await graph(), roots = refs('Root', 47);
  const reads = t.mock.method(db, 'readQuery');
  const full = await old.followBatch(roots, 'mixed', 'Root', 'Root');
  assert.equal(full.bySource.get('1')![0]!.properties.sum, 24);
  const prior = reads.mock.callCount();
  reads.mock.resetCalls();
  const scope = createBoundedReadsScope(g);
  t.after(() => scope.close());
  assert.equal(scope.objects.supportsFollowBatchTargetFields, true);
  const result = await scope.objects.followBatch([...roots, roots[0]!], 'mixed', 'Root', 'Root', { targetFields: ['value'] });
  t.diagnostic(`47 linked roots: full SELECTs=${prior}, projected SELECTs=${reads.mock.callCount()}`);
  assert.ok(reads.mock.callCount() > 0 && reads.mock.callCount() <= 4 && reads.mock.callCount() < prior);
  for (const [id, items] of full.bySource) {
    assert.deepEqual(result.bySource.get(id), items.map(item => ({ ...item, properties: { value: item.properties.value } })));
  }
  assert.deepEqual(result.targetOwners, full.targetOwners);
  assert.deepEqual(result.bySource.get('1')![0]!.properties, { value: null });
  assert.deepEqual(result.bySource.get('2')![0]!.properties, { value: 2 });
  assert.equal(result.bySource.size, 47);
  assert.equal(result.truncated, false);
  const masked = await g.query({ type: 'Mixed', where: { id: '1' }, select: ['value'] });
  assert.deepEqual(masked.items[0]!.properties, { value: null });
  const denied = await graph(), fork = await denied.access.fork();
  t.mock.method(denied.access, 'fork', async () => fork);
  t.mock.method(fork, 'canReturn', async () => false);
  await assert.rejects(denied.followBatch(roots, 'mixed', 'Root', 'Root', { targetFields: ['label'] }), /permissions changed/);
});

test('projected follow preserves row filtering, empty roots, truncation, source access and capture', async t => {
  const { graph } = await seed(t);
  const g = await graph(), roots = refs('Root', 3);
  const options = { targetFields: ['id'] };
  const result = await g.followBatch(roots, 'children', 'Root', 'Root', options);
  assert.deepEqual(result.bySource.get('1')!.map(item => item.properties), [{ id: '10' }, { id: '2' }]);
  assert.deepEqual(result.bySource.get('3'), []);
  const limited = await g.followBatch(roots, 'children', 'Root', 'Root', { ...options, perSourceLimit: 1, truncate: true });
  assert.equal(limited.truncated, true);
  assert.deepEqual(limited.bySource.get('1'), result.bySource.get('1')!.slice(0, 1));
  await assert.rejects(g.followBatch([{ type: 'Root', id: '0' }], 'children', 'Root', 'Root', options), PermissionDenied);
  for (const field of ['double', 'foo', 'label.x']) {
    await assert.rejects(g.followBatch(roots, 'children', 'Root', 'Root', { targetFields: [field] }), /stored properties/);
  }
  await assert.rejects(g.followBatch(roots, 'children', 'Root', 'Root', { ...options, sourcesVerified: true }), /standalone/);
  g.access.enableObjectReadCapture();
  const captured = await g.followBatch(roots, 'children', 'Root', 'Root', options);
  assert.deepEqual(captured.bySource, result.bySource);
  assert.ok(g.access.capturedObjectReadsSnapshot().some(item => item.type === 'Child'));
});

test('simple stored selections avoid linked enrichment but derived inputs and cursor identity retain it', async t => {
  const { graph, db, bind } = await seed(t);
  const g = await graph(), reads = t.mock.method(db, 'readQuery');
  const args = { type: 'Mixed', select: ['label'], filter: { op: 'lte' as const, property: 'value', value: 47 } };
  const selected = await g.queryAll(args);
  assert.equal(selected.length, 48);
  assert.deepEqual(selected[0]!.properties, { label: 'hidden' });
  assert.equal(reads.mock.callCount(), 1);
  reads.mock.resetCalls();
  const page = await g.query({ type: 'Mixed', where: { id: '1' }, select: ['label'] });
  assert.deepEqual(page.items, [selected[1]]);
  assert.equal(reads.mock.callCount(), 1);
  const derived = await g.query({ type: 'Mixed', where: { id: '1' }, select: ['sum'] });
  assert.deepEqual(derived.items[0]!.properties, { sum: 24 });
  assert.deepEqual(await g.queryAll({ type: 'Mixed', where: { sum: 24 }, select: ['label'] }), page.items);
  const small = { ...args, filter: { ...args.filter, value: 2 }, limit: 1 };
  const first = await g.query(small);
  assert.ok(first.cursor);
  assert.deepEqual((await g.query({ ...small, cursor: first.cursor })).items, page.items);
  await db.query(`DELETE FROM ${db.schema}.links WHERE projection=$1 AND owner=$2 AND type='MixedChildren' AND to_id='10'`, bind);
  await assert.rejects(g.query({ ...small, cursor: first.cursor }), { name: 'ZodError' });
  g.access.enableObjectReadCapture();
  await g.query({ type: 'Mixed', where: { id: '1' }, select: ['label'] });
  assert.ok(g.access.capturedObjectReadsSnapshot().some(item => item.type === 'Child'));
});

test('paged stored aggregates prefetch derived targets without changing masks, permissions or cursor identity', async t => {
  const { graph, db, bind } = await seed(t, 'value');
  await db.query(`UPDATE ${db.schema}.object_policies SET policy=jsonb_set(policy,'{properties}', $1::jsonb)
    WHERE ontology='LinkedReads' AND type='Child'`,
    [JSON.stringify({ value: { all: [{ op: 'equals', property: 'id', value: '2' }] } })]);
  const args = { type: 'Mixed', select: ['label'], filter: { op: 'lte' as const, property: 'value', value: 87 }, limit: 1 };
  const old = await graph(), next = await graph();
  const reads = t.mock.method(db, 'readQuery');
  const fallback = t.mock.method(Objects.prototype, 'linkedTargets', async () => undefined);
  const first = await old.query(args);
  assert.ok(first.cursor);
  const prior = reads.mock.callCount();
  const last = await old.query({ ...args, cursor: first.cursor, limit: 100 });
  assert.equal(last.items.length, 87);
  assert.equal(last.cursor, undefined);
  const expected = await old.readBatch(refs('Mixed', 3));
  fallback.mock.restore();
  reads.mock.resetCalls();
  assert.deepEqual(await next.query(args), first);
  const batched = reads.mock.callCount();
  t.diagnostic(`88 paginated sources: individual SELECTs=${prior}, batch SELECTs=${batched}`);
  assert.ok(batched > 0 && batched <= 8 && batched < prior);
  assert.deepEqual(await next.query({ ...args, cursor: first.cursor, limit: 100 }), last);
  const result = await next.readBatch(refs('Mixed', 3));
  assert.deepEqual(result, expected);
  assert.deepEqual(result.map(row => [row.properties.total, row.properties.sum]), [[2, 2], [1, 2], [0, null]]);
  assert.deepEqual(permissions(next.access), permissions(old.access));
  await db.query(`UPDATE ${db.schema}.objects SET properties=jsonb_set(properties,'{value}','77')
    WHERE projection=$1 AND owner=$2 AND type='Child' AND id='2'`, bind);
  await assert.rejects(next.query({ ...args, cursor: first.cursor }), { name: 'ZodError' });
});

test('stored aggregate prefetch declines derived dependencies, captured and nonlocal reads', async t => {
  const { graph, db, bind } = await seed(t, 'value');
  const roots = refs('Mixed', 3);
  const check = async (capture = false, sources = roots) => {
    const g = await graph();
    if (capture) g.access.enableObjectReadCapture();
    return db.transaction(async client => {
      await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
      const tx = new Objects(db, g.model, g.access, client);
      assert.equal(await tx.linkedTargets(roots, 'children', undefined, ['value', 'double']), undefined);
      assert.equal(await tx.linkedTargets(roots, 'children', undefined, []), undefined);
      return tx.linkedTargets(sources, 'children', undefined, ['value']);
    });
  };
  assert.ok(await check());
  assert.equal(await check(true), undefined);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
    SELECT $1,$2,'MixedChildren','Mixed','4','Child',n::text,false,false FROM generate_series(1,101) n`, bind);
  const paged = refs('Mixed', 5).slice(3);
  assert.equal(await check(false, paged), undefined);
  assert.equal((await (await graph()).readBatch(paged))[0]!.properties.sum, 5151);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT projection,$3,type,id,properties FROM ${db.schema}.objects
    WHERE projection=$1 AND owner=$2 AND type='Child' AND id='2'`, [...bind, SHARED_PUBLIC_SCOPE]);
  await db.query(`UPDATE ${db.schema}.links SET to_scope=$3
    WHERE projection=$1 AND owner=$2 AND type='MixedChildren' AND to_id='2'`, [...bind, SHARED_PUBLIC_SCOPE]);
  assert.equal(await check(), undefined);
});

test('masked source aggregates add no prefetch requirements for hidden edges', async t => {
  const { graph, db } = await seed(t, 'value');
  const policy = { all: [{ op: 'equals', property: 'id', value: 'missing' }] };
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES ('LinkedReads','Mixed',$1::jsonb)`,
    [JSON.stringify({ properties: { total: policy, sum: policy } })]);
  const roots = refs('Mixed', 3), old = await graph(), next = await graph();
  const fallback = t.mock.method(Objects.prototype, 'linkedTargets', async () => undefined);
  const expected = await old.readBatch(roots);
  fallback.mock.restore();
  const actual = await next.readBatch(roots);
  assert.ok(actual.every(item => item.properties.sum === null && item.properties.total === null));
  assert.deepEqual(actual, expected);
  assert.deepEqual(permissions(next.access), permissions(old.access));
});

test('a visible stored aggregate cannot prime a masked second hop through the same derived target', async t => {
  const { graph, db } = await seed(t, 'value', true);
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES ('LinkedReads','Mixed',$1::jsonb)`,
    [JSON.stringify({ properties: { viaChildren: { all: [{ op: 'equals', property: 'id', value: 'missing' }] } } })]);
  const roots = refs('Mixed', 3), old = await graph(), next = await graph();
  const fallback = t.mock.method(Objects.prototype, 'linkedTargets', async () => undefined);
  const expected = await old.readBatch(roots);
  fallback.mock.restore();
  const actual = await next.readBatch(roots);
  assert.deepEqual(actual.map(item => [item.properties.sum, item.properties.viaChildren]), [[12, null], [2, null], [null, null]]);
  assert.deepEqual(actual, expected);
  assert.deepEqual(permissions(next.access), permissions(old.access));
});
