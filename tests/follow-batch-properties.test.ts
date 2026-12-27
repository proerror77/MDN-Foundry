import assert from 'node:assert/strict';
import test, { type TestContext } from 'node:test';
import { randomUUID } from 'node:crypto';
import { digest, LimitExceededError, PermissionDenied } from '../packages/core/identity.js';
import { derivedExpressionSchema, type OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { captureProposalReads } from '../packages/runtime/decision-evidence.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { SHARED_PUBLIC_SCOPE } from '../packages/runtime/organizations.js';
import { fixture, principal } from './platform-fixture.js';

const owner = principal.owner;
const source = (id: string) => ({ type: 'Matter', id });
const people = 'participants';
const include = { includeLinkProperties: true };
const rights = (graph: Objects) => ({
  // Access merges row fields as a set in first-read order. Prefetch can visit a count
  // before a dependent label. Compare every field (including multiplicity) and all other data.
  requirements: graph.access.dataRequirements().map(item => {
    if (item.row) item.row.fields.sort();
    return digest(item);
  }).sort(),
  classification: graph.access.exportedClassification(),
  markings: graph.access.readMarkingsSnapshot(),
});

const countBy = (op: 'eq' | 'ne') => ({
  op: 'linked', path: [{ link: people }], aggregate: 'count', where: { op, field: 'isOpen', value: true },
});
const labelByCount = {
  op: 'case', branches: [{
    when: { op: 'compare', comparator: 'gt', left: { op: 'property', property: 'openCount' }, right: { op: 'literal', value: 0 } },
    then: { op: 'literal', value: 'active' },
  }], else: { op: 'literal', value: 'idle' },
};

async function setup(t: TestContext, derived = false, predicate?: 'eq' | 'ne') {
  const { db, publisher, close } = await fixture();
  t.after(close);
  const doc: OntologyDocument = {
    id: 'BatchEdges', version: '1', interfaceTypes: [], actionTypes: [], functionTypes: [], dataSources: [],
    objectTypes: ['Matter', 'Person'].map((apiName): OntologyDocument['objectTypes'][number] => ({
      apiName, displayName: apiName, description: apiName, primaryKey: 'id', titleProperty: 'label', interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        label: { description: 'Label', schema: { type: 'string' }, required: true },
        ...(derived ? { total: {
          description: 'Visible links', required: false, schema: { type: 'integer' },
          derived: { op: 'linked', path: [{ link: apiName === 'Matter' ? people : 'matters' }], aggregate: 'count' },
        } } : {}),
      },
    })),
    linkTypes: [{
      apiName: 'Participation', description: 'Matter participants',
      from: { type: 'Matter', name: people, cardinality: 'many' },
      to: { type: 'Person', name: 'matters', cardinality: 'many' },
      classification: { sensitivity: 'CONFIDENTIAL', compartments: ['OPS'] },
      properties: {
        role: { description: 'Role', required: false, schema: { type: 'string' } },
        memo: { description: 'Memo', required: false, schema: { type: 'string' },
          classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] } },
      },
    }],
  };
  if (predicate) {
    doc.objectTypes[1]!.properties.isOpen = { description: 'Open', schema: { type: 'boolean' }, required: false };
    Object.assign(doc.objectTypes[0]!.properties, {
      openCount: { description: 'Filtered count', schema: { type: 'integer' }, required: false,
        derived: derivedExpressionSchema.parse(countBy(predicate)) },
      tier: { description: 'Activity', schema: { type: 'string' }, required: false,
        derived: derivedExpressionSchema.parse(labelByCount) },
    });
  }
  await setGrants(db, 'publisher', ['PlatformFixture', doc.id].map(resource => ({ resource, permission: 'manage_definition' })));
  await publisher.refresh();
  const model = await new Metadata(db, doc.id).publish(doc, assembleRuntime(db, [], new Map(), new Map()), publisher);
  await setGrants(db, owner, businessGrants(model));
  const params = [model.projection, owner];
  await db.query(`INSERT INTO ${db.schema}.security_memberships(subject,kind,name)
    VALUES ($1, 'marking', 'OPS'), ($1, 'marking', 'EXEC')`, [owner]);
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy)
    SELECT $1, kind,$2::jsonb FROM unnest(ARRAY['Matter','Person']) kind`,
    [doc.id, JSON.stringify({ read: { any: [{ op: 'equals', property: 'label', value: 'visible' }] }, properties: {} })]);
  await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT $1,$2,kind,n::text,jsonb_build_object('id',n::text,'label',CASE WHEN n=0 THEN 'hidden' ELSE 'visible' END)
    FROM unnest(ARRAY['Matter','Person']) kind, generate_series(0,64) n`, params);
  await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties)
    SELECT $1,$2,'Participation','Matter',src,'Person',dst,false,false,
      CASE WHEN dst='10' THEN NULL ELSE jsonb_build_object('role','role-'||src,'memo','private','extra','not-declared') END
    FROM (SELECT n::text src,'2' dst FROM generate_series(0,32) n UNION ALL VALUES ('1','0'),('1','10')) edges`, params);
  if (predicate) await db.query(`UPDATE ${db.schema}.objects SET properties=properties||jsonb_build_object('isOpen',id='2')
    WHERE projection=$1 AND owner=$2 AND type='Person'`, params);
  const graph = async () => new Objects(db, model, await Access.load(db, principal));
  return { db, graph, params };
}

test('batch edges match readLinks for shared targets, derived values, C order, empty sources and permissions', async t => {
  const { db, graph } = await setup(t, true);
  const before = await graph(), after = await graph();
  assert.equal(after.effectiveReadScopes.length, 2);
  const refs = Array.from({ length: 64 }, (_, i) => source(String(i + 1)));
  const reads = t.mock.method(db, 'readQuery');
  const sql = t.mock.method(db, 'query');
  const expected = new Map<string, Awaited<ReturnType<Objects['readLinks']>>>();
  for (const ref of refs) expected.set(ref.id, await before.readLinks(ref, people));
  const individual = reads.mock.callCount(), statements = sql.mock.callCount();
  reads.mock.resetCalls();
  sql.mock.resetCalls();
  const batch = await after.followBatch([...refs, refs[0]!], people, 'Matter', 'Matter', {
    ...include, sourcesVerified: true, sourceOwners: new Map(refs.map(ref => [ref.id, owner])),
  });
  const queries = reads.mock.callCount(), batched = sql.mock.callCount();
  t.diagnostic(`64 matters with derived counts: readLinks SELECTs=${individual}, followBatch SELECTs=${queries}, db.query=${statements} -> ${batched}`);
  assert.ok(batch.edgesBySource);
  assert.deepEqual([...batch.edgesBySource], [...expected]);
  assert.deepEqual(rights(after), rights(before));
  assert.equal(batch.truncated, false);
  assert.deepEqual(batch.bySource.get('1')!.map(target => target.ref.id), ['10', '2']);
  assert.equal(batch.bySource.get('1')![1]!.properties.total, 32);
  assert.deepEqual(batch.edgesBySource.get('1')!.map(e => e.properties), [{}, { role: 'role-1', memo: 'private' }]);
  assert.deepEqual(batch.edgesBySource.get('2')![0]!.properties, { role: 'role-2', memo: 'private' });
  assert.deepEqual(batch.edgesBySource.get('64'), []);
  assert.deepEqual(batch.targetOwners, new Map([['2', owner], ['10', owner]]));
  for (const [id, edges] of batch.edgesBySource) {
    assert.deepEqual(edges.map(e => e.target), batch.bySource.get(id));
  }
  assert.ok(queries > 0 && queries < 20 && queries < individual / 10);
  const one = await graph();
  reads.mock.resetCalls();
  sql.mock.resetCalls();
  const single = await one.followBatch([refs[0]!], people, 'Matter', 'Matter', include);
  assert.deepEqual(single.edgesBySource?.get('1'), expected.get('1'));
  assert.equal(reads.mock.callCount(), queries);
  assert.equal(sql.mock.callCount(), batched);
});

test('reverse edges mask undisclosable properties and do not observe unreturned labels', async t => {
  const { db, graph } = await setup(t);
  await db.query(`DELETE FROM ${db.schema}.security_memberships WHERE subject=$1 AND name='EXEC'`, [owner]);
  const old = await graph(), next = await graph(), ref = { type: 'Person', id: '2' };
  const expected = await old.readLinks(ref, 'matters');
  const result = await next.followBatch([ref], 'matters', 'Person', 'Person', include);
  assert.deepEqual(result.edgesBySource?.get(ref.id), expected);
  assert.equal(expected.length, 32);
  assert.deepEqual(expected[0]!.properties, { role: 'role-1', memo: null });
  assert.deepEqual(rights(next), rights(old));
  assert.deepEqual(next.access.exportedClassification().compartments, ['OPS']);
  await db.query(`DELETE FROM ${db.schema}.security_memberships WHERE subject=$1 AND name='OPS'`, [owner]);
  const gated = await (await graph()).followBatch([ref], 'matters', 'Person', 'Person', include);
  assert.deepEqual(gated.bySource.get(ref.id), []);
  assert.equal(gated.edgesBySource?.get(ref.id)?.length ?? 0, 0);
});

test('default SQL does not request edge columns, opt-in keeps truncation aligned and empty frontiers explicit', async t => {
  const { db, graph } = await setup(t);
  const g = await graph(), refs = [source('1'), source('2')];
  const reads = t.mock.method(db, 'readQuery');
  const plain = await g.followBatch(refs, people);
  assert.equal(Object.hasOwn(plain, 'edgesBySource'), false);
  assert.deepEqual(await g.followBatch(refs, people, 'Matter', 'Matter', { includeLinkProperties: false }), plain);
  assert.equal(reads.mock.callCount(), 2);
  assert.equal(reads.mock.calls[0]!.arguments[0], reads.mock.calls[1]!.arguments[0]);
  assert.ok(!reads.mock.calls[0]!.arguments[0].includes('l.properties'));
  const limit = { ...include, perSourceLimit: 1 };
  await assert.rejects(g.followBatch(refs, people, 'Matter', 'Matter', limit), LimitExceededError);
  const cut = await g.followBatch(refs, people, 'Matter', 'Matter', { ...limit, truncate: true });
  assert.equal(cut.truncated, true);
  assert.deepEqual(cut.edgesBySource?.get('1'), [{ target: plain.bySource.get('1')![0], properties: {} }]);
  assert.deepEqual(cut.edgesBySource?.get('2')![0]!.properties, { role: 'role-2', memo: 'private' });
  const first = await graph();
  const limited = await first.followBatch([source('1')], people, 'Matter', 'Matter', { ...limit, truncate: true });
  assert.deepEqual(limited.edgesBySource?.get('1')![0]!.properties, {});
  assert.deepEqual(first.access.exportedClassification().compartments, ['OPS']);
  const none = await g.followBatch([source('42')], people, 'Matter', 'Matter', include);
  assert.deepEqual(none.edgesBySource, new Map([['42', []]]));
  assert.deepEqual((await g.followBatch([], people, 'Matter', 'Matter', include)).edgesBySource, new Map());
});

test('unverified, hidden, and captured reads cannot obtain fast-path properties', async t => {
  const { graph } = await setup(t);
  const g = await graph();
  await assert.rejects(g.readLinks(source('0'), people), PermissionDenied);
  for (const id of ['0', 'missing']) {
    const blocked = await g.followBatch([source(id)], people, 'Matter', 'Matter', include);
    assert.deepEqual(blocked.bySource.get(id), []);
    assert.equal(blocked.edgesBySource, undefined);
  }
  const hidden = await g.followBatch([source('0')], people, 'Matter', 'Matter', {
    ...include, sourcesVerified: true, sourceOwners: new Map([['0', owner]]),
  });
  assert.equal(hidden.edgesBySource, undefined);
  const captured = await graph();
  captured.access.enableObjectReadCapture();
  assert.equal((await captured.followBatch([source('1')], people, 'Matter', 'Matter', include)).edgesBySource, undefined);
});

for (const variant of ['local', 'duplicate source', 'duplicate target', 'cross-scope edge', 'ambiguous target owners']) {
  test(`two readable scopes with ${variant} preserve the original traversal`, async t => {
    const { db, graph, params } = await setup(t);
    const g = await graph();
    assert.equal(g.effectiveReadScopes.length, 2);
    const refs = [source('1'), source('2')];
    const options = { sourcesVerified: true, sourceOwners: new Map(refs.map(ref => [ref.id, owner])) };
    // Use a fresh shared-only ID to isolate a cross-scope edge from a target ID collision.
    const targetId = variant === 'cross-scope edge' ? '65' : '2';
    if (variant !== 'local') {
      const type = variant === 'duplicate source' ? 'Matter' : 'Person';
      const inserted = await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
        SELECT projection,$3,type,$5::text,properties || jsonb_build_object('id',$5::text)
        FROM ${db.schema}.objects WHERE projection=$1 AND owner=$2 AND type=$4 AND id='2'`,
        [...params, SHARED_PUBLIC_SCOPE, type, targetId]);
      assert.equal(inserted.rowCount, 1);
    }
    const crossScope = variant === 'cross-scope edge' || variant === 'ambiguous target owners';
    if (crossScope) {
      const updated = await db.query(`UPDATE ${db.schema}.links SET to_scope=$3, to_id=$4
        WHERE projection=$1 AND owner=$2 AND from_id='2'`, [...params, SHARED_PUBLIC_SCOPE, targetId]);
      assert.equal(updated.rowCount, 1);
    }
    const current = await g.followBatch(refs, people, 'Matter', 'Matter', options);
    const result = await g.followBatch(refs, people, 'Matter', 'Matter', { ...options, ...include });
    assert.deepEqual(current.bySource.get('2')!.map(target => target.ref.id), [targetId]);
    if (variant === 'local') {
      const expected = new Map();
      for (const ref of refs) expected.set(ref.id, await g.readLinks(ref, people));
      assert.deepEqual(result, { ...current, edgesBySource: expected });
      return;
    }
    assert.equal(result.edgesBySource, undefined);
    assert.deepEqual(result, current);
    if (variant === 'ambiguous target owners') assert.equal(current.targetOwners.has('2'), false);
    else assert.equal(current.targetOwners.get(targetId), crossScope ? SHARED_PUBLIC_SCOPE : owner);
    if (crossScope) {
      const restricted = g.withAllowedScopes([owner]);
      const mixed = await restricted.followBatch(refs, people, 'Matter', 'Matter', include);
      assert.equal(mixed.edgesBySource, undefined);
      assert.deepEqual(mixed.bySource.get('2'), []);
      const local = await restricted.followBatch([refs[0]!], people, 'Matter', 'Matter', include);
      assert.deepEqual(local.edgesBySource?.get('1'), await restricted.readLinks(refs[0]!, people));
    }
  });
}

test('an explicit transaction must hold a stable snapshot across owner checks and the edge query', async t => {
  const { db, graph } = await setup(t);
  const baseline = await graph();
  const ref = source('1'), expected = await baseline.readLinks(ref, people);
  for (const isolation of ['READ COMMITTED', 'REPEATABLE READ']) {
    const g = await graph();
    await db.transaction(async client => {
      await db.query('SET TRANSACTION ISOLATION LEVEL ' + isolation, [], client);
      const tx = new Objects(db, g.model, g.access, client);
      const result = await tx.followBatch([ref], people, 'Matter', 'Matter', include);
      assert.deepEqual(result.bySource.get(ref.id), expected.map(edge => edge.target));
      if (isolation === 'READ COMMITTED') assert.equal(result.edgesBySource, undefined);
      else assert.deepEqual(result.edgesBySource?.get(ref.id), expected);
    });
  }
});

test('proposal capture still records individual follows and omits the opt-in map', async t => {
  const { db, graph } = await setup(t);
  const g = await graph(), release = g.model.release, scenario = randomUUID(), id = randomUUID(), token = randomUUID();
  await db.query(`INSERT INTO ${db.schema}.scenarios(id,owner,request_id,name,release) VALUES ($1,$2,'proposal','Proposal',$3)`,
    [scenario, owner, release]);
  await db.query(`INSERT INTO ${db.schema}.tasks(id,owner,request_id,input_digest,input,release,scopes,state,token,lease_until,cognitive_evidence)
    VALUES ($1,$2,'proposal','example','{}',$3,'[]','working',$4,now()+interval '1 hour','[]')`, [id, owner, release, token]);
  const refs = [source('1'), source('2')];
  const result = await captureProposalReads(db, { id, owner, release, token }, scenario, undefined,
    () => g.followBatch(refs, people, 'Matter', 'Matter', include));
  assert.equal(result.edgesBySource, undefined);
  const { rows } = await db.query(`SELECT item->'read' AS read FROM ${db.schema}.tasks,
    jsonb_array_elements(cognitive_evidence) WITH ORDINALITY AS event(item,n) WHERE id=$1 ORDER BY n`, [id]);
  assert.deepEqual(rows.map(row => row.read), refs.map(ref => ({
    kind: 'follow', ref, link: people, as: 'Matter', maximum: 1000,
  })));
});

// Some installations support filtered counts and case expressions. Exercise the real schema
// and evaluator there, without changing which expressions the base engine accepts.
if (derivedExpressionSchema.safeParse(countBy('eq')).success && derivedExpressionSchema.safeParse(labelByCount).success) {
  test('only supported stored boolean counts with local labels qualify for batch edges', async t => {
    for (const predicate of ['eq', 'ne'] as const) {
      const { graph } = await setup(t, true, predicate);
      const old = await graph(), next = await graph(), ref = source('1');
      const expected = await old.readLinks(ref, people);
      const result = await next.followBatch([ref], people, 'Matter', 'Matter', include);
      assert.deepEqual(result.bySource.get(ref.id), expected.map(edge => edge.target));
      if (predicate === 'eq') {
        assert.deepEqual(result.edgesBySource?.get(ref.id), expected);
        assert.deepEqual(rights(next), rights(old));
        const root = next.access.dataRequirements().find(({ row }) => row?.type === ref.type && row.id === ref.id);
        assert.deepEqual(root?.row?.fields.sort(), ['id', 'label', 'openCount', 'tier', 'total']);
        assert.equal((await next.read(ref)).properties.tier, 'active');
      } else assert.equal(result.edgesBySource, undefined);
    }
  });
}
