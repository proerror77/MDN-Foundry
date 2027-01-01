import assert from 'node:assert/strict';
import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Access, PermissionDenied, type Requirement } from '../packages/runtime/access.js';
import { PublishedOntology } from '../packages/runtime/published-ontology.js';
import { ModelEgressDenied } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture, principal } from './platform-fixture.js';

function row(requirements: Requirement[], id = 'one', scenario?: string) {
  const matches = requirements.filter(r => r.row?.id === id && r.row.scenario === scenario);
  assert.equal(matches.length, 1);
  return matches[0]!.row!;
}

for (const reverse of [false, true]) {
  test(`forked reads preserve both field sets in ${reverse ? 'reverse' : 'forward'} completion order`, async t => {
    const { access, model, close } = await fixture();
    t.after(close);
    access.enableObjectReadCapture();
    const [left, right] = await Promise.all([access.fork(), access.fork()]);
    left.trackRows(model, 'TestRecord', ['one', 'other'], true, 'name');
    right.trackRows(model, 'TestRecord', ['one'], true, 'id');
    const scenario = randomUUID();
    right.trackRows(model.scoped(scenario, undefined), 'TestRecord', ['one'], true, 'id');
    const measured = await access.measureEgress(async () => {
      if (reverse) access.adoptReads(right);
      access.adoptCapturedProvenance(left);
      if (!reverse) access.adoptReads(right);
      access.adoptReads(reverse ? left : right);
    });
    for (const requirements of [access.dataRequirements(), access.requirements(), measured.requirements]) {
      assert.deepEqual(row(requirements).fields, reverse ? ['id', 'name'] : ['name', 'id']);
      assert.deepEqual(row(requirements, 'other').fields, ['name']);
      assert.deepEqual(row(requirements, 'one', scenario).fields, ['id']);
    }
    assert.deepEqual(row(left.dataRequirements()).fields, ['name']);
    assert.deepEqual(row(right.dataRequirements()).fields, ['id']);
    row(measured.requirements).fields.length = 0;
    assert.equal(row(access.dataRequirements()).fields.length, 2);
  });
}

test('a later fork cannot erase a property policy needed to recheck a returned row', async t => {
  const { access, db, model, close } = await fixture();
  t.after(close);
  const graph = new Objects(db, model, access);
  const ref = { type: 'TestRecord', id: 'one' };
  const record = { id: ref.id, name: 'visible' };
  await graph.create(ref, record);
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'TestRecord', $2::jsonb)`,
    [model.document.id, JSON.stringify({ properties: { name: { any: [{ op: 'equals', property: 'name', value: 'visible' }] } } })]);
  const parent = await Access.load(db, principal);
  const first = await parent.fork(), last = await parent.fork();
  first.readRow(model, ref.type, record);
  assert.equal(first.cell(model, ref.type, 'name', record), true);
  last.readRow(model, ref.type, record);
  assert.equal(last.cell(model, ref.type, 'id', record), true);
  parent.adoptReads(first);
  parent.adoptReads(last);
  const requirements = parent.dataRequirements();
  assert.equal(await parent.canReturn(requirements), true);
  await graph.edit(ref, 1, { name: 'hidden' });
  assert.equal(await parent.canReturn(last.dataRequirements()), true);
  assert.equal(await parent.canReturn(requirements), false);
});

test('direct reads and forked shared property chains stay local to the current egress operation', async t => {
  const { access, model, db, close } = await fixture();
  t.after(close);
  const doc = structuredClone(model.document);
  const base = { description: 'Shared name', required: true, schema: { type: 'string' } };
  const type = doc.objectTypes.find(o => o.apiName === 'TestRecord')!;
  const shared = new PublishedOntology({
    ...doc,
    sharedProperties: [{ ...base, apiName: 'BaseName' }, { ...base, apiName: 'ChildName', sharedProperty: 'BaseName' }],
    objectTypes: doc.objectTypes.map(o => o === type ? { ...o, properties: {
      ...o.properties, name: { ...o.properties.name, sharedProperty: 'ChildName' },
    } } : o),
  }, model.release, model.projection, model.runtimeId, model.bindings);
  access.trackRows(shared, 'TestRecord', ['one'], true, 'id');
  const name = await access.fork();
  name.trackRows(shared, 'TestRecord', ['one'], true, 'name');
  let finish!: () => void;
  const resumed = new Promise<void>(resolve => { finish = resolve; });
  const measured = await access.measureEgress(async () => {
    access.adoptReads(name);
    access.trackRows(shared, 'TestRecord', ['one'], true);
    return { pending: resumed.then(() => access.trackRows(shared, 'TestRecord', ['one'], true, 'id')) };
  });
  // Work still holding the async context must not mutate the returned receipt.
  finish();
  await measured.result.pending;
  const next = await access.measureEgress(async () => access.trackRows(shared, 'TestRecord', ['one'], true, 'id'));
  assert.deepEqual(row(measured.requirements).fields, ['name']);
  assert.deepEqual(row(measured.requirements).sharedProperties?.name, ['ChildName', 'BaseName']);
  assert.deepEqual(row(next.requirements).fields, ['id']);
  assert.equal(row(next.requirements).sharedProperties, undefined);
  assert.deepEqual(row(access.dataRequirements()).fields, ['id', 'name']);
  row(measured.requirements).sharedProperties!.name!.pop();
  assert.deepEqual(row(access.dataRequirements()).sharedProperties?.name, ['ChildName', 'BaseName']);
  const outsider = await Access.load(db, { owner: 'outsider', scopes: [] });
  outsider.trackRows(shared, 'TestRecord', ['different-owner'], true, 'id');
  access.enableObjectReadCapture();
  assert.throws(() => access.adoptReads(outsider), PermissionDenied);
  access.adoptCapturedProvenance(outsider);
  assert.ok(!access.dataRequirements().some(r => r.row?.id === 'different-owner'));
});

test('short-lived Access instances share one async storage registration for egress', async t => {
  const { access, close } = await fixture();
  t.after(close);
  // Node 22 propagates each enabled storage instance to every new async resource.
  const run = t.mock.method(AsyncLocalStorage.prototype, 'run');
  const measure = async () => {};
  for (let i = 0; i < 32; i++) await access.forSharedCatalog().measureEgress(measure);
  const calls = run.mock.calls.filter(call => call.arguments[1] === measure);
  assert.equal(calls.length, 32);
  assert.equal(new Set(calls.map(call => call.this)).size, 1);
});

const internal = { sensitivity: 'INTERNAL' as const, compartments: [] };
const restricted = { sensitivity: 'RESTRICTED' as const, compartments: [] };

test('nested egress tracks each Access independently and restores clearance after errors', async t => {
  const { access, model, close } = await fixture();
  t.after(close);
  const other = await access.fork();
  const outer = await access.measureEgress(async () => {
    const middle = await other.measureEgress(async () => {
      await Promise.resolve();
      assert.throws(() => access.useModelData(restricted), ModelEgressDenied);
      other.useModelData(restricted);
      access.trackRows(model, 'TestRecord', ['outer'], true, 'name');
      const child = await access.fork();
      assert.equal(child.canSeeModelData(restricted), false);
      await assert.rejects(access.measureEgress(async () => {
        await Promise.resolve();
        access.useModelData(restricted);
        access.trackRows(model, 'TestRecord', ['discarded'], true, 'id');
        other.trackRows(model, 'TestRecord', ['middle'], true, 'id');
        throw new Error('inner failed');
      }, restricted), /inner failed/);
      assert.equal(access.canSeeModelData(restricted), false);
      assert.equal(other.canSeeModelData(restricted), true);
      return child;
    }, restricted);
    assert.deepEqual(middle.classification, restricted);
    assert.deepEqual(middle.requirements.map(r => r.row?.id), ['middle']);
    return middle.result;
  }, internal);
  assert.deepEqual(outer.classification, internal);
  assert.deepEqual(outer.requirements.map(r => r.row?.id), ['outer']);
  assert.equal(outer.result.canSeeModelData(restricted), false);
  assert.equal(access.canSeeModelData(restricted), true);
});

test('concurrent measurements on one Access keep independent rows and classifications', async t => {
  const { access, model, close } = await fixture();
  t.after(close);
  const results = await Promise.all([internal, restricted].map(clearance => access.measureEgress(async () => {
    await Promise.resolve();
    assert.equal(access.canSeeModelData(restricted), clearance === restricted);
    access.useModelData(clearance);
    access.trackRows(model, 'TestRecord', [clearance.sensitivity], true, 'id');
  }, clearance)));
  for (const [i, expected] of [internal, restricted].entries()) {
    assert.deepEqual(results[i]!.classification, expected);
    assert.deepEqual(results[i]!.requirements.map(r => r.row?.id), [expected.sensitivity]);
  }
});
