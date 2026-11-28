import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Access, businessGrants, setGrants } from '../../packages/runtime/access.js';
import { ObjectSets } from '../../packages/runtime/object-sets.js';
import { Objects } from '../../packages/runtime/objects.js';
import { Scenarios } from '../../packages/runtime/scenarios.js';
import { document, fixture, principal } from '../fixtures/scenarios.js';

test('the Scenario Interface queries current conflict state and preserves the owner and sharing boundary', async () => {
  const f = await fixture();
  try {
    const { db, model } = f;
    const scenarios = new Scenarios(db);
    const access = await Access.load(db, principal);
    const proposal = await scenarios.create(access, model, { requestId: 'scenario-interface', name: 'Synthetic alternative' });
    await db.query(`UPDATE ${db.schema}.scenarios SET sync_state='conflict' WHERE id=$1 AND owner=$2`, [proposal.id,principal.owner]);
    const query = { type: 'Scenario', where: { name: 'Synthetic alternative' }, select: ['name', 'owner', 'syncConflict'] };
    const own = new Objects(db, model, access);
    const available = await own.query(query);
    assert.equal(available.items.length, 1);
    assert.deepEqual(available.items[0]?.properties, { name: 'Synthetic alternative', owner: principal.owner, syncConflict: true });
    assert.deepEqual(available.items[0]?.ref, { type: 'OntologyScenario', id: proposal.id });

    const reader = { ...principal, owner: 'scenario-interface-reader' };
    await setGrants(db, reader.owner, businessGrants(model));
    const readerAccess = await Access.load(db, reader);
    const theirs = new Objects(db, model, readerAccess);
    assert.deepEqual((await theirs.query(query)).items, []);
    const shared = await scenarios.share(access, model, proposal.id, proposal.revision, [reader.owner]);
    assert.equal((await theirs.query(query)).items.length, 1);
    const set = await new ObjectSets(db).evaluate(readerAccess, model,
      { set: { op: 'query', query: { type: 'Scenario' } }, view: 'Scenario' });
    assert.equal(set.items.some(item => item.ref.id === proposal.id && item.properties.syncConflict === true), true);

    await scenarios.share(access, model, proposal.id, shared.revision, []);
    assert.deepEqual((await theirs.query(query)).items, []);
  } finally { await f.close(); }
});

test('automatic rebase reads the original installation and ignores another installation editing the same reference', async () => {
  const definition = structuredClone(document);
  definition.objectTypes.find(type=>type.apiName==='TestRecord')!.properties.tag = {description:'Synthetic marker',schema:{type:'string'},required:false};
  const f = await fixture(definition);
  try {
    const { db,metadata,capabilities,model:first } = f, other = { ...definition,id:'SecondaryScenarioFixture' };
    await setGrants(db,'scenario-fixture-publisher',[first.document.id,other.id].map(resource=>({resource,permission:'manage_definition'})));
    const publisher = await Access.load(db,{owner:'scenario-fixture-publisher',scopes:[]});
    const second = await metadata.publish(other,capabilities,publisher);
    await setGrants(db,principal.owner,[...businessGrants(first),...businessGrants(second)]);
    const access = await Access.load(db,principal), firstGraph = new Objects(db,first,access), secondGraph = new Objects(db,second,access);
    const ref = {type:'TestRecord',id:'same-reference'};
    for (const graph of [firstGraph,secondGraph]) await graph.create(ref,{id:ref.id,name:'start'});
    const scenarios = new Scenarios(db), draft = await scenarios.create(access,second,{ requestId:'second-watch',name:'Secondary plan' });
    const proposal = await scenarios.view(access,second,draft.id);
    const staged = new Objects(db,proposal,access);
    await staged.edit(ref,1,{name:'draft'});
    // Record a real synchronization baseline after staging, before either installation changes.
    const baseline = await scenarios.rebase(access,second,draft.id,(await scenarios.inspect(access,second,draft.id)).revision);
    const tick = async () => {
      await db.query(`UPDATE ${db.schema}.scenarios SET synced_at=NULL WHERE id=$1`,[draft.id]);
      assert.equal(await scenarios.syncOne(metadata),true);
      return (await db.query(`SELECT sync_state,revision FROM ${db.schema}.scenarios WHERE id=$1`,[draft.id])).rows[0]!;
    };
    await firstGraph.edit(ref,1,{name:'unrelated'});
    const untouched=await tick();
    assert.equal(untouched.sync_state,'current');
    assert.equal(Number(untouched.revision),baseline.revision);
    await secondGraph.edit(ref,1,{tag:'compatible'});
    const rebased=await tick();
    assert.equal(rebased.sync_state,'current');
    assert.equal(Number(rebased.revision),baseline.revision+1);
    const row = await staged.read(ref);
    assert.equal(row.properties.name,'draft');
    assert.equal(row.properties.tag,'compatible');
  } finally { await f.close(); }
});
