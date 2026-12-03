import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { Access, businessGrants, setGrants } from '../../packages/runtime/access.js';
import { Database } from '../../packages/runtime/database.js';
import { loadInstallation } from '../../packages/runtime/installation.js';
import { evaluateWithKernel, KernelClient, queryWithKernel } from '../../packages/runtime/kernel/client.js';
import { Metadata } from '../../packages/runtime/metadata.js';
import { ObjectSets, type SetExpression } from '../../packages/runtime/object-sets.js';
import { Objects, querySchema } from '../../packages/runtime/objects.js';

const binary = process.env.EIGOS_KERNEL_BIN;

test('bounded traversals, intersections and directional differences match the reference for an installed Ontology', {skip: !binary}, async t => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname,'127.0.0.1');
  assert.equal(new URL(url).password,'synthetic-only');
  const db = new Database(url,'eigos_kernel_'+randomUUID().replaceAll('-',''));
  let kernel: KernelClient | undefined;
  try {
    await db.initialize();
    const installation = await loadInstallation(resolve('tests/fixtures/installed-ontology/installation.json'));
    const document = structuredClone(installation.model.document);
    document.linkTypes.push({apiName:'TestRecordChildren',description:'Synthetic hierarchy',
      from:{type:'TestRecord',name:'children',cardinality:'many'},to:{type:'TestRecord',name:'parents',cardinality:'many'}});
    document.objectTypes.push({apiName:'GuardedValue',displayName:'Guarded value',description:'Synthetic query target',
      primaryKey:'id',titleProperty:'id',interfaces:{},properties:{
        id:{description:'ID',required:true,schema:{type:'string'}},
        sortKey:{description:'Optional numeric sort key',required:false,schema:{type:['integer','null']}},
        textKey:{description:'Optional string sort key',required:false,schema:{type:'string'}},
        detail:{description:'Classified detail',required:true,schema:{type:'string'},classification:{sensitivity:'CONFIDENTIAL',compartments:['FIXTURE']}},
      }});
    document.objectTypes.push({
      apiName:'ReadReceiptProbe',displayName:'Read receipt probe',description:'Synthetic linked value consumer',
      primaryKey:'id',titleProperty:'id',interfaces:{},properties:{
        id:{description:'ID',required:true,schema:{type:'string'}},
        linkedScore:{description:'Linked score',required:false,schema:{type:'integer'},derived:{
          op:'add',left:{op:'linked',path:[{link:'values'}],property:'sortKey',aggregate:'sum'},right:{op:'literal',value:1},
        }},
      },
    });
    document.linkTypes.push({apiName:'ProbeValues',description:'Values used to compute a probe score',
      from:{type:'ReadReceiptProbe',name:'values',cardinality:'many'},to:{type:'GuardedValue',name:'probes',cardinality:'many'}});
    const bindings = installation.assemble(db);
    const metadata = new Metadata(db,document.id);
    await setGrants(db,'publisher',[{resource:document.id,permission:'manage_definition'}]);
    const model = await metadata.publish(document,bindings,await Access.load(db,{owner:'publisher',scopes:[]}));
    const principal = {owner:'test-owner',scopes:['ontology:read','ontology:write']};
    await setGrants(db,principal.owner,businessGrants(model));
    const access = await Access.load(db,principal), graph = new Objects(db,model,access);
    const ref = (id:string) => ({type:'TestRecord',id});
    for (const id of ['root','a','b','c']) await graph.create(ref(id),{id,name:id,state:'open'});
    for (const id of ['a','b','c']) await graph.link({type:'TestRecordChildren',from:ref('root'),to:ref(id)});
    for (const id of ['one','two']) await graph.create({type:'GuardedValue',id},{id,detail:'record '+id,...(id==='two'?{sortKey:8}:{})});
    const probe = (id:string) => ({type:'ReadReceiptProbe',id});
    for (const id of ['unlinked','missingValue','populated']) await graph.create(probe(id),{id});
    await graph.link({type:'ProbeValues',from:probe('missingValue'),to:{type:'GuardedValue',id:'one'}});
    await graph.link({type:'ProbeValues',from:probe('populated'),to:{type:'GuardedValue',id:'two'}});
    kernel = await KernelClient.start(binary!);
    await kernel.load(db,model,url);
    const sets = new ObjectSets(db,10000,{mode:'off',registry:{kernelFor:async()=>undefined}});
    const narrow: SetExpression = {op:'refs',objects:[ref('root')]};
    const broad: SetExpression = {op:'query',query:{type:'TestRecord'}};
    const path = [{link:'children'},{link:'parents'}];
    const plans: SetExpression[] = [
      {op:'intersection',sets:[broad,narrow]}, {op:'intersection',sets:[narrow,broad]},
      {op:'difference',left:broad,right:narrow}, {op:'difference',left:narrow,right:broad},
      {op:'traverse',set:narrow,path,frontierLimit:3},
    ];
    for (const set of plans) {
      const input={set,limit:100};
      const reference=await sets.evaluate(access,model,input);
      const result=await evaluateWithKernel(kernel,model,access,graph,input);
      assert(result);
      assert.equal(result.total,reference.total);
      assert.deepEqual(result.items.map(item=>item.ref),reference.items.map(item=>item.ref));
    }
    for (const sensitivity of ['INTERNAL','CONFIDENTIAL'] as const) {
      const clearance={sensitivity,compartments:['FIXTURE']};
      const query=querySchema.parse({type:'GuardedValue',where:{id:'one'},orderBy:[{property:'id'}],limit:1});
      const observed=await Access.load(db,principal);
      const response=await observed.measureEgress(async ()=>
        (await queryWithKernel(kernel!,model,observed,new Objects(db,model,observed),{query,offset:0}))?.items,clearance);
      const reference=await Access.load(db,principal);
      const expected=await reference.measureEgress(async ()=>(await new Objects(db,model,reference).query(query)).items,clearance);
      assert.deepEqual(response.result,expected.result);
      assert.deepEqual(response.classification,expected.classification);
    }
    const all=querySchema.parse({type:'GuardedValue',orderBy:[{property:'id'}],limit:1});
    for (const sensitivity of ['INTERNAL','CONFIDENTIAL'] as const) {
      const clearance={sensitivity,compartments:['FIXTURE']};
      const observed=await Access.load(db,principal);
      const response=await observed.measureEgress(async ()=>
        queryWithKernel(kernel!,model,observed,new Objects(db,model,observed),{query:all,offset:0}),clearance);
      const reference=await Access.load(db,principal);
      const expected=await reference.measureEgress(async ()=>(await new Objects(db,model,reference).query(all)).items,clearance);
      assert(response.result,'protocol v3 serves partial pages of classified types directly');
      assert.equal(response.result.total,2);
      assert.deepEqual(response.result.items,expected.result);
      assert.deepEqual(response.classification,expected.classification);
    }
    const protectedFields = ['sortKey','textKey'].map(field => `${model.document.id}/property/GuardedValue/${field}`);
    const baseGrants = businessGrants(model).filter(g=>!protectedFields.includes(g.resource));
    await db.query(`INSERT INTO ${db.schema}.property_security(ontology,type,property)
      VALUES($1,'GuardedValue','sortKey'),($1,'GuardedValue','textKey')`, [model.document.id]);
    for (const id of ['absent','one']) for (const field of ['sortKey','textKey']) {
      await setGrants(db,principal.owner,[...baseGrants,...protectedFields.map(resource=>({resource,permission:'view_property' as const}))]);
      const observed = await Access.load(db,principal), reference = await Access.load(db,principal);
      const query = querySchema.parse({type:'GuardedValue',where:{id},orderBy:[{property:field}],limit:1});
      const actual = await queryWithKernel(kernel,model,observed,new Objects(db,model,observed),{query,offset:0});
      assert(actual);
      const expected = await new Objects(db,model,reference).query(query);
      assert.deepEqual(actual.items,expected.items);
      const actualProof = observed.dataRequirements(), expectedProof = reference.dataRequirements();
      await setGrants(db,principal.owner,baseGrants);
      const revoked = await Access.load(db,principal);
      const allowed = await revoked.canReturn(expectedProof);
      if (field === 'sortKey') assert.equal(allowed,false,'the stored numeric order key was read even for a missing row or value');
      assert.equal(await revoked.canReturn(actualProof),allowed);
    }
    await t.test('linked aggregates record exactly the optional target field reads made by the reference', async () => {
      // The stored value may be absent, explicitly null, or populated. An empty link path also yields null.
      const sortKey = protectedFields[0]!;
      await setGrants(db,principal.owner,[...baseGrants,{resource:sortKey,permission:'view_property'}]);
      await graph.create({type:'GuardedValue',id:'null-target'}, {id:'null-target',detail:'explicit null',sortKey:null});
      await graph.create(probe('explicitNull'),{id:'explicitNull'});
      await graph.link({type:'ProbeValues',from:probe('explicitNull'),to:{type:'GuardedValue',id:'null-target'}});
      for (const id of ['unlinked','missingValue','explicitNull','populated']) {
        const input = {set:{op:'refs' as const, objects:[probe(id)]}, limit:1};
        const observed = await Access.load(db,principal), reference = await Access.load(db,principal);
        const expected = await sets.evaluate(reference,model,input);
        const actual = await evaluateWithKernel(kernel!,model,observed,new Objects(db,model,observed),input);
        assert(actual);
        assert.deepEqual(actual.items,expected.items);
        assert.equal(actual.items[0]!.properties.linkedScore,id==='populated'?9:null);
        const readSortKey = (a:Access) => a.dataRequirements().some(req => req.permission==='view_property' && req.resource===sortKey);
        assert.equal(readSortKey(reference),id==='explicitNull' || id==='populated');
        assert.equal(readSortKey(observed),readSortKey(reference),id+' linked field dependency');
      }
    });
    const overflow = {set:{op:'traverse' as const,set:narrow,path,frontierLimit:2},limit:1};
    await assert.rejects(sets.evaluate(access,model,overflow),/frontier limit/);
    assert.equal(await evaluateWithKernel(kernel,model,access,graph,overflow),undefined);
  } finally {
    try { await kernel?.stop(); }
    finally { await db.query('DROP SCHEMA IF EXISTS '+db.schema+' CASCADE'); await db.close(); }
  }
});
