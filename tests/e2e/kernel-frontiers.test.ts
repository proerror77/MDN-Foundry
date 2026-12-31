import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { resolve } from 'node:path';
import { describe, test, type TestContext } from 'node:test';
import { setImmediate as nextTurn, setTimeout as delay } from 'node:timers/promises';
import { internalClassification, type Classification } from '../../packages/ontology/classification.js';
import type { DerivedExpression } from '../../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../../packages/runtime/access.js';
import { Database } from '../../packages/runtime/database.js';
import { initializeDatabase } from '../../packages/runtime/schema.js';
import { loadInstallation } from '../../packages/runtime/installation.js';
import { aggregateWithKernel, evaluateWithKernel, KernelClient, queryWithKernel } from '../../packages/runtime/kernel/client.js';
import { storedPushdown } from '../../packages/runtime/kernel/plan.js';
import { kernelMode } from '../../packages/runtime/kernel/registry.js';
import { compareWithKernel, kernelCursor } from '../../packages/runtime/kernel/routing.js';
import { Metadata } from '../../packages/runtime/metadata.js';
import { ObjectSets, type SetExpression } from '../../packages/runtime/object-sets.js';
import { Objects, querySchema } from '../../packages/runtime/objects.js';
import { fixture, principal } from '../platform-fixture.js';

const binary = process.env.EIGOS_KERNEL_BIN;

test('bounded traversals, intersections and directional differences match the reference for an installed Ontology', {skip: !binary}, async t => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname,'127.0.0.1');
  assert.equal(new URL(url).password,'synthetic-only');
  const db = new Database(url,'eigos_kernel_'+randomUUID().replaceAll('-',''));
  let kernel: KernelClient | undefined;
  try {
    await initializeDatabase(db);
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
    // A nullable sum and a filtered count need separate probes: a fallback for one
    // expression would otherwise hide a spurious read made by the other.
    const sum: DerivedExpression = {op:'linked',path:[{link:'values'}],property:'sortKey',aggregate:'sum'};
    const count: DerivedExpression = {op:'linked',path:[{link:'values'}],aggregate:'count',where:{sortKey:8}};
    const targets = [['unlinked',null],['missingValue','one'],['explicitNull','null-target'],['populated','two']] as const;
    const probes: {type:string; expression:DerivedExpression; results:number[]|boolean[]}[] = [
      {type:'EqualProbe',expression:{op:'compare',comparator:'eq',left:sum,right:{op:'literal',value:8}}, results:[false,false,false,true]},
      {type:'UnequalProbe',expression:{op:'compare',comparator:'ne',left:{op:'literal',value:8},right:sum}, results:[true,true,true,false]},
      {type:'CountProbe',expression:{op:'add',left:count,right:{op:'literal',value:1}}, results:[1,1,1,2]},
      {type:'DirectCountProbe',expression:count,results:[0,0,0,1]},
      {type:'NullFilterProbe',expression:{...count,where:{sortKey:null}},results:[0,1,1,0]},
      {type:'EitherProbe',expression:{...count,where:{op:'any',predicates:[
        {op:'eq',field:'id',value:'one'},{op:'eq',field:'sortKey',value:8},
      ]}},results:[0,1,0,1]},
      {type:'AliasProbe',expression:{op:'add',left:{op:'property',property:'matches'},right:{op:'property',property:'matches'}},results:[0,0,0,2]},
      {type:'CoalescedProbe',expression:{op:'coalesce',value:{op:'property',property:'score'},fallback:{op:'literal',value:3}},results:[3,3,3,8]},
    ];
    for (const {type,expression,results} of probes) {
      document.objectTypes.push({
        apiName:type,displayName:type,description:'Nested linked read probe',
        primaryKey:'id',titleProperty:'id',interfaces:{},properties:{
          id:{description:'ID',required:true,schema:{type:'string'}},
          ...(type==='AliasProbe'?{matches:{description:'Source count',required:false,schema:{type:'integer'},derived:count}}:{}),
          ...(type==='CoalescedProbe'?{score:{description:'Source sum',required:false,schema:{type:'integer'},derived:sum}}:{}),
          result:{description:'Result',required:false,schema:{type:typeof results[0]==='boolean'?'boolean':'integer'},derived:expression},
        },
      });
      document.linkTypes.push({apiName:type+'Values',description:'Probe values',
        from:{type,name:'values',cardinality:'many'},to:{type:'GuardedValue',name:'for'+type,cardinality:'many'}});
    }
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
    for (const {type} of probes) for (const [id,target] of targets) {
      await graph.create({type,id},{id});
      if (target) await graph.link({type:type+'Values',from:{type,id},to:{type:'GuardedValue',id:target}});
    }
    await kernel.load(db,model,url);
    for (const {type,results} of probes) await t.test(type+' matches reference values and target-field receipts', async t => {
      const sortKey = protectedFields[0]!;
      await setGrants(db,principal.owner,[...baseGrants,{resource:sortKey,permission:'view_property'}]);
      const receipts = [];
      for (const [index,[id]] of targets.entries()) {
        const input = {set:{op:'refs' as const,objects:[{type,id}]},limit:1};
        const observed = await Access.load(db,principal), reference = await Access.load(db,principal);
        const expected = await sets.evaluate(reference,model,input);
        const reader = new Objects(db,model,observed);
        const readback = t.mock.method(reader,'readBatch');
        const actual = await evaluateWithKernel(kernel!,model,observed,reader,input);
        assert(actual);
        assert.deepEqual(actual.items,expected.items);
        assert.equal(actual.items[0]!.properties.result,results[index]);
        receipts.push({observed:observed.dataRequirements(),reference:reference.dataRequirements()});
        const readSortKey = (a:Access) => a.dataRequirements().some(req => req.permission==='view_property' && req.resource===sortKey);
        assert.equal(readSortKey(reference),id==='explicitNull'||id==='populated');
        assert.equal(readSortKey(observed),readSortKey(reference),id+' linked field dependency');
        if (type==='DirectCountProbe' && id==='populated') assert.equal(readback.mock.callCount(),0,'a positive direct count can still hydrate inline');
      }
      await setGrants(db,principal.owner,baseGrants);
      const revoked = await Access.load(db,principal);
      for (const receipt of receipts) assert.equal(await revoked.canReturn(receipt.observed),await revoked.canReturn(receipt.reference));
    });
    await setGrants(db,principal.owner,[...baseGrants,{resource:protectedFields[0]!,permission:'view_property'}]);
    const overflow = {set:{op:'traverse' as const,set:narrow,path,frontierLimit:2},limit:1};
    await assert.rejects(sets.evaluate(access,model,overflow),/frontier limit/);
    assert.equal(await evaluateWithKernel(kernel,model,access,graph,overflow),undefined);
  } finally {
    try { await kernel?.stop(); }
    finally { await db.query('DROP SCHEMA IF EXISTS '+db.schema+' CASCADE'); await db.close(); }
  }
});

test('Object Set page limits count visible members and each selected frontier', {skip: !binary}, async t => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const db = new Database(url, 'eigos_kernel_scale_' + randomUUID().replaceAll('-', ''));
  let kernel: KernelClient | undefined;
  try {
    await initializeDatabase(db);
    const installation = await loadInstallation(resolve('tests/fixtures/installed-ontology/installation.json'));
    const document = structuredClone(installation.model.document);
    document.linkTypes.push({apiName: 'TestRecordChildren', description: 'Synthetic hierarchy',
      from: {type: 'TestRecord', name: 'children', cardinality: 'many'},
      to: {type: 'TestRecord', name: 'parents', cardinality: 'many'}});
    const candidateType = structuredClone(document.objectTypes.find(type => type.apiName === 'TestRecord')!);
    candidateType.apiName = 'CandidateRecord';
    candidateType.properties = {...candidateType.properties,
      ordinal: {description: 'Stored ordinal', required: true, schema: {type: 'integer'}},
      derivedOrdinal: {description: 'Derived ordinal', required: false, schema: {type: 'integer'},
        derived: {op: 'add', left: {op: 'property', property: 'ordinal'}, right: {op: 'literal', value: 0}}},
    };
    document.objectTypes.push(candidateType);
    const orgType = structuredClone(document.objectTypes.find(type => type.apiName === 'TestRecord')!);
    orgType.apiName = 'OrgRecord';
    orgType.displayName = 'Organization record';
    orgType.scope = 'organization';
    document.objectTypes.push(orgType);
    document.linkTypes.push({apiName: 'TestRecordOrgChildren', description: 'Synthetic organization-scoped child link',
      from: {type: 'TestRecord', name: 'orgChildren', cardinality: 'many'},
      to: {type: 'OrgRecord', name: 'testParents', cardinality: 'many'}});
    const metadata = new Metadata(db, document.id);
    await setGrants(db, 'publisher', [{resource: document.id, permission: 'manage_definition'}]);
    const model = await metadata.publish(document, installation.assemble(db), await Access.load(db, {owner: 'publisher', scopes: []}));
    const principal = {owner: 'scale-owner', scopes: ['ontology:read', 'ontology:write']};
    await setGrants(db, principal.owner, businessGrants(model));
    const access = await Access.load(db, principal), graph = new Objects(db, model, access);
    const ref = (id: string) => ({type: 'TestRecord', id});
    for (const id of ['root', 'restricted-root']) await graph.create(ref(id), {id, name: id, state: 'open'});
    // Bulk-load synthetic projection rows and edges before the kernel takes its initial snapshot.
    await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
      SELECT $1,fixture.owner,'TestRecord',fixture.id,
        jsonb_build_object('id',fixture.id,'name',fixture.name,'state',fixture.state)
      FROM (
        SELECT $2::text AS owner, 'visible-'||lpad(i::text,5,'0') AS id, 'visible' AS name, 'open' AS state
        FROM generate_series(1,10001) i
        UNION ALL
        SELECT $2, 'restricted-'||lpad(i::text,5,'0'), 'restricted', CASE WHEN i=10001 THEN 'open' ELSE 'closed' END
        FROM generate_series(1,10001) i
        UNION ALL
        SELECT 'other-tenant', 'foreign-'||lpad(i::text,5,'0'), 'restricted', 'open'
        FROM generate_series(1,10001) i
      ) fixture`, [model.projection, principal.owner]);
    await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
      SELECT $1,$2,'TestRecordChildren','TestRecord',
        CASE WHEN o.properties->>'name'='visible' THEN 'root' ELSE 'restricted-root' END,
        'TestRecord',o.id,false,false
      FROM ${db.schema}.objects o WHERE o.projection=$1 AND o.owner=$2 AND o.type='TestRecord'
        AND o.properties->>'name' IN ('visible','restricted')`, [model.projection, principal.owner]);
    await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
      SELECT $1,$2,'CandidateRecord',i::text,jsonb_build_object('id',i::text,'name','candidate',
        'state',CASE WHEN i=1 THEN 'open' ELSE 'closed' END,'ordinal',i)
      FROM generate_series(1,10001) i`, [model.projection, principal.owner]);
    await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
      VALUES($1,'org:other','OrgRecord','org-1',jsonb_build_object('id','org-1','name','org-child','state','open'))`,
      [model.projection]);
    await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,to_scope)
      VALUES($1,$2,'TestRecordOrgChildren','TestRecord','visible-00001','OrgRecord','org-1',false,false,'org:other')`,
      [model.projection, principal.owner]);
    await db.query(`ANALYZE ${db.schema}.objects, ${db.schema}.links`);
    kernel = await KernelClient.start(binary!);
    await kernel.load(db, model, url);
    const reference = new ObjectSets(db, 10_000, {mode: 'off', registry: {kernelFor: async () => undefined}});
    const routed = new ObjectSets(db, 10_000, {mode: 'route', registry: {kernelFor: async () => kernel}});
    const unavailable = new ObjectSets(db, 10_000, {mode: 'route', registry: {kernelFor: async () => undefined}});
    const page = async (sets: ObjectSets, set: SetExpression, cursor?: string) =>
      sets.evaluate(await Access.load(db, principal), model, {set, view: 'TestRecord', limit: 2, cursor});
    const fullScan: SetExpression = {op: 'query', query: {type: 'TestRecord', where: {name: 'visible'}}};
    const scan = (size: number): SetExpression => ({op: 'query', query: {type: 'TestRecord', where: {name: 'visible'},
      filter: {op: 'lte', property: 'id', value: 'visible-' + String(size).padStart(5, '0')}}});
    const walk = (id: string, path: string[], frontierLimit?: number): SetExpression => ({
      op: 'traverse', set: {op: 'refs', objects: [ref(id)]}, path: path.map(link => ({link})), frontierLimit,
    });
    const candidates: SetExpression = {op: 'query', query: {type: 'CandidateRecord', where: {derivedOrdinal: 1}}};
    const kernelDeclines = async (set: SetExpression) => {
      const reader = await Access.load(db, principal);
      const before = (await kernel!.health()).fallbacks!;
      assert.equal(await evaluateWithKernel(kernel!, model, reader, new Objects(db, model, reader), {set, limit: 2}), undefined);
      assert.equal((await kernel!.health()).fallbacks, before + 1, 'Rust declined before returning a page');
    };
    const normalized = ({items, total}: Pick<Awaited<ReturnType<typeof page>>, 'items' | 'total'>) => ({items, total});
    const limitError = (message: RegExp, limit: number) => ({
      code: 'LIMIT_EXCEEDED', retryable: false, message, details: {limit},
    });

    for (const size of [9999, 10000]) await t.test(`scan of ${size} members returns equivalent pages and stable continuations`, async () => {
      const set = scan(size);
      const expected = await page(reference, set);
      const actual = await page(routed, set);
      assert.equal(expected.total, size);
      assert.deepEqual(normalized(actual), normalized(expected));
      assert(actual.cursor && kernelCursor(actual.cursor), 'first page came from the Rust kernel');
      assert(expected.cursor && !kernelCursor(expected.cursor), 'first page came from the PostgreSQL reference');
      const next = await page(routed, set, actual.cursor);
      const expectedNext = await page(reference, set, expected.cursor);
      assert(next.cursor && kernelCursor(next.cursor), 'continuation stayed on the kernel');
      assert.deepEqual(normalized(next), normalized(expectedNext));
      assert.deepEqual(next.items.map(item => item.ref.id), ['visible-00003', 'visible-00004']);
      assert.deepEqual(await page(routed, set, expected.cursor), expectedNext);
      await assert.rejects(page(unavailable, set, actual.cursor), {code: 'INVALID_INPUT', message: /cursor expired/});
    });

    await t.test('10,001 complete scan members fail even on a two-item page', async () => {
      const error = limitError(/complete evaluation limit/, 10_000);
      await assert.rejects(page(reference, fullScan), error);
      await assert.rejects(page(unavailable, fullScan), error);
      await assert.rejects(page(routed, fullScan), error);
      await kernelDeclines(fullScan);
    });

    await t.test('an oversized intermediate result fails before a later reduction', async () => {
      const complete = limitError(/complete evaluation limit/, 10_000);
      const frontier = limitError(/selected frontier limit/, 10_000);
      for (const sets of [reference, routed]) {
        await assert.rejects(page(sets, walk('root', ['children', 'parents'], 10_000)), frontier);
        await assert.rejects(page(sets, walk('root', ['children', 'parents'])), complete);
        await assert.rejects(page(sets, {op: 'intersection', sets: [fullScan, {op: 'refs', objects: [ref('visible-00001')]}]}), complete);
      }
      await kernelDeclines(walk('root', ['children', 'parents']));
    });

    await t.test('the authorized pre-filter candidates have their own limit', async () => {
      const error = limitError(/complete candidate objects/, 10_000);
      await assert.rejects(reference.evaluate(await Access.load(db, principal), model, {set: candidates}), error);
      await assert.rejects(routed.evaluate(await Access.load(db, principal), model, {set: candidates}), error);
      await kernelDeclines(candidates);
    });

    await t.test('stored reductions preserve their full input and bound groups separately', async () => {
      const storedWalk: SetExpression = {op: 'traverse', set: {op: 'query', query: {type: 'TestRecord', where: {id: 'root'}}},
        path: [{link: 'children'}, {link: 'parents'}]};
      const aggregate = async (sets: ObjectSets, groupBy: string[]) => sets.aggregate(await Access.load(db, principal), model,
        {set: fullScan, groupBy, metrics: {members: {op: 'count'}}});
      const reduced = await page(reference, storedWalk);
      assert.deepEqual(reduced.items.map(item => item.ref.id), ['root']);
      assert.equal(reduced.total, 1);
      const before = await kernel!.health();
      assert.deepEqual(await page(routed, storedWalk), reduced);
      const result = {count: 10_001, items: [{group: {name: 'visible'}, metrics: {members: 10_001}}]};
      assert.deepEqual(await aggregate(reference, ['name']), result);
      assert.deepEqual(await aggregate(routed, ['name']), result);
      const after = await kernel!.health();
      assert.equal(after.queries, before.queries! + 2);
      assert.equal(after.fallbacks, before.fallbacks);
      const error = limitError(/aggregate group limit/, 10_000);
      await assert.rejects(aggregate(reference, ['id']), error);
      await assert.rejects(aggregate(routed, ['id']), error);
      assert.equal((await kernel!.health()).fallbacks, after.fallbacks! + 1);
    });

    await t.test('empty organization hop scope preserves seed and intermediate limits for evaluate and aggregate', async () => {
      const complete = limitError(/complete evaluation limit/, 10_000);
      const overLimitSingleHop: SetExpression = {op: 'traverse', set: fullScan, path: [{link: 'orgChildren'}]};
      const overLimitMultiHop: SetExpression = {
        op: 'traverse',
        set: {op: 'query', query: {type: 'TestRecord', where: {id: 'root'}}},
        path: [{link: 'children'}, {link: 'orgChildren'}],
      };
      const underLimitSingleHop = (size: number): SetExpression => ({
        op: 'traverse',
        set: scan(size),
        path: [{link: 'orgChildren'}],
      });
      const evalOrg = async (sets: ObjectSets, set: SetExpression) =>
        sets.evaluate(await Access.load(db, principal), model, {set, view: 'OrgRecord', limit: 2});
      const aggOrg = async (sets: ObjectSets, set: SetExpression, groupBy: string[] = []) =>
        sets.aggregate(await Access.load(db, principal), model, {
          set,
          groupBy,
          metrics: {members: {op: 'count'}},
        });

      const readerForPlan = await Access.load(db, principal);
      assert.equal(storedPushdown(model, readerForPlan, overLimitSingleHop, undefined, readerForPlan.readableScopes), undefined);
      assert.equal(storedPushdown(model, readerForPlan, overLimitMultiHop,
        {groupBy: [], metrics: {members: {op: 'count'}}}, readerForPlan.readableScopes), undefined);

      // Over-limit single-hop (10,001 visible seeds) & multi-hop (1 -> 10,001 -> empty org hop)
      // must fail closed with 409 LIMIT_EXCEEDED for both evaluate_set and aggregate_set.
      for (const set of [overLimitSingleHop, overLimitMultiHop]) {
        for (const sets of [reference, unavailable, routed]) {
          await assert.rejects(evalOrg(sets, set), complete);
          await assert.rejects(aggOrg(sets, set, []), complete);
          await assert.rejects(aggOrg(sets, set, ['name']), complete);
        }
        await kernelDeclines(set);
        const aggReader = await Access.load(db, principal);
        const before = (await kernel!.health()).fallbacks!;
        assert.equal(
          await aggregateWithKernel(kernel!, model, aggReader, new Objects(db, model, aggReader),
            {set, groupBy: [], metrics: {members: {op: 'count'}}}),
          undefined,
        );
        assert.equal((await kernel!.health()).fallbacks, before + 1, 'Rust declined aggregate before returning 0');
      }

      // Under-limit control (<= 10,000 visible seeds with empty caller org membership) returns 200 empty 0 cleanly.
      for (const size of [5, 10_000]) {
        const set = underLimitSingleHop(size);
        const expectedPage = await evalOrg(reference, set);
        assert.deepEqual(expectedPage, {items: [], total: 0, cursor: undefined});
        const expectedAgg = await aggOrg(reference, set, []);
        assert.deepEqual(expectedAgg, {count: 0, items: [{group: {}, metrics: {members: 0}}]});
        const expectedGroupedAgg = await aggOrg(reference, set, ['name']);
        assert.deepEqual(expectedGroupedAgg, {count: 0, items: []});

        const before = await kernel!.health();
        assert.deepEqual(await evalOrg(routed, set), expectedPage);
        assert.deepEqual(await aggOrg(routed, set, []), expectedAgg);
        assert.deepEqual(await aggOrg(routed, set, ['name']), expectedGroupedAgg);
        const after = await kernel!.health();
        assert.equal(after.queries, before.queries! + 3);
        assert.equal(after.fallbacks, before.fallbacks);
      }
    });

    await t.test('tenant and row filters precede any visible member or frontier limit', async () => {
      await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy)
        VALUES($1,'TestRecord',$2),($1,'CandidateRecord',$2)`,
        [document.id, {read: {all: [], any: [{op: 'equals', property: 'state', value: 'open'}]}, properties: {}}]);
      for (const set of [
        {op: 'query', query: {type: 'TestRecord', where: {name: 'restricted'}}} as const,
        walk('restricted-root', ['children'], 1),
      ]) {
        const expected = await page(reference, set);
        const actual = await page(routed, set);
        assert.deepEqual(actual, expected);
        assert.equal(actual.total, 1);
        assert.deepEqual(actual.items.map(item => item.ref.id), ['restricted-10001']);
        assert.equal(actual.cursor, undefined);
        const reader = await Access.load(db, principal);
        assert(await evaluateWithKernel(kernel!, model, reader, new Objects(db, model, reader), {set, view: 'TestRecord', limit: 2}),
          'Rust answered without PostgreSQL fallback');
      }
      const reader = await Access.load(db, principal);
      const input = {set: candidates, limit: 2};
      const actual = await evaluateWithKernel(kernel!, model, reader, new Objects(db, model, reader), input);
      assert(actual, 'Rust answered the derived filter after row authorization');
      assert.deepEqual(normalized(actual), normalized(await reference.evaluate(await Access.load(db, principal), model, input)));
      assert.equal(actual.total, 1);
    });
  } finally {
    try { await kernel?.stop(); }
    finally { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); await db.close(); }
  }
});

describe('Sampling routed kernel reads', () => {
  const secret = 'synthetic-private-filter';
  const type = 'TestRecord';
  const set = { op: 'query', query: { type, where: { name: secret } } };
  const setting = 'FOUNDRY_KERNEL_ROUTE_SAMPLE';

  function sampling(t: TestContext, rate?: string) {
    const keys = [setting, 'MDN_' + setting, 'EIGOS_KERNEL_ROUTE_SAMPLE',
      'FOUNDRY_KERNEL_SHADOW_STRICT', 'MDN_FOUNDRY_KERNEL_SHADOW_STRICT', 'EIGOS_KERNEL_SHADOW_STRICT'];
    const saved = keys.map(key => process.env[key]);
    for (const key of keys) delete process.env[key];
    if (rate !== undefined) process.env[setting] = rate;
    t.after(() => keys.forEach((key, i) => {
      if (saved[i] === undefined) delete process.env[key];
      else process.env[key] = saved[i];
    }));
    const events: { operation: string; outcome: string; mismatch?: string; inputDigest: string; release: string }[] = [];
    t.mock.method(console, 'info', (line: string) => {
      if (line.includes('"event":"kernel_route_sample"')) events.push(JSON.parse(line));
    });
    return { events, async next() {
      const deadline = Date.now() + 4000;
      while (!events.length && Date.now() < deadline) await delay(10);
      assert.ok(events.length, 'expected a sampled comparison');
      return events.shift()!;
    } };
  }

  test('route sampling validates both setting names during kernel configuration', t => {
    sampling(t);
    process.env.EIGOS_KERNEL_ROUTE_SAMPLE = '1.1';
    assert.throws(kernelMode, /KERNEL_ROUTE_SAMPLE/);
    process.env[setting] = '0.25';
    assert.doesNotThrow(kernelMode);
    for (const bad of ['-0.1', 'NaN', '', 'Infinity', '1.001', '0.1x']) {
      process.env[setting] = bad;
      assert.throws(kernelMode, /KERNEL_ROUTE_SAMPLE/);
    }
  });

  async function standIn(t: TestContext, mode: 'route' | 'shadow' = 'route') {
    const f = await fixture();
    t.after(f.close);
    let comparisons = 0, reloads = 0;
    let onCompare: (() => Promise<void>) | undefined;
    const kernel = {
      supports: async () => true, supportsHydrate: async () => true,
      page: async () => ({ total: 2, membership: 'page', types: [type], reads: [], refs: [{type, id: 'a'}],
        hydrated: [{type, id: 'a', revision: 1, properties: {id: 'a', name: secret}}] }),
    } as unknown as KernelClient;
    const sets = new ObjectSets(f.db, 10000, { mode, registry: {
      async kernelFor(_db, _model, wait) {
        if (wait === true) { comparisons++; await onCompare?.(); }
        return kernel;
      },
      async reload() { reloads++; },
    } });
    return { ...f, counts: () => ({comparisons, reloads}), onCompare: (run?: () => Promise<void>) => { onCompare = run; },
      read: async (cursor?: string) => sets.evaluate(await Access.load(f.db, principal), f.model, {set, limit: 1, cursor}) };
  }

  test('route sampling is off by default and never samples cursor continuations', async t => {
    const { events } = sampling(t);
    const f = await standIn(t);
    const first = await f.read();
    assert.ok(first.cursor);
    await nextTurn();
    assert.equal(f.counts().comparisons, 0);
    process.env.EIGOS_KERNEL_ROUTE_SAMPLE = '1';
    await f.read(first.cursor);
    await nextTurn();
    assert.equal(f.counts().comparisons, 0);
    assert.deepEqual(events, []);
  });

  test('a sampled bad page is reported after the response, without input, reload or queued work', async t => {
    const { events, next } = sampling(t, '1');
    process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
    const f = await standIn(t);
    let release!: () => void;
    const gate = new Promise<void>(resolve => { release = resolve; });
    f.onCompare(() => gate);
    try {
      const page = await f.read();
      assert.equal(page.items[0]?.properties.name, secret);
      assert.equal(f.counts().comparisons, 0);
      await nextTurn();
      assert.equal(f.counts().comparisons, 1);
      await Promise.all([f.read(), f.read()]);
      await nextTurn();
      assert.equal(f.counts().comparisons, 1);
    } finally { release(); }
    const event = await next();
    assert.equal(event.operation, 'evaluate');
    assert.equal(event.outcome, 'mismatch');
    assert.equal(event.mismatch, 'result');
    assert.equal(event.release, f.model.release);
    assert.match(event.inputDigest, /^[a-f0-9]{64}$/);
    assert.ok(!JSON.stringify(event).includes(secret));
    await nextTurn();
    assert.deepEqual(f.counts(), { comparisons: 1, reloads: 0 });
    assert.deepEqual(events, []);
  });

  test('comparison failures stay out of the response and release the sample slot', async t => {
    const { next } = sampling(t, '1');
    const f = await standIn(t);
    f.onCompare(async () => { throw new Error(secret); });
    assert.equal((await f.read()).total, 2);
    const aborted = await next();
    assert.equal(aborted.outcome, 'aborted');
    assert.ok(!JSON.stringify(aborted).includes(secret));
    f.onCompare();
    await f.read();
    assert.equal((await next()).outcome, 'mismatch');
  });

  test('strict shadow still reloads and rejects a persistent mismatch', async t => {
    const { events } = sampling(t, '1');
    process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
    const f = await standIn(t, 'shadow');
    await assert.rejects(f.read(), /shadow mismatch/);
    assert.equal(f.counts().reloads, 1);
    assert.deepEqual(events, []);
  });

  test('a missing row dependency is reported even if the first page matches', async t => {
    const { next } = sampling(t);
    process.env.EIGOS_KERNEL_ROUTE_SAMPLE = '1';
    const f = await standIn(t);
    const graph = new Objects(f.db, f.model, f.access);
    for (const id of ['a','b']) await graph.create({type, id}, {id, name: secret});
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES($1,$2,$3)`,
      [f.model.document.id, type, { read: { all: [], any: [{ op: 'equals', property: 'name', value: secret }] }, properties: {} }]);
    assert.equal((await f.read()).total, 2);
    assert.equal((await next()).mismatch, 'row dependencies');
  });

  const confidential: Classification = { sensitivity: 'CONFIDENTIAL', compartments: [] };
  const restricted: Classification = { sensitivity: 'RESTRICTED', compartments: [] };
  const registry = { kernelFor: async () => ({} as KernelClient) };

  async function requestLabel(db: Database, run: () => Promise<void>) {
    let label: Classification | undefined;
    await Access.measureRequest(db, principal, run, value => { label = value; });
    return label;
  }

  for (const mode of ['route', 'shadow', 'strict shadow'] as const) {
    for (const read of ['higher', 'unmeasured'] as const) {
      test(`${mode} comparison leaves the open request label unchanged after a read (${read})`, { timeout: 10000 }, async t => {
        const { next } = sampling(t, '1');
        if (mode === 'strict shadow') process.env.FOUNDRY_KERNEL_SHADOW_STRICT = 'true';
        const f = await fixture();
        t.after(f.close);
        let finish!: () => void;
        const replayed = new Promise<void>(resolve => { finish = resolve; });
        const replay = async (fork: Access) => {
          if (read === 'higher') fork.useModelData(restricted);
          else Access.unmeasuredRead();
          return 1;
        };
        const label = await requestLabel(f.db, async () => {
          f.access.useModelData(confidential);
          await compareWithKernel(f.db, { mode: mode === 'route' ? 'route' : 'shadow', registry }, f.access, f.model,
            'query', {}, replay, async (_, fork) => {
              const result = await replay(fork);
              finish();
              // A declined background shadow needs no more database work after this read.
              return mode === 'shadow' ? undefined : result;
            });
          if (mode === 'route') assert.equal((await next()).outcome, 'compared');
          await replayed;
        });
        assert.deepEqual(label, confidential);
      });
    }
  }

  test('both replay forks keep the owner, client cap and active model limit', async t => {
    const { next } = sampling(t, '1');
    const f = await fixture();
    const db = new Database(process.env.EIGOS_TEST_DATABASE_URL!, f.schema, undefined, undefined, true);
    t.after(async () => { await db.close(); await f.close(); });
    const client = { ...principal, clientId: 'sample-reader' };
    await f.db.query(`INSERT INTO ${f.schema}.client_clearances(client_id,clearance) VALUES($1,$2)`, [client.clientId, confidential]);
    assert.equal(db.readsAsOwner(client.owner), false);
    await db.withOwner(client.owner, () => Access.measureRequest(db, client, async () => {
      const access = await Access.load(db, client);
      const check = async (canReadConfidential: boolean) => {
        const observations: unknown[] = [];
        const inspect = async (fork: Access) => {
          observations.push([fork.actorOwner, fork.principal.clientId, db.readsAsOwner(client.owner),
            fork.canSeeModelData(confidential), fork.canSeeModelData(restricted)]);
          return 1;
        };
        await compareWithKernel(db, { mode: 'route', registry }, access, f.model, 'query', {}, inspect, (_, fork) => inspect(fork));
        assert.equal((await next()).outcome, 'compared');
        const expected = [client.owner, client.clientId, true, canReadConfidential, false];
        assert.deepEqual(observations, [expected, expected]);
      };
      await check(true);
      await access.measureEgress(() => check(false), internalClassification);
    }, label => assert.deepEqual(label, internalClassification)));
  });

  test('query, follow, evaluate and aggregate match PostgreSQL and keep their request labels with the native kernel', { skip: !binary }, async t => {
    const { next } = sampling(t, '1');
    const f = await fixture();
    t.after(f.close);
    const doc = structuredClone(f.model.document);
    doc.version = '2';
    doc.objectTypes[0]!.classification = confidential;
    doc.linkTypes.push({apiName: 'RecordChildren', description: 'Synthetic hierarchy',
      from: {type, name: 'children', cardinality: 'many'}, to: {type, name: 'parents', cardinality: 'many'}});
    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const graph = new Objects(f.db, model, await Access.load(f.db, principal));
    const ref = { type, id: 'a' };
    await graph.create(ref, {id: ref.id, name: secret});
    const kernel = await KernelClient.start(binary!);
    t.after(() => kernel.stop());
    await kernel.load(f.db, model, process.env.EIGOS_TEST_DATABASE_URL!);
    const registry = { kernelFor: async () => kernel };
    t.mock.method(Objects, 'kernels', () => ({mode: 'route', registry}));
    const sets = new ObjectSets(f.db, 10000, {mode: 'route', registry});
    const check = async (operation: string, run: () => Promise<unknown>) => {
      process.env[setting] = '0';
      const off = await requestLabel(f.db, async () => { await run(); });
      assert.deepEqual(off, confidential, operation);
      process.env[setting] = '1';
      const on = await requestLabel(f.db, async () => {
        await run();
        const event = await next();
        assert.equal(event.operation, operation);
        assert.equal(event.outcome, 'compared', JSON.stringify(event));
      });
      assert.deepEqual(on, off, operation);
    };
    await check('query', () => graph.query({type, orderBy: [{property: 'id'}], limit: 1}));
    await check('follow', () => graph.follow(ref, 'children'));
    await check('evaluate', async () => sets.evaluate(await Access.load(f.db, principal), model, {set, limit: 1}));
    await check('aggregate', async () => sets.aggregate(await Access.load(f.db, principal), model, {set, groupBy: [], metrics: {members: {op: 'count'}}}));
  });
});
