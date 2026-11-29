import assert from 'node:assert/strict';
import { test } from 'node:test';
import { ResourceReservations } from '../../packages/runtime/resource-reservations.js';
import { Scenarios } from '../../packages/runtime/scenarios.js';
import { ExternalOperations } from '../../packages/runtime/external-operations.js';
import { objectRefSchema } from '../../packages/ontology/schema.js';
import type { FunctionHandler } from '../../packages/runtime/functions.js';
import { Access,businessGrants,setGrants } from '../../packages/runtime/access.js';
import { Objects } from '../../packages/runtime/objects.js';
import { fixture, platformRuntime, principal } from '../platform-fixture.js';

test('two concurrent Actions cannot reserve the same resource and interval', async () => {
  const f = await fixture();
  try {
    const ledger = new ResourceReservations(f.db);
    const same = { resource: 'synthetic-shared-resource', allocation: 'activity',
      start: '2026-12-01T09:00:00Z', end: '2026-12-01T10:00:00Z' };
    const requests = await Promise.allSettled(['owner-a','owner-b'].map(owner =>
      f.db.transaction(client => ledger.replace(owner, 'holder', [same], 'committed', client, undefined, { sharedSource: true }))));
    assert.equal(requests.filter(result => result.status === 'fulfilled').length, 1);
    const loser = requests.find(result => result.status === 'rejected');
    assert(loser && /reserved in that interval/.test(String(loser.reason)));
    const active = await f.db.query(`SELECT owner,state FROM ${f.db.schema}.resource_reservations WHERE state='committed'`);
    assert.equal(active.rows.length, 1);
    const winner = active.rows[0]!.owner as string;
    await f.db.transaction(client => ledger.replace(winner, 'holder', [same], 'committed', client, undefined, { sharedSource: true }));
    await f.db.transaction(client => ledger.replace('owner-c', 'next-holder',
      [{ ...same, start: same.end, end: '2026-12-01T11:00:00Z' }], 'held', client, undefined, { sharedSource: true }));
    await assert.rejects(f.db.transaction(client => ledger.replace(winner, 'holder',
      [{ ...same, end: '2026-12-01T10:30:00Z' }], 'committed', client, undefined, { sharedSource: true })), /reserved in that interval/);
    const after = await f.db.query(`SELECT owner,state,upper(occupied_at) AS finish
      FROM ${f.db.schema}.resource_reservations WHERE state IN ('held','committed') ORDER BY owner`);
    assert.equal(after.rows.length, 2);
    assert.equal(after.rows.find(row => row.owner === winner)?.finish.toISOString(), '2026-12-01T10:00:00.000Z');
    await f.db.transaction(client => ledger.replace(winner, 'holder', [], 'committed', client, undefined, { sharedSource: true }));
    await f.db.transaction(client => ledger.replace('owner-d', 'released-slot', [same], 'committed', client, undefined, { sharedSource: true }));
    assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.resource_reservations WHERE owner=$1 AND state='released'`, [winner])).rowCount, 1);
  } finally { await f.close(); }
});

test('a published Action and its supplier dispatch retain exclusive intervals through lost replies and retries', async () => {
  const f=await fixture();
  try {
    const doc=structuredClone(f.model.document);
    const refSchema={type:'object',properties:{type:{type:'string'},id:{type:'string'}},required:['type','id'],additionalProperties:false};
    const sharedSource=doc.dataSources[0]!.apiName;
    const policy={ holderParameter:'holder',allocationsParameter:'allocations',state:'committed' as const };
    for (const name of ['AllocateResource','ReleaseResource','SupplierAllocateResource','SharedAllocateResource','OutboxAllocateResource']) doc.actionTypes.push({
      apiName:name,description:'Synthetic authorized allocation',objectParameters:{holder:'TestRecord'},submissionCriteria:[],
      reservation:{...policy,state:name==='ReleaseResource'?'released':'committed',...(name==='SharedAllocateResource'?{sharedSource}:{}),
        ...(name==='OutboxAllocateResource'?{confirmationEffect:'ConfirmResource'}:{})},
      ...(name==='OutboxAllocateResource'?{effects:[{name:'ConfirmResource',handler:'ConfirmResource',payload:{}}]}:{}),
      parameters:{type:'object',properties:{holder:refSchema,revision:{type:'integer'},allocations:{type:'array',items:{type:'object'}}},
        required:['holder','allocations','revision'],additionalProperties:false},
      ...(name==='SupplierAllocateResource'?{function:'MakeResourceBooking'}:{
        rules:[{op:'editObject' as const,object:{parameter:'holder'},expectedRevision:{parameter:'revision'},
          properties:{name:{literal:name}}}], result:{type:'TestRecord',id:{parameter:'holder',path:['id']}},
      }),
    });
    doc.actionTypes.push({apiName:'MergeAllocationScenario',description:'Accept reviewed resource edits',
      parameters:{type:'object',properties:{holder:refSchema,scenario:{type:'string'},revision:{type:'integer'}},required:['holder','scenario','revision']},
      objectParameters:{holder:'TestRecord'},submissionCriteria:[],rules:[{op:'applyScenario',scenario:{parameter:'scenario'},
        expectedRevision:{parameter:'revision'},objectTypes:['TestRecord'],linkTypes:[]}],result:{type:'TestRecord',id:{parameter:'holder',path:['id']}}});
    const supplier=doc.actionTypes.find(x=>x.apiName==='SupplierAllocateResource')!;
    const definition={apiName:'MakeResourceBooking',version:'1.0.0',description:'Synthetic supplier',edits:true,parameters:supplier.parameters,returns:refSchema};
    doc.functionTypes.push(definition);
    let calls=0, unavailable=false, effectFails=true;
    const operations=new ExternalOperations(f.db);
    const handler: FunctionHandler=async(input,context)=>{
      const holder=objectRefSchema.parse(input.holder), request=context.operationId!;
      const result=await operations.run(context.principal.owner,request,input,context.assertDispatch!,async()=>{
        calls++;
        if(unavailable)throw new Error('synthetic lost acknowledgement');
        return holder;
      },context.objects);
      return context.edit!(result, async graph=>{
        await graph.edit(holder,Number(input.revision),{name:'supplier-confirmed'});
      });
    };
    const cap=platformRuntime(f.db,
      {functions:[{definition,implementationId:'synthetic',handler}],effects:new Map([['ConfirmResource',async()=>{
        if (effectFails) throw new Error('Synthetic delivery acknowledgement missing');
      }]])});
    let model=await f.metadata.publish(doc,cap,f.publisher);
    await setGrants(f.db,principal.owner,businessGrants(model));
    const access=await Access.load(f.db,principal);
    let graph=new Objects(f.db,model,access);
    const room={type:'TestRecord',id:'resource'}, a={type:'TestRecord',id:'holder-a'}, b={type:'TestRecord',id:'holder-b'};
    for(const ref of [room,a,b])await graph.create(ref,{id:ref.id,name:ref.id});
    const first={allocation:'one',resource:room,start:'2026-12-01T10:00:00Z',end:'2026-12-01T11:00:00Z'};
    const second={...first,start:first.end,end:'2026-12-01T12:00:00Z'};
    const args=(holder:typeof a,allocations:typeof first[],revision=1)=>({holder,allocations,revision});
    const call=(name:string,input:ReturnType<typeof args>,id:string)=>cap.actions.apply(access,model,name,input,id);
    await call('AllocateResource',args(a,[first]),'first');
    await assert.rejects(call('SupplierAllocateResource',args(b,[first]),'overlap'),/reserved/);
    assert.equal(calls,0);
    unavailable=true;
    const input=args(a,[second],2);
    await assert.rejects(call('SupplierAllocateResource',input,'lost'),/unresolved/);
    await assert.rejects(call('AllocateResource',args(b,[first]),'old-overlap'),/reserved/);
    await assert.rejects(call('AllocateResource',args(b,[second]),'new-overlap'),/reserved/);
    await assert.rejects(call('ReleaseResource',args(a,[],2),'release-before-reconcile'),/still holds/);
    await assert.rejects(call('SupplierAllocateResource',input,'lost'),/may have been dispatched/);
    assert.equal(calls,1);
    const incompatible=structuredClone(doc);
    incompatible.version='2';
    incompatible.actionTypes.find(action=>action.apiName==='SupplierAllocateResource')!.reservation!.state='held';
    await assert.rejects(f.metadata.publish(incompatible,cap,f.publisher),/pending supplier reservations/);
    model=await f.metadata.publish({...doc,version:'3'},cap,f.publisher);
    graph=new Objects(f.db,model,access);
    await operations.reconcile(principal.owner,'lost',input,async()=>{},async()=>a,graph);
    await call('SupplierAllocateResource',input,'lost');
    await call('SupplierAllocateResource',input,'lost');
    assert.equal(calls,1);
    await call('AllocateResource',args(b,[first]),'released-old');
    await call('ReleaseResource',args(a,[],3),'release-confirmed');
    const c={...a,id:'holder-c'}, d={...a,id:'holder-d'};
    for(const ref of [c,d])await graph.create(ref,{id:ref.id,name:ref.id});
    const day=(n:number)=>({...first,start:`2026-12-${n}T10:00:00Z`,end:`2026-12-${n}T11:00:00Z`});
    await call('AllocateResource',args(c,[day(10)]),'prior');
    await call('OutboxAllocateResource',args(c,[day(11)],2),'outbox');
    await cap.effects.runOne();
    for(const n of [10,11]) await assert.rejects(call('AllocateResource',args(d,[day(n)]),'occupied-'+n),/reserved/);
    const delivery=(await f.db.query(`SELECT id,state FROM ${f.db.schema}.action_effects WHERE request_id='outbox'`)).rows[0]!;
    assert.equal(delivery.state,'failed');
    effectFails=false;
    await cap.effects.retry(access,delivery.id);
    assert(await cap.effects.runOne());
    await call('AllocateResource',args(d,[day(10)]),'no-longer-occupied');
    await assert.rejects(cap.actions.undo(access,model,'outbox','no-local-undo'),/supplier reservation/);
    await cap.actions.undo(access,model,'no-longer-occupied','undo-local');
    await call('OutboxAllocateResource',args(c,[day(12)],3),'never-dispatched');
    await cap.actions.undo(access,model,'never-dispatched','cancel-before-delivery');
    assert(!await cap.effects.runOne());
    const scenarios=new Scenarios(f.db);
    const scenario=await scenarios.create(access,model,{requestId:'preview',name:'Reserve for a plan'});
    const view=await scenarios.view(access,model,scenario.id);
    const dRev=(await graph.read(d)).revision;
    await cap.actions.apply(access,view,'AllocateResource',args(d,[day(13)],dRev),'stage');
    const metadata=await scenarios.inspect(access,model,scenario.id);
    const merge={holder:d,scenario:scenario.id,revision:metadata.revision};
    await call('AllocateResource',args(c,[day(13)],(await graph.read(c)).revision),'racer');
    await assert.rejects(cap.actions.apply(access,model,'MergeAllocationScenario',merge,'merge'),/reserved/);
    assert.equal((await scenarios.inspect(access,model,scenario.id)).state,'open');
    await cap.actions.undo(access,model,'racer','remove-racer');
    await cap.actions.apply(access,model,'MergeAllocationScenario',merge,'merge');
    assert.equal((await f.db.query(`SELECT state FROM ${f.db.schema}.scenarios WHERE id=$1`,[scenario.id])).rows[0]!.state,'merged');
    await cap.actions.undo(access,model,'merge','undo-merge');
    const grants=[...businessGrants(model),{resource:'PlatformFixture/source/'+sharedSource,permission:'dispatch_source' as const}];
    const peer={...principal,owner:'second-reservation-owner'};
    await setGrants(f.db,principal.owner,grants);
    await setGrants(f.db,peer.owner,grants);
    const theirs=await Access.load(f.db,peer), peerGraph=new Objects(f.db,model,theirs);
    for(const ref of [room,b]) await peerGraph.create(ref,{id:ref.id,name:ref.id});
    const shared=await Promise.allSettled([
      cap.actions.apply(await Access.load(f.db,principal),model,'SharedAllocateResource',args(a,[second],4),'shared'),
      cap.actions.apply(theirs,model,'SharedAllocateResource',args(b,[second]),'shared'),
    ]);
    assert.equal(shared.filter(row=>row.status==='fulfilled').length,1);
    assert(shared.some(row=>row.status==='rejected' && /reserved/.test(String(row.reason))));
    const winner = shared[0]!.status==='fulfilled' ? principal : peer;
    const holder = winner===principal ? a : b;
    await setGrants(f.db,winner.owner,grants.filter(grant=>grant.permission!=='dispatch_source'));
    const revoked = await Access.load(f.db,winner);
    await assert.rejects(cap.actions.undo(revoked,model,'shared','revoked-undo'),/permission/i);
    await assert.rejects(f.db.transaction(client=>new ResourceReservations(f.db).replace(winner.owner,
      JSON.stringify([model.document.id,holder.type,holder.id]),[],'committed',client,new Objects(f.db,model,revoked,client))),/permission/i);
    await assert.rejects(cap.actions.apply(revoked,model,'ReleaseResource',args(holder,[],winner===principal?5:2),'revoked-release'),/permission/i);
    assert.equal((await f.db.query(`SELECT count(*)::int AS n FROM ${f.db.schema}.reservation_dispatches`)).rows[0]!.n,0);
  }finally{await f.close();}
});
