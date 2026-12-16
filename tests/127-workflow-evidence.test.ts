import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { Conflict, NotFound, PermissionDenied, digest } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Automation, configuredWorkflowSchema } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { readProvenance } from '../packages/runtime/workflow-graph-policy.js';
import { WorkflowMonitors } from '../packages/runtime/workflow-monitors.js';
import { fixture, principal } from './platform-fixture.js';

const targetType='TestRecord', org='process-team', reviewer={ ...principal,owner:'independent' };
const step = { name:'Final',action:'Rename',input:{
  object:{ object:true }, revision:{ property:'$revision' },name:{ literal:'Triaged' },
} };

async function setup(t: TestContext) {
  const { db,metadata,capabilities,publisher,model:original,close } = await fixture();
  t.after(close);
  const originalPolicy=process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY;
  t.after(() => {
    if (originalPolicy===undefined) delete process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY;
    else process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY=originalPolicy;
  });
  process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY='';
  const document=structuredClone(original.document);
  document.version='2';
  document.dataSources=[];
  const ref = { type:'object',properties:{ type:{ const:targetType },id:{ type:'string' } },required:['type','id'] };
  document.actionTypes.push({
    apiName:'Rename',description:'Synthetic triage',objectParameters:{object:targetType},submissionCriteria:[],
    result:{type:targetType,id:{parameter:'object',path:['id']}},
    parameters:{type:'object',properties:{ object:ref, revision:{type:'integer'},name:{type:'string'} },
      required:['object','revision','name'],additionalProperties:false},
    rules:[{op:'editObject',object:{parameter:'object'},expectedRevision:{parameter:'revision'},
      properties:{name:{parameter:'name'}}}],
  });
  const model=await metadata.publish(document,capabilities,publisher);
  const grants=[...businessGrants(model),{ resource:document.id,permission:'manage_definition' as const }];
  for (const who of [principal,reviewer]) await setGrants(db,who.owner,grants);
  await new Organizations(db).create(await Access.load(db,principal),{
    id:org,displayName:'Process Team',members:[{ memberOwner:reviewer.owner,role:'admin' }],
  });
  const access=(await Access.load(db,principal)).forOrganization(org);
  const automation=new Automation(db,metadata,capabilities.actions);
  const base=configuredWorkflowSchema.parse({ name:'Intake',steps:[{...step,name:'Extra',input:{...step.input,name:{literal:'Draft'}}},step] });
  const { id }=await automation.workflow(access,model,base);
  await automation.publishWorkflow(access,model,{ id,revision:1,targetType });
  const pin={ workflowId:id,baseRevision:1,expectedGeneration:'1' };
  const create=async () => {
    const ref={ type:targetType,id:randomUUID() };
    return new Objects(db,model,access).create(ref,{ id:ref.id,name:'copy-'+ref.id }).then(()=>ref);
  };
  const cases=await Promise.all(['train','holdout'].map(async split => ({
    name:split,split,object:await create(),revision:1,
  })));
  const candidateBodyDigest=digest({ ...base,steps:[step] });
  const services=ontologyServices(db,metadata,{ ...capabilities,projectTaskResult:result=>result },capabilities.functions,
    capabilities.effects,capabilities.actions,document.id);
  const invoke=(name:string,payload:unknown,who=principal):Promise<any>=>services.get(name)!.invoke(who,payload,org);
  const trial=(expected='Triaged')=>invoke('trial_workflow_graph',{
    ...pin,variants:[{name:'short',steps:[step]}],
    cases:cases.map(c=>({...c,assertions:[{property:'name',equals:expected}]})),
  });
  const receipt=await trial();
  assert.equal(receipt.variants[0].candidateBodyDigest,candidateBodyDigest);
  const inspect=async()=> (await invoke('inspect_workflow_evidence',{workflowId:id})).workflows[0];
  const publish={ ...pin,receiptId:receipt.receiptId,requestId:randomUUID(),variant:'short',automatic:true };
  const policy={ ...pin,owner:access.principal.owner,actor:principal.owner,approvedBy:'policy-admin',
    ontology:document.id,release:model.release,candidateBodyDigest,allowedActions:['Rename'],
    expiresAt:new Date(Date.now()+3600_000).toISOString(),autoRollback:true };
  const allow=(changes={})=>{ process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY=JSON.stringify({...policy,...changes}); };
  const run=async (revision:number,queueOnly=false) => {
    const result=await automation.runPublishedWorkflow(access,model,{
      workflow:id,revision,requestId:randomUUID(),object:await create(),
    });
    if (!queueOnly) assert.equal(await automation.runOne(),true);
    return result.id;
  };
  const label=(runId:string,accepted:boolean,rev=1,who=reviewer)=>invoke('adjudicate_published_workflow_run',{
    ...pin,runId,accepted,baseRevision:rev,expectedGeneration:String(rev),
  },who);
  const tick=()=>new WorkflowMonitors(db,metadata,document.id,automation).tickOne();
  return {trial,db,model,access,automation,id,pin,publish,allow,receipt,invoke,inspect,run,label,tick};
}

test('published evidence separates completed, independently accepted, legacy and unpublished runs',async t=>{
  const { db,inspect,run,label,invoke,id }=await setup(t);
  const runId=await run(1);
  const item=await inspect();
  assert.equal(item.attribution.status,'verified');
  assert.equal(item.runs[0].accepted,null);
  assert.equal(item.runs[0].steps[0].state,'completed');
  assert.equal(item.runs[0].revision,3);
  await assert.rejects(label(runId,true,1,principal),PermissionDenied);
  await label(runId,true);
  assert.equal((await inspect()).runs[0].accepted,true);
  await assert.rejects(label(runId,false),Conflict);
  await assert.rejects(invoke('inspect_workflow_evidence',{workflowId:randomUUID()}),NotFound);
  await db.query(`UPDATE ${db.schema}.workflow_runs SET publication_generation=NULL WHERE id=$1`,[runId]);
  assert.equal((await inspect()).runs.length,0);
  assert.equal((await inspect()).attribution.unattributed,1);
  await db.query(`UPDATE ${db.schema}.workflows SET publication_generation=0 WHERE id=$1`,[id]);
  assert.equal((await inspect()).attribution.status,'unverified');
});

test('only reviewed immutable eligible graphs may publish. Concurrent replay preserves draft and in-flight pins', async t=>{
  const { db,trial,automation,model,access,id,receipt,publish,invoke,run,inspect,allow }=await setup(t);
  const queued=await run(1,true);
  await automation.workflow(access,model,{ id,revision:1,name:'Human draft',steps:[step] });
  const send=()=>invoke('promote_workflow_graph',publish);
  await assert.rejects(send(),PermissionDenied);
  await assert.rejects(invoke('promote_workflow_graph',{ ...publish,automatic:false }),PermissionDenied);
  allow({ expiresAt:'2020-01-01T00:00:00Z' });
  await assert.rejects(send(),PermissionDenied);
  allow({ allowedActions:['OtherAction'] });
  await assert.rejects(send(),PermissionDenied);
  allow();
  const failed=await trial('Wrong');
  await assert.rejects(invoke('promote_workflow_graph',{...publish,receiptId:failed.receiptId}),Conflict);
  await assert.rejects(invoke('promote_workflow_graph',{...publish,receiptId:randomUUID()}),NotFound);
  const [a,b]=await Promise.all([send(),send()]);
  assert.deepEqual(a,b);
  assert.equal(a.candidateRevision,3);
  assert.equal((await inspect()).promotion.receiptId,receipt.receiptId);
  assert.equal((await db.query(`SELECT body->>'name' AS name FROM ${db.schema}.workflows WHERE id=$1`,[id])).rows[0]!.name,'Human draft');
  assert.equal((await db.query(`SELECT workflow_revision FROM ${db.schema}.workflow_runs WHERE id=$1`,[queued])).rows[0]!.workflow_revision,1);
  await assert.rejects(invoke('promote_workflow_graph',{ ...publish,requestId:randomUUID() }),Conflict);
});

test('independent approval cannot be manufactured by switching client IDs',async t=>{
  const {invoke,publish,inspect}=await setup(t);
  const manual={ ...publish,automatic:false };
  await assert.rejects(invoke('promote_workflow_graph',manual,{...principal,clientId:'other'} as typeof principal),PermissionDenied);
  const result=await invoke('promote_workflow_graph',manual,reviewer);
  assert.equal(result.publisher,reviewer.owner);
  assert.equal((await inspect()).promotion.autoRollback,false);
});

test('publication waits for concurrent edits and rejects the newly stale trial', async t=>{
  const {db,model,access,receipt,allow,publish,invoke,inspect}=await setup(t);
  allow();
  let promotion:Promise<unknown> | undefined;
  await db.transaction(async client=>{
    await db.setOwner(client,access.principal.owner);
    await new Objects(db,model,access,client).edit(receipt.cases[0].object,1,{name:'Uncommitted'});
    promotion=invoke('promote_workflow_graph',publish).then(()=>null,error=>error);
    // Confirm a separate backend is actually waiting on this editor before committing.
    const deadline=Date.now()+5000;
    while (true) {
      const {rows}=await client.query(`SELECT 1 FROM pg_locks
        WHERE locktype='advisory' AND NOT granted AND pg_backend_pid()=ANY(pg_blocking_pids(pid))`);
      if (rows.length) break;
      assert.ok(Date.now()<deadline,'promotion did not wait for the concurrent edit');
      await new Promise(resolve=>setTimeout(resolve,10));
    }
  });
  assert.ok((await promotion) instanceof Conflict);
  assert.equal((await inspect()).expectedGeneration,'1');
});

test('legacy adjudication cannot reserve graph outcomes for a participant on either arm',async t=>{
  const {run,label,allow,invoke,publish,id,inspect}=await setup(t);
  const baseline=await run(1);
  allow();
  await invoke('promote_workflow_graph',publish);
  const candidate=await run(2);
  const legacy=(runId:string,who=principal)=>invoke('adjudicate_workflow_outcome',{
    workflowId:id,baseRevision:1,candidateRevision:2,expectedGeneration:'2',runId,accepted:true,
  },who);
  await assert.rejects(legacy(baseline),PermissionDenied);
  await assert.rejects(legacy(candidate),PermissionDenied);
  await legacy(baseline,reviewer);
  await label(candidate,true,2);
  const evidence=await inspect();
  assert.equal(evidence.previousRuns[0].reviewer,reviewer.owner);
  assert.equal(evidence.runs[0].reviewer,reviewer.owner);
});

for (const mode of ['valid','revoked','expired','invalid-json','missing-fields']) test('worker handles regression under '+mode+' authority',async t=>{
  const {db,run,label,invoke,inspect,publish,allow,tick,id}=await setup(t);
  for(let i=0;i<3;i++) await label(await run(1),true);
  allow();
  await invoke('promote_workflow_graph',publish);
  for(let i=0;i<3;i++) await label(await run(2),false,2);
  const evidence=await inspect();
  assert.equal(evidence.previousRuns.length,3);
  assert.equal(evidence.runs.length,3);
  assert.ok(evidence.runs.every((r:any)=>r.accepted===false && r.workflowRevision===2));
  if(mode==='expired') allow({ expiresAt:'2020-01-01T00:00:00Z' });
  if(mode==='revoked') await setGrants(db,principal.owner,[]);
  if(mode==='invalid-json') process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY='{';
  if(mode==='missing-fields') process.env.FOUNDRY_WORKFLOW_GRAPH_POLICY='{}';
  assert.equal((await Promise.all([tick(),tick()])).filter(Boolean).length,1);
  const current=(await db.query(`SELECT published_revision,publication_generation::text FROM ${db.schema}.workflows WHERE id=$1`,[id])).rows[0];
  assert.deepEqual(current,mode==='valid'?{published_revision:1,publication_generation:'3'}:{published_revision:2,publication_generation:'2'});
  const monitor=await invoke('inspect_workflow_monitor',{
    workflowId:id,baseRevision:1,candidateRevision:2,expectedGeneration:'2',
  },reviewer);
  assert.equal(monitor.enabled,false);
  if (mode==='revoked') {
    assert.equal(monitor.stopped,'permission_revoked');
    assert.equal(monitor.checkedAt,null);
  } else {
    assert.equal(monitor.stopped,mode==='valid'?'rolled_back':'rollback_not_authorized');
    assert.ok(monitor.checkedAt);
    assert.ok(monitor.alerts.some((a:{reason:string})=>a.reason==='business_acceptance'));
    const {rows}=await db.query(`SELECT report FROM ${db.schema}.workflow_monitor_reports
      WHERE workflow_id=$1 AND generation=2`,[id]);
    assert.equal(rows[0]?.report.businessStatus,'regression');
  }
});

test('training winner cannot be replaced after holdout failure and stale object pins block live use',async t=>{
  const { invoke,receipt,pin,publish,allow,model,access,db }=await setup(t);
  const train=receipt.cases[0].object;
  const second=await invoke('trial_workflow_graph',{
    ...pin,cases:receipt.cases,variants:[
      {name:'short',steps:[step]},
      {name:'A',steps:[{...step,when:{ property:'id',equals:train.id }}]},
    ],
  });
  const send=(variant:string)=>invoke('promote_workflow_graph',{...publish,variant,receiptId:second.receiptId},reviewer);
  await assert.rejects(send('short'),Conflict);
  await assert.rejects(send('A'),Conflict);
  allow();
  await new Objects(db,model,access).edit(train,1,{name:'Changed'});
  await assert.rejects(invoke('promote_workflow_graph',publish),Conflict);
});

test('ordinary and cognitive publications never interpret legacy source references as graph authorization',()=>{
  for (const source_ref of [null,'regular','{not JSON'])
    assert.equal(readProvenance({source_ref,request_digest:null,request_id:null,actor:'client'}),null);
});
