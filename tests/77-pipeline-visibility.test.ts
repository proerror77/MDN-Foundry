import assert from 'node:assert/strict';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Access, businessGrants, resource, setGrants, type Grant } from '../packages/runtime/access.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { DeliveryArtifactRetention } from '../packages/runtime/log-retention.js';
import { Objects } from '../packages/runtime/objects.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { buildVisibility, combineVisibility, pipelineVisibility, unknownVisibility } from '../packages/runtime/pipeline-visibility.js';
import { fixture } from './platform-fixture.js';

test('acquisition and visibility use independent timestamps across queuing, partial application, retry and retention', async t => {
  const f = await fixture();
  t.after(f.close);
  const dir = mkdtempSync(join(tmpdir(), 'mdn-visibility-'));
  t.after(() => rmSync(dir, {recursive: true, force: true}));
  const options = {allowedInputRoots:[dir], snapshotStorageRoot:join(dir, 'snapshots')};
  const path = join(dir, 'input.csv');
  writeFileSync(path, 'id,name\n');
  const source = 'TestInventory', owner = f.access.principal.owner;
  const grants: Grant[] = [...businessGrants(f.model),
    {resource:f.model.document.id, permission:'edit_definition'},
    {resource:resource(f.model.document.id, 'datasource', source), permission:'ingest_source'}];
  await setGrants(f.db, owner, grants);
  await f.access.refresh();
  await new DataConnections(f.db, options).register(f.access, f.model, {
    name:'inventory', datasource:source, kind:'file_csv', config:{path},
  });
  const pipelines = new Pipelines(f.db, options);
  const snapshots = new InputSnapshots(f.db, options);
  const index = new Indexing(f.db);
  const graph = new Objects(f.db, f.model, f.access);
  const pipeline = await pipelines.register(f.access, f.model, {
    name:'inventory',version:'1.0.0',targetDatasource:source,
    definition:{primaryInput:'raw',inputs:[{alias:'raw',connectionName:'inventory'}, {alias:'same',connectionName:'inventory'}]},
  });
  const time = (second: number) => new Date(Date.UTC(2026, 0, 1, 0, 0, second, 125)).toISOString();
  const append = async (records: string, second: number) => {
    writeFileSync(path, 'id,name\n'+records);
    const snap = await snapshots.capture(f.access, f.model, {connectionName:'inventory', observedAt:time(second)});
    return pipelines.run(f.access, f.model, {pipelineId:pipeline.id, inputSnapshots:{raw:snap.id, same:snap.id}});
  };
  const summary = async () => (await pipelineVisibility(f.db, f.access, f.model, [pipeline.id])).get(pipeline.id)!;
  const first = await append('first,First\n',1);
  assert.equal(first.visibility.state, 'waiting');
  assert.equal(first.visibility.capturedAt, time(1));
  assert.deepEqual(await summary(), {state:'waiting',capturedAt:time(1),visibleAsOf:null});
  assert.equal((await graph.query({type:'TestRecord',limit:1})).items.length,0);
  assert.equal(await index.runOne(),true);
  assert.equal((await graph.query({type:'TestRecord',limit:1})).items.length,1);
  assert.deepEqual(await summary(), {state:'applied',capturedAt:time(1),visibleAsOf:time(1)});
  // A 1,000-row pipeline chunk may exceed the stream payload limit without being coalescible.
  const rows = Array.from({length:1000}, (_,i) => ({id:'k'+i,name:'x'.repeat(2050)}));
  const raw = {source,stream:'ordinary',mode:'batch',observedAt:time(2),rows};
  assert.ok(JSON.stringify(raw).length > 2_000_000);
  await assert.rejects(index.submit(f.access,f.model,{...raw,offset:1}),/payload limit/);
  await assert.rejects(index.submitNext(f.access,f.model,{...raw,pipelineChunk:true}),{name:'ZodError'});
  await f.db.transaction(async client => {
    await assert.rejects(index.submitNext(f.access,f.model,raw,{client,provenance:'pipeline_build:'+first.id}),/payload limit/);
    await assert.rejects(index.submitNext(f.access,f.model,{...raw,mode:'stream'},{client,pipelineChunk:true}),/payload limit/);
    const oversized = {...raw,rows:[{id:'oversized',name:'x'.repeat(16_000_000)}]};
    await assert.rejects(index.submitNext(f.access,f.model,oversized,{client,pipelineChunk:true}),/payload limit/);
  });
  const large = [...rows.map(row => row.id+','+row.name),'k1000,last'].join('\n');
  const second = await append(large,2);
  assert.equal(second.indexTxIds.length,2);
  const chunks = await f.db.query(`SELECT jsonb_array_length(input->'rows') AS size, input ? 'bulkBatch' AS bulk
    FROM ${f.db.schema}.index_transactions WHERE id=ANY($1::uuid[]) ORDER BY offset_value`,[second.indexTxIds]);
  assert.deepEqual(chunks.rows,[{size:1000,bulk:false},{size:1,bulk:false}]);
  await index.runOne();
  assert.deepEqual(await summary(), {state:'partial',capturedAt:time(2),visibleAsOf:time(1)});
  // Revoke ingest before the second chunk. Indexing must keep the previous fully visible observation.
  await setGrants(f.db,owner,grants.filter(g=>g.permission!=='ingest_source'));
  await index.runOne();
  const reader = await Access.load(f.db, f.access.principal);
  const mixed = await pipelines.getBuild(reader, f.model, second.id);
  assert.equal(mixed.visibility.state,'partial');
  assert.deepEqual(mixed.visibility.failedTransactionIds,[second.indexTxIds[1]]);
  assert.deepEqual(mixed.visibility.retryableTransactionIds,[]);
  assert.equal(mixed.visibility.appliedAt,null);
  await setGrants(f.db,owner,grants);
  await f.access.refresh();
  assert.deepEqual((await pipelines.getBuild(f.access,f.model,second.id)).visibility.retryableTransactionIds,[second.indexTxIds[1]]);
  await index.retry(f.access, f.model, second.indexTxIds[1]!);
  await index.runOne();
  assert.deepEqual(await summary(), {state:'applied',capturedAt:time(2),visibleAsOf:time(2)});
  assert.ok((await pipelines.getBuild(f.access,f.model,second.id)).visibility.appliedAt);

  const canceled = await append('three,Third\n',3);
  await index.cancel(f.access,f.model,canceled.indexTxIds[0]!);
  await index.runOne(); // canceled offsets have applied_at timestamps but never became queryable data.
  assert.deepEqual(await summary(), {state:'canceled',capturedAt:time(3),visibleAsOf:time(2)});
  const empty = await append('',4);
  assert.equal(empty.visibility.state,'no_change');
  assert.deepEqual(await summary(), {state:'no_change',capturedAt:time(4),visibleAsOf:time(2)});
  const late = await append('first,Late\n',1);
  await index.runOne();
  assert.equal((await pipelines.getBuild(f.access,f.model,late.id)).visibility.state,'applied');
  assert.equal((await summary()).visibleAsOf,time(2));

  // Retention must preserve the confirmed source observation even when newer jobs have no writes.
  await new DeliveryArtifactRetention(f.db).prune({days:1, now:new Date('2100-01-01')});
  assert.deepEqual(await summary(), {state:'no_change',capturedAt:time(4),visibleAsOf:time(2)});
  assert.equal((await pipelines.getBuild(f.access,f.model,second.id)).visibility.state,'applied');

  // Confidential synchronization metadata must not escape current clearance or the owner scope.
  await f.db.query(`UPDATE ${f.db.schema}.pipeline_builds SET output_classification=$2 WHERE id=$1`,
    [second.id, {sensitivity:'RESTRICTED',compartments:['sales-private']}]);
  assert.deepEqual(await summary(), unknownVisibility);
  const outside = await Access.load(f.db,{owner:'outsider',scopes:['ontology:read']});
  assert.equal((await pipelineVisibility(f.db,outside,f.model,[pipeline.id])).size,0);

  const status = await pipelines.getBuild(f.access, f.model, empty.id);
  assert.deepEqual(status.visibility,{state:'no_change',capturedAt:time(4),appliedAt:null,failedTransactionIds:[],retryableTransactionIds:[]});
});

for (const option of ['pipelineChunk', 'bulkBatch'] as const) {
  test(`${option} counts UTF-8 payload bytes and rolls back an oversized batch`, async t => {
    const f = await fixture();
    t.after(f.close);
    const source = 'TestInventory', index = new Indexing(f.db);
    await setGrants(f.db, f.access.principal.owner, [...businessGrants(f.model),
      {resource:resource(f.model.document.id,'datasource',source),permission:'ingest_source'}]);
    const input = (name: string) => ({source, stream:option, mode:'batch', observedAt:'2026-01-01T00:00:00Z',
      rows:[{id:'one',name}], deleted:[]});
    const remaining = 16_000_000 - Buffer.byteLength(JSON.stringify(input('')));
    const name = '汉'.repeat(Math.floor(remaining / 3)) + 'x'.repeat(remaining % 3);
    assert.equal(Buffer.byteLength(JSON.stringify(input(name))),16_000_000);
    const empty = `SELECT NOT EXISTS (SELECT FROM ${f.db.schema}.index_transactions)
      AND NOT EXISTS (SELECT FROM ${f.db.schema}.index_streams) AS empty`;
    let accepted = false;
    await assert.rejects(f.db.transaction(async client => {
      const submit = (value: string) => index.submitNext(f.access,f.model,input(value),{client,[option]:true});
      await assert.rejects(submit(name+'x'),/payload limit/);
      assert.deepEqual((await f.db.query(empty,[],client)).rows,[{empty:true}]);
      assert.equal((await submit(name)).offset,1);
      accepted = true;
      await submit(name+'x');
    }),/payload limit/);
    assert.equal(accepted,true);
    assert.deepEqual((await f.db.query(empty)).rows,[{empty:true}]);
  });
}

test('business summary reports only the oldest confirmed observation across its contributing pipelines', () => {
  const a = {state:'applied' as const, capturedAt:'2026-01-03', visibleAsOf:'2026-01-03'};
  const b = {state:'waiting' as const, capturedAt:'2026-01-04', visibleAsOf:'2026-01-01'};
  assert.deepEqual(combineVisibility([a,b]), {state:'partial',capturedAt:'2026-01-03',visibleAsOf:'2026-01-01'});
  assert.deepEqual(combineVisibility([a,unknownVisibility]),unknownVisibility);
  assert.equal(combineVisibility([b,{...b,state:'failed'}]).state,'failed');
  assert.equal(combineVisibility([a,{...b,state:'no_change'}]).state,'applied');
});

test('missing receipts and pre-index failures do not certify a batch', () => {
  const row = {state:'succeeded', index_tx_ids:['a','b'], applied:0,known:1,canceled:0,failed_ids:[]};
  assert.equal(buildVisibility(row).state,'unavailable');
  assert.equal(buildVisibility({...row,state:'aborted'}).state,'aborted');
  assert.equal(buildVisibility({...row,state:'failed'}).state,'build_failed');
});

test('a superseded write on a second pipeline never certifies visibility; later replacements preserve prior positive receipts', async t => {
  const f = await fixture();
  t.after(f.close);
  const dir = mkdtempSync(join(tmpdir(),'mdn-superseded-'));
  t.after(() => rmSync(dir, {recursive:true,force:true}));
  const path=join(dir,'input.csv'), options={allowedInputRoots:[dir],snapshotStorageRoot:join(dir,'snapshots')};
  const source='TestInventory', owner=f.access.principal.owner;
  await setGrants(f.db,owner,[...businessGrants(f.model),{resource:f.model.document.id, permission:'edit_definition'},
    {resource:resource(f.model.document.id,'datasource',source),permission:'ingest_source'}]);
  await f.access.refresh();
  writeFileSync(path,'id,name\n');
  await new DataConnections(f.db,options).register(f.access,f.model,{name:'feeds',kind:'file_csv',datasource:source,config:{path}});
  const pipes=new Pipelines(f.db,options), snaps=new InputSnapshots(f.db,options), index=new Indexing(f.db);
  const register = (name:string,replace:boolean) => pipes.register(f.access,f.model,{
    name,version:'1.0.0',targetDatasource:source,definition:{primaryInput:'raw',inputs:[{alias:'raw',connectionName:'feeds'}],
      ...(replace?{fullSyncBehavior:'replace_datasource'}:{})},
  });
  const primary=await register('canonical',true), incremental=await register('events',false);
  const run = async (name:string,pipelineId:string,observedAt:string) => {
    writeFileSync(path,`id,name\n${name},${name}\n`);
    const snap=await snaps.capture(f.access,f.model,{connectionName:'feeds',observedAt});
    assert.equal(snap.observedAt,observedAt);
    const batch=await pipes.run(f.access,f.model,{pipelineId,observedAt,inputSnapshots:{raw:snap.id}});
    assert.equal(await index.runOne(),true);
    return batch;
  };
  const firstAt='2026-01-01T00:00:00.125Z', secondAt='2026-01-01T00:00:00.250Z';
  const existing=await run('old',incremental.id,firstAt);
  const replacement=await run('authoritative',primary.id,secondAt);
  const skipped=await run('never-indexed',incremental.id,'2026-01-01T00:00:00.200Z');
  const objects = new Objects(f.db,f.model,f.access);
  assert.deepEqual((await objects.query({type:'TestRecord',limit:10})).items.map(o=>o.ref.id),['authoritative']);
  assert.equal((await index.inspect(f.access,f.model,skipped.indexTxIds[0]!)).state,'applied');
  assert.equal((await pipes.getBuild(f.access,f.model,skipped.id)).visibility.state,'superseded');
  assert.equal((await pipes.getBuild(f.access,f.model,existing.id)).visibility.state,'applied');
  let status=(await pipelineVisibility(f.db,f.access,f.model,[incremental.id])).get(incremental.id);
  assert.deepEqual(status,{state:'superseded',capturedAt:'2026-01-01T00:00:00.200Z',visibleAsOf:firstAt});
  // Legacy terminal receipts with possible fence ambiguity have unknown disposition, not a false success.
  await f.db.query(`UPDATE ${f.db.schema}.index_transactions SET applied_to_projection=NULL WHERE id=ANY($1::uuid[])`,
    [[...skipped.indexTxIds,...existing.indexTxIds]]);
  status=(await pipelineVisibility(f.db,f.access,f.model,[incremental.id])).get(incremental.id);
  assert.deepEqual(status,{state:'unavailable',capturedAt:'2026-01-01T00:00:00.200Z',visibleAsOf:null});
  // Two authoritative snapshots in one second retain distinct, correctly ordered observations.
  const newest = await run('new',primary.id,'2026-01-01T00:00:00.300Z');
  assert.equal((await pipes.getBuild(f.access,f.model,newest.id)).visibility.state,'applied');
  assert.equal((await pipes.getBuild(f.access,f.model,replacement.id)).visibility.state,'applied');
});
