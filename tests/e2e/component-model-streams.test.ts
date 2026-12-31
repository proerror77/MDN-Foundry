import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { createHostApp } from '../../apps/gateway/host.js';
import { readConfig } from '../../packages/core/config.js';
import { Ontology } from '../../packages/ontology/model.js';
import { Access, setGrants, businessGrants } from '../../packages/runtime/access.js';
import { assembleRuntime } from '../../packages/runtime/assembly.js';
import { ComponentFunctions } from '../../packages/runtime/component-functions.js';
import { Database } from '../../packages/runtime/database.js';
import { initializeDatabase } from '../../packages/runtime/schema.js';
import type { RuntimeExtensions } from '../../packages/runtime/extensions.js';
import { FunctionInvocations, functionInvocationsQuery } from '../../packages/runtime/function-invocations.js';
import { Metadata } from '../../packages/runtime/metadata.js';
import { Objects } from '../../packages/runtime/objects.js';
import { SemanticSearch } from '../../packages/runtime/semantic.js';
import { enablePgvector } from '../../packages/runtime/semantic-pgvector.js';

const binary=process.env.EIGOS_FUNCTION_HOST_BIN, fixtures=process.env.EIGOS_FUNCTION_HOST_FIXTURES, skip=!binary || !fixtures;
const principal={owner:'fixture-user',scopes:['tasks:read','tasks:write','ontology:read','ontology:write']};
async function setup(extensions: RuntimeExtensions) {
  const url=new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  assert.equal(url.hostname,'127.0.0.1');assert.equal(url.password,'synthetic-only');
  const db=new Database(url.toString(),'eigos_f5_'+randomUUID().replaceAll('-',''));
  const close=async()=>{try {await db.query('DROP SCHEMA IF EXISTS '+db.schema+' CASCADE');}finally{await db.close();}};
  try {
    await initializeDatabase(db);
    const metadata=new Metadata(db,'RecordFixture');
    await setGrants(db,'fixture-publisher',[{resource:'RecordFixture',permission:'manage_definition'}]);
    const publisher=await Access.load(db,{owner:'fixture-publisher',scopes:[]});
    const {sha256}=await new ComponentFunctions(db).upload(await readFile(join(fixtures!,'echo_rust.wasm')),principal);
    const implementation={kind:'component',sha256,limits:{fuel:100000000,memoryMb:64,deadlineMs:15000}};
    const document=new Ontology({id:'RecordFixture',version:'1',interfaceTypes:[],dataSources:[],linkTypes:[],actionTypes:[],
      objectTypes:[{apiName:'TestRecord',displayName:'Record',description:'Synthetic record',primaryKey:'id',titleProperty:'name',
        properties:{id:{description:'ID',schema:{type:'string'},required:true},name:{description:'Name',schema:{type:'string'},required:true}},interfaces:{}}],
      functionTypes:[...(extensions.componentModels?[{apiName:'ModelWriter',version:'1.0.0',description:'Streaming synthetic model',parameters:{type:'object'},
        returns:{type:'object'},implementation:{...implementation,models:['Writer'],stream:'text'}}]:[]),
        {apiName:'EmbedFixture',version:'1.0.0',description:'Embed fixture text',parameters:{type:'object',properties:{text:{type:'string'}},required:['text'],additionalProperties:false},
          returns:{type:'array',items:{type:'number'},minItems:2,maxItems:2},implementation}]});
    const runtime={...assembleRuntime(db,document.resolvedDocument.functionTypes,new Map(),new Map(),extensions),projectTaskResult:(value:unknown)=>value};
    const model=await metadata.publish(document.document,runtime,publisher);
    await setGrants(db,principal.owner,businessGrants(model));
    return { db,model,publisher,runtime,close };
  } catch(error) {await close();throw error;}
}

test('a component embedding indexes only authorized TestRecord data', {skip}, async()=>{
  const f=await setup({});
  try {
    const access=await Access.load(f.db,principal),graph=new Objects(f.db,f.model,access);
    const semantic=new SemanticSearch(f.db,f.runtime.functions),name='FixtureVectors';
    const north={type:'TestRecord',id:'north'},south={type:'TestRecord',id:'south'};
    for (const ref of [north,south]) await graph.create(ref,{id:ref.id,name:'f5-vector: '+ref.id});
    await semantic.configure(f.publisher,f.model,{name,type:'TestRecord',property:'name',embeddingFunction:'EmbedFixture',dimensions:2});
    if (process.env.EIGOS_TEST_PGVECTOR==='true') await enablePgvector(f.db);
    assert.equal((await semantic.index(access,f.model,{name,objects:[south,north]})).indexed,2);
    const result=await semantic.search(access,f.model,{name,text:'f5-vector: north',limit:2});
    assert.equal(result.backend,process.env.EIGOS_TEST_PGVECTOR==='true'?'pgvector':'jsonb');
    assert.deepEqual(result.items.map(item=>item.object.ref),[north,south]);
    const other={...principal,owner:'other-fixture-user'};
    await setGrants(f.db,other.owner,businessGrants(f.model));
    const isolated=await semantic.search(await Access.load(f.db,other),f.model,{name,text:'f5-vector: north',limit:2});
    assert.deepEqual(isolated.items,[]);
  } finally {await f.close();}
});

test('a published component streams authorized model chunks to the PA before completion and records actual tokens', { skip }, async () => {
  const { ComponentModels } = await import('../../packages/runtime/component-models.js');
  const { setModelClearance } = await import('../../packages/runtime/model-egress.js');
  const { OntologyClient }: typeof import('../../packages/sdk/client.js') = process.env.FOUNDRY_TEST_SDK_ENTRY
    ? await import(pathToFileURL(process.env.FOUNDRY_TEST_SDK_ENTRY).href) : await import('../../packages/sdk/client.js');
  const config = { Writer: {provider:'Synthetic',model:'fixture-v1',endpoint:'https://models.example.invalid/v1/chat/completions',
    secret:'writer',maxTokens:24} };
  let releaseSecond!: () => void;
  let allowSecond = new Promise<void>(resolve => { releaseSecond = resolve; });
  const calls: string[] = [];
  const extensions = { componentModels: (db:Database) => new ComponentModels(db,config,{get:async ()=>'synthetic-model-key'},async (url,init) => {
    calls.push(String(url));
    assert.equal(new Headers(init?.headers).get('authorization'),'Bearer synthetic-model-key');
    const body=JSON.parse(String(init?.body));
    assert.equal(body.model,'fixture-v1');
    assert.equal(body.stream,true);
    assert.deepEqual(body.messages,[{role:'user',content:'synthetic input'}]);
    const encoder=new TextEncoder();
    const part=(value:unknown)=>encoder.encode('data: '+JSON.stringify(value)+'\r\n\r\n');
    return new Response(new ReadableStream<Uint8Array>({async start(controller) {
      controller.enqueue(part({choices:[{delta:{content:'first'}}],usage:{prompt_tokens:7,completion_tokens:1}}));
      await allowSecond;
      controller.enqueue(part({choices:[{delta:{content:'second'}}]}));
      controller.enqueue(part({choices:[],usage:{prompt_tokens:7,completion_tokens:2}}));
      controller.enqueue(encoder.encode('data: [DONE]\n\n'));controller.close();
    }}),{headers:{'content-type':'text/event-stream'}});
  }) };
  const f = await setup(extensions);
  const token='synthetic-model-streaming-token-access';
  const gateway=createHostApp(readConfig({DATABASE_URL:process.env.EIGOS_TEST_DATABASE_URL,EIGOS_AUTH_MODE:'development',EIGOS_DEV_TOKEN:token}),
    f.db,f.runtime,'RecordFixture',async () => principal);
  const server=gateway.app.listen(0,'127.0.0.1');
  try {
    await new Promise<void>(resolve=>server.once('listening',resolve));
    const port=(server.address() as {port:number}).port;
    const client=new OntologyClient({baseUrl:`http://127.0.0.1:${port}/`,token});
    const model=f.model;
    const input={ontology:{op:'generate',args:['Writer',[{role:'user',content:'synthetic input'}]]}};
    await assert.rejects(client.evaluateStream('ModelWriter',input).next());
    assert.deepEqual(calls,[]);
    await setModelClearance(f.db,{owner:principal.owner,provider:'Synthetic',model:'fixture-v1',clearance:{sensitivity:'INTERNAL',compartments:[]}});
    const stream=client.evaluateStream<{result:string}>('ModelWriter',input,{signal:AbortSignal.timeout(20000)});
    assert.deepEqual((await stream.next()).value,{type:'chunk',text:'first'});
    releaseSecond();
    assert.deepEqual((await stream.next()).value,{type:'chunk',text:'second'});
    assert.deepEqual((await stream.next()).value,{type:'result',value:{result:'firstsecond'}});
    assert((await stream.next()).done);
    assert.equal(calls.length,1);
    const reporter=new FunctionInvocations(f.db);
    const access=await Access.load(f.db,principal);
    const read=async ()=>(await reporter.list(access,model,functionInvocationsQuery.parse({function:'ModelWriter'}))).items.find(i=>i.status==='returned');
    let success=await read();
    const until=Date.now()+3000;
    while (!success && Date.now()<until) {await delay(20);success=await read();}
    assert.deepEqual(success?.modelUsage,[{alias:'Writer',provider:'Synthetic',model:'fixture-v1',calls:1,reportedCalls:1,inputTokens:7,outputTokens:2}]);
    allowSecond = new Promise<void>(resolve => { releaseSecond = resolve; });
    const revoked=client.evaluateStream('ModelWriter',input,{signal:AbortSignal.timeout(20000)});
    assert.deepEqual((await revoked.next()).value,{type:'chunk',text:'first'});
    await setModelClearance(f.db,{owner:principal.owner,provider:'Synthetic',model:'fixture-v1',active:false,clearance:{sensitivity:'INTERNAL',compartments:[]}});
    releaseSecond();
    await assert.rejects(revoked.next(),/stream failed/i);
    const interrupted = async () => (await reporter.list(access,model,functionInvocationsQuery.parse({function:'ModelWriter'})))
      .items.find(item=>item.status==='failed' && item.modelUsage?.length);
    let partial=await interrupted();
    const cutoff=Date.now()+3000;
    while (!partial && Date.now()<cutoff) {await delay(20);partial=await interrupted();}
    assert.deepEqual(partial?.modelUsage,[{alias:'Writer',provider:'Synthetic',model:'fixture-v1',calls:1,reportedCalls:0,inputTokens:7,outputTokens:1}]);
    assert.equal(calls.length,2);
    const otherInput={ontology:{op:'generate',args:['Undeclared',[{role:'user',content:'synthetic input'}]]}};
    await assert.rejects(client.evaluateStream('ModelWriter',otherInput).next());
    assert.equal(calls.length,2);
    await setModelClearance(f.db,{owner:principal.owner,provider:'Synthetic',model:'fixture-v1',clearance:{sensitivity:'INTERNAL',compartments:[]}});
    const { Client, StreamableHTTPClientTransport } = await import('@modelcontextprotocol/client');
    const pa=new Client({name:'function-stream-test',version:'1'});
    const received:string[]=[];
    allowSecond = new Promise<void>(resolve=>{releaseSecond=resolve;});
    try {
      await pa.connect(new StreamableHTTPClientTransport(new URL(`http://127.0.0.1:${port}/mcp/admin`),
        {requestInit:{headers:{Authorization:'Bearer '+token}}}));
      const reply=await pa.callTool({name:'stream_ontology_function',arguments:{function:'ModelWriter',input}},
        {signal:AbortSignal.timeout(20000),onprogress:({message})=>{
          if (message) received.push(message);
          if (message==='first') releaseSecond();
        }});
      assert(!reply.isError,JSON.stringify(reply.content));
      assert.deepEqual(received,['first','second']);
      assert.match(JSON.stringify(reply.content),/firstsecond/);
    } finally {releaseSecond();await pa.close();}
  } finally {releaseSecond();server.closeAllConnections();await new Promise<void>(resolve=>server.close(()=>resolve()));await f.close();}
});

test('SSE framing handles split Unicode, CRLF, bare CR and incomplete responses', async () => {
  const { sseData } = await import('../../packages/sdk/event-stream.js');
  const response = (text: string) => new Response(new ReadableStream({ start(controller) {
    for (const byte of new TextEncoder().encode(text)) controller.enqueue(new Uint8Array([byte]));
    controller.close();
  }}), { headers: { 'content-type': 'text/event-stream; charset=utf-8' } });
  const read = async (r:Response,limit=1024) => { const events=[];for await (const data of sseData(r,limit)) events.push(data);return events; };
  assert.deepEqual(await read(response(': comment\r\ndata: 甲\r\ndata: 乙\r\n\r\ndata: 丙\r\r')),['甲\n乙','丙']);
  await assert.rejects(read(response('data: partial')),/Incomplete/);
  await assert.rejects(read(response('data: abc\n\n'),5),/byte limit/);
});


test('the generic offline SDK supplies synthetic model segments and captures guest output', {skip}, async()=>{
  const {runFunction}:typeof import('../../packages/function-test/index.js') = process.env.FOUNDRY_TEST_SDK_ENTRY
    ? await import(pathToFileURL(join(dirname(process.env.FOUNDRY_TEST_SDK_ENTRY),'../function-test/index.js')).href)
    : await import('../../packages/function-test/index.js');
  const result=await runFunction({binary:binary!,component:await readFile(join(fixtures!,'echo_rust.wasm')),
    input:{ontology:{op:'generate',args:['Writer',[{role:'user',content:'fixture'}]]}},streaming:true,
    models:{Writer(messages){assert.deepEqual(messages,[{role:'user',content:'fixture'}]);return ['one','two'];}}});
  assert.deepEqual(result.chunks,['one','two']);
  assert.deepEqual(result.value,{result:'onetwo'});
});
