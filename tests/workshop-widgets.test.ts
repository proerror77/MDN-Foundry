import {once} from 'node:events';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { resolve } from 'node:path';
import { solutionViewSpecSchema } from '../packages/runtime/solution-packages.js';

const view = {id:'locations',kind:'widget',title:'Locations',objectType:'Site',columns:['lat','lon'],
  widget:{name:'map',bindings:{latitude:'lat',longitude:'lon'},refreshSeconds:10}};

test('Workshop only accepts declarative bindings to explicit columns', () => {
  assert.equal(solutionViewSpecSchema.parse(view).widget?.name, 'map');
  for (const invalid of [{action:'Mutate'}, {columns:['lat']}, {widget:undefined}, {kind:'list'},
    ...[{name:'https://invalid'}, {entry:'arbitrary.js'}, {bindings:{}}, {refreshSeconds:0}]
      .map(changes=>({widget:{...view.widget,...changes}}))]) {
    assert.equal(solutionViewSpecSchema.safeParse({...view,...invalid}).success,false);
  }
});

test('Widget projections only contain explicitly bound columns and the expected object type', async () => {
  const {widgetRows} = await import(resolve('apps/ontology-workbench/widget-host.js'));
  const ref = {type:'Site',id:'s1'};
  const rows = widgetRows(view, [{ref,revision:1,properties:{lat:0,lon:10,secret:123}},
    {ref:{type:'Person',id:'p1'},properties:{lat:1,lon:2}}]);
  assert.deepEqual(rows,[{ref,revision:1,fields:{latitude:0,longitude:10}}]);
  rows[0]!.ref.id = 'changed';
  assert.equal(ref.id,'s1');
});

test('Installed widgets retain trusted bindings and disappear when a bound field is hidden', async () => {
  const { installedSolutionViews } = await import('../packages/runtime/solution-views.js');
  const db = {withOwner: (_owner: string, fn: () => unknown) => fn(),
    query: async () => ({rows:[{id:'1', solution_id:'example', views:[view]}]})};
  let hidden = '';
  const access = {principal:{owner:'test'},requireReadScope(){},canRead:()=>true,
    describe:()=>({actionTypes:[],objectTypes:[{apiName:'Site',properties:{lat:{},lon:{}}}]}),
    cellVisibility:(_:unknown,__:string,key:string)=>({visible:key!==hidden})};
  const read = () => installedSolutionViews(db as never, access as never, {document:{id:'test'}} as never);
  assert.deepEqual((await read()).items[0]?.views[0]?.widget,view.widget);
  hidden = 'lat';
  assert.equal((await read()).items.length,0);
});

test('Wasm requires explicit trusted-host activation and does not allow JS eval', async t => {
  const {default:express} = await import('express');
  const {readConfig} = await import('../packages/core/config.js');
  const {mountOntologyWorkbench} = await import('../apps/gateway/ontology-workbench.js');
  const config = readConfig({DATABASE_URL:'postgres://postgres:synthetic-only@127.0.0.1:5432/postgres',
    EIGOS_AUTH_MODE:'development', EIGOS_DEV_TOKEN:'widget-host-test-'.repeat(3)});
  for (const wasm of [false,true]) {
    const app=express();
    mountOntologyWorkbench(app,config,async()=>({owner:'synthetic',scopes:[]}), 'WidgetFixture', wasm ? {wasm} : {});
    const server=app.listen(0,'127.0.0.1');
    await once(server,'listening');
    t.after(()=>{server.close();});
    const addr=server.address();
    assert(addr && typeof addr !== 'string');
    const response=await fetch('http://127.0.0.1:'+addr.port+'/workbench/');
    const policy=response.headers.get('content-security-policy')!;
    assert.equal(policy.includes("'wasm-unsafe-eval'"),wasm);
    assert.equal(policy.includes("'unsafe-eval'"),false);
    assert.match(policy,/connect-src 'self';/);
  }
});
