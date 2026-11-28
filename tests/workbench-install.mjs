import assert from 'node:assert/strict';
import {execFileSync, spawn} from 'node:child_process';
import {randomUUID} from 'node:crypto';
import {once} from 'node:events';
import {mkdtemp, readFile, rm, writeFile} from 'node:fs/promises';
import {createServer} from 'node:http';
import {tmpdir} from 'node:os';
import {join, resolve} from 'node:path';
import {pathToFileURL} from 'node:url';
import {setTimeout as delay} from 'node:timers/promises';
import pg from 'pg';
import {chromium} from 'playwright-core';
import {exportJWK, generateKeyPair, SignJWT} from 'jose';

const url = process.env.EIGOS_TEST_DATABASE_URL;
assert.equal(new URL(url).hostname, '127.0.0.1');
assert.equal(new URL(url).password, 'synthetic-only');
const root = await mkdtemp(join(tmpdir(), 'foundry-workbench-'));
const schema = 'eigos_workbench_' + randomUUID().replaceAll('-', '');
const db = new pg.Client({connectionString:url});
const issuer = createServer();
let gateway, browser;
const env = {...process.env, DATABASE_URL:url, EIGOS_PG_SCHEMA:schema,
  EIGOS_SOLUTION_MANIFEST:join(root,'installation.json'), HOST:'127.0.0.1', EIGOS_AUTH_MODE:'jwt'};
const engine = join(root,'node_modules/@mdn-foundry/engine');
const load = (path) => import(pathToFileURL(path).href);
const cli = (...args) => execFileSync(process.execPath,[join(engine,'apps/engine.js'),...args],{cwd:root,env,encoding:'utf8'});
async function listen(server){
  server.listen(0,'127.0.0.1');
  await once(server,'listening');
  return 'http://127.0.0.1:'+server.address().port;
}
async function verifyCachedUpgrade(browser, gatewayUrl) {
  let upgraded=false, legacyFetches=0;
  const site=createServer(async(req,res)=>{
    if(!upgraded && req.url==='/workbench/'){
      res.setHeader('Content-Type','text/html');
      res.setHeader('Cache-Control','no-cache');
      res.end('<script type="module" src="/workbench/app.js"></script>');
    }else if(!upgraded && req.url==='/workbench/app.js'){
      legacyFetches++;
      res.setHeader('Content-Type','text/javascript');
      res.setHeader('Cache-Control','public, max-age=14400');
      res.end('const $ = document.querySelector.bind(document); window.legacyWorkbench = true;');
    }else{
      const response=await fetch(new URL(req.url,gatewayUrl));
      res.writeHead(response.status,{'Content-Type':response.headers.get('content-type') ?? 'text/plain'});
      res.end(Buffer.from(await response.arrayBuffer()));
    }
  });
  const origin=await listen(site), page=await browser.newPage(), errors=[];
  page.on('pageerror',e=>errors.push(e.message));
  try {
    await page.goto(origin+'/workbench/');
    assert.equal(await page.evaluate(()=>window.legacyWorkbench),true);
    upgraded=true;
    await page.reload();
    await page.locator('#welcome-connect').click();
    await page.locator('#login[open]').waitFor({timeout:5000});
    assert.equal(legacyFetches,1);assert.deepEqual(errors,[]);
  } finally {await page.close();await new Promise(done=>site.close(done));}
}
async function start(){
  gateway=spawn(process.execPath,[join(engine,'apps/engine.js'),'gateway'],{cwd:root,env,stdio:['ignore','pipe','pipe']});
  let log=''; gateway.stdout.on('data',chunk=>log+=chunk); gateway.stderr.on('data',chunk=>log+=chunk);
  for(let i=0;i<100;i++){
    if(gateway.exitCode!==null) throw new Error(log);
    if(await fetch(env.PUBLIC_URL+'/health').then(r=>r.ok,()=>false)) return;
    await delay(100);
  }
  throw new Error('Gateway did not become ready: '+log);
}
async function stop(){
  if(gateway && gateway.exitCode===null && gateway.signalCode===null){
    const exited=once(gateway,'exit');gateway.kill();await exited;
  }
}
try {
  await db.connect();
  const packs=resolve('dist/packs');
  const manifest=JSON.parse(await readFile(join(packs,'manifest.json'),'utf8'));
  await writeFile(join(root,'package.json'),JSON.stringify({private:true,type:'module'}));
  const archives=Object.keys(manifest.artifacts).filter(name=>name.endsWith('.tgz')).map(name=>join(packs,name));
  execFileSync('npm',['install','--ignore-scripts','--no-audit','--no-fund',...archives],{cwd:root});
  const {Ontology}=await load(join(engine,'packages/ontology/model.js'));
  const model=new Ontology({id:'CustomerLab',version:'1',objectTypes:[],linkTypes:[],interfaceTypes:[],functionTypes:[],actionTypes:[],dataSources:[]});
  await writeFile(join(root,'definition.json'),JSON.stringify({format:'eigos-ontology-package-v1',ontology:'CustomerLab',version:'1',digest:model.digest,document:model.document}));
  await writeFile(env.EIGOS_SOLUTION_MANIFEST,JSON.stringify({format:'ontology-installation-v1',definition:'definition.json',definitionDigest:model.digest,allowReviewedDefinitions:true}));
  const keys=await generateKeyPair('RS256'), jwk={...await exportJWK(keys.publicKey),kid:'workbench',alg:'RS256'};
  issuer.on('request',(_req,res)=>{res.setHeader('Content-Type','application/json');res.end(JSON.stringify({keys:[jwk]}));});
  env.OAUTH_ISSUER=await listen(issuer)+'/';env.OAUTH_JWKS_URL=env.OAUTH_ISSUER+'jwks';env.OAUTH_AUDIENCE='customer-gateway';
  const portProbe=createServer();env.PUBLIC_URL=await listen(portProbe);env.PORT=new URL(env.PUBLIC_URL).port;
  await new Promise(resolve=>portProbe.close(resolve));
  cli('initialize');const baseline=JSON.parse(cli('publish'));await start();
  browser=await chromium.launch({executablePath:process.env.WORKBENCH_CHROME || undefined,headless:true});
  await verifyCachedUpgrade(browser,env.PUBLIC_URL);
  const {OntologyClient}=await load(join(root,'node_modules/@mdn-foundry/sdk/sdk/index.js'));
  const errors=[];
  async function actor(name,role){
    const token=await new SignJWT({scope:'ontology:read ontology:write',tenant_id:'customer',client_id:'workbench'})
      .setProtectedHeader({alg:'RS256',kid:jwk.kid}).setIssuer(env.OAUTH_ISSUER).setAudience(env.OAUTH_AUDIENCE)
      .setSubject(name).setIssuedAt().setExpirationTime('10m').sign(keys.privateKey);
    const identity=await fetch(env.PUBLIC_URL+'/identity',{headers:{Authorization:'Bearer '+token}});
    assert.equal(identity.status,200);const {owner}=await identity.json();cli(role,owner);
    const context=await browser.newContext(), page=await context.newPage();
    page.setDefaultTimeout(7000);page.on('pageerror',e=>errors.push(e.message));
    const sdk=new OntologyClient({baseUrl:env.PUBLIC_URL,ontology:'CustomerLab',token});
    await page.goto(env.PUBLIC_URL+'/workbench/');
    const scripts=await page.locator('script[src]').evaluateAll(nodes=>nodes.map(n=>new URL(n.src).pathname));
    assert.equal(scripts.length,2);
    for (const [i,file] of ['core.js','app.js'].entries()){
      assert.match(scripts[i],/^\/workbench\/build\/[a-f0-9]{40,64}\//);
      const asset=await fetch(env.PUBLIC_URL+scripts[i]);
      assert.equal(asset.status,200);
      assert.equal(await asset.text(),await fetch(env.PUBLIC_URL+'/workbench/'+file).then(r=>r.text()));
    }
    assert.equal(await page.locator('#ontology-name').inputValue(),'CustomerLab');
    assert.equal(await page.getByRole('button',{name:'排程',exact:true}).count(),0);
    await page.locator('#welcome-connect').click();
    await page.locator('#login input[type=password]').fill(token);
    await page.locator('#login').getByRole('button',{name:'连接',exact:true}).click();
    await page.locator('#definition-status[data-release="'+baseline.release+'"]').waitFor();
    return {page,sdk,owner};
  }
  const editor=await actor('modeler','grant-modeler'), reviewer=await actor('reviewer','grant-reviewer');
  assert.notEqual(editor.owner,reviewer.owner);
  const page=editor.page, press=(p,name)=>p.getByRole('button',{name,exact:true}).click();
  await press(page,'本体建模');await press(page,'添加定义');
  await page.getByLabel('API 名称',{exact:true}).fill('Asset');
  await press(page,'添加属性');
  await page.getByLabel('属性名称',{exact:true}).fill('serialNumber');
  await page.locator('#editor').getByLabel('说明',{exact:true}).fill('Customer asset serial number');
  await press(page,'应用到草稿');
  await page.locator('#main .toolbar select').first().selectOption('linkTypes');
  await press(page,'添加定义');await page.getByLabel('API 名称',{exact:true}).fill('AssetHierarchy');
  await page.getByLabel('导航名称',{exact:true}).nth(0).fill('children');
  await page.getByLabel('导航名称',{exact:true}).nth(1).fill('parents');
  await press(page,'保存为提案');await page.getByLabel('本体版本').fill('2');
  await page.getByLabel('提案名称').fill('Asset hierarchy');await press(page,'保存提案');
  const preparing=page.waitForResponse(r=>r.url().endsWith('/prepare_branch'));
  await press(page,'准备候选');
  const prepared=await preparing;assert.equal(prepared.status(),200,await prepared.text());
  await page.getByRole('cell',{name:'submitted',exact:true}).waitFor();
  const denied=page.waitForResponse(r=>r.url().endsWith('/review_branch'));
  await press(page,'审核候选');assert.equal((await denied).status(),403);
  assert.equal((await editor.sdk.describe()).version,'1');
  const review=reviewer.page;await press(review,'本体建模');await press(review,'提案列表');
  await review.getByRole('cell',{name:'Asset hierarchy',exact:true}).click();
  const early=review.waitForResponse(r=>r.url().endsWith('/merge_branch'));
  await press(review,'激活已审核发布');assert.equal((await early).status(),409);
  assert.equal((await reviewer.sdk.describe()).version,'1');
  const approval=review.waitForResponse(r=>r.url().endsWith('/review_branch'));
  await press(review,'审核候选');assert.equal((await approval).status(),200);
  await review.getByRole('cell',{name:'approved',exact:true}).waitFor();
  const activation=review.waitForResponse(r=>r.url().endsWith('/merge_branch'));
  await press(review,'激活已审核发布');
  const result=await (await activation).json();assert.equal(result.state,'merged');
  await review.locator('#definition-status[data-release="'+result.release+'"]').waitFor();
  await review.locator('#editor').getByRole('button',{name:'关闭'}).click();
  await review.getByRole('cell',{name:'serialNumber',exact:true}).waitFor();
  const advanced=review.locator('#main details').filter({has:review.getByText('完整定义与高级约束',{exact:true})});
  await advanced.locator('summary').click();
  const asset=JSON.parse(await advanced.locator('textarea').inputValue());
  const serial=asset.properties.serialNumber;
  serial.schema={type:'string',pattern:'^[A-Z]+$',maxLength:30};
  serial.classification={sensitivity:'CONFIDENTIAL',compartments:[]};
  serial.format={kind:'text'};
  await advanced.locator('textarea').fill(JSON.stringify(asset));
  await press(review,'应用定义内容');
  await review.getByRole('row').filter({has:review.getByRole('cell',{name:'serialNumber',exact:true})}).getByRole('button',{name:'编辑'}).click();
  await review.locator('#editor').getByLabel('说明',{exact:true}).fill('Updated description');
  await press(review,'应用到草稿');
  await press(review,'保存为提案');
  const saved=review.waitForRequest(r=>r.url().endsWith('/create_branch'));
  await press(review,'保存提案');
  const draft=(await saved).postDataJSON();
  assert.equal(draft.baseRelease,result.release);
  assert.deepEqual(draft.body.objectTypes.find(t=>t.apiName==='Asset').properties.serialNumber,{...serial,description:'Updated description'});
  await stop();
  const installation=JSON.parse(await readFile(env.EIGOS_SOLUTION_MANIFEST,'utf8'));
  await writeFile(env.EIGOS_SOLUTION_MANIFEST,JSON.stringify({...installation,allowReviewedDefinitions:false}));
  assert.throws(()=>execFileSync(process.execPath,[join(engine,'apps/engine.js'),'gateway'],
    {cwd:root,env,stdio:'pipe',timeout:5000}),/Activate the definition selected/);
  await writeFile(env.EIGOS_SOLUTION_MANIFEST,JSON.stringify(installation));
  await start();
  await page.reload();
  await page.locator('#definition-status[data-release="'+result.release+'"]').waitFor();
  const live=await editor.sdk.describe(),receipt=await editor.sdk.service('workbench_access',{});
  assert.equal(receipt.release,result.release);assert.notEqual(result.release,baseline.release);
  assert.equal(live.id,'CustomerLab');assert.equal(live.version,'2');assert.equal(receipt.version,live.version);
  assert.ok(live.objectTypes.find(type=>type.apiName==='Asset')?.properties.serialNumber);
  assert.ok(live.linkTypes.some(link=>link.apiName==='AssetHierarchy' && link.from.type==='Asset' && link.to.type==='Asset'));
  assert.deepEqual(errors,[]);
  console.log(JSON.stringify({ontology:live.id,version:live.version,workbenchRelease:result.release,sdkRelease:receipt.release,modelerReview:403,restart:true}));
} finally {
  await browser?.close();await stop();issuer.close();
  await db.query('DROP SCHEMA IF EXISTS "'+schema+'" CASCADE');await db.end();await rm(root,{recursive:true,force:true});
}
