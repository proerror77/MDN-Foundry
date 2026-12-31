import { randomUUID } from 'node:crypto';
import assert from 'node:assert/strict';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Access,businessGrants,setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import type { RuntimeExtensions } from '../packages/runtime/extensions.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';

export const principal = {owner:'platform-owner',scopes:['ontology:read','ontology:write','tasks:read','tasks:write']};
const definition: OntologyDocument = {
  id:'PlatformFixture',version:'1',objectTypes:[{apiName:'TestRecord',displayName:'Record',description:'Test record',
    primaryKey:'id',titleProperty:'name',properties:{
      id:{description:'ID',schema:{type:'string'},required:true},name:{description:'Name',schema:{type:'string'},required:true},
    },interfaces:{}}],
  interfaceTypes:[],linkTypes:[],actionTypes:[],functionTypes:[{
    apiName:'ReadInventory',description:'Synthetic inventory',parameters:{type:'object'},returns:{type:'object'},source:'TestInventory',
  }],dataSources:[{apiName:'TestInventory',objectType:'TestRecord',function:'ReadInventory',properties:{id:'id',name:'name'}}],
};
export function platformRuntime(db:Database,extensions:RuntimeExtensions={}) {
  return assembleRuntime(db,definition.functionTypes,new Map([['ReadInventory',async()=>({})]]),
    new Map([['TestInventory',{async assertCurrent(){},async apply(){throw new Error('Unexpected Source projection');}}]]),extensions);
}

export async function fixture() {
  const url=process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname,'127.0.0.1');
  assert.equal(new URL(url).password,'synthetic-only');
  const schema='eigos_platform_'+randomUUID().replaceAll('-','');
  const db=new Database(url,schema);
  const close=async()=>{try{await db.query('DROP SCHEMA IF EXISTS '+db.schema+' CASCADE');}finally{await db.close();}};
  try {
    await initializeDatabase(db);
    const metadata=new Metadata(db,definition.id),capabilities=platformRuntime(db);
    await setGrants(db,'publisher',[{resource:definition.id,permission:'manage_definition'}]);
    const publisher=await Access.load(db,{owner:'publisher',scopes:[]});
    const model=await metadata.publish(definition,capabilities,publisher);
    await setGrants(db,principal.owner,businessGrants(model));
    const access=await Access.load(db,principal);
    return {db,schema,metadata,capabilities,publisher,model,access,close};
  }catch(error){await close();throw error;}
}
