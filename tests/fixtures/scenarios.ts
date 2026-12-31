import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { Ontology } from '../../packages/ontology/model.js';
import type { OntologyDocument } from '../../packages/ontology/schema.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../../packages/ontology/scenario-definition.js';
import { Access, businessGrants, setGrants } from '../../packages/runtime/access.js';
import { assembleRuntime } from '../../packages/runtime/assembly.js';
import { Database } from '../../packages/runtime/database.js';
import { initializeDatabase } from '../../packages/runtime/schema.js';
import type { RuntimeExtensions } from '../../packages/runtime/extensions.js';
import type { InstalledRuntime } from '../../packages/runtime/installation.js';
import { Metadata } from '../../packages/runtime/metadata.js';

export const principal = {owner:'scenario-fixture-owner',clientId:'original-pa',scopes:['ontology:read','ontology:write','tasks:read','tasks:write']};
const text = {description:'Synthetic field',schema:{type:'string'},required:true};
export const document = new Ontology({
  id:'ScenarioFixture',version:'1',interfaceTypes:[scenarioInterface],dataSources:[],functionTypes:[],
  objectTypes:[...['TestRecord','TestEndpoint'].map(type => ({apiName:type,displayName:type,description:'Domain-neutral fixture',
    primaryKey:'id',titleProperty:'name',properties:{id:text,name:text},interfaces:{}})),scenarioObjectType],
  actionTypes:scenarioReviewDefinitions,
  linkTypes:[{apiName:'TestRecordEndpoint',description:'Synthetic single-valued endpoint',
    from:{type:'TestRecord',name:'endpoint',cardinality:'one'},to:{type:'TestEndpoint',name:'records',cardinality:'many'}}],
}).document;

export async function fixture(definition: OntologyDocument = document, extensions: RuntimeExtensions = {}) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname,'127.0.0.1');
  assert.equal(new URL(url).password,'synthetic-only');
  const db = new Database(url,'eigos_scenarios_'+randomUUID().replaceAll('-',''));
  const close = async () => { try { await db.query('DROP SCHEMA IF EXISTS '+db.schema+' CASCADE'); } finally { await db.close(); } };
  try {
    await initializeDatabase(db);
    const metadata = new Metadata(db,definition.id);
    const capabilities: InstalledRuntime = { ...assembleRuntime(db,new Ontology(definition).resolvedDocument.functionTypes,
      new Map(),new Map(),extensions),projectTaskResult:result=>result };
    await setGrants(db,'scenario-fixture-publisher',[{resource:definition.id,permission:'manage_definition'}]);
    const publisher = await Access.load(db,{owner:'scenario-fixture-publisher',scopes:[]});
    const model = await metadata.publish(definition,capabilities,publisher);
    await setGrants(db,principal.owner,businessGrants(model));
    return {db,metadata,capabilities,model,actions:capabilities.actions,access:await Access.load(db,principal),close};
  } catch (error) { await close();throw error; }
}
