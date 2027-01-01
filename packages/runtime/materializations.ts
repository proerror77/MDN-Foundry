import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, LimitExceededError, NotFound, digest } from '../core/identity.js';
import type { ObjectData, ObjectRef } from '../ontology/schema.js';
import type { Database } from './database.js';
import type { Access } from './access.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { scopedViewTables } from './scoped-view-tables.js';

export interface MaterializedObjectProvenance {
  revision: number;
  historySequence?: string;
  operation?: string;
  source?: string;
  requestId?: string;
  taskId?: string;
  indexTx?: string;
  observedAt?: string;
  release?: string;
}
export type MaterializedObjectData = ObjectData & { provenance?: MaterializedObjectProvenance };

export const materializationInputSchema=z.strictObject({requestId:z.string().min(1).max(128),name:z.string().min(1).max(200),types:z.array(z.string().min(1)).min(1).max(100)});
export async function initializeMaterializations(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.materializations (
    id uuid PRIMARY KEY, owner text NOT NULL, request_id text NOT NULL, digest text NOT NULL,
    release text NOT NULL REFERENCES ${db.schema}.releases(digest), name text NOT NULL,
    types jsonb NOT NULL, captured_at timestamptz NOT NULL DEFAULT now(), UNIQUE(owner,request_id));
    CREATE TABLE IF NOT EXISTS ${db.schema}.materialized_objects (
      materialization_id uuid NOT NULL REFERENCES ${db.schema}.materializations(id),
      type text NOT NULL,id text NOT NULL,revision bigint NOT NULL,properties jsonb NOT NULL,
      PRIMARY KEY(materialization_id,type,id));
    ALTER TABLE ${db.schema}.materialized_objects ADD COLUMN IF NOT EXISTS provenance jsonb;
    CREATE TABLE IF NOT EXISTS ${db.schema}.materialized_links (
      materialization_id uuid NOT NULL REFERENCES ${db.schema}.materializations(id),
      type text NOT NULL,from_type text NOT NULL,from_id text NOT NULL,to_type text NOT NULL,to_id text NOT NULL,
      properties jsonb,
      PRIMARY KEY(materialization_id,type,from_type,from_id,to_type,to_id));
    ALTER TABLE ${db.schema}.materialized_links ADD COLUMN IF NOT EXISTS properties jsonb;`);
}
const referenceKey=(ref:ObjectRef)=>JSON.stringify([ref.type,ref.id]);
export class Materializations {
  constructor(private readonly db:Database) {}
  private async header(access:Access,model:PublishedOntology,id:string) {
    z.uuid().parse(id);
    await access.refresh(undefined,[model.document.id]);
    const scopes=[...access.readableScopes];
    if(!scopes.length)throw new NotFound('Materialization is unavailable');
    const header=(await this.db.query(`SELECT id,owner,release,name,types,captured_at FROM ${this.db.schema}.materializations WHERE id=$1 AND owner=ANY($2::text[])`,[id,scopes])).rows[0];
    if(!header)throw new NotFound('Materialization is unavailable');
    if(header.release!==model.release)throw new Conflict('Materialization belongs to another publication');
    return header;
  }
  async capture(access:Access,model:PublishedOntology,raw:unknown) {
    const input=materializationInputSchema.parse(raw);
    if(model.scenario)throw new Conflict('Materialization requires live resolved objects');
    const types=[...new Set(input.types)].sort(),fingerprint=digest({name:input.name,types,release:model.release});
    types.forEach(type=>{model.object(type);access.read(model,type);});
    return this.db.withOwner(access.actorOwner,async()=>this.db.transaction(async client=>{
      await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ',[],client);
      await access.refresh(client,[model.document.id]);
      access.requireWriteScope(access.principal.owner,model.document.id);
      const graph=new Objects(this.db,model,access,client),id=randomUUID();
      const inserted=await this.db.query(`INSERT INTO ${this.db.schema}.materializations(id,owner,request_id,digest,release,name,types)
        VALUES($1,$2,$3,$4,$5,$6,$7) ON CONFLICT(owner,request_id) DO NOTHING RETURNING id`,[id,access.principal.owner,input.requestId,fingerprint,model.release,input.name,JSON.stringify(types)],client);
      if(!inserted.rowCount){
        const previous=(await this.db.query(`SELECT id,digest FROM ${this.db.schema}.materializations WHERE owner=$1 AND request_id=$2`,[access.principal.owner,input.requestId],client)).rows[0]!;
        if(previous.digest!==fingerprint)throw new Conflict('Materialization request ID has different input');
        return {id:String(previous.id)};
      }
      const included=new Set<string>();
      for(const type of types){
        const typeScopes=[...graph.readScopesForTypes([type])];
        let cursor:string|undefined;
        do{
          const page=await graph.query({type,limit:100,cursor});
          for(const object of page.items){
            if(included.size>=10000)throw new LimitExceededError('Materialization exceeds 10000 objects; narrow the selected types', { details: { limit: 10000 } });
            included.add(referenceKey(object.ref));
          }
          if(page.items.length&&typeScopes.length){
            // Retain original policy fields even when hidden. Exports evaluate the complete historical row.
            const args:unknown[]=[id,model.projection,typeScopes,JSON.stringify(page.items.map(item=>item.ref)),model.document.id];
            const tables=scopedViewTables(this.db,model,graph.scenarioOwner,typeScopes,args,[type]);
            const withPrefix=tables.prefix?`${tables.prefix.trimEnd()}, `:'WITH ';
            await this.db.query(`${withPrefix}selected_objects AS (
              SELECT DISTINCT ON (o.type,o.id) o.owner,o.type,o.id,o.revision,o.properties
              FROM ${tables.objects} o
              JOIN jsonb_to_recordset($4::jsonb) AS selected(type text,id text) ON selected.type=o.type AND selected.id=o.id
              WHERE o.projection=$2 AND o.owner=ANY($3::text[])
              ORDER BY o.type,o.id,array_position($3::text[],o.owner)
            )
            INSERT INTO ${this.db.schema}.materialized_objects(materialization_id,type,id,revision,properties,provenance)
            SELECT $1,o.type,o.id,o.revision,o.properties,
              COALESCE(prov.provenance, jsonb_build_object('revision', o.revision))
            FROM selected_objects o
            LEFT JOIN LATERAL (
              SELECT jsonb_strip_nulls(jsonb_build_object(
                'revision', o.revision,
                'historySequence', h.sequence::text,
                'operation', h.operation,
                'source', h.source,
                'requestId', h.request_id,
                'taskId', h.task_id,
                'indexTx', COALESCE(h.index_tx, CASE WHEN h.executor_kind = 'indexer' THEN h.request_id ELSE NULL END),
                'observedAt', h.observed_at,
                'release', h.release
              )) AS provenance
              FROM ${this.db.schema}.edit_history h
              JOIN ${this.db.schema}.releases r ON r.digest=h.release
              WHERE r.body->>'id'=$5 AND h.owner=o.owner AND h.type=o.type AND h.id=o.id
              ORDER BY h.sequence DESC LIMIT 1
            ) prov ON true`,args,client);
          }
          cursor=page.cursor;
        }while(cursor);
      }
      // Filter candidate links by included endpoints directly in SQL across readable scopes.
      const linkScopes=[...graph.effectiveReadScopes];
      const args:unknown[]=[model.projection,linkScopes,types,id];
      const tables=scopedViewTables(this.db,model,graph.scenarioOwner,linkScopes,args,types);
      const links=linkScopes.length?(await this.db.query(`${tables.prefix}SELECT DISTINCT ON (l.type,l.from_type,l.from_id,l.to_type,l.to_id)
        l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.properties
        FROM ${tables.links} l
        JOIN ${this.db.schema}.materialized_objects mf ON mf.materialization_id=$4 AND mf.type=l.from_type AND mf.id=l.from_id
        JOIN ${this.db.schema}.materialized_objects mt ON mt.materialization_id=$4 AND mt.type=l.to_type AND mt.id=l.to_id
        WHERE l.projection=$1 AND l.owner=ANY($2::text[]) AND l.from_type=ANY($3::text[]) AND l.to_type=ANY($3::text[])
        ORDER BY l.type,l.from_type,l.from_id,l.to_type,l.to_id,array_position($2::text[],l.owner)
        LIMIT 100001`,args,client)).rows:[];
      if(links.length>100000)throw new LimitExceededError('Materialization exceeds 100000 relationships; narrow the selected types', { details: { limit: 100000 } });
      const checkedLinkTypes=new Set<string>();
      const visibleLinks:typeof links=[];
      for(const link of links){
        const linkType=String(link.type);
        if(!checkedLinkTypes.has(linkType)){
          access.definition(model,'link',linkType);
          checkedLinkTypes.add(linkType);
        }
        const linkDef=model.links.get(linkType);
        if(!access.canSeeModelData(linkDef?.classification))continue;
        access.observeClassification(linkDef?.classification);
        visibleLinks.push(link);
      }
      for(let start=0;start<visibleLinks.length;start+=1000){
        await this.db.query(`INSERT INTO ${this.db.schema}.materialized_links(materialization_id,type,from_type,from_id,to_type,to_id,properties)
          SELECT $1,type,from_type,from_id,to_type,to_id,properties
          FROM jsonb_to_recordset($2::jsonb) AS input(type text,from_type text,from_id text,to_type text,to_id text,properties jsonb)`,[id,JSON.stringify(visibleLinks.slice(start,start+1000))],client);
      }
      await access.refresh(client,[model.document.id]);
      return {id};
    }));
  }
  async read(access:Access,model:PublishedOntology,id:string,cursor?:string) {
    return this.db.withOwner(access.actorOwner,async()=>{
      const header=await this.header(access,model,id);
      let offset = 0;
      if (cursor !== undefined) {
        try {
          const token = JSON.parse(Buffer.from(cursor, 'base64url').toString());
          offset = z.strictObject({ id: z.literal(id), offset: z.number().int().positive() }).parse(token).offset;
        } catch {
          throw new InvalidInput('Invalid materialization cursor');
        }
      }
      // Snapshot rows are immutable. Advance by rows scanned, including filtered rows,
      // without embedding their object keys in the continuation token.
      const rows = (await this.db.query(`SELECT type,id,revision,properties,provenance
        FROM ${this.db.schema}.materialized_objects WHERE materialization_id=$1
        ORDER BY type COLLATE "C",id COLLATE "C" OFFSET $2 LIMIT 101`, [id, offset])).rows;
      const pageRows=rows.slice(0,100);
      const graph=new Objects(this.db,model,access),items:MaterializedObjectData[]=[];
      const refs=pageRows.map(row=>({type:String(row.type),id:String(row.id)}));
      const accessible=await graph.batchCheckLiveReadable(refs);
      for(const row of pageRows){
        const ref={type:String(row.type),id:String(row.id)};
        if(!accessible.has(referenceKey(ref)))continue;
        const properties=graph.maskSnapshot(ref,row.properties);
        if(!properties)continue;
        const provenance=row.provenance as MaterializedObjectProvenance|null|undefined;
        items.push({ref,revision:Number(row.revision),properties,...(provenance?{provenance}:{})});
      }
      await access.refresh(undefined,[model.document.id]);
      const next = rows.length > pageRows.length
        ? Buffer.from(JSON.stringify({ id, offset: offset + pageRows.length })).toString('base64url')
        : undefined;
      // The response names the publication even when there are no visible rows.
      access.observeRequestClassification(model.document.classification);
      return {id,name:header.name,release:header.release,capturedAt:header.captured_at,items,cursor:next};
    });
  }
  async links(access:Access,model:PublishedOntology,id:string,after=0) {
    z.number().int().min(0).parse(after);
    return this.db.withOwner(access.actorOwner,async()=>{
      await this.header(access,model,id);
      const rows=(await this.db.query(`SELECT l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.properties AS link_properties,f.properties AS from_properties,t.properties AS to_properties
        FROM ${this.db.schema}.materialized_links l
        JOIN ${this.db.schema}.materialized_objects f ON f.materialization_id=l.materialization_id AND f.type=l.from_type AND f.id=l.from_id
        JOIN ${this.db.schema}.materialized_objects t ON t.materialization_id=l.materialization_id AND t.type=l.to_type AND t.id=l.to_id
        WHERE l.materialization_id=$1 ORDER BY l.type,l.from_type,l.from_id,l.to_type,l.to_id OFFSET $2 LIMIT 101`,[id,after])).rows;
      const pageRows=rows.slice(0,100);
      const graph=new Objects(this.db,model,access),items=[];
      const checkedLinkTypes=new Set<string>();
      const endpoints:ObjectRef[]=[];
      for(const row of pageRows){
        if(!checkedLinkTypes.has(row.type)){
          access.definition(model,'link',row.type);
          checkedLinkTypes.add(row.type);
        }
        endpoints.push({type:String(row.from_type),id:String(row.from_id)},{type:String(row.to_type),id:String(row.to_id)});
      }
      const accessible=await graph.batchCheckLiveReadable(endpoints);
      for(const row of pageRows){
        const linkType=String(row.type);
        const linkDef=model.links.get(linkType);
        if(!access.canSeeModelData(linkDef?.classification))continue;
        const from={type:row.from_type as string,id:row.from_id as string},to={type:row.to_type as string,id:row.to_id as string};
        if(!accessible.has(referenceKey(from))||!accessible.has(referenceKey(to)))continue;
        if(!graph.maskSnapshot(from,row.from_properties)||!graph.maskSnapshot(to,row.to_properties))continue;
        access.observeClassification(linkDef?.classification);
        const rawProps=row.link_properties as Record<string,unknown>|null|undefined;
        const declaredProps=linkDef?.properties??{};
        let properties:Record<string,unknown>|undefined;
        if(rawProps&&Object.keys(declaredProps).length){
          const maskedProps:Record<string,unknown>={};
          for(const [propName,propDef] of Object.entries(declaredProps)){
            if(!Object.hasOwn(rawProps,propName))continue;
            if(!access.canSeeModelData(propDef.classification)){
              maskedProps[propName]=null;
              continue;
            }
            access.observeClassification(propDef.classification);
            maskedProps[propName]=rawProps[propName];
          }
          if(Object.keys(maskedProps).length)properties=maskedProps;
        }
        items.push({type:linkType,from,to,...(properties?{properties}:{})});
      }
      await access.refresh(undefined,[model.document.id]);
      return {items,cursor:rows.length>100?after+100:undefined};
    });
  }
}
