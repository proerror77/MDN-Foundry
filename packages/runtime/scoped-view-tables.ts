import { processLogTarget } from '../ontology/process-definition.js';
import type { Database } from './database.js';
import type { PublishedOntology } from './published-ontology.js';

function processReleasesCte(db: Database, releaseParam: string) {
  return `process_releases AS (
    SELECT digest,prepared_from FROM ${db.schema}.releases WHERE digest=${releaseParam}
    UNION ALL SELECT r.digest,r.prepared_from FROM ${db.schema}.releases r JOIN process_releases p ON r.digest=p.prepared_from
  )`;
}

function stateChangedExpr(propertyExpr: string) {
  const before = `h.before_values->${propertyExpr}`, after = `h.after_values->${propertyExpr}`;
  return `${before} IS DISTINCT FROM ${after}
    AND (${before} IS NULL OR jsonb_typeof(${before}) IN('string','null'))
    AND (${after} IS NULL OR jsonb_typeof(${after}) IN('string','null'))`;
}

function multiScopeProcessLogTables(
  db: Database,
  model: PublishedOntology,
  scopes: readonly string[],
  values: unknown[],
  base: { prefix: string; objects: string; links: string },
  types: readonly string[],
) {
  const logs = [...new Set(types)].flatMap(type => {
    const target = processLogTarget(model, type);
    return target ? [target] : [];
  });
  if (!logs.length) return base;
  const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
  const config = bind(JSON.stringify(logs));
  const objectTypes = bind([...new Set(logs.map(log => log.objectType))]);
  const projection = bind(model.projection);
  const scopesParam = bind([...scopes]);
  const release = bind(model.release);
  const prefix = base.prefix ? base.prefix.replace(/^WITH /, 'WITH RECURSIVE ').trimEnd() + ', ' : 'WITH RECURSIVE ';
  return {
    objects: 'process_view_objects',
    links: 'process_view_links',
    prefix: `${prefix}
      ${processReleasesCte(db, release)}, process_log_rows AS (
        SELECT ${projection}::text AS projection,h.owner,c.type,lpad(h.sequence::text,20,'0') AS id,1::bigint AS revision,
          c.link,c."objectType",h.id AS process_id,h.sequence,h.happened_at AS recorded_at,
          jsonb_build_object('id',lpad(h.sequence::text,20,'0'),'name',c."objectType"||'.'||c.property||' · '||h.sequence,
            'processId',h.id,'property',c.property,'oldState',h.before_values->c.property,'newState',h.after_values->c.property,
            'timestamp',coalesce(h.observed_at,h.happened_at),'recordedAt',h.happened_at,'sequence',h.sequence::text,
            'action',h.action,'requestId',h.request_id,'taskId',h.task_id,'source',h.source,'actor',h.actor,'release',h.release) AS properties
        FROM ${db.schema}.edit_history h JOIN process_releases r ON r.digest=h.release
        JOIN jsonb_to_recordset(${config}::jsonb) AS c(type text,"objectType" text,property text,link text) ON c."objectType"=h.type
        WHERE h.owner=ANY(${scopesParam}::text[]) AND h.type=ANY(${objectTypes}::text[]) AND h.operation<>'bitemporal_backfill' AND ${stateChangedExpr('c.property')}
      ), process_view_objects AS (
        SELECT projection,owner,type,id,revision,properties FROM ${base.objects}
        UNION ALL SELECT projection,owner,type,id,revision,properties FROM process_log_rows
      ), process_view_links AS (
        SELECT projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,from_scope,to_scope FROM ${base.links}
        UNION ALL SELECT projection,owner,link,type,id,"objectType",process_id,true,false,NULL::jsonb,NULL::text,NULL::text FROM process_log_rows
      ) `,
  };
}

export function scopedViewTables(
  db: Database,
  model: PublishedOntology,
  scenarioOwner: string,
  scopes: readonly string[],
  values: unknown[],
  types: readonly string[] = [],
  inline = false,
  liveScopes: readonly string[] = scopes,
) {
  if (!model.scenario) {
    return multiScopeProcessLogTables(
      db,
      model,
      liveScopes,
      values,
      { prefix: '', objects: `${db.schema}.objects`, links: `${db.schema}.links` },
      types,
    );
  }
  const unionScopes = [...scopes];
  const baseLiveScopes = [...liveScopes];
  values.push(model.scenario, model.projection, scenarioOwner, unionScopes, baseLiveScopes);
  const scenario = '$' + (values.length - 4);
  const projection = '$' + (values.length - 3);
  const scenOwner = '$' + (values.length - 2);
  const scopesParam = '$' + (values.length - 1);
  const liveScopesParam = '$' + values.length;
  const inlineView = inline ? 'NOT MATERIALIZED ' : '';
  return multiScopeProcessLogTables(
    db,
    model,
    baseLiveScopes,
    values,
    {
      objects: 'view_objects',
      links: 'view_links',
      prefix: `WITH view_objects AS ${inlineView}(
        SELECT o.projection,o.owner,o.type,o.id,o.revision,o.properties
        FROM ${db.schema}.objects o
        WHERE o.projection=${projection} AND o.owner=ANY(${liveScopesParam}::text[])
          AND NOT EXISTS(
            SELECT 1 FROM ${db.schema}.scenario_objects d
            WHERE ${scenOwner}=ANY(${scopesParam}::text[]) AND d.scenario_id=${scenario} AND d.owner=o.owner AND d.type=o.type AND d.id=o.id
          )
        UNION ALL
        SELECT ${projection}::text AS projection,d.owner,d.type,d.id,d.revision,d.properties
        FROM ${db.schema}.scenario_objects d
        WHERE ${scenOwner}=ANY(${scopesParam}::text[]) AND d.scenario_id=${scenario} AND d.owner=${scenOwner} AND d.properties IS NOT NULL
      ), link_deltas AS (
        SELECT d.* FROM ${db.schema}.scenario_links d
        WHERE ${scenOwner}=ANY(${scopesParam}::text[]) AND d.scenario_id=${scenario} AND d.owner=${scenOwner}
      ), view_links AS ${inlineView}(
        SELECT l.projection,l.owner,l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.single_from,l.single_to,l.properties,l.from_scope,l.to_scope
        FROM ${db.schema}.links l
        WHERE l.projection=${projection} AND l.owner=ANY(${liveScopesParam}::text[])
          AND NOT EXISTS(
            SELECT 1 FROM link_deltas d
            WHERE d.owner=l.owner AND d.type=l.type AND (
              (d.from_type,d.from_id,d.to_type,d.to_id)=(l.from_type,l.from_id,l.to_type,l.to_id)
              OR (NOT d.removed AND (
                (l.single_from AND (COALESCE(d.from_scope,d.owner),d.from_type,d.from_id)=(COALESCE(l.from_scope,l.owner),l.from_type,l.from_id))
                OR (l.single_to AND (COALESCE(d.to_scope,d.owner),d.to_type,d.to_id)=(COALESCE(l.to_scope,l.owner),l.to_type,l.to_id))
              ))
            )
          )
        UNION ALL
        SELECT ${projection}::text AS projection,d.owner,d.type,d.from_type,d.from_id,d.to_type,d.to_id,d.single_from,d.single_to,d.properties,d.from_scope,d.to_scope
        FROM link_deltas d WHERE NOT d.removed
      ) `,
    },
    types,
  );
}
