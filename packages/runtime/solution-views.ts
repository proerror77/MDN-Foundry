import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import { NotFound } from '../core/identity.js';
import { combineVisibility, pipelineVisibility, unknownVisibility } from './pipeline-visibility.js';
import type { PublishedOntology } from './metadata.js';
import type { SolutionInstallationRecord } from './solution-packages.js';

type InstalledViews = {
  id: string;
  solution_id: string;
  solution_version: string;
  views: SolutionInstallationRecord['details']['views'];
  pipelines: SolutionInstallationRecord['details']['pipelines'];
};

/** Expose the business UI for this scope without disclosing installation parameters or connection settings. */
async function readInstalledViews(db: Database, access: Access, model: PublishedOntology, id?: string, client?: Sql) {
  const owner = access.principal.owner;
  access.requireReadScope(owner);
  const rows = await db.withOwner(access.actorOwner, () => db.query<InstalledViews>(
    `SELECT id, solution_id, solution_version, details->'views' AS views, details->'pipelines' AS pipelines
     FROM ${db.schema}.solution_installations
     WHERE owner=$1 AND ontology=$2 AND state='installed' AND ($3::uuid IS NULL OR id=$3) ORDER BY solution_id, id`,
    [owner, model.document.id, id ?? null], client,
  ));
  const authorized = access.describe(model, true);
  const actions = new Map(authorized.actionTypes.map(action => [action.apiName, action]));
  const objects = new Map(authorized.objectTypes.map(type => [type.apiName, type]));
  const items = rows.rows.flatMap(row => {
    const views = (row.views ?? []).flatMap(view => {
      const type = objects.get(view.objectType);
      if (!type || !access.canRead(model, type.apiName)) return [];
      const visible = (column: string) => Object.hasOwn(type.properties, column) &&
        access.cellVisibility(model, type.apiName, column).visible;
      if (!Object.keys(view.where ?? {}).every(visible)) return [];
      const columns = (view.columns ?? Object.keys(type.properties)).filter(visible);
      const action = view.action && access.principal.scopes.includes('ontology:write') &&
        access.canWriteScope(owner) ? actions.get(view.action) : undefined;
      if (view.kind === 'action_form' && !action) return [];
      return [{
        id: view.id, title: view.title, kind: view.kind, objectType: type.apiName, columns,
        where: view.where, action: action && {
          name: action.apiName, parameters: action.parameters,
          objectInputs: Object.keys(action.objectParameters).filter(name =>
            model.implements(type.apiName, action.objectParameters[name]!)),
        },
      }];
    });
    return views.length ? [{ id: row.id, solution: row.solution_id, version: row.solution_version, views, pipelines: row.pipelines ?? {} }] : [];
  });
  return items;
}

export async function installedSolutionViews(db: Database, access: Access, model: PublishedOntology) {
  const items = await readInstalledViews(db, access, model);
  return { items: items.map(({ pipelines: _pipelines, ...app }) => app) };
}

export async function objectSyncStatus(db: Database, access: Access, model: PublishedOntology,
  input: { installationId: string; objectType: string }) {
  return db.withOwner(access.actorOwner, () => db.transaction(async client => {
    await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ', [], client);
    const [app] = await readInstalledViews(db, access, model, input.installationId, client);
    if (!app?.views.some(view => view.objectType === input.objectType)) throw new NotFound('Installed object view unavailable');
    const sourceNames = [...model.sources.values()].filter(source => source.objectType === input.objectType).map(source => source.apiName);
    const pipelineIds = Object.values(app.pipelines).map(ref => ref.pipelineId);
    if (!sourceNames.length || !pipelineIds.length) return unknownVisibility;
    const { rows } = await db.query<{ id: string }>(
      `SELECT id FROM ${db.schema}.pipeline_definitions WHERE owner=$1 AND ontology=$2
       AND id=ANY($3::uuid[]) AND target_datasource=ANY($4::text[])`,
      [access.principal.owner, model.document.id, pipelineIds, sourceNames], client,
    );
    const summaries = await pipelineVisibility(db, access, model, rows.map(row => row.id), client);
    return combineVisibility([...summaries.values()]);
  }));
}
