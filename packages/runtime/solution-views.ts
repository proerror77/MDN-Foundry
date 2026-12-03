import type { Access } from './access.js';
import type { Database } from './database.js';
import type { PublishedOntology } from './metadata.js';
import type { SolutionInstallationRecord } from './solution-packages.js';

type InstalledViews = {
  id: string;
  solution_id: string;
  solution_version: string;
  views: SolutionInstallationRecord['details']['views'];
};

/** Expose the business UI for this scope without disclosing installation parameters or connection settings. */
export async function installedSolutionViews(db: Database, access: Access, model: PublishedOntology) {
  const owner = access.principal.owner;
  access.requireReadScope(owner);
  const rows = await db.withOwner(access.actorOwner, () => db.query<InstalledViews>(
    `SELECT id, solution_id, solution_version, details->'views' AS views
     FROM ${db.schema}.solution_installations
     WHERE owner=$1 AND ontology=$2 AND state='installed' ORDER BY solution_id, id`,
    [owner, model.document.id],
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
    return views.length ? [{ id: row.id, solution: row.solution_id, version: row.solution_version, views }] : [];
  });
  return { items };
}
