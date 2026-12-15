import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import { InvalidInput, NotFound, digest } from '../core/identity.js';
import { combineVisibility, pipelineVisibility, unknownVisibility } from './pipeline-visibility.js';
import type { PublishedOntology } from './metadata.js';
import { solutionViewSpecSchema, type SolutionInstallationRecord } from './solution-packages.js';

type InstalledViews = {
  id: string;
  solution_id: string;
  solution_version: string;
  title: string | null;
  views: SolutionInstallationRecord['details']['views'];
  pipelines: SolutionInstallationRecord['details']['pipelines'];
};

/** Expose the business UI for this scope without disclosing installation parameters or connection settings. */
async function readInstalledViews(db: Database, access: Access, model: PublishedOntology, id?: string, client?: Sql) {
  const owner = access.principal.owner;
  access.requireReadScope(owner);
  const rows = await db.withOwner(access.actorOwner, () => db.query<InstalledViews>(
    `SELECT id, solution_id, solution_version, details->>'title' AS title, details->'views' AS views, details->'pipelines' AS pipelines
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
      if (view.widget && !Object.values(view.widget.bindings).every(visible)) return [];
      const action = view.action && access.principal.scopes.includes('ontology:write') &&
        access.canWriteScope(owner) ? actions.get(view.action) : undefined;
      if (view.kind === 'action_form' && !action) return [];
      return [{
        id: view.id, title: view.title, kind: view.kind, objectType: type.apiName, columns,
        ...(view.widget ? { widget: view.widget } : {}),
        where: view.where, action: action && {
          name: action.apiName, parameters: action.parameters,
          objectInputs: Object.keys(action.objectParameters).filter(name =>
            model.implements(type.apiName, action.objectParameters[name]!)),
        },
      }];
    });
    return views.length
      ? [{
          id: row.id,
          solution: row.solution_id,
          ...(row.title ? { title: row.title } : {}),
          version: row.solution_version,
          views,
          pipelines: row.pipelines ?? {},
        }]
      : [];
  });
  return items;
}

export const saveWorkshopViewSchema = z.strictObject({
  id: z.string().regex(/^[a-z0-9][a-z0-9_-]{0,63}$/),
  title: z.string().min(1).max(120),
  version: z.string().regex(/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[A-Za-z0-9.-]+)?$/).default('1.0.0'),
  description: z.string().max(1000).optional(),
  views: z.array(solutionViewSpecSchema).min(1).max(64),
});

export type SaveWorkshopViewInput = z.infer<typeof saveWorkshopViewSchema>;

/**
 * Installs or updates a declarative Workshop SolutionView bundle for the active owner/organization
 * into Foundry's governed `solution_installations` table so `installed_solution_views` renders it live.
 */
export async function saveWorkshopView(
  db: Database,
  access: Access,
  model: PublishedOntology,
  raw: unknown,
) {
  const input = saveWorkshopViewSchema.parse(raw);
  const owner = access.principal.owner;
  access.requireWriteScope(owner);
  access.require(model.document.id, 'edit_definition', model.document.id);

  const seenIds = new Set<string>();
  for (const view of input.views) {
    if (seenIds.has(view.id)) throw new InvalidInput(`Duplicate view id "${view.id}"`);
    seenIds.add(view.id);
    const ot = model.objects.get(view.objectType);
    if (!ot) throw new InvalidInput(`View "${view.id}" references unknown ObjectType "${view.objectType}"`);
    if (view.kind === 'action_form' && !view.action) {
      throw new InvalidInput(`Action form "${view.id}" requires an Action`);
    }
    if (view.action && !model.actions.has(view.action)) {
      throw new InvalidInput(`View "${view.id}" references unknown Action "${view.action}"`);
    }
    for (const col of [...(view.columns ?? []), ...Object.keys(view.where ?? {})]) {
      if (!ot.properties[col]) {
        throw new InvalidInput(`View "${view.id}" references unknown property "${view.objectType}.${col}"`);
      }
    }
  }

  const packageDigest = digest({
    format: 'mdn-workshop-view-v1',
    solutionId: input.id,
    title: input.title,
    version: input.version,
    views: input.views,
  });
  const overlayDigest = digest({ owner, ontology: model.document.id, customerId: 'aifde-workshop' });
  const solutionConfigDigest = digest({ packageDigest, overlayDigest, ontologyRelease: model.release });
  const details = {
    parameters: {},
    connectionNames: [],
    pipelines: {},
    views: input.views,
    title: input.title,
    ...(input.description ? { description: input.description } : {}),
    source: 'aifde_workshop_builder',
  };
  const installationId = randomUUID();

  await db.withOwner(access.actorOwner, () => db.transaction(async client => {
    await db.query(
      `UPDATE ${db.schema}.solution_installations
       SET state='superseded'
       WHERE owner=$1 AND ontology=$2 AND customer_id='aifde-workshop' AND solution_id=$3 AND state='installed'`,
      [owner, model.document.id, input.id],
      client,
    );
    await db.query(
      `INSERT INTO ${db.schema}.solution_installations
        (id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest,
         solution_config_digest, ontology_release, bundle_digest, state, details, installed_by)
       VALUES ($1,$2,'aifde-workshop',$3,$4,$5,$6,$7,$8,$9,NULL,'installed',$10::jsonb,$11)`,
      [
        installationId,
        owner,
        model.document.id,
        input.id,
        input.version,
        packageDigest,
        overlayDigest,
        solutionConfigDigest,
        model.release,
        JSON.stringify(details),
        access.actorOwner,
      ],
      client,
    );
  }));

  return {
    installationId,
    solutionId: input.id,
    title: input.title,
    version: input.version,
    viewCount: input.views.length,
    ontologyRelease: model.release,
    packageDigest,
    views: input.views,
  };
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
