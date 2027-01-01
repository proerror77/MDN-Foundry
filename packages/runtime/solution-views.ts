import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import { InvalidInput, NotFound, digest } from '../core/identity.js';
import { combineVisibility, pipelineVisibility, unknownVisibility } from './pipeline-visibility.js';
import type { PublishedOntology } from './published-ontology.js';
import { ontologyName } from '../ontology/schema.js';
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

const workshopSlugSchema = z.string().regex(/^[a-z0-9][a-z0-9_-]{0,63}$/);
const workshopSemverSchema = z.string().regex(/^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[A-Za-z0-9.-]+)?$/);
const workshopVarNameSchema = z.string().regex(/^[a-zA-Z][a-zA-Z0-9_]{0,63}$/);
const workshopScalarSchema = z.union([z.string(), z.number().finite(), z.boolean(), z.null()]);

export const reactiveExpressionSchema = z.strictObject({
  op: z.enum(['field', 'concat', 'count', 'sum', 'avg', 'min', 'max', 'filterEquals', 'coalesce', 'not']),
  source: workshopVarNameSchema.optional(),
  property: ontologyName.optional(),
  value: z.unknown().optional(),
  args: z.array(workshopVarNameSchema).max(32).optional(),
});
export type ReactiveExpression = z.infer<typeof reactiveExpressionSchema>;

export const reactiveVariableSchema = z.strictObject({
  name: workshopVarNameSchema,
  label: z.string().min(1).max(120).optional(),
  kind: z.enum(['objectSet', 'objectRef', 'string', 'number', 'boolean', 'filter', 'derived']),
  objectType: ontologyName.optional(),
  defaultValue: z.unknown().optional(),
  filterVar: workshopVarNameSchema.optional(),
  where: z.record(ontologyName, workshopScalarSchema).optional(),
  orderBy: z.strictObject({
    property: ontologyName,
    direction: z.enum(['asc', 'desc']).default('asc'),
  }).optional(),
  limit: z.number().int().min(1).max(500).optional(),
  dependsOn: z.array(workshopVarNameSchema).max(32).optional(),
  expression: reactiveExpressionSchema.optional(),
});
export type ReactiveVariable = z.infer<typeof reactiveVariableSchema>;

export const workshopWidgetConfigSchema = z.strictObject({
  chartType: z.enum(['bar', 'line', 'scatter']).optional(),
  xField: ontologyName.optional(),
  yField: ontologyName.optional(),
  aggOp: z.enum(['count', 'sum', 'avg', 'min', 'max']).optional(),
  filterFields: z.array(ontologyName).max(32).optional(),
  actionParamBindings: z.record(z.string().min(1).max(120), z.string().min(1).max(240)).optional(),
  label: z.string().min(1).max(120).optional(),
  format: z.enum(['number', 'currency', 'percent', 'text']).optional(),
  unit: z.string().min(1).max(32).optional(),
  pageSize: z.number().int().min(1).max(200).optional(),
  refreshVars: z.array(workshopVarNameSchema).max(32).optional(),
});

export const workshopWidgetSchema = z.strictObject({
  id: workshopSlugSchema,
  title: z.string().min(1).max(120),
  kind: z.enum(['filter-bar', 'table', 'metric-card', 'chart', 'object-view', 'action-button']),
  objectType: ontologyName.optional(),
  columns: z.array(ontologyName).max(32).optional(),
  action: ontologyName.optional(),
  bindings: z.record(z.string().min(1).max(64), workshopVarNameSchema).default({}),
  outputs: z.record(z.string().min(1).max(64), workshopVarNameSchema).optional(),
  config: workshopWidgetConfigSchema.optional(),
  layout: z.strictObject({
    col: z.number().int().min(1).max(12),
    row: z.number().int().min(1).max(128),
    colSpan: z.number().int().min(1).max(12),
    rowSpan: z.number().int().min(1).max(12),
  }).optional(),
});
export type WorkshopWidget = z.infer<typeof workshopWidgetSchema>;

export const workshopAppSchema = z.strictObject({
  id: workshopSlugSchema,
  title: z.string().min(1).max(120),
  version: workshopSemverSchema.default('1.0.0'),
  description: z.string().max(1000).optional(),
  variables: z.array(reactiveVariableSchema).max(64).default([]),
  widgets: z.array(workshopWidgetSchema).min(1).max(64),
  layout: z.strictObject({
    columns: z.number().int().min(1).max(12).optional(),
    gap: z.number().int().min(0).max(64).optional(),
  }).optional(),
});
export type WorkshopApp = z.infer<typeof workshopAppSchema>;

function variableDependencies(v: ReactiveVariable): string[] {
  const deps = new Set<string>();
  if (v.filterVar) deps.add(v.filterVar);
  for (const d of v.dependsOn ?? []) deps.add(d);
  if (v.expression?.source) deps.add(v.expression.source);
  for (const a of v.expression?.args ?? []) deps.add(a);
  return [...deps];
}

/**
 * Validates a declarative reactive `WorkshopApp` against the published Ontology and checks
 * that its reactive variable dependency graph is acyclic, returning deterministic topological order.
 */
export function validateWorkshopApp(model: PublishedOntology, app: WorkshopApp): { variableOrder: string[] } {
  const varsByName = new Map<string, ReactiveVariable>();
  for (const v of app.variables) {
    if (varsByName.has(v.name)) {
      throw new InvalidInput(`Duplicate WorkshopApp variable "${v.name}"`);
    }
    varsByName.set(v.name, v);
  }

  for (const v of app.variables) {
    if (v.kind === 'objectSet' && !v.objectType) {
      throw new InvalidInput(`objectSet variable "${v.name}" requires objectType`);
    }
    if (v.kind === 'derived' && !v.expression) {
      throw new InvalidInput(`derived variable "${v.name}" requires expression`);
    }
    if (v.objectType) {
      const ot = model.objects.get(v.objectType);
      if (!ot) {
        throw new InvalidInput(`Variable "${v.name}" references unknown ObjectType "${v.objectType}"`);
      }
      for (const prop of Object.keys(v.where ?? {})) {
        if (!ot.properties[prop]) {
          throw new InvalidInput(`Variable "${v.name}" where filter references unknown property "${v.objectType}.${prop}"`);
        }
      }
      if (v.orderBy && !ot.properties[v.orderBy.property]) {
        throw new InvalidInput(`Variable "${v.name}" orderBy references unknown property "${v.objectType}.${v.orderBy.property}"`);
      }
    }
    for (const dep of variableDependencies(v)) {
      if (!varsByName.has(dep)) {
        throw new InvalidInput(`Variable "${v.name}" depends on unknown variable "${dep}"`);
      }
    }
    if (v.filterVar) {
      const fv = varsByName.get(v.filterVar)!;
      if (fv.kind !== 'filter' && fv.kind !== 'derived') {
        throw new InvalidInput(`Variable "${v.name}" filterVar "${v.filterVar}" must have kind "filter" or "derived"`);
      }
    }
  }

  const resolveVarObjectType = (name: string, seen = new Set<string>()): string | undefined => {
    if (seen.has(name)) return undefined;
    seen.add(name);
    const v = varsByName.get(name);
    if (!v) return undefined;
    if (v.objectType) return v.objectType;
    if (v.expression?.source) return resolveVarObjectType(v.expression.source, seen);
    return undefined;
  };

  // Map each filter/derived variable to the ObjectTypes of every objectSet that consumes it via filterVar (directly or transitively)
  const filterConsumerTypes = new Map<string, Set<string>>();
  const recordFilterConsumer = (varName: string, objType: string, seen = new Set<string>()) => {
    if (seen.has(varName)) return;
    seen.add(varName);
    let set = filterConsumerTypes.get(varName);
    if (!set) {
      set = new Set<string>();
      filterConsumerTypes.set(varName, set);
    }
    set.add(objType);
    const v = varsByName.get(varName);
    if (!v) return;
    for (const dep of variableDependencies(v)) {
      recordFilterConsumer(dep, objType, seen);
    }
  };
  for (const v of app.variables) {
    if (v.filterVar && v.objectType) {
      recordFilterConsumer(v.filterVar, v.objectType);
    }
  }

  const expressionTargetTypes = (v: ReactiveVariable): string[] => {
    const types = new Set<string>();
    if (v.expression?.source) {
      const srcType = resolveVarObjectType(v.expression.source);
      if (srcType) types.add(srcType);
    }
    if (v.objectType) types.add(v.objectType);
    for (const ct of filterConsumerTypes.get(v.name) ?? []) types.add(ct);
    return [...types];
  };

  for (const v of app.variables) {
    if (v.expression?.property) {
      const targetTypes = expressionTargetTypes(v);
      for (const targetType of targetTypes) {
        const ot = model.objects.get(targetType);
        if (ot && !ot.properties[v.expression.property]) {
          throw new InvalidInput(
            `Variable "${v.name}" expression references unknown property "${targetType}.${v.expression.property}"`,
          );
        }
      }
    }
  }

  // Kahn's algorithm for deterministic topological ordering & strict cycle detection
  const inDegree = new Map<string, number>();
  const dependents = new Map<string, string[]>();
  for (const v of app.variables) {
    inDegree.set(v.name, 0);
    dependents.set(v.name, []);
  }
  for (const v of app.variables) {
    const deps = variableDependencies(v);
    for (const dep of deps) {
      if (dep === v.name) {
        throw new InvalidInput(`WorkshopApp variable dependency cycle detected: ${v.name} -> ${v.name}`);
      }
      inDegree.set(v.name, (inDegree.get(v.name) ?? 0) + 1);
      dependents.get(dep)!.push(v.name);
    }
  }
  const queue = [...inDegree.entries()]
    .filter(([, deg]) => deg === 0)
    .map(([name]) => name)
    .sort();
  const variableOrder: string[] = [];
  while (queue.length > 0) {
    const cur = queue.shift()!;
    variableOrder.push(cur);
    for (const next of (dependents.get(cur) ?? []).sort()) {
      const deg = (inDegree.get(next) ?? 1) - 1;
      inDegree.set(next, deg);
      if (deg === 0) {
        queue.push(next);
        queue.sort();
      }
    }
  }
  if (variableOrder.length !== app.variables.length) {
    const stuck = [...inDegree.entries()].filter(([, deg]) => deg > 0).map(([name]) => name).sort();
    throw new InvalidInput(`WorkshopApp variable dependency cycle detected involving: ${stuck.join(', ')}`);
  }

  // Validate widgets against Ontology & declared variables
  const widgetIds = new Set<string>();
  for (const w of app.widgets) {
    if (widgetIds.has(w.id)) {
      throw new InvalidInput(`Duplicate WorkshopApp widget id "${w.id}"`);
    }
    widgetIds.add(w.id);

    if (w.objectType && !model.objects.has(w.objectType)) {
      throw new InvalidInput(`Widget "${w.id}" references unknown ObjectType "${w.objectType}"`);
    }
    if (w.kind === 'action-button' && !w.action) {
      throw new InvalidInput(`Action button widget "${w.id}" requires an Action`);
    }
    if (w.action && !model.actions.has(w.action)) {
      throw new InvalidInput(`Widget "${w.id}" references unknown Action "${w.action}"`);
    }
    for (const [slot, varName] of Object.entries(w.bindings)) {
      if (!varsByName.has(varName)) {
        throw new InvalidInput(`Widget "${w.id}" binding "${slot}" references unknown variable "${varName}"`);
      }
    }
    for (const [slot, varName] of Object.entries(w.outputs ?? {})) {
      if (!varsByName.has(varName)) {
        throw new InvalidInput(`Widget "${w.id}" output "${slot}" references unknown variable "${varName}"`);
      }
    }
    for (const rv of w.config?.refreshVars ?? []) {
      if (!varsByName.has(rv)) {
        throw new InvalidInput(`Widget "${w.id}" refreshVars references unknown variable "${rv}"`);
      }
    }

    const widgetPropRefs = [
      ...(w.columns ?? []),
      ...(w.config?.filterFields ?? []),
      ...(w.config?.xField ? [w.config.xField] : []),
      ...(w.config?.yField ? [w.config.yField] : []),
    ];
    const effectiveTypes = new Set<string>();
    if (w.objectType) {
      effectiveTypes.add(w.objectType);
    } else {
      for (const varName of [...Object.values(w.bindings), ...Object.values(w.outputs ?? {})]) {
        const vt = resolveVarObjectType(varName);
        if (vt) effectiveTypes.add(vt);
        for (const ct of filterConsumerTypes.get(varName) ?? []) effectiveTypes.add(ct);
      }
    }
    if (widgetPropRefs.length > 0 && effectiveTypes.size === 0) {
      throw new InvalidInput(
        `Widget "${w.id}" references object properties (${widgetPropRefs.join(', ')}) without an objectType or typed variable binding`,
      );
    }
    for (const otName of effectiveTypes) {
      const ot = model.objects.get(otName);
      if (!ot) {
        throw new InvalidInput(`Widget "${w.id}" references unknown ObjectType "${otName}"`);
      }
      for (const col of widgetPropRefs) {
        if (!ot.properties[col]) {
          throw new InvalidInput(`Widget "${w.id}" references unknown property "${otName}.${col}"`);
        }
      }
    }
  }

  return { variableOrder };
}

/**
 * Saves or updates a declarative reactive `WorkshopApp` for the active owner/organization
 * into Foundry's governed `solution_installations` table (`customer_id = 'workshop-app'`).
 */
export async function saveWorkshopApp(
  db: Database,
  access: Access,
  model: PublishedOntology,
  raw: unknown,
) {
  const app = workshopAppSchema.parse(raw);
  const owner = access.principal.owner;
  const rlsOpts = {
    memberAccess: Boolean(access.principal.memberAccess),
    ontology: model.document.id,
  };
  access.requireWriteScope(owner, model.document.id);
  access.require(model.document.id, 'edit_definition', model.document.id);

  const { variableOrder } = validateWorkshopApp(model, app);

  const packageDigest = digest({
    format: 'mdn-workshop-app-v1',
    id: app.id,
    title: app.title,
    version: app.version,
    variables: app.variables,
    widgets: app.widgets,
    layout: app.layout ?? null,
  });
  const overlayDigest = digest({ owner, ontology: model.document.id, customerId: 'workshop-app' });
  const solutionConfigDigest = digest({ packageDigest, overlayDigest, ontologyRelease: model.release });
  const details = {
    parameters: {},
    connectionNames: [],
    pipelines: {},
    views: [],
    title: app.title,
    ...(app.description ? { description: app.description } : {}),
    source: 'workshop_app_builder',
    kind: 'workshop_app',
    workshopApp: app,
    variableOrder,
  };
  const installationId = randomUUID();

  await db.withOwner(access.actorOwner, () => db.transaction(async client => {
    await db.query(
      `UPDATE ${db.schema}.solution_installations
       SET state='superseded'
       WHERE owner=$1 AND ontology=$2 AND customer_id='workshop-app' AND solution_id=$3 AND state='installed'`,
      [owner, model.document.id, app.id],
      client,
    );
    await db.query(
      `INSERT INTO ${db.schema}.solution_installations
        (id, owner, customer_id, ontology, solution_id, solution_version, package_digest, overlay_digest,
         solution_config_digest, ontology_release, bundle_digest, state, details, installed_by)
       VALUES ($1,$2,'workshop-app',$3,$4,$5,$6,$7,$8,$9,NULL,'installed',$10::jsonb,$11)`,
      [
        installationId,
        owner,
        model.document.id,
        app.id,
        app.version,
        packageDigest,
        overlayDigest,
        solutionConfigDigest,
        model.release,
        JSON.stringify(details),
        access.actorOwner,
      ],
      client,
    );
  }), rlsOpts);

  return {
    installationId,
    id: app.id,
    title: app.title,
    version: app.version,
    ontologyRelease: model.release,
    packageDigest,
    variableOrder,
    app,
  };
}

/**
 * Lists installed reactive `WorkshopApp` definitions for the active scope, filtering variables,
 * widget columns, and actions through `Access` CBAC, property visibility, and write grants.
 */
export async function listWorkshopApps(
  db: Database,
  access: Access,
  model: PublishedOntology,
  client?: Sql,
) {
  const owner = access.principal.owner;
  const rlsOpts = {
    memberAccess: Boolean(access.principal.memberAccess),
    ontology: model.document.id,
  };
  access.requireReadScope(owner);
  const rows = await db.withOwner(access.actorOwner, () => db.query<{
    id: string;
    solution_id: string;
    solution_version: string;
    details: { title?: string; description?: string; workshopApp?: unknown };
  }>(
    `SELECT id, solution_id, solution_version, details
     FROM ${db.schema}.solution_installations
     WHERE owner=$1 AND ontology=$2 AND customer_id='workshop-app' AND state='installed'
     ORDER BY solution_id, id`,
    [owner, model.document.id],
    client,
  ), rlsOpts);

  const authorized = access.describe(model, true);
  const actions = new Map(authorized.actionTypes.map(a => [a.apiName, a]));
  const objects = new Map(authorized.objectTypes.map(t => [t.apiName, t]));
  const canAct = access.principal.scopes.includes('ontology:write') && access.canWriteScope(owner, model.document.id);

  const items: {
    installationId: string;
    id: string;
    title: string;
    version: string;
    description?: string;
    app: WorkshopApp;
  }[] = [];

  for (const row of rows.rows) {
    const parsed = workshopAppSchema.safeParse(row.details?.workshopApp);
    if (!parsed.success) continue;
    const rawApp = parsed.data;

    const visibleProp = (otName: string, prop: string): boolean => {
      const ot = objects.get(otName);
      return Boolean(ot && Object.hasOwn(ot.properties, prop) && access.cellVisibility(model, otName, prop).visible);
    };

    const rawVarsByName = new Map(rawApp.variables.map(v => [v.name, v]));
    const resolveRawVarType = (name: string, seen = new Set<string>()): string | undefined => {
      if (seen.has(name)) return undefined;
      seen.add(name);
      const v = rawVarsByName.get(name);
      if (!v) return undefined;
      if (v.objectType) return v.objectType;
      if (v.expression?.source) return resolveRawVarType(v.expression.source, seen);
      return undefined;
    };

    const rawFilterConsumers = new Map<string, Set<string>>();
    const recordRawFilterConsumer = (varName: string, objType: string, seen = new Set<string>()) => {
      if (seen.has(varName)) return;
      seen.add(varName);
      let set = rawFilterConsumers.get(varName);
      if (!set) {
        set = new Set<string>();
        rawFilterConsumers.set(varName, set);
      }
      set.add(objType);
      const v = rawVarsByName.get(varName);
      if (!v) return;
      for (const dep of variableDependencies(v)) {
        recordRawFilterConsumer(dep, objType, seen);
      }
    };
    for (const v of rawApp.variables) {
      if (v.filterVar && v.objectType) {
        recordRawFilterConsumer(v.filterVar, v.objectType);
      }
    }

    // Keep variables whose objectType (if any) is readable and whose where/orderBy/expression properties are visible
    const survivingVars = new Set<string>();
    const keptVariables: ReactiveVariable[] = [];
    for (const v of rawApp.variables) {
      if (v.objectType) {
        if (!objects.has(v.objectType) || !access.canRead(model, v.objectType)) continue;
        if (!Object.keys(v.where ?? {}).every(p => visibleProp(v.objectType!, p))) continue;
        if (v.orderBy && !visibleProp(v.objectType, v.orderBy.property)) continue;
      }
      if (v.expression?.property) {
        const targetTypes = new Set<string>();
        if (v.expression.source) {
          const srcType = resolveRawVarType(v.expression.source);
          if (srcType) targetTypes.add(srcType);
        }
        if (v.objectType) targetTypes.add(v.objectType);
        for (const ct of rawFilterConsumers.get(v.name) ?? []) targetTypes.add(ct);
        if ([...targetTypes].some(otName => !visibleProp(otName, v.expression!.property!))) continue;
      }
      survivingVars.add(v.name);
      keptVariables.push(v);
    }
    // Prune variables whose dependencies were filtered out (fixed point)
    let changed = true;
    while (changed) {
      changed = false;
      for (const v of keptVariables) {
        if (!survivingVars.has(v.name)) continue;
        if (!variableDependencies(v).every(dep => survivingVars.has(dep))) {
          survivingVars.delete(v.name);
          changed = true;
        }
      }
    }
    const filteredVariables = keptVariables.filter(v => survivingVars.has(v.name));

    const filteredWidgets: WorkshopWidget[] = [];
    for (const w of rawApp.widgets) {
      if (!Object.values(w.bindings).every(v => survivingVars.has(v))) continue;
      if (w.outputs && !Object.values(w.outputs).every(v => survivingVars.has(v))) continue;
      if (w.kind === 'action-button') {
        if (!canAct || !w.action || !actions.has(w.action)) continue;
      } else if (w.action && (!canAct || !actions.has(w.action))) {
        continue;
      }
      const effectiveTypes = new Set<string>();
      if (w.objectType) {
        effectiveTypes.add(w.objectType);
      } else {
        for (const varName of [...Object.values(w.bindings), ...Object.values(w.outputs ?? {})]) {
          const vt = resolveRawVarType(varName);
          if (vt) effectiveTypes.add(vt);
          for (const ct of rawFilterConsumers.get(varName) ?? []) effectiveTypes.add(ct);
        }
      }
      if ([...effectiveTypes].some(otName => !objects.has(otName) || !access.canRead(model, otName))) continue;
      const effectiveTypeList = [...effectiveTypes];
      const propVisibleOnEffective = (prop: string) =>
        effectiveTypeList.length > 0 && effectiveTypeList.every(otName => visibleProp(otName, prop));

      const nextWidget: WorkshopWidget = { ...w };
      if (effectiveTypeList.length > 0) {
        if (w.columns) {
          nextWidget.columns = w.columns.filter(propVisibleOnEffective);
        }
        if (w.config) {
          const cfg = { ...w.config };
          if (cfg.filterFields) cfg.filterFields = cfg.filterFields.filter(propVisibleOnEffective);
          if (cfg.xField && !propVisibleOnEffective(cfg.xField)) continue;
          if (cfg.yField && !propVisibleOnEffective(cfg.yField)) continue;
          if (cfg.refreshVars) cfg.refreshVars = cfg.refreshVars.filter(rv => survivingVars.has(rv));
          nextWidget.config = cfg;
        }
      } else if (w.columns?.length || w.config?.filterFields?.length || w.config?.xField || w.config?.yField) {
        // Fail closed: widget references properties without any resolvable readable ObjectType
        continue;
      } else if (w.config?.refreshVars) {
        nextWidget.config = { ...w.config, refreshVars: w.config.refreshVars.filter(rv => survivingVars.has(rv)) };
      }
      filteredWidgets.push(nextWidget);
    }

    if (filteredWidgets.length === 0) continue;
    const filteredApp: WorkshopApp = {
      ...rawApp,
      variables: filteredVariables,
      widgets: filteredWidgets,
    };
    items.push({
      installationId: row.id,
      id: filteredApp.id,
      title: filteredApp.title,
      version: filteredApp.version,
      ...(filteredApp.description ? { description: filteredApp.description } : {}),
      app: filteredApp,
    });
  }

  return { items };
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
