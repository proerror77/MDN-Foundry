import { z } from 'zod';
import { NotFound } from '../core/identity.js';
import {
  FOUNDRY_RID_TYPES,
  type FoundryRidType,
  foundryActionRid,
  foundryAgentProfileRid,
  foundryAutomationRuleRid,
  DEFAULT_RID_INSTANCE,
  MDN_RID_PREFIX,
  foundryComputeEndpointRid,
  foundryDataConnectionRid,
  foundryDataSourceRid,
  foundryDecisionPolicyRid,
  foundryDerivedPropertyRid,
  foundryFunctionRid,
  foundryInterfaceRid,
  foundryLinkTypeRid,
  foundryModelArtifactRid,
  foundryObjectSetRid,
  foundryObjectTypeRid,
  foundryOntologyRid,
  foundryPipelineRid,
  foundryProcessRid,
  foundryPropertyRid,
  foundryQueryRid,
  foundryTrainingRunRid,
  requireMdnRid,
} from '../core/rid.js';
import type { Classification } from '../ontology/classification.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { Access } from './access.js';
import { authorizeDatasourceAccess } from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import { authorizePipelineAccess, pipelineDefinitionBodySchema } from './pipelines.js';

/**
 * Unified Read-Only Resource Catalog & Cross-Layer Workflow Lineage Graph.
 *
 * Projects all authorized resources in the active owner/Organization scope and active Ontology release
 * onto canonical MDN RIDs (`rid.mdn.foundry.main.<type>.<locator>`) with explicit dependency edges
 * (`depends_on`), enabling both platform discovery and upstream/downstream lineage traversal without
 * adding parallel metadata stores.
 */

export const catalogResourceKindSchema = z.enum(FOUNDRY_RID_TYPES);

export const listResourcesSchema = z.strictObject({
  kinds: z.array(catalogResourceKindSchema).max(32).optional(),
  query: z.string().min(1).max(120).optional(),
  limit: z.number().int().min(1).max(500).default(200),
  cursor: z.string().min(1).max(320).optional(),
});

export const resourceLineageSchema = z.strictObject({
  rid: z.string().min(1).max(320),
  direction: z.enum(['upstream', 'downstream', 'both']).default('both'),
  maxDepth: z.number().int().min(1).max(16).default(6),
  maxNodes: z.number().int().min(1).max(4000).default(1000),
});

export interface CatalogResourceEntry {
  rid: string;
  kind: FoundryRidType;
  name: string;
  ontology: string;
  owner: string;
  version: string | null;
  status: string | null;
  dependencies: string[];
  metadata: Record<string, unknown>;
}

export interface ResourceLineageEdge {
  from: string;
  to: string;
  relation: 'depends_on';
}

export interface ResourceLineageGraph {
  root: CatalogResourceEntry;
  direction: 'upstream' | 'downstream' | 'both';
  maxDepth: number;
  truncated: boolean;
  nodes: CatalogResourceEntry[];
  edges: ResourceLineageEdge[];
}

function dedupeSorted(items: Iterable<string>): string[] {
  return [...new Set(items)].sort();
}

function collectRuleDependencies(
  ontologyId: string,
  body: unknown,
  knownObjectTypes: Set<string>,
  knownInterfaces: Set<string>,
  knownActions: Set<string>,
): string[] {
  const deps = new Set<string>();
  const visit = (node: unknown) => {
    if (!node || typeof node !== 'object') return;
    if (Array.isArray(node)) {
      for (const item of node) visit(item);
      return;
    }
    const obj = node as Record<string, unknown>;
    for (const key of ['objectType', 'type']) {
      if (typeof obj[key] === 'string' && knownObjectTypes.has(obj[key]!)) {
        deps.add(foundryObjectTypeRid(ontologyId, obj[key]!));
      }
    }
    if (typeof obj.interface === 'string' && knownInterfaces.has(obj.interface)) {
      deps.add(foundryInterfaceRid(ontologyId, obj.interface));
    }
    if (typeof obj.action === 'string' && knownActions.has(obj.action)) {
      deps.add(foundryActionRid(ontologyId, obj.action));
    }
    for (const val of Object.values(obj)) {
      if (val && typeof val === 'object') visit(val);
    }
  };
  visit(body);
  return dedupeSorted(deps);
}

// Shared by fresh installs and the concurrent-index migration for existing installations.
export const catalogHistoryIndexes = [
  { table: 'candidate_bundles', name: 'candidate_bundles_catalog_page', definition: '(owner, ontology, bundle_digest COLLATE "C")' },
  { table: 'candidate_bundles', name: 'candidate_bundles_base_lookup', definition: '(owner, ontology, base_bundle_digest)' },
  { table: 'candidate_bundles', name: 'candidate_bundles_pipeline_dependencies', definition: "USING gin (jsonb_path_query_array(manifest, '$.pipelines.*.pipelineId'))" },
  { table: 'candidate_bundles', name: 'candidate_bundles_artifact_dependencies', definition: "USING gin (jsonb_path_query_array(manifest, '$.externalArtifacts.*.rid'))" },
  { table: 'solution_installations', name: 'solution_installations_catalog_page', definition: '(owner, ontology, id)' },
  { table: 'solution_installations', name: 'solution_installations_bundle_lookup', definition: '(owner, ontology, bundle_digest)' },
] as const;
const uuidLocator = /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;

type HistorySelection =
  | { page: z.output<typeof listResourcesSchema> }
  | { rids: string[] }
  | { dependOn: string[] };

export class ResourceCatalog {
  constructor(private readonly db: Database) {}

  private async buildCatalog(
    access: Access,
    model: PublishedOntology,
    client?: Sql,
  ): Promise<Map<string, CatalogResourceEntry>> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const ontologyId = model.document.id;
    // Match describe_ontology for limited callers before computing counts, names and lineage.
    const limited = access.hasClearanceLimit();
    const doc = limited ? access.describe(model, Boolean(access.principal.memberAccess)) : model.resolvedDocument;
    const entries = new Map<string, CatalogResourceEntry>();
    const put = (entry: CatalogResourceEntry) => {
      entries.set(entry.rid, {
        ...entry,
        dependencies: dedupeSorted(entry.dependencies.filter(dep => dep !== entry.rid)),
      });
    };

    const ontRid = foundryOntologyRid(ontologyId);
    put({
      rid: ontRid,
      kind: 'ontology',
      name: ontologyId,
      ontology: ontologyId,
      owner: scopeOwner,
      version: model.release,
      status: 'active',
      dependencies: [],
      metadata: {
        release: model.release,
        objectTypeCount: doc.objectTypes.length,
        interfaceCount: doc.interfaceTypes.length,
        functionCount: doc.functionTypes.length,
        actionCount: doc.actionTypes.length,
      },
    });

    const knownObjectTypes = new Set(doc.objectTypes.map(ot => ot.apiName));
    const knownLinkTypes = new Set(doc.linkTypes.map(lt => lt.apiName));
    const linkNavToApiName = new Map<string, string>();
    for (const lt of doc.linkTypes) {
      linkNavToApiName.set(`${lt.from.type}.${lt.from.name}`, lt.apiName);
      linkNavToApiName.set(`${lt.to.type}.${lt.to.name}`, lt.apiName);
      linkNavToApiName.set(lt.apiName, lt.apiName);
    }
    const knownInterfaces = new Set(doc.interfaceTypes.map(i => i.apiName));
    const knownDataSources = new Set(doc.dataSources.map(ds => ds.apiName));
    const knownFunctions = new Set(doc.functionTypes.map(fn => fn.apiName));
    const knownActions = new Set(doc.actionTypes.map(act => act.apiName));
    const knownProcesses = new Set(doc.objectTypes.filter(ot => Boolean(ot.machinery)).map(ot => ot.apiName));

    // 1. Persisted D1 DataConnections, Pipelines, and External Compute/Model Endpoints (RLS + classification filtered)
    const connectionByName = new Map<string, string>();
    const authorizedConnectionIds = new Set<string>();
    const dataSourceToDirectConnections = new Map<string, string[]>();
    const dataSourceToPipelines = new Map<string, string[]>();
    const functionToComputeEndpoints = new Map<string, string[]>();

    await this.db.withOwner(access.actorOwner, async () => {
      const connRows = (await this.db.query<{
        id: string;
        name: string;
        datasource: string | null;
        kind: string;
        sync_mode: string;
        classification: Classification;
      }>(
        `SELECT id, name, datasource, kind, sync_mode, classification
         FROM ${this.db.schema}.data_connections
         WHERE owner=$1 AND ontology=$2
         ORDER BY name`,
        [scopeOwner, ontologyId],
        client,
      )).rows;

      for (const row of connRows) {
        if (limited && row.datasource && !knownDataSources.has(row.datasource)) continue;
        try {
          access.requireDataClassification(row.classification);
          authorizeDatasourceAccess(access, model, row.datasource, false);
        } catch {
          continue;
        }
        const rid = foundryDataConnectionRid(row.id);
        connectionByName.set(row.name, rid);
        authorizedConnectionIds.add(row.id);
        if (row.datasource && knownDataSources.has(row.datasource)) {
          const list = dataSourceToDirectConnections.get(row.datasource) ?? [];
          list.push(rid);
          dataSourceToDirectConnections.set(row.datasource, list);
        }
        put({
          rid,
          kind: 'data-connection',
          name: row.name,
          ontology: ontologyId,
          owner: scopeOwner,
          version: null,
          status: row.sync_mode,
          dependencies: [ontRid],
          metadata: {
            connectionId: row.id,
            connectionKind: row.kind,
            datasource: row.datasource,
            syncMode: row.sync_mode,
          },
        });
      }

      const pipeRows = (await this.db.query<{
        id: string;
        name: string;
        version: string;
        definition_digest: string;
        definition: Record<string, unknown>;
        target_datasource: string;
      }>(
        `SELECT id, name, version, definition_digest, definition, target_datasource
         FROM ${this.db.schema}.pipeline_definitions
         WHERE owner=$1 AND ontology=$2
         ORDER BY name, version`,
        [scopeOwner, ontologyId],
        client,
      )).rows;

      for (const row of pipeRows) {
        try {
          if (limited) {
            // A DAG can specify output datasources and dataset labels on individual nodes.
            const definition = pipelineDefinitionBodySchema.parse(row.definition);
            authorizePipelineAccess(access, model, row.target_datasource, definition, false);
          } else {
            authorizeDatasourceAccess(access, model, row.target_datasource, false);
          }
        } catch {
          continue;
        }
        const rid = foundryPipelineRid(row.id);
        const deps: string[] = [ontRid];
        const def = row.definition ?? {};
        const rawInputs = Array.isArray(def.inputs)
          ? def.inputs
          : (def.inputs && typeof def.inputs === 'object' ? Object.values(def.inputs as Record<string, unknown>) : []);
        for (const inp of rawInputs) {
          if (inp && typeof inp === 'object') {
            const rec = inp as Record<string, unknown>;
            if (typeof rec.connectionName === 'string' && connectionByName.has(rec.connectionName)) {
              deps.push(connectionByName.get(rec.connectionName)!);
            }
            if (typeof rec.connectionId === 'string' && authorizedConnectionIds.has(rec.connectionId)) {
              deps.push(foundryDataConnectionRid(rec.connectionId));
            }
          }
        }
        if (Array.isArray(def.steps)) {
          for (const step of def.steps) {
            if (step && typeof step === 'object') {
              const s = step as Record<string, unknown>;
              if (s.kind === 'wasm_row_transform' && typeof s.functionName === 'string' && knownFunctions.has(s.functionName)) {
                deps.push(foundryFunctionRid(ontologyId, s.functionName));
              }
            }
          }
        }
        if (knownDataSources.has(row.target_datasource)) {
          const list = dataSourceToPipelines.get(row.target_datasource) ?? [];
          list.push(rid);
          dataSourceToPipelines.set(row.target_datasource, list);
        }
        put({
          rid,
          kind: 'pipeline',
          name: `${row.name}@${row.version}`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: row.version,
          status: 'defined',
          dependencies: deps,
          metadata: {
            pipelineId: row.id,
            pipelineName: row.name,
            definitionDigest: row.definition_digest,
            targetDatasource: row.target_datasource,
          },
        });
      }

      const trainingRunRows = (await this.db.query<{
        id: string;
        model_name: string;
        target_version: string;
        status: string;
        dataset_snapshot_digest: string | null;
        pipeline_build_id: string | null;
        classification: Classification;
      }>(
        `SELECT id, model_name, target_version, status, dataset_snapshot_digest, pipeline_build_id, classification
         FROM ${this.db.schema}.ml_training_runs
         WHERE owner=$1 AND ontology=$2
         ORDER BY created_at DESC`,
        [scopeOwner, ontologyId],
        client,
      )).rows;
      const visibleTrainingRunRids = new Set<string>();
      for (const row of trainingRunRows) {
        try {
          access.requireDataClassification(row.classification);
        } catch {
          continue;
        }
        const rid = foundryTrainingRunRid(row.id);
        visibleTrainingRunRids.add(rid);
        put({
          rid,
          kind: 'training-run',
          name: `${row.model_name}@${row.target_version}`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: row.target_version,
          status: row.status,
          dependencies: [ontRid],
          metadata: {
            trainingRunId: row.id,
            modelName: row.model_name,
            targetVersion: row.target_version,
            datasetSnapshotDigest: row.dataset_snapshot_digest,
            pipelineBuildId: row.pipeline_build_id,
          },
        });
      }

      const modelArtifactRows = (await this.db.query<{
        id: string;
        artifact_digest: string;
        model_name: string;
        model_version: string;
        artifact_kind: string;
        artifact_uri: string;
        training_run_id: string | null;
        classification: Classification;
      }>(
        `SELECT id, artifact_digest, model_name, model_version, artifact_kind, artifact_uri, training_run_id, classification
         FROM ${this.db.schema}.ml_model_artifacts
         WHERE owner=$1 AND ontology=$2
         ORDER BY model_name, model_version`,
        [scopeOwner, ontologyId],
        client,
      )).rows;
      const visibleModelArtifactRids = new Set<string>();
      for (const row of modelArtifactRows) {
        try {
          access.requireDataClassification(row.classification);
        } catch {
          continue;
        }
        const rid = foundryModelArtifactRid(row.artifact_digest);
        visibleModelArtifactRids.add(rid);
        const deps = [ontRid];
        if (row.training_run_id) {
          const runRid = foundryTrainingRunRid(row.training_run_id);
          if (visibleTrainingRunRids.has(runRid)) deps.push(runRid);
        }
        put({
          rid,
          kind: 'model-artifact',
          name: `${row.model_name}@${row.model_version}`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: row.model_version,
          status: 'immutable',
          dependencies: deps,
          metadata: {
            artifactId: row.id,
            artifactDigest: row.artifact_digest,
            modelName: row.model_name,
            modelVersion: row.model_version,
            artifactKind: row.artifact_kind,
            artifactUri: row.artifact_uri,
            trainingRunId: row.training_run_id,
          },
        });
      }

      const activeBindingRows = (await this.db.query<{
        endpoint_id: string;
        artifact_digest: string;
        model_name: string;
        model_version: string;
        bundle_digest: string | null;
      }>(
        `SELECT endpoint_id, artifact_digest, model_name, model_version, bundle_digest
         FROM ${this.db.schema}.ml_endpoint_model_bindings
         WHERE owner=$1 AND ontology=$2 AND binding_status='active'`,
        [scopeOwner, ontologyId],
        client,
      )).rows;
      const endpointActiveModel = new Map(activeBindingRows.map(r => [r.endpoint_id, r]));

      const computeRows = (await this.db.query<{
        id: string;
        name: string;
        version: string;
        kind: string;
        execution_mode: string;
        status: string;
        config_digest: string;
        bound_functions: unknown;
        classification: Classification;
      }>(
        `SELECT id, name, version, kind, execution_mode, status, config_digest, bound_functions, classification
         FROM ${this.db.schema}.compute_endpoints
         WHERE owner=$1 AND ontology=$2
         ORDER BY name, version`,
        [scopeOwner, ontologyId],
        client,
      )).rows;

      for (const row of computeRows) {
        try {
          access.requireDataClassification(row.classification);
        } catch {
          continue;
        }
        const rid = foundryComputeEndpointRid(row.id);
        const boundFunctions = Array.isArray(row.bound_functions) ? row.bound_functions.map(String) : [];
        for (const fnName of boundFunctions) {
          if (knownFunctions.has(fnName)) {
            const list = functionToComputeEndpoints.get(fnName) ?? [];
            list.push(rid);
            functionToComputeEndpoints.set(fnName, list);
          }
        }
        const activeBinding = endpointActiveModel.get(row.id);
        const deps = [ontRid];
        if (activeBinding) {
          const artRid = foundryModelArtifactRid(activeBinding.artifact_digest);
          if (visibleModelArtifactRids.has(artRid)) {
            deps.push(artRid);
          }
        }
        put({
          rid,
          kind: 'compute-endpoint',
          name: `${row.name}@${row.version}`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: row.version,
          status: row.status,
          dependencies: deps,
          metadata: {
            endpointId: row.id,
            endpointKind: row.kind,
            executionMode: row.execution_mode,
            configDigest: row.config_digest,
            boundFunctions: limited ? boundFunctions.filter(name => knownFunctions.has(name)) : boundFunctions,
            ...(activeBinding && (!limited || visibleModelArtifactRids.has(foundryModelArtifactRid(activeBinding.artifact_digest)))
              ? {
                  activeModelArtifactDigest: activeBinding.artifact_digest,
                  activeModelName: activeBinding.model_name,
                  activeModelVersion: activeBinding.model_version,
                  bundleDigest: activeBinding.bundle_digest,
                }
              : {}),
          },
        });
      }
    });

    // 2. DataSources (depend on mediating pipelines, or directly on bound data connections if no pipeline mediates)
    const objectTypeToDataSources = new Map<string, string[]>();
    for (const ds of doc.dataSources) {
      const rid = foundryDataSourceRid(ontologyId, ds.apiName);
      const pipeDeps = dataSourceToPipelines.get(ds.apiName) ?? [];
      const connDeps = pipeDeps.length > 0 ? [] : (dataSourceToDirectConnections.get(ds.apiName) ?? []);
      const deps = [ontRid, ...pipeDeps, ...connDeps];
      const list = objectTypeToDataSources.get(ds.objectType) ?? [];
      list.push(rid);
      objectTypeToDataSources.set(ds.objectType, list);
      put({
        rid,
        kind: 'data-source',
        name: ds.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: 'active',
        dependencies: deps,
        metadata: {
          objectType: ds.objectType,
          propertyCount: Object.keys(ds.properties).length,
        },
      });
    }

    // 3. Interfaces
    for (const iface of doc.interfaceTypes) {
      const rid = foundryInterfaceRid(ontologyId, iface.apiName);
      const deps = [ontRid];
      for (const parent of iface.extends ?? []) {
        if (knownInterfaces.has(parent)) deps.push(foundryInterfaceRid(ontologyId, parent));
      }
      put({
        rid,
        kind: 'interface',
        name: iface.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: iface.status ?? 'active',
        dependencies: deps,
        metadata: {
          extends: limited ? (iface.extends ?? []).filter(name => knownInterfaces.has(name)) : iface.extends ?? [],
        },
      });
    }

    // 3b. LinkTypes
    for (const lt of doc.linkTypes) {
      const rid = foundryLinkTypeRid(ontologyId, lt.apiName);
      const deps: string[] = [ontRid];
      if (knownObjectTypes.has(lt.from.type)) deps.push(foundryObjectTypeRid(ontologyId, lt.from.type));
      if (knownObjectTypes.has(lt.to.type)) deps.push(foundryObjectTypeRid(ontologyId, lt.to.type));
      put({
        rid,
        kind: 'link-type',
        name: lt.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: lt.status ?? 'active',
        dependencies: deps,
        metadata: {
          from: lt.from,
          to: lt.to,
        },
      });
    }

    // 4. ObjectTypes (and Machinery ProcessLogs)
    for (const ot of doc.objectTypes) {
      const rid = foundryObjectTypeRid(ontologyId, ot.apiName);
      const deps: string[] = [ontRid, ...(objectTypeToDataSources.get(ot.apiName) ?? [])];
      for (const ifaceName of Object.keys(ot.interfaces ?? {})) {
        if (knownInterfaces.has(ifaceName)) deps.push(foundryInterfaceRid(ontologyId, ifaceName));
      }
      put({
        rid,
        kind: 'object-type',
        name: ot.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: ot.status ?? 'active',
        dependencies: deps,
        metadata: {
          propertyCount: Object.keys(ot.properties).length,
          interfaces: Object.keys(ot.interfaces ?? {}),
          hasMachinery: Boolean(ot.machinery),
        },
      });

      const propertyRidFor = (objectTypeName: string, targetPropName: string): string => {
        const targetPropDef = model.objects.get(objectTypeName)?.properties[targetPropName];
        return targetPropDef?.derived
          ? foundryDerivedPropertyRid(ontologyId, objectTypeName, targetPropName)
          : foundryPropertyRid(ontologyId, objectTypeName, targetPropName);
      };

      for (const [propName, propDef] of Object.entries(ot.properties)) {
        const isDerived = Boolean(propDef.derived);
        const propRid = isDerived
          ? foundryDerivedPropertyRid(ontologyId, ot.apiName, propName)
          : foundryPropertyRid(ontologyId, ot.apiName, propName);
        const propDeps: string[] = [rid];
        if (propDef.derived) {
          const walkDerived = (expr: typeof propDef.derived) => {
            if (!expr) return;
            if (expr.op === 'property' || expr.op === 'timeseries') {
              if (Object.hasOwn(ot.properties, expr.property)) {
                propDeps.push(propertyRidFor(ot.apiName, expr.property));
              }
            } else if (expr.op === 'linked') {
              let curType: string | null = ot.apiName;
              for (const step of expr.path) {
                if (!curType) break;
                try {
                  const nav = model.navigation(curType, step.link, step.as ?? curType);
                  if (knownLinkTypes.has(nav.link)) propDeps.push(foundryLinkTypeRid(ontologyId, nav.link));
                  curType = nav.target;
                } catch {
                  curType = null;
                }
              }
              if (curType && expr.property) {
                propDeps.push(propertyRidFor(curType, expr.property));
              } else if (curType && knownObjectTypes.has(curType)) {
                propDeps.push(foundryObjectTypeRid(ontologyId, curType));
              }
            } else if (expr.op === 'coalesce') {
              walkDerived(expr.value);
              walkDerived(expr.fallback);
            } else if (expr.op === 'case') {
              for (const b of expr.branches) {
                walkDerived(b.when);
                walkDerived(b.then);
              }
              walkDerived(expr.else);
            } else if (expr.op === 'compare' || expr.op === 'add' || expr.op === 'subtract' || expr.op === 'multiply' || expr.op === 'divide') {
              walkDerived(expr.left);
              walkDerived(expr.right);
            }
          };
          walkDerived(propDef.derived);
        }
        put({
          rid: propRid,
          kind: isDerived ? 'derived-property' : 'property',
          name: `${ot.apiName}.${propName}`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: model.release,
          status: propDef.status ?? 'active',
          dependencies: propDeps,
          metadata: {
            objectType: ot.apiName,
            property: propName,
            derived: isDerived,
            required: Boolean(propDef.required),
          },
        });
      }

      if (ot.machinery) {
        const procRid = foundryProcessRid(ontologyId, ot.apiName);
        const procDeps: string[] = [rid];
        const target = processLogTarget(model, ot.apiName);
        if (target && knownObjectTypes.has(target.objectType)) {
          procDeps.push(foundryObjectTypeRid(ontologyId, target.objectType));
        }
        for (const tr of ot.machinery.transitions) {
          if (tr.action && knownActions.has(tr.action)) {
            procDeps.push(foundryActionRid(ontologyId, tr.action));
          }
        }
        put({
          rid: procRid,
          kind: 'process',
          name: ot.apiName,
          ontology: ontologyId,
          owner: scopeOwner,
          version: model.release,
          status: 'active',
          dependencies: procDeps,
          metadata: {
            targetObjectType: target?.objectType ?? null,
            targetProperty: target?.property ?? null,
            transitionCount: ot.machinery.transitions.length,
          },
        });
      }
    }

    // 5. Functions
    for (const fn of doc.functionTypes) {
      const rid = foundryFunctionRid(ontologyId, fn.apiName);
      const deps: string[] = [ontRid, ...(functionToComputeEndpoints.get(fn.apiName) ?? [])];
      for (const t of fn.dependencies?.objectTypes ?? []) {
        if (knownObjectTypes.has(t)) deps.push(foundryObjectTypeRid(ontologyId, t));
      }
      for (const i of fn.dependencies?.interfaceTypes ?? []) {
        if (knownInterfaces.has(i)) deps.push(foundryInterfaceRid(ontologyId, i));
      }
      for (const l of fn.dependencies?.linkTypes ?? []) {
        if (knownLinkTypes.has(l)) deps.push(foundryLinkTypeRid(ontologyId, l));
      }
      for (const d of fn.dependencies?.dataSources ?? []) {
        if (knownDataSources.has(d)) deps.push(foundryDataSourceRid(ontologyId, d));
      }
      for (const f of fn.dependencies?.functions ?? []) {
        if (knownFunctions.has(f)) deps.push(foundryFunctionRid(ontologyId, f));
      }
      for (const a of fn.dependencies?.actions ?? []) {
        if (knownActions.has(a)) deps.push(foundryActionRid(ontologyId, a));
      }
      put({
        rid,
        kind: 'function',
        name: fn.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: fn.version ?? model.release,
        status: fn.status ?? 'active',
        dependencies: deps,
        metadata: {
          implementationKind: fn.implementation?.kind ?? 'builtin',
          source: limited && fn.source && !knownDataSources.has(fn.source) ? null : fn.source ?? null,
        },
      });
    }

    // 6. Actions
    for (const act of doc.actionTypes) {
      const rid = foundryActionRid(ontologyId, act.apiName);
      const deps: string[] = [ontRid];
      for (const targetType of Object.values(act.objectParameters)) {
        if (knownObjectTypes.has(targetType)) deps.push(foundryObjectTypeRid(ontologyId, targetType));
        else if (knownInterfaces.has(targetType)) deps.push(foundryInterfaceRid(ontologyId, targetType));
      }
      if (act.function && knownFunctions.has(act.function)) {
        deps.push(foundryFunctionRid(ontologyId, act.function));
      }
      for (const criterion of act.submissionCriteria) {
        if (knownFunctions.has(criterion.function)) {
          deps.push(foundryFunctionRid(ontologyId, criterion.function));
        }
      }
      for (const rule of act.rules ?? []) {
        if (rule.op === 'createObject' && knownObjectTypes.has(rule.object.type)) {
          deps.push(foundryObjectTypeRid(ontologyId, rule.object.type));
        } else if (rule.op === 'addLink' || rule.op === 'removeLink') {
          if (knownLinkTypes.has(rule.link)) deps.push(foundryLinkTypeRid(ontologyId, rule.link));
          if (knownObjectTypes.has(rule.from.type)) deps.push(foundryObjectTypeRid(ontologyId, rule.from.type));
          if (knownObjectTypes.has(rule.to.type)) deps.push(foundryObjectTypeRid(ontologyId, rule.to.type));
        } else if (rule.op === 'applyScenario') {
          for (const otName of rule.objectTypes) {
            if (knownObjectTypes.has(otName)) deps.push(foundryObjectTypeRid(ontologyId, otName));
          }
          for (const ltName of rule.linkTypes) {
            if (knownLinkTypes.has(ltName)) deps.push(foundryLinkTypeRid(ontologyId, ltName));
          }
        }
      }
      put({
        rid,
        kind: 'action',
        name: act.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: act.status ?? 'active',
        dependencies: deps,
        metadata: {
          function: act.function ?? null,
          objectParameters: act.objectParameters,
        },
      });
    }

    // 7. AgentProfiles
    for (const prof of doc.agentProfiles ?? []) {
      const rid = foundryAgentProfileRid(ontologyId, prof.apiName);
      const deps: string[] = [ontRid];
      for (const o of prof.objects ?? []) {
        if (knownObjectTypes.has(o)) deps.push(foundryObjectTypeRid(ontologyId, o));
      }
      for (const i of prof.interfaces ?? []) {
        if (knownInterfaces.has(i)) deps.push(foundryInterfaceRid(ontologyId, i));
      }
      for (const l of prof.links ?? []) {
        if (knownLinkTypes.has(l)) deps.push(foundryLinkTypeRid(ontologyId, l));
      }
      for (const fn of prof.functions ?? []) {
        if (knownFunctions.has(fn)) deps.push(foundryFunctionRid(ontologyId, fn));
      }
      for (const a of prof.actions ?? []) {
        if (knownActions.has(a)) deps.push(foundryActionRid(ontologyId, a));
      }
      for (const s of prof.sources ?? []) {
        if (knownDataSources.has(s)) deps.push(foundryDataSourceRid(ontologyId, s));
      }
      for (const inst of prof.instructions ?? []) {
        if (inst.action && knownActions.has(inst.action)) deps.push(foundryActionRid(ontologyId, inst.action));
        if (inst.function && knownFunctions.has(inst.function)) deps.push(foundryFunctionRid(ontologyId, inst.function));
      }
      put({
        rid,
        kind: 'agent-profile',
        name: prof.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: 'active',
        dependencies: deps,
        metadata: {
          actions: prof.actions ?? [],
          functions: prof.functions ?? [],
          objects: prof.objects ?? [],
        },
      });
    }

    // 8. DecisionPolicies
    for (const dp of doc.decisionPolicies ?? []) {
      const rid = foundryDecisionPolicyRid(ontologyId, dp.apiName);
      const deps: string[] = [ontRid];
      if (knownObjectTypes.has(dp.decisionType)) deps.push(foundryObjectTypeRid(ontologyId, dp.decisionType));
      if (knownObjectTypes.has(dp.observationType)) deps.push(foundryObjectTypeRid(ontologyId, dp.observationType));
      if (dp.observationSource && knownDataSources.has(dp.observationSource)) {
        deps.push(foundryDataSourceRid(ontologyId, dp.observationSource));
      }
      if (knownFunctions.has(dp.matchFunction)) deps.push(foundryFunctionRid(ontologyId, dp.matchFunction));
      if (dp.evaluateOutcomeFunction && knownFunctions.has(dp.evaluateOutcomeFunction)) {
        deps.push(foundryFunctionRid(ontologyId, dp.evaluateOutcomeFunction));
      }
      if (dp.autoObserve && knownProcesses.has(dp.autoObserve.process)) {
        deps.push(foundryProcessRid(ontologyId, dp.autoObserve.process));
      }
      put({
        rid,
        kind: 'decision-policy',
        name: dp.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: 'active',
        dependencies: deps,
        metadata: {
          decisionType: dp.decisionType,
          observationType: dp.observationType,
        },
      });
    }

    // 8b. Saved ObjectSets (linking saved queries to ObjectTypes, Interfaces, LinkTypes, and nested ObjectSets)
    await this.db.withOwner(access.actorOwner, async () => {
      const setRows = (await this.db.query<{ id: string; name: string; mode: string; revision: string | number; expression: unknown }>(
        `SELECT id, name, mode, revision, expression
         FROM ${this.db.schema}.object_sets
         WHERE ontology=$1 AND (owner=$2 OR owner=ANY($3::text[]) OR (readers ? $4 AND (owner NOT LIKE 'org:%' OR owner=ANY($3::text[]))))
         ORDER BY name, id`,
        [ontologyId, scopeOwner, access.readableScopes, access.actorOwner],
        client,
      )).rows;
      for (const row of setRows) {
        const rid = foundryObjectSetRid(String(row.id));
        const setDeps: string[] = [ontRid];
        const visitSetExpr = (expr: unknown, depth = 0) => {
          if (depth > 32 || !expr || typeof expr !== 'object') return;
          const node = expr as Record<string, unknown>;
          if (node.op === 'query' && node.query && typeof node.query === 'object') {
            const qType = (node.query as Record<string, unknown>).type;
            if (typeof qType === 'string') {
              if (knownObjectTypes.has(qType)) setDeps.push(foundryObjectTypeRid(ontologyId, qType));
              else if (knownInterfaces.has(qType)) setDeps.push(foundryInterfaceRid(ontologyId, qType));
            }
          } else if (node.op === 'traverse') {
            if (Array.isArray(node.path)) {
              for (const step of node.path) {
                if (step && typeof step === 'object' && typeof (step as Record<string, unknown>).link === 'string') {
                  const linkName = (step as Record<string, unknown>).link as string;
                  for (const lt of doc.linkTypes) {
                    if (lt.apiName === linkName || lt.from.name === linkName || lt.to.name === linkName) {
                      setDeps.push(foundryLinkTypeRid(ontologyId, lt.apiName));
                    }
                  }
                }
              }
            }
            visitSetExpr(node.set, depth + 1);
          } else if ((node.op === 'union' || node.op === 'intersection') && Array.isArray(node.sets)) {
            for (const child of node.sets) visitSetExpr(child, depth + 1);
          } else if (node.op === 'difference') {
            visitSetExpr(node.left, depth + 1);
            visitSetExpr(node.right, depth + 1);
          } else if (node.op === 'saved' && typeof node.id === 'string') {
            setDeps.push(foundryObjectSetRid(node.id));
          } else if (node.op === 'machinery' && node.analysis && typeof node.analysis === 'object') {
            const proc = (node.analysis as Record<string, unknown>).process;
            if (typeof proc === 'string' && knownProcesses.has(proc)) {
              setDeps.push(foundryProcessRid(ontologyId, proc));
            }
          }
        };
        visitSetExpr(row.expression);
        put({
          rid,
          kind: 'object-set',
          name: String(row.name),
          ontology: ontologyId,
          owner: scopeOwner,
          version: String(row.revision),
          status: String(row.mode),
          dependencies: setDeps,
          metadata: {
            mode: String(row.mode),
            revision: Number(row.revision),
          },
        });
      }
    });

    // Expose query RIDs for ontology_sql functions
    for (const fn of doc.functionTypes) {
      if (fn.implementation?.kind === 'ontology_sql') {
        const qRid = foundryQueryRid(ontologyId, fn.apiName);
        put({
          rid: qRid,
          kind: 'query',
          name: fn.apiName,
          ontology: ontologyId,
          owner: scopeOwner,
          version: fn.version ?? model.release,
          status: fn.status ?? 'active',
          dependencies: [ontRid, foundryFunctionRid(ontologyId, fn.apiName)],
          metadata: {
            functionName: fn.apiName,
            implementationKind: 'ontology_sql',
          },
        });
      }
    }

    // 9. Persisted Automation Rules, Candidate Bundles, and Solution Installations (RLS-protected)
    await this.db.withOwner(access.actorOwner, async () => {
      const ruleRows = (await this.db.query<{ id: string; name: string; body: unknown; enabled: boolean }>(
        `SELECT id, name, body, enabled FROM ${this.db.schema}.object_rules
         WHERE owner=$1 AND ontology=$2
         ORDER BY name`,
        [scopeOwner, ontologyId],
        client,
      )).rows;
      for (const row of ruleRows) {
        const rid = foundryAutomationRuleRid(row.id);
        const deps = [ontRid, ...collectRuleDependencies(ontologyId, row.body, knownObjectTypes, knownInterfaces, knownActions)];
        put({
          rid,
          kind: 'automation-rule',
          name: row.name,
          ontology: ontologyId,
          owner: scopeOwner,
          version: null,
          status: row.enabled ? 'enabled' : 'disabled',
          dependencies: deps,
          metadata: {
            ruleId: row.id,
            enabled: row.enabled,
          },
        });
      }

    });
    if (limited) {
      // Derived expressions may still refer to properties outside the visible document.
      for (const entry of entries.values()) {
        entry.dependencies = entry.dependencies.filter(rid => entries.has(rid));
      }
    }
    return entries;
  }

  /** Fetch only the requested page, exact historical IDs, or immediate dependents.
   * The visible history of a customer may span many more releases than a discovery page. */
  private async history(
    access: Access, model: PublishedOntology, selection: HistorySelection, limit: number, visible: ReadonlyMap<string, CatalogResourceEntry>, client?: Sql,
  ): Promise<CatalogResourceEntry[]> {
    const ontology = model.document.id;
    const owner = access.principal.owner;
    const prefix = `${MDN_RID_PREFIX}.foundry.${DEFAULT_RID_INSTANCE}.`;
    const params: unknown[] = [owner, ontology, prefix, foundryOntologyRid(ontology), limit];
    const bind = (value: unknown) => '$' + params.push(value);
    const locators = (rids: string[], kind: FoundryRidType) => {
      const head = prefix + kind + '.';
      return rids.filter(rid => rid.startsWith(head)).map(rid => rid.slice(head.length));
    };
    let bundles = 'TRUE', installs = 'TRUE';
    const installName = "solution_id || '@' || solution_version || ' (' || customer_id || ')'";
    if ('page' in selection) {
      const { cursor, query, kinds } = selection.page;
      const pageCondition = (kind: FoundryRidType, name: string, id: string) => {
        if (kinds?.length && !kinds.includes(kind)) return 'FALSE';
        const head = prefix + kind + '.';
        const clauses = [];
        if (cursor?.startsWith(head)) {
          const key = cursor.slice(head.length);
          clauses.push(id === 'id' && uuidLocator.test(key)
            ? 'id > ' + bind(key) + '::uuid'
            : id + '::text COLLATE "C" > ' + bind(key));
        } else if (cursor && cursor >= head) return 'FALSE';
        if (query) {
          const pattern = bind(query);
          clauses.push(`(strpos(lower(${name}), ${pattern}) > 0 OR strpos(lower(${bind(head)} || ${id}::text), ${pattern}) > 0)`);
        }
        return clauses.join(' AND ') || 'TRUE';
      };
      bundles = pageCondition('candidate-bundle', 'name', 'bundle_digest');
      installs = pageCondition('solution-installation', installName, 'id');
    } else if ('rids' in selection) {
      const digests = locators(selection.rids, 'candidate-bundle');
      const ids = locators(selection.rids, 'solution-installation').filter(id => uuidLocator.test(id));
      if (!digests.length && !ids.length) return [];
      bundles = digests.length ? `bundle_digest = ANY(${bind(digests)}::text[])` : 'FALSE';
      installs = ids.length ? `id = ANY(${bind(ids)}::uuid[])` : 'FALSE';
    } else if (!selection.dependOn.includes(foundryOntologyRid(ontology))) {
      const parents = locators(selection.dependOn, 'candidate-bundle');
      const pipelines = locators(selection.dependOn, 'pipeline');
      const conditions = [];
      if (parents.length) {
        const digests = bind(parents);
        conditions.push(`base_bundle_digest = ANY(${digests}::text[])`);
        installs = `bundle_digest = ANY(${digests}::text[])`;
      } else installs = 'FALSE';
      if (pipelines.length) {
        conditions.push(`jsonb_path_query_array(manifest, '$.pipelines.*.pipelineId') ?| ${bind(pipelines)}::text[]`);
      }
      conditions.push(`jsonb_path_query_array(manifest, '$.externalArtifacts.*.rid') ?| ${bind(selection.dependOn)}::text[]`);
      bundles = '(' + conditions.join(' OR ') + ')';
    }
    const s = this.db.schema;
    const result = await this.db.withOwner(access.actorOwner, () => this.db.query<CatalogResourceEntry>(`
      WITH history AS (
        (SELECT $3 || 'candidate-bundle.' || bundle_digest AS rid, 'candidate-bundle' AS kind,
          name, ontology_release AS version, state AS status,
          array_remove(ARRAY[$4::text, $3 || 'candidate-bundle.' || base_bundle_digest], NULL)
            || ARRAY(SELECT $3 || 'pipeline.' || (value->>'pipelineId') FROM jsonb_each(manifest->'pipelines'))
            || ARRAY(SELECT value->>'rid' FROM jsonb_each(manifest->'externalArtifacts')) AS dependencies,
          jsonb_build_object('bundleDigest', bundle_digest, 'ontologyRelease', ontology_release) AS metadata
        FROM ${s}.candidate_bundles WHERE owner=$1 AND ontology=$2 AND ${bundles}
        ORDER BY bundle_digest COLLATE "C" LIMIT $5)
        UNION ALL
        (SELECT $3 || 'solution-installation.' || id::text, 'solution-installation',
          ${installName}, solution_version, state,
          array_remove(ARRAY[$4::text, $3 || 'candidate-bundle.' || bundle_digest], NULL),
          jsonb_build_object('installationId', id, 'customerId', customer_id,
            'solutionId', solution_id, 'bundleDigest', bundle_digest)
        FROM ${s}.solution_installations WHERE owner=$1 AND ontology=$2 AND ${installs}
        ORDER BY id LIMIT $5)
      )
      SELECT * FROM history ORDER BY rid COLLATE "C" LIMIT $5
    `, params, client));
    // Historical manifests can reference a pipeline or endpoint whose current grants have changed.
    const dataKinds = ['pipeline', 'data-connection', 'compute-endpoint', 'model-artifact', 'training-run'] as const;
    return result.rows.map(row => ({ ...row, ontology, owner, dependencies: dedupeSorted(row.dependencies.filter(rid =>
      visible.has(rid) || !dataKinds.some(kind => rid.startsWith(prefix + kind + '.')))) }));
  }

  async listResources(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<{ ontology: string; ontologyRelease: string; owner: string; items: CatalogResourceEntry[]; cursor?: string }> {
    const input = listResourcesSchema.parse(raw);
    const catalog = await this.buildCatalog(access, model, client);
    const kindFilter = input.kinds?.length ? new Set<FoundryRidType>(input.kinds) : null;
    const queryLower = input.query?.trim().toLowerCase() ?? null;

    const history = await this.history(access, model, { page: { ...input, query: queryLower || undefined } }, input.limit + 1, catalog, client);
    const sorted = [...catalog.values(), ...history]
      .filter(entry => !input.cursor || entry.rid > input.cursor)
      .filter(entry => !kindFilter || kindFilter.has(entry.kind))
      .filter(entry => !queryLower
        || entry.name.toLowerCase().includes(queryLower)
        || entry.rid.toLowerCase().includes(queryLower)
        || entry.kind.includes(queryLower))
      .sort((a, b) => a.rid < b.rid ? -1 : a.rid > b.rid ? 1 : 0);
    const items = sorted.slice(0, input.limit);

    return {
      ontology: model.document.id,
      ontologyRelease: model.release,
      owner: access.principal.owner,
      items,
      ...(sorted.length > items.length ? { cursor: items[items.length - 1]!.rid } : {}),
    };
  }

  async getResourceLineage(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ResourceLineageGraph> {
    const input = resourceLineageSchema.parse(raw);
    const parsed = requireMdnRid(input.rid);
    const catalog = await this.buildCatalog(access, model, client);
    const load = (entries: CatalogResourceEntry[]) => {
      for (const entry of entries) catalog.set(entry.rid, entry);
    };
    if (!catalog.has(parsed.rid)) load(await this.history(access, model, { rids: [parsed.rid] }, 1, catalog, client));
    const root = catalog.get(parsed.rid);
    if (!root) throw new NotFound(`Resource not found in active catalog: ${parsed.rid}`);

    const dependents = new Map<string, Set<string>>();
    for (const entry of catalog.values()) {
      for (const dep of entry.dependencies) {
        const set = dependents.get(dep) ?? new Set<string>();
        set.add(entry.rid);
        dependents.set(dep, set);
      }
    }

    const visited = new Set<string>([root.rid]);
    const edges: ResourceLineageEdge[] = [];
    const edgeKeys = new Set<string>();
    let truncated = false;
    const walk = async (upstream: boolean) => {
      let frontier = [root.rid];
      const seen = new Set(frontier);
      for (let depth = 0; depth < input.maxDepth && frontier.length; depth++) {
        const frontierSet = new Set(frontier);
        const next = new Set<string>();
        const connect = (from: string, to: string) => {
          const neighbor = upstream ? to : from;
          if (!catalog.has(neighbor)) return;
          if (!visited.has(neighbor) && visited.size >= input.maxNodes) {
            truncated = true;
            return;
          }
          visited.add(neighbor);
          if (!seen.has(neighbor)) next.add(neighbor);
          const key = from + '->' + to;
          if (!edgeKeys.has(key)) {
            edges.push({ from, to, relation: 'depends_on' });
            edgeKeys.add(key);
          }
        };
        if (upstream) {
          const refs = frontier.flatMap(rid => catalog.get(rid)!.dependencies);
          const missing = [...new Set(refs.filter(rid => !catalog.has(rid)))];
          if (missing.length) load(await this.history(access, model, { rids: missing }, input.maxNodes - visited.size + 1, catalog, client));
          for (const rid of frontier) {
            for (const dep of catalog.get(rid)!.dependencies) connect(rid, dep);
          }
        } else {
          for (const rid of frontier) {
            for (const dependent of dependents.get(rid) ?? []) connect(dependent, rid);
          }
          const rows = await this.history(access, model, { dependOn: frontier }, input.maxNodes + 1, catalog, client);
          load(rows);
          for (const row of rows) {
            for (const dep of row.dependencies) {
              if (frontierSet.has(dep)) connect(row.rid, dep);
            }
          }
        }
        frontier = [...next];
        for (const rid of frontier) seen.add(rid);
      }
    };

    if (input.direction !== 'downstream') await walk(true);
    if (input.direction !== 'upstream') await walk(false);

    const nodes = [...visited]
      .map(rid => catalog.get(rid)!)
      .sort((a, b) => a.rid.localeCompare(b.rid));
    edges.sort((a, b) => `${a.from}->${a.to}`.localeCompare(`${b.from}->${b.to}`));

    return {
      root,
      direction: input.direction,
      maxDepth: input.maxDepth,
      truncated,
      nodes,
      edges,
    };
  }
}
