import { z } from 'zod';
import { NotFound } from '../core/identity.js';
import {
  FOUNDRY_RID_TYPES,
  type FoundryRidType,
  foundryActionRid,
  foundryAgentProfileRid,
  foundryAutomationRuleRid,
  foundryCandidateBundleRid,
  foundryComputeEndpointRid,
  foundryDataConnectionRid,
  foundryDataSourceRid,
  foundryDecisionPolicyRid,
  foundryDerivedPropertyRid,
  foundryFunctionRid,
  foundryInterfaceRid,
  foundryObjectTypeRid,
  foundryOntologyRid,
  foundryPipelineRid,
  foundryProcessRid,
  foundryPropertyRid,
  foundrySolutionInstallationRid,
  requireMdnRid,
} from '../core/rid.js';
import type { Classification } from '../ontology/classification.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { Access } from './access.js';
import { authorizeDatasourceAccess } from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './metadata.js';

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
});

export const resourceLineageSchema = z.strictObject({
  rid: z.string().min(1).max(320),
  direction: z.enum(['upstream', 'downstream', 'both']).default('both'),
  maxDepth: z.number().int().min(1).max(16).default(6),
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
    const doc = model.resolvedDocument;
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
        put({
          rid,
          kind: 'compute-endpoint',
          name: `${row.name}@${row.version}`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: row.version,
          status: row.status,
          dependencies: [ontRid],
          metadata: {
            endpointId: row.id,
            endpointKind: row.kind,
            executionMode: row.execution_mode,
            configDigest: row.config_digest,
            boundFunctions,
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
        status: 'active',
        dependencies: deps,
        metadata: {
          extends: iface.extends ?? [],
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
        status: 'active',
        dependencies: deps,
        metadata: {
          propertyCount: Object.keys(ot.properties).length,
          interfaces: Object.keys(ot.interfaces ?? {}),
          hasMachinery: Boolean(ot.machinery),
        },
      });

      for (const [propName, propDef] of Object.entries(ot.properties)) {
        const isDerived = Boolean(propDef.derived);
        const propRid = isDerived
          ? foundryDerivedPropertyRid(ontologyId, ot.apiName, propName)
          : foundryPropertyRid(ontologyId, ot.apiName, propName);
        put({
          rid: propRid,
          kind: isDerived ? 'derived-property' : 'property',
          name: `${ot.apiName}.${propName}`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: model.release,
          status: 'active',
          dependencies: [rid],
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
        status: 'active',
        dependencies: deps,
        metadata: {
          implementationKind: fn.implementation?.kind ?? 'builtin',
          source: fn.source ?? null,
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
          if (knownObjectTypes.has(rule.from.type)) deps.push(foundryObjectTypeRid(ontologyId, rule.from.type));
          if (knownObjectTypes.has(rule.to.type)) deps.push(foundryObjectTypeRid(ontologyId, rule.to.type));
        }
      }
      put({
        rid,
        kind: 'action',
        name: act.apiName,
        ontology: ontologyId,
        owner: scopeOwner,
        version: model.release,
        status: 'active',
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

      const bundleRows = (await this.db.query<{
        bundle_digest: string;
        name: string;
        ontology_release: string;
        state: string;
        manifest: Record<string, unknown>;
      }>(
        `SELECT bundle_digest, name, ontology_release, state, manifest
         FROM ${this.db.schema}.candidate_bundles
         WHERE owner=$1 AND ontology=$2
         ORDER BY sequence DESC
         LIMIT 50`,
        [scopeOwner, ontologyId],
        client,
      )).rows;
      for (const row of bundleRows) {
        const rid = foundryCandidateBundleRid(row.bundle_digest);
        const deps: string[] = [ontRid];
        const manifest = row.manifest ?? {};
        const pipelines = manifest.pipelines && typeof manifest.pipelines === 'object'
          ? (manifest.pipelines as Record<string, unknown>)
          : {};
        for (const ref of Object.values(pipelines)) {
          if (ref && typeof ref === 'object' && typeof (ref as Record<string, unknown>).pipelineId === 'string') {
            deps.push(foundryPipelineRid((ref as Record<string, unknown>).pipelineId as string));
          }
        }
        const externalArtifacts = manifest.externalArtifacts && typeof manifest.externalArtifacts === 'object'
          ? (manifest.externalArtifacts as Record<string, unknown>)
          : {};
        for (const ext of Object.values(externalArtifacts)) {
          if (ext && typeof ext === 'object' && typeof (ext as Record<string, unknown>).rid === 'string') {
            deps.push((ext as Record<string, unknown>).rid as string);
          }
        }
        put({
          rid,
          kind: 'candidate-bundle',
          name: row.name,
          ontology: ontologyId,
          owner: scopeOwner,
          version: row.ontology_release,
          status: row.state,
          dependencies: deps,
          metadata: {
            bundleDigest: row.bundle_digest,
            ontologyRelease: row.ontology_release,
          },
        });
      }

      const installRows = (await this.db.query<{
        id: string;
        customer_id: string;
        solution_id: string;
        solution_version: string;
        state: string;
        bundle_digest: string | null;
      }>(
        `SELECT id, customer_id, solution_id, solution_version, state, bundle_digest
         FROM ${this.db.schema}.solution_installations
         WHERE owner=$1 AND ontology=$2
         ORDER BY sequence DESC
         LIMIT 50`,
        [scopeOwner, ontologyId],
        client,
      )).rows;
      for (const row of installRows) {
        const rid = foundrySolutionInstallationRid(row.id);
        const deps: string[] = [ontRid];
        if (row.bundle_digest) deps.push(foundryCandidateBundleRid(row.bundle_digest));
        put({
          rid,
          kind: 'solution-installation',
          name: `${row.solution_id}@${row.solution_version} (${row.customer_id})`,
          ontology: ontologyId,
          owner: scopeOwner,
          version: row.solution_version,
          status: row.state,
          dependencies: deps,
          metadata: {
            installationId: row.id,
            customerId: row.customer_id,
            solutionId: row.solution_id,
            bundleDigest: row.bundle_digest,
          },
        });
      }
    });

    return entries;
  }

  async listResources(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<{ ontology: string; ontologyRelease: string; owner: string; items: CatalogResourceEntry[] }> {
    const input = listResourcesSchema.parse(raw);
    const catalog = await this.buildCatalog(access, model, client);
    const kindFilter = input.kinds?.length ? new Set<FoundryRidType>(input.kinds) : null;
    const queryLower = input.query?.trim().toLowerCase() ?? null;

    const items = [...catalog.values()]
      .filter(entry => !kindFilter || kindFilter.has(entry.kind))
      .filter(entry => !queryLower
        || entry.name.toLowerCase().includes(queryLower)
        || entry.rid.toLowerCase().includes(queryLower)
        || entry.kind.includes(queryLower))
      .sort((a, b) => a.rid.localeCompare(b.rid))
      .slice(0, input.limit);

    return {
      ontology: model.document.id,
      ontologyRelease: model.release,
      owner: access.principal.owner,
      items,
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
    const root = catalog.get(parsed.rid);
    if (!root) {
      throw new NotFound(`Resource not found in active catalog: ${parsed.rid}`);
    }

    // Build adjacency: upstream = dependencies (A depends_on B), downstream = dependents (B -> A)
    const dependents = new Map<string, Set<string>>();
    for (const entry of catalog.values()) {
      for (const dep of entry.dependencies) {
        if (!catalog.has(dep)) continue;
        const set = dependents.get(dep) ?? new Set<string>();
        set.add(entry.rid);
        dependents.set(dep, set);
      }
    }

    const visited = new Set<string>([root.rid]);
    const edgeKeys = new Set<string>();
    const edges: ResourceLineageEdge[] = [];

    const addEdge = (from: string, to: string) => {
      const key = `${from}->${to}`;
      if (!edgeKeys.has(key)) {
        edgeKeys.add(key);
        edges.push({ from, to, relation: 'depends_on' });
      }
    };

    const walk = (mode: 'upstream' | 'downstream') => {
      const queue: { rid: string; depth: number }[] = [{ rid: root.rid, depth: 0 }];
      const seen = new Set<string>([root.rid]);
      while (queue.length > 0) {
        const current = queue.shift()!;
        if (current.depth >= input.maxDepth) continue;
        if (mode === 'upstream') {
          const entry = catalog.get(current.rid);
          for (const dep of entry?.dependencies ?? []) {
            if (!catalog.has(dep)) continue;
            addEdge(current.rid, dep);
            visited.add(dep);
            if (!seen.has(dep)) {
              seen.add(dep);
              queue.push({ rid: dep, depth: current.depth + 1 });
            }
          }
        } else {
          for (const dependent of dependents.get(current.rid) ?? []) {
            if (!catalog.has(dependent)) continue;
            addEdge(dependent, current.rid);
            visited.add(dependent);
            if (!seen.has(dependent)) {
              seen.add(dependent);
              queue.push({ rid: dependent, depth: current.depth + 1 });
            }
          }
        }
      }
    };

    if (input.direction === 'upstream' || input.direction === 'both') walk('upstream');
    if (input.direction === 'downstream' || input.direction === 'both') walk('downstream');

    const nodes = [...visited]
      .map(rid => catalog.get(rid)!)
      .sort((a, b) => a.rid.localeCompare(b.rid));
    edges.sort((a, b) => `${a.from}->${a.to}`.localeCompare(`${b.from}->${b.to}`));

    return {
      root,
      direction: input.direction,
      maxDepth: input.maxDepth,
      nodes,
      edges,
    };
  }
}
