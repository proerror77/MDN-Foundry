import { adjudicatePublishedRunSchema, inspectWorkflowEvidenceSchema, workflowEvidence } from './workflow-evidence.js';
import { executeInterfaceActionSchema } from './actions.js';
import { analyzeScenarioImpact, analyzeScenarioImpactSchema } from './scenario-impact.js';
import { promoteWorkflowGraphSchema } from './workflow-graph-policy.js';
import { evolveBranchSchema, prepareEvolveBranch } from './evolve-ontology-branch.js';
import {
  installedSolutionViews,
  listWorkshopApps,
  objectSyncStatus,
  saveWorkshopApp,
  saveWorkshopView,
  saveWorkshopViewSchema,
  workshopAppSchema,
} from './solution-views.js';
import { analyzeProposal } from './machinery-proposal.js';
import { ChangeSubscriptions, listChangeSubscriptionsSchema, subscribeSchema, watchMachinerySchema } from './change-subscriptions.js';
import { MachineryWatchPlanner } from './machinery-watch.js';
import { ObservationInterests,startInterestSchema,listInterestsSchema,cancelInterestSchema } from './observation-interests.js';
import {
  ProcessNotifications,
  emitProcessNotificationSchema,
  listNotificationDeliveryAttemptsSchema,
  notificationsSchema,
  readNotificationSchema,
} from './process-notifications.js';
import {
  NotificationEgressDispatcher,
  configuredNotificationEgressSecretAllowlist,
  deleteNotificationEgressTargetSchema,
  deliverNotificationSchema,
  reconcileNotificationSchema,
  registerNotificationEgressTargetSchema,
  sweepNotificationsSchema,
} from './notification-egress.js';
import { pauseRuleSchema, resumeRuleSchema } from './automate-guardrails.js';
import {digest} from '../core/identity.js';
import { randomUUID } from 'node:crypto';
import { isScenarioReviewAction, scenarioReviewActions } from '../ontology/scenario-definition.js';
import { verifyCrossSolutionInterfaceCompatibility } from '../ontology/interface-compatibility.js';
import { ontologySchema } from '../ontology/schema.js';
import {resourceGroups} from '../ontology/resource-mapping.js';
import {
  EntityResolution,
  bindEntitySchema,
  entityLookupSchema,
  entityHistorySchema,
} from './entity-resolution.js';
import { Applications, objectViewSchema, graphSchema, mapSchema } from './applications.js';
import { Automation, previewWorkflowStructureSchema, stageWorkflowStructureSchema, processBindingsSchema, saveRuleSchema, runWorkflowSchema, automationPreviewSchema, publishWorkflowSchema, rollbackWorkflowSchema, withdrawWorkflowSchema, runPublishedWorkflowSchema, createWorkflowCandidateSchema, publishWorkflowCandidateSchema } from './automation.js';
import { inspectWorkflowAdoption, inspectWorkflowAdoptionSchema } from './workflow-adoption.js';
import { WorkflowMonitors, workflowMonitorSchema, configureMonitorSchema, adjudicateOutcomeSchema } from './workflow-monitors.js';
import { WorkflowHistory, workflowHistoryPageSchema, workflowRevisionSchema, workflowRevisionDiffSchema, inspectWorkflowRevisionsSchema } from './workflow-history.js';
import type { WorkflowLlmDriver } from './workflow-llm.js';
import {
  WorkflowStepTrials,
  getWorkflowStepTrialReceiptSchema,
  trialWorkflowStepSchema as singleWorkflowStepTrialSchema,
} from './workflow-step-trial.js';
import {
  MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE,
  checkModelClearance,
  checkModelClearanceSchema,
  configuredModelEgress,
  listClearedModels,
  listClearedModelsSchema,
  modelEgressRouteSchema,
  type ModelEgressGateway,
} from './model-egress.js';
import { WorkflowTrials, trialWorkflowStepSchema, getTrialWorkflowReceiptSchema, listTrialWorkflowReceiptsSchema } from './workflow-trials.js';
import { analyzeMachinery, listMachineryProcesses, machineryAnalysisSchema } from './machinery-analysis.js';
import { mineOcpm, ocpmMineSchema } from './machinery-ocpm.js';
import { ingestMachineryHistory, machineryHistorySchema } from './machinery-history.js';
import { MachineryReviews, machineryReviewSchema } from './machinery-reviews.js';
import { processStatusSchema } from './process-automation.js';
import {
  SemanticSearch,
  semanticAutoIndexSchema,
  semanticConfigureSchema,
  semanticDisableAutoIndexSchema,
  semanticIndexSchema,
  semanticSearchSchema,
  semanticStatusSchema,
} from './semantic.js';
import { consumerLag } from './change-feed.js';
import {
  OntologyPackages,
  exportPackageSchema,
  importPackageSchema,
  migrateDefinitionsSchema,
  migrateOntologyDataSchema,
  readDataMigrationSchema,
} from './ontology-packages.js';
import { Tasks, publicTask, type TaskResultProjection } from './tasks.js';
import type { Actions } from './actions.js';
import { z } from 'zod';
import type { Principal } from '../core/identity.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, requireScope } from '../core/identity.js';
import { machineryModelSchema, objectRefSchema, ontologyName } from '../ontology/schema.js';
import { MachineryExecution, machineryNextActionsInput, machineryReplanInput } from './machinery-execution.js';
import { Access } from './access.js';
import { Database } from './database.js';
import { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { evaluationEvidenceIds, evaluationSuiteRef, solutionEvaluationGuard } from './solution-evaluation-evidence.js';
import { getWorkflowGraphReceipt, graphReceiptSchema, trialWorkflowGraph, trialWorkflowGraphSchema } from './workflow-graph-trial.js';
import { ScenarioEvaluations, compareScenariosSchema, trialScenariosSchema, saveEvaluationSuiteSchema, runEvaluationSuiteSchema, promoteEvaluationSchema, evaluationCasesFromSetSchema } from './scenario-evaluation.js';
import { Scenarios, continueScenarioSchema, type ScenarioDecisionSupport } from './scenarios.js';
import { Objects, upsertBatchInputSchema, upsertObjectInputSchema } from './objects.js';
import {
  QuarantineService,
  dismissQuarantinedRowSchema,
  getQuarantinedRowSchema,
  listQuarantinedRowsSchema,
  replayQuarantinedRowSchema,
} from './quarantine.js';
import {
  ObjectSets,
  evaluateSetViewSchema,
  aggregateSetViewSchema,
  saveSetSchema,
  listSetsSchema,
} from './object-sets.js';
import { Indexing, indexingInputSchema } from './indexing.js';
import {
  InboundListeners,
  type ListenerSecretResolver,
  createInboundListenerSchema,
  inboundDeliveriesQuerySchema,
  listInboundListenersSchema,
  revokeInboundListenerSchema,
  streamBatchSchema,
} from './inbound-listeners.js';
import {
  DecisionLoopEngine,
  confirmDecisionOutcomeSchema,
  markDecisionReadySchema,
} from './decision-loop.js';
import { TimeSeriesSync, ingestTimeSeriesBatchSchema, ingestTimeSeriesSchema, readTimeSeriesSchema } from './time-series-sync.js';
import { asOfSchema } from './bitemporal.js';
import { DEFAULT_FOLLOW_LINKS_COMPLETE_LIMIT, MAX_FOLLOW_CURSOR_BYTES, MAX_FOLLOW_LINKS_LIMIT } from './follow-cursor.js';
import { orderSchema } from './query-filter.js';
import { Materializations, materializationInputSchema } from './materializations.js';
import { EditHistory, conflictPolicySchema, propertyPoliciesSchema, setConflictPolicy, sourcePrioritiesSchema } from './edit-history.js';
import { ExecutionTrace, executionTraceSchema, recordTraceCorrelationSchema } from './execution-trace.js';
import {
  DataConnections,
  InputSnapshots,
  type DataConnectionOptions,
  registerDataConnectionSchema,
  captureInputSnapshotSchema,
  previewInputSnapshotSchema,
  dataConnectionKindSchema,
  syncModeSchema,
} from './data-connections.js';
import {
  Pipelines,
  Lineage,
  registerPipelineSchema,
  runPipelineSchema,
  previewPipelineSchema,
  replayQuarantinedSchema,
} from './pipelines.js';
import {
  PipelineSyncScheduler,
  configurePipelineSyncScheduleBaseSchema,
  setPipelineSyncScheduleEnabledSchema,
} from './pipeline-sync.js';
import {
  CandidateBundles,
  setBundlePolicySchema,
  createCandidateBundleSchema,
  diffCandidateBundlesSchema,
  recordBundleEvaluationSchema,
  analyzeImpactSchema,
  compareSampleBuildsSchema,
  policyRequirementInputSchema,
} from './candidate-bundles.js';
import {
  ComputeRegistry,
  registerComputeEndpointSchema,
  listComputeEndpointsSchema,
  setComputeEndpointStatusSchema,
  probeComputeEndpointSchema,
  invokeComputeEndpointSchema,
  getComputeInvocationSchema,
  listComputeInvocationsSchema,
  completeComputeInvocationSchema,
  reconcileComputeInvocationSchema,
  registerTrainingRunSchema,
  completeTrainingRunSchema,
  getTrainingRunSchema,
  listTrainingRunsSchema,
  registerModelArtifactSchema,
  getModelArtifactSchema,
  listModelArtifactsSchema,
  bindEndpointModelSchema,
  rollbackEndpointModelSchema,
  listEndpointModelBindingsSchema,
  recordComputeOutcomeSchema,
  listComputeOutcomesSchema,
  summarizeComputeOutcomesSchema,
  setEndpointTrafficSplitSchema,
  compareCanaryOutcomesSchema,
  computeModuleControlSchema,
} from './compute-registry.js';
import {
  SolutionInstaller,
  alignmentMigrationSchema,
  alignSolutionInstallationSchema,
  prepareSolutionRollbackSchema,
  getSolutionInstallation,
  listSolutionInstallJobs,
  listSolutionInstallations,
  resolveSolutionForCustomer,
  type AlignmentMigration,
} from './solution-packages.js';
import { residentSuccessor, type ResidentSuccessor } from './resident-alignment.js';
import {
  ComponentPackageApplier,
  applyComponentPackageSchema,
  listAppliedComponentPackages,
  registerFunctionComponent,
  registerFunctionComponentSchema,
} from './component-packages.js';
import {
  StagedOntologySqlService,
  cancelStagedSqlJobSchema,
  getStagedSqlJobSchema,
  readStagedSqlResultSchema,
  submitStagedSqlQuerySchema,
  type StagedOntologySqlServiceOptions,
} from './query-execution/staged-sql.js';
import { listAppliedSchemaMigrations } from './online-migration.js';
import {
  DATA_HEALTH_DELIVERY_WRITE_SCOPE,
  DataHealthEngine,
  deleteDataHealthCheckSchema,
  evaluateDataHealthCheckSchema,
  evaluateDataHealthChecksSchema,
  getDataHealthCheckSchema,
  listDataHealthAlertsSchema,
  listDataHealthChecksSchema,
  listDataHealthEvaluationsSchema,
  readDataHealthMetricsSchema,
  recordAlertDeliveryServiceSchema,
  registerDataHealthCheckServiceSchema,
  sweepPendingDataHealthAlertsSchema,
} from './data-health.js';
import {
  ResourceCatalog,
  listResourcesSchema,
  resourceLineageSchema,
} from './resource-catalog.js';
import { classificationSchema } from '../ontology/classification.js';
import { actionBatchSchema, actionCallSchema } from '../ontology/invocation.js';
import { actionLogSchema, listActionLog } from './action-log.js';
import {
  Governance,
  projectSchema,
  assignProjectSchema,
  branchCreateSchema,
  branchRevisionSchema,
  branchReviewSchema,
  branchUpdateSchema,
} from './governance.js';
import { Effects } from './effects.js';
import {
  Organizations,
  organizationIdSchema,
  createOrganizationSchema,
  getOrganizationSchema,
  listOrganizationsSchema,
  removeOrganizationMemberSchema,
  setOrganizationMemberSchema,
  setOrganizationStatusSchema,
} from './organizations.js';
import type { Functions } from './functions.js';
import type { Bindings } from './metadata.js';

export type ServiceRegistration = <S extends z.ZodType>(name: string, description: string, schema: S, write: boolean,
  run: (access: Access, input: z.output<S>) => Promise<unknown>) => void;
export type RegisterServices = (register: ServiceRegistration, db: Database, metadata: Metadata, actions: Actions) => void;

const mcpOntologyExtension = { _ontology: z.string().optional(), _organization: organizationIdSchema.optional() };
function buildMcpServiceSchema(schema: z.ZodType) {
  return (schema as z.ZodObject).safeExtend(mcpOntologyExtension);
}
export type McpServiceInputSchema = ReturnType<typeof buildMcpServiceSchema>;
const mcpSchemaCache = new WeakMap<z.ZodType, McpServiceInputSchema>();
function extendMcpServiceSchema(schema: z.ZodType): McpServiceInputSchema {
  let extended = mcpSchemaCache.get(schema);
  if (!extended) {
    extended = buildMcpServiceSchema(schema);
    mcpSchemaCache.set(schema, extended);
  }
  return extended;
}

export interface DatasetsServiceLike {
  createDataset(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  listDatasets(access: Access, model: PublishedOntology, raw?: unknown): Promise<unknown>;
  getDataset(access: Access, model: PublishedOntology, datasetId: string): Promise<unknown>;
  createBranch(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  listBranches(access: Access, model: PublishedOntology, datasetId: string): Promise<unknown>;
  mergeBranch(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  openTransaction(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  commitTransaction(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  abortTransaction(access: Access, model: PublishedOntology, transactionId: string): Promise<unknown>;
  listTransactions(access: Access, model: PublishedOntology, datasetId: string, branch?: string): Promise<unknown>;
  readBranchView(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  previewRows(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  diffSchemas(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
}

export interface MediaSetsServiceLike {
  createMediaSet(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  listMediaSets(access: Access, model: PublishedOntology, raw?: unknown): Promise<unknown>;
  getMediaSet(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  uploadMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  commitMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  getMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  listMediaItems(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  deleteMediaItem(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
}

export interface FullTextSearchServiceLike {
  search(access: Access, model: PublishedOntology, raw: unknown): Promise<unknown>;
  reindex?(access: Access, model: PublishedOntology, raw?: unknown): Promise<unknown>;
}

export interface OntologyServicesOptions {
  listenerSecrets?: ListenerSecretResolver;
  dataConnections?: DataConnectionOptions;
  allowLocalHttp?: boolean;
  computeRegistry?: ComputeRegistry;
  workflowLlmDriver?: WorkflowLlmDriver;
  modelEgress?: ModelEgressGateway;
  componentApplier?: ComponentPackageApplier;
  verifyResidentApproval?: (scope: ResidentSuccessor) => Promise<unknown>;
  verifyAlignmentMigrationApproval?: (scope: AlignmentMigration) => Promise<unknown>;
  stagedSql?: StagedOntologySqlServiceOptions;
  datasets?: DatasetsServiceLike;
  mediaSets?: MediaSetsServiceLike;
  fullTextSearch?: FullTextSearchServiceLike;
}

export type OntologyService = {
  schema: z.ZodType;
  mcpInputSchema: McpServiceInputSchema;
  description: string;
  write: boolean;
  httpOnly?: true;
  invoke: (principal: Principal, input: unknown, organizationId?: string) => Promise<unknown>;
  invokeForMcpOperator?: (principal: Principal, input: unknown, organizationId?: string) => Promise<unknown>;
};
export type OntologyServiceMap = Map<string, OntologyService>;

export const DEFAULT_ONTOLOGY_SERVICE_CACHE_SIZE = 32;
export const DEFAULT_HOT_READ_CACHE_SIZE = 256;
/** Bounded TTL for DB-backed hot-read entries so cross-process writes (e.g. indexer daemon, CLI) converge within 5s. */
export const DEFAULT_HOT_READ_TTL_MS = 5_000;

/** DB-backed hot reads subject to bounded cross-process TTL in addition to instant local invalidation. */
const DB_BACKED_HOT_READ_OPERATIONS = new Set([
  'installed_solution_views',
  'machinery_reviews',
  'list_pipelines',
]);

/** All hot-read introspection operations (`machinery_processes` is pure release-immutable metadata, no TTL needed). */
const HOT_READ_OPERATIONS = new Set([
  ...DB_BACKED_HOT_READ_OPERATIONS,
  'machinery_processes',
]);

interface HotReadCacheState {
  entries: Map<string, { value: unknown; expiresAt: number }>;
  hits: number;
  misses: number;
}

const hotReadCaches = new WeakMap<Database, HotReadCacheState>();
let hotReadClock: () => number = () => Date.now();
let hotReadTtlMs = DEFAULT_HOT_READ_TTL_MS;

function getHotReadCache(db: Database): HotReadCacheState {
  let state = hotReadCaches.get(db);
  if (!state) {
    state = { entries: new Map(), hits: 0, misses: 0 };
    hotReadCaches.set(db, state);
  }
  return state;
}

/** Returns hit/miss/size metrics for the commit-watermarked hot-read LRU cache on `db`. */
export function getHotReadCacheStats(db: Database) {
  const state = getHotReadCache(db);
  return { hits: state.hits, misses: state.misses, size: state.entries.size, maxEntries: DEFAULT_HOT_READ_CACHE_SIZE };
}

/** Clears the commit-watermarked hot-read LRU cache on `db` (useful in tests). */
export function clearHotReadCache(db: Database): void {
  hotReadCaches.get(db)?.entries.clear();
}

/**
 * Overrides the clock and/or TTL used by DB-backed hot-read cache entries for fast deterministic tests.
 * Call the returned restore callback (or pass no arguments) to reset to production defaults.
 */
export function configureHotReadCacheForTest(options?: { now?: () => number; ttlMs?: number }): () => void {
  const prevClock = hotReadClock;
  const prevTtl = hotReadTtlMs;
  hotReadClock = options?.now ?? (() => Date.now());
  hotReadTtlMs = options?.ttlMs ?? DEFAULT_HOT_READ_TTL_MS;
  return () => {
    hotReadClock = prevClock;
    hotReadTtlMs = prevTtl;
  };
}

/**
 * Cryptographic security fingerprint binding cached responses strictly to one principal's owner,
 * verified actor, OAuth scopes, readable/writable org scopes, grants, property security, object policies,
 * group/marking memberships, Workbench role, and sandbox mode. Never shared across different principals.
 */
export function principalScopeFingerprint(access: Access, ontology: string, sandboxEnabled: boolean): string {
  return digest({
    owner: access.principal.owner,
    actorOwner: access.actorOwner,
    memberAccess: Boolean(access.principal.memberAccess),
    scopes: [...access.principal.scopes].sort(),
    readableScopes: access.readableScopes,
    writableScopes: access.writableScopes,
    visibilityDigest: access.visibilityDigest,
    workbenchRole: access.workbenchRole(ontology),
    sandboxEnabled,
  });
}

/** Bounded LRU cache for non-default Ontology service maps; the default ontology stays pinned. */
export class OntologyServiceCache {
  readonly defaultServices: OntologyServiceMap;
  readonly maxEntries: number;
  private readonly entries = new Map<string, OntologyServiceMap>();
  private hitCount = 0;
  private missCount = 0;
  constructor(
    readonly defaultOntologyId: string,
    private readonly build: (ontologyId: string) => OntologyServiceMap,
    maxEntries = DEFAULT_ONTOLOGY_SERVICE_CACHE_SIZE,
  ) {
    this.maxEntries = Number.isFinite(maxEntries)
      ? Math.max(0, Math.trunc(maxEntries))
      : DEFAULT_ONTOLOGY_SERVICE_CACHE_SIZE;
    this.defaultServices = build(defaultOntologyId);
  }
  get(ontologyId?: string): OntologyServiceMap {
    if (!ontologyId || ontologyId === this.defaultOntologyId) return this.defaultServices;
    const cached = this.entries.get(ontologyId);
    if (cached) {
      this.hitCount++;
      this.entries.delete(ontologyId);
      this.entries.set(ontologyId, cached);
      return cached;
    }
    this.missCount++;
    const created = this.build(ontologyId);
    if (this.maxEntries > 0) {
      if (this.entries.size >= this.maxEntries) {
        const oldest = this.entries.keys().next().value;
        if (oldest !== undefined) this.entries.delete(oldest);
      }
      this.entries.set(ontologyId, created);
    }
    return created;
  }
  get size() {
    return this.entries.size;
  }
  stats() {
    return { hits: this.hitCount, misses: this.missCount, size: this.entries.size, maxEntries: this.maxEntries };
  }
}

const emptyObjectSchema = z.strictObject({});
const idSchema = z.strictObject({ id: z.uuid() });
const deleteSetSchema = idSchema.extend({ revision: z.number().int().positive() });
const readMaterializationSchema = idSchema.extend({ cursor: z.string().optional() });
const materializedLinksSchema = idSchema.extend({ after: z.number().int().min(0).optional() });
const editHistorySchema = z.strictObject({
  object: objectRefSchema,
  after: z.string().optional(),
  limit: z.number().int().min(1).max(100).optional(),
});
const editPolicySchema = z.strictObject({
  type: z.string(),
  policy: conflictPolicySchema,
  propertyPolicies: propertyPoliciesSchema.optional(),
  sourcePriorities: sourcePrioritiesSchema.optional(),
});
const effectStatusSchema = z.strictObject({ requestId: z.string().min(1).max(128) });
const retryEffectSchema = z.strictObject({ id: z.string().regex(/^[a-f0-9]{64}$/) });
const readObjectSchema = z.strictObject({ object: objectRefSchema, scenarioId: z.uuid().optional() });
const followPageFields = {
  limit: z.number().int().min(1).max(MAX_FOLLOW_LINKS_LIMIT).optional(),
  cursor: z.string().min(1).max(MAX_FOLLOW_CURSOR_BYTES).optional(),
  orderBy: orderSchema.optional(),
  truncate: z.boolean().optional(),
  complete: z.boolean().optional(),
};
const followLinksSchema = z.strictObject({
  object: objectRefSchema,
  link: z.string(),
  as: z.string().min(1).optional(),
  scenarioId: z.uuid().optional(),
  ...followPageFields,
});
const followLinksBatchSchema = z.strictObject({
  objects: z.array(objectRefSchema).min(1).max(100),
  link: z.string(),
  as: z.string().min(1).optional(),
  scenarioId: z.uuid().optional(),
  perSourceLimit: z.number().int().min(1).max(DEFAULT_FOLLOW_LINKS_COMPLETE_LIMIT).optional(),
  truncate: z.boolean().optional(),
});
const followAsOfSchema = z.strictObject({
  object: objectRefSchema,
  link: z.string().min(1),
  as: z.string().min(1).optional(),
  asOf: asOfSchema,
  ...followPageFields,
});
const objectViewInputSchema = z.strictObject({ type: z.string() });
const exploreGraphSchema = graphSchema.extend({ scenarioId: z.uuid().optional() });
const mapObjectsSchema = mapSchema.extend({ scenarioId: z.uuid().optional() });
const semanticSearchServiceSchema = semanticSearchSchema.extend({ scenarioId: z.uuid().optional() });
const semanticStatusServiceSchema = semanticStatusSchema.extend({ scenarioId: z.uuid().optional() });
const openScenarioSessionSchema = z.strictObject({ ttlSeconds: z.number().int().min(60).max(86400).optional() });
const closeScenarioSessionSchema = z.strictObject({ sessionId: z.uuid() });
const trialCandidateScenariosSchema = z.strictObject({
  release: z.string().regex(/^[0-9a-f]{64}$/),
  trial: trialScenariosSchema.optional(),
  installationId: z.uuid().optional(),
  suite: evaluationSuiteRef.optional(),
}).refine(input => input.trial ? !input.installationId && !input.suite : Boolean(input.installationId && input.suite),
  'Supply an inline trial or an installation and a pinned suite');
const inspectScenarioContinuationSchema = z.strictObject({ id: z.uuid(), revision: z.number().int().positive() });
const shareScenarioSchema = z.strictObject({
  id: z.uuid(),
  revision: z.number().int().positive(),
  readers: z.array(z.string()).max(100),
});
const undoActionSchema = z.strictObject({ originalRequestId: z.string().min(1), requestId: z.string().min(1) });
const scenarioRevisionSchema = idSchema.extend({ revision: z.number().int().positive() });
const inviteScenarioReviewersSchema = scenarioRevisionSchema.extend({
  reviewers: z.array(z.string().min(1).max(200)).max(100),
});
const pendingScenarioReviewsSchema = z.strictObject({ page: z.number().int().min(1).max(1000).default(1) });
const approveScenarioReviewSchema = scenarioRevisionSchema.extend({
  snapshot: z.string().regex(/^[a-f0-9]{64}$/),
  decision: z.record(z.string(), z.unknown()).optional(),
});
const rejectScenarioReviewSchema = scenarioRevisionSchema.extend({ snapshot: z.string().regex(/^[a-f0-9]{64}$/) });
const saveMachineryCasesSchema = z.strictObject({
  analysis: machineryAnalysisSchema,
  name: z.string().min(1).max(200),
  requestId: z.string().min(1).max(128),
  mode: z.enum(['static', 'dynamic']).default('static'),
});
const machineryProposeModelSchema = z.strictObject({
  type: ontologyName,
  model: machineryModelSchema,
  name: z.string().min(1).max(200),
  release: z.string().regex(/^[0-9a-f]{64}$/),
  project: ontologyName.optional(),
  analysis: machineryAnalysisSchema.optional(),
});
const refreshMachineryProposalEvidenceSchema = branchRevisionSchema.extend({ analysis: machineryAnalysisSchema });

const connectionNameSchema = z.strictObject({ connectionName: z.string().min(1).max(80) });
const listSnapshotsServiceSchema = z.strictObject({ connectionName: z.string().min(1).max(80).optional() });
const registerDataConnectionServiceSchema = z.strictObject({
  name: z.string().min(1).max(80),
  kind: dataConnectionKindSchema,
  datasource: ontologyName.optional(),
  syncMode: syncModeSchema.optional(),
  watermarkColumn: z.string().min(1).max(128).optional(),
  secretRef: z.string().min(1).max(128).optional(),
  classification: classificationSchema.optional(),
  config: z.record(z.string(), z.unknown()),
});
const pipelineIdSchema = z.strictObject({ pipelineId: z.uuid() });
const buildIdSchema = z.strictObject({ buildId: z.uuid() });
const listPipelineBuildsServiceSchema = z.strictObject({
  pipelineId: z.uuid().optional(),
  limit: z.number().int().min(1).max(200).optional(),
});
const listCandidateBundlesServiceSchema = z.strictObject({
  state: z.enum(['draft', 'evaluated', 'approved', 'superseded']).optional(),
  limit: z.number().int().min(1).max(200).optional(),
});
const solutionPackageAndOverlaySchema = z.strictObject({
  package: z.record(z.string(), z.unknown()),
  overlay: z.record(z.string(), z.unknown()),
});
const solutionInstallationIdSchema = z.strictObject({ installationId: z.uuid() });
const listSolutionInstallationsServiceSchema = z.strictObject({
  customerId: z.string().min(1).max(80).optional(),
  solutionId: z.string().min(1).max(80).optional(),
});
const traceObjectLineageSchema = z.strictObject({ object: objectRefSchema });
const tracePropertyLineageSchema = z.strictObject({ objectType: ontologyName, property: ontologyName });
const bundleDigestSchema = z.strictObject({ bundleDigest: z.string().min(1).max(128) });
const evaluateBundleGateSchema = z.strictObject({
  bundleDigest: z.string().min(1).max(128),
  requiredPolicies: z.array(policyRequirementInputSchema).max(32).optional(),
});
const simulateBundleGateSchema = z.strictObject({
  bundleDigest: z.string().min(1).max(128),
  requiredPolicies: z.array(policyRequirementInputSchema).max(32),
});
const analyzeImpactServiceSchema = analyzeImpactSchema.safeExtend({
  ontologyRelease: z.string().min(1).max(128).optional(),
});
const listResourcesServiceSchema = listResourcesSchema.safeExtend({
  ontologyRelease: z.string().min(1).max(128).optional(),
});
const resourceLineageServiceSchema = resourceLineageSchema.safeExtend({
  ontologyRelease: z.string().min(1).max(128).optional(),
});
const compareSampleBuildsServiceSchema = compareSampleBuildsSchema.safeExtend({
  baselineRelease: z.string().min(1).max(128).optional(),
  candidateRelease: z.string().min(1).max(128).optional(),
});

export function ontologyServices(
  db: Database,
  metadata: Metadata,
  bindings: Bindings & { registerServices?: RegisterServices; projectTaskResult: TaskResultProjection; scenarioDecisions?: ScenarioDecisionSupport<Record<string,unknown>,unknown> },
  functions: Functions,
  effects: Effects,
  actions: Actions,
  ontologyId = metadata.ontologyId,
  serviceOptions?: OntologyServicesOptions,
): OntologyServiceMap {
  const active = () => metadata.active(ontologyId);
  const resolveRelease = async (access: Access, release?: string) => {
    if (!release) return active();
    access.require(ontologyId, 'view_definition', ontologyId);
    const model = await metadata.get(release);
    if (model.document.id !== ontologyId) {
      throw new NotFound('Ontology release is unavailable');
    }
    return model;
  };
  const evaluations = new ScenarioEvaluations(db, actions, functions);
  const workflowHistory = new WorkflowHistory(db, metadata, ontologyId);
  const applications = new Applications(db),
    automation = new Automation(db, metadata, actions, serviceOptions?.workflowLlmDriver),
    machinery = new MachineryReviews(db, metadata, evaluations),
    notifications = new ProcessNotifications(db, metadata),
    semantic = new SemanticSearch(db, functions),
    packages = new OntologyPackages(db, metadata, bindings);
  const sets = new ObjectSets(db),
    indexing = new Indexing(db, metadata),
    inboundListeners = new InboundListeners(db, metadata, functions, serviceOptions?.listenerSecrets ?? serviceOptions?.dataConnections?.secrets),
    decisionLoop = new DecisionLoopEngine(db, functions),
    timeSeries = new TimeSeriesSync(db),
    materializations = new Materializations(db),
    organizations = new Organizations(db),
    governance = new Governance(db, metadata, bindings),
    lineage = new Lineage(db);
  const rawConnOpts = serviceOptions?.dataConnections;
  const resolvedAllowLocalHttp = rawConnOpts?.allowLocalHttp ?? serviceOptions?.allowLocalHttp;
  const connOpts: DataConnectionOptions | undefined = rawConnOpts
    ? {
        ...rawConnOpts,
        ...(resolvedAllowLocalHttp !== undefined ? { allowLocalHttp: resolvedAllowLocalHttp } : {}),
      }
    : undefined;
  const dataConnections = new DataConnections(db, {
    ...(connOpts ?? {}),
    allowedInputRoots: connOpts?.allowedInputRoots ?? [],
    ...(resolvedAllowLocalHttp !== undefined ? { allowLocalHttp: resolvedAllowLocalHttp } : {}),
  });
  const notificationEgress = new NotificationEgressDispatcher(db, {
    allowLocalHttp: resolvedAllowLocalHttp,
    secrets: serviceOptions?.listenerSecrets ?? connOpts?.secrets,
    allowedSecretRefs: configuredNotificationEgressSecretAllowlist(),
    dnsLookup: connOpts?.dnsLookup,
  });
  const inputSnapshots = connOpts ? new InputSnapshots(db, connOpts) : undefined;
  const pipelines = connOpts ? new Pipelines(db, { ...connOpts, functions }) : undefined;
  const pipelineSync = connOpts ? new PipelineSyncScheduler(db, { ...connOpts, functions }) : undefined;
  const solutionInstaller = new SolutionInstaller(
    db,
    connOpts
      ? { dataConnections: connOpts, pipelines: { ...connOpts, functions } }
      : {},
  );
  const componentApplier = serviceOptions?.componentApplier ?? new ComponentPackageApplier(db, {
    componentFunctions: functions.componentHost,
    dataConnections: connOpts,
    allowOfflineArtifactStore: !functions.componentHost,
  });
  const stagedSql = new StagedOntologySqlService(db, serviceOptions?.stagedSql);
  const candidateBundles = new CandidateBundles(db, connOpts ? { ...connOpts, functions } : undefined);
  const activeModelEgress = serviceOptions?.modelEgress ?? configuredModelEgress(db, { resilience: functions.providerResilience });
  const computeRegistry = serviceOptions?.computeRegistry ?? new ComputeRegistry(db, {
    secrets: connOpts?.secrets,
    allowLocalHttp: resolvedAllowLocalHttp,
    dnsLookup: connOpts?.dnsLookup,
    resilience: functions.providerResilience,
    modelEgress: activeModelEgress,
  });
  const workflowStepTrials = new WorkflowStepTrials(db, actions, functions, {
    driver: serviceOptions?.workflowLlmDriver,
    modelEgress: activeModelEgress,
    sandbox: db.sandboxEnabled,
  });
  const workflowTrials = new WorkflowTrials(
    db,
    metadata,
    actions,
    functions,
    serviceOptions?.workflowLlmDriver,
    activeModelEgress,
  );
  const resourceCatalog = new ResourceCatalog(db);
  const requireSnapshots = () => {
    if (!inputSnapshots) {
      throw new Conflict('Pipeline snapshot storage is not configured (set EIGOS_PIPELINE_SNAPSHOT_DIR or HostAppOptions.dataConnections)');
    }
    return inputSnapshots;
  };
  const requirePipelines = () => {
    if (!pipelines) {
      throw new Conflict('Pipeline runtime is not configured (set EIGOS_PIPELINE_SNAPSHOT_DIR or HostAppOptions.dataConnections)');
    }
    return pipelines;
  };
  const requirePipelineSync = () => {
    if (!pipelineSync) {
      throw new Conflict('Pipeline sync scheduler is not configured (set EIGOS_PIPELINE_SNAPSHOT_DIR or HostAppOptions.dataConnections)');
    }
    return pipelineSync;
  };
  const requireSolutionInstaller = () => solutionInstaller;
  const ontology = z.strictObject({ ontology: z.string().default(ontologyId) });
  const services: OntologyServiceMap = new Map();
  const personalDecisions = new Set([
    'approve_scenario_review', 'reject_scenario_review', 'review_branch', 'merge_branch', 'confirm_decision_outcome',
    'publish_workflow', 'publish_workflow_candidate', 'rollback_workflow', 'withdraw_workflow',
    'adjudicate_published_workflow_run', 'adjudicate_workflow_outcome', 'promote_workflow_graph',
    'install_solution_package', 'activate_solution_upgrade', 'apply_component', 'bind_endpoint_model', 'rollback_endpoint_model',
    'register_function_component', 'set_endpoint_traffic_split', 'set_bundle_policy',
  ]);
  const register = <S extends z.ZodType>(
    name: string,
    description: string,
    schema: S,
    write: boolean,
    run: (access: Access, input: z.output<S>) => Promise<unknown>,
    options?: { mcpOperatorRead?: true; httpOnly?: true; requiredScopes?: readonly string[]; mcpSchema?: z.ZodObject },
  ) => {
    const invoke = async (principal: Principal, raw: unknown, mcpOperatorRead: boolean, organizationId?: string) => {
      if (!mcpOperatorRead) requireScope(principal, write ? 'ontology:write' : 'ontology:read');
      if (options?.requiredScopes) {
        for (const scope of options.requiredScopes) {
          requireScope(principal, scope);
        }
      }
      let access = await Access.load(db, principal);
      if (personalDecisions.has(name)) access.requirePersonalDecision();
      if (organizationId !== undefined) {
        access = access.forOrganization(organizationId);
        if (write) access.requireWriteScope(access.principal.owner);
        else access.requireReadScope(access.principal.owner);
      }
      if (mcpOperatorRead) access.require(ontologyId, 'view_definition', ontologyId, true);
      const parsed = schema.parse(raw);
      const hasScenario = Boolean(
        parsed && typeof parsed === 'object' && 'scenarioId' in parsed && (parsed as { scenarioId?: unknown }).scenarioId != null,
      );
      if (!write && !hasScenario && HOT_READ_OPERATIONS.has(name)) {
        const model = await active();
        if (!model.scenario) {
          const commitWatermark = await db.getCommitWatermarks(access.readableScopes);
          const scopeFingerprint = principalScopeFingerprint(access, model.document.id, db.sandboxEnabled);
          const cacheKey = digest({
            ontology: model.document.id,
            releaseDigest: model.release,
            definitionDigest: model.digest,
            commitWatermark,
            introspectionSeq: db.introspectionMutationSeq,
            organization: organizationId ?? null,
            principalScopeFingerprint: scopeFingerprint,
            scenarioId: null,
            operation: name,
            mcpOperatorRead,
            canonicalInputHash: digest(parsed),
          });
          const cache = getHotReadCache(db);
          const now = hotReadClock();
          const cached = cache.entries.get(cacheKey);
          if (cached) {
            if (cached.expiresAt > now) {
              cache.hits++;
              cache.entries.delete(cacheKey);
              cache.entries.set(cacheKey, cached);
              return structuredClone(cached.value);
            }
            cache.entries.delete(cacheKey);
          }
          cache.misses++;
          const result = await run(access, parsed);
          if (!(await access.canReturn(access.dataRequirements()))) {
            throw new PermissionDenied('Result permissions changed');
          }
          const isDbBacked = DB_BACKED_HOT_READ_OPERATIONS.has(name);
          const storedAt = hotReadClock();
          const expiresAt = isDbBacked ? storedAt + Math.max(0, hotReadTtlMs) : Number.POSITIVE_INFINITY;
          cache.entries.delete(cacheKey);
          if (expiresAt > storedAt) {
            cache.entries.set(cacheKey, { value: structuredClone(result), expiresAt });
          }
          while (cache.entries.size > DEFAULT_HOT_READ_CACHE_SIZE) {
            const oldest = cache.entries.keys().next().value;
            if (oldest === undefined) break;
            cache.entries.delete(oldest);
          }
          return result;
        }
      }
      const result = await run(access, parsed);
      if (!write && !(await access.canReturn(access.dataRequirements())))
        throw new PermissionDenied('Result permissions changed');
      return result;
    };
    services.set(name, {
      schema,
      mcpInputSchema: extendMcpServiceSchema(options?.mcpSchema ?? schema),
      description,
      write,
      ...(options?.httpOnly && { httpOnly: true }),
      invoke: (principal, raw, organizationId) => invoke(principal, raw, false, organizationId),
      ...(!write && options?.mcpOperatorRead && ontologyId === 'Eigos' && {
        invokeForMcpOperator: (principal, raw, organizationId) => invoke(principal, raw, true, organizationId),
      }),
    });
  };
  const define = async (access:Access) => {
    const model=await active();
    access.require(model.document.id,'edit_definition',model.document.id);
    return model;
  };
  register('workbench_access','Report the verified account’s Workbench role and available editing scope.',
    emptyObjectSchema.extend({ solutionEvaluation: z.literal(true).optional() }),false,async (a,input)=>{
      const model=await active(), ontology=model.document.id;
      a.require(ontology,'view_definition',ontology);
      a.observeRequestClassification(model.document.classification);
      const role=a.workbenchRole(ontology), writable=a.principal.scopes.includes('ontology:write');
      const result = {role,ontology,version:model.document.version,release:model.release,
        canAuthorWorkflows:writable && a.allows({ontology,resource:ontology,permission:'edit_definition'}),
        canPublishWorkflows:writable && role==='admin'};
      if (!input.solutionEvaluation) return result;
      requireScope(a.principal, 'ontology:write');
      a.requireWriteScope(a.principal.owner);
      a.require(ontology, 'edit_definition', ontology);
      a.require(ontology, 'manage_definition', ontology);
      requireSolutionInstaller();
      await db.withOwner(a.actorOwner, () => db.transaction(async tx => {
        await db.query('SET TRANSACTION READ ONLY', [], tx);
        await metadata.requireSolutionEvaluationCatalog(tx);
      }));
      return {...result, solutionEvaluation: { contract: 'solution-activation-evidence-v1',
        owner: a.principal.owner, actor: a.actorOwner, runtimeId: db.runtimeIdForOntology(ontology) }};
    });
  register('installed_solution_views', 'List callable business views from active Solution installations in this scope.',
    emptyObjectSchema, false, async a => installedSolutionViews(db, a, await active()));
  register('save_workshop_view', 'Install or update a validated Workshop SolutionView bundle in the active scope.',
    saveWorkshopViewSchema, true, async (a, input) => saveWorkshopView(db, a, await active(), input));
  register('save_workshop_app', 'Install or update a validated reactive WorkshopApp definition with DAG-checked variables and widgets in the active scope.',
    workshopAppSchema, true, async (a, input) => saveWorkshopApp(db, a, await active(), input));
  register('list_workshop_apps', 'List authorized reactive WorkshopApp definitions in the active scope with CBAC and property/action redaction.',
    emptyObjectSchema, false, async a => listWorkshopApps(db, a, await active()));
  register('get_object_sync_status', 'Read captured and business-visible observation times for pipelines supplying an installed object view.',
    z.strictObject({ installationId: z.uuid(), objectType: z.string().min(1).max(120) }), false,
    async (a, input) => objectSyncStatus(db, a, await active(), input));
  register('published_workflows','List compatible published Workflows the caller can use.',
    emptyObjectSchema,false,async a=>automation.listPublishedWorkflows(a,await active()));
  register('publish_workflow','Publish an exact Workflow draft revision for authorized users.',
    publishWorkflowSchema,true,async(a,input)=>automation.publishWorkflow(a,await active(),input));
  register('rollback_workflow','Restore a previously published Workflow revision in this scope without editing the draft.',
    rollbackWorkflowSchema,true,async(a,input)=>automation.rollbackWorkflow(a,await active(),input));
  register('withdraw_workflow','Withdraw an exact published Workflow revision.',
    withdrawWorkflowSchema,true,async(a,input)=>automation.withdrawWorkflow(a,await active(),input));
  if (automation.workflowHistoryEnabled) {
    const httpOnly = { httpOnly: true } as const;
    register('list_workflow_revisions', 'List recorded revision metadata and the current draft and publication pointers.',
      workflowHistoryPageSchema, false, (a, input) => workflowHistory.listRevisions(a, input), httpOnly);
    register('get_workflow_revision', 'Read an exact recorded Workflow snapshot.',
      workflowRevisionSchema, false, (a, input) => workflowHistory.getRevision(a, input), httpOnly);
    register('diff_workflow_revisions', 'Compare two recorded Workflow snapshots within bounded limits.',
      workflowRevisionDiffSchema, false, (a, input) => workflowHistory.diffRevisions(a, input), httpOnly);
    register('list_workflow_publications', 'List recorded Workflow publication and rollback evidence.',
      workflowHistoryPageSchema, false, (a, input) => workflowHistory.listPublications(a, input), httpOnly);
  }
  register('inspect_workflow_evidence', 'Read verified publication runs, step receipts and independent business outcomes.',
    inspectWorkflowEvidenceSchema, false, (a, input) => db.transaction(async client =>
      workflowEvidence(db, client, a, await metadata.active(ontologyId, client, true), automation, input)));
  register('adjudicate_published_workflow_run', 'Independently assess one completed run of the current publication.',
    adjudicatePublishedRunSchema, true, (a, input) => db.transaction(async client =>
      workflowEvidence(db, client, a, await metadata.active(ontologyId, client, true), automation, input, true)), { httpOnly:true });
  register('promote_workflow_graph', 'Publish an independently approved or policy-authorized graph trial winner and schedule monitoring.',
    promoteWorkflowGraphSchema, true, async (a, input) => automation.promoteWorkflowGraph(a, await active(), input));
  const workflowMonitors = new WorkflowMonitors(db, metadata, ontologyId);
  register('configure_workflow_monitor', 'Enable or disable internal observation of an exact Workflow publication.',
    configureMonitorSchema, true, (a, input) => workflowMonitors.configure(a, input), { httpOnly: true });
  register('inspect_workflow_monitor', 'Read the last worker observation, policy recovery state and deduplicated alert history.',
    workflowMonitorSchema, false, (a, input) => workflowMonitors.inspect(a, input));
  register('adjudicate_workflow_outcome', 'Record one immutable business acceptance judgment on a completed published run.',
    adjudicateOutcomeSchema, true, (a, input) => workflowMonitors.adjudicate(a, input), { httpOnly: true });
  register('trial_workflow_graph',
    'Compare complete deterministic Workflow variants in rollback-only Scenarios with pinned training and holdout cases.',
    trialWorkflowGraphSchema, true, async (a, input) => trialWorkflowGraph(db, metadata, actions, functions, a, await active(), input));
  register('get_workflow_graph_receipt',
    'Read one scoped, immutable graph trial receipt and verify its digest.',
    graphReceiptSchema, false, async (a, input) => getWorkflowGraphReceipt(db, metadata, a, await active(), input));
  register('inspect_workflow_adoption',
    'Compare scoped runs pinned to a Workflow publication and its previous generation. Returns advice only.',
    inspectWorkflowAdoptionSchema, false, (a, input) => inspectWorkflowAdoption(db, metadata, ontologyId, a, input));
  register('inspect_workflow_revisions',
    'Read recorded Workflow revision metadata, optional immutable snapshot, and bounded diff under definition-editing permissions.',
    inspectWorkflowRevisionsSchema, false, (a, input) => workflowHistory.inspectRevisions(a, input));
  register('preview_workflow_structure',
    'Compare an ordered Action plan or cognitive tools against a published Workflow. Optional Scenario validation rolls back all Action edits.',
    previewWorkflowStructureSchema, false, async (a, input) => automation.workflowStructure(a, await active(), input));
  register('stage_workflow_structure_draft',
    'Recheck the exact structure preview under manage_definition and save a separate unpublished Workflow draft.',
    stageWorkflowStructureSchema, true, async (a, input) => automation.workflowStructure(a, await active(), input, true),
    { httpOnly: true, requiredScopes: ['ontology:read'] });
  register('create_workflow_candidate_revision',
    'Create an immutable evolve_candidate Workflow revision against a published baseRevision without overwriting the human draft.',
    createWorkflowCandidateSchema, true, async (a, input) => automation.createWorkflowCandidateRevision(a, await active(), input));
  register('publish_workflow_candidate',
    'Publish an exact Workflow evolve_candidate revision under manage_definition without overwriting the human draft (fails closed on stale_base).',
    publishWorkflowCandidateSchema, true, async (a, input) => automation.publishWorkflowCandidate(a, await active(), input), { httpOnly: true });
  register('check_model_clearance',
    'Read-only, fail-closed model egress clearance check verifying both active owner model_clearances grant and installed driver capability.',
    checkModelClearanceSchema, false, async (a, input) => checkModelClearance(db, a, await active(), input, serviceOptions?.workflowLlmDriver));
  register('list_cleared_models',
    'List active model_clearances grants for the caller and their intersection with models supported by the installed Workflow driver.',
    listClearedModelsSchema, false, async (a, input) => listClearedModels(db, a, await active(), input, serviceOptions?.workflowLlmDriver));
  register(
    'trial_workflow_step',
    'Run a production-faithful cognitive workflow step trial across baseline and candidate variants in isolated temporary trial Scenarios with custom Ontology Edits evaluation functions and durable JCS receipt.',
    z.union([trialWorkflowStepSchema, singleWorkflowStepTrialSchema]),
    true,
    async (a, input) => {
      if ('cases' in input) {
        return workflowTrials.trialWorkflowStep(a, await active(), input);
      }
      return workflowStepTrials.trialStep(a, await active(), input);
    },
    { mcpSchema: trialWorkflowStepSchema },
  );
  register('get_trial_workflow_receipt',
    'Retrieve a persisted release-bound Workflow trial receipt by receiptId.',
    getTrialWorkflowReceiptSchema, false, async (a, input) => workflowTrials.getReceipt(a, await active(), input));
  register('list_trial_workflow_receipts',
    'List persisted Workflow trial receipts in the active scope.',
    listTrialWorkflowReceiptsSchema, false, async (a, input) => workflowTrials.listReceipts(a, await active(), input));
  register(
    'get_workflow_step_trial_receipt',
    'Read back a persisted immutable Evolve workflow-step trial receipt (including ledgerEntryId and budgetReservationId).',
    getWorkflowStepTrialReceiptSchema,
    false,
    async (a, input) => workflowStepTrials.getReceipt(a, await active(), input),
    { httpOnly: true },
  );
  register(
    'list_model_egress_reconciliations',
    'List persisted Foundry ModelEgress reconciliation handles (reservationId, idempotencyKey, tenantId, status, actuals, ledgerEntryId) strictly scoped by caller owner and tenant.',
    z.strictObject({
      status: z.enum(['reserved', 'dispatching', 'dispatched', 'held_unknown', 'expired_held_unknown', 'settled', 'released']).optional(),
      limit: z.number().int().min(1).max(200).optional(),
    }),
    false,
    async (a, input) => {
      const items = await activeModelEgress.listReconciliationHandles(a.principal.owner, { ...input, ontologyId });
      return { items };
    },
    { httpOnly: true },
  );
  register(
    'reconcile_model_egress_reservation',
    'Replay immutable persisted ModelEgress facts or (with dedicated budget:reconcile:override scope) settle an unknown-outcome reservation for a verified local handle matching caller owner and tenant.',
    z.strictObject({
      reservationId: z.string().min(1).max(200),
      outcome: z.enum(['succeeded', 'failed', 'canceled', 'failed_unbilled', 'unsent', 'outcome_unknown']).optional(),
      actual: z.strictObject({
        input_tokens: z.number().int().nonnegative(),
        output_tokens: z.number().int().nonnegative(),
        actual_cost_microusd: z.number().int().nonnegative(),
      }).optional(),
      providerRequestId: z.string().min(1).max(256).nullable().optional(),
      errorCode: z.string().min(1).max(160).nullable().optional(),
      provider: z.string().min(1).max(160).optional(),
      model: z.string().min(1).max(160).optional(),
      route: modelEgressRouteSchema.optional(),
    }),
    true,
    async (a, input) => {
      const tenantId = activeModelEgress.resolveReconciliationTenant(a.principal.owner, ontologyId);
      if (!tenantId) {
        throw new NotFound('ModelEgress reconciliation handle not found');
      }
      const existing = await activeModelEgress.getReconciliationHandle(input.reservationId, {
        ontologyId,
        owner: a.principal.owner,
        tenantId,
      });
      if (!existing) {
        throw new NotFound('ModelEgress reconciliation handle not found');
      }
      const authorizedOverride = a.principal.scopes.includes(MODEL_EGRESS_RECONCILE_OVERRIDE_SCOPE);
      const settlement = await activeModelEgress.reconcileReservation({
        ontologyId,
        reservationId: input.reservationId,
        owner: a.principal.owner,
        tenantId,
        outcome: input.outcome,
        actual: input.actual,
        providerRequestId: input.providerRequestId,
        errorCode: input.errorCode,
        provider: input.provider,
        model: input.model,
        route: input.route,
        authorizedOverride,
      });
      return {
        reservationId: settlement.reservationId,
        idempotencyKey: settlement.idempotencyKey ?? existing.idempotencyKey,
        tenantId: existing.tenantId,
        status: settlement.ledgerStatus ?? null,
        outcome: settlement.outcome,
        ledgerEntryId: settlement.ledgerEntryId,
        replayed: settlement.reconciliation?.replayed ?? false,
        reservedHeld: settlement.reconciliation?.reserved_held ?? null,
        actualSettled: settlement.reconciliation?.actual_settled ?? null,
      };
    },
    { httpOnly: true },
  );
  register('run_published_workflow','Execute an exact published Workflow revision against the caller’s authorized object.',
    runPublishedWorkflowSchema,true,async(a,input)=>automation.runPublishedWorkflow(a,await active(),input));
  const view = async (access: Access, scenarioId?: string) => {
    const model = await active();
    return scenarioId ? new Scenarios(db).view(access, model, scenarioId) : model;
  };
  register(
    'evaluate_set',
    'Evaluate a composed or saved object set with current permissions.',
    evaluateSetViewSchema,
    false,
    async (a, { scenarioId, ...input }) => sets.evaluate(a, await view(a, scenarioId), input),
  );
  register(
    'aggregate_set',
    'Group and aggregate a complete authorized object set.',
    aggregateSetViewSchema,
    false,
    async (a, { scenarioId, ...input }) => sets.aggregate(a, await view(a, scenarioId), input),
  );
  register(
    'save_set',
    'Save static membership or a dynamic set definition with explicit readers.',
    saveSetSchema,
    true,
    async (a, input) => sets.save(a, await active(), input),
  );
  register(
    'get_set',
    'Read a saved object set definition permitted to this identity.',
    idSchema,
    false,
    async (a, input) => sets.get(a, await active(), input.id),
  );
  register('list_sets', 'List owned and shared set definitions.', listSetsSchema, false, async (a, input) =>
    sets.list(a, await active(), input),
  );
  register(
    'delete_set',
    'Delete an owned saved set at its reviewed revision.',
    deleteSetSchema,
    true,
    async (a, input) => sets.remove(a, await active(), input.id, input.revision),
  );
  register(
    'submit_index',
    'Submit an authorized source transaction with ordered offset.',
    indexingInputSchema,
    true,
    async (a, input) => indexing.submit(a, await active(), input),
  );
  register('index_status', 'Read a durable receipt. Set includeStream for head, backlog age, retry eligibility and projection evidence at the applied cursor.',
    idSchema.extend({ includeStream: z.boolean().optional() }), false, async (a, input) =>
      indexing.inspect(a, await active(), input.id, input.includeStream),
  );
  register(
    'retry_index',
    'Retry a failed source transaction with its original identity.',
    idSchema,
    true,
    async (a, input) => indexing.retry(a, await active(), input.id),
  );
  register(
    'cancel_index',
    'Cancel an owned source transaction and skip its ordered offset.',
    idSchema,
    true,
    async (a, input) => indexing.cancel(a, await active(), input.id),
  );
  register(
    'create_inbound_listener',
    'Register an expiring, rate-limited inbound webhook listener (HMAC-SHA256 or Bearer) authorized by ingest_listener.',
    createInboundListenerSchema,
    true,
    async (a, input) => inboundListeners.create(a, await active(), input),
  );
  register(
    'list_inbound_listeners',
    'List owned inbound webhook listeners without returning secret material.',
    listInboundListenersSchema,
    false,
    async (a, input) => inboundListeners.list(a, await active(), input),
  );
  register(
    'revoke_inbound_listener',
    'Revoke an owned inbound webhook listener immediately.',
    revokeInboundListenerSchema,
    true,
    async (a, input) => inboundListeners.revoke(a, await active(), input),
  );
  register(
    'inbound_listener_deliveries',
    'Inspect delivery diagnostics or use eventPage to read ordered receipts for an owned active listener.',
    inboundDeliveriesQuerySchema,
    false,
    async (a, input) => input.eventPage
      ? inboundListeners.eventPage(a, await active(), input)
      : inboundListeners.deliveries(a, await active(), input),
  );
  register(
    'submit_stream_batch',
    'Push an idempotent Stream Proxy batch with automatic monotonic stream offset assignment.',
    streamBatchSchema,
    true,
    async (a, input) => inboundListeners.submitStreamBatch(a, await active(), input),
  );
  register(
    'mark_decision_ready',
    'Transition a pending DecisionRecord to ready_for_review once its independent observation has arrived.',
    markDecisionReadySchema,
    true,
    async (a, input) => decisionLoop.markReadyForReview(a, await active(), input),
  );
  register(
    'confirm_decision_outcome',
    'Verify an independent DecisionOutcomeObservation and record the reusable retrospective lesson on a DecisionRecord.',
    confirmDecisionOutcomeSchema,
    true,
    async (a, input) => decisionLoop.confirmOutcome(a, await active(), input),
  );
  register(
    'ingest_time_series',
    'Ingest numeric, string, or geotemporal (GTSR) points into time_series_points with strict CRS enforcement.',
    ingestTimeSeriesSchema,
    true,
    async (a, input) => timeSeries.ingest(a, await active(), input),
  );
  register(
    'ingest_time_series_batch',
    'Ingest up to 200 numeric, string, or geotemporal (GTSR) series batches (max 10,000 total points) atomically in one transaction with strict CRS and authorization enforcement.',
    ingestTimeSeriesBatchSchema,
    true,
    async (a, input) => timeSeries.ingestBatch(a, await active(), input),
  );
  register(
    'read_time_series',
    'Read and downsample an object-referenced TimeSeriesRef or GeotemporalSeriesRef via DataFusion or PostgreSQL under current permissions.',
    readTimeSeriesSchema,
    false,
    async (a, input) => {
      const model = await active();
      const kernels = Objects.kernels();
      const kernel = kernels.mode !== 'off' && db.readsAsOwner(a.principal.owner)
        ? await kernels.registry.kernelFor(db, model, false)
        : undefined;
      return timeSeries.read(a, model, input, kernel);
    },
  );
  register(
    'read_as_of',
    'Reconstruct an object snapshot at a bi-temporal (knowledgeAt / commitSeq, validAt) coordinate under current permissions.',
    z.strictObject({ object: objectRefSchema, asOf: asOfSchema }),
    false,
    async (a, input) => new Objects(db, await active(), a).read(input.object, input.asOf),
  );
  register(
    'follow_as_of',
    'Read an array of related objects at a bi-temporal coordinate under current permissions. Set limit, cursor, orderBy, truncate, or complete to request a page (default limit 50, max 500).',
    followAsOfSchema,
    false,
    async (a, { object, link, as = object.type, asOf, ...page }) => {
      const graph = new Objects(db, await active(), a);
      return Object.values(page).some(value => value !== undefined)
        ? graph.followPage(object, link, as, page, asOf)
        : graph.follow(object, link, as, undefined, asOf);
    },
  );
  register(
    'materialize',
    'Capture resolved objects and links in an atomic authorized dataset.',
    materializationInputSchema,
    true,
    async (a, input) => materializations.capture(a, await active(), input),
  );
  register(
    'read_materialization',
    'Read a captured dataset after current object and property authorization.',
    readMaterializationSchema,
    false,
    async (a, input) => materializations.read(a, await active(), input.id, input.cursor),
  );
  register(
    'materialized_links',
    'Read authorized relationships from a materialization.',
    materializedLinksSchema,
    false,
    async (a, input) => materializations.links(a, await active(), input.id, input.after),
  );
  register(
    'edit_history',
    'Read object edit history under current security policies.',
    editHistorySchema,
    false,
    async (a, input) =>
      new EditHistory(db).read(new Objects(db, await active(), a), input.object, input.after, input.limit),
  );
  register(
    'execution_trace',
    'Read causal identities and states for an owned task, committed Action, externalRunId, or pipelineBuildId.',
    executionTraceSchema,
    false,
    (a, input) => new ExecutionTrace(db, metadata).read(a, ontologyId, input),
  );
  register(
    'record_trace_correlation',
    'Attach a durable externalRunId, upstream pipelineBuildId, or bundleDigest correlation anchor to an owned task, Scenario, or Action.',
    recordTraceCorrelationSchema,
    true,
    async (a, input) => new ExecutionTrace(db, metadata).recordCorrelation(a, await active(), input),
  );
  register(
    'validate_action',
    'Check a published Action’s parameters, object access and submission criteria without executing it.',
    actionCallSchema,
    true,
    async (a, input) => actions.validate(a, await view(a, input.scenarioId), input),
  );
  register(
    'apply_action_batch',
    'Atomically submit up to 200 live declarative Actions (including polymorphic Interface Actions) without declared effects or Scenario merges, each with its own request ID.',
    actionBatchSchema,
    true,
    async (a, input) => actions.applyBatch(a, await active(), input),
  );
  register(
    'execute_interface_action',
    'Polymorphically execute an Interface Action across a single object, a list of objects, or a matched Object Set (either live or staged in a Scenario).',
    executeInterfaceActionSchema,
    true,
    async (a, input) => actions.executeInterfaceAction(a, await view(a, input.scenarioId), sets, input),
  );
  register(
    'list_action_log',
    'List committed Action receipts for one publication using current Action definition permissions.',
    actionLogSchema,
    false,
    (a, input) => listActionLog(db, metadata, a, ontologyId, input),
  );
  register(
    'edit_policy',
    'Configure how source values and user edits resolve for one object type: a default policy, per-property policies, and per-property source priority lists. An omitted propertyPolicies or sourcePriorities keeps its stored value; {} clears it.',
    editPolicySchema,
    true,
    async (a, { type, policy, ...options }) => setConflictPolicy(db, a, await active(), type, policy, options),
  );
  register(
    'project',
    'Create or update a project for Ontology resource ownership.',
    projectSchema,
    true,
    (a, input) => governance.project(a, input),
  );
  if (ontologyId === metadata.ontologyId) bindings.registerServices?.(register, db, metadata, actions);
  register(
    'assign_project',
    'Assign published resources to a project.',
    assignProjectSchema,
    true,
    (a, input) => governance.assign(a, input),
  );
  register(
    'create_branch',
    'Create an isolated Ontology definition branch.',
    branchCreateSchema,
    true,
    (a, input) => governance.create(a, input),
  );
  register('get_branch', 'Inspect a definition branch and proposal.', idSchema, false, (a, input) =>
    governance.read(a, input.id),
  );
  register('list_branches', 'List accessible Ontology branches.', ontology, false, (a, input) =>
    governance.list(a, input.ontology),
  );
  register(
    'update_branch',
    'Update a branch at its expected revision.',
    branchUpdateSchema,
    true,
    (a, input) => governance.update(a, input),
  );
  register(
    'prepare_evolve_ontology_branch',
    'Prepare one optional property on an isolated branch from verified workflow trial and impact evidence. Requires independent review.',
    evolveBranchSchema,
    true,
    (a, input) => prepareEvolveBranch(db, metadata, bindings, governance, workflowTrials, candidateBundles, ontologyId, a, input),
  );
  register(
    'prepare_branch',
    'Validate branch bindings and prepare a candidate projection.',
    branchRevisionSchema,
    true,
    (a, input) => governance.prepare(a, input),
  );
  register(
    'review_branch',
    'Approve the exact candidate publication for a branch.',
    branchReviewSchema,
    true,
    (a, input) => governance.review(a, input),
  );
  register(
    'merge_branch',
    'Activate a reviewed candidate publication atomically.',
    branchReviewSchema,
    true,
    (a, input) => governance.merge(a, input),
  );
  register(
    'rebase_branch',
    'Rebase a branch onto the current Ontology definition.',
    branchRevisionSchema,
    true,
    (a, input) => governance.rebase(a, input),
  );
  register(
    'catch_up_branch',
    'Synchronize candidate data and require a fresh proposal review.',
    branchRevisionSchema,
    true,
    (a, input) => governance.catchUp(a, input),
  );
  register(
    'function_versions',
    'List registered function versions visible to this identity.',
    emptyObjectSchema,
    false,
    async (a) => {
      const model = await active();
      return functions
        .versions()
        .filter((fn) => model.functions.has(fn.name) && a.canDefine(model, 'function', fn.name)
          && (!a.hasClearanceLimit() || a.canSeeModelData(model.document.classification) && a.canSeeModelData(model.functions.get(fn.name)?.classification)));
    },
  );
  register(
    'effect_status',
    'Read Action effect delivery state.',
    effectStatusSchema,
    false,
    (a, input) => effects.status(a, input.requestId),
  );
  register(
    'retry_effect',
    'Retry a failed Action effect using its stable idempotency key.',
    retryEffectSchema,
    true,
    (a, input) => effects.retry(a, input.id),
  );
  register(
    'raw_definition',
    'Read the complete definition for authorized editing.',
    emptyObjectSchema,
    false,
    async (a) => {
      const model = await active();
      a.require(model.document.id, 'view_definition', model.document.id);
      if (a.workbenchRole(model.document.id)==='member') throw new PermissionDenied('Ontology management requires service team access');
      a.requireDefinitionDocument(model.document);
      return model.document;
    },
  );
  register(
    'read_object',
    'Read one authorized object.',
    readObjectSchema,
    false,
    async (a, input) => new Objects(db, await view(a, input.scenarioId), a).read(input.object),
  );
  register(
    'follow_links',
    'Read an array of up to 100 related objects, with an error on overflow. Set limit, cursor, orderBy, truncate, or complete to request a page (default limit 50, max 500).',
    followLinksSchema,
    false,
    async (a, { object, link, as = object.type, scenarioId, ...page }) => {
      const graph = new Objects(db, await view(a, scenarioId), a);
      return Object.values(page).some(value => value !== undefined)
        ? graph.followPage(object, link, as, page)
        : graph.follow(object, link, as, DEFAULT_FOLLOW_LINKS_COMPLETE_LIMIT);
    },
  );
  register(
    'follow_links_batch',
    'Read related objects for up to 100 authorized source objects of the same type in one batched query.',
    followLinksBatchSchema,
    false,
    async (a, { objects, link, as, scenarioId, perSourceLimit, truncate }) => {
      const sourceType = objects[0]!.type;
      const graph = new Objects(db, await view(a, scenarioId), a);
      const { bySource, truncated } = await graph.followBatch(
        objects,
        link,
        sourceType,
        as ?? sourceType,
        {
          ...(perSourceLimit !== undefined ? { perSourceLimit } : {}),
          ...(truncate !== undefined ? { truncate } : {}),
        },
      );
      return {
        bySource: Object.fromEntries(bySource.entries()),
        truncated,
      };
    },
  );
  register(
    'object_view',
    'Read the configured object view.',
    objectViewInputSchema,
    false,
    async (a, input) => {
      const model = await active();
      const view = await applications.view(a, model, input.type);
      for (const field of view.properties) {
        const label = model.object(input.type).properties[field]?.classification;
        if (a.canSeeModelData(label)) a.observeRequestClassification(label);
      }
      for (const name of view.links) {
        const navigation = model.navigation(input.type, name);
        a.observeRequestClassification(model.links.get(navigation.link)?.classification);
        a.observeRequestClassification(model.objects.get(navigation.target)?.classification);
      }
      for (const action of view.actions) a.observeRequestClassification(model.actions.get(action)?.classification);
      return view;
    },
  );
  register(
    'save_object_view',
    'Save an object view configuration.',
    objectViewSchema,
    true,
    async (a, input) => applications.saveView(a, await active(), input),
  );
  register(
    'explore_graph',
    'Expand relationships from an authorized object.',
    exploreGraphSchema,
    false,
    async (a, { scenarioId, ...input }) => applications.graph(a, await view(a, scenarioId), input),
  );
  register(
    'map_objects',
    'Read authorized object coordinates.',
    mapObjectsSchema,
    false,
    async (a, { scenarioId, ...input }) => applications.map(a, await view(a, scenarioId), input),
  );
  register(
    'semantic_configure',
    'Configure a published embedding Function and vector index.',
    semanticConfigureSchema,
    true,
    async (a, input) => semantic.configure(a, await active(), input),
  );
  register(
    'semantic_index',
    'Index authorized current object text using the configured embedding Function.',
    semanticIndexSchema,
    true,
    async (a, input) => semantic.index(a, await active(), input),
  );
  register(
    'semantic_search',
    'Search authorized objects by meaning in the live Ontology or a Scenario. Pass from for documents linked to a business object.',
    semanticSearchServiceSchema,
    false,
    async (a, { scenarioId, ...input }) => semantic.search(a, await view(a, scenarioId), input),
  );
  register(
    'semantic_status',
    'Read semantic index coverage and model binding in the live Ontology or a Scenario.',
    semanticStatusServiceSchema,
    false,
    async (a, { scenarioId, name }) => semantic.status(a, await view(a, scenarioId), name),
  );
  register(
    'semantic_enable_auto_index',
    'Enable incremental Funnel 05.4 semantic vector maintenance for the caller’s authorized objects.',
    semanticAutoIndexSchema,
    true,
    async (a, input) => semantic.enableAutoIndex(a, await active(), input),
  );
  register(
    'semantic_disable_auto_index',
    'Pause incremental Funnel 05.4 semantic vector maintenance for the caller.',
    semanticDisableAutoIndexSchema,
    true,
    async (a, input) => semantic.disableAutoIndex(a, await active(), input),
  );
  register(
    'change_consumer_lag',
    'Inspect this owner’s commit-log lag across change subscriptions, observations, incremental semantic indexes and object rules.',
    z.strictObject({}),
    false,
    async (a) => {
      const model = await active();
      a.require(model.document.id, 'view_definition', model.document.id);
      return db.withOwner(a.principal.owner, () => consumerLag(db, a.principal.owner));
    },
  );
  register(
    'export_package',
    'Export authorized ontology resources with dependency closure.',
    exportPackageSchema,
    false,
    (a, input) => packages.export(a, input),
  );
  register(
    'import_package',
    'Prepare a shared or copied package import as a definition proposal.',
    importPackageSchema,
    true,
    (a, input) => packages.import(a, input),
  );
  register(
    'migrate_definitions',
    'Map resources into another Ontology through a proposal.',
    migrateDefinitionsSchema,
    true,
    (a, input) => packages.migrate(a, input),
  );
  register(
    'open_scenario_session',
    'Open a session for temporary scenarios.',
    openScenarioSessionSchema,
    true,
    (a, input) => new Scenarios(db).openSession(a, input.ttlSeconds),
  );
  register(
    'close_scenario_session',
    'Close the session and clean its temporary scenarios.',
    closeScenarioSessionSchema,
    true,
    (a, input) => new Scenarios(db).closeSession(a, input.sessionId),
  );
  register('trial_candidate_scenarios','Run an offline trial against a prepared definition and release projection without activating it.',
    trialCandidateScenariosSchema,true,async(a,input)=>{
      requireScope(a.principal,'ontology:read');
      const current=await active();
      a.require(current.document.id,'edit_definition',current.document.id);
      const candidate=await metadata.get(input.release);
      if(candidate.document.id!==current.document.id)throw new Conflict('Candidate belongs to another Ontology');
      metadata.checkBindings(candidate,bindings);
      return input.suite && input.installationId
        ? evaluations.trialSolutionSuite(a, metadata, current, candidate, input.installationId, input.suite)
        : evaluations.trial(a,candidate,input.trial!,current.release);
    });
  register('evaluation_suites','List saved evaluation suites and run references.',
    emptyObjectSchema,false,async a=>evaluations.listSuites(a,await active()));
  register('evaluation_cases_from_set','Generate trial case inputs from authorized Object Set members and their current revisions.',
    evaluationCasesFromSetSchema,false,async(a,input)=>evaluations.casesFromSet(a,await active(),input));
  register('save_evaluation_suite','Save a revisioned Scenario trial, optionally scoped to a Machinery Object Set.',
    saveEvaluationSuiteSchema,true,async(a,input)=>evaluations.saveSuite(a,await active(),input));
  register('run_evaluation_suite','Run a saved revision and retain a release-bound result receipt.',
    runEvaluationSuiteSchema,true,async(a,input)=>{
      requireScope(a.principal,'ontology:read');
      return evaluations.runSuite(a,await active(),input);
    });
  register('promote_evaluation_candidate','Re-evaluate a selected trial result and create a persisted Scenario for invited reviewers.',
    promoteEvaluationSchema,true,async(a,input)=>{
      requireScope(a.principal,'ontology:read');
      return evaluations.promote(a,await active(),input);
    });
  register('scenario_continuation_sources','List owned temporary or previous-release drafts with Action-journal readiness and recovery reasons.',
    emptyObjectSchema,false,async a=>new Scenarios(db).continuationSources(a,await active()));
  register('inspect_scenario_continuation','Read an owned historical draft difference under current permissions before re-proposing its business edits.',
    inspectScenarioContinuationSchema,false,
    async(a,input)=>new Scenarios(db).inspectContinuation(a,await active(),input.id,input.revision));
  register('continue_scenario','Replay a compatible Scenario journal into a new persisted draft with fresh review.',
    continueScenarioSchema,true,async (a,input)=>new Scenarios(db).continueScenario(a,await active(),input));
  register('preview_automation', 'Evaluate a saved automation against Scenario revisions and preview its Actions without enqueuing a live run.',
    automationPreviewSchema,true,async (a,input)=>automation.preview(a,await define(a),input));
  register(
    'scenario_trial_options',
    'List the authorized Actions and read-only Functions available for an offline Scenario trial.',
    emptyObjectSchema,
    false,
    async (access) => evaluations.options(access, await active()),
  );
  register(
    'compare_scenarios',
    'Compare exact Scenario revisions, cross-link Derived Property ripple impacts, Machinery state transitions, and shared metrics against one current Ontology baseline.',
    compareScenariosSchema,
    false,
    async (access, input) => evaluations.compare(access, await active(), input),
  );
  register(
    'analyze_scenario_impact',
    'Analyze a Scenario What-If impact against the live Ontology baseline, computing upstream/downstream Derived Property deltas across relationships and Machinery process state transitions.',
    analyzeScenarioImpactSchema,
    false,
    async (access, input) => analyzeScenarioImpact(db, access, await active(), new Scenarios(db, bindings.scenarioDecisions), input),
    { mcpOperatorRead: true },
  );
  register(
    'trial_scenarios',
    'Execute published Action variants offline on the same evidence, then roll back every trial.',
    trialScenariosSchema,
    true,
    async (access, input) => {
      requireScope(access.principal, 'ontology:read');
      return evaluations.trial(access, await active(), input);
    },
  );
  register(
    'share_scenario',
    'Share persisted Scenario metadata with specific readers.',
    shareScenarioSchema,
    true,
    async (a, input) => new Scenarios(db).share(a, await active(), input.id, input.revision, input.readers),
  );
  register(
    'undo_action',
    'Compensate recorded data edits after revision and permission checks.',
    undoActionSchema,
    true,
    async (a, input) => actions.undo(a, await active(), input.originalRequestId, input.requestId),
  );
  register(
    'rebase_scenario',
    'Rebase an owned proposal over compatible live object changes and issue a new revision.',
    scenarioRevisionSchema,
    true,
    async (a, input) => new Scenarios(db).rebase(a, await active(), input.id, input.revision),
  );
  register(
    'invite_scenario_reviewers',
    'Require an invited separate identity to approve the exact owned proposal revision before merge.',
    inviteScenarioReviewersSchema,
    true,
    async (a, input) => {
      const model = await active();
      if (!isScenarioReviewAction(model.actions.get(scenarioReviewActions.submit)))
        return new Scenarios(db).inviteReviewers(a, model, input.id, input.revision, input.reviewers);
      await actions.apply(a, model, scenarioReviewActions.submit, input, randomUUID());
      return { id: input.id, revision: input.revision + 1, reviewers: [...new Set(input.reviewers)].sort() };
    },
  );
  register(
    'pending_scenario_reviews',
    'List Scenario reviews invited to the authenticated account and currently visible to it.',
    pendingScenarioReviewsSchema,
    false,
    async (a, { page }) => new Scenarios(db).pendingReviews(a, await active(), page),
  );
  register(
    'inspect_scenario_review',
    'Read the proposed edits as an invited reviewer under current object and property permissions.',
    idSchema,
    false,
    async (a, input) => new Scenarios(db, bindings.scenarioDecisions).inspectReview(a, await active(), input.id),
  );
  register(
    'approve_scenario_review',
    'Approve the revision and snapshot returned by the invited reviewer inspection.',
    approveScenarioReviewSchema,
    true,
    async (a, input) => {
      const model = await active();
      if (!isScenarioReviewAction(model.actions.get(scenarioReviewActions.approve)))
        return new Scenarios(db, bindings.scenarioDecisions).approveReview(a, model, input.id, input.revision, input.snapshot, input.decision);
      await actions.apply(a, model, scenarioReviewActions.approve, input, randomUUID());
      return { id: input.id, revision: input.revision, reviewer: a.principal.owner, approved: true as const };
    },
  );
  register(
    'reject_scenario_review',
    'Reject the exact reviewed Scenario revision and snapshot.',
    rejectScenarioReviewSchema,
    true,
    async (a, input) => {
      const model = await active();
      if (!isScenarioReviewAction(model.actions.get(scenarioReviewActions.reject)))
        throw new Conflict('The published Scenario rejection Action is unavailable');
      await actions.apply(a, model, scenarioReviewActions.reject, input, randomUUID());
      return { id: input.id, revision: input.revision, reviewer: a.principal.owner, rejected: true as const };
    },
  );
  register(
    'save_workflow',
    'Save an authorized sequence of Actions with an optional reviewed Scenario proposal.',
    automation.workflowInputSchema,
    true,
    async (a, input) => automation.workflow(a, await define(a), input),
  );
  register(
    'save_rule',
    'Configure an object-set entry, field-change or due-time rule, or a committed process transition rule with optional related-object inputs or an agent_run notification.',
    saveRuleSchema,
    true,
    async (a, input) => automation.rule(a, await define(a), input),
  );
  register('workflows', 'List workflows.', emptyObjectSchema, false, async (a) =>
    automation.list(a, await define(a), 'workflows'),
  );
  register('rules', 'List rules and monitoring state.', emptyObjectSchema, false, async (a) =>
    automation.list(a, await define(a), 'object_rules'),
  );
  register(
    'pause_rule',
    'Pause an Automate rule in PostgreSQL so it does not trigger until explicitly resumed.',
    pauseRuleSchema,
    true,
    async (a, input) => automation.pauseRule(a, await define(a), input),
  );
  register(
    'resume_rule',
    'Explicitly resume a paused or storm-breaker-tripped Automate rule without resetting persisted daily run caps.',
    resumeRuleSchema,
    true,
    async (a, input) => automation.resumeRule(a, await define(a), input),
  );
  register(
    'process_status',
    'Read the current process state, its most recent visible transition and how long the state has been recorded.',
    processStatusSchema,
    false,
    async (a, input) => automation.processStatus(a, await active(), input),
  );
  register('machinery_rule_bindings','Read this owner’s process conditions, direct Action or Workflow effects, and latest visible run for each current revision.',
    processBindingsSchema,false,async(a,input)=>automation.processBindings(a,await active(),input));
  const interests=new ObservationInterests(db,metadata);
  register('start_observation_interest','Authorize an ordered, bounded observation of one original business object.',
    startInterestSchema,true,async(a,input)=>interests.start(a,await active(),input));
  register('observation_interests','Read owned observation progress, its next original-object check and continuity gaps.',
    listInterestsSchema,false,async(a,input)=>interests.list(a,await active(),input));
  register('cancel_observation_interest','Withdraw an owned observation interest and stop its outstanding checks.',
    cancelInterestSchema,true,async(a,input)=>interests.cancel(a,await active(),input));
  register('process_notifications','Read the delivered notifications of your process rules, newest first; unread only on request.',
    notificationsSchema,false,async(a,input)=>notifications.list(a,input));
  register('read_process_notification','Mark one of your process rule notifications as read.',
    readNotificationSchema,true,async(a,input)=>notifications.read(a,input));
  register(
    'emit_process_notification',
    'Emit or atomically collapse a notification under (owner, tenant_id, dedup_key) within collapseWindowSeconds, optionally targeting native external egress.',
    emitProcessNotificationSchema,
    true,
    async (a, input) => notifications.emit(a, await active(), input),
  );
  register(
    'list_notification_delivery_attempts',
    'Inspect the append-only external delivery attempt audit trail for a notification in the caller scope.',
    listNotificationDeliveryAttemptsSchema,
    false,
    async (a, input) => ({ items: await notifications.listDeliveryAttempts(a, input) }),
  );
  register(
    'register_notification_egress_target',
    'Register or update an SSRF-validated notification target. An agent_run needs a released workflow UUID, bearerTokenSecretRef and explicit dailyDeliveryLimit.',
    registerNotificationEgressTargetSchema,
    true,
    async (a, input) => notificationEgress.registerTarget(a, await active(), input),
  );
  register(
    'list_notification_egress_targets',
    'List registered native notification external delivery targets in the caller scope.',
    emptyObjectSchema,
    false,
    async (a) => ({ items: await notificationEgress.listTargets(a, await active()) }),
  );
  register(
    'delete_notification_egress_target',
    'Delete a registered native notification external delivery target by name.',
    deleteNotificationEgressTargetSchema,
    true,
    async (a, input) => notificationEgress.deleteTarget(a, await active(), input),
  );
  register(
    'deliver_process_notification',
    'Deliver or retry a pending/delivery_unknown notification via its configured native external egress target using its immutable delivery_id under at_least_once semantics.',
    deliverNotificationSchema,
    true,
    async (a, input) => notificationEgress.deliverNotification(a, await active(), input),
  );
  register(
    'sweep_process_notifications',
    'RLS-scoped backlog sweep for persisted pending external notifications (offline missed-NOTIFY recovery without requiring a second NOTIFY broadcast).',
    sweepNotificationsSchema,
    true,
    async (a, input) => notificationEgress.sweepPendingDeliveries(a, await active(), input),
  );
  register(
    'reconcile_process_notification',
    'Reconcile a delivery_unknown notification after out-of-band receipt verification.',
    reconcileNotificationSchema,
    true,
    async (a, input) => notificationEgress.reconcileDelivery(a, await active(), input),
  );
  register('machinery_processes', 'Discover authorized Ontology processes and their published reference models.',
    emptyObjectSchema, false, async a => listMachineryProcesses(a, await active()), { mcpOperatorRead: true });
  register('machinery_next_actions','Read the published Action transitions available to this process object.',
    machineryNextActionsInput,false,async(a,input)=>
      new MachineryExecution(db, actions).nextActions(await active(),a,input), { mcpOperatorRead: true });
  const processWatches = new ChangeSubscriptions(db,new Tasks(db,metadata),new MachineryWatchPlanner(db,metadata,new MachineryExecution(db,actions)), metadata);
  register('subscribe_changes','Subscribe to committed Ontology changes for types, links, queries, or geospatial geofence enter/exit transitions.',
    subscribeSchema,true,async(a,input)=>processWatches.subscribe(a,await active(),input));
  register('list_change_subscriptions','List active owned subscriptions, or read a page of committed change or machinery wakes with eventPage.',
    listChangeSubscriptionsSchema, false, async (a, { eventPage }) => eventPage
      ? processWatches.eventPage(a, await active(), eventPage)
      : processWatches.list(a));
  register('cancel_change_subscription','Cancel an active change or geofence subscription owned by the caller.',
    idSchema,true,async(a,{id})=>{ await processWatches.cancel(a,id,false); return {id}; });
  register('watch_machinery_process','Watch one process and refresh its Action candidates and observation schedules on committed changes.',
    watchMachinerySchema,true,async(a,input)=>processWatches.watchMachinery(a,await active(),input));
  register('cancel_machinery_watch','Stop a change subscription owned by the caller.',
    idSchema,true,async(a,{id})=>{ await processWatches.cancel(a,id,true); return {id}; });
  register('machinery_replan_changes','Refresh Action candidates for changed objects and their linked dependent processes. For a removed link, include its surviving process endpoint.',
    machineryReplanInput,false,async(a,input)=>new MachineryExecution(db,actions).replan(await active(),a,input), { mcpOperatorRead: true });
  register('machinery_analysis', 'Mine authorized process paths, compare observed transitions with a reference, and analyze dwell time.',
    machineryAnalysisSchema, false, async (a, input) => analyzeMachinery(db, a, await active(), input), { mcpOperatorRead: true });
  register('ocpm_mine', 'Mine multi-object Object-Centric Process Mining (OCPM) graphs across linked ObjectTypes with AND/XOR gateway discovery, token-replay conformance fitness/precision, and p50/p90/p99 dwell bottlenecks.',
    ocpmMineSchema, false, async (a, input) => mineOcpm(db, a, await active(), input), { mcpOperatorRead: true });
  register('ingest_machinery_history','Import idempotent observed transitions for an authorized history source.',
    machineryHistorySchema,true,async(a,input)=>ingestMachineryHistory(db,a,await active(),input));
  register('save_machinery_cases','Save the authorized matches of a Machinery filter as an Object Set: static keeps today\'s cases, dynamic analyzes again on each read.',
    saveMachineryCasesSchema,
    true,async(a,input)=>{
      requireScope(a.principal,'ontology:read');
      const model=await active(), result=await analyzeMachinery(db,a,model,input.analysis,true);
      if(!result.members?.length)throw new Conflict('The analysis contains no visible cases');
      if(!await a.canReturn(a.dataRequirements()))throw new Conflict('Machinery case permissions changed');
      if(input.mode==='dynamic'){
        if(input.analysis.setId||input.analysis.focus)throw new Conflict('A dynamic Machinery selection analyzes all readable processes or one object');
        return sets.save(a,model,{requestId:input.requestId,name:input.name,mode:'dynamic',set:{op:'machinery',analysis:input.analysis}});
      }
      return sets.save(a,model,{requestId:input.requestId,name:input.name,mode:'static',set:{op:'refs',objects:result.members}});
    });
  register('machinery_propose_model', 'Open a definition branch for a manual or mined process model at the observed release.',
    machineryProposeModelSchema, true, async (a, input) => {
      const current = await active();
      if (current.release !== input.release) throw new Conflict('Ontology changed; refresh the process analysis');
      const body = structuredClone(current.document);
      const definition = body.objectTypes.find(type => type.apiName === input.type);
      if (!definition) throw new Conflict('Select a local process definition in this Ontology');
      definition.machinery = input.model;
      const evidence = input.analysis && await analyzeProposal(db,a,current,input.analysis,input.type,input.model);
      return governance.create(a, { ontology: ontologyId, name: input.name, project: input.project,
        body, baseRelease: current.release }, evidence);
    });
  register('refresh_machinery_proposal_evidence','Recompute the evidence for this Machinery branch revision and reopen it for review.',
    refreshMachineryProposalEvidenceSchema,true,async (a,input)=>
      governance.refreshMachineryEvidence(a,input.id,input.revision,input.analysis));
  register('save_machinery_review', 'Save or disable periodic review of an authorized Machinery process.',
    machineryReviewSchema, true, async (a, input) => machinery.save(a, await active(), input));
  register('machinery_reviews', 'List owned periodic Machinery reviews and their latest analyzed windows.',
    emptyObjectSchema, false, async a => machinery.list(a, await active()));
  register('machinery_review', 'Read the last analyzed window with current process permissions.',
    idSchema, false, async (a, { id }) => machinery.read(a, await active(), id, false));
  register('run_machinery_review', 'Analyze the configured process now and record the authorized analysis window.',
    idSchema, true, async (a, { id }) => {
      requireScope(a.principal, 'ontology:read');
      return machinery.read(a, await active(), id, true);
    });
  register('workflow_runs', 'List workflow execution progress.', emptyObjectSchema, false, async (a) =>
    automation.list(a, await active(), 'workflow_runs'),
  );
  register(
    'run_workflow',
    'Run a saved workflow against an authorized object.',
    runWorkflowSchema,
    true,
    async (a, input) => automation.run(a, await define(a), input),
  );
  register(
    'retry_workflow',
    'Resume the remaining steps of a failed workflow.',
    idSchema,
    true,
    async (a, input) => automation.retry(a, await active(), input.id),
  );
  register('tasks', 'Read recent owned task runs.', emptyObjectSchema, false, async (a) => {
    const rows = (
      await db.query(`SELECT id FROM ${db.schema}.tasks
        WHERE owner=$1 AND ontology=$2 AND ($3::text IS NULL OR input->>'paClient'=$3)
        ORDER BY created_at DESC LIMIT 100`, [a.principal.owner, ontologyId, a.taskClient])
    ).rows;
    const tasks = new Tasks(db, metadata);
    return {
      items: await Promise.all(rows.map(async (row) => publicTask(await tasks.get(a.principal, row.id), bindings.projectTaskResult))),
    };
  });
  register(
    'bind_entity',
    'Bind a published source identity to a readable canonical object.',
    bindEntitySchema,
    true,
    async (a, input) => new EntityResolution(db).bind(a, await active(), input),
  );
  register(
    'lookup_entity',
    'Resolve a published source identity.',
    entityLookupSchema,
    false,
    async (a, input) => new EntityResolution(db).lookup(a, await active(), input),
  );
  register(
    'entity_history',
    'Read canonical identity binding audit.',
    entityHistorySchema,
    false,
    async (a, input) => new EntityResolution(db).history(a, await active(), input),
  );
  register(
    'cancel_workflow',
    'Cancel uncommitted workflow steps while preserving completed history.',
    idSchema,
    true,
    async (a, input) => automation.cancel(a, await active(), input.id),
  );
  register(
    'migrate_data',
    'Copy explicitly mapped authorized data into another Ontology.',
    migrateOntologyDataSchema,
    true,
    (a, input) => packages.migrateData(a, input),
  );
  register(
    'migration_receipt',
    'Read current-authorized cross-Ontology migration provenance.',
    readDataMigrationSchema,
    false,
    (a, input) => packages.migrationReceipt(a, input),
  );
  register('proposal_diff','Compare a definition proposal to its base.',idSchema,false,async(a,input)=>{
    const branch=await governance.read(a,input.id),base=await metadata.get(branch.base_release),changes=[];
    a.requireDefinitionDocument(base.document);
    for(const [kind,field] of Object.entries(resourceGroups)){
      const key=(item:{apiName:string;version?:unknown})=>item.apiName+(item.version?'@'+item.version:'');
      const before=new Map(((base.document as any)[field] as any[]??[]).map(item=>[key(item),item]));
      const after=new Map(((branch.body as any)[field]??[]).map((item:any)=>[key(item),item])) as Map<string,any>;
      for(const name of new Set([...before.keys(),...after.keys()]))if(digest(before.get(name)??null)!==digest(after.get(name)??null))changes.push({kind,name,before:before.get(name)??null,after:after.get(name)??null});
    }
    return {id:branch.id,revision:branch.revision,changes};
  });
  register(
    'create_organization',
    'Create a shared Organization partition and enroll the creator as admin.',
    createOrganizationSchema,
    true,
    (a, input) => organizations.create(a, input),
  );
  register(
    'get_organization',
    'Read an Organization metadata record visible to a verified member.',
    getOrganizationSchema,
    false,
    (a, input) => organizations.get(a, input),
  );
  register(
    'list_organizations',
    'List Organizations where the authenticated owner holds a membership.',
    listOrganizationsSchema,
    false,
    (a, input) => organizations.list(a, input),
  );
  register(
    'list_organization_members',
    'List members and roles of an accessible Organization.',
    getOrganizationSchema,
    false,
    (a, input) => organizations.listMembers(a, input),
  );
  register(
    'set_organization_member',
    'Grant or update viewer, editor, or admin membership in an Organization.',
    setOrganizationMemberSchema,
    true,
    (a, input) => organizations.setMember(a, input),
  );
  register(
    'remove_organization_member',
    'Remove a member from an Organization while preserving at least one admin.',
    removeOrganizationMemberSchema,
    true,
    (a, input) => organizations.removeMember(a, input),
  );
  register(
    'set_organization_status',
    'Activate or suspend an Organization partition.',
    setOrganizationStatusSchema,
    true,
    (a, input) => organizations.setStatus(a, input),
  );
  // D1: Data Connections & Immutable Input Snapshots
  register(
    'register_data_connection',
    'Register an external data connection (file_csv, file_parquet, postgres_readonly, or http_json) bound to a published DataSource.',
    registerDataConnectionServiceSchema,
    true,
    async (a, input) => dataConnections.register(a, await active(), registerDataConnectionSchema.parse(input)),
  );
  register(
    'list_data_connections',
    'List data connections visible in the active owner or Organization scope.',
    emptyObjectSchema,
    false,
    async a => ({ items: await dataConnections.list(a, await active()) }),
  );
  register(
    'probe_data_connection',
    'Probe schema column names, inferred types, and sample statistics for a registered data connection.',
    connectionNameSchema,
    false,
    async (a, input) => dataConnections.probeSchema(a, await active(), input.connectionName),
  );
  register(
    'capture_input_snapshot',
    'Capture an immutable SHA-256 input snapshot from a registered data connection.',
    captureInputSnapshotSchema,
    true,
    async (a, input) => requireSnapshots().capture(a, await active(), input),
  );
  register(
    'list_input_snapshots',
    'List immutable input snapshots visible in the active scope, optionally filtered by connectionName.',
    listSnapshotsServiceSchema,
    false,
    async (a, input) => ({ items: await requireSnapshots().list(a, await active(), input.connectionName) }),
  );
  register(
    'preview_input_snapshot',
    'Preview bounded rows from an immutable input snapshot under classification controls.',
    previewInputSnapshotSchema,
    false,
    async (a, input) => requireSnapshots().previewRows(a, await active(), input),
  );
  // D1: Pipelines, Data Expectations, Quarantine, Replay & Lineage
  register(
    'register_pipeline',
    'Register an immutable versioned data pipeline definition with transforms, EntityResolution, and Data Expectations.',
    registerPipelineSchema,
    true,
    async (a, input) => requirePipelines().register(a, await active(), input),
  );
  register(
    'get_pipeline',
    'Read an immutable pipeline definition by ID.',
    pipelineIdSchema,
    false,
    async (a, input) => requirePipelines().get(a, await active(), input.pipelineId),
  );
  register(
    'list_pipelines',
    'List immutable pipeline definitions visible in the active owner or Organization scope.',
    emptyObjectSchema,
    false,
    async a => ({ items: await requirePipelines().list(a, await active()) }),
  );
  register(
    'list_pipeline_builds',
    'List pipeline build records visible in the active scope, optionally filtered by pipelineId.',
    listPipelineBuildsServiceSchema,
    false,
    async (a, input) => ({ items: await requirePipelines().listBuilds(a, await active(), input) }),
  );
  register(
    'configure_pipeline_sync_schedule',
    'Configure or update a periodic interval or wall-clock dailyAt+timezone automated snapshot & pipeline sync schedule with optional fail-closed zero-retry auto-pause.',
    configurePipelineSyncScheduleBaseSchema,
    true,
    async (a, input) => requirePipelineSync().configure(a, await active(), input),
  );
  register(
    'list_pipeline_sync_schedules',
    'List configured automated pipeline sync schedules in the active scope.',
    emptyObjectSchema,
    false,
    async a => ({ items: await requirePipelineSync().list(a, await active()) }),
  );
  register(
    'set_pipeline_sync_schedule_enabled',
    'Enable or pause an automated pipeline sync schedule.',
    setPipelineSyncScheduleEnabledSchema,
    true,
    async (a, input) => requirePipelineSync().setEnabled(a, await active(), input),
  );
  register(
    'delete_pipeline_sync_schedule',
    'Delete the active scope’s pipeline sync schedule. Retry after any live worker lease finishes.',
    pipelineIdSchema,
    true,
    async (a, input) => requirePipelineSync().remove(a, await active(), input.pipelineId),
  );
  register(
    'preview_pipeline',
    'Dry-run a pipeline against fixed input snapshots without writing to live Ontology state.',
    previewPipelineSchema,
    false,
    async (a, input) => requirePipelines().preview(a, await active(), input),
  );
  register(
    'run_pipeline',
    'Execute a pipeline against fixed input snapshots, emitting valid rows to Indexing and quarantining failing rows. Set reuseScheduledBuild to share a matching full CSV upsert with an active skip-unchanged schedule. Omit it to recompute.',
    runPipelineSchema,
    true,
    async (a, input) => requirePipelines().run(a, await active(), input),
  );
  register(
    'get_pipeline_build',
    'Read a pipeline build record including row conservation counts and Data Expectation results.',
    buildIdSchema,
    false,
    async (a, input) => requirePipelines().getBuild(a, await active(), input.buildId),
  );
  const quarantine = new QuarantineService(db);
  register(
    'upsert_object',
    'Atomically create or update an Ontology object by declared natural uniqueKeys with onUnchanged noop semantics under owner/tenant RLS.',
    upsertObjectInputSchema,
    true,
    async (a, input) => {
      const model = await active();
      return db.withOwner(
        a.actorOwner,
        () => new Objects(db, model, a).upsertObject(input),
        { memberAccess: Boolean(a.principal.memberAccess), ontology: model.document.id },
      );
    },
  );
  register(
    'upsert_objects',
    'Atomically upsert a batch of Ontology objects by natural uniqueKeys with optional per-row quarantine of malformed rows.',
    upsertBatchInputSchema,
    true,
    async (a, input) => {
      const model = await active();
      return db.withOwner(
        a.actorOwner,
        () =>
          new Objects(db, model, a).upsertBatch(input.items, {
            quarantineInvalidRows: input.quarantineInvalidRows,
            sourceKind: input.sourceKind,
            sourceId: input.sourceId,
            datasource: input.datasource,
          }),
        { memberAccess: Boolean(a.principal.memberAccess), ontology: model.document.id },
      );
    },
  );
  register(
    'list_quarantined_rows',
    'List quarantined rows across pipeline builds, upserts, ingestion, or indexing under RBAC, classification, and RLS.',
    listQuarantinedRowsSchema,
    false,
    async (a, input) => {
      const model = await active();
      const pipelineOnly =
        Boolean(input.buildId)
        && !input.sourceKind
        && !input.sourceId
        && !input.objectType
        && !input.datasource
        && !input.status
        && !input.rowKey
        && Boolean(pipelines);
      if (pipelineOnly) {
        return { items: await requirePipelines().listQuarantined(a, model, input.buildId!, input.state) };
      }
      return { items: await quarantine.list(a, model, input) };
    },
  );
  register(
    'get_quarantined_row',
    'Read a single quarantined row by ID under strict owner/tenant RLS and RBAC/classification enforcement.',
    getQuarantinedRowSchema,
    false,
    async (a, input) => quarantine.get(a, await active(), input.id),
  );
  register(
    'replay_quarantined_row',
    'Repair and replay a single quarantined row atomically under strict owner/tenant RLS.',
    replayQuarantinedRowSchema,
    true,
    async (a, input) => {
      const model = await active();
      return quarantine.replay(a, model, input, {
        createObjects: client => new Objects(db, model, a, client),
        replayPipelineRow: pipelines
          ? (row, patch, resolutionNote) =>
              requirePipelines().replayQuarantined(a, model, {
                quarantinedRowIds: [row.id],
                patches: { [row.id]: patch },
                ...(resolutionNote ? { resolutionNote } : {}),
              })
          : undefined,
      });
    },
  );
  register(
    'dismiss_quarantined_row',
    'Dismiss an open quarantined row with an optional resolution note under strict owner/tenant RLS.',
    dismissQuarantinedRowSchema,
    true,
    async (a, input) => quarantine.dismiss(a, await active(), input),
  );
  register(
    'replay_quarantined_rows',
    'Selectively replay quarantined rows with optional field patches without re-running the entire build.',
    replayQuarantinedSchema,
    true,
    async (a, input) => requirePipelines().replayQuarantined(a, await active(), input),
  );
  register(
    'trace_object_lineage',
    'Trace an Ontology object back to its upstream pipeline builds, immutable input snapshots, row locators, and field edges.',
    traceObjectLineageSchema,
    false,
    async (a, input) => lineage.traceObject(a, await active(), input.object),
  );
  register(
    'trace_property_lineage',
    'Trace an Ontology property backward to its upstream source fields and transform edges.',
    tracePropertyLineageSchema,
    false,
    async (a, input) => lineage.traceProperty(a, await active(), input.objectType, input.property),
  );
  // D2: Cross-Layer Candidate Bundles, Impact Analysis, Sample Diff & Activation Gate
  register(
    'set_bundle_policy',
    'Configure required evaluation policies (and trusted evaluatorKind bindings) gating Ontology release activation.',
    setBundlePolicySchema,
    true,
    async (a, input) => candidateBundles.setPolicy(a, await active(), input),
  );
  register(
    'get_bundle_policy',
    'Read required evaluation policies and trusted evaluator provenance configuration for the active Ontology.',
    emptyObjectSchema,
    false,
    async a => candidateBundles.getFullPolicy(a, await active()),
  );
  register(
    'create_candidate_bundle',
    'Create an immutable cross-layer Candidate Bundle manifest bound to an Ontology release, pipelines, Wasm components, and agent/solution digests.',
    createCandidateBundleSchema,
    true,
    async (a, input) => candidateBundles.create(a, await resolveRelease(a, input.ontologyRelease), input),
  );
  register(
    'get_candidate_bundle',
    'Read a Candidate Bundle manifest and its current approval state.',
    bundleDigestSchema,
    false,
    async (a, input) => candidateBundles.get(a, await active(), input.bundleDigest),
  );
  register(
    'list_candidate_bundles',
    'List Candidate Bundles in the active owner or Organization scope, optionally filtered by state.',
    listCandidateBundlesServiceSchema,
    false,
    async (a, input) => ({ items: await candidateBundles.list(a, await active(), input) }),
  );
  register(
    'supersede_candidate_bundle',
    'Explicitly mark a Candidate Bundle as superseded so it can no longer receive attestations or satisfy activation gates.',
    bundleDigestSchema,
    true,
    async (a, input) => candidateBundles.supersede(a, await active(), input.bundleDigest),
  );
  register(
    'record_bundle_evaluation',
    'Record an immutable evaluation attestation (pipeline_diff, agent_eval, static_check, or human_signoff) for a Candidate Bundle.',
    recordBundleEvaluationSchema,
    true,
    async (a, input) => candidateBundles.recordEvaluation(a, await active(), input),
  );
  register(
    'evaluate_bundle_gate',
    'Evaluate whether a Candidate Bundle currently satisfies the unified effective activation policies (Platform ∪ Installation ∪ Solution ∪ optional additional release requirements) and return effectivePolicyDigest.',
    evaluateBundleGateSchema,
    false,
    async (a, input) => candidateBundles.evaluateGate(a, await active(), input.bundleDigest, input.requiredPolicies),
  );
  register(
    'simulate_bundle_gate',
    'Simulate gate evaluation against an alternate policy set for dry-run analysis (explicitly non-credential; cannot authorize formal release).',
    simulateBundleGateSchema,
    false,
    async (a, input) => candidateBundles.simulateGate(a, await active(), input.bundleDigest, input.requiredPolicies),
  );
  register(
    'verify_interface_compatibility',
    'Verify cross-solution and cross-version Interface contract compatibility between the active Ontology (or explicit baselineDocument) and a candidate OntologyDocument.',
    z.strictObject({
      candidateDocument: ontologySchema,
      baselineDocument: ontologySchema.optional(),
    }),
    false,
    async (a, input) => {
      a.require(ontologyId, 'view_definition', ontologyId);
      const baseDoc = input.baselineDocument ?? (await active()).document;
      return verifyCrossSolutionInterfaceCompatibility(baseDoc, input.candidateDocument);
    },
  );
  register(
    'diff_candidate_bundles',
    'Compute a structured cross-layer diff between two Candidate Bundles (Ontology release, pipelines, Wasm components, agent/solution digests, and external MDN Agents/compute artifacts).',
    diffCandidateBundlesSchema,
    false,
    async (a, input) => candidateBundles.diffBundles(a, await active(), input),
  );
  register(
    'get_bundle_delivery_provenance',
    'Return Apollo-compatible candidate_digest and evolve_provenance delivery verification metadata (including bound immutable model_artifact digests and policy evaluations) for a Candidate Bundle.',
    bundleDigestSchema,
    false,
    async (a, input) => candidateBundles.getDeliveryProvenance(a, await active(), input.bundleDigest),
  );
  register(
    'register_compute_endpoint',
    'Register or update a governed external Compute/Model endpoint (ML model, LLM, optimizer, GPU compute, or vector service) with SSRF protection, secretRef auth, and bound Ontology functions.',
    registerComputeEndpointSchema,
    true,
    async (a, input) => computeRegistry.register(a, await active(), input),
  );
  register(
    'list_compute_endpoints',
    'List authorized external Compute/Model endpoints in the active scope.',
    listComputeEndpointsSchema,
    false,
    async (a, input) => ({ items: await computeRegistry.list(a, await active(), input) }),
  );
  register(
    'set_compute_endpoint_status',
    'Set the lifecycle status (active, deprecated, disabled) of a registered external Compute/Model endpoint.',
    setComputeEndpointStatusSchema,
    true,
    async (a, input) => computeRegistry.setStatus(a, await active(), input),
  );
  register(
    'probe_compute_endpoint',
    'Probe a registered Compute/Model endpoint healthUrl via DNS-pinned SSRF-safe HTTP GET and compare reported active model artifact digest against the active EndpointModelBinding.',
    probeComputeEndpointSchema,
    false,
    async (a, input) => computeRegistry.probeEndpoint(a, await active(), input),
  );
  register(
    'invoke_compute_endpoint',
    'Invoke an active governed external Compute/Model endpoint (sync or async_callback) with DNS-pinned SSRF protection and persist an auditable invocation receipt with bound immutable model provenance.',
    invokeComputeEndpointSchema,
    true,
    async (a, input) => computeRegistry.invoke(a, await active(), input),
  );
  register(
    'get_compute_invocation',
    'Read a persisted external Compute/Model invocation receipt by ID in the active scope (optionally including recorded actual prediction outcomes).',
    getComputeInvocationSchema,
    false,
    async (a, input) => computeRegistry.getInvocation(a, await active(), input),
  );
  register(
    'list_compute_invocations',
    'List persisted Compute/Model invocations in the active scope with bounded SQL pagination, optionally filtered by endpointId/endpointName, modelArtifactDigest, status, or createdAt window.',
    listComputeInvocationsSchema,
    false,
    async (a, input) => computeRegistry.listComputeInvocationsPage(a, await active(), input),
  );
  register(
    'complete_compute_invocation',
    'Record the terminal result or error for a pending/queued/running/unknown Compute/Model invocation with idempotent callback deduplication.',
    completeComputeInvocationSchema,
    true,
    async (a, input) => computeRegistry.completeInvocation(a, await active(), input),
  );
  register(
    'reconcile_compute_invocation',
    'Reconcile an unresolved or unknown Compute/Model invocation to queued, running, succeeded, or failed.',
    reconcileComputeInvocationSchema,
    true,
    async (a, input) => computeRegistry.reconcileInvocation(a, await active(), input),
  );
  // Immutable ML Model Lifecycle Registry (TrainingRun, ModelArtifact, EndpointModelBinding, Prediction Outcomes)
  register(
    'register_training_run',
    'Register a governed ML TrainingRun linking dataset/pipeline snapshot digests, feature spec digest, hyperparameters, and optional GPU compute invocation.',
    registerTrainingRunSchema,
    true,
    async (a, input) => computeRegistry.registerTrainingRun(a, await active(), input),
  );
  register(
    'complete_training_run',
    'Transition an ML TrainingRun to running, succeeded, failed, or cancelled and record final training metrics.',
    completeTrainingRunSchema,
    true,
    async (a, input) => computeRegistry.completeTrainingRun(a, await active(), input),
  );
  register(
    'get_training_run',
    'Read a persisted ML TrainingRun record by ID in the active scope.',
    getTrainingRunSchema,
    false,
    async (a, input) => computeRegistry.getTrainingRun(a, await active(), input.trainingRunId),
  );
  register(
    'list_training_runs',
    'List governed ML TrainingRuns in the active scope, optionally filtered by modelName, targetVersion, or status.',
    listTrainingRunsSchema,
    false,
    async (a, input) => ({ items: await computeRegistry.listTrainingRuns(a, await active(), input) }),
  );
  register(
    'register_model_artifact',
    'Register an immutable ML ModelArtifact pinned to a SHA-256 artifactDigest; fails closed with 409 Conflict if (modelName, modelVersion) already exists with a different digest or payload.',
    registerModelArtifactSchema,
    true,
    async (a, input) => computeRegistry.registerModelArtifact(a, await active(), input),
  );
  register(
    'get_model_artifact',
    'Read an immutable ML ModelArtifact by artifactId, artifactDigest, or (modelName, modelVersion).',
    getModelArtifactSchema,
    false,
    async (a, input) => computeRegistry.getModelArtifact(a, await active(), input),
  );
  register(
    'list_model_artifacts',
    'List immutable ML ModelArtifacts in the active scope.',
    listModelArtifactsSchema,
    false,
    async (a, input) => ({ items: await computeRegistry.listModelArtifacts(a, await active(), input) }),
  );
  register(
    'bind_endpoint_model',
    'Atomically bind or promote a registered ComputeRegistry endpoint to an exact immutable ModelArtifact digest, marking any prior active binding superseded (or rolled_back when transition=rollback).',
    bindEndpointModelSchema,
    true,
    async (a, input) => computeRegistry.bindEndpointModel(a, await active(), input),
  );
  register(
    'rollback_endpoint_model',
    'Atomically roll back a registered ComputeRegistry endpoint to a prior bound immutable ModelArtifact digest, marking the active binding rolled_back.',
    rollbackEndpointModelSchema,
    true,
    async (a, input) => computeRegistry.rollbackEndpointModel(a, await active(), input),
  );
  register(
    'list_endpoint_model_bindings',
    'List immutable EndpointModelBinding records (active, superseded, rolled_back) in the active scope.',
    listEndpointModelBindingsSchema,
    false,
    async (a, input) => ({ items: await computeRegistry.listEndpointModelBindings(a, await active(), input) }),
  );
  register(
    'record_compute_outcome',
    'Attach real-world ground-truth outcome feedback (actualValue, outcomeLabel, errorMetrics, observedAt, linkedObjectType/linkedObjectId, decisionId) to a succeeded compute invocation for offline evaluation, drift analysis, and retraining.',
    recordComputeOutcomeSchema,
    true,
    async (a, input) => computeRegistry.recordComputeOutcome(a, await active(), input),
  );
  register(
    'list_compute_outcomes',
    'List persisted prediction-to-outcome feedback records joined with invocationId and immutable modelArtifactDigest provenance using bounded keyset pagination.',
    listComputeOutcomesSchema,
    false,
    async (a, input) => computeRegistry.listComputeOutcomesPage(a, await active(), input),
  );
  register(
    'summarize_compute_outcomes',
    'Aggregate invocation health/latency stats, outcome label coverage/histogram, per-metric errorMetrics numeric statistics (mean/min/max/p50/p95), and drift deltas vs ModelArtifact evalSummary or a baseline model artifact.',
    summarizeComputeOutcomesSchema,
    false,
    async (a, input) => computeRegistry.summarizeComputeOutcomes(a, await active(), input),
  );
  register(
    'set_endpoint_traffic_split',
    'Configure deterministic primary/canary weighted traffic splitting and optional async shadow evaluation across immutable ModelArtifacts on a ComputeRegistry endpoint.',
    setEndpointTrafficSplitSchema,
    true,
    async (a, input) => computeRegistry.setEndpointTrafficSplit(a, await active(), input),
  );
  register(
    'compare_canary_outcomes',
    'Compare primary, canary, and shadow invocation latency, error rates, output parity, and prediction outcome metrics with automated regression verdict.',
    compareCanaryOutcomesSchema,
    false,
    async (a, input) => computeRegistry.compareCanaryOutcomes(a, await active(), input),
  );
  register(
    'get_compute_module_status',
    'Inspect the live lifecycle, concurrency, and health state of a registered compute_module endpoint.',
    computeModuleControlSchema,
    false,
    async (a, input) => computeRegistry.getComputeModuleStatus(a, await active(), input.endpointId),
  );
  register(
    'stop_compute_module',
    'Gracefully stop a running compute_module endpoint via the configured ComputeModuleRunner.',
    computeModuleControlSchema,
    true,
    async (a, input) => computeRegistry.stopComputeModule(a, await active(), input.endpointId),
  );
  register(
    'analyze_change_impact',
    'Compute the cross-layer blast radius of changing upstream source fields, pipelines, Ontology properties, interfaces, functions, or actions across derived properties, interfaces, functions, actions, agents, processes, decision policies, automation rules, and canonical MDN RIDs.',
    analyzeImpactServiceSchema,
    false,
    async (a, { ontologyRelease, ...input }) => candidateBundles.analyzeImpact(a, await resolveRelease(a, ontologyRelease), input),
  );
  register(
    'list_resources',
    'List authorized Ontology, data pipeline, automation, bundle, and solution resources in the active scope with canonical MDN RIDs and dependency links.',
    listResourcesServiceSchema,
    false,
    async (a, { ontologyRelease, ...input }) => resourceCatalog.listResources(a, await resolveRelease(a, ontologyRelease), input),
  );
  register(
    'resource_lineage',
    'Traverse the unified upstream and/or downstream dependency graph from any authorized resource RID in the active scope.',
    resourceLineageServiceSchema,
    false,
    async (a, { ontologyRelease, ...input }) => resourceCatalog.getResourceLineage(a, await resolveRelease(a, ontologyRelease), input),
  );
  register(
    'compare_sample_builds',
    'Dual dry-run baseline and candidate pipelines on fixed historical snapshots and return the per-object business diff without mutating live Ontology state.',
    compareSampleBuildsServiceSchema,
    false,
    async (a, { baselineRelease, candidateRelease, ...input }) =>
      candidateBundles.compareSampleBuilds(
        a,
        await resolveRelease(a, baselineRelease),
        await resolveRelease(a, candidateRelease),
        input,
      ),
  );
  // D4a: Parameterized Solution Packages & Multi-Customer Installation
  register(
    'resolve_solution_for_customer',
    'Verify a sealed SolutionPackage and resolve its parameterized Ontology, connections, pipelines, policies, and views for a customer overlay without mutating state.',
    solutionPackageAndOverlaySchema,
    false,
    async (a, input) => {
      a.require(ontologyId, 'view_definition', ontologyId);
      return resolveSolutionForCustomer(input.package, input.overlay);
    },
  );
  register(
    'install_solution_package',
    'Install a sealed SolutionPackage with a customer overlay into the active owner or Organization scope, publishing the resolved Ontology, D1 connections/pipelines, D2 policy, and baseline Candidate Bundle.',
    solutionPackageAndOverlaySchema,
    true,
    async (a, input) => {
      const resolved = resolveSolutionForCustomer(input.package, input.overlay);
      const targetMeta = resolved.resolvedDocument.id === ontologyId ? metadata : new Metadata(db, resolved.resolvedDocument.id);
      const result = await requireSolutionInstaller().install(a, targetMeta, bindings, a, input.package, input.overlay);
      return {
        installation: result.installation,
        ontologyRelease: result.model.release,
        bundleDigest: result.bundle.bundleDigest,
        connections: result.connections.map(c => c.name),
        pipelines: Object.keys(result.pipelines),
        solutionConfigDigest: result.resolved.solutionConfigDigest,
      };
    },
  );
  register(
    'align_solution_installation',
    'Record proof linking an existing installation to a later live release without republishing or editing the original receipt.',
    alignSolutionInstallationSchema,
    true,
    async (a, input) => requireSolutionInstaller().alignInstallation(a, metadata, bindings, a, input),
  );
  register(
    'get_solution_installation_alignment',
    'Read the archived live-alignment receipt for a Solution installation in the active scope.',
    solutionInstallationIdSchema,
    false,
    async (a, input) => ({ alignment: await requireSolutionInstaller().getAlignment(a, metadata, input.installationId) ?? null }),
  );
  register(
    'align_resident_successor',
    'Maintenance-only: append an authenticated resident Solution alignment successor without retiring an upgrade or republishing an Ontology.',
    residentSuccessor,
    true,
    async (a, input) => {
      if (!serviceOptions?.verifyResidentApproval) {
        throw new Conflict('Resident successor alignment requires a configured trusted approval verifier');
      }
      const targetMeta = input.ontology === ontologyId ? metadata : new Metadata(db, input.ontology);
      return requireSolutionInstaller().alignResidentSuccessor(
        a,
        targetMeta,
        bindings,
        a,
        input,
        serviceOptions.verifyResidentApproval,
      );
    },
    { httpOnly: true },
  );
  register(
    'migrate_prepared_alignment',
    'Maintenance-only: advance an aligned installation across a runtime-only release chain while retiring the superseded prepared upgrade under verified independent approval.',
    alignmentMigrationSchema,
    true,
    async (a, input) => {
      if (!serviceOptions?.verifyAlignmentMigrationApproval) {
        throw new Conflict('Prepared alignment migration requires a configured trusted approval verifier');
      }
      const resolved = resolveSolutionForCustomer(input.package, input.overlay);
      const targetMeta = resolved.resolvedDocument.id === ontologyId ? metadata : new Metadata(db, resolved.resolvedDocument.id);
      return requireSolutionInstaller().migratePreparedAlignment(
        a,
        targetMeta,
        bindings,
        a,
        input,
        serviceOptions.verifyAlignmentMigrationApproval,
      );
    },
    { httpOnly: true },
  );
  register(
    'prepare_solution_rollback',
    'Prepare a guarded, lossless successor of this active upgrade using its original baseline. Evaluate and activate the returned installation through the normal Solution gate.',
    prepareSolutionRollbackSchema,
    true,
    async (a, input) => requireSolutionInstaller().prepareRollback(a, metadata, bindings, a, input),
  );
  register(
    'prepare_solution_upgrade',
    'Prepare a candidate SolutionPackage upgrade for a customer overlay, returning the prepared Ontology release and Candidate Bundle awaiting evaluation before activation.',
    solutionPackageAndOverlaySchema.extend(solutionEvaluationGuard.partial().shape),
    true,
    async (a, input) => {
      const resolved = resolveSolutionForCustomer(input.package, input.overlay);
      const targetMeta = resolved.resolvedDocument.id === ontologyId ? metadata : new Metadata(db, resolved.resolvedDocument.id);
      const result = await requireSolutionInstaller().prepareUpgrade(a, targetMeta, bindings, a, input.package, input.overlay, input);
      return {
        installation: result.installation,
        preparedRelease: result.preparedModel.release,
        bundleDigest: result.bundle.bundleDigest,
        connections: result.installation.details.connectionNames,
        pipelines: [
          ...new Set([
            ...Object.keys(result.pipelines),
            ...(result.installation.details.stagedPipelines ?? []).map(p => p.alias),
          ]),
        ],
        solutionConfigDigest: result.resolved.solutionConfigDigest,
      };
    },
  );
  register(
    'activate_solution_upgrade',
    'Activate a prepared SolutionPackage upgrade installation once its bound Candidate Bundle satisfies all effective activation policies.',
    solutionInstallationIdSchema.extend({
      evaluationEvidenceIds: evaluationEvidenceIds.optional(),
      requiredPolicies: z.array(policyRequirementInputSchema).max(32).optional(),
      expectedEffectivePolicyDigest: z.string().regex(/^[0-9a-f]{64}$/).optional(),
      online: z.boolean().optional(),
      allowLiveApprovals: z.boolean().optional(),
    }),
    true,
    async (a, input) => {
      const pending = await getSolutionInstallation(db, a, input.installationId);
      const targetMeta = pending.ontology === ontologyId ? metadata : new Metadata(db, pending.ontology);
      const result = await requireSolutionInstaller().activateUpgrade(
        a,
        targetMeta,
        bindings,
        a,
        input.installationId,
        input.evaluationEvidenceIds,
        undefined,
        {
          additionalRequiredPolicies: input.requiredPolicies,
          expectedEffectivePolicyDigest: input.expectedEffectivePolicyDigest,
          ...(input.online !== undefined ? { online: input.online } : {}),
          ...(input.allowLiveApprovals !== undefined ? { allowLiveApprovals: input.allowLiveApprovals } : {}),
        },
      );
      return {
        installation: result.installation,
        ontologyRelease: result.model.release,
        effectivePolicyDigest: result.effectivePolicyDigest,
        effectivePolicies: result.effectivePolicies,
      };
    },
  );
  register(
    'get_solution_installation',
    'Read a Solution installation receipt by ID in the active owner or Organization scope.',
    solutionInstallationIdSchema,
    false,
    async (a, input) => {
      a.require(ontologyId, 'view_definition', ontologyId);
      return getSolutionInstallation(db, a, input.installationId);
    },
  );
  register(
    'list_solution_install_jobs',
    'Inspect pending, failed and completed Solution installs in the active owner and target Ontology.',
    listSolutionInstallationsServiceSchema.extend({ targetOntology: z.string().min(1).max(120).optional() }),
    false,
    async (a, input) => ({ items: await listSolutionInstallJobs(db, a, input.targetOntology ?? ontologyId, input) }),
  );
  register(
    'list_solution_installations',
    'List Solution installation receipts in the active owner or Organization scope, optionally filtered by customerId or solutionId.',
    listSolutionInstallationsServiceSchema,
    false,
    async (a, input) => {
      a.require(ontologyId, 'view_definition', ontologyId);
      return { items: await listSolutionInstallations(db, a, input) };
    },
  );
  register(
    'list_applied_components',
    'List independently hot-applied WASM Function and Customer Overlay component packages on the active Ontology.',
    z.strictObject({
      kind: z.enum(['function', 'overlay']).optional(),
      product: z.string().min(1).max(64).optional(),
    }),
    false,
    async (a, input) => {
      a.require(ontologyId, 'view_definition', ontologyId);
      return { items: await listAppliedComponentPackages(db, ontologyId, input) };
    },
  );
  register(
    'apply_component',
    'Hot-apply a verified WASM Function (`mdn-function-v1`) or Customer Overlay (`mdn-overlay-v1`) component package in-place with zero process restarts.',
    applyComponentPackageSchema,
    true,
    async (a, input) => {
      const targetOntology = typeof input.manifest.ontology === 'string' && input.manifest.ontology
        ? input.manifest.ontology
        : ontologyId;
      const targetMeta = targetOntology === ontologyId ? metadata : new Metadata(db, targetOntology);
      if (input.kind === 'function') {
        if (!input.wasmBase64) {
          throw new InvalidInput('wasmBase64 is required when applying a function component package');
        }
        const wasmBytes = Buffer.from(input.wasmBase64, 'base64');
        const receipt = await componentApplier.applyFunctionPackage(targetMeta, bindings, a, {
          manifest: input.manifest,
          wasmBytes,
          archiveDigest: input.archiveDigest,
          expectedBundleDigest: input.expectedBundleDigest,
          evolve_provenance: input.evolve_provenance,
        });
        return { ok: true, receipt, ...receipt };
      }
      const receipt = await componentApplier.applyOverlayPackage(targetMeta, bindings, a, {
        manifest: input.manifest,
        archiveDigest: input.archiveDigest,
        expectedBundleDigest: input.expectedBundleDigest,
        evolve_provenance: input.evolve_provenance,
      });
      return { ok: true, receipt, ...receipt };
    },
  );
  register(
    'submit_staged_sql_query',
    'Submit (and optionally execute immediately) an authorized read-only staged Ontology SQL query via QueryExecutionStore and the DataFusion Query Kernel.',
    submitStagedSqlQuerySchema,
    false,
    async (a, input) => {
      const model = await active();
      return stagedSql.submit(a, model, new Objects(db, model, a), input);
    },
  );
  register(
    'get_staged_sql_job',
    'Read the durable status and metadata of a staged Ontology SQL query job in the active scope.',
    getStagedSqlJobSchema,
    false,
    async (a, input) => stagedSql.getJob(a, await active(), input),
  );
  register(
    'read_staged_sql_result',
    'Read a bounded page of results from a completed staged Ontology SQL query job after re-verifying scope and visibility policy.',
    readStagedSqlResultSchema,
    false,
    async (a, input) => stagedSql.readResult(a, await active(), input),
  );
  register(
    'cancel_staged_sql_query',
    'Request cancellation of a staged Ontology SQL query job in the active scope.',
    cancelStagedSqlJobSchema,
    false,
    async (a, input) => stagedSql.cancel(a, await active(), input),
  );
  register(
    'register_function_component',
    'Register a sandbox-verified Foundry Function component in the active Ontology component ledger and bind it as a callable Ontology Function.',
    registerFunctionComponentSchema,
    true,
    async (a, input) => registerFunctionComponent(db, a, await active(), input, {
      onRegistered: binding => functions.registerAppliedComponent(binding),
      componentFunctions: functions.componentHost,
    }),
  );
  register(
    'list_schema_migrations',
    'List applied expand/contract online schema migrations recorded in the Foundry schema ledger.',
    emptyObjectSchema,
    false,
    async a => {
      a.require(ontologyId, 'view_definition', ontologyId);
      return { items: await listAppliedSchemaMigrations(db) };
    },
  );
  // Wave 2 F5: Native Data Health (Freshness/Stall, Quarantine Spike, Consumer Lag, TimeSeries & Zero-LLM Alerting)
  const dataHealth = new DataHealthEngine(db);
  register(
    'register_data_health_check',
    'Register or update a declarative Palantir-native Data Health check (freshness/stall, quarantine spike, or consumer lag) with cooldown-deduplicated zero-LLM alerting.',
    registerDataHealthCheckServiceSchema,
    true,
    async (a, input) => dataHealth.registerCheck(a, await active(), input),
  );
  register(
    'get_data_health_check',
    'Read a registered Data Health check by checkId or name, including current status, cooldown state, and native TimeSeries refs.',
    getDataHealthCheckSchema,
    false,
    async (a, input) => dataHealth.getCheck(a, await active(), input),
  );
  register(
    'list_data_health_checks',
    'List registered Data Health checks in the active owner or Organization and Ontology scope.',
    listDataHealthChecksSchema,
    false,
    async (a, input) => dataHealth.listCheckPage(a, await active(), input),
  );
  register(
    'delete_data_health_check',
    'Delete a registered Data Health check by checkId in the active scope.',
    deleteDataHealthCheckSchema,
    true,
    async (a, input) => dataHealth.deleteCheck(a, await active(), input),
  );
  register(
    'evaluate_data_health_check',
    'Deterministically evaluate a Data Health check with zero LLM calls, write numeric metrics to native TimeSeries, and emit or suppress cooldown-deduplicated alerts.',
    evaluateDataHealthCheckSchema,
    true,
    async (a, input) => dataHealth.evaluateCheck(a, await active(), input),
  );
  register(
    'evaluate_data_health_checks',
    'Deterministically evaluate all enabled (or selected) Data Health checks in the active scope with zero LLM calls and return an aggregate health summary.',
    evaluateDataHealthChecksSchema,
    true,
    async (a, input) => dataHealth.evaluateAll(a, await active(), input),
  );
  register(
    'list_data_health_evaluations',
    'List historical Data Health evaluation records in the active scope, newest first.',
    listDataHealthEvaluationsSchema,
    false,
    async (a, input) => ({ items: await dataHealth.listEvaluations(a, await active(), input) }),
  );
  register(
    'read_data_health_metrics',
    'Read historical Data Health metrics (status_code, staleness_seconds, quarantined_rows, consumer_lag_commits, consumer_lag_age_seconds) from Foundry native TimeSeries.',
    readDataHealthMetricsSchema,
    false,
    async (a, input) => dataHealth.readMetrics(a, await active(), input),
  );
  register(
    'list_data_health_alerts',
    'List deterministic Data Health alert records with dedupKey, deliveryId, deliveryState, notificationId, suppressedCount, cooldownUntil, and recovery status.',
    listDataHealthAlertsSchema,
    false,
    async (a, input) => ({ items: await dataHealth.listAlerts(a, await active(), input) }),
  );
  register(
    'sweep_data_health_alert_backlog',
    'RLS-scoped FIFO startup/periodic sweep for persisted undelivered external Data Health alerts (pending / delivery_unknown / rejected), excluding closed deleted-check alerts before LIMIT without requiring a NOTIFY broadcast.',
    sweepPendingDataHealthAlertsSchema,
    false,
    async (a, input) => ({ items: await dataHealth.sweepPendingAlerts(a, await active(), input) }),
  );
  register(
    'record_data_health_alert_delivery',
    'Trusted delivery-adapter endpoint (requires data_health:delivery:write scope) to record external egress delivery attempt outcomes with bound deliveryId, attemptId, HTTP 2xx status, provider receipt, and structured businessCode verification.',
    recordAlertDeliveryServiceSchema,
    true,
    async (a, input) => dataHealth.recordAlertDeliveryOutcome(a, await active(), input),
    { httpOnly: true, requiredScopes: [DATA_HEALTH_DELIVERY_WRITE_SCOPE] },
  );
  // Wave 2 Optional Service Hooks: Versioned Datasets, Media Sets, Full-Text Search
  const passthroughObjectSchema = z.object({}).passthrough();
  if (serviceOptions?.datasets) {
    const datasets = serviceOptions.datasets;
    const datasetIdSchema = z.strictObject({ datasetId: z.string().min(1).max(200) });
    const datasetTxIdSchema = z.strictObject({ transactionId: z.string().min(1).max(200) });
    const datasetTxListSchema = z.strictObject({
      datasetId: z.string().min(1).max(200),
      branch: z.string().min(1).max(120).optional(),
    });
    register(
      'create_dataset',
      'Create a versioned tabular Dataset with schema, primary key, classification, and default branch.',
      passthroughObjectSchema,
      true,
      async (a, input) => datasets.createDataset(a, await active(), input),
    );
    register(
      'list_datasets',
      'List authorized versioned Datasets in the active scope.',
      passthroughObjectSchema,
      false,
      async (a, input) => datasets.listDatasets(a, await active(), input),
    );
    register(
      'get_dataset',
      'Read metadata and schema for an authorized Dataset by datasetId.',
      datasetIdSchema,
      false,
      async (a, input) => datasets.getDataset(a, await active(), input.datasetId),
    );
    register(
      'create_dataset_branch',
      'Create a new branch on a versioned Dataset from an existing branch head.',
      passthroughObjectSchema,
      true,
      async (a, input) => datasets.createBranch(a, await active(), input),
    );
    register(
      'list_dataset_branches',
      'List branches and head transactions for an authorized Dataset.',
      datasetIdSchema,
      false,
      async (a, input) => datasets.listBranches(a, await active(), input.datasetId),
    );
    register(
      'merge_dataset_branch',
      'Fast-forward or merge a source Dataset branch into a target branch with schema compatibility checks.',
      passthroughObjectSchema,
      true,
      async (a, input) => datasets.mergeBranch(a, await active(), input),
    );
    register(
      'open_dataset_transaction',
      'Open an uncommitted Dataset transaction (SNAPSHOT, APPEND, UPDATE, or DELETE) on a branch.',
      passthroughObjectSchema,
      true,
      async (a, input) => datasets.openTransaction(a, await active(), input),
    );
    register(
      'commit_dataset_transaction',
      'Commit a Dataset transaction (SNAPSHOT, APPEND, UPDATE, or DELETE) atomically advancing the branch head.',
      passthroughObjectSchema,
      true,
      async (a, input) => datasets.commitTransaction(a, await active(), input),
    );
    register(
      'abort_dataset_transaction',
      'Abort an open Dataset transaction without modifying the branch head.',
      datasetTxIdSchema,
      true,
      async (a, input) => datasets.abortTransaction(a, await active(), input.transactionId),
    );
    register(
      'list_dataset_transactions',
      'List transactions for an authorized Dataset, optionally filtered by branch.',
      datasetTxListSchema,
      false,
      async (a, input) => datasets.listTransactions(a, await active(), input.datasetId, input.branch),
    );
    register(
      'read_dataset_view',
      'Resolve the materialized tabular view of a Dataset branch at head or a specified transaction.',
      passthroughObjectSchema,
      false,
      async (a, input) => datasets.readBranchView(a, await active(), input),
    );
    register(
      'preview_dataset_rows',
      'Preview bounded rows from an authorized Dataset branch view.',
      passthroughObjectSchema,
      false,
      async (a, input) => datasets.previewRows(a, await active(), input),
    );
    register(
      'diff_dataset_schemas',
      'Compute a structured schema diff (added, removed, changed columns) across two Dataset branches or transactions.',
      passthroughObjectSchema,
      false,
      async (a, input) => datasets.diffSchemas(a, await active(), input),
    );
  }
  if (serviceOptions?.mediaSets) {
    const mediaSets = serviceOptions.mediaSets;
    register(
      'create_media_set',
      'Create a governed MediaSet for binary artifacts with classification and MIME constraints.',
      passthroughObjectSchema,
      true,
      async (a, input) => mediaSets.createMediaSet(a, await active(), input),
    );
    register(
      'list_media_sets',
      'List authorized MediaSets in the active scope.',
      passthroughObjectSchema,
      false,
      async (a, input) => mediaSets.listMediaSets(a, await active(), input),
    );
    register(
      'get_media_set',
      'Read metadata for an authorized MediaSet.',
      passthroughObjectSchema,
      false,
      async (a, input) => mediaSets.getMediaSet(a, await active(), input),
    );
    register(
      'upload_media_item',
      'Upload binary media content into an authorized MediaSet and receive a staged content digest.',
      passthroughObjectSchema,
      true,
      async (a, input) => mediaSets.uploadMediaItem(a, await active(), input),
    );
    register(
      'commit_media_item',
      'Commit a staged MediaItem into an authorized MediaSet making it immutable and queryable.',
      passthroughObjectSchema,
      true,
      async (a, input) => mediaSets.commitMediaItem(a, await active(), input),
    );
    register(
      'get_media_item',
      'Read metadata and authorized content reference for a MediaItem.',
      passthroughObjectSchema,
      false,
      async (a, input) => mediaSets.getMediaItem(a, await active(), input),
    );
    register(
      'list_media_items',
      'List authorized MediaItems in a MediaSet.',
      passthroughObjectSchema,
      false,
      async (a, input) => mediaSets.listMediaItems(a, await active(), input),
    );
    register(
      'delete_media_item',
      'Delete an authorized MediaItem from a MediaSet.',
      passthroughObjectSchema,
      true,
      async (a, input) => mediaSets.deleteMediaItem(a, await active(), input),
    );
  }
  if (serviceOptions?.fullTextSearch) {
    const fullTextSearch = serviceOptions.fullTextSearch;
    register(
      'full_text_search',
      'Execute a ranked BM25/FTS full-text search across authorized Ontology objects under row/column/CBAC security.',
      passthroughObjectSchema,
      false,
      async (a, input) => fullTextSearch.search(a, await active(), input),
    );
    if (fullTextSearch.reindex) {
      const reindexFn = fullTextSearch.reindex.bind(fullTextSearch);
      register(
        'reindex_full_text_search',
        'Rebuild or refresh the full-text search index for authorized objects in the active Ontology.',
        passthroughObjectSchema,
        true,
        async (a, input) => reindexFn(a, await active(), input),
      );
    }
  }
  return services;
}
