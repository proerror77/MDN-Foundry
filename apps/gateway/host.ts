import { mountOntologyWorkbench, type WorkbenchOptions } from './ontology-workbench.js';
import { mountWorkbenchAiFdeProxy, type WorkbenchAiFdeProxyOptions } from './workbench-aifde-proxy.js';
import { once } from 'node:events';
import { runWithoutComputeBridge } from '../../packages/runtime/functions.js';
import { FunctionInvocations, functionInvocationsQuery } from '../../packages/runtime/function-invocations.js';
import { ComponentFunctions } from '../../packages/runtime/component-functions.js';
import { ComputeRegistry, type ComputeRegistryOptions } from '../../packages/runtime/compute-registry.js';
import { configuredComponentSourceSecrets } from '../../packages/runtime/component-source-secrets.js';
import { configuredModelEgress, type ModelEgressGateway } from '../../packages/runtime/model-egress.js';
import {Applications} from '../../packages/runtime/applications.js';
import {
  ontologyServices,
  OntologyServiceCache,
  principalScopeFingerprint,
  type FullTextSearchServiceLike,
  type MediaSetsServiceLike,
} from '../../packages/runtime/services.js';
import { Datasets } from '../../packages/runtime/datasets.js';
import { MediaSets } from '../../packages/runtime/media-sets.js';
import { FullTextSearch, type FullTextSearchInput } from '../../packages/runtime/full-text-search.js';
import { unprofiled } from '../../packages/core/database-profile.js';
import {
  BoundedLruCache,
  httpCompressionMiddleware,
  matchesIfNoneMatch,
  precompressBuffer,
  sendPrecompressed,
  type PrecompressedPayload,
} from './http-compression.js';
import {
  configuredAllowLocalHttp,
  configuredDataConnectionAllowedPrivateHosts,
  configuredDataConnectionOptions,
  DataConnections,
  DEFAULT_MAX_UPLOAD_BYTES,
  type DataConnectionOptions,
  type UploadFormat,
} from '../../packages/runtime/data-connections.js';
import { organizationIdSchema } from '../../packages/runtime/organizations.js';
import express, { type Request } from 'express';
import type { CallToolResult } from '@modelcontextprotocol/server';
import { McpServer } from '@modelcontextprotocol/server';
import { NodeStreamableHTTPServerTransport } from '@modelcontextprotocol/node';
import { jsonRpcHandler } from '@a2a-js/sdk/server/express';
import { AgentCard } from '@a2a-js/sdk';
import type { InstalledRuntime } from '../../packages/runtime/installation.js';
import { z } from 'zod';
import { Conflict, digest, InvalidInput, NotFound, PermissionDenied, requireScope, type Principal } from '../../packages/core/identity.js';
import { foundryEnv, foundryEnvNonEmpty } from '../../packages/core/env-compat.js';
import type { Config } from '../../packages/core/config.js';
import { actionRequestSchema as actionInput, functionRequestSchema as functionInput, completeWithActionRequestSchema, type ActionCall } from '../../packages/ontology/invocation.js';
import { ontologyName } from '../../packages/ontology/schema.js';
import { withoutExternalDispatch } from '../../packages/runtime/external-operations.js';
import { Access } from '../../packages/runtime/access.js';
import type { Classification } from '../../packages/ontology/classification.js';
import { classificationHeader, mcpClassificationKey } from '../../packages/ontology/request-classification.js';
import { extractOntologyContracts } from '../../packages/runtime/network-federation.js';
import { InboundListeners } from '../../packages/runtime/inbound-listeners.js';
import { checkAgentCapability, discoverOntology, discoveryOptions, ontologyIndex } from '../../packages/runtime/agent-catalogue.js';
import { Database, type Sql } from '../../packages/runtime/database.js';
import { implementationDigest } from '../../packages/runtime/implementation.js';
import { resolveRuntimeId, type OntologyRuntimeIdsInput } from '../../packages/runtime/runtime-id.js';
import { Metadata } from '../../packages/runtime/metadata.js';
import type { PublishedOntology } from '../../packages/runtime/published-ontology.js';
import { Objects } from '../../packages/runtime/objects.js';
import { querySchema } from '../../packages/runtime/query-contract.js';
import { executeOntologySql, ontologySqlRequestSchema } from '../../packages/runtime/ontology-sql.js';
import { Scenarios, createScenarioSchema } from '../../packages/runtime/scenarios.js';
import { PARequests, paDispatchClaimSchema, paResponseSchema, paInboxSchema } from '../../packages/runtime/pa.js';
import { Tasks, submitSchema, routeInputSchema, publicTask as projectTask, taskPlaceAmendmentSchema, placeSelectionSchema, taskInputAnswerSchema, type Task } from '../../packages/runtime/tasks.js';
import { delegateMcpRequest } from './on-behalf-of.js';
import { verifier, type VerifyToken } from './auth.js';
import { Accounts, accountTaskScopes, agentTokenPattern, type Denial } from '../../packages/runtime/accounts.js';
import {
  parseCookieHeader,
  PgWorkbenchSessions,
  verifyWorkbenchCsrfToken,
  WORKBENCH_CSRF_HEADER,
  workbenchSessionCookieName,
  type WorkbenchSessionRecord,
  type WorkbenchSessionStore,
} from '../../packages/runtime/workbench-sessions.js';
import { A2A, AgentUser, agentCard, agentCardJsonWithContracts } from './a2a.js';
import { publicError } from './public-error.js';
import { CodeMode, codeModeInput } from './code-mode.js';
import { attachMcpTasksAndSkills } from './mcp-extensions.js';
import { isMcpPath, isToolAllowedInProfile, resolveMcpProfile, type McpProfileInput } from './mcp-profiles.js';
import { startMcpTiming } from './mcp-timing.js';
import { developmentSandboxEnabled } from '../../packages/core/sandbox-mode.js';
import { foundryEngineVersion } from '../../packages/core/version.js';
import { createMetricsHandler, type MetricsHttpResponse } from '../../packages/core/metrics.js';
import { createLicenseGateFromEnv, type LicenseGate, type LicenseQuotaUsage } from './license-gate.js';
import { mountDatasetRoutes } from './datasets-routes.js';
import { mountObjectSetSubscriptions } from './object-set-subscriptions.js';

const queryInput = z.strictObject({ ontology:z.string().optional(), taskId: z.uuid().optional(), scenarioId: z.uuid().optional(), query: querySchema });
const scopedQueryInput = queryInput.safeExtend({ organization: organizationIdSchema.optional() });
const scopedFunctionInput = functionInput.safeExtend({ organization: organizationIdSchema.optional() });
const scopedActionInput = actionInput.safeExtend({ organization: organizationIdSchema.optional() });
const mcpDescription = 'Without arguments it returns a compact index of resource names by kind. Use query to find up to 16 resources by name or description, then names to read exact contracts.';
const discoverySchema = discoveryOptions.extend({ ontology: z.string().optional() });
const scenarioCreateInput = createScenarioSchema.safeExtend({ ontology: ontologyName.optional() });
const serviceRequestBody = z.record(z.string(), z.unknown());

// Require read-time observations before labelling a new operation. Stored results,
// raw definitions and extension tools may have no record of the original reads.
export const measuredServices: ReadonlySet<string> = new Set([
  'workbench_access', 'check_model_clearance', 'list_cleared_models',
  'read_object', 'follow_links', 'follow_links_batch', 'object_view', 'explore_graph', 'map_objects',
  'evaluate_set', 'aggregate_set', 'read_time_series', 'read_as_of', 'follow_as_of',
  'read_materialization', 'materialized_links', 'evaluation_cases_from_set', 'semantic_search', 'full_text_search',
  'list_datasets', 'get_dataset', 'list_dataset_branches', 'list_dataset_transactions', 'read_dataset_view',
  'preview_dataset_rows', 'diff_dataset_schemas', 'list_media_sets', 'get_media_set', 'get_media_item', 'list_media_items',
  'list_data_connections', 'list_input_snapshots', 'preview_input_snapshot', 'preview_pipeline',
  'get_pipeline_build', 'list_pipeline_builds', 'get_quarantined_row', 'list_quarantined_rows',
  'get_compute_invocation', 'list_compute_invocations',
  'get_training_run', 'list_training_runs', 'get_model_artifact', 'list_model_artifacts', 'list_endpoint_model_bindings',
  'list_compute_outcomes', 'summarize_compute_outcomes', 'compare_canary_outcomes',
]);
export const measuredTools: ReadonlySet<string> = new Set([
  'query_ontology', 'query_ontology_sql', 'evaluate_ontology', 'stream_ontology_function', 'execute_ontology',
  'describe_ontology', ...Array.from(measuredServices, name => 'ontology_' + name),
]);

function warnUnknownClassification(operation: string) {
  console.warn(JSON.stringify({ event: 'classification_unavailable', operation }));
}

const scenarioDiscardBody = z.object({ revision: z.number().int().positive(), ontology: z.string().optional() });
const executeOntologyActionInput = codeModeInput.extend({ requestId: submitSchema.shape.requestId });
const claimTaskDispatchInput = z.strictObject({ taskId: z.uuid(), ...paDispatchClaimSchema.shape });
const memberSubmitInput = submitSchema.pick({ requestId: true, message: true, conversationId: true });
const genericSubmitInput = submitSchema.pick({ requestId: true, message: true, conversationId: true, classification: true });
const memberQueryInput = queryInput.pick({ query: true });
const respondToTaskInput = z.strictObject({ taskId: z.uuid(), ...paResponseSchema.shape });
const getTaskInput = z.strictObject({ taskId: z.uuid() });
const listScenariosInput = z.strictObject({ ontology: z.string().optional(), cursor: z.uuid().optional() });
const inspectScenarioInput = z.strictObject({ ontology: z.string().optional(), scenarioId: z.uuid() });
const discardScenarioInput = z.strictObject({ ontology: z.string().optional(), scenarioId: z.uuid(), revision: z.number().int().positive() });

const executeOntologyToolConfig = {
  description: 'Run an async JavaScript function for read-only composition against the live Ontology. query accepts the inner query_ontology object directly and returns { items, cursor }. Await every query and return a compact JSON value. Supports up to 12 reads against one live release.',
  inputSchema: codeModeInput,
  annotations: { readOnlyHint: true, openWorldHint: false },
};
const executeOntologyActionToolConfig = {
  description: 'Use async ({ query, applyAction }) => { ... } to compose reads and stage one published Action. Pass {action, input} or {interface, input} as in apply_ontology_action. Await applyAction and return a JSON value. The Action task is submitted only after the script succeeds. Keep requestId stable on retry and read task.id with get_task. Follow user confirmation outside the script.',
  inputSchema: executeOntologyActionInput,
  annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: true, openWorldHint: true },
};
const memberClaimTaskDispatchToolConfig = {
  description: 'Claim the one-time dispatch grant for a pending authorized PA operation. Preserve the returned token privately and include it with the response for this dispatch.',
  inputSchema: claimTaskDispatchInput,
  annotations: { readOnlyHint: false, destructiveHint: true, idempotentHint: false, openWorldHint: false },
};
const mcpSqlQueryInput = ontologySqlRequestSchema.safeExtend({
  ontology: ontologyName.optional(),
  organization: organizationIdSchema.optional(),
});
const queryOntologySqlToolConfig = {
  description: 'Run a read-only Ontology SQL query (DataFusion) over authorized ObjectTypes ("Type"), Interfaces ("Interface" with "$objectType"), and LinkTypes ("links"."LinkType" with "from_id", "to_id"). Supports JOIN, GROUP BY, window functions, DECLARE @param, $param bindings, Scenario overlays, and explain.',
  inputSchema: mcpSqlQueryInput,
  annotations: { readOnlyHint: true, openWorldHint: false },
};
const memberApplyActionToolConfig = {
  description: 'Start a task for a published Action. Use the returned task ID for status and authorization.',
  inputSchema: actionInput,
};
const memberCompleteWithActionToolConfig = {
  description: 'Start a task for a published Interface Action and a result Function. Use the returned task ID for status and authorization.',
  inputSchema: completeWithActionRequestSchema,
};
const memberRespondToTaskToolConfig = {
  description: 'Return the original PA response using the request ID and schema reported by get_task.',
  inputSchema: respondToTaskInput,
};
const memberSubmitTaskToolConfig = {
  description: 'Submit a business request once and preserve the returned task ID.',
  inputSchema: memberSubmitInput,
};
const memberGetTaskToolConfig = {
  description: 'Poll the same task ID for the completed result.',
  inputSchema: getTaskInput,
};
const getTaskToolConfig = {
  description: 'Read your original task, result or PA information request.',
  inputSchema: getTaskInput,
};
const respondToTaskToolConfig = {
  description: 'Supply the authenticated PA response to the original task information request. Use the responseSchema returned with that request.',
  inputSchema: respondToTaskInput,
};
const listPaRequestsToolConfig = {
  description: 'Read your pending PA requests. Preserve returned taskId and requestId when replying. Follow cursor for subsequent pages.',
  inputSchema: paInboxSchema,
};
const createScenarioToolConfig = {
  description: 'Create an isolated what-if view over the selected Ontology.',
  inputSchema: scenarioCreateInput,
};
const listScenariosToolConfig = {
  description: 'List your open scenarios in the selected Ontology; follow cursor for the next page.',
  inputSchema: listScenariosInput,
};
const inspectScenarioToolConfig = {
  description: 'Read a scenario revision, proposed object/link changes and object conflicts in the selected Ontology.',
  inputSchema: inspectScenarioInput,
};
const discardScenarioToolConfig = {
  description: 'Discard the exact reviewed scenario revision in the selected Ontology.',
  inputSchema: discardScenarioInput,
};
const queryOntologyToolConfig = {
  annotations: { readOnlyHint: true, openWorldHint: false },
  description: 'Query object sets using an Object Type or Interface and its property and link names.',
  inputSchema: scopedQueryInput,
};
const streamFunctionToolConfig = {
  description: 'Read an authorized streaming Function; text chunks are sent as MCP progress and the final result is returned.',
  inputSchema: scopedFunctionInput,
};
const evaluateOntologyToolConfig = {
  description: 'Invoke a published Function using the declared input.',
  inputSchema: scopedFunctionInput,
};
const applyOntologyActionToolConfig = {
  description: 'Submit a published Action through its declared parameters and submission criteria.',
  inputSchema: scopedActionInput,
};
const completeWithActionToolConfig = {
  description: 'Execute a published Interface Action and return its result through a published read Function. Bind the committed reference to read.resultParameter. Retry with the same requestId to read the result afresh. Use submit_task for requests that require clarification.',
  inputSchema: completeWithActionRequestSchema,
};
const describeOntologyToolConfig = {
  description: 'Discover published Ontology resources. ' + mcpDescription,
  inputSchema: discoverySchema,
};

export interface HostAppOptions {
  /** Trusted host extension only. Solution bundles cannot supply code or asset locations. */
  workbench?: WorkbenchOptions;
  /** Staged configured Workflow admission requires the installed driver. */
  workflowLlmDriver?: import('../../packages/runtime/workflow-llm.js').WorkflowLlmDriver;
  /** Optional observability metrics handler (e.g. Prometheus text exposition). Unmounted when omitted. */
  metricsHandler?: express.RequestHandler;
  /** Mount path for `metricsHandler` (default: '/metrics'). Must start with '/'. */
  metricsPath?: string;
  /** When true, mount `metricsHandler` behind Bearer authentication instead of alongside `/health`. */
  metricsRequireAuth?: boolean;
  /** Maximum number of non-default ontologies cached in the per-host service LRU cache (default: 32). */
  maxCachedOntologies?: number;
  /** Optional D1/D2 DataConnections & Pipelines runtime options (allowedInputRoots, snapshotStorageRoot, secrets). */
  dataConnections?: DataConnectionOptions;
  /** Optional ComputeRegistry runtime overrides (secrets, allowLocalHttp, dnsLookup, modelEgress, resilience), independent of pipeline snapshots. */
  compute?: Pick<ComputeRegistryOptions, 'secrets' | 'allowLocalHttp' | 'dnsLookup' | 'modelEgress' | 'resilience'>;
  /** Optional unified fail-closed ModelEgressGateway (defaults to FOUNDRY_AGENTS_BUDGET_* + FOUNDRY_AI_BUDGET_GATE env configuration). */
  modelEgress?: ModelEgressGateway;
  /** Optional governed AI FDE same-origin proxy configuration (defaults to FOUNDRY_AIFDE_* env vars). */
  aiFde?: WorkbenchAiFdeProxyOptions;
  /** Optional offline Ed25519 commercial license gate (defaults to FOUNDRY_LICENSE_* env vars; pass false to disable). */
  licenseGate?: LicenseGate | false;
  /** Optional background eigos-kernel warm-up when EIGOS_KERNEL=route is active (default: true). */
  warmKernel?: boolean;
  /** Optional per-ontology runtimeIds or implementation digests to register on `db` for co-hosted ontologies. */
  ontologyRuntimeIds?: OntologyRuntimeIdsInput;
  /** Optional default MCP tool profile when callers do not specify one via path, query, or header (defaults to FOUNDRY_MCP_DEFAULT_PROFILE or 'agent-core'). */
  mcpDefaultProfile?: McpProfileInput;
}
/** What an agent is told when an account token is refused. English, for machine clients; the reason code is the stable part. */
const refusal: Record<Denial, string> = {
  signup_closed: 'EIGOS sign-up is closed',
  invite_required: 'Sign in on the account page to join the EIGOS waiting list. Access opens after review.',
  account_suspended: 'This EIGOS account is suspended',
  client_not_allowed: 'This client is not allowed for EIGOS accounts',
  client_not_authorized: 'Authorize this client on the EIGOS account page',
  insufficient_scope: 'The token is missing tasks:read or tasks:write',
};

export interface BusinessAdapter {
  card: AgentCard;
  profile(app: express.Express): void;
  mountPortal(app: express.Express, members: Accounts): void;
  mountWorkbench(app: express.Express): void;
  instructions(member: boolean, quoteOnly: boolean): string;
  submitDescription: string;
  taskRead(name: string): boolean;
  validateQuote(model: PublishedOntology, action: string): void;
  mountTasks(app: express.Express, tasks: Tasks, metadata: Metadata, principal: (request: Request) => Principal,
    publicTask: (task: Task) => unknown): void;
  registerTools(context: { server: McpServer; tasks: Tasks; metadata: Metadata; p: Principal; member: boolean; quoteOnly: boolean;
    response: (operation: () => Promise<unknown>) => Promise<CallToolResult>; authorize: (client: Sql) => Promise<void>;
    publicTask: (task: Task) => unknown; completeQuote: (input: z.infer<typeof completeWithActionRequestSchema>) => Promise<unknown> }): void;
}
export function createHostApp(config: Config, db: Database, capabilities: InstalledRuntime, ontologyId: string,
  verify: VerifyToken = verifier({ ...config, OAUTH_MEMBER_MCP_CLIENT_ID: undefined }), business?: BusinessAdapter,
  options?: HostAppOptions) {
  if (db.sandboxEnabled && !developmentSandboxEnabled({ ...config, NODE_ENV: process.env.NODE_ENV }))
    throw new Error('Gateway sandbox requires explicit loopback development configuration');
  if (options?.ontologyRuntimeIds) {
    db.registerOntologyRuntimeIds(options.ontologyRuntimeIds);
  }
  const metricsHandler: express.RequestHandler | undefined = options?.metricsHandler
    ?? (config.EIGOS_METRICS_ENABLED === 'true'
      ? (() => {
          const handler = createMetricsHandler();
          return (req, res) => { handler(req, res as unknown as MetricsHttpResponse); };
        })()
      : undefined);
  const metricsPath = options?.metricsPath ?? config.EIGOS_METRICS_PATH ?? '/metrics';
  const metricsRequireAuth = options?.metricsRequireAuth ?? (config.EIGOS_METRICS_REQUIRE_AUTH === 'true');
  if (metricsHandler && !metricsPath.startsWith('/'))
    throw new InvalidInput('Metrics path must start with /');
  const app = express(), metadata = new Metadata(db, ontologyId), tasks = new Tasks(db, metadata);
  const publicTask = (task: Task) => projectTask(task, capabilities.projectTaskResult);
  const scenarios = new Scenarios(db), pa = new PARequests(tasks);
  const principals = new WeakMap<Request, Principal>();
  const workbenchRequestSessions = new WeakMap<Request, WorkbenchSessionRecord>();
  const memberRequests = new WeakSet<Request>();
  const agentTokenHashes = new WeakMap<Request, string>();
  const mcpTiming = new WeakMap<Request, ReturnType<typeof startMcpTiming>>();
  const memberClient = business && config.OAUTH_MEMBER_MCP_CLIENT_ID;
  const delegationHeader = 'x-foundry-on-behalf-of';
  app.use((req, res, next) => {
    if (req.headers[delegationHeader] !== undefined && !isMcpPath(req.path)) {
      res.status(400).json({ code: 'invalid_on_behalf_of' });
      return;
    }
    next();
  });
  const members = memberClient ? new Accounts(db, config.EIGOS_SIGNUP) : undefined;
  const existingClients = config.OAUTH_EXISTING_CLIENT_IDS?.split(',') ?? [];
  const publicUrl = new URL(config.PUBLIC_URL);
  const publicHostname = publicUrl.hostname;
  const isHttps = publicUrl.protocol === 'https:';
  const workbenchSessions: WorkbenchSessionStore =
    options?.workbench?.sessions ??
    new PgWorkbenchSessions(db, {
      ...(config.EIGOS_WORKBENCH_SESSION_IDLE_TTL_SECONDS !== undefined
        ? { idleTtlSeconds: config.EIGOS_WORKBENCH_SESSION_IDLE_TTL_SECONDS }
        : {}),
      ...(config.EIGOS_WORKBENCH_SESSION_MAX_TTL_SECONDS !== undefined
        ? { maxTtlSeconds: config.EIGOS_WORKBENCH_SESSION_MAX_TTL_SECONDS }
        : {}),
    });
  const sessionCookieName = workbenchSessionCookieName(isHttps);
  const sessionCookieBase = {
    httpOnly: true,
    secure: isHttps,
    sameSite: 'strict',
    path: '/',
  } as const;
  const readSingleHeader = (req: Request, name: string): string | undefined => {
    const val = req.headers[name.toLowerCase()];
    if (Array.isArray(val)) return val[0];
    return typeof val === 'string' ? val : undefined;
  };
  const isCookieEligiblePath = (path: string) =>
    !isMcpPath(path) &&
    path !== '/a2a' &&
    !path.startsWith('/a2a/') &&
    !path.startsWith('/ingest/');
  const mcpResource = config.PUBLIC_URL + '/mcp';
  const mcpMetadataPath = '/.well-known/oauth-protected-resource/mcp';
  const challenge = members
    ? `Bearer resource_metadata="${config.PUBLIC_URL + mcpMetadataPath}", scope="${accountTaskScopes.join(' ')}"`
    : `Bearer resource_metadata="${config.PUBLIC_URL}/.well-known/oauth-protected-resource"`;
  const insufficientScope = `Bearer error="insufficient_scope", scope="${accountTaskScopes.join(' ')}", resource_metadata="${config.PUBLIC_URL + mcpMetadataPath}"`;
  app.disable('x-powered-by');
  if (isHttps) {
    app.use((_req, res, next) => {
      res.setHeader('Strict-Transport-Security', 'max-age=31536000; includeSubDomains');
      next();
    });
  }
  app.use(httpCompressionMiddleware());
  const metadataResponseCache = new BoundedLruCache<string, PrecompressedPayload & { classification?: Classification }>(128);
  // Behind a reverse proxy, `req.ip` (the per-address rate limits) is the forwarded client only if the proxy is trusted.
  if (config.EIGOS_TRUST_PROXY) app.set('trust proxy', /^\d+$/.test(config.EIGOS_TRUST_PROXY) ? Number(config.EIGOS_TRUST_PROXY) : config.EIGOS_TRUST_PROXY);
  app.post(['/mcp', '/mcp/:profile'], (req, res, next) => {
    mcpTiming.set(req, startMcpTiming(res));
    next();
  });
  // Published domain definitions, Stream Proxy batches, and AI FDE drawer context payloads can exceed the ordinary 256kb body bound.
  app.use(['/mcp','/ontology/services','/ingest/streams','/workbench/aifde','/api/v2/datasets'],express.json({limit:'2mb'}));
  const jsonBody = express.json({ limit: '256kb' });
  app.use((req, res, next) => {
    if (req.path.startsWith('/ingest/listeners/') || req.path === '/ontology/pipeline-uploads') return next();
    return jsonBody(req, res, next);
  });
  app.use((req, res, next) => {
    if (req.headers.origin && req.headers.origin !== config.PUBLIC_URL) { res.status(403).json({ error: 'Origin is not permitted' }); return; }
    if (req.hostname !== publicHostname) { res.status(403).json({ error: 'Host is not configured' }); return; }
    next();
  });
  const licenseGate = options?.licenseGate === false ? undefined : (options?.licenseGate ?? createLicenseGateFromEnv());
  const nonEmptyEnvValue = (value: string | undefined): string | undefined =>
    value !== undefined && value.trim().length > 0 ? value : undefined;
  const primaryAllowLocalHttp =
    nonEmptyEnvValue(config.EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP)
    ?? foundryEnvNonEmpty('DATA_CONNECTION_ALLOW_LOCAL_HTTP', process.env);
  const primaryAllowedPrivateHosts =
    nonEmptyEnvValue(config.EIGOS_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS)
    ?? foundryEnvNonEmpty('DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS', process.env);
  const fallbackAllowLocalHttp =
    nonEmptyEnvValue(config.MDN_COMPUTE_ALLOW_LOCAL_HTTP)
    ?? nonEmptyEnvValue(process.env.MDN_COMPUTE_ALLOW_LOCAL_HTTP);
  const dataConnectionEnv: NodeJS.ProcessEnv = {
    FOUNDRY_PIPELINE_SNAPSHOT_DIR: config.EIGOS_PIPELINE_SNAPSHOT_DIR,
    FOUNDRY_PIPELINE_INPUT_ROOTS: config.EIGOS_PIPELINE_INPUT_ROOTS,
    FOUNDRY_DATA_CONNECTION_SECRET_ALLOWLIST: foundryEnv('DATA_CONNECTION_SECRET_ALLOWLIST'),
    ...(primaryAllowedPrivateHosts !== undefined
      ? { FOUNDRY_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS: primaryAllowedPrivateHosts }
      : {}),
    FOUNDRY_COMPONENT_SOURCE_SECRETS_FILE: foundryEnv('COMPONENT_SOURCE_SECRETS_FILE'),
    FOUNDRY_COMPONENT_SOURCE_SECRETS_KEY_FILE: foundryEnv('COMPONENT_SOURCE_SECRETS_KEY_FILE'),
    ...(primaryAllowLocalHttp !== undefined
      ? { FOUNDRY_DATA_CONNECTION_ALLOW_LOCAL_HTTP: primaryAllowLocalHttp }
      : {}),
    ...(fallbackAllowLocalHttp !== undefined
      ? { MDN_COMPUTE_ALLOW_LOCAL_HTTP: fallbackAllowLocalHttp }
      : {}),
  };
  const rawConfiguredDataConnections: DataConnectionOptions | undefined = options?.dataConnections
    ?? configuredDataConnectionOptions(dataConnectionEnv);
  const resolvedAllowLocalHttp = options?.dataConnections?.allowLocalHttp
    ?? rawConfiguredDataConnections?.allowLocalHttp
    ?? configuredAllowLocalHttp(dataConnectionEnv);
  const resolvedAllowedPrivateHosts = options?.dataConnections?.allowedPrivateHosts
    ?? rawConfiguredDataConnections?.allowedPrivateHosts
    ?? configuredDataConnectionAllowedPrivateHosts(dataConnectionEnv);
  const configuredDataConnections: DataConnectionOptions | undefined = rawConfiguredDataConnections
    ? {
        ...rawConfiguredDataConnections,
        allowLocalHttp: resolvedAllowLocalHttp,
        ...(resolvedAllowedPrivateHosts?.length ? { allowedPrivateHosts: resolvedAllowedPrivateHosts } : {}),
      }
    : undefined;
  const listenerSecrets = configuredDataConnections?.secrets ?? configuredComponentSourceSecrets();
  const inboundListeners = new InboundListeners(db, metadata, capabilities.functions, listenerSecrets);
  // External webhook delivery endpoint: authenticates via listener HMAC-SHA256 (±5m replay window) or listener Bearer token.
  app.post('/ingest/listeners/:listenerId', ...(licenseGate ? [licenseGate.middleware()] : []), express.raw({ type: '*/*', limit: '2mb' }), async (req, res) => {
    const rawBody = Buffer.isBuffer(req.body) ? req.body : Buffer.from(typeof req.body === 'string' ? req.body : '');
    const result = await inboundListeners.deliver(
      String(req.params.listenerId),
      req.headers,
      rawBody,
      AbortSignal.timeout(30_000),
    );
    res.status(result.status).json(result.body);
  });
  const readHealthDeliveryMetadata = async (model: PublishedOntology): Promise<Record<string, unknown>> => {
    const out: Record<string, unknown> = {};
    try {
      const reg = (await db.query<{ receipts: string | null; components: string | null }>(
        `SELECT to_regclass($1) AS receipts, to_regclass($2) AS components`,
        [`${db.schema}.bundle_activation_receipts`, `${db.schema}.applied_component_packages`],
      )).rows[0];
      if (reg?.receipts) {
        const receipt = (await db.query<{ bundle_digest: string | null }>(
          `SELECT bundle_digest FROM ${db.schema}.bundle_activation_receipts WHERE release = $1 LIMIT 1`,
          [model.release],
        )).rows[0];
        if (receipt?.bundle_digest) {
          out.activeCandidateDigest = receipt.bundle_digest;
          out.active_candidate_digest = receipt.bundle_digest;
        }
      }
      if (reg?.components) {
        const rows = (await db.query<{
          kind: string;
          product: string;
          version: string;
          package_digest: string;
          archive_digest: string | null;
          manifest: Record<string, unknown> | null;
        }>(
          `SELECT kind, product, version, package_digest, archive_digest, manifest
           FROM ${db.schema}.applied_component_packages
           WHERE ontology = $1
           ORDER BY applied_at DESC, kind ASC, product ASC`,
          [model.document.id],
        )).rows;
        if (rows.length > 0) {
          const extractManifestProvenance = (manifest: Record<string, unknown> | undefined): Record<string, unknown> | undefined => {
            if (!manifest) return undefined;
            const candidate = manifest._evolveProvenance ?? manifest.evolve_provenance ?? manifest.evolveProvenance;
            return candidate && typeof candidate === 'object' && !Array.isArray(candidate)
              ? (candidate as Record<string, unknown>)
              : undefined;
          };
          const appliedComponents = rows.map(row => {
            const manifest = row.manifest && typeof row.manifest === 'object' ? row.manifest : undefined;
            const explicitOverlayDigest =
              manifest && typeof manifest._overlayDigest === 'string' && manifest._overlayDigest.trim()
                ? manifest._overlayDigest.trim()
                : undefined;
            const computedOverlayDigest =
              explicitOverlayDigest
              ?? (row.kind === 'overlay' && manifest && 'overlay' in manifest && manifest.overlay !== undefined
                ? digest(manifest.overlay)
                : undefined);
            const overlayConfigDigest =
              manifest && typeof manifest.overlayConfigDigest === 'string' && manifest.overlayConfigDigest.trim()
                ? manifest.overlayConfigDigest.trim()
                : manifest && typeof manifest._overlayConfigDigest === 'string' && manifest._overlayConfigDigest.trim()
                  ? manifest._overlayConfigDigest.trim()
                  : undefined;
            const evolveProvenance = extractManifestProvenance(manifest);
            return {
              kind: row.kind,
              product: row.product,
              version: row.version,
              packageDigest: row.package_digest,
              archiveDigest: row.archive_digest,
              ...(explicitOverlayDigest ? { _explicitOverlayDigest: explicitOverlayDigest } : {}),
              ...(computedOverlayDigest ? { overlayDigest: computedOverlayDigest } : {}),
              ...(overlayConfigDigest ? { overlayConfigDigest } : {}),
              ...(evolveProvenance ? { evolve_provenance: evolveProvenance } : {}),
            };
          });
          out.appliedComponents = appliedComponents.map(({ _explicitOverlayDigest: _unused, ...item }) => item);
          const latestOverlay = appliedComponents.find(c => c.kind === 'overlay');
          if (latestOverlay) {
            const overlayDigestVal =
              latestOverlay._explicitOverlayDigest
              ?? latestOverlay.archiveDigest
              ?? latestOverlay.overlayDigest
              ?? latestOverlay.packageDigest;
            if (overlayDigestVal) out.overlayDigest = overlayDigestVal;
            if (latestOverlay.overlayConfigDigest) out.overlayConfigDigest = latestOverlay.overlayConfigDigest;
          }
          // Extract genuine evolve_provenance identifiers only when explicitly persisted on applied manifests (never fabricated).
          for (const row of rows) {
            const manifest = row.manifest && typeof row.manifest === 'object' ? row.manifest : undefined;
            const rawProv = extractManifestProvenance(manifest);
            if (!rawProv) continue;
            const cand = typeof rawProv.candidate_digest === 'string' ? rawProv.candidate_digest : typeof rawProv.candidateDigest === 'string' ? rawProv.candidateDigest : undefined;
            const propId = typeof rawProv.proposal_id === 'string' ? rawProv.proposal_id : typeof rawProv.proposalId === 'string' ? rawProv.proposalId : undefined;
            const evalId = typeof rawProv.eval_run_id === 'string' ? rawProv.eval_run_id : typeof rawProv.evalRunId === 'string' ? rawProv.evalRunId : undefined;
            if (cand && !out.activeCandidateDigest) {
              out.activeCandidateDigest = cand;
              out.active_candidate_digest = cand;
            }
            if (propId && !out.activeProposalId) {
              out.activeProposalId = propId;
              out.active_proposal_id = propId;
            }
            if (evalId && !out.activeEvalRunId) {
              out.activeEvalRunId = evalId;
              out.active_eval_run_id = evalId;
            }
          }
        }
      }
    } catch {
      // Health probe stays non-fatal if optional delivery tables are not yet initialized.
    }
    return out;
  };
  app.get('/health', async (_req, res) => {
    const model = await metadata.active(); metadata.checkBindings(model, capabilities);
    const primaryRuntimeId = resolveRuntimeId(db, model.document.id);
    const coreDigest = implementationDigest();
    const configured = db.ontologyRuntimeIds;
    const ontologyRuntimeIds = configured.size > 0
      ? Object.fromEntries(
          [...new Map<string, string>([[model.document.id, primaryRuntimeId], ...configured.entries()]).entries()]
            .sort(([a], [b]) => a.localeCompare(b, 'en')),
        )
      : undefined;
    const deliveryMetadata = await readHealthDeliveryMetadata(model);
    res.json({
      status: 'ok',
      backend: 'postgres',
      foundryVersion: foundryEngineVersion(),
      sourceCommit: config.EIGOS_SOURCE_COMMIT,
      engineCoreDigest: coreDigest,
      ontologyRelease: model.release,
      definitionDigest: model.digest,
      implementationDigest: primaryRuntimeId,
      ...(ontologyRuntimeIds ? { ontologyRuntimeIds } : {}),
      ...deliveryMetadata,
    });
  });
  if (metricsHandler && !metricsRequireAuth) app.get(metricsPath, metricsHandler);
  business?.profile(app);
  const card = business?.card ?? agentCard(config.PUBLIC_URL, { name: ontologyId, description: 'Published ' + ontologyId + ' services', skills: capabilities.publicSkills ?? [] });
  app.get('/.well-known/agent-card.json', async (_req, res) => {
    try {
      const model = await metadata.active();
      res.json(agentCardJsonWithContracts(card, extractOntologyContracts(model)));
    } catch {
      res.json(AgentCard.toJSON(card));
    }
  });
  app.get('/.well-known/oauth-protected-resource', (_req, res) => res.json({ resource: config.PUBLIC_URL, authorization_servers: config.OAUTH_ISSUER ? [config.OAUTH_ISSUER] : [], bearer_methods_supported: ['header'] }));
  if (members) app.get(mcpMetadataPath, (_req, res) => res.json({
    resource: mcpResource, authorization_servers: [config.OAUTH_ISSUER],
    scopes_supported: accountTaskScopes, bearer_methods_supported: ['header'],
  }));
  if (members) {
    business!.mountPortal(app, members);
    app.get('/', (_req, res) => res.redirect(302, '/account'));
  }
  const authorizeWorkbenchPrincipal = members && memberClient
    ? async (candidate: Principal) => {
        const result = await members.authorize(candidate, memberClient, existingClients);
        if (result.kind !== 'existing') {
          const reason: Denial = result.kind === 'denied' ? result.reason : 'client_not_allowed';
          throw new PermissionDenied(refusal[reason]);
        }
      }
    : undefined;
  if (business) business.mountWorkbench(app);
  else {
    mountOntologyWorkbench(app, config, verify, ontologyId, {
      ...options?.workbench,
      sessions: workbenchSessions,
      ...(authorizeWorkbenchPrincipal && !options?.workbench?.authorizePrincipal
        ? { authorizePrincipal: authorizeWorkbenchPrincipal }
        : {}),
    });
  }
  app.use('/.well-known', (_req, res) => {
    res.status(404).json({ error: 'Not found' });
  });
  app.use(async (req, res, next) => {
    const token = /^Bearer (\S+)$/.exec(req.headers.authorization ?? '')?.[1];
    let verified: Principal | undefined;
    const agentTokenHash = members && token && agentTokenPattern.test(token) ? digest(token) : undefined;
    if (agentTokenHash) {
      const owner = await members?.agentTokenOwner(agentTokenHash);
      if (owner) {
        if (!isMcpPath(req.path) && !['/a2a', '/a2a/', '/identity'].includes(req.path)) {
          res.status(403).json({ error: refusal.client_not_allowed, reason: 'client_not_allowed', account: '/account' });
          return;
        }
        verified = { owner, clientId: 'account-token', scopes: accountTaskScopes, memberAccess: true };
        memberRequests.add(req);
        agentTokenHashes.set(req, agentTokenHash);
      }
    } else if (token) {
      try { verified = await verify(token); } catch { /* Return the transport challenge below. */ }
    } else if (isCookieEligiblePath(req.path)) {
      const sessionCookieToken = parseCookieHeader(req.headers.cookie, sessionCookieName);
      if (sessionCookieToken) {
        const secFetchSite = readSingleHeader(req, 'sec-fetch-site')?.toLowerCase();
        if (secFetchSite === 'cross-site') {
          res.status(403).json({ error: 'Cross-site workbench session requests are forbidden', code: 'csrf_rejected' });
          return;
        }
        const verifiedSession = await workbenchSessions.verify(sessionCookieToken, { touch: true });
        if (verifiedSession) {
          if (!['GET', 'HEAD', 'OPTIONS'].includes(req.method.toUpperCase())) {
            const csrfHeader = readSingleHeader(req, WORKBENCH_CSRF_HEADER);
            if (!verifyWorkbenchCsrfToken(sessionCookieToken, csrfHeader)) {
              res.status(403).json({ error: 'Invalid or missing workbench CSRF token', code: 'csrf_invalid' });
              return;
            }
          }
          if (verifiedSession.touched) {
            const maxAgeMs = Math.max(1000, verifiedSession.session.idleExpiresAt.getTime() - Date.now());
            res.cookie(sessionCookieName, sessionCookieToken, { ...sessionCookieBase, maxAge: maxAgeMs });
          }
          verified = {
            owner: verifiedSession.session.owner,
            scopes: verifiedSession.session.scopes,
            ...(verifiedSession.session.subject ? { subject: verifiedSession.session.subject } : {}),
            ...(verifiedSession.session.clientId ? { clientId: verifiedSession.session.clientId } : {}),
            issuedAt: Math.floor(verifiedSession.session.createdAt.getTime() / 1000),
            expiresAt: Math.floor(verifiedSession.session.absoluteExpiresAt.getTime() / 1000),
          };
          workbenchRequestSessions.set(req, verifiedSession.session);
        } else {
          res.clearCookie(sessionCookieName, sessionCookieBase);
        }
      }
    }
    const assertion = req.headers[delegationHeader];
    if (assertion !== undefined) {
      if (!token || !verified || typeof assertion !== 'string') {
        res.status(401).json({ code: 'invalid_on_behalf_of' });
        return;
      }
      if (verified.memberAccess || verified.memberAudience || (memberClient && verified.clientId === memberClient)) {
        res.status(403).json({ code: 'on_behalf_of_not_allowed' });
        return;
      }
    }
    if (!verified) {
      const auth = isMcpPath(req.path) && config.OAUTH_ISSUER ? challenge : 'Bearer';
      res.setHeader('WWW-Authenticate', token ? auth + (auth === 'Bearer' ? ' ' : ', ') + 'error="invalid_token"' : auth);
      res.status(401).json({ error: 'Authentication required' }); return;
    }
    if (!agentTokenHash && members && memberClient) {
      const result = await members.authorize(verified, memberClient, existingClients);
      if (result.kind === 'account' && (isMcpPath(req.path) || req.path === '/identity')) {
        verified = { ...verified, scopes: accountTaskScopes, memberAccess: true };
        memberRequests.add(req);
      } else if (result.kind !== 'existing') {
        const reason: Denial = result.kind === 'denied' ? result.reason : 'client_not_allowed';
        if (reason === 'insufficient_scope') res.setHeader('WWW-Authenticate', insufficientScope);
        res.status(403).json({ error: refusal[reason], reason, account: '/account' }); return;
      }
    }
    if (typeof assertion === 'string') {
      const result = await delegateMcpRequest(db, verified, token!, assertion);
      if ('status' in result) {
        res.status(result.status).json({ code: result.code });
        return;
      }
      verified = result.principal;
    }
    principals.set(req, verified);
    db.withOwner(verified.owner, next);
  });
  const principal = (req: Request) => principals.get(req)!;
  const authorizeMemberSubmission = (req: Request) =>
    async (client: Sql) => {
      if (!await members!.active(principal(req).owner, client, agentTokenHashes.get(req)))
        throw new PermissionDenied('This EIGOS account is suspended or its client authorization was revoked');
    };
  if (metricsHandler && metricsRequireAuth) app.get(metricsPath, metricsHandler);
  app.get('/license/status', (_req, res) => {
    if (!licenseGate) {
      res.json({
        configured: false,
        enforced: false,
        status: 'unconfigured',
        valid: true,
        readOnly: false,
        inGracePeriod: false,
        recommendedAccess: 'full',
      });
      return;
    }
    res.json(licenseGate.statusSnapshot());
  });
  let resolveServiceWrite: ((operation: string) => boolean | undefined) | undefined;
  let cachedOntologyCount: { count: number; fetchedAt: number } | undefined;
  const runtimeQuotaProvider = async (): Promise<LicenseQuotaUsage> => {
    const now = Date.now();
    if (cachedOntologyCount && now - cachedOntologyCount.fetchedAt < 5_000) {
      return { ontologies: cachedOntologyCount.count };
    }
    const row = (await db.query<{ cnt: number }>(`SELECT count(*)::int AS cnt FROM ${db.schema}.ontology`)).rows[0];
    const count = Math.max(1, Number(row?.cnt ?? 1));
    cachedOntologyCount = { count, fetchedAt: now };
    return { ontologies: count };
  };
  if (licenseGate) {
    app.use(licenseGate.middleware(operation => resolveServiceWrite?.(operation), runtimeQuotaProvider));
  }
  mountWorkbenchAiFdeProxy(app, principal, {
    db,
    defaultOntology: ontologyId,
    defaultFunctionSandboxEnabled: config.EIGOS_AUTH_MODE === 'development' || db.sandboxEnabled,
    ...options?.aiFde,
  });
  const computeSecrets =
    options?.compute?.secrets
    ?? listenerSecrets;
  const gatewayResilience = options?.compute?.resilience ?? capabilities.resilience ?? capabilities.functions.providerResilience;
  const gatewayModelEgress =
    options?.modelEgress
    ?? options?.compute?.modelEgress
    ?? capabilities.modelEgress
    ?? configuredModelEgress(db, { resilience: gatewayResilience });
  const computeRegistry = new ComputeRegistry(db, {
    secrets: computeSecrets,
    allowLocalHttp: options?.compute?.allowLocalHttp ?? resolvedAllowLocalHttp,
    dnsLookup: options?.compute?.dnsLookup ?? configuredDataConnections?.dnsLookup,
    resilience: gatewayResilience,
    modelEgress: gatewayModelEgress,
  });
  capabilities.functions.attachRuntime({ db, computeRegistry });
  const datasets = new Datasets(db);
  const mediaSets = new MediaSets(db);
  const fullTextSearch = new FullTextSearch(db);
  const mediaSetsService: MediaSetsServiceLike = {
    createMediaSet: (access, model, raw) => mediaSets.createMediaSet(access, model, raw),
    listMediaSets: (access, model, raw) => mediaSets.listMediaSets(access, model, raw),
    getMediaSet: (access, model, raw) => mediaSets.getMediaSet(access, model, raw),
    uploadMediaItem: (access, model, raw) => mediaSets.uploadMediaItem(access, model, raw),
    commitMediaItem: (access, model, raw) => mediaSets.commitMediaItem(access, model, raw),
    getMediaItem: async (access, model, raw) => {
      const { content: _rawContent, ...jsonSafe } = await mediaSets.getMediaItem(access, model, raw);
      return jsonSafe;
    },
    listMediaItems: (access, model, raw) => mediaSets.listMediaItems(access, model, raw),
    deleteMediaItem: (access, model, raw) => mediaSets.deleteMediaItem(access, model, raw),
  };
  const reindexFullTextSchema = z.strictObject({
    types: z.array(ontologyName).min(1).max(50).optional(),
  });
  const fullTextSearchService: FullTextSearchServiceLike = {
    search: (access, model, raw) => fullTextSearch.search(access, model, raw as FullTextSearchInput),
    reindex: (access, model, raw) => {
      const parsed = raw === undefined ? undefined : reindexFullTextSchema.parse(raw);
      return fullTextSearch.reindex(access, model, parsed);
    },
  };
  const serviceCache = new OntologyServiceCache(
    ontologyId,
    name => ontologyServices(
      db,
      metadata,
      capabilities,
      capabilities.functions,
      capabilities.effects,
      capabilities.actions,
      name,
      {
        ...(configuredDataConnections ? { dataConnections: configuredDataConnections } : {}),
        allowLocalHttp: resolvedAllowLocalHttp,
        listenerSecrets,
        computeRegistry,
        workflowLlmDriver: options?.workflowLlmDriver,
        modelEgress: gatewayModelEgress,
        datasets,
        mediaSets: mediaSetsService,
        fullTextSearch: fullTextSearchService,
      },
    ),
    options?.maxCachedOntologies,
  );
  const services = serviceCache.defaultServices;
  resolveServiceWrite = operation => services.get(operation)?.write;
  const mcpServiceTools = [...services].filter(([, service]) => !service.httpOnly).map(([name, service]) => ({
    name,
    toolName: 'ontology_' + name,
    toolConfig: {
      description: service.description,
      inputSchema: service.mcpInputSchema,
      annotations: {
        readOnlyHint: !service.write,
        destructiveHint: service.write,
        openWorldHint: false,
      },
    },
  }));
  const submitTaskToolConfig = {
    description: business?.submitDescription ?? 'Submit a goal to the installed Ontology.',
    inputSchema: business ? submitSchema : genericSubmitInput,
  };
  const codeMode = new CodeMode();
  const invokeService = async (req: Request, res: express.Response) => {
    const {_ontology,_organization,...input}=serviceRequestBody.parse(req.body);
    const name=_ontology===undefined?ontologyId:ontologyName.parse(_ontology);
    const org=_organization===undefined?undefined:organizationIdSchema.parse(_organization);
    const operation=String(req.params.operation);
    const service=serviceCache.get(name).get(operation);
    if(!service)throw new NotFound('Ontology service is unavailable');
    if (operation === 'raw_definition') {
      service.schema.parse(input);
      const p = principal(req);
      requireScope(p, 'ontology:read');
      const [loadedAccess, model] = await Promise.all([
        Access.load(db, p, undefined, [name]),
        metadata.active(name),
      ]);
      const access = org !== undefined ? loadedAccess.forOrganization(org) : loadedAccess;
      if (org !== undefined) access.requireReadScope(access.principal.owner);
      access.require(model.document.id, 'view_definition', model.document.id);
      if (access.workbenchRole(model.document.id) === 'member') {
        throw new PermissionDenied('Ontology management requires service team access');
      }
      access.requireDefinitionDocument(model.document);
      const cacheKey = digest({
        kind: 'raw_definition',
        ontology: model.document.id,
        releaseDigest: model.release,
        definitionDigest: model.digest,
        organization: org ?? null,
        principalScopeFingerprint: principalScopeFingerprint(access, model.document.id, db.sandboxEnabled),
      });
      let entry = metadataResponseCache.get(cacheKey);
      if (!entry) {
        entry = precompressBuffer(Buffer.from(JSON.stringify(model.document), 'utf8'), { brotliQuality: 4, gzipLevel: 6 });
        metadataResponseCache.set(cacheKey, entry);
      }
      sendPrecompressed(req, res, entry, 'application/json; charset=utf-8', {
        cacheControl: 'private, no-cache',
      });
      return;
    }
    if (service.httpOnly) res.set('Cache-Control', 'private, no-store');
    return service.invoke(principal(req), input, org);
  };
  const measuredHttpRead = <T>(req: Request, res: express.Response, operation: string, run: () => Promise<T>) =>
    Access.measureRequest(db, principal(req), run, label => {
      if (label) res.set(classificationHeader, JSON.stringify(label));
      else warnUnknownClassification(operation);
    });
  app.post('/ontology/services/:operation', async (req, res) => {
    const operation = req.params.operation;
    const service = services.get(operation);
    const run = () => invokeService(req, res);
    if (service && !service.write && measuredServices.has(operation)) {
      const value = await measuredHttpRead(req, res, operation, run);
      res.json(value);
      return;
    }
    if (service && !service.write) warnUnknownClassification(operation);
    const value = await run();
    if (!res.headersSent) res.json(value);
  });
  // Authenticated Stream Proxy: pushes batches without caller-managed monotonic offsets, idempotent by batchId.
  app.post('/ingest/streams/:ontology/:datasource/:stream', async (req, res) => {
    const p = principal(req);
    requireScope(p, 'ontology:write');
    const ontology = z.string().regex(/^[A-Za-z][A-Za-z0-9]*$/).max(80).parse(req.params.ontology);
    const datasource = z.string().regex(/^[A-Za-z][A-Za-z0-9]*$/).max(80).parse(req.params.datasource);
    const stream = z.string().min(1).max(128).parse(req.params.stream);
    const body = z.record(z.string(), z.unknown()).parse(req.body);
    const access = await Access.load(db, p);
    const model = await metadata.active(ontology);
    const receipt = await inboundListeners.submitStreamBatch(access, model, {
      ...body,
      source: datasource,
      stream,
    });
    res.status(202).json(receipt);
  });
  const modelFor = async (p: Principal, taskId?: string, scenarioId?: string, access?: Access, ontology = ontologyId) => {
    const task = taskId ? await tasks.get(p, taskId) : undefined;
    if (task && access) access.observeClassification(task.input.classification);
    const model = task ? await metadata.get(task.release) : await metadata.active(ontology);
    return scenarioId ? scenarios.view(access ?? await Access.load(db,p),model,scenarioId) : model;
  };
  const confirmReadAccess = async (access: Access) => {
    const requirements = access.dataRequirements();
    const ontologies = [...new Set(requirements.map(requirement => requirement.ontology))];
    await access.refresh(undefined, ontologies.length ? ontologies : undefined);
    if (!await access.checkReturnRequirements(requirements)) throw new PermissionDenied('Result permissions changed');
  };
  const query = async (p: Principal, raw: unknown, req?: Request) => {
    requireScope(p, p.memberAccess ? 'tasks:read' : 'ontology:read'); const input = scopedQueryInput.parse(raw);
    if (req && memberRequests.has(req)) await db.transaction(authorizeMemberSubmission(req));
    const requestedOntology = input.ontology ?? ontologyId;
    const task = input.taskId ? await tasks.get(p, input.taskId) : undefined;
    const baseModel = task ? await metadata.get(task.release) : await metadata.active(requestedOntology);
    let access = await Access.load(db, p, undefined, [baseModel.document.id]);
    if (input.organization !== undefined) access = access.forOrganization(input.organization);
    if (task) access.observeClassification(task.input.classification);
    const model = input.scenarioId ? await scenarios.view(access, baseModel, input.scenarioId) : baseModel;
    const result = await new Objects(db, model, access).query(input.query);
    await confirmReadAccess(access);
    if (req && memberRequests.has(req)) await db.transaction(authorizeMemberSubmission(req));
    return result;
  };
  const sqlQuery = async (p: Principal, raw: unknown, pathOntology?: string, req?: Request) => {
    requireScope(p, p.memberAccess ? 'tasks:read' : 'ontology:read');
    const input = mcpSqlQueryInput.parse(raw);
    if (req && memberRequests.has(req)) await db.transaction(authorizeMemberSubmission(req));
    const requestedOntology = pathOntology ?? input.ontology ?? ontologyId;
    let access = await Access.load(db, p, undefined, [requestedOntology]);
    if (input.organization !== undefined) access = access.forOrganization(input.organization);
    const model = input.scenarioId
      ? await modelFor(p, undefined, input.scenarioId, access, requestedOntology)
      : await metadata.active(requestedOntology);
    const result = await executeOntologySql({
      db,
      model,
      access,
      graph: new Objects(db, model, access),
      query: input.query,
      parameters: input.parameters,
      maxRows: input.maxRows,
      timeoutMs: input.timeoutMs,
      explain: input.explain,
    });
    await confirmReadAccess(access);
    if (req && memberRequests.has(req)) await db.transaction(authorizeMemberSubmission(req));
    return result;
  };
  const evaluate = async (p: Principal, raw: unknown, stream?: {send:(text:string)=>Promise<void>;signal:AbortSignal}, profile?: McpProfileInput) => {
    const input = scopedFunctionInput.parse(raw);
    if (profile === 'agent-core') {
      requireScope(p, 'ontology:read');
      if (!input.organization || !input.ontology || input.taskId || input.scenarioId) {
        throw new PermissionDenied('Agent Function reads require an explicit organization and live Ontology');
      }
    }
    const liveTravelReminder = business?.taskRead(input.function) &&
      !input.taskId && !input.scenarioId && (input.ontology === undefined || input.ontology === ontologyId);
    // Existing PA clients carry task scopes. These two reads still use the published Function,
    // source, object, and row permissions of the authenticated owner.
    if (!liveTravelReminder || !p.scopes.includes('tasks:read')) requireScope(p, 'ontology:read');
    const direct = !input.taskId && !input.scenarioId;
    const task = input.taskId ? await tasks.get(p, input.taskId) : undefined;
    const baseModel = task ? await metadata.get(task.release) : await metadata.active(input.ontology ?? ontologyId);
    let access = await Access.load(db, p, undefined, [baseModel.document.id]);
    if (input.organization !== undefined) access = access.forOrganization(input.organization);
    if (task) access.observeClassification(task.input.classification);
    const model = input.scenarioId ? await scenarios.view(access, baseModel, input.scenarioId) : baseModel;
    if (profile === 'agent-core') {
      // Agent publication narrows the candidate set. The normal Function and data grants still apply.
      const fn = model.functions.get(input.function);
      const deps = fn?.dependencies;
      const agent = model.document.agentProfiles?.find(candidate =>
        candidate.functions?.includes(input.function) && access.canDefine(model, 'agentProfile', candidate.apiName));
      if (!agent || !fn || fn.edits || fn.source || fn.kind || fn.implementation?.kind === 'component'
        || deps?.dataSources?.length || deps?.actions?.length || deps?.functions?.length) {
        throw new PermissionDenied('Function is not available for agent reads');
      }
      access.definition(model, 'agentProfile', agent.apiName);
    }
    const hasDeclaredFunction = model.functions.has(input.function);
    const hasAppliedComponent = !hasDeclaredFunction
      && await capabilities.functions.hasAppliedComponent(model.document.id, input.function);
    if (hasAppliedComponent) {
      capabilities.functions.authorizeAppliedComponent(access, model, input.function);
      if (stream) throw new InvalidInput('This Function has no published stream');
    } else {
      access.function(model, input.function);
      const fnImpl = model.functions.get(input.function)?.implementation;
      if (stream && (fnImpl?.kind !== 'component' || !fnImpl.stream)) throw new InvalidInput('This Function has no published stream');
    }
    const result = await capabilities.functions.invoke(
      model,
      input.function,
      input.input,
      {
        principal: access.principal,
        objects: new Objects(db, model, access),
        signal: stream?.signal ?? AbortSignal.timeout(30000),
        onChunk: stream?.send,
        ...(input.taskId ? { taskId: input.taskId } : {}),
      },
      { accessFresh: direct, deferPostRefresh: true, computeRegistry },
    );
    await confirmReadAccess(access);
    return result;
  };
  const apply = async (p: Principal, raw: unknown) => {
    requireScope(p, 'ontology:write');
    const input = scopedActionInput.parse(raw);
    const direct = !input.scenarioId;
    let access: Access;
    let model: PublishedOntology;
    if (direct) {
      model = await metadata.active(input.ontology ?? ontologyId);
      access = await Access.load(db, p, undefined, [model.document.id]);
      if (input.organization !== undefined) access = access.forOrganization(input.organization);
    } else {
      access = await Access.load(db, p, undefined, [input.ontology ?? ontologyId]);
      if (input.organization !== undefined) access = access.forOrganization(input.organization);
      model = await modelFor(p, undefined, input.scenarioId, access, input.ontology);
    }
    const selected = capabilities.actions.resolve(access, model, input);
    return capabilities.actions.apply(access, model, selected.action, selected.input, input.requestId,
      undefined, undefined, undefined, undefined, undefined, direct ? { accessFresh: true, modelFresh: true } : undefined);
  };
  const completeWithAction = async (req: Request, input: z.infer<typeof completeWithActionRequestSchema>, quoteOnly = false) => {
    const p = principal(req);
    for (const scope of quoteOnly ? accountTaskScopes : ['ontology:read', 'ontology:write']) requireScope(p, scope);
    const direct = !input.action.scenarioId;
    let access: Access;
    let model: PublishedOntology;
    if (direct) {
      model = await metadata.active(input.ontology ?? ontologyId);
      access = await Access.load(db, p, undefined, [model.document.id]);
    } else {
      access = await Access.load(db, p, undefined, [input.ontology ?? ontologyId]);
      model = await modelFor(p, undefined, input.action.scenarioId, access, input.ontology);
    }
    const selected = capabilities.actions.resolve(access, model, input.action);
    if (quoteOnly) business!.validateQuote(model, selected.action);
    const complete = () => capabilities.actions.complete(
      access, model, selected, input.requestId, input.read, undefined, AbortSignal.timeout(30000),
      { accessFresh: direct, modelFresh: direct, verifyReadAccess: true },
    );
    const result = await (quoteOnly ? withoutExternalDispatch(complete) : complete());
    if (!input.read) await confirmReadAccess(access);
    return result;
  };
  const scenarioCreate = async (p: Principal, raw: unknown) => { requireScope(p,'ontology:write'); const {ontology,...input}=scenarioCreateInput.parse(raw);return scenarios.create(await Access.load(db,p),await metadata.active(ontology),input); };
  const scenarioRead = async (p: Principal, id: string,ontology=ontologyId) => { requireScope(p,'ontology:read'); return scenarios.inspect(await Access.load(db,p),await metadata.active(ontology),id); };
  const scenarioList = async (p: Principal,cursor?:string,ontology=ontologyId) => { requireScope(p,'ontology:read'); return scenarios.list(await Access.load(db,p),await metadata.active(ontology),cursor); };
  const scenarioDiscard = async (p: Principal, id: string, revision: number,ontology=ontologyId) => { requireScope(p,'ontology:write'); return scenarios.discard(await Access.load(db,p),await metadata.active(ontology),id,revision); };
  app.post('/ontology/scenarios', async (req,res)=>res.json(await scenarioCreate(principal(req),req.body)));
  app.get('/ontology/scenarios', async (req,res)=>res.json(await scenarioList(principal(req),typeof req.query.cursor==='string'?req.query.cursor:undefined,typeof req.query.ontology==='string'?req.query.ontology:ontologyId)));
  app.get('/ontology/scenarios/:id', async (req,res)=>res.json(await scenarioRead(principal(req),String(req.params.id),typeof req.query.ontology==='string'?req.query.ontology:ontologyId)));
  app.post('/ontology/scenarios/:id/discard', async (req,res) => {
    const { revision, ontology } = scenarioDiscardBody.parse(req.body);
    res.json(await scenarioDiscard(principal(req), String(req.params.id), revision, ontology));
  });
  // A component for component Functions, which a definition branch then refers to by SHA-256. The function host checks it.
  app.post('/ontology/function-artifacts',express.raw({type:'application/wasm',limit:'16mb'}),async(req,res)=>{
    const p=principal(req);requireScope(p,'ontology:write');
    if (!Buffer.isBuffer(req.body)) throw new InvalidInput('A component body must use application/wasm');
    const ontology=typeof req.query.ontology==='string'?req.query.ontology:ontologyId;
    (await Access.load(db,p)).require(ontology,'edit_definition',ontology);
    res.json(await new ComponentFunctions(db).upload(req.body,p));
  });
  app.post('/ontology/media',express.raw({type:'application/octet-stream',limit:'20mb'}),async(req,res)=>{
    const p=principal(req);requireScope(p,'ontology:write');
    if (!Buffer.isBuffer(req.body)) throw new InvalidInput('Media body must use application/octet-stream');
    const header = (value: unknown) => {
      try { return decodeURIComponent(String(value)); }
      catch { throw new InvalidInput('Invalid media header encoding'); }
    };
    const model=await metadata.active(typeof req.query.ontology==='string'?req.query.ontology:ontologyId);
    res.json(await new Applications(db).upload(await Access.load(db,p),model,capabilities.actions,req.body,{
      name: header(req.headers['x-asset-name']??''),
      format: String(req.headers['x-asset-format']??''),
      units: header(req.headers['x-asset-units']??'file units'),
    }));
  });
  const pipelineUploadMaxBytes = configuredDataConnections?.maxUploadBytes ?? DEFAULT_MAX_UPLOAD_BYTES;
  const uploadFormatSchema = z.enum(['auto', 'csv', 'json', 'ndjson']).default('auto');
  app.post('/ontology/pipeline-uploads', express.raw({ type: () => true, limit: pipelineUploadMaxBytes }), async (req, res) => {
    const p = principal(req);
    requireScope(p, 'ontology:write');
    if (!configuredDataConnections) {
      throw new Conflict('Pipeline snapshot storage is not configured (set EIGOS_PIPELINE_SNAPSHOT_DIR or HostAppOptions.dataConnections)');
    }
    if (!Buffer.isBuffer(req.body)) {
      throw new InvalidInput('Upload body must be raw file bytes');
    }
    const ontology = typeof req.query.ontology === 'string' && req.query.ontology
      ? ontologyName.parse(req.query.ontology)
      : ontologyId;
    const organization = typeof req.query.organization === 'string' && req.query.organization
      ? organizationIdSchema.parse(req.query.organization)
      : undefined;
    const datasource = typeof req.query.datasource === 'string' && req.query.datasource
      ? ontologyName.parse(req.query.datasource)
      : undefined;
    const decodeHeader = (value: unknown): string | undefined => {
      if (value === undefined || value === null || value === '') return undefined;
      try { return decodeURIComponent(String(value)); }
      catch { throw new InvalidInput('Invalid upload header encoding'); }
    };
    const filename = decodeHeader(req.headers['x-upload-filename']);
    const format: UploadFormat = uploadFormatSchema.parse(
      typeof req.headers['x-upload-format'] === 'string' && req.headers['x-upload-format']
        ? req.headers['x-upload-format'].trim().toLowerCase()
        : 'auto',
    );
    const delimiter = decodeHeader(req.headers['x-upload-delimiter']);
    const hasHeaderRaw = typeof req.headers['x-upload-has-header'] === 'string'
      ? req.headers['x-upload-has-header'].trim().toLowerCase()
      : undefined;
    const hasHeader = hasHeaderRaw === undefined || hasHeaderRaw === ''
      ? true
      : hasHeaderRaw === 'true' ? true
        : hasHeaderRaw === 'false' ? false
          : (() => { throw new InvalidInput('x-upload-has-header must be "true" or "false"'); })();
    let access = await Access.load(db, p);
    if (organization !== undefined) {
      access = access.forOrganization(organization);
      access.requireWriteScope(access.principal.owner);
    }
    const model = await metadata.active(ontology);
    const connections = new DataConnections(db, configuredDataConnections);
    res.json(await connections.stageUpload(access, model, req.body, {
      filename,
      format,
      delimiter,
      hasHeader,
      datasource,
    }));
  });
  app.get('/ontology/media/:id',async(req,res)=>{
    const p=principal(req);requireScope(p,'ontology:read');
    const model=await metadata.active(typeof req.query.ontology==='string'?req.query.ontology:ontologyId),access=await Access.load(db,p);
    const file=await new Applications(db).download(access,model,String(req.params.id));
    if(!await access.canReturn(access.dataRequirements()))throw new PermissionDenied('Model permissions changed');
    res.setHeader('Cache-Control','no-store');res.type('application/octet-stream').send(file.bytes);
  });
  app.post('/tasks/:id/pa-dispatch-claim', async (req,res)=>{
    res.set('Cache-Control','no-store').json(await pa.claimDispatch(principal(req),String(req.params.id),req.body));
  });
  app.post('/tasks/:id/pa-response', async (req,res)=>res.json(publicTask(await pa.respond(principal(req),String(req.params.id),req.body))));
  app.get('/pa/requests',async(req,res)=>res.json(await pa.pending(principal(req),{...(typeof req.query.cursor==='string'?{cursor:req.query.cursor}:{}),...(typeof req.query.limit==='string'?{limit:Number(req.query.limit)}:{})})));
  app.get('/identity', (req, res) => {
    const { owner, scopes, clientId, subject } = principal(req);
    const wbSession = workbenchRequestSessions.get(req);
    res.setHeader('Cache-Control', 'no-store');
    res.json({
      owner,
      scopes,
      clientId,
      ...(subject ? { subject } : {}),
      ...(config.EIGOS_WORKBENCH_DEFAULT_ORGANIZATION
        ? { defaultOrganization: config.EIGOS_WORKBENCH_DEFAULT_ORGANIZATION }
        : {}),
      ...(wbSession
        ? {
            authMethod: wbSession.authMethod,
            providerId: wbSession.providerId,
            ...(wbSession.displayName ? { displayName: wbSession.displayName } : {}),
            ...(wbSession.email ? { email: wbSession.email } : {}),
            sessionId: wbSession.id,
            idleExpiresAt: wbSession.idleExpiresAt.toISOString(),
            absoluteExpiresAt: wbSession.absoluteExpiresAt.toISOString(),
          }
        : {}),
    });
  });
  app.get('/workbench/sessions', async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const p = principal(req);
    const current = workbenchRequestSessions.get(req);
    const sessionsList = await workbenchSessions.listActiveForOwner(p.owner, current?.id);
    res.json({ sessions: sessionsList });
  });
  app.post('/workbench/sessions/revoke-others', async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const p = principal(req);
    const current = workbenchRequestSessions.get(req);
    const revokedCount = current
      ? await workbenchSessions.revokeOthersForOwner(current.id, p.owner, 'user_revoked_others')
      : await workbenchSessions.revokeAllForOwner(p.owner, 'user_revoked_all');
    res.json({ ok: true, revokedCount });
  });
  app.post('/workbench/sessions/:id/revoke', async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const p = principal(req);
    const sessionId = z.uuid().parse(req.params.id);
    const revoked = await workbenchSessions.revokeById(sessionId, p.owner, 'user_revoked');
    if (!revoked) {
      res.status(404).json({ error: '会话不存在或已吊销。' });
      return;
    }
    const current = workbenchRequestSessions.get(req);
    if (current && current.id === sessionId) {
      res.clearCookie(sessionCookieName, sessionCookieBase);
    }
    res.json({ ok: true, revoked: true, currentRevoked: Boolean(current && current.id === sessionId) });
  });
  app.post('/tasks', async (req, res) => res.json(publicTask(await tasks.submit(principal(req), req.body))));
  app.get('/tasks/:id', async (req, res) => res.json(publicTask(await tasks.get(principal(req), String(req.params.id)))));
  app.post('/tasks/:id/cancel', async (req, res) => res.json(publicTask(await tasks.cancel(principal(req), String(req.params.id)))));
  business?.mountTasks(app, tasks, metadata, principal, publicTask);
  const authorizeMemberRequest = async (req: Request) => {
    if (memberRequests.has(req)) await db.transaction(authorizeMemberSubmission(req));
  };
  const singleQueryString = (req: Request, key: string): string | undefined => {
    const raw = req.query[key];
    if (raw === undefined) return undefined;
    if (typeof raw !== 'string') throw new InvalidInput(`Query parameter ${key} must be a single string`);
    return raw.length > 0 ? raw : undefined;
  };
  app.get('/ontology',async(req,res)=>{
    const p=principal(req);requireScope(p,'ontology:read');
    const ontology=typeof req.query.ontology==='string'?req.query.ontology:ontologyId;
    const org=typeof req.query.organization==='string'&&req.query.organization?organizationIdSchema.parse(req.query.organization):undefined;
    const [loadedAccess, model] = await Promise.all([
      Access.load(db, p, undefined, [ontology]),
      metadata.active(ontology),
    ]);
    const access = org !== undefined ? loadedAccess.forOrganization(org) : loadedAccess;
    if (org !== undefined) access.requireReadScope(access.principal.owner);
    const cacheKey = digest({
      kind: 'describe',
      ontology: model.document.id,
      releaseDigest: model.release,
      definitionDigest: model.digest,
      organization: org ?? null,
      principalScopeFingerprint: principalScopeFingerprint(access, model.document.id, db.sandboxEnabled),
    });
    let entry = metadataResponseCache.get(cacheKey);
    if (!entry) {
      let classification: Classification | undefined;
      const document = await Access.measureRequest(db, p, async () => {
        const result = access.describe(model);
        Access.observeDiscovery(model, result);
        return result;
      }, label => { classification = label; });
      entry = { ...precompressBuffer(Buffer.from(JSON.stringify(document), 'utf8'), { brotliQuality: 4, gzipLevel: 6 }), classification };
      metadataResponseCache.set(cacheKey, entry);
      if (!classification) warnUnknownClassification('describe_ontology');
    }
    if (entry.classification) res.set(classificationHeader, JSON.stringify(entry.classification));
    sendPrecompressed(req, res, entry, 'application/json; charset=utf-8', {
      cacheControl: 'private, no-cache',
    });
  });
  app.get('/ontology/watermarks', async (req, res) => {
    const p = principal(req);
    requireScope(p, 'ontology:read');
    await authorizeMemberRequest(req);
    const rawOntology = singleQueryString(req, 'ontology');
    const ontology = rawOntology !== undefined ? ontologyName.parse(rawOntology) : ontologyId;
    const rawOrganizationId = singleQueryString(req, 'organizationId');
    const rawOrganization = singleQueryString(req, 'organization');
    if (rawOrganizationId !== undefined && rawOrganization !== undefined && rawOrganizationId !== rawOrganization) {
      throw new InvalidInput('Conflicting organization and organizationId query parameters');
    }
    const rawOrg = rawOrganizationId ?? rawOrganization;
    const org = rawOrg !== undefined ? organizationIdSchema.parse(rawOrg) : undefined;
    const [loadedAccess, model] = await Promise.all([
      Access.load(db, p, undefined, [ontology]),
      metadata.active(ontology),
    ]);
    const access = org !== undefined ? loadedAccess.forOrganization(org) : loadedAccess;
    if (org !== undefined) access.requireReadScope(access.principal.owner);
    const sortedScopes = [...new Set(access.readableScopes)].sort((a, b) => a.localeCompare(b, 'en'));
    const rawWatermarks = await db.getCommitWatermarks(sortedScopes);
    const watermarks: Record<string, number> = {};
    let maxCommitSeq = 0;
    for (const scope of sortedScopes) {
      const seq = rawWatermarks[scope] ?? 0;
      watermarks[scope] = seq;
      if (seq > maxCommitSeq) maxCommitSeq = seq;
    }
    const introspectionSeq = db.introspectionMutationSeq;
    const etag = `W/"wm-${digest({
      ontology: model.document.id,
      release: model.release,
      definitionDigest: model.digest,
      introspectionSeq,
      organizationId: org ?? null,
      watermarks,
    })}"`;
    await authorizeMemberRequest(req);
    res.setHeader('Cache-Control', 'private, no-cache');
    res.setHeader('ETag', etag);
    if (matchesIfNoneMatch(req.headers['if-none-match'], etag)) {
      res.status(304).end();
      return;
    }
    res.json({
      ontology: model.document.id,
      release: model.release,
      definitionDigest: model.digest,
      introspectionSeq,
      watermarks,
      maxCommitSeq,
      watermarkToken: etag,
    });
  });
  app.post('/ontology/query', async (req, res) => res.json(await query(principal(req), req.body, req)));
  app.post('/api/v2/ontologies/:ontology/sql/query', async (req, res) => {
    const ontology = ontologyName.parse(String(req.params.ontology));
    res.json(await measuredHttpRead(req, res, 'query_ontology_sql', () => sqlQuery(principal(req), req.body, ontology, req)));
  });
  mountDatasetRoutes(app, {
    db,
    metadata,
    defaultOntology: ontologyId,
    principal,
    datasets,
    confirmReadAccess,
    authorizeMemberRequest,
  });
  const subscriptionHub = mountObjectSetSubscriptions(app, {
    db,
    metadata,
    scenarios,
    principal,
    confirmReadAccess,
    authorizeMemberRequest,
  });
  app.post('/ontology/functions', async (req, res) => {
    if (req.accepts(['application/json','text/event-stream']) !== 'text/event-stream')
      return res.json(await measuredHttpRead(req, res, 'evaluate_ontology', () => evaluate(principal(req), req.body)));
    const closed=new AbortController(), signal=AbortSignal.any([closed.signal,AbortSignal.timeout(30000)]);
    res.once('close',()=>closed.abort());
    res.set({'Content-Type':'text/event-stream','Cache-Control':'no-store','X-Accel-Buffering':'no'});
    const write = async (event:unknown) => {
      signal.throwIfAborted();
      if (!res.write('data: '+JSON.stringify(event)+'\n\n')) await once(res,'drain',{signal});
    };
    try {
      const result=await evaluate(principal(req),req.body,{signal,send:text=>write({type:'chunk',text})});
      await write({type:'result',value:result});
      res.end();
    } catch (error) {
      if (!res.headersSent) { res.removeHeader('Content-Type'); throw error; }
      if (!res.destroyed) res.end('data: {"type":"error"}\n\n');
    }
  });
  app.get('/ontology/function-invocations', async (req, res) => {
    const p = principal(req);
    requireScope(p, 'ontology:read');
    const input = functionInvocationsQuery.parse(req.query);
    const model = await metadata.active(input.ontology);
    res.json(await new FunctionInvocations(db).list(await Access.load(db, p), model, input));
  });
  app.post('/ontology/actions', async (req, res) => res.json(await apply(principal(req), req.body)));
  app.get(['/mcp', '/mcp/:profile'], (_req, res) => res.set('Allow', 'POST').sendStatus(405));
  app.post(['/mcp', '/mcp/:profile'], async (req, res) => {
    const p = principal(req), member = memberRequests.has(req);
    const activeProfile = resolveMcpProfile(req, p, {
      member,
      defaultProfile: options?.mcpDefaultProfile ?? config.EIGOS_MCP_DEFAULT_PROFILE,
    });
    const authorizeMember = member && members ? authorizeMemberSubmission(req) : undefined;
    const readTask = async (id: string) => {
      if (authorizeMember) await db.transaction(authorizeMember);
      return tasks.get(p, id, activeProfile === 'admin' ? 'owner' : 'client');
    };
    const matchesOperator = (binding?: string) => !!business && !member && !p.memberAudience && p.clientId &&
      p.scopes.includes('tasks:read') && binding === `${p.clientId}:${p.owner}`;
    const readScope = p.scopes.includes('ontology:read');
    const quoteOnly = !!business && !member && accountTaskScopes.every(scope => p.scopes.includes(scope)) &&
      !(p.scopes.includes('ontology:read') && p.scopes.includes('ontology:write'));
    const taskInstructions = business?.instructions(member, quoteOnly) ?? 'Keep the original task ID for PA replies.';
    const canExecuteCode = (member || (!p.memberAudience && readScope)) && (member || isToolAllowedInProfile(activeProfile, 'execute_ontology'));
    const canSubmitCode = !member && canExecuteCode && isToolAllowedInProfile(activeProfile, 'execute_ontology_action')
      && ['ontology:write', ...accountTaskScopes].every(scope => p.scopes.includes(scope));
    const instructions = [
      taskInstructions,
      canExecuteCode ? 'For multiple Ontology reads with joins, pagination, or filtering, use execute_ontology and return a compact result. Discover exact contracts with describe_ontology. Use query_ontology for a single read or as a fallback.' : '',
      canSubmitCode ? 'To combine reads and submit one published Action, use execute_ontology_action with a stable requestId. Follow its original task with get_task and respond to any PA request outside the script.' : '',
    ].filter(Boolean).join(' ');
    const server = new McpServer({ name: business ? 'eigos' : ontologyId, version: foundryEngineVersion() }, { instructions });
    const timing = mcpTiming.get(req)?.(req.body, p.clientId);
    const response = async (operation: () => Promise<unknown>) => {
      timing?.start();
      try {
        const result = await (timing ? timing.run(operation) : operation()), text = JSON.stringify(result);
        timing?.succeed(result);
        return { content: [{ type: 'text' as const, text }] };
      }
      catch (error) {
        const { status, message, code, retryable, reason, requestId, retryAfter, details } = publicError(error);
        timing?.fail(status);
        return {
          isError: true,
          content: [{ type: 'text' as const, text: requestId ? `${message} (request ID: ${requestId})` : message }],
          structuredContent: {
            status,
            error: message,
            code,
            retryable,
            ...(reason ? { reason } : {}),
            ...(requestId ? { requestId } : {}),
            ...(retryAfter !== undefined ? { retryAfter } : {}),
            ...(details ? { details } : {}),
          },
        };
      }
    };
    const registeredTools = new Set<string>();
    const originalRegisterTool = server.registerTool.bind(server);
    server.registerTool = ((name: string, toolConfig: unknown, cb: unknown) => {
      if (!member && !isToolAllowedInProfile(activeProfile, name)) {
        return undefined as never;
      }
      registeredTools.add(name);
      return originalRegisterTool(name, toolConfig as never, cb as never);
    }) as McpServer['registerTool'];
    const originalSetRequestHandler = server.server.setRequestHandler.bind(server.server) as (...args: unknown[]) => unknown;
    server.server.setRequestHandler = ((...args: unknown[]) => {
      const first = args[0];
      const isToolsCall = first === 'tools/call'
        || (typeof first === 'object' && first !== null && 'shape' in first
          && (first as { shape?: { method?: { value?: unknown } } }).shape?.method?.value === 'tools/call');
      const last = args[args.length - 1];
      if (isToolsCall && typeof last === 'function') {
        const handler = last as (...hArgs: unknown[]) => unknown;
        const wrapped = async (request: { params?: { name?: string } }, ctx: unknown) => {
          const toolName = request?.params?.name;
          if (typeof toolName === 'string' && !member && !isToolAllowedInProfile(activeProfile, toolName)) {
            return response(async () => {
              throw new PermissionDenied(
                `MCP tool '${toolName}' is not allowed under profile '${activeProfile}'`,
                { code: 'FORBIDDEN', retryable: false, details: { tool: toolName, profile: activeProfile } },
              );
            });
          }
          if (typeof toolName === 'string' && licenseGate) {
            const toolCheck = licenseGate.checkMcpToolAllowed(toolName);
            if (!toolCheck.allowed) {
              return response(async () => {
                throw new PermissionDenied(
                  `Commercial license does not grant access to module "${toolCheck.feature}" (MCP tool "${toolName}")`,
                  {
                    code: 'FORBIDDEN',
                    retryable: false,
                    details: { feature: toolCheck.feature, tool: toolName, reason: toolCheck.reason, licenseError: 'license_entitlement_denied' },
                  },
                );
              });
            }
          }
          return handler(request, ctx);
        };
        // Wrap the SDK handler, including validation, profile denials and tool errors.
        const classified = async (request: Parameters<typeof wrapped>[0], ctx: unknown) => {
          const name = request.params?.name;
          const operation = name && (registeredTools.has(name) || measuredTools.has(name)) ? name : 'tools/call';
          const run = () => wrapped(request, ctx) as Promise<CallToolResult>;
          let label: Classification | undefined;
          const result = measuredTools.has(operation)
            ? await Access.measureRequest(db, p, run, value => { label = value; })
            : await run();
          if (!label) {
            warnUnknownClassification(operation);
            if (!result._meta) return result;
          }
          const meta = { ...result._meta };
          if (label) meta[mcpClassificationKey] = label;
          else delete meta[mcpClassificationKey];
          return { ...result, _meta: meta };
        };
        return originalSetRequestHandler(...args.slice(0, -1), classified);
      }
      return originalSetRequestHandler(...args);
    }) as typeof server.server.setRequestHandler;
    const memberDescribeOntologyToolConfig = {
      description: 'Discover the published business capabilities available to this account. ' + mcpDescription,
      inputSchema: discoverySchema.extend({ ontology: z.literal(ontologyId).optional() }),
    };
    const memberQueryOntologyToolConfig = {
      description: `Read authorized ${ontologyId} objects and links for this account.`,
      inputSchema: memberQueryInput,
      annotations: { readOnlyHint: true, openWorldHint: false },
    };
    const memberQueryOntologySqlToolConfig = {
      description: `Run a read-only Ontology SQL query over authorized ${ontologyId} objects, interfaces, and links for this account.`,
      inputSchema: ontologySqlRequestSchema,
      annotations: { readOnlyHint: true, openWorldHint: false },
    };
    const describe = async ({ ontology, query, names }: z.infer<typeof discoverySchema>) => {
      const targetOntology = ontology ?? ontologyId;
      if (!member && !readScope) {
        const operatorCatalog = targetOntology === ontologyId && matchesOperator(config.EIGOS_MCP_OPERATOR_CATALOG);
        if (!operatorCatalog) requireScope(p, 'ontology:read');
      }
      if (query && names) throw new InvalidInput('Provide either query or names');
      const model = await metadata.active(targetOntology);
      const access = await Access.load(db, p, undefined, [model.document.id]);
      if (!member && !readScope) access.require(model.document.id, 'view_definition', model.document.id);
      const document = access.describe(model, member);
      const base = query || names ? discoverOntology(model, document, { query, names }) : ontologyIndex(model, document);
      const sqlHints = {
        dialect: 'Ontology SQL (DataFusion)',
        ...(document.objectTypes.length ? { objectTypes: document.objectTypes.slice(0, 16).map(t => `"${t.apiName}"`) } : {}),
        ...(document.interfaceTypes.length ? { interfaces: document.interfaceTypes.slice(0, 16).map(i => `"${i.apiName}" ("$objectType")`) } : {}),
        ...(document.linkTypes.length ? { linkTypes: document.linkTypes.slice(0, 16).map(l => `"links"."${l.apiName}" ("from_id", "to_id")`) } : {}),
      };
      return { ...base, sql: sqlHints };
    };
    const serve = async () => {
      attachMcpTasksAndSkills({
        server,
        db,
        metadata,
        tasks,
        ontologyId,
        principal: p,
        member,
        activeProfile,
        readScope,
        operatorCatalogAllowed: requestedOntology =>
          Boolean((requestedOntology ?? ontologyId) === ontologyId && matchesOperator(config.EIGOS_MCP_OPERATOR_CATALOG)),
        authorizeMember,
        readTask,
        publicTask,
      });
      const streams = req.body?.method === 'tools/call'
        && req.body?.params?.name === 'stream_ontology_function'
        && (member || isToolAllowedInProfile(activeProfile, 'stream_ontology_function'));
      const transport = new NodeStreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: !streams });
      await server.connect(transport);
      res.on('close', () => { void server.close(); });
      await transport.handleRequest(req, res, req.body);
    };
    business?.registerTools({ server, tasks, metadata, p, member, quoteOnly, response, publicTask, authorize: authorizeMemberSubmission(req),
      completeQuote: input => completeWithAction(req, input, true) });
    const runCode = async (code: string, requestId?: string) => {
      requireScope(p, member ? 'tasks:read' : 'ontology:read');
      if (requestId !== undefined)
        for (const scope of ['ontology:write', ...accountTaskScopes]) requireScope(p, scope);
      const cancel = new AbortController();
      const disconnected = () => cancel.abort(new InvalidInput('Code Mode request ended'));
      res.once('close', disconnected);
      if (res.destroyed) disconnected();
      try {
        cancel.signal.throwIfAborted();
        const memberAuthorize = member ? authorizeMemberSubmission(req) : undefined;
        const codeDigest = requestId !== undefined ? digest(['execute_ontology_action', code]) : undefined;
        if (requestId !== undefined) {
          const prior = await tasks.findByRequestId(p, requestId, {
            codeDigest,
            authorize: memberAuthorize,
          });
          if (prior) return { value: prior.value, task: publicTask(prior.task) };
        } else if (memberAuthorize) {
          await db.transaction(memberAuthorize);
        }
        const access = await Access.load(db, p), model = await metadata.active();
        const graph = new Objects(db, model, access);
        let stagedAction: ActionCall | undefined;
        const value = await codeMode.execute(code, async input => {
          const page = await graph.query(input);
          await confirmReadAccess(access);
          return page;
        }, cancel.signal, requestId === undefined ? undefined : input => { stagedAction = input; }, { owner: p.owner });
        await confirmReadAccess(access);
        if (requestId === undefined) {
          if (memberAuthorize) await db.transaction(memberAuthorize);
          return value;
        }
        const action = stagedAction;
        if (!action) throw new InvalidInput('Call and await applyAction() to submit a published Action');
        const task = await tasks.submit(p, { requestId, message: 'Execute the selected published Action' }, {
          actionInvocation: { action }, expectedRelease: model.release,
          codeExecution: { digest: codeDigest!, value, requirements: access.dataRequirements() },
          authorize: async client => {
            cancel.signal.throwIfAborted();
            await memberAuthorize?.(client);
          },
          admit: async (client, release) => {
            cancel.signal.throwIfAborted();
            const signal = AbortSignal.any([cancel.signal, AbortSignal.timeout(30_000)]);
            const selected = await capabilities.actions.validateSubmission(access, release, action, client, signal);
            checkAgentCapability(release, db.sandboxEnabled, 'action', selected);
            if (!await access.canReturn(access.dataRequirements(), client)) throw new PermissionDenied('Result permissions changed');
          },
        });
        const persistedValue = task.input.codeResult ? task.input.codeResult.value : value;
        return { value: persistedValue, task: publicTask(task) };
      } finally { res.removeListener('close', disconnected); }
    };
    if (canExecuteCode) server.registerTool('execute_ontology', executeOntologyToolConfig, ({ code }) => response(() => runCode(code)));
    if (canSubmitCode) server.registerTool('execute_ontology_action', executeOntologyActionToolConfig, ({ code, requestId }) => response(() => runCode(code, requestId)));
    if (member) {
      server.registerTool('claim_task_dispatch', memberClaimTaskDispatchToolConfig, ({ taskId, ...input }) => response(() =>
        pa.claimDispatch(p, taskId, input, authorizeMemberSubmission(req))));
      const queueAction = async (requestId: string, ontology: string | undefined, action: ActionCall,
        read?: z.infer<typeof completeWithActionRequestSchema>['read']) => {
        if ((ontology && ontology !== ontologyId) || action.scenarioId) throw new PermissionDenied(`Account Actions use the live ${ontologyId} Ontology`);
        return publicTask(await tasks.submit(p, { requestId, message: 'Execute the selected published Action' }, {
          actionInvocation: { action, read }, authorize: authorizeMemberSubmission(req),
        }));
      };
      server.registerTool('describe_ontology', memberDescribeOntologyToolConfig, input => response(() => describe(input)));
      server.registerTool('query_ontology', memberQueryOntologyToolConfig, input => response(() => query(p, input, req)));
      server.registerTool('query_ontology_sql', memberQueryOntologySqlToolConfig, input => response(() => sqlQuery(p, input, ontologyId, req)));
      server.registerTool('apply_ontology_action', memberApplyActionToolConfig, ({ requestId, ontology, ...action }) => response(() => queueAction(requestId, ontology, action)));
      server.registerTool('complete_with_action', memberCompleteWithActionToolConfig, ({ requestId, ontology, action, read }) => response(() => queueAction(requestId, ontology, action, read)));
      server.registerTool('respond_to_task', memberRespondToTaskToolConfig, ({ taskId, ...answer }) => response(async () => publicTask(await pa.respond(p, taskId, answer, undefined, authorizeMemberSubmission(req)))));
      server.registerTool('submit_task', memberSubmitTaskToolConfig, input => response(async () => publicTask(await tasks.submit(p, input, {
        authorize: authorizeMemberSubmission(req),
      }))));
      server.registerTool('get_task', memberGetTaskToolConfig, input => response(async () => publicTask(await readTask(input.taskId))));
      await serve(); return;
    }
    for (const { name, toolName, toolConfig } of mcpServiceTools) {
      server.registerTool(toolName, toolConfig, input => response(() => {
        const { _ontology, _organization, ...args } = input;
        const selected = _ontology ? serviceCache.get(ontologyName.parse(_ontology)) : services;
        const org = _organization === undefined ? undefined : organizationIdSchema.parse(_organization);
        const operation = selected.get(name);
        if (!operation || operation.httpOnly) throw new NotFound('Ontology service is unavailable');
        if (!readScope && operation.invokeForMcpOperator && matchesOperator(config.EIGOS_MCP_OPERATOR_MACHINERY))
          return operation.invokeForMcpOperator(p, args, org);
        return operation.invoke(p, args, org);
      }));
    }
    server.registerTool('submit_task', submitTaskToolConfig, input => response(async () => publicTask(await tasks.submit(p, input))));
    server.registerTool('get_task', getTaskToolConfig, input => response(async () => publicTask(await readTask(input.taskId))));
    server.registerTool('respond_to_task', respondToTaskToolConfig, input=>response(async()=>publicTask(await pa.respond(p,input.taskId,{requestId:input.requestId,response:input.response,dispatchToken:input.dispatchToken}))));
    server.registerTool('list_pa_requests', listPaRequestsToolConfig, input=>response(()=>pa.pending(p,input)));
    server.registerTool('create_scenario', createScenarioToolConfig, input=>response(()=>scenarioCreate(p,input)));
    server.registerTool('list_scenarios', listScenariosToolConfig, input=>response(()=>scenarioList(p,input.cursor,input.ontology)));
    server.registerTool('inspect_scenario', inspectScenarioToolConfig, input=>response(()=>scenarioRead(p,input.scenarioId,input.ontology)));
    server.registerTool('discard_scenario', discardScenarioToolConfig, input=>response(()=>scenarioDiscard(p,input.scenarioId,input.revision,input.ontology)));
    server.registerTool('query_ontology', queryOntologyToolConfig, input => response(() => query(p, input, req)));
    server.registerTool('query_ontology_sql', queryOntologySqlToolConfig, input => response(() => sqlQuery(p, input, undefined, req)));
    server.registerTool('stream_ontology_function', streamFunctionToolConfig,
      (input,ctx) => response(async () => {
        const token=ctx.mcpReq._meta?.progressToken;
        if (typeof token!=='string' && typeof token!=='number') throw new InvalidInput('Supply an MCP progress token for streamed output');
        let progress=0;
        return evaluate(p,input,{signal:AbortSignal.any([ctx.mcpReq.signal,AbortSignal.timeout(30000)]),
          send:message=>ctx.mcpReq.notify({method:'notifications/progress',params:{progressToken:token,progress:++progress,message}})});
      }));
    const evaluationConfig = activeProfile === 'agent-core' ? {
      ...evaluateOntologyToolConfig,
      description: 'Read a published Agent Function in the specified organization and live Ontology.',
      annotations: { readOnlyHint: true, openWorldHint: false },
    } : evaluateOntologyToolConfig;
    server.registerTool('evaluate_ontology', evaluationConfig, input => response(() =>
      activeProfile === 'agent-core'
        ? runWithoutComputeBridge(() => evaluate(p, input, undefined, activeProfile))
        : evaluate(p, input)));
    server.registerTool('apply_ontology_action', applyOntologyActionToolConfig, input => response(() => apply(p, input)));
    if (!quoteOnly) server.registerTool('complete_with_action', completeWithActionToolConfig, input => response(() => completeWithAction(req, input)));
    server.registerTool('describe_ontology', describeOntologyToolConfig, input => response(() => describe(input)));
    await serve();
  });
  app.use('/a2a', jsonRpcHandler({ requestHandler: new A2A(tasks, card, capabilities.projectTaskResult, metadata), userBuilder: async req => new AgentUser(principal(req), agentTokenHashes.has(req) ? authorizeMemberSubmission(req) : undefined) }));
  app.use((error: unknown, _req: Request, res: express.Response, next: express.NextFunction) => {
    if (res.headersSent) return next(error);
    const { status, message, code, retryable, reason, requestId, retryAfter, details } = publicError(error);
    if (retryAfter !== undefined) {
      res.setHeader('Retry-After', String(retryAfter));
    }
    res.status(status).json({
      status,
      error: message,
      code,
      retryable,
      ...(reason ? { reason } : {}),
      ...(requestId ? { requestId } : {}),
      ...(retryAfter !== undefined ? { retryAfter } : {}),
      ...(details ? { details } : {}),
    });
  });
  // Non-blocking background pre-warm of the native DataFusion Query Kernel when EIGOS_KERNEL=route is active.
  let kernelWarmUp: Promise<void> | undefined;
  const activeKernels = Objects.kernels();
  if (options?.warmKernel !== false && activeKernels.mode === 'route') {
    kernelWarmUp = unprofiled(async () => {
      const model = await metadata.active(ontologyId);
      const kernel = await activeKernels.registry.kernelFor(db, model, true);
      if (!kernel) return;
      if (await kernel.supportsSql()) {
        await kernel.sqlQuery({
          owner: '__warmup__',
          sql: 'SELECT 1 AS ready',
          parameters: {},
          objectTypes: [],
          interfaces: [],
          linkTypes: [],
          members: [],
          rows: {},
          derived: {},
          projection: model.projection,
          minCommit: 0,
          maxRows: 1,
          timeoutMs: 5_000,
        });
      }
    }).catch(() => {});
  }
  return {
    app,
    tasks,
    metadata,
    capabilities,
    datasets,
    workbenchSessions,
    closeSubscriptions: () => subscriptionHub.closeAll(),
    activeSubscriptions: () => subscriptionHub.activeCount,
    kernelWarmUp,
    metadataCacheStats: () => metadataResponseCache.stats(),
  };
}
