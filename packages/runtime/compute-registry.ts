import { createHash, randomUUID } from 'node:crypto';
import type { LookupAddress } from 'node:dns';
import http from 'node:http';
import https from 'node:https';
import { isIP, type LookupFunction } from 'node:net';
import type { TLSSocket } from 'node:tls';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, digest } from '../core/identity.js';
import {
  foundryComputeEndpointRid,
  foundryModelArtifactRid,
  foundryTrainingRunRid,
} from '../core/rid.js';
import {
  allowsClassification,
  classificationSchema,
  combineClassification,
  internalClassification,
  type Classification,
} from '../ontology/classification.js';
import { Access } from './access.js';
import { requireModelBundleEvaluation } from './candidate-bundles.js';
import { listAppliedFunctionNames } from './component-packages.js';
import {
  type DataConnectionDnsLookup,
  type DataConnectionSecretResolver,
  defaultDnsLookup,
  resolveValidatedAddresses,
  validateHttpJsonUrlBase,
} from './data-connections.js';
import type { Database, Sql } from './database.js';
import { appendTrace } from './execution-trace.js';
import type { FunctionInvocationMetrics } from './function-invocations.js';
import type { PublishedOntology } from './metadata.js';
import {
  ModelEgress,
  ModelEgressDenied,
  ModelEgressGateway,
  OutcomeUnknownError,
  configuredModelEgress,
  estimateCostMicrousd,
  estimateTokensFromUnknown,
  isProvablyPreConnectError,
  type BudgetReconcileActual,
  type BudgetReconcileOutcome,
  type BudgetReservationStatus,
} from './model-egress.js';
import type { ProviderResilience } from './provider-budgets.js';

/**
 * Governed External Compute & Model Endpoint Registry.
 *
 * Registers external ML models (e.g., FWA scoring), route/schedule optimizers, LLM inference endpoints,
 * GPU compute jobs, and external vector services as first-class Foundry resources (`compute-endpoint` RIDs)
 * with strict RLS isolation, data classification enforcement, Vault secretRef auth, DNS-pinned SSRF
 * protection (zero redirects), intent-first outbox persistence, idempotency, `'unknown'` timeout
 * reconciliation, callback deduplication, JSON Schema contract validation, and ResourceCatalog / Impact linkage.
 */

export const computeEndpointKindSchema = z.enum([
  'ml_model',
  'llm_model',
  'optimizer',
  'gpu_compute',
  'vector_service',
  'compute_module',
]);
export type ComputeEndpointKind = z.infer<typeof computeEndpointKindSchema>;

const ociImagePinnedSchema = z
  .string()
  .min(1)
  .max(512)
  .regex(
    /^[a-z0-9][a-z0-9._/-]*(?::[A-Za-z0-9_.-]+)?@sha256:[a-f0-9]{64}$/,
    'ociImage must be pinned to an immutable @sha256:<64-hex> digest',
  );

export const computeModuleHealthPathSchema = z
  .string()
  .regex(
    /^(?!\/\/)(?!.*(?:^|\/)\.\.(?:\/|$))\/[A-Za-z0-9_./-]{0,200}$/,
    'healthPath must be a single-slash same-origin path without ".." segments',
  );

export function resolveComputeModuleHealthUrl(endpointUrl: string, healthPath: string): string {
  const safePath = computeModuleHealthPathSchema.parse(healthPath);
  if (safePath.split('/').includes('..')) {
    throw new InvalidInput(`Compute module healthPath "${healthPath}" must not contain ".." path segments`);
  }
  const base = new URL(endpointUrl);
  const resolved = new URL(safePath, base);
  if (resolved.origin !== base.origin) {
    throw new InvalidInput(`Compute module healthPath "${healthPath}" resolves outside endpoint origin ${base.origin}`);
  }
  return resolved.toString();
}

export const computeModuleSpecSchema = z.strictObject({
  ociImage: ociImagePinnedSchema,
  entrypoint: z.array(z.string().min(1).max(256)).max(32).optional(),
  cpuMillis: z.number().int().min(100).max(64_000).default(1000),
  memoryMb: z.number().int().min(64).max(262_144).default(512),
  maxConcurrency: z.number().int().min(1).max(1024).default(16),
  healthPath: computeModuleHealthPathSchema.default('/health'),
  envAllowlist: z.array(z.string().regex(/^[A-Z_][A-Z0-9_]{0,63}$/)).max(32).default([]),
});
export type ComputeModuleSpec = z.output<typeof computeModuleSpecSchema>;

export const trafficSplitRoleSchema = z.enum(['primary', 'canary', 'shadow']);
export type TrafficSplitRole = z.infer<typeof trafficSplitRoleSchema>;

export const trafficSplitRouteInputSchema = z.strictObject({
  artifactId: z.uuid(),
  weight: z.number().int().min(0).max(100),
  role: trafficSplitRoleSchema,
  endpointUrl: z.url().max(2048).optional(),
});

export const setEndpointTrafficSplitSchema = z.strictObject({
  endpointId: z.uuid(),
  routes: z.array(trafficSplitRouteInputSchema).max(16),
  routingKeyField: z.string().min(1).max(120).optional(),
});
export type SetEndpointTrafficSplitInput = z.input<typeof setEndpointTrafficSplitSchema>;

export const compareCanaryOutcomesSchema = z.strictObject({
  endpointId: z.uuid(),
  primaryArtifactDigest: z.string().regex(/^[a-fA-F0-9]{64}$/).optional(),
  canaryArtifactDigest: z.string().regex(/^[a-fA-F0-9]{64}$/).optional(),
  sinceObservedAt: z.iso.datetime({ offset: true }).optional(),
  untilObservedAt: z.iso.datetime({ offset: true }).optional(),
  sampleLimit: z.number().int().min(1).max(10_000).default(2000),
  maxErrorRateDelta: z.number().min(0).max(1).default(0.05),
  maxLatencyP95Ratio: z.number().min(1).max(100).default(1.5),
});
export type CompareCanaryOutcomesInput = z.input<typeof compareCanaryOutcomesSchema>;

export const computeModuleControlSchema = z.strictObject({
  endpointId: z.uuid(),
});

export interface EndpointTrafficRoute {
  artifactId: string;
  artifactDigest: string;
  modelName: string;
  modelVersion: string;
  weight: number;
  role: TrafficSplitRole;
  endpointUrl: string | null;
}

export interface EndpointTrafficSplitConfig {
  routes: EndpointTrafficRoute[];
  routingKeyField: string | null;
  updatedBy: string;
  updatedAt: string;
}

export type ComputeModuleLifecycleState = 'starting' | 'running' | 'unhealthy' | 'stopped';

export interface ComputeModuleInstance {
  endpointId: string;
  ociImage: string;
  state: ComputeModuleLifecycleState;
  startedAt: string;
  lastHealthAt: string | null;
  healthy: boolean | null;
  activeConcurrency: number;
  totalInvocations: number;
  spec: ComputeModuleSpec;
}

export interface ComputeModuleRunner {
  ensureStarted(endpoint: ComputeEndpointRecord, spec: ComputeModuleSpec): Promise<ComputeModuleInstance>;
  healthCheck(
    endpoint: ComputeEndpointRecord,
    spec: ComputeModuleSpec,
  ): Promise<{ healthy: boolean; details?: Record<string, unknown> }>;
  invoke(
    endpoint: ComputeEndpointRecord,
    spec: ComputeModuleSpec,
    request: {
      invocationId: string;
      input: Record<string, unknown>;
      headers: Record<string, string>;
      timeoutMs: number;
      maxResponseBytes: number;
      modelArtifactDigest?: string | null;
    },
  ): Promise<{ statusCode: number; body: Buffer; headers: Record<string, string>; requestSent: boolean }>;
  getStatus?(endpointId: string): ComputeModuleInstance | null;
  stop?(endpointId: string): Promise<void>;
}

export interface CanaryRoleStats {
  artifactDigest: string;
  role: TrafficSplitRole;
  invocationCount: number;
  succeeded: number;
  failed: number;
  errorRate: number;
  latencyMs: NumericMetricAggregate;
  outcomeCount: number;
  errorMetrics: Record<string, NumericMetricAggregate>;
}

export interface CanaryComparisonReport {
  endpointId: string;
  endpointName: string;
  endpointVersion: string;
  primary: CanaryRoleStats;
  canary: CanaryRoleStats;
  shadowComparison: {
    pairedCount: number;
    outputMatchCount: number;
    outputMatchRate: number | null;
    meanLatencyDeltaMs: number | null;
  };
  deltas: {
    errorRateDelta: number;
    latencyP50DeltaMs: number | null;
    latencyP95Ratio: number | null;
    metricDeltas: Record<string, { primaryMean: number; canaryMean: number; delta: number; relativeDelta: number | null }>;
  };
  verdict: 'healthy' | 'regression' | 'insufficient_data';
  reasons: string[];
}

export const computeExecutionModeSchema = z.enum(['sync', 'async_callback']);
export type ComputeExecutionMode = z.infer<typeof computeExecutionModeSchema>;

export const computeEndpointStatusSchema = z.enum(['active', 'deprecated', 'disabled']);
export type ComputeEndpointStatus = z.infer<typeof computeEndpointStatusSchema>;

export const computeInvocationStatusSchema = z.enum([
  'pending',
  'queued',
  'running',
  'succeeded',
  'failed',
  'unknown',
]);
export type ComputeInvocationStatus = z.infer<typeof computeInvocationStatusSchema>;

const endpointNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$/);
const modelNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/);
const versionSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/);
const sha256HexSchema = z.string().regex(/^[a-fA-F0-9]{64}$/);
const artifactUriSchema = z
  .string()
  .min(1)
  .max(2048)
  .regex(/^[a-zA-Z][a-zA-Z0-9+.-]*:\/\/\S+$/, 'artifactUri must be a valid URI with scheme (e.g. s3://, oci://, https://)');
const secretRefSchema = z.string().regex(/^[A-Za-z0-9_./:@#-]{1,200}$/);
const authHeaderSchema = z.string().regex(/^[A-Za-z0-9-]{1,64}$/);
const safeIdempotencyKeySchema = z
  .string()
  .min(1)
  .max(128)
  .refine(v => !/[\u0000-\u001F\u007F]/.test(v), 'idempotencyKey must not contain control characters');
const apolloDeliveryIdSchema = z
  .string()
  .min(1)
  .max(200)
  .refine(v => !/[\u0000-\u001F\u007F]/.test(v), 'apolloDeliveryId must not contain control characters');
const FORBIDDEN_HEADERS = new Set(['host', 'content-length', 'transfer-encoding', 'connection', 'proxy-authorization']);

export const trainingRunStatusSchema = z.enum(['queued', 'running', 'succeeded', 'failed', 'cancelled']);
export type TrainingRunStatus = z.infer<typeof trainingRunStatusSchema>;

export const modelArtifactKindSchema = z.enum([
  'weights_bundle',
  'container_image',
  'onnx_model',
  'wasm_model',
  'optimizer_package',
  'prompt_model_bundle',
]);
export type ModelArtifactKind = z.infer<typeof modelArtifactKindSchema>;

export const endpointModelBindingStatusSchema = z.enum(['active', 'superseded', 'rolled_back']);
export type EndpointModelBindingStatus = z.infer<typeof endpointModelBindingStatusSchema>;

export const registerComputeEndpointSchema = z.strictObject({
  name: endpointNameSchema,
  version: versionSchema.default('1.0.0'),
  kind: computeEndpointKindSchema,
  executionMode: computeExecutionModeSchema.default('sync'),
  endpointUrl: z.url().max(2048),
  reloadUrl: z.url().max(2048).optional(),
  healthUrl: z.url().max(2048).optional(),
  reloadTimeoutMs: z.number().int().min(500).max(60_000).optional(),
  requireVerifiedReload: z.boolean().default(false),
  secretRef: secretRefSchema.optional(),
  authHeader: authHeaderSchema.default('Authorization'),
  authPrefix: z.string().max(32).default('Bearer '),
  timeoutMs: z.number().int().min(500).max(60_000).default(15_000),
  maxResponseBytes: z.number().int().min(1024).max(10 * 1024 * 1024).default(2 * 1024 * 1024),
  classification: classificationSchema.default(internalClassification),
  inputSchema: z.record(z.string(), z.unknown()).default({ type: 'object' }),
  outputSchema: z.record(z.string(), z.unknown()).default({ type: 'object' }),
  boundFunctions: z.array(z.string().min(1).max(120)).max(64).default([]),
  modelArtifactDigest: sha256HexSchema.optional(),
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
  bundleDigest: sha256HexSchema.optional(),
  apolloDeliveryId: apolloDeliveryIdSchema.optional(),
  verifyReload: z.boolean().optional(),
  reloadIdempotencyKey: safeIdempotencyKeySchema.optional(),
  moduleSpec: computeModuleSpecSchema.optional(),
});

export const probeComputeEndpointSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  endpointName: endpointNameSchema.optional(),
  name: endpointNameSchema.optional(),
  endpointVersion: versionSchema.optional(),
  version: versionSchema.optional(),
  timeoutMs: z.number().int().min(500).max(60_000).optional(),
}).refine(
  v => Boolean(v.endpointId || v.endpointName || v.name),
  { message: 'Probe compute endpoint requires either endpointId or endpointName/name' },
).refine(
  v => !(v.endpointName && v.name && v.endpointName !== v.name),
  { message: 'endpointName and name must match when both are provided' },
).refine(
  v => !(v.endpointVersion && v.version && v.endpointVersion !== v.version),
  { message: 'endpointVersion and version must match when both are provided' },
);

export const listComputeEndpointsSchema = z.strictObject({
  kind: computeEndpointKindSchema.optional(),
  status: computeEndpointStatusSchema.optional(),
  name: endpointNameSchema.optional(),
  limit: z.number().int().min(1).max(200).default(100),
});

export const setComputeEndpointStatusSchema = z.strictObject({
  endpointId: z.uuid(),
  status: computeEndpointStatusSchema,
});

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export const invokeComputeEndpointSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  name: endpointNameSchema.optional(),
  version: versionSchema.optional(),
  functionName: z.string().min(1).max(120).optional(),
  input: z.record(z.string(), z.unknown()),
  idempotencyKey: z.string().min(1).max(128).optional(),
  routingKey: z.string().min(1).max(256).optional(),
}).refine(
  v => Boolean(v.endpointId || v.name),
  { message: 'Invoke compute endpoint requires either endpointId or name' },
);

export interface FunctionComputeInvokeRequest {
  endpointId?: string;
  name?: string;
  version?: string;
  input: Record<string, unknown>;
  idempotencyKey?: string;
}

export interface FunctionComputeBridge {
  invoke(request: FunctionComputeInvokeRequest): Promise<ComputeInvocationRecord>;
  invoke(
    endpointNameOrId: string,
    input: Record<string, unknown>,
    options?: { version?: string; idempotencyKey?: string },
  ): Promise<ComputeInvocationRecord>;
}

export interface ComputeInvokeAuditOptions {
  taskId?: string;
  scenarioId?: string;
  requestId?: string;
  metrics?: FunctionInvocationMetrics;
  recordTrace?: boolean;
}

export const getComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
  includeOutcomes: z.boolean().optional(),
});

export const listComputeInvocationsSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  endpointName: endpointNameSchema.optional(),
  endpointVersion: versionSchema.optional(),
  modelArtifactDigest: sha256HexSchema.optional(),
  status: computeInvocationStatusSchema.optional(),
  sinceCreatedAt: z.iso.datetime({ offset: true }).optional(),
  untilCreatedAt: z.iso.datetime({ offset: true }).optional(),
  cursor: z.string().min(1).max(256).optional(),
  limit: z.number().int().min(1).max(200).default(50),
});

export const registerTrainingRunSchema = z.strictObject({
  modelName: modelNameSchema,
  targetVersion: versionSchema,
  datasetSnapshotDigest: z.string().min(1).max(128).optional(),
  pipelineBuildId: z.uuid().optional(),
  inputSnapshotId: z.uuid().optional(),
  featureSpecDigest: z.string().min(1).max(128).optional(),
  hyperparameters: z.record(z.string(), z.unknown()).default({}),
  metrics: z.record(z.string(), z.unknown()).default({}),
  computeEndpointName: endpointNameSchema.optional(),
  invocationId: z.uuid().optional(),
  status: z.enum(['queued', 'running']).default('queued'),
  startedAt: z.iso.datetime({ offset: true }).optional(),
  classification: classificationSchema.default(internalClassification),
  metadata: z.record(z.string(), z.unknown()).default({}),
});

export const completeTrainingRunSchema = z.strictObject({
  trainingRunId: z.uuid(),
  status: z.enum(['running', 'succeeded', 'failed', 'cancelled']),
  metrics: z.record(z.string(), z.unknown()).optional(),
  error: z.string().min(1).max(2000).optional(),
  computeEndpointName: endpointNameSchema.optional(),
  invocationId: z.uuid().optional(),
  startedAt: z.iso.datetime({ offset: true }).optional(),
  completedAt: z.iso.datetime({ offset: true }).optional(),
  metadata: z.record(z.string(), z.unknown()).optional(),
}).refine(
  v => !(v.status === 'succeeded' && v.error !== undefined),
  { message: 'Succeeded training runs must not include error' },
);

export const getTrainingRunSchema = z.strictObject({
  trainingRunId: z.uuid(),
});

export const listTrainingRunsSchema = z.strictObject({
  modelName: modelNameSchema.optional(),
  targetVersion: versionSchema.optional(),
  status: trainingRunStatusSchema.optional(),
  limit: z.number().int().min(1).max(200).default(100),
});

export const registerModelArtifactSchema = z.strictObject({
  artifactDigest: sha256HexSchema,
  modelName: modelNameSchema,
  modelVersion: versionSchema,
  artifactKind: modelArtifactKindSchema,
  artifactUri: artifactUriSchema,
  trainingRunId: z.uuid().optional(),
  evalSummary: z.record(z.string(), z.unknown()).default({}),
  metadata: z.record(z.string(), z.unknown()).default({}),
  classification: classificationSchema.default(internalClassification),
});

export const getModelArtifactSchema = z.strictObject({
  artifactId: z.uuid().optional(),
  artifactDigest: sha256HexSchema.optional(),
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
}).refine(
  v => Boolean(v.artifactId || v.artifactDigest || (v.modelName && v.modelVersion)),
  { message: 'Get model artifact requires artifactId, artifactDigest, or both modelName and modelVersion' },
);

export const listModelArtifactsSchema = z.strictObject({
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
  artifactKind: modelArtifactKindSchema.optional(),
  artifactDigest: sha256HexSchema.optional(),
  trainingRunId: z.uuid().optional(),
  limit: z.number().int().min(1).max(200).default(100),
});

export const bindEndpointModelSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  endpointName: endpointNameSchema.optional(),
  endpointVersion: versionSchema.optional(),
  artifactId: z.uuid().optional(),
  artifactDigest: sha256HexSchema.optional(),
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
  bundleDigest: sha256HexSchema.optional(),
  apolloDeliveryId: apolloDeliveryIdSchema.optional(),
  verifyReload: z.boolean().optional(),
  reloadIdempotencyKey: safeIdempotencyKeySchema.optional(),
  transition: z.enum(['bind', 'promote', 'rollback']).default('bind'),
  reason: z.string().min(1).max(1000).optional(),
}).refine(
  v => Boolean(v.endpointId || v.endpointName),
  { message: 'Bind endpoint model requires either endpointId or endpointName' },
).refine(
  v => Boolean(v.artifactId || v.artifactDigest || (v.modelName && v.modelVersion)),
  { message: 'Bind endpoint model requires artifactId, artifactDigest, or both modelName and modelVersion' },
);

export const rollbackEndpointModelSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  endpointName: endpointNameSchema.optional(),
  endpointVersion: versionSchema.optional(),
  targetArtifactDigest: sha256HexSchema.optional(),
  artifactDigest: sha256HexSchema.optional(),
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
  bundleDigest: sha256HexSchema.optional(),
  apolloDeliveryId: apolloDeliveryIdSchema.optional(),
  verifyReload: z.boolean().optional(),
  reloadIdempotencyKey: safeIdempotencyKeySchema.optional(),
  reason: z.string().min(1).max(1000).optional(),
}).refine(
  v => Boolean(v.endpointId || v.endpointName),
  { message: 'Rollback endpoint model requires either endpointId or endpointName' },
);

export const listEndpointModelBindingsSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  endpointName: endpointNameSchema.optional(),
  endpointVersion: versionSchema.optional(),
  artifactDigest: sha256HexSchema.optional(),
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
  bindingStatus: endpointModelBindingStatusSchema.optional(),
  bundleDigest: sha256HexSchema.optional(),
  limit: z.number().int().min(1).max(200).default(100),
});

export const recordComputeOutcomeSchema = z.strictObject({
  invocationId: z.uuid(),
  actualValue: z.unknown().optional(),
  outcomeLabel: z.string().min(1).max(200).optional(),
  errorMetrics: z.record(z.string(), z.unknown()).default({}),
  observedAt: z.iso.datetime({ offset: true }).optional(),
  linkedObjectType: z.string().min(1).max(120).optional(),
  linkedObjectId: z.string().min(1).max(256).optional(),
  decisionId: z.string().min(1).max(256).optional(),
  metadata: z.record(z.string(), z.unknown()).default({}),
  idempotencyKey: safeIdempotencyKeySchema.optional(),
}).refine(
  v => v.actualValue !== undefined || v.outcomeLabel !== undefined || Object.keys(v.errorMetrics).length > 0,
  { message: 'Outcome requires at least one of actualValue, outcomeLabel, or errorMetrics' },
).refine(
  v => Boolean(v.linkedObjectType) === Boolean(v.linkedObjectId),
  { message: 'linkedObjectType and linkedObjectId must be provided together' },
);

export const listComputeOutcomesSchema = z.strictObject({
  invocationId: z.uuid().optional(),
  endpointId: z.uuid().optional(),
  endpointName: endpointNameSchema.optional(),
  modelArtifactDigest: sha256HexSchema.optional(),
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
  outcomeLabel: z.string().min(1).max(200).optional(),
  linkedObjectType: z.string().min(1).max(120).optional(),
  linkedObjectId: z.string().min(1).max(256).optional(),
  decisionId: z.string().min(1).max(256).optional(),
  sinceObservedAt: z.iso.datetime({ offset: true }).optional(),
  untilObservedAt: z.iso.datetime({ offset: true }).optional(),
  beforeObservedAt: z.iso.datetime({ offset: true }).optional(),
  cursor: z.string().min(1).max(256).optional(),
  limit: z.number().int().min(1).max(500).default(100),
});

export const summarizeComputeOutcomesSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  endpointName: endpointNameSchema.optional(),
  endpointVersion: versionSchema.optional(),
  modelArtifactDigest: sha256HexSchema.optional(),
  modelName: modelNameSchema.optional(),
  modelVersion: versionSchema.optional(),
  sinceObservedAt: z.iso.datetime({ offset: true }).optional(),
  untilObservedAt: z.iso.datetime({ offset: true }).optional(),
  baselineModelArtifactDigest: sha256HexSchema.optional(),
}).refine(
  v => Boolean(v.endpointId || v.endpointName),
  { message: 'Summarize compute outcomes requires either endpointId or endpointName' },
);

export const completeComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
  status: z.enum(['succeeded', 'failed']),
  result: z.unknown().optional(),
  error: z.string().min(1).max(2000).optional(),
  callbackId: z.string().min(1).max(128).optional(),
  externalJobId: z.string().min(1).max(256).optional(),
}).refine(
  v => (v.status === 'failed' ? Boolean(v.error) : v.error === undefined),
  { message: 'Failed completions require an error message; succeeded completions must not include error' },
);

export const reconcileComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
  status: z.enum(['queued', 'running', 'succeeded', 'failed']),
  result: z.unknown().optional(),
  error: z.string().min(1).max(2000).optional(),
  callbackId: z.string().min(1).max(128).optional(),
  externalJobId: z.string().min(1).max(256).optional(),
}).refine(
  v => (v.status === 'failed' ? Boolean(v.error) : (v.status === 'succeeded' ? v.error === undefined : true)),
  { message: 'Failed reconciliations require an error message; succeeded reconciliations must not include error' },
);

export interface EndpointReloadReceipt {
  reloadUrl: string;
  reloadStatusCode: number;
  reloadDurationMs: number;
  reloadIdempotencyKey: string;
  reloadReportedDigest: string | null;
  healthUrl: string | null;
  healthChecked: boolean;
  healthStatusCode: number | null;
  healthDurationMs: number | null;
  healthReportedDigest: string | null;
  verifiedDigest: string;
  verifiedAt: string;
}

export interface CompensatingReloadOutcome {
  status:
    | 'succeeded'
    | 'failed'
    | 'already_converged'
    | 'skipped_active_lease'
    | 'skipped_no_active_binding'
    | 'skipped_no_reload_url'
    | 'skipped_endpoint_missing';
  targetArtifactDigest: string | null;
  receipt: EndpointReloadReceipt | null;
  error: string | null;
}

export interface ComputeEndpointProbeResult {
  endpointId: string;
  endpointRid: string;
  endpointName: string;
  endpointVersion: string;
  healthUrl: string;
  reachable: boolean;
  healthy: boolean;
  statusCode: number | null;
  durationMs: number;
  probedAt: string;
  expectedArtifactDigest: string | null;
  reportedArtifactDigest: string | null;
  headerArtifactDigest: string | null;
  bodyArtifactDigest: string | null;
  digestParity: 'matched' | 'mismatch' | 'unreported' | 'unbound';
  digestMatched: boolean | null;
  activeBindingId: string | null;
  responseBody: Record<string, unknown> | null;
  error: string | null;
}

export interface NumericMetricAggregate {
  count: number;
  mean: number | null;
  min: number | null;
  max: number | null;
  p50: number | null;
  p95: number | null;
}

export interface MetricDriftDelta {
  metric: string;
  observedMean: number;
  baselineValue: number;
  delta: number;
  relativeDelta: number | null;
  baselineSource: 'baseline_outcomes' | 'baseline_eval_summary' | 'artifact_eval_summary';
}

export interface ComputeOutcomeBaselineComparison {
  source: 'baseline_artifact' | 'target_artifact_eval_summary' | 'none';
  baselineArtifactDigest: string | null;
  baselineModelName: string | null;
  baselineModelVersion: string | null;
  baselineEvalSummary: Record<string, unknown> | null;
  baselineOutcomeCount: number;
  baselineMetrics: Record<string, NumericMetricAggregate>;
  deltas: Record<string, MetricDriftDelta>;
}

export interface ComputeOutcomeDriftSummary {
  owner: string;
  ontology: string;
  endpoint: {
    id: string;
    rid: string;
    name: string;
    version: string;
  };
  modelArtifactDigest: string | null;
  modelName: string | null;
  modelVersion: string | null;
  targetModelArtifact: {
    artifactDigest: string;
    modelName: string;
    modelVersion: string;
    evalSummary: Record<string, unknown>;
  } | null;
  window: {
    sinceObservedAt: string | null;
    untilObservedAt: string | null;
  };
  invocations: {
    total: number;
    pending: number;
    queued: number;
    running: number;
    succeeded: number;
    failed: number;
    unknown: number;
    errorRate: number;
    durationMs: NumericMetricAggregate;
    truncated: boolean;
  };
  outcomes: {
    outcomeCount: number;
    labeledOutcomeCount: number;
    distinctInvocationCount: number;
    labelCoverage: number;
    outcomeLabelCoverage: number;
    invocationOutcomeCoverage: number;
    outcomeLabelHistogram: Record<string, number>;
    truncated: boolean;
  };
  errorMetrics: Record<string, NumericMetricAggregate>;
  baselineComparison: ComputeOutcomeBaselineComparison;
}

export interface ComputeOutcomesPage {
  items: PredictionOutcomeRecord[];
  cursor?: string;
}

export interface ComputeInvocationsPage {
  items: ComputeInvocationRecord[];
  cursor?: string;
}

export interface ActiveEndpointModelBindingSummary {
  bindingId: string;
  modelArtifactId: string;
  artifactDigest: string;
  modelName: string;
  modelVersion: string;
  bundleDigest: string | null;
  apolloDeliveryId: string | null;
  boundBy: string;
  boundAt: string;
}

export interface ComputeEndpointRecord {
  id: string;
  rid: string;
  owner: string;
  ontology: string;
  name: string;
  version: string;
  kind: ComputeEndpointKind;
  executionMode: ComputeExecutionMode;
  endpointUrl: string;
  reloadUrl: string | null;
  healthUrl: string | null;
  reloadTimeoutMs: number | null;
  requireVerifiedReload: boolean;
  secretRef: string | null;
  authHeader: string;
  authPrefix: string;
  timeoutMs: number;
  maxResponseBytes: number;
  classification: Classification;
  inputSchema: Record<string, unknown>;
  outputSchema: Record<string, unknown>;
  boundFunctions: string[];
  configDigest: string;
  status: ComputeEndpointStatus;
  activeModelBinding: ActiveEndpointModelBindingSummary | null;
  moduleSpec?: ComputeModuleSpec | null;
  trafficSplit?: EndpointTrafficSplitConfig | null;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface TrainingRunRecord {
  id: string;
  rid: string;
  owner: string;
  ontology: string;
  modelName: string;
  targetVersion: string;
  datasetSnapshotDigest: string | null;
  pipelineBuildId: string | null;
  inputSnapshotId: string | null;
  featureSpecDigest: string | null;
  hyperparameters: Record<string, unknown>;
  metrics: Record<string, unknown>;
  computeEndpointName: string | null;
  invocationId: string | null;
  classification: Classification;
  status: TrainingRunStatus;
  error: string | null;
  metadata: Record<string, unknown>;
  createdBy: string;
  createdAt: string;
  startedAt: string | null;
  completedAt: string | null;
}

export interface ModelArtifactRecord {
  id: string;
  rid: string;
  owner: string;
  ontology: string;
  artifactDigest: string;
  modelName: string;
  modelVersion: string;
  artifactKind: ModelArtifactKind;
  artifactUri: string;
  trainingRunId: string | null;
  evalSummary: Record<string, unknown>;
  metadata: Record<string, unknown>;
  classification: Classification;
  createdBy: string;
  createdAt: string;
  duplicate?: boolean;
}

export interface EndpointModelBindingRecord {
  id: string;
  sequence: number;
  owner: string;
  ontology: string;
  endpointId: string;
  endpointRid: string;
  endpointName: string;
  endpointVersion: string;
  modelArtifactId: string;
  modelArtifactRid: string;
  artifactDigest: string;
  modelName: string;
  modelVersion: string;
  bindingStatus: EndpointModelBindingStatus;
  previousBindingId: string | null;
  bundleDigest: string | null;
  apolloDeliveryId: string | null;
  reloadReceipt: EndpointReloadReceipt | null;
  reason: string | null;
  boundBy: string;
  boundAt: string;
  deactivatedBy: string | null;
  deactivatedAt: string | null;
}

export interface EndpointModelBindingTransitionResult {
  binding: EndpointModelBindingRecord;
  previousBinding: EndpointModelBindingRecord | null;
  unchanged: boolean;
}

export interface PredictionOutcomeRecord {
  id: string;
  owner: string;
  ontology: string;
  invocationId: string;
  endpointId: string;
  endpointRid: string;
  endpointName: string;
  endpointVersion: string;
  modelArtifactDigest: string | null;
  modelName: string | null;
  modelVersion: string | null;
  inputDigest: string;
  outputDigest: string | null;
  predictedResult: unknown;
  actualValue: unknown;
  outcomeLabel: string | null;
  errorMetrics: Record<string, unknown>;
  observedAt: string;
  linkedObjectType: string | null;
  linkedObjectId: string | null;
  decisionId: string | null;
  metadata: Record<string, unknown>;
  classification: Classification;
  idempotencyKey: string | null;
  recordedBy: string;
  recordedAt: string;
  duplicate?: boolean;
}

export interface ComputeInvocationRecord {
  id: string;
  invocationId: string;
  owner: string;
  ontology: string;
  endpointId: string;
  endpointRid: string;
  functionName: string | null;
  externalJobId: string | null;
  status: ComputeInvocationStatus;
  classification: Classification;
  inputDigest: string;
  outputDigest: string | null;
  endpointConfigDigest: string | null;
  idempotencyKey: string | null;
  modelArtifactDigest: string | null;
  modelName: string | null;
  modelVersion: string | null;
  modelBindingId: string | null;
  servedModelArtifactDigest?: string | null;
  servedDigestMismatch?: boolean;
  trafficRole?: TrafficSplitRole | null;
  budgetReservationId?: string | null;
  ledgerEntryId?: string | null;
  durationMs: number;
  result: unknown;
  error: string | null;
  actor: string;
  createdAt: string;
  completedAt: string | null;
  outcomes?: PredictionOutcomeRecord[];
}

export type InvokeComputeResult = ComputeInvocationRecord;

export interface ComputeRegistryOptions {
  secrets?: DataConnectionSecretResolver;
  allowLocalHttp?: boolean;
  dnsLookup?: DataConnectionDnsLookup;
  outcomeSqlitePath?: string;
  outcomeStore?: SqliteMlOutcomeStore;
  modelEgress?: ModelEgressGateway;
  resilience?: ProviderResilience;
  moduleRunner?: ComputeModuleRunner;
}

const VALID_JSON_SCHEMA_TYPES = new Set([
  'object',
  'array',
  'string',
  'number',
  'integer',
  'boolean',
  'null',
]);

function assertValidSchemaDefinition(schema: unknown, path = '$', depth = 0): void {
  if (depth > 32) {
    throw new InvalidInput(`Compute schema exceeds maximum nesting depth at ${path}`);
  }
  if (typeof schema === 'boolean') return;
  if (!schema || typeof schema !== 'object' || Array.isArray(schema)) {
    throw new InvalidInput(`Compute schema at ${path} must be a JSON Schema object or boolean`);
  }
  const obj = schema as Record<string, unknown>;
  if (obj.type !== undefined) {
    const types = Array.isArray(obj.type) ? obj.type : [obj.type];
    if (types.length === 0 || types.some(t => typeof t !== 'string' || !VALID_JSON_SCHEMA_TYPES.has(t))) {
      throw new InvalidInput(`Invalid JSON Schema "type" at ${path}`);
    }
  }
  if (obj.pattern !== undefined) {
    if (typeof obj.pattern !== 'string') {
      throw new InvalidInput(`JSON Schema "pattern" at ${path} must be a string`);
    }
    try {
      new RegExp(obj.pattern, 'u');
    } catch {
      try {
        new RegExp(obj.pattern);
      } catch {
        throw new InvalidInput(`Invalid JSON Schema regex pattern at ${path}`);
      }
    }
  }
  if (obj.required !== undefined) {
    if (!Array.isArray(obj.required) || obj.required.some(k => typeof k !== 'string')) {
      throw new InvalidInput(`JSON Schema "required" at ${path} must be an array of strings`);
    }
  }
  if (obj.properties !== undefined) {
    if (!obj.properties || typeof obj.properties !== 'object' || Array.isArray(obj.properties)) {
      throw new InvalidInput(`JSON Schema "properties" at ${path} must be an object`);
    }
    for (const [key, propSchema] of Object.entries(obj.properties as Record<string, unknown>)) {
      assertValidSchemaDefinition(propSchema, `${path}.properties.${key}`, depth + 1);
    }
  }
  if (obj.additionalProperties !== undefined && typeof obj.additionalProperties !== 'boolean') {
    assertValidSchemaDefinition(obj.additionalProperties, `${path}.additionalProperties`, depth + 1);
  }
  if (obj.items !== undefined) {
    if (Array.isArray(obj.items)) {
      obj.items.forEach((item, idx) => assertValidSchemaDefinition(item, `${path}.items[${idx}]`, depth + 1));
    } else {
      assertValidSchemaDefinition(obj.items, `${path}.items`, depth + 1);
    }
  }
  for (const combinator of ['anyOf', 'oneOf', 'allOf'] as const) {
    const branchList = obj[combinator];
    if (branchList !== undefined) {
      if (!Array.isArray(branchList) || branchList.length === 0) {
        throw new InvalidInput(`JSON Schema "${combinator}" at ${path} must be a non-empty array`);
      }
      branchList.forEach((branch, idx) => assertValidSchemaDefinition(branch, `${path}.${combinator}[${idx}]`, depth + 1));
    }
  }
}

function matchesJsonType(expectedType: string, value: unknown): boolean {
  switch (expectedType) {
    case 'null':
      return value === null;
    case 'boolean':
      return typeof value === 'boolean';
    case 'string':
      return typeof value === 'string';
    case 'number':
      return typeof value === 'number' && Number.isFinite(value);
    case 'integer':
      return typeof value === 'number' && Number.isInteger(value);
    case 'array':
      return Array.isArray(value);
    case 'object':
      return typeof value === 'object' && value !== null && !Array.isArray(value);
    default:
      return false;
  }
}

export function validateComputeJsonSchema(
  schema: unknown,
  value: unknown,
  label: 'input' | 'output' = 'input',
  path = '$',
  depth = 0,
): void {
  if (depth > 64) {
    throw new InvalidInput(`Compute ${label} exceeded maximum validation depth at ${path}`);
  }
  if (schema === true) return;
  if (schema === false) {
    throw new InvalidInput(`Compute ${label} rejected by schema=false at ${path}`);
  }
  if (!schema || typeof schema !== 'object' || Array.isArray(schema)) {
    return;
  }
  const s = schema as Record<string, unknown>;

  if (s.type !== undefined) {
    const allowedTypes = Array.isArray(s.type) ? s.type.map(String) : [String(s.type)];
    if (!allowedTypes.some(t => matchesJsonType(t, value))) {
      const actual = value === null ? 'null' : (Array.isArray(value) ? 'array' : typeof value);
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: expected ${allowedTypes.join('|')}, got ${actual}`,
      );
    }
  }

  if (Object.hasOwn(s, 'const')) {
    if (digest(value) !== digest(s.const)) {
      throw new InvalidInput(`Compute ${label} validation failed at ${path}: value does not match const`);
    }
  }

  if (Array.isArray(s.enum)) {
    const valDigest = digest(value);
    if (!s.enum.some(candidate => digest(candidate) === valDigest)) {
      throw new InvalidInput(`Compute ${label} validation failed at ${path}: value is not in enum`);
    }
  }

  if (typeof value === 'string') {
    const charLen = Array.from(value).length;
    if (typeof s.minLength === 'number' && charLen < s.minLength) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: string length ${charLen} is less than minLength ${s.minLength}`,
      );
    }
    if (typeof s.maxLength === 'number' && charLen > s.maxLength) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: string length ${charLen} exceeds maxLength ${s.maxLength}`,
      );
    }
    if (typeof s.pattern === 'string') {
      let regex: RegExp;
      try {
        regex = new RegExp(s.pattern, 'u');
      } catch {
        regex = new RegExp(s.pattern);
      }
      if (!regex.test(value)) {
        throw new InvalidInput(
          `Compute ${label} validation failed at ${path}: string does not match pattern "${s.pattern}"`,
        );
      }
    }
  }

  if (typeof value === 'number' && Number.isFinite(value)) {
    if (typeof s.minimum === 'number' && value < s.minimum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} is less than minimum ${s.minimum}`,
      );
    }
    if (typeof s.maximum === 'number' && value > s.maximum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} exceeds maximum ${s.maximum}`,
      );
    }
    if (typeof s.exclusiveMinimum === 'number' && value <= s.exclusiveMinimum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} must be > ${s.exclusiveMinimum}`,
      );
    }
    if (typeof s.exclusiveMaximum === 'number' && value >= s.exclusiveMaximum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} must be < ${s.exclusiveMaximum}`,
      );
    }
  }

  if (Array.isArray(value)) {
    if (typeof s.minItems === 'number' && value.length < s.minItems) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: array length ${value.length} is less than minItems ${s.minItems}`,
      );
    }
    if (typeof s.maxItems === 'number' && value.length > s.maxItems) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: array length ${value.length} exceeds maxItems ${s.maxItems}`,
      );
    }
    if (Array.isArray(s.items)) {
      for (let i = 0; i < Math.min(value.length, s.items.length); i++) {
        validateComputeJsonSchema(s.items[i], value[i], label, `${path}[${i}]`, depth + 1);
      }
    } else if (s.items !== undefined) {
      for (let i = 0; i < value.length; i++) {
        validateComputeJsonSchema(s.items, value[i], label, `${path}[${i}]`, depth + 1);
      }
    }
  }

  if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
    const rec = value as Record<string, unknown>;
    if (Array.isArray(s.required)) {
      for (const reqKey of s.required) {
        if (typeof reqKey === 'string' && (!Object.hasOwn(rec, reqKey) || rec[reqKey] === undefined)) {
          throw new InvalidInput(
            `Compute ${label} validation failed at ${path}: missing required property "${reqKey}"`,
          );
        }
      }
    }
    const props = (s.properties && typeof s.properties === 'object' && !Array.isArray(s.properties))
      ? (s.properties as Record<string, unknown>)
      : undefined;
    for (const [key, propVal] of Object.entries(rec)) {
      if (propVal === undefined) continue;
      if (props && Object.hasOwn(props, key)) {
        validateComputeJsonSchema(props[key], propVal, label, `${path}.${key}`, depth + 1);
      } else if (s.additionalProperties === false) {
        throw new InvalidInput(
          `Compute ${label} validation failed at ${path}: unexpected additional property "${key}"`,
        );
      } else if (s.additionalProperties && typeof s.additionalProperties === 'object') {
        validateComputeJsonSchema(s.additionalProperties, propVal, label, `${path}.${key}`, depth + 1);
      }
    }
  }

  if (Array.isArray(s.allOf)) {
    for (const sub of s.allOf) {
      validateComputeJsonSchema(sub, value, label, path, depth + 1);
    }
  }

  if (Array.isArray(s.anyOf)) {
    let matched = false;
    for (const sub of s.anyOf) {
      try {
        validateComputeJsonSchema(sub, value, label, path, depth + 1);
        matched = true;
        break;
      } catch {
        // Try next branch
      }
    }
    if (!matched) {
      throw new InvalidInput(`Compute ${label} validation failed at ${path}: value did not match anyOf schemas`);
    }
  }

  if (Array.isArray(s.oneOf)) {
    let matches = 0;
    for (const sub of s.oneOf) {
      try {
        validateComputeJsonSchema(sub, value, label, path, depth + 1);
        matches += 1;
      } catch {
        // Not matching this branch
      }
    }
    if (matches !== 1) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: expected value to match exactly 1 oneOf schema, matched ${matches}`,
      );
    }
  }
}

export function mlModelLifecycleTablesDdl(s: string): string {
  return `
    CREATE TABLE IF NOT EXISTS ${s}.ml_training_runs (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      model_name text NOT NULL,
      target_version text NOT NULL,
      dataset_snapshot_digest text,
      pipeline_build_id uuid,
      input_snapshot_id uuid,
      feature_spec_digest text,
      hyperparameters jsonb NOT NULL DEFAULT '{}'::jsonb,
      metrics jsonb NOT NULL DEFAULT '{}'::jsonb,
      compute_endpoint_name text,
      compute_invocation_id uuid,
      classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
      status text NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')) DEFAULT 'queued',
      error text,
      metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      started_at timestamptz,
      completed_at timestamptz
    );
    CREATE INDEX IF NOT EXISTS ml_training_runs_lookup
      ON ${s}.ml_training_runs (owner, ontology, model_name, created_at DESC);
    CREATE INDEX IF NOT EXISTS ml_training_runs_status_idx
      ON ${s}.ml_training_runs (owner, ontology, status, created_at DESC);

    CREATE TABLE IF NOT EXISTS ${s}.ml_model_artifacts (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      artifact_digest text NOT NULL CHECK (artifact_digest ~ '^[a-f0-9]{64}$'),
      model_name text NOT NULL,
      model_version text NOT NULL,
      artifact_kind text NOT NULL CHECK (artifact_kind IN (
        'weights_bundle',
        'container_image',
        'onnx_model',
        'wasm_model',
        'optimizer_package',
        'prompt_model_bundle'
      )),
      artifact_uri text NOT NULL,
      training_run_id uuid REFERENCES ${s}.ml_training_runs(id),
      eval_summary jsonb NOT NULL DEFAULT '{}'::jsonb,
      metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
      classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
      payload_digest text NOT NULL,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, model_name, model_version)
    );
    CREATE INDEX IF NOT EXISTS ml_model_artifacts_digest_idx
      ON ${s}.ml_model_artifacts (owner, ontology, artifact_digest);
    CREATE INDEX IF NOT EXISTS ml_model_artifacts_training_run_idx
      ON ${s}.ml_model_artifacts (owner, ontology, training_run_id)
      WHERE training_run_id IS NOT NULL;
    CREATE OR REPLACE FUNCTION ${s}.reject_ml_model_artifact_mutation() RETURNS trigger LANGUAGE plpgsql AS $ml_immut$
    BEGIN
      RAISE EXCEPTION 'ml_model_artifacts records are immutable and cannot be updated or deleted';
    END $ml_immut$;
    CREATE OR REPLACE TRIGGER ml_model_artifacts_immutable
      BEFORE UPDATE OR DELETE OR TRUNCATE ON ${s}.ml_model_artifacts
      FOR EACH STATEMENT EXECUTE FUNCTION ${s}.reject_ml_model_artifact_mutation();

    CREATE TABLE IF NOT EXISTS ${s}.ml_endpoint_model_bindings (
      id uuid PRIMARY KEY,
      sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
      owner text NOT NULL,
      ontology text NOT NULL,
      endpoint_id uuid NOT NULL REFERENCES ${s}.compute_endpoints(id) ON DELETE CASCADE,
      endpoint_name text NOT NULL,
      endpoint_version text NOT NULL,
      model_artifact_id uuid NOT NULL REFERENCES ${s}.ml_model_artifacts(id),
      artifact_digest text NOT NULL CHECK (artifact_digest ~ '^[a-f0-9]{64}$'),
      model_name text NOT NULL,
      model_version text NOT NULL,
      binding_status text NOT NULL CHECK (binding_status IN ('active', 'superseded', 'rolled_back')) DEFAULT 'active',
      previous_binding_id uuid REFERENCES ${s}.ml_endpoint_model_bindings(id),
      bundle_digest text REFERENCES ${s}.candidate_bundles(bundle_digest),
      apollo_delivery_id text,
      reload_receipt jsonb,
      reason text,
      bound_by text NOT NULL,
      bound_at timestamptz NOT NULL DEFAULT now(),
      deactivated_by text,
      deactivated_at timestamptz
    );
    ALTER TABLE ${s}.ml_endpoint_model_bindings
      ADD COLUMN IF NOT EXISTS apollo_delivery_id text;
    ALTER TABLE ${s}.ml_endpoint_model_bindings
      ADD COLUMN IF NOT EXISTS reload_receipt jsonb;
    CREATE UNIQUE INDEX IF NOT EXISTS ml_endpoint_model_bindings_active_idx
      ON ${s}.ml_endpoint_model_bindings (owner, ontology, endpoint_id)
      WHERE binding_status = 'active';
    CREATE INDEX IF NOT EXISTS ml_endpoint_model_bindings_history_idx
      ON ${s}.ml_endpoint_model_bindings (owner, ontology, endpoint_id, sequence DESC);
    CREATE INDEX IF NOT EXISTS ml_endpoint_model_bindings_artifact_idx
      ON ${s}.ml_endpoint_model_bindings (owner, ontology, artifact_digest, sequence DESC);

    CREATE TABLE IF NOT EXISTS ${s}.ml_prediction_outcomes (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      invocation_id uuid NOT NULL REFERENCES ${s}.compute_invocations(id) ON DELETE CASCADE,
      endpoint_id uuid NOT NULL REFERENCES ${s}.compute_endpoints(id) ON DELETE CASCADE,
      endpoint_name text NOT NULL,
      endpoint_version text NOT NULL,
      model_artifact_digest text,
      model_name text,
      model_version text,
      input_digest text NOT NULL,
      output_digest text,
      predicted_result jsonb,
      actual_value jsonb,
      outcome_label text,
      error_metrics jsonb NOT NULL DEFAULT '{}'::jsonb,
      observed_at timestamptz NOT NULL DEFAULT now(),
      linked_object_type text,
      linked_object_id text,
      decision_id text,
      metadata jsonb NOT NULL DEFAULT '{}'::jsonb,
      classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
      idempotency_key text,
      recorded_by text NOT NULL,
      recorded_at timestamptz NOT NULL DEFAULT now()
    );
    ALTER TABLE ${s}.ml_prediction_outcomes
      ADD COLUMN IF NOT EXISTS idempotency_key text;
    CREATE INDEX IF NOT EXISTS ml_prediction_outcomes_invocation_idx
      ON ${s}.ml_prediction_outcomes (owner, ontology, invocation_id, observed_at DESC);
    CREATE UNIQUE INDEX IF NOT EXISTS ml_prediction_outcomes_idempotency_idx
      ON ${s}.ml_prediction_outcomes (owner, ontology, invocation_id, idempotency_key)
      WHERE idempotency_key IS NOT NULL;
    CREATE INDEX IF NOT EXISTS ml_prediction_outcomes_model_idx
      ON ${s}.ml_prediction_outcomes (owner, ontology, model_artifact_digest, observed_at DESC)
      WHERE model_artifact_digest IS NOT NULL;
    CREATE INDEX IF NOT EXISTS ml_prediction_outcomes_object_idx
      ON ${s}.ml_prediction_outcomes (owner, ontology, linked_object_type, linked_object_id)
      WHERE linked_object_type IS NOT NULL AND linked_object_id IS NOT NULL;
  `;
}

export async function initializeComputeRegistry(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.compute_endpoints (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      name text NOT NULL,
      version text NOT NULL,
      kind text NOT NULL CHECK (kind IN ('ml_model', 'llm_model', 'optimizer', 'gpu_compute', 'vector_service', 'compute_module')),
      execution_mode text NOT NULL CHECK (execution_mode IN ('sync', 'async_callback')),
      endpoint_url text NOT NULL,
      reload_url text,
      health_url text,
      reload_timeout_ms integer,
      require_verified_reload boolean NOT NULL DEFAULT false,
      active_reload_lease_id uuid,
      active_reload_lease_expires_at timestamptz,
      secret_ref text,
      auth_header text NOT NULL DEFAULT 'Authorization',
      auth_prefix text NOT NULL DEFAULT 'Bearer ',
      timeout_ms integer NOT NULL DEFAULT 15000,
      max_response_bytes integer NOT NULL DEFAULT 2097152,
      classification jsonb NOT NULL,
      input_schema jsonb NOT NULL DEFAULT '{"type":"object"}'::jsonb,
      output_schema jsonb NOT NULL DEFAULT '{"type":"object"}'::jsonb,
      bound_functions jsonb NOT NULL DEFAULT '[]'::jsonb,
      module_spec jsonb,
      traffic_split jsonb,
      config_digest text NOT NULL,
      status text NOT NULL CHECK (status IN ('active', 'deprecated', 'disabled')) DEFAULT 'active',
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, name, version)
    );
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS reload_url text;
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS health_url text;
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS reload_timeout_ms integer;
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS require_verified_reload boolean NOT NULL DEFAULT false;
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS active_reload_lease_id uuid;
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS active_reload_lease_expires_at timestamptz;
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS module_spec jsonb;
    ALTER TABLE ${s}.compute_endpoints
      ADD COLUMN IF NOT EXISTS traffic_split jsonb;
    DO $ce_kind$
    DECLARE
      rec record;
      has_valid boolean := false;
    BEGIN
      FOR rec IN
        SELECT c.conname, pg_get_constraintdef(c.oid) AS def
        FROM pg_constraint c
        WHERE c.conrelid = to_regclass('${s}.compute_endpoints')
          AND c.contype = 'c'
          AND pg_get_constraintdef(c.oid) LIKE '%kind%'
      LOOP
        IF rec.def LIKE '%compute_module%' THEN
          has_valid := true;
        ELSE
          EXECUTE format('ALTER TABLE ${s}.compute_endpoints DROP CONSTRAINT IF EXISTS %I', rec.conname);
        END IF;
      END LOOP;
      IF NOT has_valid THEN
        ALTER TABLE ${s}.compute_endpoints
          ADD CONSTRAINT compute_endpoints_kind_check
          CHECK (kind IN ('ml_model', 'llm_model', 'optimizer', 'gpu_compute', 'vector_service', 'compute_module')) NOT VALID;
        ALTER TABLE ${s}.compute_endpoints
          VALIDATE CONSTRAINT compute_endpoints_kind_check;
      END IF;
    END $ce_kind$;
    CREATE INDEX IF NOT EXISTS compute_endpoints_lookup
      ON ${s}.compute_endpoints (owner, ontology, kind, status);

    CREATE TABLE IF NOT EXISTS ${s}.compute_invocations (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      endpoint_id uuid NOT NULL REFERENCES ${s}.compute_endpoints(id) ON DELETE CASCADE,
      endpoint_rid text NOT NULL,
      function_name text,
      external_job_id text,
      status text NOT NULL CHECK (status IN ('pending', 'queued', 'running', 'succeeded', 'failed', 'unknown')),
      classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
      input_digest text NOT NULL,
      output_digest text,
      output_schema jsonb,
      endpoint_config_digest text,
      idempotency_key text,
      model_artifact_digest text,
      model_name text,
      model_version text,
      model_binding_id uuid,
      traffic_role text,
      budget_reservation_id text,
      ledger_entry_id text,
      request_payload jsonb,
      duration_ms integer NOT NULL DEFAULT 0,
      result jsonb,
      error text,
      actor text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      reconciled_at timestamptz,
      completed_at timestamptz
    );
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS output_schema jsonb;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS endpoint_config_digest text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS idempotency_key text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS model_artifact_digest text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS model_name text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS model_version text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS model_binding_id uuid;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS traffic_role text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS budget_reservation_id text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS ledger_entry_id text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS request_payload jsonb;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS reconciled_at timestamptz;

    DO $ci_status$
    DECLARE
      rec record;
      has_valid boolean := false;
    BEGIN
      FOR rec IN
        SELECT c.conname, pg_get_constraintdef(c.oid) AS def
        FROM pg_constraint c
        WHERE c.conrelid = to_regclass('${s}.compute_invocations')
          AND c.contype = 'c'
          AND pg_get_constraintdef(c.oid) LIKE '%status%'
      LOOP
        IF rec.def LIKE '%pending%' AND rec.def LIKE '%unknown%' THEN
          has_valid := true;
        ELSE
          EXECUTE format('ALTER TABLE ${s}.compute_invocations DROP CONSTRAINT IF EXISTS %I', rec.conname);
        END IF;
      END LOOP;
      IF NOT has_valid THEN
        ALTER TABLE ${s}.compute_invocations
          ADD CONSTRAINT compute_invocations_status_check
          CHECK (status IN ('pending', 'queued', 'running', 'succeeded', 'failed', 'unknown')) NOT VALID;
        ALTER TABLE ${s}.compute_invocations
          VALIDATE CONSTRAINT compute_invocations_status_check;
      END IF;
    END $ci_status$;

    CREATE INDEX IF NOT EXISTS compute_invocations_lookup
      ON ${s}.compute_invocations (owner, ontology, endpoint_id, created_at DESC);
    CREATE UNIQUE INDEX IF NOT EXISTS compute_invocations_idempotency_key_idx
      ON ${s}.compute_invocations (owner, ontology, endpoint_id, idempotency_key)
      WHERE idempotency_key IS NOT NULL;
    CREATE INDEX IF NOT EXISTS compute_invocations_model_artifact_idx
      ON ${s}.compute_invocations (owner, ontology, model_artifact_digest, created_at DESC)
      WHERE model_artifact_digest IS NOT NULL;

    CREATE TABLE IF NOT EXISTS ${s}.compute_callback_receipts (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      invocation_id uuid NOT NULL REFERENCES ${s}.compute_invocations(id) ON DELETE CASCADE,
      callback_key text NOT NULL,
      payload_digest text NOT NULL,
      status text NOT NULL CHECK (status IN ('succeeded', 'failed')),
      received_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, invocation_id, callback_key)
    );

    ${mlModelLifecycleTablesDdl(s)}
  `);
}

function mapEndpointRow(
  row: Record<string, unknown>,
  activeModelBindingOverride?: ActiveEndpointModelBindingSummary | null,
): ComputeEndpointRecord {
  const id = String(row.id);
  const activeModelBinding: ActiveEndpointModelBindingSummary | null =
    activeModelBindingOverride !== undefined
      ? activeModelBindingOverride
      : (row.active_binding_id
        ? {
            bindingId: String(row.active_binding_id),
            modelArtifactId: String(row.active_model_artifact_id),
            artifactDigest: String(row.active_artifact_digest),
            modelName: String(row.active_model_name),
            modelVersion: String(row.active_model_version),
            bundleDigest: row.active_bundle_digest ? String(row.active_bundle_digest) : null,
            apolloDeliveryId: row.active_apollo_delivery_id ? String(row.active_apollo_delivery_id) : null,
            boundBy: String(row.active_bound_by),
            boundAt: new Date(String(row.active_bound_at)).toISOString(),
          }
        : null);
  return {
    id,
    rid: foundryComputeEndpointRid(id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    name: String(row.name),
    version: String(row.version),
    kind: row.kind as ComputeEndpointKind,
    executionMode: row.execution_mode as ComputeExecutionMode,
    endpointUrl: String(row.endpoint_url),
    reloadUrl: row.reload_url ? String(row.reload_url) : null,
    healthUrl: row.health_url ? String(row.health_url) : null,
    reloadTimeoutMs: row.reload_timeout_ms !== null && row.reload_timeout_ms !== undefined ? Number(row.reload_timeout_ms) : null,
    requireVerifiedReload: Boolean(row.require_verified_reload),
    secretRef: row.secret_ref ? String(row.secret_ref) : null,
    authHeader: String(row.auth_header),
    authPrefix: String(row.auth_prefix),
    timeoutMs: Number(row.timeout_ms),
    maxResponseBytes: Number(row.max_response_bytes),
    classification: row.classification as Classification,
    inputSchema: (row.input_schema as Record<string, unknown>) ?? { type: 'object' },
    outputSchema: (row.output_schema as Record<string, unknown>) ?? { type: 'object' },
    boundFunctions: Array.isArray(row.bound_functions) ? row.bound_functions.map(String) : [],
    configDigest: String(row.config_digest),
    status: row.status as ComputeEndpointStatus,
    activeModelBinding,
    ...(row.module_spec ? { moduleSpec: row.module_spec as ComputeModuleSpec } : {}),
    ...(row.traffic_split ? { trafficSplit: row.traffic_split as EndpointTrafficSplitConfig } : {}),
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

function mapInvocationRow(
  row: Record<string, unknown>,
  outcomes?: PredictionOutcomeRecord[],
): ComputeInvocationRecord {
  const id = String(row.id);
  return {
    id,
    invocationId: id,
    owner: String(row.owner),
    ontology: String(row.ontology),
    endpointId: String(row.endpoint_id),
    endpointRid: String(row.endpoint_rid),
    functionName: row.function_name ? String(row.function_name) : null,
    externalJobId: row.external_job_id ? String(row.external_job_id) : null,
    status: row.status as ComputeInvocationStatus,
    classification: (row.classification as Classification) ?? internalClassification,
    inputDigest: String(row.input_digest),
    outputDigest: row.output_digest ? String(row.output_digest) : null,
    endpointConfigDigest: row.endpoint_config_digest ? String(row.endpoint_config_digest) : null,
    idempotencyKey: row.idempotency_key ? String(row.idempotency_key) : null,
    modelArtifactDigest: row.model_artifact_digest ? String(row.model_artifact_digest) : null,
    modelName: row.model_name ? String(row.model_name) : null,
    modelVersion: row.model_version ? String(row.model_version) : null,
    modelBindingId: row.model_binding_id ? String(row.model_binding_id) : null,
    ...(row.traffic_role ? { trafficRole: row.traffic_role as TrafficSplitRole } : {}),
    ...(row.budget_reservation_id ? { budgetReservationId: String(row.budget_reservation_id) } : {}),
    ...(row.ledger_entry_id ? { ledgerEntryId: String(row.ledger_entry_id) } : {}),
    durationMs: Number(row.duration_ms),
    result: row.result ?? null,
    error: row.error ? String(row.error) : null,
    actor: String(row.actor),
    createdAt: new Date(String(row.created_at)).toISOString(),
    completedAt: row.completed_at ? new Date(String(row.completed_at)).toISOString() : null,
    ...(outcomes !== undefined ? { outcomes } : {}),
  };
}

function mapTrainingRunRow(row: Record<string, unknown>): TrainingRunRecord {
  const id = String(row.id);
  return {
    id,
    rid: foundryTrainingRunRid(id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    modelName: String(row.model_name),
    targetVersion: String(row.target_version),
    datasetSnapshotDigest: row.dataset_snapshot_digest ? String(row.dataset_snapshot_digest) : null,
    pipelineBuildId: row.pipeline_build_id ? String(row.pipeline_build_id) : null,
    inputSnapshotId: row.input_snapshot_id ? String(row.input_snapshot_id) : null,
    featureSpecDigest: row.feature_spec_digest ? String(row.feature_spec_digest) : null,
    hyperparameters: (row.hyperparameters as Record<string, unknown>) ?? {},
    metrics: (row.metrics as Record<string, unknown>) ?? {},
    computeEndpointName: row.compute_endpoint_name ? String(row.compute_endpoint_name) : null,
    invocationId: row.compute_invocation_id ? String(row.compute_invocation_id) : null,
    classification: (row.classification as Classification) ?? internalClassification,
    status: row.status as TrainingRunStatus,
    error: row.error ? String(row.error) : null,
    metadata: (row.metadata as Record<string, unknown>) ?? {},
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    startedAt: row.started_at ? new Date(String(row.started_at)).toISOString() : null,
    completedAt: row.completed_at ? new Date(String(row.completed_at)).toISOString() : null,
  };
}

function mapModelArtifactRow(row: Record<string, unknown>, duplicate?: boolean): ModelArtifactRecord {
  const artifactDigest = String(row.artifact_digest).toLowerCase();
  return {
    id: String(row.id),
    rid: foundryModelArtifactRid(artifactDigest),
    owner: String(row.owner),
    ontology: String(row.ontology),
    artifactDigest,
    modelName: String(row.model_name),
    modelVersion: String(row.model_version),
    artifactKind: row.artifact_kind as ModelArtifactKind,
    artifactUri: String(row.artifact_uri),
    trainingRunId: row.training_run_id ? String(row.training_run_id) : null,
    evalSummary: (row.eval_summary as Record<string, unknown>) ?? {},
    metadata: (row.metadata as Record<string, unknown>) ?? {},
    classification: (row.classification as Classification) ?? internalClassification,
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    ...(duplicate !== undefined ? { duplicate } : {}),
  };
}

function mapEndpointModelBindingRow(row: Record<string, unknown>): EndpointModelBindingRecord {
  const endpointId = String(row.endpoint_id);
  const artifactDigest = String(row.artifact_digest).toLowerCase();
  return {
    id: String(row.id),
    sequence: Number(row.sequence),
    owner: String(row.owner),
    ontology: String(row.ontology),
    endpointId,
    endpointRid: foundryComputeEndpointRid(endpointId),
    endpointName: String(row.endpoint_name),
    endpointVersion: String(row.endpoint_version),
    modelArtifactId: String(row.model_artifact_id),
    modelArtifactRid: foundryModelArtifactRid(artifactDigest),
    artifactDigest,
    modelName: String(row.model_name),
    modelVersion: String(row.model_version),
    bindingStatus: row.binding_status as EndpointModelBindingStatus,
    previousBindingId: row.previous_binding_id ? String(row.previous_binding_id) : null,
    bundleDigest: row.bundle_digest ? String(row.bundle_digest) : null,
    apolloDeliveryId: row.apollo_delivery_id ? String(row.apollo_delivery_id) : null,
    reloadReceipt: row.reload_receipt ? (parseMaybeJson(row.reload_receipt, null) as EndpointReloadReceipt | null) : null,
    reason: row.reason ? String(row.reason) : null,
    boundBy: String(row.bound_by),
    boundAt: new Date(String(row.bound_at)).toISOString(),
    deactivatedBy: row.deactivated_by ? String(row.deactivated_by) : null,
    deactivatedAt: row.deactivated_at ? new Date(String(row.deactivated_at)).toISOString() : null,
  };
}

function bindingToActiveSummary(binding: EndpointModelBindingRecord): ActiveEndpointModelBindingSummary {
  return {
    bindingId: binding.id,
    modelArtifactId: binding.modelArtifactId,
    artifactDigest: binding.artifactDigest,
    modelName: binding.modelName,
    modelVersion: binding.modelVersion,
    bundleDigest: binding.bundleDigest,
    apolloDeliveryId: binding.apolloDeliveryId,
    boundBy: binding.boundBy,
    boundAt: binding.boundAt,
  };
}

function parseMaybeJson(value: unknown, fallback: unknown = null): unknown {
  if (value === null || value === undefined) return fallback;
  if (typeof value === 'string') {
    try {
      return JSON.parse(value);
    } catch {
      return value;
    }
  }
  return value;
}

function mapPredictionOutcomeRow(row: Record<string, unknown>): PredictionOutcomeRecord {
  const endpointId = String(row.endpoint_id);
  const predicted = Object.hasOwn(row, 'predicted_result_json')
    ? parseMaybeJson(row.predicted_result_json, null)
    : (row.predicted_result ?? null);
  const actual = Object.hasOwn(row, 'actual_value_json')
    ? parseMaybeJson(row.actual_value_json, null)
    : (row.actual_value ?? null);
  const errorMetrics = Object.hasOwn(row, 'error_metrics_json')
    ? ((parseMaybeJson(row.error_metrics_json, {}) as Record<string, unknown>) ?? {})
    : ((row.error_metrics as Record<string, unknown>) ?? {});
  const metadata = Object.hasOwn(row, 'metadata_json')
    ? ((parseMaybeJson(row.metadata_json, {}) as Record<string, unknown>) ?? {})
    : ((row.metadata as Record<string, unknown>) ?? {});
  const classification = Object.hasOwn(row, 'classification_json')
    ? ((parseMaybeJson(row.classification_json, internalClassification) as Classification) ?? internalClassification)
    : ((row.classification as Classification) ?? internalClassification);
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    invocationId: String(row.invocation_id),
    endpointId,
    endpointRid: foundryComputeEndpointRid(endpointId),
    endpointName: String(row.endpoint_name),
    endpointVersion: String(row.endpoint_version),
    modelArtifactDigest: row.model_artifact_digest ? String(row.model_artifact_digest).toLowerCase() : null,
    modelName: row.model_name ? String(row.model_name) : null,
    modelVersion: row.model_version ? String(row.model_version) : null,
    inputDigest: String(row.input_digest),
    outputDigest: row.output_digest ? String(row.output_digest) : null,
    predictedResult: predicted,
    actualValue: actual,
    outcomeLabel: row.outcome_label ? String(row.outcome_label) : null,
    errorMetrics,
    observedAt: new Date(String(row.observed_at)).toISOString(),
    linkedObjectType: row.linked_object_type ? String(row.linked_object_type) : null,
    linkedObjectId: row.linked_object_id ? String(row.linked_object_id) : null,
    decisionId: row.decision_id ? String(row.decision_id) : null,
    metadata,
    classification,
    idempotencyKey: row.idempotency_key ? String(row.idempotency_key) : null,
    recordedBy: String(row.recorded_by),
    recordedAt: new Date(String(row.recorded_at)).toISOString(),
  };
}

interface SqliteStatementLike {
  run(...params: unknown[]): { changes?: number | bigint };
  get(...params: unknown[]): Record<string, unknown> | undefined;
  all(...params: unknown[]): Record<string, unknown>[];
}

interface SqliteDatabaseLike {
  exec(sql: string): void;
  prepare(sql: string): SqliteStatementLike;
  close(): void;
}

const SQLITE_ML_OUTCOMES_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS ml_prediction_outcomes (
  id TEXT PRIMARY KEY,
  owner TEXT NOT NULL,
  ontology TEXT NOT NULL,
  invocation_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  endpoint_name TEXT NOT NULL,
  endpoint_version TEXT NOT NULL,
  model_artifact_digest TEXT,
  model_name TEXT,
  model_version TEXT,
  input_digest TEXT NOT NULL,
  output_digest TEXT,
  predicted_result_json TEXT,
  actual_value_json TEXT,
  outcome_label TEXT,
  error_metrics_json TEXT NOT NULL DEFAULT '{}',
  observed_at TEXT NOT NULL,
  linked_object_type TEXT,
  linked_object_id TEXT,
  decision_id TEXT,
  metadata_json TEXT NOT NULL DEFAULT '{}',
  classification_json TEXT NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}',
  idempotency_key TEXT,
  recorded_by TEXT NOT NULL,
  recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS ml_prediction_outcomes_invocation_idx
  ON ml_prediction_outcomes (owner, ontology, invocation_id, observed_at DESC);
CREATE INDEX IF NOT EXISTS ml_prediction_outcomes_model_idx
  ON ml_prediction_outcomes (owner, ontology, model_artifact_digest, observed_at DESC);
CREATE INDEX IF NOT EXISTS ml_prediction_outcomes_object_idx
  ON ml_prediction_outcomes (owner, ontology, linked_object_type, linked_object_id);
`;

export interface SqliteOutcomeQueryFilter {
  owner: string;
  ontology: string;
  invocationId?: string;
  endpointId?: string;
  endpointName?: string;
  modelArtifactDigest?: string;
  modelName?: string;
  modelVersion?: string;
  outcomeLabel?: string;
  linkedObjectType?: string;
  linkedObjectId?: string;
  decisionId?: string;
  sinceObservedAt?: string;
  untilObservedAt?: string;
  limit?: number;
}

/**
 * Durable SQLite-backed store for `ml_prediction_outcomes` (powered by Node 22 built-in `node:sqlite`),
 * mirroring the Postgres outcome schema for standalone/offline evaluation exports, edge deployments,
 * and restart-persistence verification.
 */
export class SqliteMlOutcomeStore {
  readonly backend = 'sqlite' as const;
  private db?: SqliteDatabaseLike;
  private initialized = false;

  constructor(private readonly filePath: string) {}

  private async ensureOpen(): Promise<SqliteDatabaseLike> {
    if (!this.db) {
      const sqliteMod = (await import('node:sqlite')) as unknown as {
        DatabaseSync: new (path: string) => SqliteDatabaseLike;
      };
      this.db = new sqliteMod.DatabaseSync(this.filePath);
    }
    if (!this.initialized) {
      this.db.exec('PRAGMA journal_mode = WAL; PRAGMA synchronous = FULL;');
      this.db.exec(SQLITE_ML_OUTCOMES_SCHEMA_SQL);
      try {
        this.db.exec('ALTER TABLE ml_prediction_outcomes ADD COLUMN idempotency_key TEXT;');
      } catch {
        // Column already exists on fresh or upgraded SQLite files.
      }
      this.db.exec(
        'CREATE UNIQUE INDEX IF NOT EXISTS ml_prediction_outcomes_idempotency_idx ON ml_prediction_outcomes (owner, ontology, invocation_id, idempotency_key) WHERE idempotency_key IS NOT NULL;',
      );
      this.initialized = true;
    }
    return this.db;
  }

  async initialize(): Promise<void> {
    await this.ensureOpen();
  }

  async recordOutcome(record: PredictionOutcomeRecord): Promise<PredictionOutcomeRecord> {
    const db = await this.ensureOpen();
    db.prepare(
      `INSERT OR REPLACE INTO ml_prediction_outcomes (
         id, owner, ontology, invocation_id, endpoint_id, endpoint_name, endpoint_version,
         model_artifact_digest, model_name, model_version, input_digest, output_digest,
         predicted_result_json, actual_value_json, outcome_label, error_metrics_json,
         observed_at, linked_object_type, linked_object_id, decision_id,
         metadata_json, classification_json, idempotency_key, recorded_by, recorded_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
    ).run(
      record.id,
      record.owner,
      record.ontology,
      record.invocationId,
      record.endpointId,
      record.endpointName,
      record.endpointVersion,
      record.modelArtifactDigest,
      record.modelName,
      record.modelVersion,
      record.inputDigest,
      record.outputDigest,
      record.predictedResult !== undefined ? JSON.stringify(record.predictedResult) : null,
      record.actualValue !== undefined ? JSON.stringify(record.actualValue) : null,
      record.outcomeLabel,
      JSON.stringify(record.errorMetrics ?? {}),
      record.observedAt,
      record.linkedObjectType,
      record.linkedObjectId,
      record.decisionId,
      JSON.stringify(record.metadata ?? {}),
      JSON.stringify(record.classification ?? internalClassification),
      record.idempotencyKey ?? null,
      record.recordedBy,
      record.recordedAt,
    );
    const persisted = await this.getOutcome(record.id, record.owner, record.ontology);
    return persisted ?? record;
  }

  async getOutcome(id: string, owner: string, ontology: string): Promise<PredictionOutcomeRecord | null> {
    const db = await this.ensureOpen();
    const row = db
      .prepare(`SELECT * FROM ml_prediction_outcomes WHERE id = ? AND owner = ? AND ontology = ? LIMIT 1`)
      .get(id, owner, ontology);
    return row ? mapPredictionOutcomeRow(row) : null;
  }

  async listOutcomes(filter: SqliteOutcomeQueryFilter): Promise<PredictionOutcomeRecord[]> {
    const db = await this.ensureOpen();
    const params: unknown[] = [filter.owner, filter.ontology];
    let sql = `SELECT * FROM ml_prediction_outcomes WHERE owner = ? AND ontology = ?`;
    if (filter.invocationId) {
      params.push(filter.invocationId);
      sql += ` AND invocation_id = ?`;
    }
    if (filter.endpointId) {
      params.push(filter.endpointId);
      sql += ` AND endpoint_id = ?`;
    }
    if (filter.endpointName) {
      params.push(filter.endpointName);
      sql += ` AND endpoint_name = ?`;
    }
    if (filter.modelArtifactDigest) {
      params.push(filter.modelArtifactDigest.toLowerCase());
      sql += ` AND model_artifact_digest = ?`;
    }
    if (filter.modelName) {
      params.push(filter.modelName);
      sql += ` AND model_name = ?`;
    }
    if (filter.modelVersion) {
      params.push(filter.modelVersion);
      sql += ` AND model_version = ?`;
    }
    if (filter.outcomeLabel) {
      params.push(filter.outcomeLabel);
      sql += ` AND outcome_label = ?`;
    }
    if (filter.linkedObjectType) {
      params.push(filter.linkedObjectType);
      sql += ` AND linked_object_type = ?`;
    }
    if (filter.linkedObjectId) {
      params.push(filter.linkedObjectId);
      sql += ` AND linked_object_id = ?`;
    }
    if (filter.decisionId) {
      params.push(filter.decisionId);
      sql += ` AND decision_id = ?`;
    }
    if (filter.sinceObservedAt) {
      params.push(filter.sinceObservedAt);
      sql += ` AND observed_at >= ?`;
    }
    if (filter.untilObservedAt) {
      params.push(filter.untilObservedAt);
      sql += ` AND observed_at <= ?`;
    }
    const limit = Math.min(500, Math.max(1, filter.limit ?? 100));
    params.push(limit);
    sql += ` ORDER BY observed_at DESC, recorded_at DESC LIMIT ?`;
    const rows = db.prepare(sql).all(...params);
    return rows.map(mapPredictionOutcomeRow);
  }

  async close(): Promise<void> {
    if (this.db) {
      this.db.close();
      this.db = undefined;
      this.initialized = false;
    }
  }
}

function validateArtifactUri(uri: string): void {
  try {
    const parsed = new URL(uri);
    if (parsed.username || parsed.password) {
      throw new InvalidInput('artifactUri must not contain embedded credentials');
    }
  } catch (err) {
    if (err instanceof InvalidInput) throw err;
    // Non-WHATWG custom URI schemes with valid regex syntax are permitted (already matched by artifactUriSchema).
    if (/@/.test(uri.split('://')[1]?.split('/')[0] ?? '')) {
      const authority = uri.split('://')[1]?.split('/')[0] ?? '';
      if (authority.includes(':') && authority.indexOf(':') < authority.indexOf('@')) {
        throw new InvalidInput('artifactUri must not contain embedded credentials');
      }
    }
  }
}

class ComputeTransportError extends Error {
  constructor(
    message: string,
    readonly requestSent: boolean,
    readonly definitiveFailure: boolean,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'ComputeTransportError';
  }
}

interface PinnedHttpResponse {
  statusCode: number;
  body: Buffer;
  headers: Record<string, string>;
  requestSent: boolean;
}

function normalizeResponseHeaders(raw: http.IncomingHttpHeaders): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(raw)) {
    if (v === undefined) continue;
    out[k.toLowerCase()] = Array.isArray(v) ? v.join(', ') : String(v);
  }
  return out;
}

async function pinnedHttpRequestJson(
  method: 'GET' | 'POST',
  url: URL,
  headers: Record<string, string>,
  bodyBytes: Buffer | undefined,
  options: {
    timeoutMs: number;
    maxBytes: number;
    allowLocalHttp: boolean;
    dnsLookup: DataConnectionDnsLookup;
  },
): Promise<PinnedHttpResponse> {
  const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
  const transport = url.protocol === 'https:' ? https : http;
  const customLookup: LookupFunction = (hostname, lookupOpts, cb) => {
    const opts = typeof lookupOpts === 'number' ? { family: lookupOpts } : lookupOpts;
    resolveValidatedAddresses(hostname, options.allowLocalHttp, options.dnsLookup).then(records => {
      const filtered = opts.family && opts.family !== 0
        ? records.filter(r => r.family === opts.family)
        : records;
      if (!filtered.length) {
        cb(new InvalidInput('Compute endpoint host did not resolve to a compatible IP address') as NodeJS.ErrnoException, '', 4);
        return;
      }
      if (opts.all) {
        (cb as (err: NodeJS.ErrnoException | null, addresses: LookupAddress[]) => void)(null, filtered);
      } else {
        cb(null, filtered[0]!.address, filtered[0]!.family);
      }
    }, err => {
      cb(err as NodeJS.ErrnoException, '', 4);
    });
  };

  return new Promise((resolvePromise, rejectPromise) => {
    let settled = false;
    let requestSent = false;
    const finish = (err?: unknown, result?: PinnedHttpResponse) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (err !== undefined) rejectPromise(err);
      else resolvePromise(result!);
    };

    const reqHeaders: Record<string, string> = {
      ...headers,
      accept: 'application/json',
      ...(method === 'POST' && bodyBytes !== undefined
        ? {
            'content-type': 'application/json',
            'content-length': String(bodyBytes.byteLength),
          }
        : {}),
    };

    const req = transport.request(
      {
        protocol: url.protocol,
        hostname: cleanHost,
        port: url.port ? Number(url.port) : undefined,
        path: `${url.pathname}${url.search}`,
        method,
        headers: reqHeaders,
        agent: false,
        lookup: customLookup,
        ...(url.protocol === 'https:'
          ? {
            rejectUnauthorized: true,
            ...(isIP(cleanHost) ? {} : { servername: cleanHost }),
          }
          : {}),
      },
      res => {
        requestSent = true;
        const statusCode = res.statusCode ?? 0;
        if (statusCode >= 300 && statusCode < 400) {
          finish(new ComputeTransportError(`Compute endpoint returned redirect (${statusCode}); redirects are forbidden`, true, true));
          res.destroy();
          req.destroy();
          return;
        }
        const normalizedHeaders = normalizeResponseHeaders(res.headers);
        const chunks: Buffer[] = [];
        let total = 0;
        res.on('data', (chunk: Buffer) => {
          if (settled) return;
          total += chunk.byteLength;
          if (total > options.maxBytes) {
            finish(
              new ComputeTransportError(
                `Compute endpoint response exceeded maxResponseBytes (${options.maxBytes})`,
                true,
                true,
              ),
            );
            res.destroy();
            req.destroy();
            return;
          }
          chunks.push(chunk);
        });
        res.on('aborted', () => {
          finish(new ComputeTransportError('Compute endpoint response stream aborted before completion', true, false));
        });
        res.on('end', () => {
          if (!res.complete) {
            finish(new ComputeTransportError('Compute endpoint closed connection before completing response', true, false));
            return;
          }
          finish(undefined, {
            statusCode,
            body: Buffer.concat(chunks),
            headers: normalizedHeaders,
            requestSent: true,
          });
        });
        res.on('error', err => {
          finish(new ComputeTransportError(err.message, true, false, { cause: err }));
        });
      },
    );

    req.on('socket', socket => {
      if (url.protocol === 'https:') {
        const tlsSocket = socket as TLSSocket;
        if (tlsSocket.authorized && tlsSocket.readyState === 'open') {
          requestSent = true;
        } else {
          socket.once('secureConnect', () => {
            requestSent = true;
          });
        }
      } else if (socket.readyState === 'open') {
        requestSent = true;
      } else {
        socket.once('connect', () => {
          requestSent = true;
        });
      }
    });

    const timer = setTimeout(() => {
      const msg = `Compute endpoint timed out after ${options.timeoutMs}ms`;
      const err = new ComputeTransportError(msg, requestSent, !requestSent);
      finish(err);
      req.destroy(err);
    }, options.timeoutMs);
    timer.unref();

    req.on('error', err => {
      if (err instanceof ComputeTransportError) {
        finish(err);
        return;
      }
      const sent = isProvablyPreConnectError(err) ? false : requestSent;
      finish(new ComputeTransportError(err.message, sent, !sent, { cause: err }));
    });
    if (method === 'POST' && bodyBytes !== undefined) {
      req.write(bodyBytes);
    }
    req.end();
  });
}

async function pinnedHttpPostJson(
  url: URL,
  headers: Record<string, string>,
  bodyBytes: Buffer,
  options: {
    timeoutMs: number;
    maxBytes: number;
    allowLocalHttp: boolean;
    dnsLookup: DataConnectionDnsLookup;
  },
): Promise<PinnedHttpResponse> {
  return pinnedHttpRequestJson('POST', url, headers, bodyBytes, options);
}

async function pinnedHttpGetJson(
  url: URL,
  headers: Record<string, string>,
  options: {
    timeoutMs: number;
    maxBytes: number;
    allowLocalHttp: boolean;
    dnsLookup: DataConnectionDnsLookup;
  },
): Promise<PinnedHttpResponse> {
  return pinnedHttpRequestJson('GET', url, headers, undefined, options);
}

function extractReportedModelDigest(
  body: Record<string, unknown> | null,
  headers: Record<string, string>,
): {
  reportedDigest: string | null;
  bodyDigest: string | null;
  headerDigest: string | null;
  conflict: boolean;
} {
  const candidateKeys = [
    'activeArtifactDigest',
    'active_artifact_digest',
    'active_model_digest',
    'activeModelDigest',
    'loaded_model_digest',
    'loadedModelDigest',
    'active_candidate_digest',
    'activeCandidateDigest',
  ] as const;
  let bodyDigest: string | null = null;
  if (body) {
    for (const key of candidateKeys) {
      const raw = body[key];
      if (typeof raw === 'string' && raw.trim().length > 0) {
        bodyDigest = raw.trim().toLowerCase();
        break;
      }
    }
  }
  const rawHeader = headers['x-mdn-active-model-digest'];
  const headerDigest = typeof rawHeader === 'string' && rawHeader.trim().length > 0
    ? rawHeader.trim().toLowerCase()
    : null;
  const conflict = Boolean(bodyDigest && headerDigest && bodyDigest !== headerDigest);
  return {
    reportedDigest: conflict ? null : (bodyDigest ?? headerDigest),
    bodyDigest,
    headerDigest,
    conflict,
  };
}

function isHealthBodyHealthy(
  body: Record<string, unknown> | null,
  options: { allowReloadStatuses?: boolean } = {},
): boolean {
  if (!body) return true;
  if (typeof body.healthy === 'boolean' && !body.healthy) return false;
  if (typeof body.ok === 'boolean' && !body.ok) return false;
  if (body.error !== undefined && body.error !== null && body.error !== false && body.error !== '') {
    return false;
  }
  if (typeof body.status === 'string') {
    const norm = body.status.trim().toLowerCase();
    const allowed = options.allowReloadStatuses
      ? ['ok', 'healthy', 'ready', 'up', 'serving', 'pass', 'passed', 'loaded', 'reloaded', 'succeeded', 'success', 'applied', 'active']
      : ['ok', 'healthy', 'ready', 'up', 'serving', 'pass', 'passed'];
    return allowed.includes(norm);
  }
  return true;
}

const keysetCursorSchema = z.strictObject({
  ts: z.iso.datetime({ offset: true }),
  id: z.uuid(),
});

function encodeKeysetCursor(ts: string, id: string): string {
  return Buffer.from(JSON.stringify({ ts, id }), 'utf8').toString('base64url');
}

function decodeKeysetCursor(cursor: string, label: string): { ts: string; id: string } {
  try {
    const parsed = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8'));
    return keysetCursorSchema.parse(parsed);
  } catch {
    throw new InvalidInput(`Invalid ${label} pagination cursor`);
  }
}

function computeNumericStats(values: readonly number[]): NumericMetricAggregate {
  if (values.length === 0) {
    return { count: 0, mean: null, min: null, max: null, p50: null, p95: null };
  }
  const sorted = [...values].sort((a, b) => a - b);
  const count = sorted.length;
  let mean = 0;
  for (let i = 0; i < count; i++) {
    const v = sorted[i]!;
    const diff = v - mean;
    if (Number.isFinite(diff)) {
      mean += diff / (i + 1);
    } else {
      mean += v / (i + 1) - mean / (i + 1);
    }
  }
  const percentile = (p: number): number => {
    if (count === 1) return sorted[0]!;
    const idx = (p / 100) * (count - 1);
    const lo = Math.floor(idx);
    const hi = Math.ceil(idx);
    const weight = idx - lo;
    return sorted[lo]! * (1 - weight) + sorted[hi]! * weight;
  };
  return {
    count,
    mean,
    min: sorted[0]!,
    max: sorted[count - 1]!,
    p50: percentile(50),
    p95: percentile(95),
  };
}

function routingBucket(key: string): number {
  const hash = createHash('sha256').update(key).digest();
  return hash.readUInt32BE(0) % 100;
}

function readNestedKey(obj: Record<string, unknown>, path: string): unknown {
  let cur: unknown = obj;
  for (const part of path.split('.')) {
    if (!cur || typeof cur !== 'object' || Array.isArray(cur) || !Object.hasOwn(cur, part)) {
      return undefined;
    }
    cur = (cur as Record<string, unknown>)[part];
  }
  return cur;
}

/**
 * Default governed ComputeModule runner adapter enforcing `maxConcurrency`, lifecycle tracking,
 * health probing, and DNS-pinned HTTP dispatch (can be replaced with a container/OCI runtime adapter).
 */
export class LocalComputeModuleRunner implements ComputeModuleRunner {
  private readonly instances = new Map<string, ComputeModuleInstance>();

  constructor(
    private readonly options: {
      allowLocalHttp: boolean;
      dnsLookup: DataConnectionDnsLookup;
      handler?: (
        endpoint: ComputeEndpointRecord,
        spec: ComputeModuleSpec,
        input: Record<string, unknown>,
      ) => Promise<Record<string, unknown>>;
    },
  ) {}

  async ensureStarted(endpoint: ComputeEndpointRecord, spec: ComputeModuleSpec): Promise<ComputeModuleInstance> {
    const existing = this.instances.get(endpoint.id);
    if (existing && existing.state === 'running' && existing.ociImage === spec.ociImage) {
      return { ...existing };
    }
    const inst: ComputeModuleInstance = {
      endpointId: endpoint.id,
      ociImage: spec.ociImage,
      state: 'running',
      startedAt: new Date().toISOString(),
      lastHealthAt: existing?.lastHealthAt ?? null,
      healthy: existing?.healthy ?? true,
      activeConcurrency: existing?.activeConcurrency ?? 0,
      totalInvocations: existing?.totalInvocations ?? 0,
      spec,
    };
    this.instances.set(endpoint.id, inst);
    return { ...inst };
  }

  async healthCheck(
    endpoint: ComputeEndpointRecord,
    spec: ComputeModuleSpec,
  ): Promise<{ healthy: boolean; details?: Record<string, unknown> }> {
    const inst = await this.ensureStarted(endpoint, spec);
    if (this.options.handler) {
      const live = this.instances.get(endpoint.id)!;
      live.lastHealthAt = new Date().toISOString();
      live.healthy = live.state === 'running';
      return {
        healthy: live.healthy,
        details: { ociImage: spec.ociImage, state: live.state, activeConcurrency: live.activeConcurrency },
      };
    }
    const healthUrl = endpoint.healthUrl ?? resolveComputeModuleHealthUrl(endpoint.endpointUrl, spec.healthPath);
    const parsedHealthUrl = validateHttpJsonUrlBase(healthUrl, this.options.allowLocalHttp);
    try {
      const resp = await pinnedHttpGetJson(
        parsedHealthUrl,
        { 'x-mdn-compute-module-image': spec.ociImage },
        {
          timeoutMs: endpoint.reloadTimeoutMs ?? endpoint.timeoutMs,
          maxBytes: endpoint.maxResponseBytes,
          allowLocalHttp: this.options.allowLocalHttp,
          dnsLookup: this.options.dnsLookup,
        },
      );
      const healthy = resp.statusCode >= 200 && resp.statusCode < 300;
      const live = this.instances.get(endpoint.id)!;
      live.lastHealthAt = new Date().toISOString();
      live.healthy = healthy;
      live.state = healthy ? 'running' : 'unhealthy';
      return {
        healthy,
        details: { statusCode: resp.statusCode, ociImage: spec.ociImage, state: live.state },
      };
    } catch (error) {
      const live = this.instances.get(endpoint.id)!;
      live.lastHealthAt = new Date().toISOString();
      live.healthy = false;
      live.state = 'unhealthy';
      return {
        healthy: false,
        details: {
          ociImage: inst.ociImage,
          state: live.state,
          error: error instanceof Error ? error.message : String(error),
        },
      };
    }
  }

  async invoke(
    endpoint: ComputeEndpointRecord,
    spec: ComputeModuleSpec,
    request: {
      invocationId: string;
      input: Record<string, unknown>;
      headers: Record<string, string>;
      timeoutMs: number;
      maxResponseBytes: number;
      modelArtifactDigest?: string | null;
    },
  ): Promise<{ statusCode: number; body: Buffer; headers: Record<string, string>; requestSent: boolean }> {
    await this.ensureStarted(endpoint, spec);
    const live = this.instances.get(endpoint.id)!;
    if (live.activeConcurrency >= spec.maxConcurrency) {
      throw new Conflict(
        `Compute module "${endpoint.name}@${endpoint.version}" reached maxConcurrency (${spec.maxConcurrency})`,
      );
    }
    live.activeConcurrency += 1;
    live.totalInvocations += 1;
    try {
      if (this.options.handler) {
        const result = await this.options.handler(endpoint, spec, request.input);
        return {
          statusCode: 200,
          body: Buffer.from(JSON.stringify(result), 'utf8'),
          headers: {
            'content-type': 'application/json',
            ...(request.modelArtifactDigest ? { 'x-mdn-served-model-digest': request.modelArtifactDigest } : {}),
          },
          requestSent: true,
        };
      }
      const parsedUrl = validateHttpJsonUrlBase(endpoint.endpointUrl, this.options.allowLocalHttp);
      const bodyBytes = Buffer.from(
        JSON.stringify({
          invocationId: request.invocationId,
          ociImage: spec.ociImage,
          input: request.input,
        }),
        'utf8',
      );
      const resp = await pinnedHttpPostJson(
        parsedUrl,
        {
          ...request.headers,
          'x-mdn-compute-module-image': spec.ociImage,
          'x-mdn-compute-module-cpu-millis': String(spec.cpuMillis),
          'x-mdn-compute-module-memory-mb': String(spec.memoryMb),
        },
        bodyBytes,
        {
          timeoutMs: request.timeoutMs,
          maxBytes: request.maxResponseBytes,
          allowLocalHttp: this.options.allowLocalHttp,
          dnsLookup: this.options.dnsLookup,
        },
      );
      return resp;
    } finally {
      live.activeConcurrency = Math.max(0, live.activeConcurrency - 1);
    }
  }

  getStatus(endpointId: string): ComputeModuleInstance | null {
    const inst = this.instances.get(endpointId);
    return inst ? { ...inst } : null;
  }

  async stop(endpointId: string): Promise<void> {
    const inst = this.instances.get(endpointId);
    if (inst) {
      inst.state = 'stopped';
      inst.healthy = false;
    }
  }
}

const MAX_SHADOW_INFLIGHT = 16;

export class ComputeRegistry {
  private readonly secrets?: DataConnectionSecretResolver;
  private readonly allowLocalHttp: boolean;
  private readonly dnsLookup: DataConnectionDnsLookup;
  private readonly sqliteOutcomeStore?: SqliteMlOutcomeStore;
  private readonly ownsSqliteOutcomeStore: boolean;
  private readonly modelEgress: ModelEgressGateway;
  private readonly moduleRunner: ComputeModuleRunner;
  private readonly pendingShadowTasks = new Set<Promise<void>>();

  constructor(private readonly db: Database, options: ComputeRegistryOptions = {}) {
    this.secrets = options.secrets;
    this.allowLocalHttp = options.allowLocalHttp ?? false;
    this.dnsLookup = options.dnsLookup ?? defaultDnsLookup;
    this.sqliteOutcomeStore = options.outcomeStore
      ?? (options.outcomeSqlitePath ? new SqliteMlOutcomeStore(options.outcomeSqlitePath) : undefined);
    this.ownsSqliteOutcomeStore = !options.outcomeStore && Boolean(options.outcomeSqlitePath);
    this.modelEgress = options.modelEgress ?? configuredModelEgress(db, { resilience: options.resilience });
    this.moduleRunner = options.moduleRunner
      ?? new LocalComputeModuleRunner({ allowLocalHttp: this.allowLocalHttp, dnsLookup: this.dnsLookup });
  }

  async flushShadowTasks(): Promise<void> {
    while (this.pendingShadowTasks.size > 0) {
      await Promise.allSettled([...this.pendingShadowTasks]);
    }
  }

  async close(): Promise<void> {
    await this.flushShadowTasks();
    if (this.ownsSqliteOutcomeStore && this.sqliteOutcomeStore) {
      await this.sqliteOutcomeStore.close();
    }
  }

  private endpointSelectSql(): string {
    return `SELECT e.*,
              b.id AS active_binding_id,
              b.model_artifact_id AS active_model_artifact_id,
              b.artifact_digest AS active_artifact_digest,
              b.model_name AS active_model_name,
              b.model_version AS active_model_version,
              b.bundle_digest AS active_bundle_digest,
              b.apollo_delivery_id AS active_apollo_delivery_id,
              b.bound_by AS active_bound_by,
              b.bound_at AS active_bound_at,
              a.classification AS active_artifact_classification
            FROM ${this.db.schema}.compute_endpoints e
            LEFT JOIN ${this.db.schema}.ml_endpoint_model_bindings b
              ON b.endpoint_id = e.id
             AND b.owner = e.owner
             AND b.ontology = e.ontology
             AND b.binding_status = 'active'
            LEFT JOIN ${this.db.schema}.ml_model_artifacts a
              ON a.id = b.model_artifact_id
             AND a.owner = b.owner
             AND a.ontology = b.ontology`;
  }

  private hasActiveArtifactClearance(access: Access, classification: Classification | null | undefined): boolean {
    if (!classification) return true;
    try {
      access.requireDataClassification(classification);
      return true;
    } catch {
      return false;
    }
  }

  private mapAuthorizedEndpointRow(access: Access, row: Record<string, unknown>): ComputeEndpointRecord {
    if (row.active_binding_id) {
      const artifactClass = (row.active_artifact_classification as Classification | null | undefined) ?? internalClassification;
      if (!this.hasActiveArtifactClearance(access, artifactClass)) {
        return mapEndpointRow(row, null);
      }
    }
    return mapEndpointRow(row);
  }

  private computeReloadLeaseTtlMs(endpoint: { reloadTimeoutMs: number | null; timeoutMs: number }): number {
    const reloadTimeoutMs = endpoint.reloadTimeoutMs ?? endpoint.timeoutMs;
    return Math.min(180_000, Math.max(15_000, reloadTimeoutMs * 2 + 10_000));
  }

  private async acquireReloadLeaseInTx(
    scopeOwner: string,
    ontologyId: string,
    endpointId: string,
    endpointLabel: string,
    leaseTtlMs: number,
    tx: Sql,
  ): Promise<string> {
    const locked = (await this.db.query<{
      active_reload_lease_id: string | null;
      lease_active: boolean;
    }>(
      `SELECT active_reload_lease_id,
              (active_reload_lease_id IS NOT NULL AND active_reload_lease_expires_at > now()) AS lease_active
       FROM ${this.db.schema}.compute_endpoints
       WHERE id=$1 AND owner=$2 AND ontology=$3
       FOR UPDATE`,
      [endpointId, scopeOwner, ontologyId],
      tx,
    )).rows[0];
    if (!locked) {
      throw new NotFound('Compute endpoint not found');
    }
    if (locked.lease_active) {
      throw new Conflict(
        `Compute endpoint "${endpointLabel}" already has a model reload transition in progress (lease ${locked.active_reload_lease_id}); retry after the active transition completes`,
      );
    }
    const leaseId = randomUUID();
    await this.db.query(
      `UPDATE ${this.db.schema}.compute_endpoints
       SET active_reload_lease_id = $4,
           active_reload_lease_expires_at = now() + ($5::bigint * interval '1 millisecond')
       WHERE id=$1 AND owner=$2 AND ontology=$3`,
      [endpointId, scopeOwner, ontologyId, leaseId, leaseTtlMs],
      tx,
    );
    return leaseId;
  }

  private async releaseReloadLease(
    access: Access,
    model: PublishedOntology,
    endpointId: string,
    leaseId: string,
  ): Promise<void> {
    try {
      await this.db.withOwner(access.actorOwner, () =>
        this.db.query(
          `UPDATE ${this.db.schema}.compute_endpoints
           SET active_reload_lease_id = NULL,
               active_reload_lease_expires_at = NULL
           WHERE id=$1 AND owner=$2 AND ontology=$3 AND active_reload_lease_id=$4`,
          [endpointId, access.principal.owner, model.document.id, leaseId],
        ),
      );
    } catch {
      // Best-effort cleanup; short lease TTL guarantees bounded recovery even on transient DB errors.
    }
  }

  private async compensateAfterPhase4Abort(
    access: Access,
    model: PublishedOntology,
    endpointId: string,
    attemptedArtifactDigest: string,
    transitionLeaseId: string | null,
    commitErr: unknown,
  ): Promise<never> {
    const scopeOwner = access.principal.owner;
    let outcome: CompensatingReloadOutcome = {
      status: 'skipped_endpoint_missing',
      targetArtifactDigest: null,
      receipt: null,
      error: null,
    };
    try {
      const stateRow = (await this.db.withOwner(access.actorOwner, () =>
        this.db.query<Record<string, unknown>>(
          `SELECT e.*,
                  (e.active_reload_lease_id IS NOT NULL
                   AND ($4::uuid IS NULL OR e.active_reload_lease_id <> $4::uuid)
                   AND e.active_reload_lease_expires_at > now()) AS other_lease_active,
                  b.id AS active_binding_id,
                  b.sequence AS active_binding_sequence,
                  b.model_artifact_id AS active_model_artifact_id,
                  b.bundle_digest AS active_bundle_digest,
                  b.apollo_delivery_id AS active_apollo_delivery_id
           FROM ${this.db.schema}.compute_endpoints e
           LEFT JOIN ${this.db.schema}.ml_endpoint_model_bindings b
             ON b.endpoint_id = e.id
            AND b.owner = e.owner
            AND b.ontology = e.ontology
            AND b.binding_status = 'active'
           WHERE e.id = $1 AND e.owner = $2 AND e.ontology = $3`,
          [endpointId, scopeOwner, model.document.id, transitionLeaseId],
        ),
      )).rows[0];
      if (!stateRow) {
        outcome = { status: 'skipped_endpoint_missing', targetArtifactDigest: null, receipt: null, error: null };
      } else if (stateRow.other_lease_active) {
        outcome = { status: 'skipped_active_lease', targetArtifactDigest: null, receipt: null, error: null };
      } else if (!stateRow.reload_url) {
        outcome = { status: 'skipped_no_reload_url', targetArtifactDigest: null, receipt: null, error: null };
      } else if (!stateRow.active_model_artifact_id) {
        outcome = { status: 'skipped_no_active_binding', targetArtifactDigest: null, receipt: null, error: null };
      } else {
        const activeArtRow = (await this.db.withOwner(access.actorOwner, () =>
          this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${this.db.schema}.ml_model_artifacts
             WHERE id=$1 AND owner=$2 AND ontology=$3`,
            [String(stateRow.active_model_artifact_id), scopeOwner, model.document.id],
          ),
        )).rows[0];
        if (!activeArtRow) {
          outcome = { status: 'skipped_no_active_binding', targetArtifactDigest: null, receipt: null, error: null };
        } else {
          const activeArtifact = mapModelArtifactRow(activeArtRow);
          if (activeArtifact.artifactDigest === attemptedArtifactDigest.toLowerCase()) {
            outcome = {
              status: 'already_converged',
              targetArtifactDigest: activeArtifact.artifactDigest,
              receipt: null,
              error: null,
            };
          } else {
            try {
              const compReceipt = await this.executeTwoPhaseReload(
                model,
                {
                  id: String(stateRow.id),
                  rid: foundryComputeEndpointRid(String(stateRow.id)),
                  name: String(stateRow.name),
                  version: String(stateRow.version),
                  reloadUrl: String(stateRow.reload_url),
                  healthUrl: stateRow.health_url ? String(stateRow.health_url) : null,
                  reloadTimeoutMs:
                    stateRow.reload_timeout_ms !== null && stateRow.reload_timeout_ms !== undefined
                      ? Number(stateRow.reload_timeout_ms)
                      : null,
                  timeoutMs: Number(stateRow.timeout_ms),
                  maxResponseBytes: Number(stateRow.max_response_bytes),
                  secretRef: stateRow.secret_ref ? String(stateRow.secret_ref) : null,
                  authHeader: String(stateRow.auth_header),
                  authPrefix: String(stateRow.auth_prefix),
                },
                activeArtifact,
                {
                  transition: 'rollback',
                  bundleDigest: stateRow.active_bundle_digest ? String(stateRow.active_bundle_digest) : null,
                  apolloDeliveryId: stateRow.active_apollo_delivery_id ? String(stateRow.active_apollo_delivery_id) : null,
                  expectedBindingId: stateRow.active_binding_id ? String(stateRow.active_binding_id) : null,
                  expectedBindingSequence:
                    stateRow.active_binding_sequence !== null && stateRow.active_binding_sequence !== undefined
                      ? Number(stateRow.active_binding_sequence)
                      : null,
                  transitionLeaseId,
                },
              );
              outcome = {
                status: 'succeeded',
                targetArtifactDigest: activeArtifact.artifactDigest,
                receipt: compReceipt,
                error: null,
              };
            } catch (compErr) {
              outcome = {
                status: 'failed',
                targetArtifactDigest: activeArtifact.artifactDigest,
                receipt: null,
                error: compErr instanceof Error ? compErr.message : String(compErr),
              };
            }
          }
        }
      }
    } catch (lookupErr) {
      outcome = {
        status: 'failed',
        targetArtifactDigest: null,
        receipt: null,
        error: lookupErr instanceof Error ? lookupErr.message : String(lookupErr),
      };
    }

    const baseMsg = commitErr instanceof Error ? commitErr.message : String(commitErr);
    const suffix = outcome.status === 'succeeded'
      ? ` [compensatingReload=succeeded restoredArtifactDigest=${outcome.targetArtifactDigest?.slice(0, 12)}]`
      : outcome.status === 'failed'
        ? ` [compensatingReload=failed targetArtifactDigest=${outcome.targetArtifactDigest?.slice(0, 12) ?? 'unknown'} error=${outcome.error ?? 'unknown'}]`
        : ` [compensatingReload=${outcome.status}]`;

    let wrapped: Error & { compensatingReload?: CompensatingReloadOutcome };
    if (commitErr instanceof Conflict) {
      wrapped = new Conflict(`${baseMsg}${suffix}`, { cause: commitErr });
    } else if (commitErr instanceof NotFound) {
      wrapped = new NotFound(`${baseMsg}${suffix}`, { cause: commitErr });
    } else if (commitErr instanceof PermissionDenied) {
      wrapped = new PermissionDenied(`${baseMsg}${suffix}`, { cause: commitErr });
    } else if (commitErr instanceof InvalidInput) {
      wrapped = new InvalidInput(`${baseMsg}${suffix}`, { cause: commitErr });
    } else {
      wrapped = new Error(`${baseMsg}${suffix}`, { cause: commitErr });
    }
    wrapped.compensatingReload = outcome;
    throw wrapped;
  }

  private async resolveEndpointAuthHeaders(
    ep: { name: string; secretRef: string | null; authHeader: string; authPrefix: string },
    baseHeaders: Record<string, string> = {},
  ): Promise<Record<string, string>> {
    const headers: Record<string, string> = { ...baseHeaders };
    if (ep.secretRef) {
      if (!this.secrets) {
        throw new Conflict(`Compute endpoint "${ep.name}" requires secretRef "${ep.secretRef}" but no secret resolver is configured`);
      }
      const secretVal = await this.secrets.get(ep.secretRef);
      if (!secretVal) {
        throw new Conflict(`Secret "${ep.secretRef}" for compute endpoint "${ep.name}" could not be resolved`);
      }
      headers[ep.authHeader] = `${ep.authPrefix}${secretVal}`;
    }
    return headers;
  }

  /**
   * Executes outbound two-phase weight reload (`POST reloadUrl`) and optional health/active-digest
   * readback (`GET healthUrl`) completely OUTSIDE any database transaction so zero DB locks are
   * held across network I/O. Fails closed (`Conflict`) on any transport error, timeout, non-2xx,
   * unhealthy status, or active-digest mismatch.
   */
  private async executeTwoPhaseReload(
    model: PublishedOntology,
    endpoint: {
      id: string;
      rid: string;
      name: string;
      version: string;
      reloadUrl: string | null;
      healthUrl: string | null;
      reloadTimeoutMs: number | null;
      timeoutMs: number;
      maxResponseBytes: number;
      secretRef: string | null;
      authHeader: string;
      authPrefix: string;
    },
    artifact: ModelArtifactRecord,
    options: {
      transition: 'bind' | 'promote' | 'rollback';
      bundleDigest: string | null;
      apolloDeliveryId: string | null;
      reloadIdempotencyKey?: string;
      expectedBindingId?: string | null;
      expectedBindingSequence?: number | null;
      transitionLeaseId?: string | null;
    },
  ): Promise<EndpointReloadReceipt> {
    if (!endpoint.reloadUrl) {
      throw new Conflict(
        `Verified model reload is required for compute endpoint "${endpoint.name}@${endpoint.version}" but reloadUrl is not configured`,
      );
    }
    const parsedReloadUrl = validateHttpJsonUrlBase(endpoint.reloadUrl, this.allowLocalHttp);
    const parsedHealthUrl = endpoint.healthUrl
      ? validateHttpJsonUrlBase(endpoint.healthUrl, this.allowLocalHttp)
      : null;
    const timeoutMs = endpoint.reloadTimeoutMs ?? endpoint.timeoutMs;
    const reloadIdempotencyKey = options.reloadIdempotencyKey ?? randomUUID();

    const reloadHeaders = await this.resolveEndpointAuthHeaders(endpoint, {
      'x-mdn-ontology': model.document.id,
      'x-mdn-compute-endpoint-rid': endpoint.rid,
      'x-mdn-model-artifact-digest': artifact.artifactDigest,
      'x-idempotency-key': reloadIdempotencyKey,
      ...(options.transitionLeaseId ? { 'x-mdn-transition-lease-id': options.transitionLeaseId } : {}),
      ...(options.expectedBindingId ? { 'x-mdn-expected-binding-id': options.expectedBindingId } : {}),
    });
    const reloadPayload = {
      endpointRid: endpoint.rid,
      endpointId: endpoint.id,
      endpointName: endpoint.name,
      endpointVersion: endpoint.version,
      modelArtifactRid: artifact.rid,
      artifactDigest: artifact.artifactDigest,
      modelName: artifact.modelName,
      modelVersion: artifact.modelVersion,
      artifactUri: artifact.artifactUri,
      bundleDigest: options.bundleDigest,
      apolloDeliveryId: options.apolloDeliveryId,
      transition: options.transition,
      idempotencyKey: reloadIdempotencyKey,
      expectedBindingId: options.expectedBindingId ?? null,
      expectedBindingSequence: options.expectedBindingSequence ?? null,
      transitionLeaseId: options.transitionLeaseId ?? null,
    };
    const reloadBodyBytes = Buffer.from(JSON.stringify(reloadPayload), 'utf8');

    const reloadStart = Date.now();
    let reloadResp: PinnedHttpResponse;
    try {
      reloadResp = await pinnedHttpPostJson(parsedReloadUrl, reloadHeaders, reloadBodyBytes, {
        timeoutMs,
        maxBytes: endpoint.maxResponseBytes,
        allowLocalHttp: this.allowLocalHttp,
        dnsLookup: this.dnsLookup,
      });
    } catch (err) {
      if (err instanceof InvalidInput) throw err;
      if (err instanceof ComputeTransportError && err.cause instanceof InvalidInput) throw err.cause;
      throw new Conflict(
        `Model reload request for compute endpoint "${endpoint.name}@${endpoint.version}" failed: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
    const reloadDurationMs = Math.max(0, Date.now() - reloadStart);
    if (reloadResp.statusCode < 200 || reloadResp.statusCode >= 300) {
      throw new Conflict(
        `Model reload request for compute endpoint "${endpoint.name}@${endpoint.version}" failed with HTTP ${reloadResp.statusCode}`,
      );
    }

    let reloadJson: Record<string, unknown> | null = null;
    const reloadText = reloadResp.body.toString('utf8').trim();
    if (reloadText.length > 0) {
      let parsed: unknown;
      try {
        parsed = JSON.parse(reloadText);
      } catch (parseErr) {
        throw new Conflict(
          `Model reload response for compute endpoint "${endpoint.name}@${endpoint.version}" returned invalid JSON: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`,
        );
      }
      if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
        throw new Conflict(
          `Model reload response for compute endpoint "${endpoint.name}@${endpoint.version}" returned non-object JSON`,
        );
      }
      reloadJson = parsed as Record<string, unknown>;
    }
    if (!isHealthBodyHealthy(reloadJson, { allowReloadStatuses: true })) {
      throw new Conflict(
        `Model reload response for compute endpoint "${endpoint.name}@${endpoint.version}" reported unhealthy or error status`,
      );
    }
    const reloadDigestInfo = extractReportedModelDigest(reloadJson, reloadResp.headers);
    if (reloadDigestInfo.conflict) {
      throw new Conflict(
        `Model reload response for compute endpoint "${endpoint.name}@${endpoint.version}" reported conflicting body and header digests`,
      );
    }
    if (reloadDigestInfo.reportedDigest && reloadDigestInfo.reportedDigest !== artifact.artifactDigest) {
      throw new Conflict(
        `Model reload response for compute endpoint "${endpoint.name}@${endpoint.version}" active digest mismatch: expected ${artifact.artifactDigest.slice(0, 12)}, got ${reloadDigestInfo.reportedDigest.slice(0, 12)}`,
      );
    }
    if (!parsedHealthUrl && reloadDigestInfo.reportedDigest !== artifact.artifactDigest) {
      throw new Conflict(
        `Model reload response for compute endpoint "${endpoint.name}@${endpoint.version}" did not report verified active model digest (and no healthUrl is configured)`,
      );
    }

    let healthChecked = false;
    let healthStatusCode: number | null = null;
    let healthDurationMs: number | null = null;
    let healthReportedDigest: string | null = null;

    if (parsedHealthUrl) {
      const healthHeaders = await this.resolveEndpointAuthHeaders(endpoint, {
        'x-mdn-ontology': model.document.id,
        'x-mdn-compute-endpoint-rid': endpoint.rid,
      });
      const healthStart = Date.now();
      let healthResp: PinnedHttpResponse;
      try {
        healthResp = await pinnedHttpGetJson(parsedHealthUrl, healthHeaders, {
          timeoutMs,
          maxBytes: endpoint.maxResponseBytes,
          allowLocalHttp: this.allowLocalHttp,
          dnsLookup: this.dnsLookup,
        });
      } catch (err) {
        if (err instanceof InvalidInput) throw err;
        if (err instanceof ComputeTransportError && err.cause instanceof InvalidInput) throw err.cause;
        throw new Conflict(
          `Post-reload health verification for compute endpoint "${endpoint.name}@${endpoint.version}" failed: ${err instanceof Error ? err.message : String(err)}`,
        );
      }
      healthChecked = true;
      healthStatusCode = healthResp.statusCode;
      healthDurationMs = Math.max(0, Date.now() - healthStart);
      if (healthResp.statusCode < 200 || healthResp.statusCode >= 300) {
        throw new Conflict(
          `Post-reload health verification for compute endpoint "${endpoint.name}@${endpoint.version}" failed with HTTP ${healthResp.statusCode}`,
        );
      }
      let healthJson: Record<string, unknown> | null = null;
      const healthText = healthResp.body.toString('utf8').trim();
      if (healthText.length > 0) {
        let parsed: unknown;
        try {
          parsed = JSON.parse(healthText);
        } catch (parseErr) {
          throw new Conflict(
            `Post-reload health verification for compute endpoint "${endpoint.name}@${endpoint.version}" returned invalid JSON: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`,
          );
        }
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          healthJson = parsed as Record<string, unknown>;
        }
      }
      if (!isHealthBodyHealthy(healthJson)) {
        throw new Conflict(
          `Post-reload health verification for compute endpoint "${endpoint.name}@${endpoint.version}" reported unhealthy status`,
        );
      }
      const healthDigestInfo = extractReportedModelDigest(healthJson, healthResp.headers);
      if (healthDigestInfo.conflict) {
        throw new Conflict(
          `Post-reload health verification for compute endpoint "${endpoint.name}@${endpoint.version}" reported conflicting body and header digests`,
        );
      }
      if (!healthDigestInfo.reportedDigest) {
        throw new Conflict(
          `Post-reload health verification for compute endpoint "${endpoint.name}@${endpoint.version}" did not report active model digest`,
        );
      }
      if (healthDigestInfo.reportedDigest !== artifact.artifactDigest) {
        throw new Conflict(
          `Post-reload health verification for compute endpoint "${endpoint.name}@${endpoint.version}" active digest mismatch: expected ${artifact.artifactDigest.slice(0, 12)}, got ${healthDigestInfo.reportedDigest.slice(0, 12)}`,
        );
      }
      healthReportedDigest = healthDigestInfo.reportedDigest;
    }

    const verifiedDigest = healthReportedDigest ?? reloadDigestInfo.reportedDigest;
    if (!verifiedDigest || verifiedDigest !== artifact.artifactDigest) {
      throw new Conflict(
        `Model reload for compute endpoint "${endpoint.name}@${endpoint.version}" did not yield an attested active model digest`,
      );
    }

    return {
      reloadUrl: endpoint.reloadUrl,
      reloadStatusCode: reloadResp.statusCode,
      reloadDurationMs,
      reloadIdempotencyKey,
      reloadReportedDigest: reloadDigestInfo.reportedDigest,
      healthUrl: endpoint.healthUrl,
      healthChecked,
      healthStatusCode,
      healthDurationMs,
      healthReportedDigest,
      verifiedDigest,
      verifiedAt: new Date().toISOString(),
    };
  }

  private async resolveModelArtifactInTx(
    access: Access,
    model: PublishedOntology,
    target: { artifactId?: string; artifactDigest?: string; modelName?: string; modelVersion?: string },
    tx?: Sql,
  ): Promise<ModelArtifactRecord> {
    const scopeOwner = access.principal.owner;
    const normalizedDigest = target.artifactDigest?.toLowerCase();
    let rows: Record<string, unknown>[];
    if (target.artifactId) {
      rows = (await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.ml_model_artifacts
         WHERE id=$1 AND owner=$2 AND ontology=$3`,
        [target.artifactId, scopeOwner, model.document.id],
        tx,
      )).rows;
    } else if (target.modelName && target.modelVersion) {
      rows = (await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.ml_model_artifacts
         WHERE owner=$1 AND ontology=$2 AND model_name=$3 AND model_version=$4`,
        [scopeOwner, model.document.id, target.modelName, target.modelVersion],
        tx,
      )).rows;
    } else if (normalizedDigest) {
      const params: unknown[] = [scopeOwner, model.document.id, normalizedDigest];
      let sql = `SELECT * FROM ${this.db.schema}.ml_model_artifacts
                 WHERE owner=$1 AND ontology=$2 AND artifact_digest=$3`;
      if (target.modelName) {
        params.push(target.modelName);
        sql += ` AND model_name=$${params.length}`;
      }
      if (target.modelVersion) {
        params.push(target.modelVersion);
        sql += ` AND model_version=$${params.length}`;
      }
      sql += ' ORDER BY created_at DESC LIMIT 2';
      rows = (await this.db.query<Record<string, unknown>>(sql, params, tx)).rows;
      if (rows.length > 1) {
        throw new Conflict(
          `Multiple ModelArtifacts match artifactDigest ${normalizedDigest.slice(0, 12)}; specify modelName and modelVersion to disambiguate`,
        );
      }
    } else {
      throw new InvalidInput('Model artifact lookup requires artifactId, artifactDigest, or both modelName and modelVersion');
    }

    const row = rows[0];
    if (!row) {
      throw new NotFound('ModelArtifact not found');
    }
    const artifact = mapModelArtifactRow(row);
    access.requireDataClassification(artifact.classification);
    if (normalizedDigest && artifact.artifactDigest !== normalizedDigest) {
      throw new Conflict(
        `ModelArtifact "${artifact.modelName}@${artifact.modelVersion}" digest (${artifact.artifactDigest.slice(0, 12)}) does not match requested digest (${normalizedDigest.slice(0, 12)})`,
      );
    }
    if (target.modelName && artifact.modelName !== target.modelName) {
      throw new Conflict(`ModelArtifact modelName "${artifact.modelName}" does not match requested "${target.modelName}"`);
    }
    if (target.modelVersion && artifact.modelVersion !== target.modelVersion) {
      throw new Conflict(`ModelArtifact modelVersion "${artifact.modelVersion}" does not match requested "${target.modelVersion}"`);
    }
    return artifact;
  }

  private async bindEndpointModelInTx(
    access: Access,
    model: PublishedOntology,
    endpointRow: { id: string; name: string; version: string; classification: Classification },
    artifact: ModelArtifactRecord,
    options: {
      transition: 'bind' | 'promote' | 'rollback';
      bundleDigest?: string | null;
      apolloDeliveryId?: string | null;
      reloadReceipt?: EndpointReloadReceipt | null;
      verifyReload?: boolean;
      reason?: string | null;
      expectedActiveBindingId?: string | null;
      enforceCas?: boolean;
      validateExplicitBundleOnRollback?: boolean;
    },
    tx: Sql,
  ): Promise<EndpointModelBindingTransitionResult> {
    const scopeOwner = access.principal.owner;
    access.requireDataClassification(endpointRow.classification);
    access.requireDataClassification(artifact.classification);

    const normalizedBundleDigest = options.bundleDigest ? options.bundleDigest.toLowerCase() : null;
    const normalizedApolloDeliveryId = options.apolloDeliveryId ?? null;

    if (options.transition === 'rollback') {
      if (options.validateExplicitBundleOnRollback && normalizedBundleDigest) {
        await requireModelBundleEvaluation(this.db, tx, access, model, {
          bundleDigest: normalizedBundleDigest,
          artifact,
          endpoint: endpointRow,
          allowUnapprovedRollback: true,
        });
      }
    } else {
      await requireModelBundleEvaluation(this.db, tx, access, model, {
        bundleDigest: normalizedBundleDigest,
        artifact,
        endpoint: endpointRow,
      });
    }

    const activeRow = (await this.db.query<Record<string, unknown>>(
      `SELECT b.*, a.classification AS artifact_classification
       FROM ${this.db.schema}.ml_endpoint_model_bindings b
       JOIN ${this.db.schema}.ml_model_artifacts a
         ON a.id = b.model_artifact_id
        AND a.owner = b.owner
        AND a.ontology = b.ontology
       WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
       FOR UPDATE OF b`,
      [scopeOwner, model.document.id, endpointRow.id],
      tx,
    )).rows[0];
    const currentActive = activeRow ? mapEndpointModelBindingRow(activeRow) : null;
    if (activeRow) {
      access.requireDataClassification((activeRow.artifact_classification as Classification) ?? internalClassification);
    }

    if (options.enforceCas) {
      const currentActiveId = currentActive?.id ?? null;
      const expectedActiveId = options.expectedActiveBindingId ?? null;
      if (currentActiveId !== expectedActiveId) {
        throw new Conflict(
          `Concurrent endpoint model binding transition detected during reload (expected active binding ${expectedActiveId ?? 'none'}, found ${currentActiveId ?? 'none'})`,
        );
      }
    }

    if (options.transition === 'rollback') {
      if (!currentActive) {
        throw new Conflict(`Compute endpoint "${endpointRow.name}@${endpointRow.version}" has no active model binding to roll back`);
      }
      if (
        currentActive.modelArtifactId === artifact.id
        && currentActive.artifactDigest === artifact.artifactDigest
      ) {
        throw new Conflict(
          `Compute endpoint "${endpointRow.name}@${endpointRow.version}" is already actively bound to ${artifact.modelName}@${artifact.modelVersion} (${artifact.artifactDigest.slice(0, 12)})`,
        );
      }
      const priorMatch = (await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.ml_endpoint_model_bindings
         WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3
           AND model_artifact_id=$4 AND binding_status IN ('superseded', 'rolled_back')
         ORDER BY sequence DESC
         LIMIT 1`,
        [scopeOwner, model.document.id, endpointRow.id, artifact.id],
        tx,
      )).rows[0];
      if (!priorMatch) {
        throw new Conflict(
          `Cannot roll back endpoint "${endpointRow.name}@${endpointRow.version}" to ${artifact.modelName}@${artifact.modelVersion} (${artifact.artifactDigest.slice(0, 12)}): artifact was never previously bound to this endpoint`,
        );
      }
    } else if (
      currentActive
      && currentActive.modelArtifactId === artifact.id
      && currentActive.artifactDigest === artifact.artifactDigest
      && currentActive.bundleDigest === normalizedBundleDigest
      && currentActive.apolloDeliveryId === normalizedApolloDeliveryId
    ) {
      if (options.verifyReload && options.reloadReceipt) {
        const { rows: [refreshed] } = await this.db.query<Record<string, unknown>>(
          `UPDATE ${this.db.schema}.ml_endpoint_model_bindings
           SET reload_receipt = $4,
               apollo_delivery_id = COALESCE($5, apollo_delivery_id)
           WHERE id=$1 AND owner=$2 AND ontology=$3 AND binding_status='active'
           RETURNING *`,
          [
            currentActive.id,
            scopeOwner,
            model.document.id,
            JSON.stringify(options.reloadReceipt),
            normalizedApolloDeliveryId,
          ],
          tx,
        );
        if (!refreshed) {
          throw new Conflict('Concurrent endpoint model binding transition detected');
        }
        return { binding: mapEndpointModelBindingRow(refreshed), previousBinding: null, unchanged: true };
      }
      return { binding: currentActive, previousBinding: null, unchanged: true };
    }

    let previousBinding: EndpointModelBindingRecord | null = null;
    if (currentActive) {
      const deactivateStatus: EndpointModelBindingStatus = options.transition === 'rollback' ? 'rolled_back' : 'superseded';
      const { rows: [updatedPrev] } = await this.db.query<Record<string, unknown>>(
        `UPDATE ${this.db.schema}.ml_endpoint_model_bindings
         SET binding_status=$4,
             deactivated_by=$5,
             deactivated_at=now()
         WHERE id=$1 AND owner=$2 AND ontology=$3 AND binding_status='active'
         RETURNING *`,
        [currentActive.id, scopeOwner, model.document.id, deactivateStatus, access.actorOwner],
        tx,
      );
      if (!updatedPrev) {
        throw new Conflict('Concurrent endpoint model binding transition detected');
      }
      previousBinding = mapEndpointModelBindingRow(updatedPrev);
    }

    const newBindingId = randomUUID();
    const { rows: [inserted] } = await this.db.query<Record<string, unknown>>(
      `INSERT INTO ${this.db.schema}.ml_endpoint_model_bindings
        (id, owner, ontology, endpoint_id, endpoint_name, endpoint_version,
         model_artifact_id, artifact_digest, model_name, model_version,
         binding_status, previous_binding_id, bundle_digest, apollo_delivery_id, reload_receipt, reason, bound_by)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,'active',$11,$12,$13,$14,$15,$16)
       RETURNING *`,
      [
        newBindingId,
        scopeOwner,
        model.document.id,
        endpointRow.id,
        endpointRow.name,
        endpointRow.version,
        artifact.id,
        artifact.artifactDigest,
        artifact.modelName,
        artifact.modelVersion,
        previousBinding?.id ?? null,
        normalizedBundleDigest,
        normalizedApolloDeliveryId,
        options.reloadReceipt ? JSON.stringify(options.reloadReceipt) : null,
        options.reason ?? null,
        access.actorOwner,
      ],
      tx,
    );
    return {
      binding: mapEndpointModelBindingRow(inserted!),
      previousBinding,
      unchanged: false,
    };
  }

  async register(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<ComputeEndpointRecord> {
    const input = registerComputeEndpointSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const effectiveClassification = combineClassification(
      model.document.classification ?? internalClassification,
      input.classification,
    );
    access.requireDataClassification(effectiveClassification);

    const hasModelBindTarget = Boolean(input.modelArtifactDigest || (input.modelName && input.modelVersion));
    if ((input.modelName && !input.modelVersion && !input.modelArtifactDigest)
      || (!input.modelName && input.modelVersion && !input.modelArtifactDigest)) {
      throw new InvalidInput('Binding a model during registerComputeEndpoint requires modelArtifactDigest or both modelName and modelVersion');
    }
    if (input.bundleDigest && !hasModelBindTarget) {
      throw new InvalidInput('bundleDigest on registerComputeEndpoint requires modelArtifactDigest or (modelName, modelVersion)');
    }
    if (input.apolloDeliveryId && !hasModelBindTarget) {
      throw new InvalidInput('apolloDeliveryId on registerComputeEndpoint requires modelArtifactDigest or (modelName, modelVersion)');
    }

    if (input.kind === 'compute_module' && !input.moduleSpec) {
      throw new InvalidInput('Compute endpoints of kind "compute_module" require a pinned moduleSpec (with ociImage @sha256:...)');
    }
    if (input.kind !== 'compute_module' && input.moduleSpec) {
      throw new InvalidInput('moduleSpec is only supported on compute endpoints of kind "compute_module"');
    }
    if (input.moduleSpec) {
      resolveComputeModuleHealthUrl(input.endpointUrl, input.moduleSpec.healthPath);
    }

    if (FORBIDDEN_HEADERS.has(input.authHeader.toLowerCase())) {
      throw new InvalidInput(`Header "${input.authHeader}" cannot be configured as authHeader`);
    }

    assertValidSchemaDefinition(input.inputSchema, '$.inputSchema');
    assertValidSchemaDefinition(input.outputSchema, '$.outputSchema');

    const parsedUrl = validateHttpJsonUrlBase(input.endpointUrl, this.allowLocalHttp);
    if (!this.allowLocalHttp) {
      await resolveValidatedAddresses(parsedUrl.hostname, this.allowLocalHttp, this.dnsLookup);
    }
    if (input.reloadUrl) {
      const parsedReloadUrl = validateHttpJsonUrlBase(input.reloadUrl, this.allowLocalHttp);
      if (!this.allowLocalHttp) {
        await resolveValidatedAddresses(parsedReloadUrl.hostname, this.allowLocalHttp, this.dnsLookup);
      }
    }
    if (input.healthUrl) {
      const parsedHealthUrl = validateHttpJsonUrlBase(input.healthUrl, this.allowLocalHttp);
      if (!this.allowLocalHttp) {
        await resolveValidatedAddresses(parsedHealthUrl.hostname, this.allowLocalHttp, this.dnsLookup);
      }
    }

    const appliedFunctionNames = await listAppliedFunctionNames(this.db, model.document.id, client);
    const knownFunctions = new Set([
      ...model.resolvedDocument.functionTypes.map(fn => fn.apiName),
      ...appliedFunctionNames,
    ]);
    const boundFunctions = [...new Set(input.boundFunctions)].sort();
    for (const fn of boundFunctions) {
      if (!knownFunctions.has(fn)) {
        throw new InvalidInput(`Bound function "${fn}" does not exist in Ontology "${model.document.id}"`);
      }
    }

    const configDigest = digest({
      ontology: model.document.id,
      name: input.name,
      version: input.version,
      kind: input.kind,
      executionMode: input.executionMode,
      endpointUrl: input.endpointUrl,
      ...(input.reloadUrl !== undefined ? { reloadUrl: input.reloadUrl } : {}),
      ...(input.healthUrl !== undefined ? { healthUrl: input.healthUrl } : {}),
      ...(input.reloadTimeoutMs !== undefined ? { reloadTimeoutMs: input.reloadTimeoutMs } : {}),
      ...(input.requireVerifiedReload ? { requireVerifiedReload: true } : {}),
      secretRef: input.secretRef ?? null,
      authHeader: input.authHeader,
      authPrefix: input.authPrefix,
      timeoutMs: input.timeoutMs,
      maxResponseBytes: input.maxResponseBytes,
      classification: effectiveClassification,
      inputSchema: input.inputSchema,
      outputSchema: input.outputSchema,
      boundFunctions,
      ...(input.moduleSpec ? { moduleSpec: input.moduleSpec } : {}),
    });

    const newId = randomUUID();
    const needsReload = hasModelBindTarget && (Boolean(input.reloadUrl) || Boolean(input.verifyReload) || input.requireVerifiedReload);
    let reloadReceipt: EndpointReloadReceipt | null = null;
    let preflightExpectedBindingId: string | null = null;
    let preflightExistingEndpointId: string | null = null;
    let preflightTargetArtifactDigest: string | null = null;
    let transitionLeaseId: string | null = null;
    let leaseClearedInCommit = false;
    let enforceCas = false;

    try {
      if (needsReload) {
        if (client) {
          throw new Conflict('Two-phase verified model reload cannot run inside a caller-managed database transaction');
        }
        if (!input.reloadUrl) {
          throw new Conflict(
            `Verified model reload is required for compute endpoint "${input.name}@${input.version}" but reloadUrl is not configured`,
          );
        }
        const preflight = await this.db.withOwner(access.actorOwner, () =>
          this.db.transaction(async tx => {
            const existing = (await this.db.query<Record<string, unknown>>(
              `SELECT * FROM ${this.db.schema}.compute_endpoints
               WHERE owner=$1 AND ontology=$2 AND name=$3 AND version=$4`,
              [scopeOwner, model.document.id, input.name, input.version],
              tx,
            )).rows[0];
            let activeBinding: EndpointModelBindingRecord | null = null;
            if (existing) {
              access.requireDataClassification(existing.classification as Classification);
              const activeRow = (await this.db.query<Record<string, unknown>>(
                `SELECT b.*, a.classification AS artifact_classification
                 FROM ${this.db.schema}.ml_endpoint_model_bindings b
                 JOIN ${this.db.schema}.ml_model_artifacts a
                   ON a.id = b.model_artifact_id
                  AND a.owner = b.owner
                  AND a.ontology = b.ontology
                 WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
                 LIMIT 1`,
                [scopeOwner, model.document.id, String(existing.id)],
                tx,
              )).rows[0];
              if (activeRow) {
                access.requireDataClassification((activeRow.artifact_classification as Classification) ?? internalClassification);
                activeBinding = mapEndpointModelBindingRow(activeRow);
                if (String(existing.config_digest) !== configDigest) {
                  throw new Conflict(
                    `Compute endpoint "${input.name}@${input.version}" has an active immutable ModelArtifact binding (${activeBinding.modelName}@${activeBinding.modelVersion}, digest ${activeBinding.artifactDigest.slice(0, 12)}) and cannot be silently overwritten; register a new endpoint version or transition its model binding explicitly`,
                  );
                }
              }
            }
            const targetArtifact = await this.resolveModelArtifactInTx(
              access,
              model,
              {
                artifactDigest: input.modelArtifactDigest,
                modelName: input.modelName,
                modelVersion: input.modelVersion,
              },
              tx,
            );
            const resolvedEndpointId = existing ? String(existing.id) : newId;
            await requireModelBundleEvaluation(this.db, tx, access, model, {
              bundleDigest: input.bundleDigest ?? null,
              artifact: targetArtifact,
              endpoint: { id: resolvedEndpointId, name: input.name, version: input.version },
            });
            const normalizedBundle = input.bundleDigest ? input.bundleDigest.toLowerCase() : null;
            const normalizedApollo = input.apolloDeliveryId ?? null;
            const isUnchanged = Boolean(
              activeBinding
              && activeBinding.modelArtifactId === targetArtifact.id
              && activeBinding.artifactDigest === targetArtifact.artifactDigest
              && activeBinding.bundleDigest === normalizedBundle
              && activeBinding.apolloDeliveryId === normalizedApollo
              && !input.verifyReload,
            );
            let acquiredLeaseId: string | null = null;
            if (existing && !isUnchanged) {
              const leaseTtlMs = this.computeReloadLeaseTtlMs({
                reloadTimeoutMs: input.reloadTimeoutMs ?? null,
                timeoutMs: input.timeoutMs,
              });
              acquiredLeaseId = await this.acquireReloadLeaseInTx(
                scopeOwner,
                model.document.id,
                String(existing.id),
                `${input.name}@${input.version}`,
                leaseTtlMs,
                tx,
              );
            }
            return {
              existingEndpointId: existing ? String(existing.id) : null,
              resolvedEndpointId,
              activeBinding,
              targetArtifact,
              isUnchanged,
              acquiredLeaseId,
              transition: (activeBinding ? 'promote' : 'bind') as 'bind' | 'promote',
            };
          }),
        );
        preflightExistingEndpointId = preflight.existingEndpointId;
        preflightTargetArtifactDigest = preflight.targetArtifact.artifactDigest;
        transitionLeaseId = preflight.acquiredLeaseId;
        if (!preflight.isUnchanged) {
          preflightExpectedBindingId = preflight.activeBinding?.id ?? null;
          enforceCas = true;
          reloadReceipt = await this.executeTwoPhaseReload(
            model,
            {
              id: preflight.resolvedEndpointId,
              rid: foundryComputeEndpointRid(preflight.resolvedEndpointId),
              name: input.name,
              version: input.version,
              reloadUrl: input.reloadUrl ?? null,
              healthUrl: input.healthUrl ?? null,
              reloadTimeoutMs: input.reloadTimeoutMs ?? null,
              timeoutMs: input.timeoutMs,
              maxResponseBytes: input.maxResponseBytes,
              secretRef: input.secretRef ?? null,
              authHeader: input.authHeader,
              authPrefix: input.authPrefix,
            },
            preflight.targetArtifact,
            {
              transition: preflight.transition,
              bundleDigest: input.bundleDigest ? input.bundleDigest.toLowerCase() : null,
              apolloDeliveryId: input.apolloDeliveryId ?? null,
              reloadIdempotencyKey: input.reloadIdempotencyKey,
              expectedBindingId: preflight.activeBinding?.id ?? null,
              expectedBindingSequence: preflight.activeBinding?.sequence ?? null,
              transitionLeaseId: transitionLeaseId ?? randomUUID(),
            },
          );
        }
      }

      const runUpsert = async (tx: Sql) => {
        const existing = (await this.db.query<Record<string, unknown>>(
          `SELECT *,
                  (active_reload_lease_id IS NOT NULL AND active_reload_lease_expires_at > now()) AS lease_active
           FROM ${this.db.schema}.compute_endpoints
           WHERE owner=$1 AND ontology=$2 AND name=$3 AND version=$4
           FOR UPDATE`,
          [scopeOwner, model.document.id, input.name, input.version],
          tx,
        )).rows[0];
        if (existing) {
          access.requireDataClassification(existing.classification as Classification);
          const currentLeaseId = existing.active_reload_lease_id ? String(existing.active_reload_lease_id) : null;
          if (transitionLeaseId) {
            if (currentLeaseId !== transitionLeaseId) {
              throw new Conflict(
                `Compute endpoint "${input.name}@${input.version}" reload transition lease was lost or superseded before commit`,
              );
            }
          } else if (existing.lease_active) {
            throw new Conflict(
              `Compute endpoint "${input.name}@${input.version}" has an active model reload transition in progress (lease ${currentLeaseId}); retry after the transition finishes`,
            );
          }
          const existingActiveBindingRow = (await this.db.query<Record<string, unknown>>(
            `SELECT b.*, a.classification AS artifact_classification
             FROM ${this.db.schema}.ml_endpoint_model_bindings b
             JOIN ${this.db.schema}.ml_model_artifacts a
               ON a.id = b.model_artifact_id
              AND a.owner = b.owner
              AND a.ontology = b.ontology
             WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
             FOR UPDATE OF b`,
            [scopeOwner, model.document.id, String(existing.id)],
            tx,
          )).rows[0];
          if (existingActiveBindingRow) {
            const activeArtifactClass = (existingActiveBindingRow.artifact_classification as Classification) ?? internalClassification;
            const hasActiveClearance = this.hasActiveArtifactClearance(access, activeArtifactClass);
            const activeBinding = mapEndpointModelBindingRow(existingActiveBindingRow);
            if (String(existing.config_digest) !== configDigest) {
              throw new Conflict(
                hasActiveClearance
                  ? `Compute endpoint "${input.name}@${input.version}" has an active immutable ModelArtifact binding (${activeBinding.modelName}@${activeBinding.modelVersion}, digest ${activeBinding.artifactDigest.slice(0, 12)}) and cannot be silently overwritten; register a new endpoint version or transition its model binding explicitly`
                  : `Compute endpoint "${input.name}@${input.version}" has an active immutable ModelArtifact binding and cannot be silently overwritten; register a new endpoint version or transition its model binding explicitly`,
              );
            }
            if (hasModelBindTarget) {
              const targetArtifact = await this.resolveModelArtifactInTx(
                access,
                model,
                {
                  artifactDigest: input.modelArtifactDigest,
                  modelName: input.modelName,
                  modelVersion: input.modelVersion,
                },
                tx,
              );
              const transitionRes = await this.bindEndpointModelInTx(
                access,
                model,
                {
                  id: String(existing.id),
                  name: String(existing.name),
                  version: String(existing.version),
                  classification: existing.classification as Classification,
                },
                targetArtifact,
                {
                  transition: 'promote',
                  bundleDigest: input.bundleDigest ?? null,
                  apolloDeliveryId: input.apolloDeliveryId ?? null,
                  reloadReceipt,
                  verifyReload: Boolean(input.verifyReload),
                  expectedActiveBindingId: preflightExpectedBindingId,
                  enforceCas,
                },
                tx,
              );
              if (transitionLeaseId) {
                await this.db.query(
                  `UPDATE ${this.db.schema}.compute_endpoints
                   SET active_reload_lease_id = NULL,
                       active_reload_lease_expires_at = NULL
                   WHERE id=$1 AND owner=$2 AND ontology=$3 AND active_reload_lease_id=$4`,
                  [String(existing.id), scopeOwner, model.document.id, transitionLeaseId],
                  tx,
                );
              }
              return mapEndpointRow(existing, bindingToActiveSummary(transitionRes.binding));
            }
            if (transitionLeaseId) {
              await this.db.query(
                `UPDATE ${this.db.schema}.compute_endpoints
                 SET active_reload_lease_id = NULL,
                     active_reload_lease_expires_at = NULL
                 WHERE id=$1 AND owner=$2 AND ontology=$3 AND active_reload_lease_id=$4`,
                [String(existing.id), scopeOwner, model.document.id, transitionLeaseId],
                tx,
              );
            }
            const visibleSummary = this.hasActiveArtifactClearance(access, activeArtifactClass)
              ? bindingToActiveSummary(activeBinding)
              : null;
            return mapEndpointRow(existing, visibleSummary);
          }
        }

        const { rows: [row] } = await this.db.query(
          `INSERT INTO ${this.db.schema}.compute_endpoints
            (id, owner, ontology, name, version, kind, execution_mode, endpoint_url,
             reload_url, health_url, reload_timeout_ms, require_verified_reload,
             secret_ref, auth_header, auth_prefix, timeout_ms, max_response_bytes, classification,
             input_schema, output_schema, bound_functions, module_spec, config_digest, status, created_by)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,'active',$24)
           ON CONFLICT (owner, ontology, name, version) DO UPDATE SET
             kind=excluded.kind,
             execution_mode=excluded.execution_mode,
             endpoint_url=excluded.endpoint_url,
             reload_url=excluded.reload_url,
             health_url=excluded.health_url,
             reload_timeout_ms=excluded.reload_timeout_ms,
             require_verified_reload=excluded.require_verified_reload,
             active_reload_lease_id=NULL,
             active_reload_lease_expires_at=NULL,
             secret_ref=excluded.secret_ref,
             auth_header=excluded.auth_header,
             auth_prefix=excluded.auth_prefix,
             timeout_ms=excluded.timeout_ms,
             max_response_bytes=excluded.max_response_bytes,
             classification=excluded.classification,
             input_schema=excluded.input_schema,
             output_schema=excluded.output_schema,
             bound_functions=excluded.bound_functions,
             module_spec=excluded.module_spec,
             config_digest=excluded.config_digest,
             updated_at=now()
           RETURNING *`,
          [
            newId,
            scopeOwner,
            model.document.id,
            input.name,
            input.version,
            input.kind,
            input.executionMode,
            input.endpointUrl,
            input.reloadUrl ?? null,
            input.healthUrl ?? null,
            input.reloadTimeoutMs ?? null,
            input.requireVerifiedReload,
            input.secretRef ?? null,
            input.authHeader,
            input.authPrefix,
            input.timeoutMs,
            input.maxResponseBytes,
            JSON.stringify(effectiveClassification),
            JSON.stringify(input.inputSchema),
            JSON.stringify(input.outputSchema),
            JSON.stringify(boundFunctions),
            input.moduleSpec ? JSON.stringify(input.moduleSpec) : null,
            configDigest,
            access.actorOwner,
          ],
          tx,
        );
        if (hasModelBindTarget) {
          const targetArtifact = await this.resolveModelArtifactInTx(
            access,
            model,
            {
              artifactDigest: input.modelArtifactDigest,
              modelName: input.modelName,
              modelVersion: input.modelVersion,
            },
            tx,
          );
          const transitionRes = await this.bindEndpointModelInTx(
            access,
            model,
            {
              id: String(row!.id),
              name: String(row!.name),
              version: String(row!.version),
              classification: row!.classification as Classification,
            },
            targetArtifact,
            {
              transition: 'bind',
              bundleDigest: input.bundleDigest ?? null,
              apolloDeliveryId: input.apolloDeliveryId ?? null,
              reloadReceipt,
              verifyReload: Boolean(input.verifyReload),
              expectedActiveBindingId: preflightExpectedBindingId,
              enforceCas,
            },
            tx,
          );
          return mapEndpointRow(row!, bindingToActiveSummary(transitionRes.binding));
        }
        return mapEndpointRow(row!, null);
      };
      try {
        const result = await this.db.withOwner(access.actorOwner, () =>
          client ? runUpsert(client) : this.db.transaction(runUpsert),
        );
        leaseClearedInCommit = true;
        return result;
      } catch (commitErr) {
        if (reloadReceipt && preflightExistingEndpointId && preflightTargetArtifactDigest) {
          await this.compensateAfterPhase4Abort(
            access,
            model,
            preflightExistingEndpointId,
            preflightTargetArtifactDigest,
            transitionLeaseId,
            commitErr,
          );
        }
        throw commitErr;
      }
    } finally {
      if (transitionLeaseId && preflightExistingEndpointId && !leaseClearedInCommit) {
        await this.releaseReloadLease(access, model, preflightExistingEndpointId, transitionLeaseId);
      }
    }
  }

  async probeEndpoint(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeEndpointProbeResult> {
    const input = probeComputeEndpointSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const lookupTarget = {
      endpointId: input.endpointId,
      name: input.endpointName ?? input.name,
      version: input.endpointVersion ?? input.version,
    };
    let endpointRow: Record<string, unknown> | undefined;
    if (lookupTarget.endpointId) {
      endpointRow = (await this.db.withOwner(access.actorOwner, () =>
        this.db.query<Record<string, unknown>>(
          `${this.endpointSelectSql()} WHERE e.id=$1 AND e.owner=$2 AND e.ontology=$3`,
          [lookupTarget.endpointId, scopeOwner, model.document.id],
          client,
        ),
      )).rows[0];
      if (!endpointRow) throw new NotFound('Compute endpoint not found');
    } else {
      const params: unknown[] = [scopeOwner, model.document.id, lookupTarget.name];
      let sql = `${this.endpointSelectSql()} WHERE e.owner=$1 AND e.ontology=$2 AND e.name=$3`;
      if (lookupTarget.version) {
        params.push(lookupTarget.version);
        sql += ` AND e.version=$${params.length}`;
      } else {
        sql += ` ORDER BY CASE WHEN e.status='active' THEN 0 ELSE 1 END, e.updated_at DESC, e.version DESC`;
      }
      sql += ' LIMIT 1';
      endpointRow = (await this.db.withOwner(access.actorOwner, () =>
        this.db.query<Record<string, unknown>>(sql, params, client),
      )).rows[0];
      if (!endpointRow) {
        throw new NotFound(
          lookupTarget.version
            ? `Compute endpoint "${lookupTarget.name}@${lookupTarget.version}" not found`
            : `Compute endpoint "${lookupTarget.name}" not found`,
        );
      }
    }
    const rawEndpoint = mapEndpointRow(endpointRow);
    access.requireDataClassification(rawEndpoint.classification);
    if (lookupTarget.endpointId) {
      if (lookupTarget.name && rawEndpoint.name !== lookupTarget.name) {
        throw new InvalidInput(`Compute endpoint ${lookupTarget.endpointId} name "${rawEndpoint.name}" does not match requested "${lookupTarget.name}"`);
      }
      if (lookupTarget.version && rawEndpoint.version !== lookupTarget.version) {
        throw new InvalidInput(`Compute endpoint ${lookupTarget.endpointId} version "${rawEndpoint.version}" does not match requested "${lookupTarget.version}"`);
      }
    }
    const activeArtifactClass = endpointRow.active_binding_id
      ? ((endpointRow.active_artifact_classification as Classification | null | undefined) ?? internalClassification)
      : null;
    const hasArtifactClearance = this.hasActiveArtifactClearance(access, activeArtifactClass);
    const endpoint = hasArtifactClearance ? rawEndpoint : mapEndpointRow(endpointRow, null);
    const canViewRawResponse = hasArtifactClearance
      && access.canWriteScope(scopeOwner)
      && access.allows({ ontology: model.document.id, permission: 'edit_definition', resource: model.document.id });

    if (endpoint.kind === 'compute_module' && endpoint.moduleSpec && !endpoint.healthUrl) {
      const resolvedHealthUrl = resolveComputeModuleHealthUrl(endpoint.endpointUrl, endpoint.moduleSpec.healthPath);
      const startedAt = Date.now();
      const modHealth = await this.moduleRunner.healthCheck(endpoint, endpoint.moduleSpec);
      return {
        endpointId: endpoint.id,
        endpointRid: endpoint.rid,
        endpointName: endpoint.name,
        endpointVersion: endpoint.version,
        healthUrl: resolvedHealthUrl,
        reachable: true,
        healthy: modHealth.healthy,
        statusCode: modHealth.healthy ? 200 : 503,
        durationMs: Math.max(0, Date.now() - startedAt),
        expectedArtifactDigest: hasArtifactClearance ? (endpoint.activeModelBinding?.artifactDigest ?? null) : null,
        reportedArtifactDigest: null,
        headerArtifactDigest: null,
        bodyArtifactDigest: null,
        activeBindingId: hasArtifactClearance ? (endpoint.activeModelBinding?.bindingId ?? null) : null,
        digestParity: 'unbound',
        digestMatched: null,
        responseBody: canViewRawResponse ? (modHealth.details ?? null) : null,
        error: modHealth.healthy ? null : 'Compute module health check reported unhealthy',
        probedAt: new Date().toISOString(),
      };
    }
    if (!endpoint.healthUrl) {
      throw new Conflict(`Compute endpoint "${endpoint.name}@${endpoint.version}" has no healthUrl configured`);
    }
    const parsedHealthUrl = validateHttpJsonUrlBase(endpoint.healthUrl, this.allowLocalHttp);
    const headers = await this.resolveEndpointAuthHeaders(endpoint, {
      'x-mdn-ontology': model.document.id,
      'x-mdn-compute-endpoint-rid': endpoint.rid,
    });
    const timeoutMs = input.timeoutMs ?? endpoint.reloadTimeoutMs ?? endpoint.timeoutMs;
    const expectedArtifactDigest = hasArtifactClearance ? (endpoint.activeModelBinding?.artifactDigest ?? null) : null;
    const activeBindingId = hasArtifactClearance ? (endpoint.activeModelBinding?.bindingId ?? null) : null;

    const startedAt = Date.now();
    let resp: PinnedHttpResponse;
    try {
      resp = await pinnedHttpGetJson(parsedHealthUrl, headers, {
        timeoutMs,
        maxBytes: endpoint.maxResponseBytes,
        allowLocalHttp: this.allowLocalHttp,
        dnsLookup: this.dnsLookup,
      });
    } catch (err) {
      if (err instanceof InvalidInput) throw err;
      if (err instanceof ComputeTransportError && err.cause instanceof InvalidInput) throw err.cause;
      return {
        endpointId: endpoint.id,
        endpointRid: endpoint.rid,
        endpointName: endpoint.name,
        endpointVersion: endpoint.version,
        healthUrl: endpoint.healthUrl,
        reachable: false,
        healthy: false,
        statusCode: null,
        durationMs: Math.max(0, Date.now() - startedAt),
        probedAt: new Date().toISOString(),
        expectedArtifactDigest,
        reportedArtifactDigest: null,
        headerArtifactDigest: null,
        bodyArtifactDigest: null,
        digestParity: expectedArtifactDigest ? 'unreported' : 'unbound',
        digestMatched: expectedArtifactDigest ? false : null,
        activeBindingId,
        responseBody: null,
        error: err instanceof Error ? err.message : String(err),
      };
    }

    const durationMs = Math.max(0, Date.now() - startedAt);
    const text = resp.body.toString('utf8').trim();
    let responseBody: Record<string, unknown> | null = null;
    let error: string | null = null;
    if (text.length > 0) {
      try {
        const parsed = JSON.parse(text);
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          responseBody = parsed as Record<string, unknown>;
        }
      } catch (parseErr) {
        error = `Health endpoint returned invalid JSON: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`;
      }
    }

    const statusOk = resp.statusCode >= 200 && resp.statusCode < 300;
    if (!statusOk && !error) {
      error = `Health endpoint responded with HTTP ${resp.statusCode}`;
    }
    const bodyHealthy = error === null && isHealthBodyHealthy(responseBody);
    const healthy = statusOk && bodyHealthy;
    const digestInfo = extractReportedModelDigest(responseBody, resp.headers);
    if (hasArtifactClearance && digestInfo.conflict && !error) {
      error = 'Health endpoint reported conflicting active model digests in body and x-mdn-active-model-digest header';
    }

    let digestParity: ComputeEndpointProbeResult['digestParity'];
    let digestMatched: boolean | null;
    if (!hasArtifactClearance || !expectedArtifactDigest) {
      digestParity = 'unbound';
      digestMatched = null;
    } else if (digestInfo.conflict) {
      digestParity = 'mismatch';
      digestMatched = false;
    } else if (!digestInfo.reportedDigest) {
      digestParity = 'unreported';
      digestMatched = false;
    } else if (digestInfo.reportedDigest === expectedArtifactDigest) {
      digestParity = 'matched';
      digestMatched = true;
    } else {
      digestParity = 'mismatch';
      digestMatched = false;
    }

    return {
      endpointId: endpoint.id,
      endpointRid: endpoint.rid,
      endpointName: endpoint.name,
      endpointVersion: endpoint.version,
      healthUrl: endpoint.healthUrl,
      reachable: true,
      healthy,
      statusCode: resp.statusCode,
      durationMs,
      probedAt: new Date().toISOString(),
      expectedArtifactDigest,
      reportedArtifactDigest: hasArtifactClearance ? digestInfo.reportedDigest : null,
      headerArtifactDigest: hasArtifactClearance ? digestInfo.headerDigest : null,
      bodyArtifactDigest: hasArtifactClearance ? digestInfo.bodyDigest : null,
      digestParity,
      digestMatched,
      activeBindingId,
      responseBody: canViewRawResponse ? responseBody : null,
      error,
    };
  }

  async list(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<ComputeEndpointRecord[]> {
    const input = listComputeEndpointsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `${this.endpointSelectSql()} WHERE e.owner=$1 AND e.ontology=$2`;
    if (input.kind) {
      params.push(input.kind);
      sql += ` AND e.kind=$${params.length}`;
    }
    if (input.status) {
      params.push(input.status);
      sql += ` AND e.status=$${params.length}`;
    }
    if (input.name) {
      params.push(input.name);
      sql += ` AND e.name=$${params.length}`;
    }
    sql += ' ORDER BY e.name, e.version';

    const { rows } = await this.db.withOwner(access.actorOwner, () => this.db.query(sql, params, client));
    return rows
      .filter(r => {
        try {
          access.requireDataClassification(r.classification as Classification);
          return true;
        } catch {
          return false;
        }
      })
      .map(r => this.mapAuthorizedEndpointRow(access, r))
      .slice(0, input.limit);
  }

  async get(access: Access, model: PublishedOntology, endpointId: string, client?: Sql): Promise<ComputeEndpointRecord> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `${this.endpointSelectSql()} WHERE e.id=$1 AND e.owner=$2 AND e.ontology=$3`,
        [endpointId, scopeOwner, model.document.id],
        client,
      ),
    );
    if (!row) throw new NotFound('Compute endpoint not found');
    access.requireDataClassification(row.classification as Classification);
    return this.mapAuthorizedEndpointRow(access, row);
  }

  async resolveEndpoint(
    access: Access,
    model: PublishedOntology,
    target: { endpointId?: string; name?: string; version?: string },
    client?: Sql,
  ): Promise<ComputeEndpointRecord> {
    if (target.endpointId) {
      const ep = await this.get(access, model, target.endpointId, client);
      if (target.name && ep.name !== target.name) {
        throw new InvalidInput(`Compute endpoint ${target.endpointId} name "${ep.name}" does not match requested "${target.name}"`);
      }
      if (target.version && ep.version !== target.version) {
        throw new InvalidInput(`Compute endpoint ${target.endpointId} version "${ep.version}" does not match requested "${target.version}"`);
      }
      return ep;
    }
    if (!target.name) {
      throw new InvalidInput('Compute endpoint lookup requires endpointId or name');
    }
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const params: unknown[] = [scopeOwner, model.document.id, target.name];
    let sql = `${this.endpointSelectSql()} WHERE e.owner=$1 AND e.ontology=$2 AND e.name=$3`;
    if (target.version) {
      params.push(target.version);
      sql += ` AND e.version=$${params.length}`;
    } else {
      sql += ` ORDER BY CASE WHEN e.status='active' THEN 0 ELSE 1 END, e.updated_at DESC, e.version DESC`;
    }
    sql += ' LIMIT 1';
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () => this.db.query(sql, params, client));
    if (!row) {
      throw new NotFound(
        target.version
          ? `Compute endpoint "${target.name}@${target.version}" not found`
          : `Compute endpoint "${target.name}" not found`,
      );
    }
    access.requireDataClassification(row.classification as Classification);
    return this.mapAuthorizedEndpointRow(access, row);
  }

  /**
   * Builds a governed `context.compute` bridge scoped to a single Ontology Function invocation,
   * enforcing RLS, classification, `boundFunctions`, secretRef auth, SSRF protection, and audit-trace emission.
   */
  createFunctionComputeBridge(
    access: Access,
    model: PublishedOntology,
    functionName: string,
    audit?: ComputeInvokeAuditOptions,
  ): FunctionComputeBridge {
    const invokeImpl = async (
      arg0: FunctionComputeInvokeRequest | string,
      arg1?: Record<string, unknown>,
      arg2?: { version?: string; idempotencyKey?: string },
    ): Promise<ComputeInvocationRecord> => {
      let request: FunctionComputeInvokeRequest;
      if (typeof arg0 === 'string') {
        const trimmed = arg0.trim();
        if (!trimmed) {
          throw new InvalidInput('Compute endpoint name or ID must be a non-empty string');
        }
        if (!arg1 || typeof arg1 !== 'object' || Array.isArray(arg1)) {
          throw new InvalidInput('Compute endpoint input must be a JSON object');
        }
        request = UUID_RE.test(trimmed)
          ? { endpointId: trimmed, input: arg1, ...(arg2?.version ? { version: arg2.version } : {}), ...(arg2?.idempotencyKey ? { idempotencyKey: arg2.idempotencyKey } : {}) }
          : { name: trimmed, input: arg1, ...(arg2?.version ? { version: arg2.version } : {}), ...(arg2?.idempotencyKey ? { idempotencyKey: arg2.idempotencyKey } : {}) };
      } else if (arg0 && typeof arg0 === 'object' && !Array.isArray(arg0)) {
        request = arg0;
      } else {
        throw new InvalidInput('compute.invoke requires a request object or (endpointName, input)');
      }
      return this.invoke(
        access,
        model,
        {
          ...(request.endpointId ? { endpointId: request.endpointId } : {}),
          ...(request.name ? { name: request.name } : {}),
          ...(request.version ? { version: request.version } : {}),
          functionName,
          input: request.input,
          ...(request.idempotencyKey ? { idempotencyKey: request.idempotencyKey } : {}),
        },
        undefined,
        { ...audit, recordTrace: true },
      );
    };
    return Object.freeze({
      invoke: invokeImpl as FunctionComputeBridge['invoke'],
    });
  }

  async setStatus(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeEndpointRecord> {
    const input = setComputeEndpointStatusSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const runUpdate = async (tx: Sql) => {
      const existing = (await this.db.query<{ classification: Classification }>(
        `SELECT classification FROM ${this.db.schema}.compute_endpoints
         WHERE id=$1 AND owner=$2 AND ontology=$3
         FOR UPDATE`,
        [input.endpointId, scopeOwner, model.document.id],
        tx,
      )).rows[0];
      if (!existing) throw new NotFound('Compute endpoint not found');
      access.requireDataClassification(existing.classification);
      const { rows: [row] } = await this.db.query(
        `UPDATE ${this.db.schema}.compute_endpoints
         SET status=$4, updated_at=now()
         WHERE id=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [input.endpointId, scopeOwner, model.document.id, input.status],
        tx,
      );
      if (!row) throw new NotFound('Compute endpoint not found');
      const activeBindingRow = (await this.db.query<Record<string, unknown>>(
        `SELECT b.*, a.classification AS artifact_classification
         FROM ${this.db.schema}.ml_endpoint_model_bindings b
         JOIN ${this.db.schema}.ml_model_artifacts a
           ON a.id = b.model_artifact_id
          AND a.owner = b.owner
          AND a.ontology = b.ontology
         WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
         LIMIT 1`,
        [scopeOwner, model.document.id, input.endpointId],
        tx,
      )).rows[0];
      const activeSummary = activeBindingRow
        && this.hasActiveArtifactClearance(access, (activeBindingRow.artifact_classification as Classification) ?? internalClassification)
        ? bindingToActiveSummary(mapEndpointModelBindingRow(activeBindingRow))
        : null;
      return mapEndpointRow(row, activeSummary);
    };
    return this.db.withOwner(access.actorOwner, () => (client ? runUpdate(client) : this.db.transaction(runUpdate)));
  }

  async invoke(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
    audit?: ComputeInvokeAuditOptions,
  ): Promise<InvokeComputeResult> {
    const input = invokeComputeEndpointSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    // Snapshot caller's read-taint BEFORE resolveEndpoint observes destination endpoint/artifact metadata.
    const callerExportedClassification = access.exportedClassification();

    const ep = await this.resolveEndpoint(
      access,
      model,
      { endpointId: input.endpointId, name: input.name, version: input.version },
      client,
    );
    if (ep.status !== 'active') {
      throw new Conflict(`Compute endpoint "${ep.name}@${ep.version}" is ${ep.status} and cannot be invoked`);
    }

    if (input.functionName) {
      if (!ep.boundFunctions.includes(input.functionName)) {
        throw new Conflict(`Compute endpoint "${ep.name}" is not bound to function "${input.functionName}"`);
      }
      const hasExecGrant = access.allows({
        ontology: model.document.id,
        permission: 'execute_function',
        resource: `${model.document.id}/function/${input.functionName}`,
      });
      if (model.functions.has(input.functionName) || hasExecGrant) {
        access.require(model.document.id, 'execute_function', `${model.document.id}/function/${input.functionName}`);
      } else {
        // Dynamically applied FDE component functions may be executed by authorized editors/admins or explicit grantees.
        access.require(model.document.id, 'edit_definition', model.document.id);
      }
    } else {
      access.require(model.document.id, 'edit_definition', model.document.id);
    }

    // Validate input payload against ep.inputSchema BEFORE persisting intent or calling HTTP!
    validateComputeJsonSchema(ep.inputSchema, input.input, 'input');

    const parsedUrl = validateHttpJsonUrlBase(ep.endpointUrl, this.allowLocalHttp);
    const invocationId = randomUUID();
    const headers: Record<string, string> = {
      'x-mdn-ontology': model.document.id,
      'x-mdn-compute-endpoint-rid': ep.rid,
      'x-mdn-compute-invocation-id': invocationId,
    };
    if (input.idempotencyKey) {
      headers['x-idempotency-key'] = input.idempotencyKey;
    }
    if (ep.secretRef) {
      if (!this.secrets) {
        throw new Conflict(`Compute endpoint "${ep.name}" requires secretRef "${ep.secretRef}" but no secret resolver is configured`);
      }
      const secretVal = await this.secrets.get(ep.secretRef);
      if (!secretVal) {
        throw new Conflict(`Secret "${ep.secretRef}" for compute endpoint "${ep.name}" could not be resolved`);
      }
      headers[ep.authHeader] = `${ep.authPrefix}${secretVal}`;
    }

    const inputDigest = digest(input.input);

    // 0. Check idempotent replay before reserving budget or mutating DB state.
    if (input.idempotencyKey) {
      const existingRow = await this.db.withOwner(access.actorOwner, async () =>
        (await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.compute_invocations
           WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3 AND idempotency_key=$4`,
          [scopeOwner, model.document.id, ep.id, input.idempotencyKey],
          client,
        )).rows[0],
      );
      if (existingRow) {
        const existing = mapInvocationRow(existingRow);
        access.requireDataClassification(existing.classification);
        if (existing.inputDigest !== inputDigest || existing.functionName !== (input.functionName ?? null)) {
          throw new Conflict('Idempotency key already used with different input');
        }
        return existing;
      }
    }

    // Resolve optional traffic split (primary/canary weighted serving + shadow mirroring)
    const activeTrafficSplit = ep.trafficSplit ?? null;
    const servingRoutes = (activeTrafficSplit?.routes ?? []).filter(
      r => r.role === 'primary' || r.role === 'canary',
    );
    const shadowRoutes = (activeTrafficSplit?.routes ?? []).filter(r => r.role === 'shadow');
    const configuredKeyVal = activeTrafficSplit?.routingKeyField
      ? readNestedKey(input.input, activeTrafficSplit.routingKeyField)
      : undefined;
    const routingSeed = input.routingKey
      ?? (configuredKeyVal !== undefined && configuredKeyVal !== null && String(configuredKeyVal).length > 0
        ? String(configuredKeyVal)
        : undefined)
      ?? input.idempotencyKey
      ?? invocationId;
    let selectedServingRoute: EndpointTrafficRoute | null = null;
    if (servingRoutes.length > 0) {
      const bucket = routingBucket(routingSeed);
      let cumulative = 0;
      for (const route of servingRoutes) {
        cumulative += route.weight;
        if (bucket < cumulative) {
          selectedServingRoute = route;
          break;
        }
      }
      selectedServingRoute ??= servingRoutes[servingRoutes.length - 1]!;
    }
    const selectedTrafficRole: TrafficSplitRole | null = selectedServingRoute?.role ?? null;
    const dispatchUrl = selectedServingRoute?.endpointUrl
      ? validateHttpJsonUrlBase(selectedServingRoute.endpointUrl, this.allowLocalHttp)
      : parsedUrl;
    if (selectedTrafficRole) {
      headers['x-mdn-traffic-role'] = selectedTrafficRole;
    }

    const previewModel = selectedServingRoute
      ? `${selectedServingRoute.modelName}@${selectedServingRoute.modelVersion}`
      : ep.activeModelBinding
        ? `${ep.activeModelBinding.modelName}@${ep.activeModelBinding.modelVersion}`
        : `${ep.name}@${ep.version}`;
    const clearanceModelId = (name: string, version: string) => `${name}:${version}`;
    const previewClearanceModel = selectedServingRoute
      ? clearanceModelId(selectedServingRoute.modelName, selectedServingRoute.modelVersion)
      : ep.activeModelBinding
        ? clearanceModelId(ep.activeModelBinding.modelName, ep.activeModelBinding.modelVersion)
        : clearanceModelId(ep.name, ep.version);
    if (!allowsClassification(ep.classification, callerExportedClassification)) {
      throw new ModelEgressDenied();
    }
    if (ep.kind === 'llm_model') {
      const llmDecision = await new ModelEgress(
        this.db,
        scopeOwner,
        previewClearanceModel,
        ep.name,
        this.modelEgress,
      ).decide(combineClassification(ep.classification, callerExportedClassification), true);
      if (!llmDecision.allowed) {
        throw new ModelEgressDenied();
      }
    }
    await access.refresh(client);
    if (!(await access.canDisclose(access.requirements()))) {
      throw new PermissionDenied('Result permissions changed');
    }

    const estimatedInputTokens = estimateTokensFromUnknown(input.input);
    const budgetIdempotencyKey = input.idempotencyKey
      ? `foundry:compute_registry:${scopeOwner}:${model.document.id}:${ep.id}:${input.idempotencyKey}`
      : `foundry:compute_registry:${invocationId}`;

    // 0b. Enforce unified fail-closed ModelEgress boundary (AiBudgetGate -> Agents Ledger reserve) BEFORE intent/HTTP egress!
    const egressSession = await this.modelEgress.begin({
      route: 'compute_registry',
      provider: ep.name,
      model: previewModel,
      owner: scopeOwner,
      ontologyId: model.document.id,
      stepId: input.functionName ?? ep.name,
      actorId: access.actorOwner,
      agentId: `compute:${ep.name}`,
      runId: audit?.taskId ?? audit?.requestId ?? invocationId,
      idempotencyKey: budgetIdempotencyKey,
      estimate: {
        input_tokens: estimatedInputTokens,
        max_output_tokens: 1024,
        estimated_cost_microusd: estimateCostMicrousd(estimatedInputTokens, 1024),
      },
      operation: input.functionName ?? ep.name,
    });

    try {
      // 1. Persist intent atomically with any active immutable EndpointModelBinding (or selected traffic route) BEFORE any outbound HTTP call!
      const persistIntent = async (tx: Sql): Promise<{
        replay?: ComputeInvocationRecord;
        requestPayload?: Record<string, unknown>;
        boundModel?: { bindingId: string | null; artifactDigest: string; modelName: string; modelVersion: string } | null;
      }> => {
        let effectiveInvocationClassification = ep.classification;
        let boundModel: { bindingId: string | null; artifactDigest: string; modelName: string; modelVersion: string } | null = null;
        let hasTargetArtifactRow = false;

        if (selectedServingRoute) {
          const routeArtifactRow = (await this.db.query<Record<string, unknown>>(
            `SELECT id, artifact_digest, model_name, model_version, classification
             FROM ${this.db.schema}.ml_model_artifacts
             WHERE owner=$1 AND ontology=$2 AND id=$3
             LIMIT 1`,
            [scopeOwner, model.document.id, selectedServingRoute.artifactId],
            tx,
          )).rows[0];
          if (!routeArtifactRow) {
            throw new Conflict(`Traffic split target artifact ${selectedServingRoute.artifactId} no longer exists`);
          }
          hasTargetArtifactRow = true;
          const artifactClassification = (routeArtifactRow.classification as Classification) ?? internalClassification;
          access.requireDataClassification(artifactClassification);
          effectiveInvocationClassification = combineClassification(ep.classification, artifactClassification);
          access.requireDataClassification(effectiveInvocationClassification);
          boundModel = {
            bindingId: null,
            artifactDigest: String(routeArtifactRow.artifact_digest).toLowerCase(),
            modelName: String(routeArtifactRow.model_name),
            modelVersion: String(routeArtifactRow.model_version),
          };
        } else {
          const activeBindingRow = (await this.db.query<Record<string, unknown>>(
            `SELECT b.id, b.artifact_digest, b.model_name, b.model_version, a.classification AS artifact_classification
             FROM ${this.db.schema}.ml_endpoint_model_bindings b
             JOIN ${this.db.schema}.ml_model_artifacts a
               ON a.id = b.model_artifact_id
              AND a.owner = b.owner
              AND a.ontology = b.ontology
             WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
             LIMIT 1`,
            [scopeOwner, model.document.id, ep.id],
            tx,
          )).rows[0];
          if (activeBindingRow) {
            hasTargetArtifactRow = true;
            const artifactClassification = (activeBindingRow.artifact_classification as Classification) ?? internalClassification;
            access.requireDataClassification(artifactClassification);
            effectiveInvocationClassification = combineClassification(ep.classification, artifactClassification);
            access.requireDataClassification(effectiveInvocationClassification);
            boundModel = {
              bindingId: String(activeBindingRow.id),
              artifactDigest: String(activeBindingRow.artifact_digest).toLowerCase(),
              modelName: String(activeBindingRow.model_name),
              modelVersion: String(activeBindingRow.model_version),
            };
          }
        }
        if (ep.kind === 'llm_model') {
          const effectiveClearanceModel = boundModel
            ? clearanceModelId(boundModel.modelName, boundModel.modelVersion)
            : clearanceModelId(ep.name, ep.version);
          if (effectiveClearanceModel !== previewClearanceModel || hasTargetArtifactRow) {
            const boundDecision = await new ModelEgress(
              this.db,
              scopeOwner,
              effectiveClearanceModel,
              ep.name,
              this.modelEgress,
            ).decide(combineClassification(effectiveInvocationClassification, callerExportedClassification), true);
            if (!boundDecision.allowed) {
              throw new ModelEgressDenied();
            }
          }
        }
        const requestPayload: Record<string, unknown> = {
          invocationId,
          ontology: model.document.id,
          ontologyRelease: model.release,
          endpointRid: ep.rid,
          functionName: input.functionName ?? null,
          executionMode: ep.executionMode,
          ...(selectedTrafficRole ? { trafficRole: selectedTrafficRole } : {}),
          ...(boundModel
            ? {
                modelArtifactDigest: boundModel.artifactDigest,
                modelName: boundModel.modelName,
                modelVersion: boundModel.modelVersion,
              }
            : {}),
          input: input.input,
        };

        if (input.idempotencyKey) {
          const inserted = await this.db.query<Record<string, unknown>>(
            `INSERT INTO ${this.db.schema}.compute_invocations
              (id, owner, ontology, endpoint_id, endpoint_rid, function_name, status,
               classification, input_digest, output_schema, endpoint_config_digest, idempotency_key,
               model_artifact_digest, model_name, model_version, model_binding_id, traffic_role,
               budget_reservation_id, request_payload, duration_ms, actor)
             VALUES ($1,$2,$3,$4,$5,$6,'pending',$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,0,$19)
             ON CONFLICT (owner, ontology, endpoint_id, idempotency_key) WHERE idempotency_key IS NOT NULL
             DO NOTHING
             RETURNING *`,
            [
              invocationId,
              scopeOwner,
              model.document.id,
              ep.id,
              ep.rid,
              input.functionName ?? null,
              JSON.stringify(effectiveInvocationClassification),
              inputDigest,
              JSON.stringify(ep.outputSchema),
              ep.configDigest,
              input.idempotencyKey,
              boundModel?.artifactDigest ?? null,
              boundModel?.modelName ?? null,
              boundModel?.modelVersion ?? null,
              boundModel?.bindingId ?? null,
              selectedTrafficRole,
              egressSession.reservation?.reservation_id ?? null,
              JSON.stringify(requestPayload),
              access.actorOwner,
            ],
            tx,
          );
          if (!inserted.rows[0]) {
            const existingRow = (
              await this.db.query<Record<string, unknown>>(
                `SELECT * FROM ${this.db.schema}.compute_invocations
                 WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3 AND idempotency_key=$4`,
                [scopeOwner, model.document.id, ep.id, input.idempotencyKey],
                tx,
              )
            ).rows[0];
            if (!existingRow) {
              throw new Conflict('Concurrent idempotency claim could not be resolved');
            }
            const existing = mapInvocationRow(existingRow);
            access.requireDataClassification(existing.classification);
            if (existing.inputDigest !== inputDigest || existing.functionName !== (input.functionName ?? null)) {
              throw new Conflict('Idempotency key already used with different input');
            }
            return { replay: existing };
          }
          return { requestPayload, boundModel };
        }

        await this.db.query(
          `INSERT INTO ${this.db.schema}.compute_invocations
            (id, owner, ontology, endpoint_id, endpoint_rid, function_name, status,
             classification, input_digest, output_schema, endpoint_config_digest, idempotency_key,
             model_artifact_digest, model_name, model_version, model_binding_id, traffic_role,
             budget_reservation_id, request_payload, duration_ms, actor)
           VALUES ($1,$2,$3,$4,$5,$6,'pending',$7,$8,$9,$10,NULL,$11,$12,$13,$14,$15,$16,$17,0,$18)`,
          [
            invocationId,
            scopeOwner,
            model.document.id,
            ep.id,
            ep.rid,
            input.functionName ?? null,
            JSON.stringify(effectiveInvocationClassification),
            inputDigest,
            JSON.stringify(ep.outputSchema),
            ep.configDigest,
            boundModel?.artifactDigest ?? null,
            boundModel?.modelName ?? null,
            boundModel?.modelVersion ?? null,
            boundModel?.bindingId ?? null,
            selectedTrafficRole,
            egressSession.reservation?.reservation_id ?? null,
            JSON.stringify(requestPayload),
            access.actorOwner,
          ],
          tx,
        );
        return { requestPayload, boundModel };
      };

      const intentOutcome = await this.db.withOwner(access.actorOwner, () =>
        client ? persistIntent(client) : this.db.transaction(persistIntent),
      );
      if (intentOutcome.replay) {
        await egressSession.cancel('idempotent_replay');
        return intentOutcome.replay;
      }
      if (intentOutcome.boundModel) {
        headers['x-mdn-model-artifact-digest'] = intentOutcome.boundModel.artifactDigest;
        headers['x-mdn-model-name'] = intentOutcome.boundModel.modelName;
        headers['x-mdn-model-version'] = intentOutcome.boundModel.modelVersion;
      }
      const requestBody = Buffer.from(JSON.stringify(intentOutcome.requestPayload!), 'utf8');

      // 1b. Pre-send dispatch fence (fail-closed BEFORE outbound provider HTTP call -> releases as unsent on error).
      try {
        await egressSession.markDispatching();
      } catch (dispatchErr) {
        const dispatchMsg = dispatchErr instanceof Error ? dispatchErr.message : String(dispatchErr);
        const nextStatus = dispatchErr instanceof OutcomeUnknownError ? 'unknown' : 'failed';
        await this.db.withOwner(access.actorOwner, () =>
          this.db.query(
            `UPDATE ${this.db.schema}.compute_invocations
             SET status=$5, error=$4, completed_at=CASE WHEN $5='failed' THEN clock_timestamp() ELSE NULL END
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND status='pending'`,
            [invocationId, scopeOwner, model.document.id, dispatchMsg, nextStatus],
            client,
          ),
        ).catch(() => {});
        throw dispatchErr;
      }

      // 2. Dispatch HTTP call and track whether bytes reached the socket (zero auto-retry post-send).
      const startedAt = Date.now();
      let status: ComputeInvocationStatus = 'failed';
      let externalJobId: string | null = null;
      let parsedResult: unknown = null;
      let outputDigest: string | null = null;
      let errorMessage: string | null = null;
      let outputSchemaError: InvalidInput | undefined;
      let servedModelArtifactDigest: string | null = null;
      let servedDigestMismatch = false;
      let servedDigestMismatchError: Conflict | undefined;
      let providerStatusCode: number | undefined;
      let providerRetryAfter: string | undefined;
      let providerRequestId: string | null = null;
      let providerError: unknown;
      let reconcileErrorCode: string | null = null;
      let transportRequestSent: boolean | undefined;

      try {
        const resp = ep.kind === 'compute_module' && ep.moduleSpec
          ? await this.moduleRunner.invoke(
              selectedServingRoute?.endpointUrl ? { ...ep, endpointUrl: selectedServingRoute.endpointUrl } : ep,
              ep.moduleSpec,
              {
                invocationId,
                input: input.input,
                headers,
                timeoutMs: ep.timeoutMs,
                maxResponseBytes: ep.maxResponseBytes,
                modelArtifactDigest: intentOutcome.boundModel?.artifactDigest ?? null,
              },
            )
          : await pinnedHttpPostJson(dispatchUrl, headers, requestBody, {
              timeoutMs: ep.timeoutMs,
              maxBytes: ep.maxResponseBytes,
              allowLocalHttp: this.allowLocalHttp,
              dnsLookup: this.dnsLookup,
            });
        transportRequestSent = resp.requestSent;
        providerStatusCode = resp.statusCode;
        providerRetryAfter = resp.headers['retry-after'];
        providerRequestId = resp.headers['x-request-id'] ?? resp.headers['request-id'] ?? null;
        const rawServedHeader = resp.headers['x-mdn-served-model-digest'];
        servedModelArtifactDigest = typeof rawServedHeader === 'string' && rawServedHeader.trim().length > 0
          ? rawServedHeader.trim().toLowerCase()
          : null;
        if (servedModelArtifactDigest && intentOutcome.boundModel) {
          servedDigestMismatch = servedModelArtifactDigest !== intentOutcome.boundModel.artifactDigest;
        }
        const missingRequiredServedDigest = Boolean(
          ep.requireVerifiedReload && intentOutcome.boundModel && !servedModelArtifactDigest,
        );

        if (resp.statusCode < 200 || resp.statusCode >= 300) {
          status = 'failed';
          errorMessage = `Compute endpoint responded with HTTP ${resp.statusCode}`;
          reconcileErrorCode = `http_${resp.statusCode}`;
          providerError = Object.assign(new Error(errorMessage), {
            status: resp.statusCode,
            ...(providerRetryAfter ? { retryAfter: providerRetryAfter } : {}),
          });
        } else if (servedDigestMismatch && ep.requireVerifiedReload) {
          status = 'failed';
          servedDigestMismatchError = new Conflict(
            `Compute endpoint "${ep.name}@${ep.version}" served model artifact digest mismatch: expected ${intentOutcome.boundModel!.artifactDigest.slice(0, 12)}, server reported ${servedModelArtifactDigest!.slice(0, 12)}`,
          );
          errorMessage = servedDigestMismatchError.message;
          reconcileErrorCode = 'served_digest_mismatch';
          providerError = servedDigestMismatchError;
        } else if (missingRequiredServedDigest && ep.executionMode !== 'async_callback') {
          servedDigestMismatch = true;
          status = 'failed';
          servedDigestMismatchError = new Conflict(
            `Compute endpoint "${ep.name}@${ep.version}" requires verified reload but response omitted x-mdn-served-model-digest header (expected ${intentOutcome.boundModel!.artifactDigest.slice(0, 12)})`,
          );
          errorMessage = servedDigestMismatchError.message;
          reconcileErrorCode = 'served_digest_missing';
          providerError = servedDigestMismatchError;
        } else {
          const text = resp.body.toString('utf8');
          let jsonValue: unknown;
          try {
            jsonValue = text.length > 0 ? JSON.parse(text) : {};
          } catch (parseErr) {
            if (ep.executionMode === 'async_callback') {
              status = 'unknown';
              errorMessage = `Compute endpoint returned invalid JSON on 2xx response: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`;
            } else {
              status = 'failed';
              errorMessage = `Compute endpoint returned invalid JSON: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`;
            }
            reconcileErrorCode = 'invalid_json';
            providerError = parseErr;
            jsonValue = undefined;
          }
          if (jsonValue !== undefined) {
            if (ep.executionMode === 'async_callback') {
              const obj = jsonValue && typeof jsonValue === 'object' ? (jsonValue as Record<string, unknown>) : {};
              externalJobId = typeof obj.jobId === 'string'
                ? obj.jobId
                : (typeof obj.externalJobId === 'string' ? obj.externalJobId : null);
              status = obj.status === 'succeeded' ? 'succeeded' : (obj.status === 'running' ? 'running' : 'queued');
              if (status === 'succeeded' && missingRequiredServedDigest) {
                servedDigestMismatch = true;
                status = 'failed';
                servedDigestMismatchError = new Conflict(
                  `Compute endpoint "${ep.name}@${ep.version}" requires verified reload but immediate succeeded response omitted x-mdn-served-model-digest header (expected ${intentOutcome.boundModel!.artifactDigest.slice(0, 12)})`,
                );
                errorMessage = servedDigestMismatchError.message;
                reconcileErrorCode = 'served_digest_missing';
                providerError = servedDigestMismatchError;
              } else if (status === 'succeeded') {
                try {
                  validateComputeJsonSchema(ep.outputSchema, jsonValue, 'output');
                  parsedResult = jsonValue;
                  outputDigest = digest(parsedResult);
                } catch (schemaErr) {
                  status = 'failed';
                  outputSchemaError = schemaErr instanceof InvalidInput
                    ? schemaErr
                    : new InvalidInput(schemaErr instanceof Error ? schemaErr.message : String(schemaErr));
                  errorMessage = outputSchemaError.message;
                  reconcileErrorCode = 'output_schema_invalid';
                  providerError = outputSchemaError;
                }
              } else {
                parsedResult = jsonValue;
                outputDigest = digest(parsedResult);
              }
            } else {
              try {
                validateComputeJsonSchema(ep.outputSchema, jsonValue, 'output');
                status = 'succeeded';
                parsedResult = jsonValue;
                outputDigest = digest(parsedResult);
              } catch (schemaErr) {
                status = 'failed';
                outputSchemaError = schemaErr instanceof InvalidInput
                  ? schemaErr
                  : new InvalidInput(schemaErr instanceof Error ? schemaErr.message : String(schemaErr));
                errorMessage = outputSchemaError.message;
                reconcileErrorCode = 'output_schema_invalid';
                providerError = outputSchemaError;
              }
            }
          }
        }
      } catch (err) {
        providerError = err;
        errorMessage = err instanceof Error ? err.message : String(err);
        if (err instanceof ComputeTransportError) {
          transportRequestSent = err.requestSent;
        }
        if (err instanceof ComputeTransportError && err.requestSent && !err.definitiveFailure) {
          // Post-send timeout or socket drop: remote job may be running; require explicit reconciliation!
          status = 'unknown';
          reconcileErrorCode = 'compute_transport_unknown';
        } else {
          status = 'failed';
          reconcileErrorCode = transportRequestSent === false ? 'compute_transport_unsent' : 'compute_transport_failed';
        }
      }

      // 2b. Reconcile reservation with MDN-Agents unified budget ledger (conservative hold on post-send ambiguity!).
      let budgetReservationId: string | null = egressSession.reservation?.reservation_id ?? null;
      let ledgerEntryId: string | null = null;
      let egressOutcome: BudgetReconcileOutcome | undefined;
      let egressLedgerStatus: BudgetReservationStatus | undefined;
      let egressReconcilePending: boolean | undefined;
      let outcomeUnknownError: OutcomeUnknownError | undefined;
      let actualInputForTrace: number | undefined;
      let actualOutputForTrace: number | undefined;
      let actualCostForTrace: number | undefined;
      const extractActualUsageFromResult = (
        resultPayload: unknown,
        fallbackInputTokens: number,
        fallbackProviderReqId: string | null,
      ) => {
        const usageRec = resultPayload && typeof resultPayload === 'object' && !Array.isArray(resultPayload)
          ? (resultPayload as Record<string, unknown>).usage
          : undefined;
        const usageObj = usageRec && typeof usageRec === 'object' && !Array.isArray(usageRec)
          ? (usageRec as Record<string, unknown>)
          : undefined;
        const reportedIn = typeof usageObj?.input_tokens === 'number'
          ? usageObj.input_tokens
          : (typeof usageObj?.prompt_tokens === 'number' ? usageObj.prompt_tokens : undefined);
        const reportedOut = typeof usageObj?.output_tokens === 'number'
          ? usageObj.output_tokens
          : (typeof usageObj?.completion_tokens === 'number' ? usageObj.completion_tokens : undefined);
        const reportedCost = typeof usageObj?.actual_cost_microusd === 'number'
          ? usageObj.actual_cost_microusd
          : (typeof usageObj?.cost_microusd === 'number' ? usageObj.cost_microusd : undefined);
        const actualInputTokens = reportedIn !== undefined ? Math.max(0, Math.trunc(reportedIn)) : fallbackInputTokens;
        const actualOutputTokens = reportedOut !== undefined
          ? Math.max(0, Math.trunc(reportedOut))
          : estimateTokensFromUnknown(resultPayload);
        const actualCostMicrousd = reportedCost !== undefined
          ? Math.max(0, Math.trunc(reportedCost))
          : estimateCostMicrousd(actualInputTokens, actualOutputTokens);
        const resolvedProviderRequestId = fallbackProviderReqId
          ?? (resultPayload && typeof resultPayload === 'object' && !Array.isArray(resultPayload)
            && typeof (resultPayload as Record<string, unknown>).id === 'string'
            ? String((resultPayload as Record<string, unknown>).id)
            : null);
        return {
          actualInputTokens,
          actualOutputTokens,
          actualCostMicrousd,
          actualUsage: {
            input_tokens: actualInputTokens,
            output_tokens: actualOutputTokens,
            actual_cost_microusd: actualCostMicrousd,
            providerRequestId: resolvedProviderRequestId,
          } satisfies Partial<BudgetReconcileActual> & { providerRequestId?: string | null },
        };
      };

      // Check whether an early async_callback already settled this invocation while the HTTP call was in flight.
      let earlyCallbackRow: Record<string, unknown> | undefined;
      if (status === 'queued' || status === 'running') {
        earlyCallbackRow = await this.db.withOwner(access.actorOwner, async () =>
          (await this.db.query<Record<string, unknown>>(
            `SELECT status, result, error, ledger_entry_id FROM ${this.db.schema}.compute_invocations
             WHERE id=$1 AND owner=$2 AND ontology=$3`,
            [invocationId, scopeOwner, model.document.id],
            client,
          )).rows[0],
        );
      }

      if (status === 'succeeded') {
        const extracted = extractActualUsageFromResult(parsedResult, estimatedInputTokens, providerRequestId);
        actualInputForTrace = extracted.actualInputTokens;
        actualOutputForTrace = extracted.actualOutputTokens;
        actualCostForTrace = extracted.actualCostMicrousd;
        try {
          const settlement = await egressSession.succeed(extracted.actualUsage);
          budgetReservationId = settlement.reservationId ?? budgetReservationId;
          ledgerEntryId = settlement.ledgerEntryId;
          egressOutcome = settlement.outcome;
          egressLedgerStatus = settlement.ledgerStatus;
          egressReconcilePending = settlement.reconcilePending;
        } catch (reconcileErr) {
          if (reconcileErr instanceof OutcomeUnknownError) {
            outcomeUnknownError = new OutcomeUnknownError(reconcileErr.message, {
              code: reconcileErr.code === 'BUDGET_RECONCILE_PENDING' ? 'BUDGET_RECONCILE_PENDING' : 'OUTCOME_UNKNOWN',
              reservationId: reconcileErr.reservationId,
              idempotencyKey: reconcileErr.idempotencyKey,
              reason: reconcileErr.reason,
              ledgerStatus: reconcileErr.ledgerStatus,
              cause: reconcileErr,
              details: { ...(reconcileErr.details ?? {}), invocationId },
            });
            status = 'unknown';
            errorMessage = outcomeUnknownError.message;
            egressOutcome = 'outcome_unknown';
            egressLedgerStatus = (reconcileErr.ledgerStatus as BudgetReservationStatus | undefined) ?? 'dispatched';
            egressReconcilePending = true;
          } else {
            throw reconcileErr;
          }
        }
      } else if (status === 'queued' || status === 'running') {
        const earlyStatus = earlyCallbackRow ? String(earlyCallbackRow.status) : undefined;
        if (earlyStatus === 'succeeded') {
          const extracted = extractActualUsageFromResult(
            earlyCallbackRow?.result ?? null,
            estimatedInputTokens,
            providerRequestId,
          );
          actualInputForTrace = extracted.actualInputTokens;
          actualOutputForTrace = extracted.actualOutputTokens;
          actualCostForTrace = extracted.actualCostMicrousd;
          try {
            const settlement = await egressSession.succeed(extracted.actualUsage);
            budgetReservationId = settlement.reservationId ?? budgetReservationId;
            ledgerEntryId = settlement.ledgerEntryId;
            egressOutcome = settlement.outcome;
            egressLedgerStatus = settlement.ledgerStatus;
            egressReconcilePending = settlement.reconcilePending;
          } catch (reconcileErr) {
            if (reconcileErr instanceof OutcomeUnknownError) {
              egressOutcome = 'outcome_unknown';
              egressLedgerStatus = (reconcileErr.ledgerStatus as BudgetReservationStatus | undefined) ?? 'dispatched';
              egressReconcilePending = true;
            } else {
              throw reconcileErr;
            }
          }
        } else if (earlyStatus === 'failed') {
          const settlement = await egressSession.fail(
            new Error(String(earlyCallbackRow?.error ?? 'Async compute job failed')),
            {
              errorCode: 'async_callback_failed',
              recordProviderError: false,
              requestSent: true,
              providerRequestId,
            },
          );
          budgetReservationId = settlement.reservationId ?? budgetReservationId;
          ledgerEntryId = settlement.ledgerEntryId;
          egressOutcome = settlement.outcome;
          egressLedgerStatus = settlement.ledgerStatus;
          egressReconcilePending = settlement.reconcilePending;
        } else {
          // Hold budget reservation conservatively until terminal async_callback / reconcileInvocation supplies final usage!
          const settlement = await egressSession.cancel('async_callback_pending');
          budgetReservationId = settlement.reservationId ?? budgetReservationId;
          ledgerEntryId = settlement.ledgerEntryId;
          egressOutcome = settlement.outcome;
          egressLedgerStatus = settlement.ledgerStatus;
          egressReconcilePending = settlement.reconcilePending ?? true;
        }
      } else {
        if (providerStatusCode !== undefined) {
          egressSession.permit.recordHttpStatus(providerStatusCode, providerRetryAfter);
        }
        const settlement = await egressSession.fail(providerError ?? new Error(errorMessage ?? 'compute_failed'), {
          errorCode: reconcileErrorCode ?? 'compute_failed',
          recordProviderError: providerStatusCode === undefined,
          requestSent: transportRequestSent,
          httpStatus: providerStatusCode,
          providerRequestId,
        });
        budgetReservationId = settlement.reservationId ?? budgetReservationId;
        ledgerEntryId = settlement.ledgerEntryId;
        egressOutcome = settlement.outcome;
        egressLedgerStatus = settlement.ledgerStatus;
        egressReconcilePending = settlement.reconcilePending;
        if (settlement.unknownError) {
          outcomeUnknownError = new OutcomeUnknownError(settlement.unknownError.message, {
            code: settlement.unknownError.code === 'BUDGET_RECONCILE_PENDING' ? 'BUDGET_RECONCILE_PENDING' : 'OUTCOME_UNKNOWN',
            reservationId: settlement.unknownError.reservationId,
            idempotencyKey: settlement.unknownError.idempotencyKey,
            reason: settlement.unknownError.reason,
            ledgerStatus: settlement.unknownError.ledgerStatus,
            cause: settlement.unknownError,
            details: { ...(settlement.unknownError.details ?? {}), invocationId },
          });
          status = 'unknown';
          errorMessage = outcomeUnknownError.message;
        }
      }

      const durationMs = Math.max(0, Date.now() - startedAt);
      const completedAt = status === 'succeeded' || status === 'failed' ? new Date().toISOString() : null;

      // 3. Settle invocation row (preserving any early async_callback terminal completion!).
      const settleInvocation = async (tx: Sql): Promise<ComputeInvocationRecord> => {
        const locked = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${this.db.schema}.compute_invocations
             WHERE id=$1 AND owner=$2 AND ontology=$3
             FOR UPDATE`,
            [invocationId, scopeOwner, model.document.id],
            tx,
          )
        ).rows[0];
        if (!locked) {
          throw new NotFound('Compute invocation record disappeared before settlement');
        }
        const currentStatus = String(locked.status) as ComputeInvocationStatus;
        if (currentStatus !== 'pending' || (locked.reconciled_at !== null && locked.reconciled_at !== undefined)) {
          outputSchemaError = undefined;
          servedDigestMismatchError = undefined;
          const { rows: [backfilled] } = await this.db.query<Record<string, unknown>>(
            `UPDATE ${this.db.schema}.compute_invocations
             SET external_job_id = COALESCE(external_job_id, $4),
                 duration_ms = GREATEST(duration_ms, $5),
                 budget_reservation_id = COALESCE(budget_reservation_id, $6),
                 ledger_entry_id = COALESCE(ledger_entry_id, $7)
             WHERE id=$1 AND owner=$2 AND ontology=$3
             RETURNING *`,
            [invocationId, scopeOwner, model.document.id, externalJobId, durationMs, budgetReservationId, ledgerEntryId],
            tx,
          );
          return mapInvocationRow(backfilled!);
        }

        const { rows: [updated] } = await this.db.query<Record<string, unknown>>(
          `UPDATE ${this.db.schema}.compute_invocations
           SET external_job_id=$4,
               status=$5,
               output_digest=$6,
               duration_ms=$7,
               result=$8,
               error=$9,
               completed_at=$10,
               budget_reservation_id=COALESCE($11, budget_reservation_id),
               ledger_entry_id=COALESCE($12, ledger_entry_id)
           WHERE id=$1 AND owner=$2 AND ontology=$3
           RETURNING *`,
          [
            invocationId,
            scopeOwner,
            model.document.id,
            externalJobId,
            status,
            outputDigest,
            durationMs,
            parsedResult !== null ? JSON.stringify(parsedResult) : null,
            errorMessage,
            completedAt,
            budgetReservationId,
            ledgerEntryId,
          ],
          tx,
        );
        return mapInvocationRow(updated!);
      };

      const settledRecord = await this.db.withOwner(access.actorOwner, () =>
        client ? settleInvocation(client) : this.db.transaction(settleInvocation),
      );
      const enrichedRecord: ComputeInvocationRecord = servedModelArtifactDigest !== null || servedDigestMismatch
        ? { ...settledRecord, servedModelArtifactDigest, servedDigestMismatch }
        : settledRecord;

      if (audit?.metrics) {
        const cbKey = `compute:${ep.name}`;
        const prev = audit.metrics.callbacks[cbKey] ?? { count: 0, durationMs: 0 };
        audit.metrics.callbacks[cbKey] = {
          count: prev.count + 1,
          durationMs: prev.durationMs + settledRecord.durationMs,
        };
      }
      if (audit?.recordTrace || audit?.taskId || audit?.scenarioId || audit?.requestId || servedDigestMismatch || ledgerEntryId || outcomeUnknownError || (egressSession.ledgerActive && budgetReservationId)) {
        const scenarioId = audit?.scenarioId ?? model.scenario;
        const taskId = audit?.taskId;
        const requestId = !taskId && !scenarioId ? (audit?.requestId ?? `compute:${settledRecord.id}`) : undefined;
        const traceAnchor = {
          owner: scopeOwner,
          release: model.release,
          projection: model.projection,
          ...(taskId ? { taskId } : {}),
          ...(scenarioId ? { scenarioId } : {}),
          ...(requestId ? { requestId } : {}),
          ...((ledgerEntryId || outcomeUnknownError || budgetReservationId) && !taskId ? { externalRunId: settledRecord.id } : {}),
        };
        await appendTrace(
          this.db,
          traceAnchor,
          {
            kind: 'compute',
            invocationId: settledRecord.id,
            endpointRid: ep.rid,
            endpointName: ep.name,
            endpointKind: ep.kind === 'compute_module' ? 'gpu_compute' : ep.kind,
            ...(input.functionName ? { functionName: input.functionName } : {}),
            ...(settledRecord.modelArtifactDigest ? { modelArtifactDigest: settledRecord.modelArtifactDigest } : {}),
            ...(settledRecord.modelName ? { modelName: settledRecord.modelName } : {}),
            ...(settledRecord.modelVersion ? { modelVersion: settledRecord.modelVersion } : {}),
            ...(servedModelArtifactDigest ? { servedModelArtifactDigest: servedModelArtifactDigest.slice(0, 128) } : {}),
            ...(servedModelArtifactDigest !== null || servedDigestMismatch ? { servedDigestMismatch } : {}),
            status: settledRecord.status,
            inputDigest: settledRecord.inputDigest,
            ...(settledRecord.outputDigest ? { outputDigest: settledRecord.outputDigest } : {}),
            durationMs: settledRecord.durationMs,
            ...(ledgerEntryId ? { ledgerEntryId } : {}),
            ...(budgetReservationId ? { budgetReservationId } : {}),
          },
          client,
          access.dataRequirements(),
        );
        if (egressSession.ledgerActive && egressOutcome) {
          await appendTrace(
            this.db,
            traceAnchor,
            {
              kind: 'model-egress',
              route: 'compute_registry',
              provider: ep.name,
              model: `${ep.name}@${ep.version}`,
              outcome: egressOutcome,
              ...(budgetReservationId ? { budgetReservationId } : {}),
              idempotencyKey: egressSession.idempotencyKey,
              ...(egressLedgerStatus ? { ledgerStatus: egressLedgerStatus } : {}),
              ...(egressReconcilePending ? { reconcilePending: true } : {}),
              ...(ledgerEntryId ? { ledgerEntryId } : {}),
              ...(actualInputForTrace !== undefined ? { inputTokens: actualInputForTrace } : {}),
              ...(actualOutputForTrace !== undefined ? { outputTokens: actualOutputForTrace } : {}),
              ...(actualCostForTrace !== undefined ? { actualCostMicrousd: actualCostForTrace } : {}),
            },
            client,
            access.dataRequirements(),
          );
        }
      }
      if (outcomeUnknownError) {
        throw outcomeUnknownError;
      }
      if (servedDigestMismatchError) {
        throw servedDigestMismatchError;
      }
      if (outputSchemaError) {
        throw outputSchemaError;
      }
      // 4. Fire bounded non-blocking shadow traffic routes (strictly inheriting caller CBAC & ModelEgress clearance!)
      if (shadowRoutes.length > 0 && settledRecord.status === 'succeeded' && !client) {
        for (const shadowRoute of shadowRoutes) {
          if (this.pendingShadowTasks.size >= MAX_SHADOW_INFLIGHT) break;
          const shadowBucket = routingBucket(`${routingSeed}:shadow:${shadowRoute.artifactId}`);
          if (shadowBucket >= shadowRoute.weight) continue;
          const shadowTask = this.executeShadowRoute({
            access,
            model,
            ep,
            shadowRoute,
            callerExportedClassification,
            primaryRecord: settledRecord,
            inputPayload: input.input,
            functionName: input.functionName ?? null,
            baseHeaders: headers,
          }).catch(() => {});
          this.pendingShadowTasks.add(shadowTask);
          void shadowTask.finally(() => {
            this.pendingShadowTasks.delete(shadowTask);
          });
        }
      }
      return enrichedRecord;
    } catch (err) {
      if (!(err instanceof OutcomeUnknownError)) {
        await egressSession.fail(err, { recordProviderError: false });
      }
      throw err;
    } finally {
      await egressSession.release();
    }
  }

  async getInvocation(
    access: Access,
    model: PublishedOntology,
    invocationIdOrRaw: string | { invocationId: string; includeOutcomes?: boolean },
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const parsed = typeof invocationIdOrRaw === 'string'
      ? { invocationId: invocationIdOrRaw, includeOutcomes: false }
      : getComputeInvocationSchema.parse(invocationIdOrRaw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `SELECT * FROM ${this.db.schema}.compute_invocations WHERE id=$1 AND owner=$2 AND ontology=$3`,
        [parsed.invocationId, scopeOwner, model.document.id],
        client,
      ),
    );
    if (!row) throw new NotFound('Compute invocation not found');
    const record = mapInvocationRow(row);
    access.requireDataClassification(record.classification);
    if (parsed.includeOutcomes) {
      const outcomes = await this.listComputeOutcomes(access, model, { invocationId: parsed.invocationId }, client);
      return { ...record, outcomes };
    }
    return record;
  }

  async listComputeInvocationsPage(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<ComputeInvocationsPage> {
    const input = listComputeInvocationsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const cursorState = input.cursor ? decodeKeysetCursor(input.cursor, 'compute invocations') : null;
    const params: unknown[] = [scopeOwner, model.document.id];
    const needsEndpointJoin = Boolean(input.endpointName || input.endpointVersion);
    let sql = needsEndpointJoin
      ? `SELECT ci.*, to_char(ci.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cursor_ts
         FROM ${this.db.schema}.compute_invocations ci
         JOIN ${this.db.schema}.compute_endpoints ce
           ON ce.id = ci.endpoint_id AND ce.owner = ci.owner AND ce.ontology = ci.ontology
         WHERE ci.owner=$1 AND ci.ontology=$2
           AND ${access.dataClassificationSql(params, 'ci.classification')}
           AND ${access.dataClassificationSql(params, 'ce.classification')}`
      : `SELECT ci.*, to_char(ci.created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cursor_ts
         FROM ${this.db.schema}.compute_invocations ci
         WHERE ci.owner=$1 AND ci.ontology=$2
           AND ${access.dataClassificationSql(params, 'ci.classification')}`;
    if (input.endpointId) {
      params.push(input.endpointId);
      sql += ` AND ci.endpoint_id=$${params.length}`;
    }
    if (input.endpointName) {
      params.push(input.endpointName);
      sql += ` AND ce.name=$${params.length}`;
    }
    if (input.endpointVersion) {
      params.push(input.endpointVersion);
      sql += ` AND ce.version=$${params.length}`;
    }
    if (input.modelArtifactDigest) {
      params.push(input.modelArtifactDigest.toLowerCase());
      sql += ` AND ci.model_artifact_digest=$${params.length}`;
    }
    if (input.status) {
      params.push(input.status);
      sql += ` AND ci.status=$${params.length}`;
    }
    if (input.sinceCreatedAt) {
      params.push(input.sinceCreatedAt);
      sql += ` AND ci.created_at >= $${params.length}::timestamptz`;
    }
    if (input.untilCreatedAt) {
      params.push(input.untilCreatedAt);
      sql += ` AND ci.created_at <= $${params.length}::timestamptz`;
    }
    if (cursorState) {
      params.push(cursorState.ts, cursorState.id);
      sql += ` AND (ci.created_at, ci.id) < ($${params.length - 1}::timestamptz, $${params.length}::uuid)`;
    }
    params.push(input.limit + 1);
    sql += ` ORDER BY ci.created_at DESC, ci.id DESC LIMIT $${params.length}`;

    const { rows } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query<Record<string, unknown>>(sql, params, client),
    );
    const authorized: { record: ComputeInvocationRecord; cursorTs: string }[] = [];
    for (const row of rows) {
      const record = mapInvocationRow(row);
      try {
        access.requireDataClassification(record.classification);
        authorized.push({ record, cursorTs: String(row.cursor_ts) });
      } catch {
        // Defense-in-depth: SQL predicate already filtered unauthorized rows.
      }
    }

    const hasMore = authorized.length > input.limit;
    const sliced = authorized.slice(0, input.limit);
    const items = sliced.map(entry => entry.record);
    const nextCursor = hasMore && sliced.length > 0
      ? encodeKeysetCursor(sliced[sliced.length - 1]!.cursorTs, sliced[sliced.length - 1]!.record.id)
      : undefined;
    return nextCursor ? { items, cursor: nextCursor } : { items };
  }

  async listComputeInvocations(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<ComputeInvocationRecord[]> {
    const page = await this.listComputeInvocationsPage(access, model, raw, client);
    return page.items;
  }

  // --- Immutable ML Model Lifecycle Registry (TrainingRun / ModelArtifact / EndpointModelBinding / Outcomes) ---

  async registerTrainingRun(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<TrainingRunRecord> {
    const input = registerTrainingRunSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const effectiveClassification = combineClassification(
      model.document.classification ?? internalClassification,
      input.classification,
    );
    access.requireDataClassification(effectiveClassification);

    const id = randomUUID();
    const startedAt = input.startedAt ?? (input.status === 'running' ? new Date().toISOString() : null);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query<Record<string, unknown>>(
        `INSERT INTO ${this.db.schema}.ml_training_runs
          (id, owner, ontology, model_name, target_version, dataset_snapshot_digest,
           pipeline_build_id, input_snapshot_id, feature_spec_digest,
           hyperparameters, metrics, compute_endpoint_name, compute_invocation_id,
           classification, status, metadata, created_by, started_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
         RETURNING *`,
        [
          id,
          scopeOwner,
          model.document.id,
          input.modelName,
          input.targetVersion,
          input.datasetSnapshotDigest ?? null,
          input.pipelineBuildId ?? null,
          input.inputSnapshotId ?? null,
          input.featureSpecDigest ?? null,
          JSON.stringify(input.hyperparameters),
          JSON.stringify(input.metrics),
          input.computeEndpointName ?? null,
          input.invocationId ?? null,
          JSON.stringify(effectiveClassification),
          input.status,
          JSON.stringify(input.metadata),
          access.actorOwner,
          startedAt,
        ],
        client,
      ),
    );
    return mapTrainingRunRow(row!);
  }

  async completeTrainingRun(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<TrainingRunRecord> {
    const input = completeTrainingRunSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const runTransition = async (tx: Sql): Promise<TrainingRunRecord> => {
      const existingRow = (await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.ml_training_runs
         WHERE id=$1 AND owner=$2 AND ontology=$3
         FOR UPDATE`,
        [input.trainingRunId, scopeOwner, model.document.id],
        tx,
      )).rows[0];
      if (!existingRow) throw new NotFound('Training run not found');
      const existing = mapTrainingRunRow(existingRow);
      access.requireDataClassification(existing.classification);

      if (existing.status === 'succeeded' || existing.status === 'failed' || existing.status === 'cancelled') {
        throw new Conflict(`Training run "${existing.id}" is already terminal (${existing.status})`);
      }

      const mergedMetrics = input.metrics ? { ...existing.metrics, ...input.metrics } : existing.metrics;
      const mergedMetadata = input.metadata ? { ...existing.metadata, ...input.metadata } : existing.metadata;
      const nowIso = new Date().toISOString();
      const startedAt = existing.startedAt ?? input.startedAt ?? nowIso;
      const isTerminal = input.status === 'succeeded' || input.status === 'failed' || input.status === 'cancelled';
      const completedAt = isTerminal ? (input.completedAt ?? nowIso) : null;
      const errorMessage = input.status === 'succeeded' ? null : (input.error ?? existing.error);

      const { rows: [updated] } = await this.db.query<Record<string, unknown>>(
        `UPDATE ${this.db.schema}.ml_training_runs
         SET status=$4,
             metrics=$5,
             error=$6,
             compute_endpoint_name=COALESCE($7, compute_endpoint_name),
             compute_invocation_id=COALESCE($8, compute_invocation_id),
             metadata=$9,
             started_at=$10,
             completed_at=$11
         WHERE id=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [
          input.trainingRunId,
          scopeOwner,
          model.document.id,
          input.status,
          JSON.stringify(mergedMetrics),
          errorMessage,
          input.computeEndpointName ?? null,
          input.invocationId ?? null,
          JSON.stringify(mergedMetadata),
          startedAt,
          completedAt,
        ],
        tx,
      );
      return mapTrainingRunRow(updated!);
    };
    return this.db.withOwner(access.actorOwner, () => (client ? runTransition(client) : this.db.transaction(runTransition)));
  }

  async getTrainingRun(
    access: Access,
    model: PublishedOntology,
    trainingRunId: string,
    client?: Sql,
  ): Promise<TrainingRunRecord> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.ml_training_runs
         WHERE id=$1 AND owner=$2 AND ontology=$3`,
        [trainingRunId, scopeOwner, model.document.id],
        client,
      ),
    );
    if (!row) throw new NotFound('Training run not found');
    const run = mapTrainingRunRow(row);
    access.requireDataClassification(run.classification);
    return run;
  }

  async listTrainingRuns(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<TrainingRunRecord[]> {
    const input = listTrainingRunsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `SELECT * FROM ${this.db.schema}.ml_training_runs WHERE owner=$1 AND ontology=$2`;
    if (input.modelName) {
      params.push(input.modelName);
      sql += ` AND model_name=$${params.length}`;
    }
    if (input.targetVersion) {
      params.push(input.targetVersion);
      sql += ` AND target_version=$${params.length}`;
    }
    if (input.status) {
      params.push(input.status);
      sql += ` AND status=$${params.length}`;
    }
    sql += ' ORDER BY created_at DESC';

    const { rows } = await this.db.withOwner(access.actorOwner, () => this.db.query<Record<string, unknown>>(sql, params, client));
    return rows
      .map(mapTrainingRunRow)
      .filter(run => {
        try {
          access.requireDataClassification(run.classification);
          return true;
        } catch {
          return false;
        }
      })
      .slice(0, input.limit);
  }

  /**
   * Registers an immutable ModelArtifact keyed by `(owner, ontology, modelName, modelVersion)`.
   *
   * Immutability contract:
   * - Re-registering the same `(modelName, modelVersion)` with a DIFFERENT `artifactDigest` or payload fails closed
   *   with `Conflict` (HTTP 409) — never silently overwrites.
   * - Re-registering the exact same `(modelName, modelVersion, artifactDigest)` with an identical payload is
   *   idempotent and returns the existing immutable record with `duplicate: true`.
   * - Existing `ml_model_artifacts` rows are also protected against UPDATE/DELETE/TRUNCATE by a database trigger.
   */
  async registerModelArtifact(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ModelArtifactRecord> {
    const input = registerModelArtifactSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    validateArtifactUri(input.artifactUri);

    const effectiveClassification = combineClassification(
      model.document.classification ?? internalClassification,
      input.classification,
    );
    access.requireDataClassification(effectiveClassification);

    const normalizedDigest = input.artifactDigest.toLowerCase();
    const payloadDigest = digest({
      artifactDigest: normalizedDigest,
      modelName: input.modelName,
      modelVersion: input.modelVersion,
      artifactKind: input.artifactKind,
      artifactUri: input.artifactUri,
      trainingRunId: input.trainingRunId ?? null,
      evalSummary: input.evalSummary,
      metadata: input.metadata,
      classification: effectiveClassification,
    });

    const runInsert = async (tx: Sql): Promise<ModelArtifactRecord> => {
      if (input.trainingRunId) {
        const runRow = (await this.db.query<Record<string, unknown>>(
          `SELECT id, classification FROM ${this.db.schema}.ml_training_runs
           WHERE id=$1 AND owner=$2 AND ontology=$3`,
          [input.trainingRunId, scopeOwner, model.document.id],
          tx,
        )).rows[0];
        if (!runRow) {
          throw new NotFound(`Referenced training run (${input.trainingRunId}) not found`);
        }
        access.requireDataClassification((runRow.classification as Classification) ?? internalClassification);
      }

      const id = randomUUID();
      const inserted = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${this.db.schema}.ml_model_artifacts
          (id, owner, ontology, artifact_digest, model_name, model_version,
           artifact_kind, artifact_uri, training_run_id, eval_summary, metadata,
           classification, payload_digest, created_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
         ON CONFLICT (owner, ontology, model_name, model_version) DO NOTHING
         RETURNING *`,
        [
          id,
          scopeOwner,
          model.document.id,
          normalizedDigest,
          input.modelName,
          input.modelVersion,
          input.artifactKind,
          input.artifactUri,
          input.trainingRunId ?? null,
          JSON.stringify(input.evalSummary),
          JSON.stringify(input.metadata),
          JSON.stringify(effectiveClassification),
          payloadDigest,
          access.actorOwner,
        ],
        tx,
      );
      if (inserted.rows[0]) {
        return mapModelArtifactRow(inserted.rows[0], false);
      }

      const existingRow = (await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.ml_model_artifacts
         WHERE owner=$1 AND ontology=$2 AND model_name=$3 AND model_version=$4`,
        [scopeOwner, model.document.id, input.modelName, input.modelVersion],
        tx,
      )).rows[0];
      if (!existingRow) {
        throw new Conflict(`Immutable ModelArtifact "${input.modelName}@${input.modelVersion}" conflict could not be resolved`);
      }
      const existing = mapModelArtifactRow(existingRow, true);
      access.requireDataClassification(existing.classification);

      if (existing.artifactDigest !== normalizedDigest) {
        throw new Conflict(
          `Immutable ModelArtifact "${input.modelName}@${input.modelVersion}" already exists with a different artifactDigest (${existing.artifactDigest.slice(0, 12)} !== ${normalizedDigest.slice(0, 12)}); immutable model artifacts cannot be overwritten`,
        );
      }
      if (String(existingRow.payload_digest) !== payloadDigest) {
        throw new Conflict(
          `Immutable ModelArtifact "${input.modelName}@${input.modelVersion}" already exists with a different payload; immutable model artifacts cannot be mutated`,
        );
      }
      return existing;
    };
    return this.db.withOwner(access.actorOwner, () => (client ? runInsert(client) : this.db.transaction(runInsert)));
  }

  async getModelArtifact(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ModelArtifactRecord> {
    const input = getModelArtifactSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    return this.db.withOwner(access.actorOwner, () =>
      this.resolveModelArtifactInTx(access, model, input, client),
    );
  }

  async listModelArtifacts(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<ModelArtifactRecord[]> {
    const input = listModelArtifactsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `SELECT * FROM ${this.db.schema}.ml_model_artifacts WHERE owner=$1 AND ontology=$2`;
    if (input.modelName) {
      params.push(input.modelName);
      sql += ` AND model_name=$${params.length}`;
    }
    if (input.modelVersion) {
      params.push(input.modelVersion);
      sql += ` AND model_version=$${params.length}`;
    }
    if (input.artifactKind) {
      params.push(input.artifactKind);
      sql += ` AND artifact_kind=$${params.length}`;
    }
    if (input.artifactDigest) {
      params.push(input.artifactDigest.toLowerCase());
      sql += ` AND artifact_digest=$${params.length}`;
    }
    if (input.trainingRunId) {
      params.push(input.trainingRunId);
      sql += ` AND training_run_id=$${params.length}`;
    }
    sql += ' ORDER BY created_at DESC, model_name, model_version';

    const { rows } = await this.db.withOwner(access.actorOwner, () => this.db.query<Record<string, unknown>>(sql, params, client));
    return rows
      .map(row => mapModelArtifactRow(row))
      .filter(art => {
        try {
          access.requireDataClassification(art.classification);
          return true;
        } catch {
          return false;
        }
      })
      .slice(0, input.limit);
  }

  async bindEndpointModel(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<EndpointModelBindingTransitionResult> {
    const input = bindEndpointModelSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const normalizedBundleDigest = input.bundleDigest ? input.bundleDigest.toLowerCase() : null;
    const normalizedApolloDeliveryId = input.apolloDeliveryId ?? null;

    // Phase 1 (Preflight): short snapshot + lease claim released BEFORE any outbound HTTP I/O!
    const preflight = await this.db.withOwner(access.actorOwner, async () => {
      const runPreflight = async (tx?: Sql) => {
        const endpoint = await this.resolveEndpoint(
          access,
          model,
          { endpointId: input.endpointId, name: input.endpointName, version: input.endpointVersion },
          tx,
        );
        const artifact = await this.resolveModelArtifactInTx(
          access,
          model,
          {
            artifactId: input.artifactId,
            artifactDigest: input.artifactDigest,
            modelName: input.modelName,
            modelVersion: input.modelVersion,
          },
          tx,
        );
        const activeRow = (await this.db.query<Record<string, unknown>>(
          `SELECT b.*, a.classification AS artifact_classification
           FROM ${this.db.schema}.ml_endpoint_model_bindings b
           JOIN ${this.db.schema}.ml_model_artifacts a
             ON a.id = b.model_artifact_id
            AND a.owner = b.owner
            AND a.ontology = b.ontology
           WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
           LIMIT 1`,
          [scopeOwner, model.document.id, endpoint.id],
          tx,
        )).rows[0];
        if (activeRow) {
          access.requireDataClassification((activeRow.artifact_classification as Classification) ?? internalClassification);
        }
        const currentActive = activeRow ? mapEndpointModelBindingRow(activeRow) : null;

        if (input.transition === 'rollback') {
          if (!currentActive) {
            throw new Conflict(`Compute endpoint "${endpoint.name}@${endpoint.version}" has no active model binding to roll back`);
          }
          if (currentActive.modelArtifactId === artifact.id && currentActive.artifactDigest === artifact.artifactDigest) {
            throw new Conflict(
              `Compute endpoint "${endpoint.name}@${endpoint.version}" is already actively bound to ${artifact.modelName}@${artifact.modelVersion} (${artifact.artifactDigest.slice(0, 12)})`,
            );
          }
          const priorMatch = (await this.db.query<Record<string, unknown>>(
            `SELECT id FROM ${this.db.schema}.ml_endpoint_model_bindings
             WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3
               AND model_artifact_id=$4 AND binding_status IN ('superseded', 'rolled_back')
             ORDER BY sequence DESC LIMIT 1`,
            [scopeOwner, model.document.id, endpoint.id, artifact.id],
            tx,
          )).rows[0];
          if (!priorMatch) {
            throw new Conflict(
              `Cannot roll back endpoint "${endpoint.name}@${endpoint.version}" to ${artifact.modelName}@${artifact.modelVersion} (${artifact.artifactDigest.slice(0, 12)}): artifact was never previously bound to this endpoint`,
            );
          }
          if (normalizedBundleDigest) {
            await requireModelBundleEvaluation(this.db, tx ?? this.db.pool, access, model, {
              bundleDigest: normalizedBundleDigest,
              artifact,
              endpoint,
              allowUnapprovedRollback: true,
            });
          }
        } else {
          await requireModelBundleEvaluation(this.db, tx ?? this.db.pool, access, model, {
            bundleDigest: normalizedBundleDigest,
            artifact,
            endpoint,
          });
        }

        const isUnchanged = Boolean(
          input.transition !== 'rollback'
          && currentActive
          && currentActive.modelArtifactId === artifact.id
          && currentActive.artifactDigest === artifact.artifactDigest
          && currentActive.bundleDigest === normalizedBundleDigest
          && currentActive.apolloDeliveryId === normalizedApolloDeliveryId
          && !input.verifyReload,
        );
        const needsReload = !isUnchanged && (
          Boolean(endpoint.reloadUrl)
          || Boolean(input.verifyReload)
          || endpoint.requireVerifiedReload
        );
        let transitionLeaseId: string | null = null;
        if (needsReload) {
          if (client) {
            throw new Conflict('Two-phase verified model reload cannot run inside a caller-managed database transaction');
          }
          if (!endpoint.reloadUrl) {
            throw new Conflict(
              `Verified model reload is required for compute endpoint "${endpoint.name}@${endpoint.version}" but reloadUrl is not configured`,
            );
          }
          transitionLeaseId = await this.acquireReloadLeaseInTx(
            scopeOwner,
            model.document.id,
            endpoint.id,
            `${endpoint.name}@${endpoint.version}`,
            this.computeReloadLeaseTtlMs(endpoint),
            tx!,
          );
        }
        return { endpoint, artifact, currentActive, isUnchanged, needsReload, transitionLeaseId };
      };
      return client ? runPreflight(client) : this.db.transaction(runPreflight);
    });

    if (preflight.isUnchanged && preflight.currentActive) {
      return { binding: preflight.currentActive, previousBinding: null, unchanged: true };
    }

    const { needsReload, transitionLeaseId } = preflight;
    let reloadReceipt: EndpointReloadReceipt | null = null;
    let leaseClearedInCommit = false;

    try {
      // Phase 2 & 3 (Outbound Reload + Optional Health Readback): ZERO DB locks held!
      if (needsReload) {
        reloadReceipt = await this.executeTwoPhaseReload(model, preflight.endpoint, preflight.artifact, {
          transition: input.transition,
          bundleDigest: normalizedBundleDigest,
          apolloDeliveryId: normalizedApolloDeliveryId,
          reloadIdempotencyKey: input.reloadIdempotencyKey,
          expectedBindingId: preflight.currentActive?.id ?? null,
          expectedBindingSequence: preflight.currentActive?.sequence ?? null,
          transitionLeaseId,
        });
      }

      // Phase 4 (Atomic CAS Commit): lock endpoint row, verify config/lease/CAS unconditionally, re-run governance gate, flip binding!
      const expectedActiveBindingId = preflight.currentActive?.id ?? null;
      const runCommit = async (tx: Sql): Promise<EndpointModelBindingTransitionResult> => {
        const lockedEp = (await this.db.query<Record<string, unknown>>(
          `SELECT id, name, version, classification, reload_url, health_url, require_verified_reload,
                  active_reload_lease_id,
                  (active_reload_lease_id IS NOT NULL AND active_reload_lease_expires_at > now()) AS lease_active
           FROM ${this.db.schema}.compute_endpoints
           WHERE id=$1 AND owner=$2 AND ontology=$3
           FOR UPDATE`,
          [preflight.endpoint.id, scopeOwner, model.document.id],
          tx,
        )).rows[0];
        if (!lockedEp) throw new NotFound('Compute endpoint not found');
        const currentReloadUrl = lockedEp.reload_url ? String(lockedEp.reload_url) : null;
        const currentHealthUrl = lockedEp.health_url ? String(lockedEp.health_url) : null;
        const currentRequireVerifiedReload = Boolean(lockedEp.require_verified_reload);
        if (
          currentReloadUrl !== preflight.endpoint.reloadUrl
          || currentHealthUrl !== preflight.endpoint.healthUrl
          || currentRequireVerifiedReload !== preflight.endpoint.requireVerifiedReload
        ) {
          throw new Conflict(
            `Compute endpoint "${preflight.endpoint.name}@${preflight.endpoint.version}" reload/health verification configuration changed during model binding transition`,
          );
        }
        const currentLeaseId = lockedEp.active_reload_lease_id ? String(lockedEp.active_reload_lease_id) : null;
        if (transitionLeaseId) {
          if (currentLeaseId !== transitionLeaseId) {
            throw new Conflict(
              `Compute endpoint "${preflight.endpoint.name}@${preflight.endpoint.version}" reload transition lease was lost or superseded before commit`,
            );
          }
        } else if (lockedEp.lease_active) {
          throw new Conflict(
            `Compute endpoint "${preflight.endpoint.name}@${preflight.endpoint.version}" already has a model reload transition in progress (lease ${currentLeaseId}); retry after the active transition completes`,
          );
        }

        const artifact = await this.resolveModelArtifactInTx(
          access,
          model,
          { artifactId: preflight.artifact.id },
          tx,
        );
        const result = await this.bindEndpointModelInTx(
          access,
          model,
          {
            id: String(lockedEp.id),
            name: String(lockedEp.name),
            version: String(lockedEp.version),
            classification: lockedEp.classification as Classification,
          },
          artifact,
          {
            transition: input.transition,
            bundleDigest: normalizedBundleDigest,
            apolloDeliveryId: normalizedApolloDeliveryId,
            reloadReceipt,
            verifyReload: Boolean(input.verifyReload),
            reason: input.reason ?? null,
            expectedActiveBindingId,
            enforceCas: true,
            validateExplicitBundleOnRollback: input.transition === 'rollback' && Boolean(normalizedBundleDigest),
          },
          tx,
        );
        if (transitionLeaseId) {
          await this.db.query(
            `UPDATE ${this.db.schema}.compute_endpoints
             SET active_reload_lease_id = NULL,
                 active_reload_lease_expires_at = NULL
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND active_reload_lease_id=$4`,
            [preflight.endpoint.id, scopeOwner, model.document.id, transitionLeaseId],
            tx,
          );
        }
        return result;
      };
      try {
        const result = await this.db.withOwner(access.actorOwner, () =>
          client ? runCommit(client) : this.db.transaction(runCommit),
        );
        leaseClearedInCommit = true;
        return result;
      } catch (commitErr) {
        if (reloadReceipt) {
          await this.compensateAfterPhase4Abort(
            access,
            model,
            preflight.endpoint.id,
            preflight.artifact.artifactDigest,
            transitionLeaseId,
            commitErr,
          );
        }
        throw commitErr;
      }
    } finally {
      if (transitionLeaseId && !leaseClearedInCommit) {
        await this.releaseReloadLease(access, model, preflight.endpoint.id, transitionLeaseId);
      }
    }
  }

  async rollbackEndpointModel(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<EndpointModelBindingTransitionResult> {
    const input = rollbackEndpointModelSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const explicitBundleDigest = input.bundleDigest ? input.bundleDigest.toLowerCase() : null;
    const normalizedApolloDeliveryId = input.apolloDeliveryId ?? null;

    // Phase 1 (Preflight): resolve endpoint, current active binding, target prior artifact, and claim short-TTL lease!
    const preflight = await this.db.withOwner(access.actorOwner, async () => {
      const runPreflight = async (tx?: Sql) => {
        const endpoint = await this.resolveEndpoint(
          access,
          model,
          { endpointId: input.endpointId, name: input.endpointName, version: input.endpointVersion },
          tx,
        );
        const activeRow = (await this.db.query<Record<string, unknown>>(
          `SELECT b.*, a.classification AS artifact_classification
           FROM ${this.db.schema}.ml_endpoint_model_bindings b
           JOIN ${this.db.schema}.ml_model_artifacts a
             ON a.id = b.model_artifact_id
            AND a.owner = b.owner
            AND a.ontology = b.ontology
           WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
           LIMIT 1`,
          [scopeOwner, model.document.id, endpoint.id],
          tx,
        )).rows[0];
        if (!activeRow) {
          throw new Conflict(`Compute endpoint "${endpoint.name}@${endpoint.version}" has no active model binding to roll back`);
        }
        access.requireDataClassification((activeRow.artifact_classification as Classification) ?? internalClassification);
        const currentActive = mapEndpointModelBindingRow(activeRow);

        const explicitDigest = (input.targetArtifactDigest ?? input.artifactDigest)?.toLowerCase();
        let targetArtifact: ModelArtifactRecord;
        let fallbackBundleDigest: string | null = null;
        if (explicitDigest || (input.modelName && input.modelVersion)) {
          targetArtifact = await this.resolveModelArtifactInTx(
            access,
            model,
            {
              artifactDigest: explicitDigest,
              modelName: input.modelName,
              modelVersion: input.modelVersion,
            },
            tx,
          );
          if (currentActive.modelArtifactId === targetArtifact.id && currentActive.artifactDigest === targetArtifact.artifactDigest) {
            throw new Conflict(
              `Compute endpoint "${endpoint.name}@${endpoint.version}" is already actively bound to ${targetArtifact.modelName}@${targetArtifact.modelVersion} (${targetArtifact.artifactDigest.slice(0, 12)})`,
            );
          }
          const priorRow = (await this.db.query<Record<string, unknown>>(
            `SELECT bundle_digest FROM ${this.db.schema}.ml_endpoint_model_bindings
             WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3
               AND model_artifact_id=$4 AND binding_status IN ('superseded', 'rolled_back')
             ORDER BY sequence DESC LIMIT 1`,
            [scopeOwner, model.document.id, endpoint.id, targetArtifact.id],
            tx,
          )).rows[0];
          if (!priorRow) {
            throw new Conflict(
              `Cannot roll back endpoint "${endpoint.name}@${endpoint.version}" to ${targetArtifact.modelName}@${targetArtifact.modelVersion} (${targetArtifact.artifactDigest.slice(0, 12)}): artifact was never previously bound to this endpoint`,
            );
          }
          fallbackBundleDigest = priorRow.bundle_digest ? String(priorRow.bundle_digest) : null;
        } else {
          const priorRow = (await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${this.db.schema}.ml_endpoint_model_bindings
             WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3
               AND binding_status IN ('superseded', 'rolled_back')
               AND artifact_digest <> $4
             ORDER BY sequence DESC LIMIT 1`,
            [scopeOwner, model.document.id, endpoint.id, currentActive.artifactDigest],
            tx,
          )).rows[0];
          if (!priorRow) {
            throw new Conflict(
              `Compute endpoint "${endpoint.name}@${endpoint.version}" has no prior model artifact binding to roll back to`,
            );
          }
          fallbackBundleDigest = priorRow.bundle_digest ? String(priorRow.bundle_digest) : null;
          targetArtifact = await this.resolveModelArtifactInTx(
            access,
            model,
            { artifactId: String(priorRow.model_artifact_id) },
            tx,
          );
        }

        if (explicitBundleDigest) {
          await requireModelBundleEvaluation(this.db, tx ?? this.db.pool, access, model, {
            bundleDigest: explicitBundleDigest,
            artifact: targetArtifact,
            endpoint,
            allowUnapprovedRollback: true,
          });
        }
        const needsReload = Boolean(endpoint.reloadUrl)
          || Boolean(input.verifyReload)
          || endpoint.requireVerifiedReload;
        let transitionLeaseId: string | null = null;
        if (needsReload) {
          if (client) {
            throw new Conflict('Two-phase verified model reload cannot run inside a caller-managed database transaction');
          }
          if (!endpoint.reloadUrl) {
            throw new Conflict(
              `Verified model reload is required for compute endpoint "${endpoint.name}@${endpoint.version}" but reloadUrl is not configured`,
            );
          }
          transitionLeaseId = await this.acquireReloadLeaseInTx(
            scopeOwner,
            model.document.id,
            endpoint.id,
            `${endpoint.name}@${endpoint.version}`,
            this.computeReloadLeaseTtlMs(endpoint),
            tx!,
          );
        }
        return { endpoint, currentActive, targetArtifact, fallbackBundleDigest, needsReload, transitionLeaseId };
      };
      return client ? runPreflight(client) : this.db.transaction(runPreflight);
    });

    const effectiveBundleDigest = explicitBundleDigest ?? preflight.fallbackBundleDigest;
    const { needsReload, transitionLeaseId } = preflight;
    let reloadReceipt: EndpointReloadReceipt | null = null;
    let leaseClearedInCommit = false;

    try {
      // Phase 2 & 3 (Outbound Reload + Optional Health Readback): ZERO DB locks held!
      if (needsReload) {
        reloadReceipt = await this.executeTwoPhaseReload(model, preflight.endpoint, preflight.targetArtifact, {
          transition: 'rollback',
          bundleDigest: effectiveBundleDigest,
          apolloDeliveryId: normalizedApolloDeliveryId,
          reloadIdempotencyKey: input.reloadIdempotencyKey,
          expectedBindingId: preflight.currentActive.id,
          expectedBindingSequence: preflight.currentActive.sequence,
          transitionLeaseId,
        });
      }

      // Phase 4 (Atomic CAS Commit): lock endpoint row, verify config/lease/CAS unconditionally, flip active binding!
      const expectedActiveBindingId = preflight.currentActive.id;
      const runCommit = async (tx: Sql): Promise<EndpointModelBindingTransitionResult> => {
        const lockedEp = (await this.db.query<Record<string, unknown>>(
          `SELECT id, name, version, classification, reload_url, health_url, require_verified_reload,
                  active_reload_lease_id,
                  (active_reload_lease_id IS NOT NULL AND active_reload_lease_expires_at > now()) AS lease_active
           FROM ${this.db.schema}.compute_endpoints
           WHERE id=$1 AND owner=$2 AND ontology=$3
           FOR UPDATE`,
          [preflight.endpoint.id, scopeOwner, model.document.id],
          tx,
        )).rows[0];
        if (!lockedEp) throw new NotFound('Compute endpoint not found');
        const currentReloadUrl = lockedEp.reload_url ? String(lockedEp.reload_url) : null;
        const currentHealthUrl = lockedEp.health_url ? String(lockedEp.health_url) : null;
        const currentRequireVerifiedReload = Boolean(lockedEp.require_verified_reload);
        if (
          currentReloadUrl !== preflight.endpoint.reloadUrl
          || currentHealthUrl !== preflight.endpoint.healthUrl
          || currentRequireVerifiedReload !== preflight.endpoint.requireVerifiedReload
        ) {
          throw new Conflict(
            `Compute endpoint "${preflight.endpoint.name}@${preflight.endpoint.version}" reload/health verification configuration changed during rollback transition`,
          );
        }
        const currentLeaseId = lockedEp.active_reload_lease_id ? String(lockedEp.active_reload_lease_id) : null;
        if (transitionLeaseId) {
          if (currentLeaseId !== transitionLeaseId) {
            throw new Conflict(
              `Compute endpoint "${preflight.endpoint.name}@${preflight.endpoint.version}" rollback reload lease was lost or superseded before commit`,
            );
          }
        } else if (lockedEp.lease_active) {
          throw new Conflict(
            `Compute endpoint "${preflight.endpoint.name}@${preflight.endpoint.version}" already has a model reload transition in progress (lease ${currentLeaseId}); retry after the active transition completes`,
          );
        }

        const targetArtifact = await this.resolveModelArtifactInTx(
          access,
          model,
          { artifactId: preflight.targetArtifact.id },
          tx,
        );

        const result = await this.bindEndpointModelInTx(
          access,
          model,
          {
            id: String(lockedEp.id),
            name: String(lockedEp.name),
            version: String(lockedEp.version),
            classification: lockedEp.classification as Classification,
          },
          targetArtifact,
          {
            transition: 'rollback',
            bundleDigest: effectiveBundleDigest,
            apolloDeliveryId: normalizedApolloDeliveryId,
            reloadReceipt,
            verifyReload: Boolean(input.verifyReload),
            reason: input.reason ?? `rollback from ${preflight.currentActive.modelName}@${preflight.currentActive.modelVersion}`,
            expectedActiveBindingId,
            enforceCas: true,
            validateExplicitBundleOnRollback: Boolean(explicitBundleDigest),
          },
          tx,
        );
        if (transitionLeaseId) {
          await this.db.query(
            `UPDATE ${this.db.schema}.compute_endpoints
             SET active_reload_lease_id = NULL,
                 active_reload_lease_expires_at = NULL
             WHERE id=$1 AND owner=$2 AND ontology=$3 AND active_reload_lease_id=$4`,
            [preflight.endpoint.id, scopeOwner, model.document.id, transitionLeaseId],
            tx,
          );
        }
        return result;
      };
      try {
        const result = await this.db.withOwner(access.actorOwner, () =>
          client ? runCommit(client) : this.db.transaction(runCommit),
        );
        leaseClearedInCommit = true;
        return result;
      } catch (commitErr) {
        if (reloadReceipt) {
          await this.compensateAfterPhase4Abort(
            access,
            model,
            preflight.endpoint.id,
            preflight.targetArtifact.artifactDigest,
            transitionLeaseId,
            commitErr,
          );
        }
        throw commitErr;
      }
    } finally {
      if (transitionLeaseId && !leaseClearedInCommit) {
        await this.releaseReloadLease(access, model, preflight.endpoint.id, transitionLeaseId);
      }
    }
  }

  async getActiveEndpointModelBinding(
    access: Access,
    model: PublishedOntology,
    target: { endpointId?: string; endpointName?: string; endpointVersion?: string },
    client?: Sql,
  ): Promise<EndpointModelBindingRecord | null> {
    const endpoint = await this.resolveEndpoint(
      access,
      model,
      { endpointId: target.endpointId, name: target.endpointName, version: target.endpointVersion },
      client,
    );
    const scopeOwner = access.principal.owner;
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query<Record<string, unknown>>(
        `SELECT b.*, a.classification AS artifact_classification
         FROM ${this.db.schema}.ml_endpoint_model_bindings b
         JOIN ${this.db.schema}.ml_model_artifacts a
           ON a.id = b.model_artifact_id
          AND a.owner = b.owner
          AND a.ontology = b.ontology
         WHERE b.owner=$1 AND b.ontology=$2 AND b.endpoint_id=$3 AND b.binding_status='active'
         LIMIT 1`,
        [scopeOwner, model.document.id, endpoint.id],
        client,
      ),
    );
    if (!row) return null;
    access.requireDataClassification((row.artifact_classification as Classification) ?? internalClassification);
    return mapEndpointModelBindingRow(row);
  }

  async listEndpointModelBindings(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<EndpointModelBindingRecord[]> {
    const input = listEndpointModelBindingsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `SELECT b.*, e.classification AS endpoint_classification, a.classification AS artifact_classification
               FROM ${this.db.schema}.ml_endpoint_model_bindings b
               JOIN ${this.db.schema}.compute_endpoints e ON e.id = b.endpoint_id
               JOIN ${this.db.schema}.ml_model_artifacts a ON a.id = b.model_artifact_id
               WHERE b.owner=$1 AND b.ontology=$2`;
    if (input.endpointId) {
      params.push(input.endpointId);
      sql += ` AND b.endpoint_id=$${params.length}`;
    }
    if (input.endpointName) {
      params.push(input.endpointName);
      sql += ` AND b.endpoint_name=$${params.length}`;
    }
    if (input.endpointVersion) {
      params.push(input.endpointVersion);
      sql += ` AND b.endpoint_version=$${params.length}`;
    }
    if (input.artifactDigest) {
      params.push(input.artifactDigest.toLowerCase());
      sql += ` AND b.artifact_digest=$${params.length}`;
    }
    if (input.modelName) {
      params.push(input.modelName);
      sql += ` AND b.model_name=$${params.length}`;
    }
    if (input.modelVersion) {
      params.push(input.modelVersion);
      sql += ` AND b.model_version=$${params.length}`;
    }
    if (input.bindingStatus) {
      params.push(input.bindingStatus);
      sql += ` AND b.binding_status=$${params.length}`;
    }
    if (input.bundleDigest) {
      params.push(input.bundleDigest.toLowerCase());
      sql += ` AND b.bundle_digest=$${params.length}`;
    }
    sql += ' ORDER BY b.sequence DESC';

    const { rows } = await this.db.withOwner(access.actorOwner, () => this.db.query<Record<string, unknown>>(sql, params, client));
    return rows
      .filter(row => {
        try {
          access.requireDataClassification(row.endpoint_classification as Classification);
          access.requireDataClassification(row.artifact_classification as Classification);
          return true;
        } catch {
          return false;
        }
      })
      .map(mapEndpointModelBindingRow)
      .slice(0, input.limit);
  }

  async recordComputeOutcome(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<PredictionOutcomeRecord> {
    const input = recordComputeOutcomeSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);

    const runRecord = async (tx: Sql): Promise<PredictionOutcomeRecord> => {
      const invRow = (await this.db.query<Record<string, unknown>>(
        `SELECT ci.*, ce.name AS endpoint_name, ce.version AS endpoint_version,
                ce.classification AS endpoint_classification,
                a.classification AS artifact_classification
         FROM ${this.db.schema}.compute_invocations ci
         JOIN ${this.db.schema}.compute_endpoints ce ON ce.id = ci.endpoint_id
         LEFT JOIN ${this.db.schema}.ml_endpoint_model_bindings b
           ON b.id = ci.model_binding_id AND b.owner = ci.owner AND b.ontology = ci.ontology
         LEFT JOIN ${this.db.schema}.ml_model_artifacts a
           ON a.id = b.model_artifact_id AND a.owner = b.owner AND a.ontology = b.ontology
         WHERE ci.id=$1 AND ci.owner=$2 AND ci.ontology=$3`,
        [input.invocationId, scopeOwner, model.document.id],
        tx,
      )).rows[0];
      if (!invRow) throw new NotFound('Compute invocation not found');
      const invocation = mapInvocationRow(invRow);
      const effectiveOutcomeClassification = combineClassification(
        invocation.classification,
        invRow.endpoint_classification as Classification | undefined,
        invRow.artifact_classification as Classification | undefined,
      );
      access.requireDataClassification(effectiveOutcomeClassification);

      if (invocation.functionName) {
        const hasExecGrant = access.allows({
          ontology: model.document.id,
          permission: 'execute_function',
          resource: `${model.document.id}/function/${invocation.functionName}`,
        });
        const hasEditGrant = access.allows({
          ontology: model.document.id,
          permission: 'edit_definition',
          resource: model.document.id,
        });
        if (!hasExecGrant && !hasEditGrant) {
          access.require(model.document.id, 'execute_function', `${model.document.id}/function/${invocation.functionName}`);
        }
      } else {
        access.require(model.document.id, 'edit_definition', model.document.id);
      }

      if (invocation.status !== 'succeeded') {
        throw new Conflict(
          `Cannot record prediction outcome for compute invocation "${invocation.id}" with status "${invocation.status}" (requires succeeded)`,
        );
      }

      const id = randomUUID();
      const observedAt = input.observedAt ?? new Date().toISOString();
      const idempotencyKey = input.idempotencyKey ?? null;

      if (idempotencyKey) {
        const inserted = await this.db.query<Record<string, unknown>>(
          `INSERT INTO ${this.db.schema}.ml_prediction_outcomes
            (id, owner, ontology, invocation_id, endpoint_id, endpoint_name, endpoint_version,
             model_artifact_digest, model_name, model_version,
             input_digest, output_digest, predicted_result,
             actual_value, outcome_label, error_metrics, observed_at,
             linked_object_type, linked_object_id, decision_id,
             metadata, classification, idempotency_key, recorded_by)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24)
           ON CONFLICT (owner, ontology, invocation_id, idempotency_key) WHERE idempotency_key IS NOT NULL
           DO NOTHING
           RETURNING *`,
          [
            id,
            scopeOwner,
            model.document.id,
            invocation.id,
            invocation.endpointId,
            String(invRow.endpoint_name),
            String(invRow.endpoint_version),
            invocation.modelArtifactDigest,
            invocation.modelName,
            invocation.modelVersion,
            invocation.inputDigest,
            invocation.outputDigest,
            invocation.result !== null ? JSON.stringify(invocation.result) : null,
            input.actualValue !== undefined ? JSON.stringify(input.actualValue) : null,
            input.outcomeLabel ?? null,
            JSON.stringify(input.errorMetrics),
            observedAt,
            input.linkedObjectType ?? null,
            input.linkedObjectId ?? null,
            input.decisionId ?? null,
            JSON.stringify(input.metadata),
            JSON.stringify(effectiveOutcomeClassification),
            idempotencyKey,
            access.actorOwner,
          ],
          tx,
        );
        if (inserted.rows[0]) {
          return { ...mapPredictionOutcomeRow(inserted.rows[0]), duplicate: false };
        }
        const existingRow = (await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.ml_prediction_outcomes
           WHERE owner=$1 AND ontology=$2 AND invocation_id=$3 AND idempotency_key=$4`,
          [scopeOwner, model.document.id, invocation.id, idempotencyKey],
          tx,
        )).rows[0];
        if (!existingRow) {
          throw new Conflict('Concurrent outcome idempotency claim could not be resolved');
        }
        const existing = mapPredictionOutcomeRow(existingRow);
        access.requireDataClassification(existing.classification);

        const existingPayloadDigest = digest({
          actualValue: existing.actualValue ?? null,
          outcomeLabel: existing.outcomeLabel ?? null,
          errorMetrics: existing.errorMetrics ?? {},
          linkedObjectType: existing.linkedObjectType ?? null,
          linkedObjectId: existing.linkedObjectId ?? null,
          decisionId: existing.decisionId ?? null,
          metadata: existing.metadata ?? {},
        });
        const incomingPayloadDigest = digest({
          actualValue: input.actualValue ?? null,
          outcomeLabel: input.outcomeLabel ?? null,
          errorMetrics: input.errorMetrics,
          linkedObjectType: input.linkedObjectType ?? null,
          linkedObjectId: input.linkedObjectId ?? null,
          decisionId: input.decisionId ?? null,
          metadata: input.metadata,
        });
        const observedAtMismatch = input.observedAt !== undefined
          && Date.parse(existing.observedAt) !== Date.parse(input.observedAt);
        if (existingPayloadDigest !== incomingPayloadDigest || observedAtMismatch) {
          throw new Conflict(
            `Prediction outcome idempotencyKey "${idempotencyKey}" already used for invocation "${invocation.id}" with a different payload`,
          );
        }
        return { ...existing, duplicate: true };
      }

      const { rows: [inserted] } = await this.db.query<Record<string, unknown>>(
        `INSERT INTO ${this.db.schema}.ml_prediction_outcomes
          (id, owner, ontology, invocation_id, endpoint_id, endpoint_name, endpoint_version,
           model_artifact_digest, model_name, model_version,
           input_digest, output_digest, predicted_result,
           actual_value, outcome_label, error_metrics, observed_at,
           linked_object_type, linked_object_id, decision_id,
           metadata, classification, idempotency_key, recorded_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,NULL,$23)
         RETURNING *`,
        [
          id,
          scopeOwner,
          model.document.id,
          invocation.id,
          invocation.endpointId,
          String(invRow.endpoint_name),
          String(invRow.endpoint_version),
          invocation.modelArtifactDigest,
          invocation.modelName,
          invocation.modelVersion,
          invocation.inputDigest,
          invocation.outputDigest,
          invocation.result !== null ? JSON.stringify(invocation.result) : null,
          input.actualValue !== undefined ? JSON.stringify(input.actualValue) : null,
          input.outcomeLabel ?? null,
          JSON.stringify(input.errorMetrics),
          observedAt,
          input.linkedObjectType ?? null,
          input.linkedObjectId ?? null,
          input.decisionId ?? null,
          JSON.stringify(input.metadata),
          JSON.stringify(effectiveOutcomeClassification),
          access.actorOwner,
        ],
        tx,
      );
      return { ...mapPredictionOutcomeRow(inserted!), duplicate: false };
    };

    const record = await this.db.withOwner(access.actorOwner, () =>
      client ? runRecord(client) : this.db.transaction(runRecord),
    );
    if (this.sqliteOutcomeStore && !record.duplicate) {
      await this.sqliteOutcomeStore.recordOutcome(record);
    }
    return record;
  }

  async listComputeOutcomesPage(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<ComputeOutcomesPage> {
    const input = listComputeOutcomesSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const cursorState = input.cursor ? decodeKeysetCursor(input.cursor, 'compute outcomes') : null;
    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `SELECT *, to_char(observed_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cursor_ts
               FROM ${this.db.schema}.ml_prediction_outcomes
               WHERE owner=$1 AND ontology=$2
                 AND ${access.dataClassificationSql(params, 'classification')}`;
    if (input.invocationId) {
      params.push(input.invocationId);
      sql += ` AND invocation_id=$${params.length}`;
    }
    if (input.endpointId) {
      params.push(input.endpointId);
      sql += ` AND endpoint_id=$${params.length}`;
    }
    if (input.endpointName) {
      params.push(input.endpointName);
      sql += ` AND endpoint_name=$${params.length}`;
    }
    if (input.modelArtifactDigest) {
      params.push(input.modelArtifactDigest.toLowerCase());
      sql += ` AND model_artifact_digest=$${params.length}`;
    }
    if (input.modelName) {
      params.push(input.modelName);
      sql += ` AND model_name=$${params.length}`;
    }
    if (input.modelVersion) {
      params.push(input.modelVersion);
      sql += ` AND model_version=$${params.length}`;
    }
    if (input.outcomeLabel) {
      params.push(input.outcomeLabel);
      sql += ` AND outcome_label=$${params.length}`;
    }
    if (input.linkedObjectType) {
      params.push(input.linkedObjectType);
      sql += ` AND linked_object_type=$${params.length}`;
    }
    if (input.linkedObjectId) {
      params.push(input.linkedObjectId);
      sql += ` AND linked_object_id=$${params.length}`;
    }
    if (input.decisionId) {
      params.push(input.decisionId);
      sql += ` AND decision_id=$${params.length}`;
    }
    if (input.sinceObservedAt) {
      params.push(input.sinceObservedAt);
      sql += ` AND observed_at >= $${params.length}::timestamptz`;
    }
    if (input.untilObservedAt) {
      params.push(input.untilObservedAt);
      sql += ` AND observed_at <= $${params.length}::timestamptz`;
    }
    if (input.beforeObservedAt) {
      params.push(input.beforeObservedAt);
      sql += ` AND observed_at < $${params.length}::timestamptz`;
    }
    if (cursorState) {
      params.push(cursorState.ts, cursorState.id);
      sql += ` AND (observed_at, id) < ($${params.length - 1}::timestamptz, $${params.length}::uuid)`;
    }
    params.push(input.limit + 1);
    sql += ` ORDER BY observed_at DESC, id DESC LIMIT $${params.length}`;

    const { rows } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query<Record<string, unknown>>(sql, params, client),
    );
    const authorized: { record: PredictionOutcomeRecord; cursorTs: string }[] = [];
    for (const row of rows) {
      const outcome = mapPredictionOutcomeRow(row);
      try {
        access.requireDataClassification(outcome.classification);
        authorized.push({ record: outcome, cursorTs: String(row.cursor_ts) });
      } catch {
        // Defense-in-depth: SQL predicate already filtered unauthorized rows.
      }
    }

    const hasMore = authorized.length > input.limit;
    const sliced = authorized.slice(0, input.limit);
    const items = sliced.map(entry => entry.record);
    const nextCursor = hasMore && sliced.length > 0
      ? encodeKeysetCursor(sliced[sliced.length - 1]!.cursorTs, sliced[sliced.length - 1]!.record.id)
      : undefined;
    return nextCursor ? { items, cursor: nextCursor } : { items };
  }

  async listComputeOutcomes(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<PredictionOutcomeRecord[]> {
    const page = await this.listComputeOutcomesPage(access, model, raw, client);
    return page.items;
  }

  async summarizeComputeOutcomes(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeOutcomeDriftSummary> {
    const input = summarizeComputeOutcomesSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    // Resolve target endpoint(s) respecting RLS and classification.
    let primaryEndpoint: ComputeEndpointRecord;
    let endpointIds: string[];
    if (input.endpointId) {
      primaryEndpoint = await this.resolveEndpoint(
        access,
        model,
        { endpointId: input.endpointId, name: input.endpointName, version: input.endpointVersion },
        client,
      );
      endpointIds = [primaryEndpoint.id];
    } else if (input.endpointVersion) {
      primaryEndpoint = await this.resolveEndpoint(
        access,
        model,
        { name: input.endpointName, version: input.endpointVersion },
        client,
      );
      endpointIds = [primaryEndpoint.id];
    } else {
      const matchingEndpoints = await this.list(access, model, { name: input.endpointName, limit: 200 }, client);
      if (matchingEndpoints.length === 0) {
        throw new NotFound(`Compute endpoint "${input.endpointName}" not found`);
      }
      primaryEndpoint = matchingEndpoints.find(e => e.status === 'active') ?? matchingEndpoints[0]!;
      endpointIds = matchingEndpoints.map(e => e.id);
    }

    const normalizedModelDigest = input.modelArtifactDigest?.toLowerCase() ?? null;
    const normalizedBaselineDigest = input.baselineModelArtifactDigest?.toLowerCase() ?? null;
    const sampleCap = 10_000;

    return this.db.withOwner(access.actorOwner, async () => {
      // 1. Invocation statistics for the filtered endpoint(s) and model/window.
      const invParams: unknown[] = [scopeOwner, model.document.id, endpointIds];
      let invSql = `SELECT id, status, duration_ms, classification, model_artifact_digest
                    FROM ${this.db.schema}.compute_invocations
                    WHERE owner=$1 AND ontology=$2 AND endpoint_id = ANY($3::uuid[])
                      AND ${access.dataClassificationSql(invParams, 'classification')}`;
      if (normalizedModelDigest) {
        invParams.push(normalizedModelDigest);
        invSql += ` AND model_artifact_digest=$${invParams.length}`;
      }
      if (input.modelName) {
        invParams.push(input.modelName);
        invSql += ` AND model_name=$${invParams.length}`;
      }
      if (input.modelVersion) {
        invParams.push(input.modelVersion);
        invSql += ` AND model_version=$${invParams.length}`;
      }
      if (input.sinceObservedAt) {
        invParams.push(input.sinceObservedAt);
        invSql += ` AND created_at >= $${invParams.length}::timestamptz`;
      }
      if (input.untilObservedAt) {
        invParams.push(input.untilObservedAt);
        invSql += ` AND created_at <= $${invParams.length}::timestamptz`;
      }
      invParams.push(sampleCap + 1);
      invSql += ` ORDER BY created_at DESC, id DESC LIMIT $${invParams.length}`;

      const rawInvRows = (await this.db.query<{
        id: string;
        status: ComputeInvocationStatus;
        duration_ms: number;
        classification: Classification;
        model_artifact_digest: string | null;
      }>(invSql, invParams, client)).rows;
      const invTruncated = rawInvRows.length > sampleCap;
      const invRows = rawInvRows.slice(0, sampleCap).filter(row => {
        try {
          access.requireDataClassification(row.classification ?? internalClassification);
          return true;
        } catch {
          return false;
        }
      });

      const counts: Record<ComputeInvocationStatus, number> = {
        pending: 0,
        queued: 0,
        running: 0,
        succeeded: 0,
        failed: 0,
        unknown: 0,
      };
      const durations: number[] = [];
      const invModelDigests = new Set<string>();
      for (const row of invRows) {
        counts[row.status] = (counts[row.status] ?? 0) + 1;
        const d = Number(row.duration_ms);
        if (Number.isFinite(d) && d >= 0) durations.push(d);
        if (row.model_artifact_digest) {
          invModelDigests.add(String(row.model_artifact_digest).toLowerCase());
        }
      }
      const totalInvocations = invRows.length;
      const errorRate = totalInvocations > 0 ? (counts.failed + counts.unknown) / totalInvocations : 0;

      // 2. Outcome statistics & errorMetrics numeric aggregates.
      const fetchOutcomeRows = async (
        digestFilter: string | null,
        options: { applyTargetModelFilter: boolean; applyTimeWindow: boolean },
      ): Promise<{
        rows: {
          invocation_id: string;
          model_artifact_digest: string | null;
          outcome_label: string | null;
          error_metrics: Record<string, unknown>;
          classification: Classification;
        }[];
        truncated: boolean;
      }> => {
        const outParams: unknown[] = [scopeOwner, model.document.id, endpointIds];
        let outSql = `SELECT invocation_id, model_artifact_digest, outcome_label, error_metrics, classification
                      FROM ${this.db.schema}.ml_prediction_outcomes
                      WHERE owner=$1 AND ontology=$2 AND endpoint_id = ANY($3::uuid[])
                        AND ${access.dataClassificationSql(outParams, 'classification')}`;
        if (digestFilter) {
          outParams.push(digestFilter);
          outSql += ` AND model_artifact_digest=$${outParams.length}`;
        }
        if (options.applyTargetModelFilter && input.modelName) {
          outParams.push(input.modelName);
          outSql += ` AND model_name=$${outParams.length}`;
        }
        if (options.applyTargetModelFilter && input.modelVersion) {
          outParams.push(input.modelVersion);
          outSql += ` AND model_version=$${outParams.length}`;
        }
        if (options.applyTimeWindow && input.sinceObservedAt) {
          outParams.push(input.sinceObservedAt);
          outSql += ` AND observed_at >= $${outParams.length}::timestamptz`;
        }
        if (options.applyTimeWindow && input.untilObservedAt) {
          outParams.push(input.untilObservedAt);
          outSql += ` AND observed_at <= $${outParams.length}::timestamptz`;
        }
        outParams.push(sampleCap + 1);
        outSql += ` ORDER BY observed_at DESC, id DESC LIMIT $${outParams.length}`;
        const rawOut = (await this.db.query<{
          invocation_id: string;
          model_artifact_digest: string | null;
          outcome_label: string | null;
          error_metrics: Record<string, unknown>;
          classification: Classification;
        }>(outSql, outParams, client)).rows;
        const truncated = rawOut.length > sampleCap;
        const filtered = rawOut.slice(0, sampleCap).filter(row => {
          try {
            access.requireDataClassification(row.classification ?? internalClassification);
            return true;
          } catch {
            return false;
          }
        });
        return { rows: filtered, truncated };
      };

      const collectMetricAggregates = (
        rows: readonly { error_metrics: Record<string, unknown> }[],
      ): Record<string, NumericMetricAggregate> => {
        const buckets = new Map<string, number[]>();
        for (const row of rows) {
          const metrics = row.error_metrics && typeof row.error_metrics === 'object' && !Array.isArray(row.error_metrics)
            ? row.error_metrics
            : {};
          for (const [k, v] of Object.entries(metrics)) {
            if (typeof v === 'number' && Number.isFinite(v)) {
              let arr = buckets.get(k);
              if (!arr) {
                arr = [];
                buckets.set(k, arr);
              }
              arr.push(v);
            }
          }
        }
        const result: Record<string, NumericMetricAggregate> = {};
        for (const key of [...buckets.keys()].sort()) {
          result[key] = computeNumericStats(buckets.get(key)!);
        }
        return result;
      };

      const { rows: outcomeRows, truncated: outcomesTruncated } = await fetchOutcomeRows(normalizedModelDigest, {
        applyTargetModelFilter: true,
        applyTimeWindow: true,
      });
      const distinctInvocations = new Set<string>();
      const outcomeModelDigests = new Set<string>();
      const labelCounts = new Map<string, number>();
      let labeledOutcomeCount = 0;

      for (const row of outcomeRows) {
        distinctInvocations.add(String(row.invocation_id));
        if (row.model_artifact_digest) {
          outcomeModelDigests.add(String(row.model_artifact_digest).toLowerCase());
        }
        if (row.outcome_label) {
          labeledOutcomeCount += 1;
          labelCounts.set(row.outcome_label, (labelCounts.get(row.outcome_label) ?? 0) + 1);
        }
      }
      const outcomeLabelHistogram: Record<string, number> = {};
      for (const label of [...labelCounts.keys()].sort()) {
        outcomeLabelHistogram[label] = labelCounts.get(label)!;
      }
      const outcomeCount = outcomeRows.length;
      const distinctInvocationCount = distinctInvocations.size;
      const outcomeLabelCoverage = outcomeCount > 0 ? labeledOutcomeCount / outcomeCount : 0;
      const invocationOutcomeCoverage = counts.succeeded > 0 ? Math.min(1, distinctInvocationCount / counts.succeeded) : 0;
      const labelCoverage = counts.succeeded > 0 ? invocationOutcomeCoverage : outcomeLabelCoverage;
      const errorMetrics = collectMetricAggregates(outcomeRows);

      // 3. Resolve target ModelArtifact (for evalSummary baseline fallback) and optional explicit baseline artifact.
      const lookupArtifactByDigest = async (
        artDigest: string,
        nameHint?: string,
        versionHint?: string,
      ): Promise<ModelArtifactRecord | null> => {
        const params: unknown[] = [scopeOwner, model.document.id, artDigest.toLowerCase()];
        let sql = `SELECT * FROM ${this.db.schema}.ml_model_artifacts
                   WHERE owner=$1 AND ontology=$2 AND artifact_digest=$3`;
        if (nameHint) {
          params.push(nameHint);
          sql += ` AND model_name=$${params.length}`;
        }
        if (versionHint) {
          params.push(versionHint);
          sql += ` AND model_version=$${params.length}`;
        }
        sql += ' ORDER BY created_at DESC LIMIT 1';
        const row = (await this.db.query<Record<string, unknown>>(sql, params, client)).rows[0];
        if (!row) return null;
        const art = mapModelArtifactRow(row);
        try {
          access.requireDataClassification(art.classification);
          return art;
        } catch {
          return null;
        }
      };

      const lookupArtifactByNameVersion = async (
        modelName: string,
        modelVersion: string,
      ): Promise<ModelArtifactRecord | null> => {
        const row = (await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.ml_model_artifacts
           WHERE owner=$1 AND ontology=$2 AND model_name=$3 AND model_version=$4
           LIMIT 1`,
          [scopeOwner, model.document.id, modelName, modelVersion],
          client,
        )).rows[0];
        if (!row) return null;
        const art = mapModelArtifactRow(row);
        try {
          access.requireDataClassification(art.classification);
          return art;
        } catch {
          return null;
        }
      };

      let targetArtifact: ModelArtifactRecord | null = null;
      if (normalizedModelDigest) {
        targetArtifact = await lookupArtifactByDigest(normalizedModelDigest, input.modelName, input.modelVersion);
      } else if (input.modelName && input.modelVersion) {
        targetArtifact = await lookupArtifactByNameVersion(input.modelName, input.modelVersion);
      } else if (input.modelName || input.modelVersion) {
        if (outcomeModelDigests.size === 1) {
          targetArtifact = await lookupArtifactByDigest([...outcomeModelDigests][0]!, input.modelName, input.modelVersion);
        } else if (invModelDigests.size === 1) {
          targetArtifact = await lookupArtifactByDigest([...invModelDigests][0]!, input.modelName, input.modelVersion);
        } else if (
          primaryEndpoint.activeModelBinding
          && (!input.modelName || primaryEndpoint.activeModelBinding.modelName === input.modelName)
          && (!input.modelVersion || primaryEndpoint.activeModelBinding.modelVersion === input.modelVersion)
        ) {
          targetArtifact = await lookupArtifactByDigest(
            primaryEndpoint.activeModelBinding.artifactDigest,
            primaryEndpoint.activeModelBinding.modelName,
            primaryEndpoint.activeModelBinding.modelVersion,
          );
        }
      } else if (primaryEndpoint.activeModelBinding) {
        targetArtifact = await lookupArtifactByDigest(
          primaryEndpoint.activeModelBinding.artifactDigest,
          primaryEndpoint.activeModelBinding.modelName,
          primaryEndpoint.activeModelBinding.modelVersion,
        );
      } else if (outcomeModelDigests.size === 1) {
        targetArtifact = await lookupArtifactByDigest([...outcomeModelDigests][0]!);
      } else if (invModelDigests.size === 1) {
        targetArtifact = await lookupArtifactByDigest([...invModelDigests][0]!);
      }

      let baselineComparison: ComputeOutcomeBaselineComparison = {
        source: 'none',
        baselineArtifactDigest: null,
        baselineModelName: null,
        baselineModelVersion: null,
        baselineEvalSummary: null,
        baselineOutcomeCount: 0,
        baselineMetrics: {},
        deltas: {},
      };

      if (normalizedBaselineDigest) {
        const baselineArtifact = await lookupArtifactByDigest(normalizedBaselineDigest);
        if (!baselineArtifact) {
          throw new NotFound(`Baseline ModelArtifact (${normalizedBaselineDigest}) not found`);
        }
        let baselineOutcomeResult = await fetchOutcomeRows(normalizedBaselineDigest, {
          applyTargetModelFilter: false,
          applyTimeWindow: true,
        });
        if (baselineOutcomeResult.rows.length === 0 && (input.sinceObservedAt || input.untilObservedAt)) {
          baselineOutcomeResult = await fetchOutcomeRows(normalizedBaselineDigest, {
            applyTargetModelFilter: false,
            applyTimeWindow: false,
          });
        }
        const baselineMetrics = collectMetricAggregates(baselineOutcomeResult.rows);
        const deltas: Record<string, MetricDriftDelta> = {};
        for (const [metric, agg] of Object.entries(errorMetrics)) {
          if (agg.mean === null) continue;
          const baseOutcomeMean = baselineMetrics[metric]?.mean;
          const baseEvalVal = baselineArtifact.evalSummary[metric];
          if (typeof baseOutcomeMean === 'number' && Number.isFinite(baseOutcomeMean)) {
            const delta = agg.mean - baseOutcomeMean;
            deltas[metric] = {
              metric,
              observedMean: agg.mean,
              baselineValue: baseOutcomeMean,
              delta,
              relativeDelta: baseOutcomeMean !== 0 ? delta / Math.abs(baseOutcomeMean) : null,
              baselineSource: 'baseline_outcomes',
            };
          } else if (typeof baseEvalVal === 'number' && Number.isFinite(baseEvalVal)) {
            const delta = agg.mean - baseEvalVal;
            deltas[metric] = {
              metric,
              observedMean: agg.mean,
              baselineValue: baseEvalVal,
              delta,
              relativeDelta: baseEvalVal !== 0 ? delta / Math.abs(baseEvalVal) : null,
              baselineSource: 'baseline_eval_summary',
            };
          }
        }
        baselineComparison = {
          source: 'baseline_artifact',
          baselineArtifactDigest: baselineArtifact.artifactDigest,
          baselineModelName: baselineArtifact.modelName,
          baselineModelVersion: baselineArtifact.modelVersion,
          baselineEvalSummary: baselineArtifact.evalSummary,
          baselineOutcomeCount: baselineOutcomeResult.rows.length,
          baselineMetrics,
          deltas,
        };
      } else if (targetArtifact) {
        const deltas: Record<string, MetricDriftDelta> = {};
        for (const [metric, agg] of Object.entries(errorMetrics)) {
          if (agg.mean === null) continue;
          const evalVal = targetArtifact.evalSummary[metric];
          if (typeof evalVal === 'number' && Number.isFinite(evalVal)) {
            const delta = agg.mean - evalVal;
            deltas[metric] = {
              metric,
              observedMean: agg.mean,
              baselineValue: evalVal,
              delta,
              relativeDelta: evalVal !== 0 ? delta / Math.abs(evalVal) : null,
              baselineSource: 'artifact_eval_summary',
            };
          }
        }
        baselineComparison = {
          source: 'target_artifact_eval_summary',
          baselineArtifactDigest: targetArtifact.artifactDigest,
          baselineModelName: targetArtifact.modelName,
          baselineModelVersion: targetArtifact.modelVersion,
          baselineEvalSummary: targetArtifact.evalSummary,
          baselineOutcomeCount: 0,
          baselineMetrics: {},
          deltas,
        };
      }

      return {
        owner: scopeOwner,
        ontology: model.document.id,
        endpoint: {
          id: primaryEndpoint.id,
          rid: primaryEndpoint.rid,
          name: primaryEndpoint.name,
          version: primaryEndpoint.version,
        },
        modelArtifactDigest: normalizedModelDigest ?? targetArtifact?.artifactDigest ?? null,
        modelName: input.modelName ?? targetArtifact?.modelName ?? null,
        modelVersion: input.modelVersion ?? targetArtifact?.modelVersion ?? null,
        targetModelArtifact: targetArtifact
          ? {
              artifactDigest: targetArtifact.artifactDigest,
              modelName: targetArtifact.modelName,
              modelVersion: targetArtifact.modelVersion,
              evalSummary: targetArtifact.evalSummary,
            }
          : null,
        window: {
          sinceObservedAt: input.sinceObservedAt ?? null,
          untilObservedAt: input.untilObservedAt ?? null,
        },
        invocations: {
          total: totalInvocations,
          pending: counts.pending,
          queued: counts.queued,
          running: counts.running,
          succeeded: counts.succeeded,
          failed: counts.failed,
          unknown: counts.unknown,
          errorRate,
          durationMs: computeNumericStats(durations),
          truncated: invTruncated,
        },
        outcomes: {
          outcomeCount,
          labeledOutcomeCount,
          distinctInvocationCount,
          labelCoverage,
          outcomeLabelCoverage,
          invocationOutcomeCoverage,
          outcomeLabelHistogram,
          truncated: outcomesTruncated,
        },
        errorMetrics,
        baselineComparison,
      };
    });
  }

  async completeInvocation(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const input = completeComputeInvocationSchema.parse(raw);
    return this.transitionInvocation(access, model, input, client);
  }

  async reconcileInvocation(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const input = reconcileComputeInvocationSchema.parse(raw);
    return this.transitionInvocation(access, model, input, client);
  }

  private async transitionInvocation(
    access: Access,
    model: PublishedOntology,
    input: {
      invocationId: string;
      status: 'queued' | 'running' | 'succeeded' | 'failed';
      result?: unknown;
      error?: string;
      callbackId?: string;
      externalJobId?: string;
    },
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const runTransition = async (
      tx: Sql,
    ): Promise<
      | ComputeInvocationRecord
      | { record: ComputeInvocationRecord; priorStatus: ComputeInvocationStatus; requestPayload: unknown }
    > => {
      const existingRow = (await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.compute_invocations
         WHERE id=$1 AND owner=$2 AND ontology=$3
         FOR UPDATE`,
        [input.invocationId, scopeOwner, model.document.id],
        tx,
      )).rows[0];
      if (!existingRow) throw new NotFound('Compute invocation not found');
      const existing = mapInvocationRow(existingRow);
      access.requireDataClassification(existing.classification);

      const isTerminalTarget = input.status === 'succeeded' || input.status === 'failed';
      const resultVal = input.status === 'succeeded' ? (input.result ?? {}) : null;
      const outputDigest = resultVal !== null ? digest(resultVal) : null;
      const errorMessage = input.status === 'failed' ? (input.error ?? 'Async compute job failed') : null;
      const payloadDigest = digest({
        status: input.status,
        outputDigest,
        error: errorMessage,
      });

      if (input.callbackId && isTerminalTarget) {
        const receiptRow = (await this.db.query<{ payload_digest: string; status: string }>(
          `SELECT payload_digest, status FROM ${this.db.schema}.compute_callback_receipts
           WHERE owner=$1 AND ontology=$2 AND invocation_id=$3 AND callback_key=$4`,
          [scopeOwner, model.document.id, input.invocationId, input.callbackId],
          tx,
        )).rows[0];
        if (receiptRow) {
          if (receiptRow.payload_digest !== payloadDigest) {
            throw new Conflict(`Callback "${input.callbackId}" was already recorded with a different payload`);
          }
          if (existing.status === 'succeeded' || existing.status === 'failed') {
            return existing;
          }
        }
      }

      if (existing.status === 'succeeded' || existing.status === 'failed') {
        const isIdenticalTerminal =
          isTerminalTarget
          && existing.status === input.status
          && (input.status === 'succeeded'
            ? existing.outputDigest === outputDigest
            : existing.error === errorMessage);
        if (!isIdenticalTerminal) {
          throw new Conflict(`Compute invocation "${existing.id}" is already terminal (${existing.status})`);
        }
        if (input.callbackId) {
          await this.db.query(
            `INSERT INTO ${this.db.schema}.compute_callback_receipts
              (id, owner, ontology, invocation_id, callback_key, payload_digest, status)
             VALUES ($1,$2,$3,$4,$5,$6,$7)
             ON CONFLICT (owner, ontology, invocation_id, callback_key) DO NOTHING`,
            [
              randomUUID(),
              scopeOwner,
              model.document.id,
              input.invocationId,
              input.callbackId,
              payloadDigest,
              input.status,
            ],
            tx,
          );
        }
        return existing;
      }

      if (!isTerminalTarget) {
        const { rows: [reconciled] } = await this.db.query<Record<string, unknown>>(
          `UPDATE ${this.db.schema}.compute_invocations
           SET status=$4,
               external_job_id=COALESCE($5, external_job_id),
               reconciled_at=now(),
               error=NULL
           WHERE id=$1 AND owner=$2 AND ontology=$3
           RETURNING *`,
          [input.invocationId, scopeOwner, model.document.id, input.status, input.externalJobId ?? null],
          tx,
        );
        return mapInvocationRow(reconciled!);
      }

      if (input.status === 'succeeded') {
        let schemaToValidate: unknown = existingRow.output_schema;
        if (schemaToValidate === null || schemaToValidate === undefined) {
          const epRow = (await this.db.query<Record<string, unknown>>(
            `SELECT output_schema FROM ${this.db.schema}.compute_endpoints
             WHERE id=$1 AND owner=$2 AND ontology=$3`,
            [existing.endpointId, scopeOwner, model.document.id],
            tx,
          )).rows[0];
          schemaToValidate = epRow?.output_schema;
        }
        if (schemaToValidate !== null && schemaToValidate !== undefined) {
          validateComputeJsonSchema(schemaToValidate, resultVal, 'output');
        }
      }

      if (input.callbackId) {
        await this.db.query(
          `INSERT INTO ${this.db.schema}.compute_callback_receipts
            (id, owner, ontology, invocation_id, callback_key, payload_digest, status)
           VALUES ($1,$2,$3,$4,$5,$6,$7)
           ON CONFLICT (owner, ontology, invocation_id, callback_key) DO NOTHING`,
          [
            randomUUID(),
            scopeOwner,
            model.document.id,
            input.invocationId,
            input.callbackId,
            payloadDigest,
            input.status,
          ],
          tx,
        );
      }

      const completedAt = new Date().toISOString();
      const totalDurationMs = Math.max(existing.durationMs, Date.now() - Date.parse(existing.createdAt));

      const { rows: [updated] } = await this.db.query(
        `UPDATE ${this.db.schema}.compute_invocations
         SET status=$4,
             result=$5,
             output_digest=$6,
             error=$7,
             duration_ms=$8,
             completed_at=$9,
             external_job_id=COALESCE($10, external_job_id)
         WHERE id=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [
          input.invocationId,
          scopeOwner,
          model.document.id,
          input.status,
          resultVal !== null ? JSON.stringify(resultVal) : null,
          outputDigest,
          errorMessage,
          totalDurationMs,
          completedAt,
          input.externalJobId ?? null,
        ],
        tx,
      );
      return {
        record: mapInvocationRow(updated!),
        priorStatus: existing.status,
        requestPayload: existingRow.request_payload,
      };
    };

    const outcome = await this.db.withOwner(access.actorOwner, () =>
      client ? runTransition(client) : this.db.transaction(runTransition),
    );
    const updatedRecord = 'record' in outcome ? outcome.record : outcome;
    const priorStatus = 'priorStatus' in outcome ? outcome.priorStatus : undefined;
    const requestPayload = 'requestPayload' in outcome ? outcome.requestPayload : undefined;

    // Reconcile held async_callback budget reservation with final terminal token usage / failure outcome.
    if (
      priorStatus
      && priorStatus !== 'pending'
      && (updatedRecord.status === 'succeeded' || updatedRecord.status === 'failed')
      && updatedRecord.budgetReservationId
      && !updatedRecord.ledgerEntryId
    ) {
      const usageRec = updatedRecord.result && typeof updatedRecord.result === 'object' && !Array.isArray(updatedRecord.result)
        ? (updatedRecord.result as Record<string, unknown>).usage
        : undefined;
      const usageObj = usageRec && typeof usageRec === 'object' && !Array.isArray(usageRec)
        ? (usageRec as Record<string, unknown>)
        : undefined;
      const reportedIn = typeof usageObj?.input_tokens === 'number'
        ? usageObj.input_tokens
        : (typeof usageObj?.prompt_tokens === 'number' ? usageObj.prompt_tokens : undefined);
      const reportedOut = typeof usageObj?.output_tokens === 'number'
        ? usageObj.output_tokens
        : (typeof usageObj?.completion_tokens === 'number' ? usageObj.completion_tokens : undefined);
      const reportedCost = typeof usageObj?.actual_cost_microusd === 'number'
        ? usageObj.actual_cost_microusd
        : (typeof usageObj?.cost_microusd === 'number' ? usageObj.cost_microusd : undefined);
      const reqInput = requestPayload && typeof requestPayload === 'object' && !Array.isArray(requestPayload)
        ? (requestPayload as Record<string, unknown>).input
        : requestPayload;
      const finalInputTokens = reportedIn !== undefined ? Math.max(0, Math.trunc(reportedIn)) : estimateTokensFromUnknown(reqInput);
      const finalOutputTokens = reportedOut !== undefined
        ? Math.max(0, Math.trunc(reportedOut))
        : estimateTokensFromUnknown(updatedRecord.result);
      const finalCostMicrousd = reportedCost !== undefined
        ? Math.max(0, Math.trunc(reportedCost))
        : estimateCostMicrousd(finalInputTokens, finalOutputTokens);
      try {
        const settlement = await this.modelEgress.reconcileReservation({
          ontologyId: model.document.id,
          reservationId: updatedRecord.budgetReservationId,
          owner: scopeOwner,
          route: 'compute_registry',
          outcome: updatedRecord.status === 'succeeded' ? 'succeeded' : 'failed',
          actual: updatedRecord.status === 'succeeded'
            ? {
                input_tokens: finalInputTokens,
                output_tokens: finalOutputTokens,
                actual_cost_microusd: finalCostMicrousd,
              }
            : { input_tokens: 0, output_tokens: 0, actual_cost_microusd: 0 },
          errorCode: updatedRecord.status === 'failed' ? 'async_callback_failed' : null,
          authorizedOverride: true,
        });
        if (settlement.ledgerEntryId) {
          const { rows: [patched] } = await this.db.withOwner(access.actorOwner, () =>
            this.db.query<Record<string, unknown>>(
              `UPDATE ${this.db.schema}.compute_invocations
               SET ledger_entry_id = COALESCE(ledger_entry_id, $4)
               WHERE id=$1 AND owner=$2 AND ontology=$3
               RETURNING *`,
              [updatedRecord.id, scopeOwner, model.document.id, settlement.ledgerEntryId],
              client,
            ),
          );
          if (patched) return mapInvocationRow(patched);
        }
      } catch (err) {
        const reason = (err as { details?: { reason?: string } } | null)?.details?.reason;
        if (!(err instanceof NotFound || reason === 'ledger_unconfigured')) {
          throw err;
        }
      }
    }
    return updatedRecord;
  }

  private async executeShadowRoute(params: {
    access: Access;
    model: PublishedOntology;
    ep: ComputeEndpointRecord;
    shadowRoute: EndpointTrafficRoute;
    callerExportedClassification: Classification;
    primaryRecord: ComputeInvocationRecord;
    inputPayload: Record<string, unknown>;
    functionName: string | null;
    baseHeaders: Record<string, string>;
  }): Promise<void> {
    const {
      access,
      model,
      ep,
      shadowRoute,
      callerExportedClassification,
      primaryRecord,
      inputPayload,
      functionName,
      baseHeaders,
    } = params;
    const scopeOwner = access.principal.owner;
    const rlsOpts = {
      memberAccess: Boolean(access.principal.memberAccess),
      ontology: model.document.id,
    };
    if (!allowsClassification(ep.classification, callerExportedClassification)) return;

    await this.db.withOwner(access.actorOwner, () => access.refresh(), rlsOpts);
    if (!access.canWriteScope(scopeOwner, model.document.id)) return;
    if (!access.allows({ ontology: model.document.id, permission: 'view_definition', resource: model.document.id })) return;

    const artRow = await this.db.withOwner(access.actorOwner, async () =>
      (await this.db.query<Record<string, unknown>>(
        `SELECT id, artifact_digest, model_name, model_version, classification
         FROM ${this.db.schema}.ml_model_artifacts
         WHERE owner=$1 AND ontology=$2 AND id=$3
         LIMIT 1`,
        [scopeOwner, model.document.id, shadowRoute.artifactId],
      )).rows[0],
      rlsOpts,
    );
    if (!artRow) return;

    const shadowArtClass = (artRow.classification as Classification) ?? internalClassification;
    const effectiveShadowClass = combineClassification(ep.classification, shadowArtClass);
    try {
      access.requireDataClassification(shadowArtClass);
      access.requireDataClassification(effectiveShadowClass);
    } catch {
      return;
    }
    if (!(await access.canDisclose(access.requirements()))) return;
    if (ep.kind === 'llm_model') {
      const decision = await new ModelEgress(
        this.db,
        scopeOwner,
        `${String(artRow.model_name)}:${String(artRow.model_version)}`,
        ep.name,
        this.modelEgress,
      ).decide(combineClassification(effectiveShadowClass, callerExportedClassification), true);
      if (!decision.allowed) return;
    }

    const shadowInvocationId = randomUUID();
    const shadowArtifactDigest = String(artRow.artifact_digest).toLowerCase();
    const shadowModelName = String(artRow.model_name);
    const shadowModelVersion = String(artRow.model_version);
    const shadowUrl = validateHttpJsonUrlBase(shadowRoute.endpointUrl ?? ep.endpointUrl, this.allowLocalHttp);
    const shadowHeaders: Record<string, string> = {
      ...baseHeaders,
      'x-mdn-compute-invocation-id': shadowInvocationId,
      'x-mdn-traffic-role': 'shadow',
      'x-mdn-model-artifact-digest': shadowArtifactDigest,
      'x-mdn-model-name': shadowModelName,
      'x-mdn-model-version': shadowModelVersion,
    };
    const shadowPayload: Record<string, unknown> = {
      invocationId: shadowInvocationId,
      parentInvocationId: primaryRecord.id,
      ontology: model.document.id,
      ontologyRelease: model.release,
      endpointRid: ep.rid,
      functionName,
      executionMode: ep.executionMode,
      trafficRole: 'shadow',
      modelArtifactDigest: shadowArtifactDigest,
      modelName: shadowModelName,
      modelVersion: shadowModelVersion,
      input: inputPayload,
    };

    const shadowStart = Date.now();
    let shadowStatus: ComputeInvocationStatus = 'failed';
    let shadowResult: unknown = null;
    let shadowOutputDigest: string | null = null;
    let shadowError: string | null = null;

    try {
      const resp = ep.kind === 'compute_module' && ep.moduleSpec
        ? await this.moduleRunner.invoke(
            shadowRoute.endpointUrl ? { ...ep, endpointUrl: shadowRoute.endpointUrl } : ep,
            ep.moduleSpec,
            {
              invocationId: shadowInvocationId,
              input: inputPayload,
              headers: shadowHeaders,
              timeoutMs: ep.timeoutMs,
              maxResponseBytes: ep.maxResponseBytes,
              modelArtifactDigest: shadowArtifactDigest,
            },
          )
        : await pinnedHttpPostJson(shadowUrl, shadowHeaders, Buffer.from(JSON.stringify(shadowPayload), 'utf8'), {
            timeoutMs: ep.timeoutMs,
            maxBytes: ep.maxResponseBytes,
            allowLocalHttp: this.allowLocalHttp,
            dnsLookup: this.dnsLookup,
          });
      if (resp.statusCode >= 200 && resp.statusCode < 300) {
        const text = resp.body.toString('utf8');
        shadowResult = text.length > 0 ? JSON.parse(text) : {};
        shadowOutputDigest = digest(shadowResult);
        shadowStatus = 'succeeded';
      } else {
        shadowError = `Shadow route responded with HTTP ${resp.statusCode}`;
      }
    } catch (err) {
      shadowError = err instanceof Error ? err.message : String(err);
    }

    const shadowDurationMs = Math.max(0, Date.now() - shadowStart);
    const outputMatch = shadowStatus === 'succeeded' && shadowOutputDigest !== null && shadowOutputDigest === primaryRecord.outputDigest;
    const latencyDeltaMs = shadowDurationMs - primaryRecord.durationMs;

    await this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async tx => {
        await access.refresh(tx);
        if (!access.canWriteScope(scopeOwner, model.document.id)) return;
        await this.db.query(
          `INSERT INTO ${this.db.schema}.compute_invocations
            (id, owner, ontology, endpoint_id, endpoint_rid, function_name, status,
             classification, input_digest, output_digest, output_schema, endpoint_config_digest,
             idempotency_key, model_artifact_digest, model_name, model_version, model_binding_id,
             traffic_role, request_payload, duration_ms, result, error, actor, completed_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,NULL,$13,$14,$15,NULL,'shadow',$16,$17,$18,$19,$20,now())`,
          [
            shadowInvocationId,
            scopeOwner,
            model.document.id,
            ep.id,
            ep.rid,
            functionName,
            shadowStatus,
            JSON.stringify(effectiveShadowClass),
            primaryRecord.inputDigest,
            shadowOutputDigest,
            JSON.stringify(ep.outputSchema),
            ep.configDigest,
            shadowArtifactDigest,
            shadowModelName,
            shadowModelVersion,
            JSON.stringify(shadowPayload),
            shadowDurationMs,
            shadowResult !== null ? JSON.stringify(shadowResult) : null,
            shadowError,
            access.actorOwner,
          ],
          tx,
        );
        const outcomeId = randomUUID();
        const outcomeLabel = shadowStatus === 'succeeded'
          ? (outputMatch ? 'shadow_match' : 'shadow_mismatch')
          : 'shadow_error';
        const errorMetrics: Record<string, unknown> = {
          latency_ms: shadowDurationMs,
          latency_delta_ms: latencyDeltaMs,
          output_match: outputMatch ? 1 : 0,
          error: shadowStatus === 'succeeded' ? 0 : 1,
        };
        const metadata = {
          trafficRole: 'shadow',
          primaryInvocationId: primaryRecord.id,
          primaryArtifactDigest: primaryRecord.modelArtifactDigest,
          primaryDurationMs: primaryRecord.durationMs,
          shadowDurationMs,
          latencyDeltaMs,
          outputMatch,
        };
        await this.db.query(
          `INSERT INTO ${this.db.schema}.ml_prediction_outcomes
            (id, owner, ontology, invocation_id, endpoint_id, endpoint_name, endpoint_version,
             model_artifact_digest, model_name, model_version, input_digest, output_digest,
             predicted_result, actual_value, outcome_label, error_metrics, observed_at,
             metadata, classification, recorded_by)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,now(),$17,$18,$19)`,
          [
            outcomeId,
            scopeOwner,
            model.document.id,
            shadowInvocationId,
            ep.id,
            ep.name,
            ep.version,
            shadowArtifactDigest,
            shadowModelName,
            shadowModelVersion,
            primaryRecord.inputDigest,
            shadowOutputDigest,
            shadowResult !== null ? JSON.stringify(shadowResult) : null,
            primaryRecord.result !== null ? JSON.stringify(primaryRecord.result) : null,
            outcomeLabel,
            JSON.stringify(errorMetrics),
            JSON.stringify(metadata),
            JSON.stringify(effectiveShadowClass),
            access.actorOwner,
          ],
          tx,
        );
      }),
      rlsOpts,
    );
  }

  /**
   * Configures weighted multi-artifact traffic splitting (`primary` / `canary` / `shadow`) on a
   * Compute Endpoint. Every target artifact must exist, satisfy caller CBAC, and pass ModelEgress
   * clearance (for `llm_model`). Passing `routes: []` clears the traffic split.
   */
  async setEndpointTrafficSplit(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeEndpointRecord> {
    const input = setEndpointTrafficSplitSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    const rlsOpts = {
      memberAccess: Boolean(access.principal.memberAccess),
      ontology: model.document.id,
    };
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const ep = await this.resolveEndpoint(access, model, { endpointId: input.endpointId }, client);

    let splitConfig: EndpointTrafficSplitConfig | null = null;
    if (input.routes.length > 0) {
      const serving = input.routes.filter(r => r.role === 'primary' || r.role === 'canary');
      const shadows = input.routes.filter(r => r.role === 'shadow');
      const primaryRoutes = serving.filter(r => r.role === 'primary');
      if (primaryRoutes.length !== 1) {
        throw new InvalidInput('Traffic split must specify exactly one "primary" route');
      }
      const servingSum = serving.reduce((acc, r) => acc + r.weight, 0);
      if (servingSum !== 100) {
        throw new InvalidInput(`Primary + canary route weights must sum to 100 (got ${servingSum})`);
      }
      for (const s of shadows) {
        if (s.weight < 1 || s.weight > 100) {
          throw new InvalidInput('Shadow route weight must be between 1 and 100');
        }
      }
      const seenRoleArtifact = new Set<string>();
      for (const r of input.routes) {
        const key = `${r.role}:${r.artifactId}`;
        if (seenRoleArtifact.has(key)) {
          throw new InvalidInput(`Duplicate traffic route for role "${r.role}" and artifact ${r.artifactId}`);
        }
        seenRoleArtifact.add(key);
        if (r.endpointUrl) {
          const parsedRouteUrl = validateHttpJsonUrlBase(r.endpointUrl, this.allowLocalHttp);
          if (!this.allowLocalHttp) {
            await resolveValidatedAddresses(parsedRouteUrl.hostname, this.allowLocalHttp, this.dnsLookup);
          }
        }
      }

      const resolvedRoutes: EndpointTrafficRoute[] = [];
      for (const r of input.routes) {
        const artRow = await this.db.withOwner(access.actorOwner, async () =>
          (await this.db.query<Record<string, unknown>>(
            `SELECT id, artifact_digest, model_name, model_version, classification
             FROM ${this.db.schema}.ml_model_artifacts
             WHERE owner=$1 AND ontology=$2 AND id=$3
             LIMIT 1`,
            [scopeOwner, model.document.id, r.artifactId],
            client,
          )).rows[0],
          rlsOpts,
        );
        if (!artRow) {
          throw new NotFound(`ModelArtifact ${r.artifactId} not found for traffic split`);
        }
        const artClass = (artRow.classification as Classification) ?? internalClassification;
        access.requireDataClassification(artClass);
        const combinedClass = combineClassification(ep.classification, artClass);
        access.requireDataClassification(combinedClass);
        if (ep.kind === 'llm_model') {
          const llmDecision = await new ModelEgress(
            this.db,
            scopeOwner,
            `${String(artRow.model_name)}:${String(artRow.model_version)}`,
            ep.name,
            this.modelEgress,
          ).decide(combinedClass, true);
          if (!llmDecision.allowed) {
            throw new ModelEgressDenied();
          }
        }
        resolvedRoutes.push({
          artifactId: String(artRow.id),
          artifactDigest: String(artRow.artifact_digest).toLowerCase(),
          modelName: String(artRow.model_name),
          modelVersion: String(artRow.model_version),
          weight: r.weight,
          role: r.role,
          endpointUrl: r.endpointUrl ?? null,
        });
      }

      splitConfig = {
        routes: resolvedRoutes,
        routingKeyField: input.routingKeyField ?? null,
        updatedBy: access.actorOwner,
        updatedAt: new Date().toISOString(),
      };
    }

    const updated = await this.db.withOwner(access.actorOwner, async () => {
      const { rows: [row] } = await this.db.query<Record<string, unknown>>(
        `UPDATE ${this.db.schema}.compute_endpoints
         SET traffic_split=$4, updated_at=now()
         WHERE id=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [ep.id, scopeOwner, model.document.id, splitConfig ? JSON.stringify(splitConfig) : null],
        client,
      );
      if (!row) throw new NotFound('Compute endpoint not found');
      return mapEndpointRow(row, ep.activeModelBinding);
    }, rlsOpts);
    return updated;
  }

  /**
   * Compares latency, error rate, shadow output parity, and recorded outcome error metrics
   * between primary and canary/shadow model artifacts on a Compute Endpoint.
   */
  async compareCanaryOutcomes(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<CanaryComparisonReport> {
    const input = compareCanaryOutcomesSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    const rlsOpts = {
      memberAccess: Boolean(access.principal.memberAccess),
      ontology: model.document.id,
    };
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const ep = await this.resolveEndpoint(access, model, { endpointId: input.endpointId }, client);
    const routes = ep.trafficSplit?.routes ?? [];
    const primaryRoute = routes.find(r => r.role === 'primary');
    const candidateRoute = routes.find(r => r.role === 'canary') ?? routes.find(r => r.role === 'shadow');

    const primaryDigest = (
      input.primaryArtifactDigest ?? primaryRoute?.artifactDigest ?? ep.activeModelBinding?.artifactDigest ?? ''
    ).toLowerCase();
    const canaryDigest = (
      input.canaryArtifactDigest ?? candidateRoute?.artifactDigest ?? ''
    ).toLowerCase();
    const canaryRole: TrafficSplitRole = candidateRoute?.role ?? 'canary';

    if (!primaryDigest || !canaryDigest) {
      throw new InvalidInput('compareCanaryOutcomes requires primary and canary/shadow artifact digests (configured via trafficSplit or passed explicitly)');
    }

    const collectRole = async (
      artifactDigest: string,
      role: TrafficSplitRole,
      allowUnscopedFallback = false,
    ): Promise<{
      stats: CanaryRoleStats;
      shadowRows: { metadata: Record<string, unknown>; error_metrics: Record<string, unknown> }[];
    }> => {
      const queryInvocations = async (scopeByRole: boolean) => {
        const invParams: unknown[] = [scopeOwner, model.document.id, ep.id, artifactDigest];
        let invSql = `SELECT status, duration_ms, classification
                      FROM ${this.db.schema}.compute_invocations
                      WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3 AND model_artifact_digest=$4
                        AND ${access.dataClassificationSql(invParams, 'classification')}`;
        if (scopeByRole) {
          if (role === 'primary') {
            invSql += ` AND (traffic_role = 'primary' OR traffic_role IS NULL)`;
          } else {
            invParams.push(role);
            invSql += ` AND traffic_role = $${invParams.length}`;
          }
        }
        if (input.sinceObservedAt) {
          invParams.push(input.sinceObservedAt);
          invSql += ` AND created_at >= $${invParams.length}::timestamptz`;
        }
        if (input.untilObservedAt) {
          invParams.push(input.untilObservedAt);
          invSql += ` AND created_at <= $${invParams.length}::timestamptz`;
        }
        invParams.push(input.sampleLimit);
        invSql += ` ORDER BY created_at DESC LIMIT $${invParams.length}`;

        return this.db.withOwner(access.actorOwner, async () =>
          (await this.db.query<{ status: ComputeInvocationStatus; duration_ms: number; classification: Classification }>(
            invSql,
            invParams,
            client,
          )).rows,
          rlsOpts,
        );
      };

      let rawInv = await queryInvocations(true);
      if (rawInv.length === 0 && allowUnscopedFallback && role !== 'primary') {
        rawInv = await queryInvocations(false);
      }
      const visibleInv = rawInv.filter(r => {
        try {
          access.requireDataClassification(r.classification ?? internalClassification);
          return true;
        } catch {
          return false;
        }
      });

      let succeeded = 0;
      let failed = 0;
      const durations: number[] = [];
      for (const r of visibleInv) {
        if (r.status === 'succeeded') succeeded += 1;
        else if (r.status === 'failed' || r.status === 'unknown') failed += 1;
        const d = Number(r.duration_ms);
        if (Number.isFinite(d) && d >= 0) durations.push(d);
      }

      const outParams: unknown[] = [scopeOwner, model.document.id, ep.id, artifactDigest];
      let outSql = `SELECT o.error_metrics, o.metadata, o.classification
                    FROM ${this.db.schema}.ml_prediction_outcomes o
                    LEFT JOIN ${this.db.schema}.compute_invocations ci ON ci.id = o.invocation_id AND ci.owner = o.owner AND ci.ontology = o.ontology
                    WHERE o.owner=$1 AND o.ontology=$2 AND o.endpoint_id=$3 AND o.model_artifact_digest=$4
                      AND ${access.dataClassificationSql(outParams, 'o.classification')}`;
      if (role === 'primary') {
        outSql += ` AND (ci.traffic_role = 'primary' OR ci.traffic_role IS NULL)`;
      } else if (!allowUnscopedFallback) {
        outParams.push(role);
        outSql += ` AND (ci.traffic_role = $${outParams.length} OR o.metadata->>'trafficRole' = $${outParams.length})`;
      }
      if (input.sinceObservedAt) {
        outParams.push(input.sinceObservedAt);
        outSql += ` AND o.observed_at >= $${outParams.length}::timestamptz`;
      }
      if (input.untilObservedAt) {
        outParams.push(input.untilObservedAt);
        outSql += ` AND o.observed_at <= $${outParams.length}::timestamptz`;
      }
      outParams.push(input.sampleLimit);
      outSql += ` ORDER BY o.observed_at DESC LIMIT $${outParams.length}`;

      const rawOut = await this.db.withOwner(access.actorOwner, async () =>
        (await this.db.query<{
          error_metrics: Record<string, unknown>;
          metadata: Record<string, unknown>;
          classification: Classification;
        }>(outSql, outParams, client)).rows,
        rlsOpts,
      );
      const visibleOut = rawOut.filter(r => {
        try {
          access.requireDataClassification(r.classification ?? internalClassification);
          return true;
        } catch {
          return false;
        }
      });

      const buckets = new Map<string, number[]>();
      const shadowRows: { metadata: Record<string, unknown>; error_metrics: Record<string, unknown> }[] = [];
      for (const row of visibleOut) {
        const meta = row.metadata && typeof row.metadata === 'object' ? row.metadata : {};
        if (meta.trafficRole === 'shadow') {
          shadowRows.push({ metadata: meta, error_metrics: row.error_metrics ?? {} });
        }
        const metrics = row.error_metrics && typeof row.error_metrics === 'object' ? row.error_metrics : {};
        for (const [k, v] of Object.entries(metrics)) {
          if (typeof v === 'number' && Number.isFinite(v)) {
            if (!buckets.has(k)) buckets.set(k, []);
            buckets.get(k)!.push(v);
          }
        }
      }
      const errorMetrics: Record<string, NumericMetricAggregate> = {};
      for (const key of [...buckets.keys()].sort()) {
        errorMetrics[key] = computeNumericStats(buckets.get(key)!);
      }
      const total = visibleInv.length;
      return {
        stats: {
          artifactDigest,
          role,
          invocationCount: total,
          succeeded,
          failed,
          errorRate: total > 0 ? failed / total : 0,
          latencyMs: computeNumericStats(durations),
          outcomeCount: visibleOut.length,
          errorMetrics,
        },
        shadowRows,
      };
    };

    const primaryRes = await collectRole(primaryDigest, 'primary', false);
    const canaryRes = await collectRole(canaryDigest, canaryRole, Boolean(input.canaryArtifactDigest));
    const primary = primaryRes.stats;
    const canary = canaryRes.stats;

    let shadowRows = canaryRes.shadowRows;
    if (shadowRows.length === 0) {
      const configuredShadow = routes.find(r => r.role === 'shadow' && r.artifactDigest.toLowerCase() !== canaryDigest);
      if (configuredShadow) {
        shadowRows = (await collectRole(configuredShadow.artifactDigest.toLowerCase(), 'shadow')).shadowRows;
      }
    }

    let outputMatchCount = 0;
    const latencyDeltas: number[] = [];
    for (const sr of shadowRows) {
      if (sr.metadata.outputMatch === true) outputMatchCount += 1;
      const ld = Number(sr.metadata.latencyDeltaMs);
      if (Number.isFinite(ld)) latencyDeltas.push(ld);
    }
    const pairedCount = shadowRows.length;
    const shadowComparison = {
      pairedCount,
      outputMatchCount,
      outputMatchRate: pairedCount > 0 ? outputMatchCount / pairedCount : null,
      meanLatencyDeltaMs: latencyDeltas.length > 0
        ? latencyDeltas.reduce((a, b) => a + b, 0) / latencyDeltas.length
        : null,
    };

    const errorRateDelta = canary.errorRate - primary.errorRate;
    const latencyP50DeltaMs = primary.latencyMs.p50 !== null && canary.latencyMs.p50 !== null
      ? canary.latencyMs.p50 - primary.latencyMs.p50
      : null;
    const latencyP95Ratio = primary.latencyMs.p95 !== null && primary.latencyMs.p95 > 0 && canary.latencyMs.p95 !== null
      ? canary.latencyMs.p95 / primary.latencyMs.p95
      : null;

    const metricDeltas: Record<string, { primaryMean: number; canaryMean: number; delta: number; relativeDelta: number | null }> = {};
    const metricKeys = new Set([...Object.keys(primary.errorMetrics), ...Object.keys(canary.errorMetrics)]);
    for (const k of [...metricKeys].sort()) {
      const pm = primary.errorMetrics[k]?.mean;
      const cm = canary.errorMetrics[k]?.mean;
      if (pm !== null && pm !== undefined && cm !== null && cm !== undefined) {
        const delta = cm - pm;
        metricDeltas[k] = {
          primaryMean: pm,
          canaryMean: cm,
          delta,
          relativeDelta: pm !== 0 ? delta / Math.abs(pm) : null,
        };
      }
    }

    const reasons: string[] = [];
    let verdict: 'healthy' | 'regression' | 'insufficient_data' = 'healthy';
    if (primary.invocationCount === 0 || canary.invocationCount === 0) {
      verdict = 'insufficient_data';
      reasons.push('Insufficient invocations recorded for primary and/or canary artifact');
    } else {
      if (errorRateDelta > input.maxErrorRateDelta) {
        verdict = 'regression';
        reasons.push(`Canary error rate delta (${errorRateDelta.toFixed(4)}) exceeds threshold (${input.maxErrorRateDelta})`);
      }
      if (latencyP95Ratio !== null && latencyP95Ratio > input.maxLatencyP95Ratio) {
        verdict = 'regression';
        reasons.push(`Canary p95 latency ratio (${latencyP95Ratio.toFixed(2)}x) exceeds threshold (${input.maxLatencyP95Ratio}x)`);
      }
    }

    return {
      endpointId: ep.id,
      endpointName: ep.name,
      endpointVersion: ep.version,
      primary,
      canary,
      shadowComparison,
      deltas: {
        errorRateDelta,
        latencyP50DeltaMs,
        latencyP95Ratio,
        metricDeltas,
      },
      verdict,
      reasons,
    };
  }

  async getComputeModuleStatus(
    access: Access,
    model: PublishedOntology,
    endpointIdOrRaw: string | { endpointId: string } | unknown,
    client?: Sql,
  ): Promise<{ endpointId: string; ociImage: string; instance: ComputeModuleInstance | null }> {
    const input = computeModuleControlSchema.parse(
      typeof endpointIdOrRaw === 'string' ? { endpointId: endpointIdOrRaw } : endpointIdOrRaw,
    );
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const ep = await this.resolveEndpoint(access, model, { endpointId: input.endpointId }, client);
    if (ep.kind !== 'compute_module' || !ep.moduleSpec) {
      throw new Conflict(`Compute endpoint "${ep.name}@${ep.version}" is not a compute_module`);
    }
    return {
      endpointId: ep.id,
      ociImage: ep.moduleSpec.ociImage,
      instance: this.moduleRunner.getStatus ? this.moduleRunner.getStatus(ep.id) : null,
    };
  }

  async stopComputeModule(
    access: Access,
    model: PublishedOntology,
    endpointIdOrRaw: string | { endpointId: string } | unknown,
    client?: Sql,
  ): Promise<{ endpointId: string; stopped: boolean; instance: ComputeModuleInstance | null }> {
    const input = computeModuleControlSchema.parse(
      typeof endpointIdOrRaw === 'string' ? { endpointId: endpointIdOrRaw } : endpointIdOrRaw,
    );
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner, model.document.id);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const ep = await this.resolveEndpoint(access, model, { endpointId: input.endpointId }, client);
    if (ep.kind !== 'compute_module' || !ep.moduleSpec) {
      throw new Conflict(`Compute endpoint "${ep.name}@${ep.version}" is not a compute_module`);
    }
    if (this.moduleRunner.stop) {
      await this.moduleRunner.stop(ep.id);
    }
    return {
      endpointId: ep.id,
      stopped: true,
      instance: this.moduleRunner.getStatus ? this.moduleRunner.getStatus(ep.id) : null,
    };
  }
}
