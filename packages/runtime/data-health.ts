import { createHash, randomUUID } from 'node:crypto';
import type { LookupAddress } from 'node:dns';
import http from 'node:http';
import https from 'node:https';
import { isIP, type LookupFunction } from 'node:net';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput, NotFound, PermissionDenied, digest, requireScope } from '../core/identity.js';
import { classificationSchema } from '../ontology/classification.js';
import { ontologyName } from '../ontology/schema.js';
import type { TimeSeriesRef } from '../ontology/time-series.js';
import { Access } from './access.js';
import type { ConsumerLagEntry } from './change-feed.js';
import { latestCommit } from './commit-watermarks.js';
import {
  authorizeDatasourceAccess,
  defaultDnsLookup,
  resolveValidatedAddresses,
  validateHttpJsonUrlBase,
} from './data-connections.js';
import {
  Datasets,
  computeDatasetSchemaDiff,
  datasetBranchNameSchema,
  datasetSchemaSpec,
} from './datasets.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { SHARED_PUBLIC_SCOPE } from './organizations.js';
import { verifiedInputTimes } from './pipeline-input-verification.js';
import {
  PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL,
  PROCESS_NOTIFICATIONS_WAKE_PAYLOAD,
  syncProcessNotificationDispatchTx,
  type NotificationDeliveryState,
} from './process-notifications.js';
import type { NotificationEgressDispatcher } from './notification-egress.js';
import {
  timeSeriesWindowSchema,
  type TimeSeriesBucket,
  type TimeSeriesPoint,
} from './time-series-sync.js';

/**
 * Palantir-native Data Health Check Registry, Deterministic Evaluator,
 * Native TimeSeries Metric Emission, and Zero-LLM Deterministic Alerting (Wave 2 F5).
 *
 * Hard Architectural Invariants:
 * 1. ZERO-LLM INVARIANT: Health evaluation, metric persistence, and alert emission are
 *    100% deterministic SQL/TypeScript operations with zero imports of or calls to any
 *    LLM driver, ModelEgress, or external model provider.
 * 2. FAIL-CLOSED EVALUATION: Missing/deleted target pipelines, data connections,
 *    object types, datasources, or specified consumers, corrupt stored configs, or target
 *    query errors NEVER silently report `healthy`; they deterministically produce
 *    `status = 'error'` (`CHECK_EVALUATION_ERROR`), emit status metric `3` to TimeSeries,
 *    and emit a cooldown-deduplicated alert.
 * 3. NATIVE TIMESERIES: Every evaluation persists numeric health metrics (`status_code`
 *    0=healthy/1=warning/2=critical/3=error plus measured metric series) directly into
 *    Foundry's owner-RLS-protected `time_series_points` store (`sync = 'data_health'`).
 * 4. DETERMINISTIC ALERTING & COOLDOWN: Unhealthy states emit deterministic native
 *    notifications into `process_notifications` (local in-app inbox persistence ONLY) and
 *    `data_health_alerts` carrying `dedupKey = data_health:<ontologyId>:<checkId>:<status>`
 *    with per-check `cooldownSeconds` suppression to prevent alert storms, and clean reset
 *    upon recovery to `healthy`.
 * 5. SENSITIVE-FREE WAKE SIGNAL & EXTERNAL EGRESS BOUNDARY: PostgreSQL `NOTIFY` bypasses
 *    table RLS, so `eigos_data_health` broadcasts ONLY the opaque sensitive-free wake signal
 *    `{"type":"data_health_alert_wake"}`. Consumers MUST read alert details via RLS-protected
 *    queries (or startup/periodic backlog sweep). External egress (F3) uses an immutable
 *    deterministic `delivery_id` and explicit non-delivered states (`pending`,
 *    `delivery_unknown`, `rejected`) under `at_least_once` semantics (never promising
 *    exactly-once for sinks lacking server-side idempotency).
 */

export const DATA_HEALTH_TIME_SERIES_SYNC = 'data_health';
export const DATA_HEALTH_NOTIFY_CHANNEL = 'eigos_data_health';
/**
 * Sensitive-free wake signal broadcast over PostgreSQL `NOTIFY eigos_data_health`.
 * Contains ZERO tenant, owner, ontology, check, alert, notification, dedupKey, status,
 * or reason metadata; consumers woken by this signal MUST read alert rows via RLS-protected queries.
 */
export const DATA_HEALTH_WAKE_PAYLOAD = JSON.stringify({ type: 'data_health_alert_wake' });
/**
 * Explicit delivery semantics for external egress adapters (F3):
 * retries and `delivery_unknown` reconciliation are strictly `at_least_once`.
 * Sinks WITH server-side idempotency deduplicate on `deliveryId`; sinks WITHOUT server-side
 * idempotency carry duplicate delivery risk (never promising exactly-once).
 */
export const DATA_HEALTH_DELIVERY_SEMANTICS = 'at_least_once' as const;
/**
 * Dedicated trusted delivery-adapter authority scope required to record external egress
 * delivery outcomes (`record_data_health_alert_delivery` / `recordAlertDeliveryOutcome`).
 * Ordinary business operators (`ontology:write`) MUST NOT hold this scope and are rejected
 * with 403 (`PermissionDenied`) so pending external alerts cannot be falsely finalized.
 */
export const DATA_HEALTH_DELIVERY_WRITE_SCOPE = 'data_health:delivery:write' as const;
export const DATA_HEALTH_TABLES = [
  'data_health_checks',
  'data_health_evaluations',
  'data_health_alerts',
  'data_health_delivery_attempts',
] as const;

export const DATA_HEALTH_DISPATCH_TABLES = [
  'data_health_check_dispatch',
  'data_health_alert_dispatch',
] as const;

export const DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS = 60;
export const MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS = 1;
export const MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS = 86_400;
export const DEFAULT_DATA_HEALTH_LEASE_MS = 30_000;
export const MIN_DATA_HEALTH_LEASE_MS = 500;
export const MAX_DATA_HEALTH_LEASE_MS = 300_000;

export function dataHealthSchedulerExpandColumns(): readonly { column: string; definition: string }[] {
  return [
    {
      column: 'eval_interval_seconds',
      definition: `integer NOT NULL DEFAULT ${DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS} CHECK (eval_interval_seconds >= ${MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS} AND eval_interval_seconds <= ${MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS})`,
    },
    { column: 'next_eval_at', definition: 'timestamptz' },
    { column: 'eval_lease_token', definition: 'uuid' },
    { column: 'eval_lease_expires_at', definition: 'timestamptz' },
    { column: 'last_scheduled_at', definition: 'timestamptz' },
  ];
}

export const DATA_HEALTH_SCHEDULER_INDEXES: readonly { name: string; table: string; definition: string }[] = [
  {
    name: 'data_health_checks_next_eval_idx',
    table: 'data_health_checks',
    definition: '(owner, ontology, enabled, next_eval_at ASC) WHERE enabled = true',
  },
  {
    name: 'data_health_check_dispatch_due',
    table: 'data_health_check_dispatch',
    definition: '(enabled, next_run_at ASC, check_id ASC) WHERE enabled = true',
  },
  {
    name: 'data_health_alert_dispatch_pending',
    table: 'data_health_alert_dispatch',
    definition: '(delivery_state, emitted_at ASC, alert_id ASC)',
  },
];

/**
 * Thrown when a trusted delivery adapter omits mandatory delivery proof fields
 * (`deliveryId`, `attemptId`, `httpStatus` 2xx, provider receipt `receiptId`/`providerMessageId`,
 * or explicit numeric `businessCode === 0` for structured sinks). Maps to HTTP 422 while leaving alert
 * `delivery_state` unchanged in the sweep queue.
 */
export class DataHealthDeliveryProofError extends InvalidInput {
  readonly reason = 'INVALID_DELIVERY_PROOF' as const;
}

export type DataHealthDeliveryConflictReason =
  | 'delivery_attempt_conflict'
  | 'alert_already_delivered'
  | 'check_deleted_alert_closed'
  | 'delivery_id_mismatch'
  | 'local_inbox_alert_only';

/**
 * Thrown on immutable delivery attempt conflicts (contradictory payload for the same
 * `(deliveryId, attemptId)`), brand-new attempts against an already-delivered alert or
 * closed deleted-check alert, deliveryId mismatch, or external outcome writes to local-only alerts.
 * Maps to HTTP 409 with machine-readable `reason`.
 */
export class DataHealthDeliveryConflictError extends Conflict {
  constructor(
    readonly reason: DataHealthDeliveryConflictReason,
    message: string,
  ) {
    super(message);
  }
}

/**
 * Thrown when `deleteCheck` is invoked while unresolved external delivery records
 * (`pending` or `delivery_unknown`) still reference the check. Maps to HTTP 409 with
 * machine-readable `reason = 'unresolved_data_health_deliveries'`.
 */
export class UnresolvedDataHealthDeliveriesError extends Conflict {
  readonly reason = 'unresolved_data_health_deliveries' as const;
}

export const dataHealthStatusSchema = z.enum(['healthy', 'warning', 'critical', 'error']);
export type DataHealthStatus = z.infer<typeof dataHealthStatusSchema>;

export const DATA_HEALTH_STATUS_CODE: Readonly<Record<DataHealthStatus, 0 | 1 | 2 | 3>> = {
  healthy: 0,
  warning: 1,
  critical: 2,
  error: 3,
};

export const dataHealthReasonCodeSchema = z.enum([
  'OK',
  'STALE_DATA',
  'NEVER_SYNCED',
  'LAST_BUILD_FAILED',
  'STUCK_BUILD',
  'SCHEDULE_PAUSED',
  'QUARANTINE_THRESHOLD_EXCEEDED',
  'CONSUMER_LAG_EXCEEDED',
  'DATASET_SCHEMA_DRIFT',
  'DATASET_ROW_COUNT_OUT_OF_RANGE',
  'CHECK_EVALUATION_ERROR',
]);
export type DataHealthReasonCode = z.infer<typeof dataHealthReasonCodeSchema>;

export const dataHealthKindSchema = z.enum([
  'freshness',
  'quarantine_spike',
  'consumer_lag',
  'dataset_freshness',
  'dataset_schema_drift',
  'dataset_row_count',
]);
export type DataHealthKind = z.infer<typeof dataHealthKindSchema>;

export const dataHealthMetricNameSchema = z.enum([
  'status_code',
  'staleness_seconds',
  'running_build_seconds',
  'consecutive_failures',
  'quarantined_rows',
  'consumer_lag_commits',
  'consumer_lag_age_seconds',
  'dataset_row_count',
  'dataset_schema_drift',
]);
export type DataHealthMetricName = z.infer<typeof dataHealthMetricNameSchema>;

export const dataHealthDeliveryStateSchema = z.enum([
  'pending',
  'delivered',
  'delivery_unknown',
  'rejected',
]);
export type DataHealthDeliveryState = z.infer<typeof dataHealthDeliveryStateSchema>;

const dataHealthCheckNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/);
const connectionOrDatasourceNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:-]{0,79}$/);
export const dataHealthEgressTargetSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.:/-]{0,119}$/);
const consumerKindSchema = z.enum(['subscription', 'observation', 'semantic_index', 'object_rule']);

// --- Target schemas ---

export const freshnessTargetSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    kind: z.literal('pipeline'),
    pipelineId: z.uuid(),
  }),
  z.strictObject({
    kind: z.literal('data_connection'),
    connectionName: connectionOrDatasourceNameSchema,
  }),
  z.strictObject({
    kind: z.literal('object_type'),
    objectType: ontologyName,
  }),
]);
export type FreshnessTarget = z.infer<typeof freshnessTargetSchema>;

export const quarantineTargetSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    kind: z.literal('pipeline'),
    pipelineId: z.uuid(),
  }),
  z.strictObject({
    kind: z.literal('datasource'),
    datasource: connectionOrDatasourceNameSchema,
  }),
  z.strictObject({
    kind: z.literal('object_type'),
    objectType: ontologyName,
  }),
  z.strictObject({
    kind: z.literal('ontology'),
  }),
]);
export type QuarantineTarget = z.infer<typeof quarantineTargetSchema>;

export const consumerLagTargetSchema = z.discriminatedUnion('kind', [
  z.strictObject({
    kind: z.literal('all_consumers'),
  }),
  z.strictObject({
    kind: z.literal('consumer_kind'),
    consumerKind: consumerKindSchema,
  }),
  z.strictObject({
    kind: z.literal('consumer'),
    consumerKind: consumerKindSchema,
    consumerId: z.string().min(1).max(200),
  }),
]);
export type ConsumerLagTarget = z.infer<typeof consumerLagTargetSchema>;

export const datasetTargetSchema = z.strictObject({
  kind: z.literal('dataset'),
  datasetId: z.uuid(),
  branch: datasetBranchNameSchema.default('master'),
});
export type DatasetTarget = z.output<typeof datasetTargetSchema>;

export type DataHealthTarget = FreshnessTarget | QuarantineTarget | ConsumerLagTarget | DatasetTarget;

// --- Config schemas ---

export const freshnessConfigSchema = z
  .strictObject({
    maxStalenessSeconds: z.number().finite().positive().max(365 * 86_400),
    warningStalenessSeconds: z.number().finite().positive().max(365 * 86_400).optional(),
    stuckBuildTimeoutSeconds: z.number().finite().positive().max(365 * 86_400).optional(),
    maxConsecutiveFailures: z.number().int().min(1).max(1000).default(1),
    alertOnSchedulePaused: z.boolean().optional(),
  })
  .superRefine((cfg, ctx) => {
    if (cfg.warningStalenessSeconds !== undefined && cfg.warningStalenessSeconds >= cfg.maxStalenessSeconds) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningStalenessSeconds'],
        message: 'warningStalenessSeconds must be strictly less than maxStalenessSeconds',
      });
    }
  });
export type FreshnessConfig = z.output<typeof freshnessConfigSchema>;

export const quarantineConfigSchema = z
  .strictObject({
    warningThreshold: z.number().int().min(0).max(10_000_000).optional(),
    criticalThreshold: z.number().int().min(0).max(10_000_000),
    windowSeconds: z.number().int().min(1).max(365 * 86_400).optional(),
    openOnly: z.boolean().optional(),
    sourceKind: z.enum(['pipeline', 'ingest', 'indexer', 'upsert']).optional(),
  })
  .superRefine((cfg, ctx) => {
    if (cfg.warningThreshold !== undefined && cfg.warningThreshold >= cfg.criticalThreshold) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningThreshold'],
        message: 'warningThreshold must be strictly less than criticalThreshold',
      });
    }
  });
export type QuarantineConfig = z.output<typeof quarantineConfigSchema>;

export const consumerLagConfigSchema = z
  .strictObject({
    warningLagCommits: z.number().int().min(0).max(100_000_000).optional(),
    criticalLagCommits: z.number().int().min(0).max(100_000_000).optional(),
    warningLagAgeSeconds: z.number().finite().min(0).max(365 * 86_400).optional(),
    criticalLagAgeSeconds: z.number().finite().min(0).max(365 * 86_400).optional(),
    requireConsumer: z.boolean().default(false),
  })
  .superRefine((cfg, ctx) => {
    if (cfg.criticalLagCommits === undefined && cfg.criticalLagAgeSeconds === undefined) {
      ctx.addIssue({
        code: 'custom',
        path: ['criticalLagCommits'],
        message: 'At least one of criticalLagCommits or criticalLagAgeSeconds is required',
      });
    }
    if (
      cfg.warningLagCommits !== undefined &&
      cfg.criticalLagCommits !== undefined &&
      cfg.warningLagCommits >= cfg.criticalLagCommits
    ) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningLagCommits'],
        message: 'warningLagCommits must be strictly less than criticalLagCommits',
      });
    }
    if (
      cfg.warningLagAgeSeconds !== undefined &&
      cfg.criticalLagAgeSeconds !== undefined &&
      cfg.warningLagAgeSeconds >= cfg.criticalLagAgeSeconds
    ) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningLagAgeSeconds'],
        message: 'warningLagAgeSeconds must be strictly less than criticalLagAgeSeconds',
      });
    }
  });
export type ConsumerLagConfig = z.output<typeof consumerLagConfigSchema>;

export const datasetFreshnessConfigSchema = z
  .strictObject({
    maxStalenessSeconds: z.number().finite().positive().max(365 * 86_400),
    warningStalenessSeconds: z.number().finite().positive().max(365 * 86_400).optional(),
  })
  .superRefine((cfg, ctx) => {
    if (cfg.warningStalenessSeconds !== undefined && cfg.warningStalenessSeconds >= cfg.maxStalenessSeconds) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningStalenessSeconds'],
        message: 'warningStalenessSeconds must be strictly less than maxStalenessSeconds',
      });
    }
  });
export type DatasetFreshnessConfig = z.output<typeof datasetFreshnessConfigSchema>;

export const datasetSchemaDriftConfigSchema = z.strictObject({
  expectedSchemaDigest: z.string().regex(/^[a-f0-9]{64}$/).optional(),
  allowAdditiveChanges: z.boolean().default(false),
});
export type DatasetSchemaDriftConfig = z.output<typeof datasetSchemaDriftConfigSchema>;

export const datasetRowCountConfigSchema = z
  .strictObject({
    minRows: z.number().int().min(0).max(100_000_000).optional(),
    maxRows: z.number().int().min(0).max(100_000_000).optional(),
    warningMinRows: z.number().int().min(0).max(100_000_000).optional(),
    warningMaxRows: z.number().int().min(0).max(100_000_000).optional(),
  })
  .superRefine((cfg, ctx) => {
    if (
      cfg.minRows === undefined &&
      cfg.maxRows === undefined &&
      cfg.warningMinRows === undefined &&
      cfg.warningMaxRows === undefined
    ) {
      ctx.addIssue({
        code: 'custom',
        path: ['minRows'],
        message: 'At least one of minRows, maxRows, warningMinRows, or warningMaxRows is required',
      });
    }
    if (cfg.minRows !== undefined && cfg.maxRows !== undefined && cfg.minRows > cfg.maxRows) {
      ctx.addIssue({
        code: 'custom',
        path: ['minRows'],
        message: 'minRows must be less than or equal to maxRows',
      });
    }
    if (
      cfg.warningMinRows !== undefined &&
      cfg.warningMaxRows !== undefined &&
      cfg.warningMinRows > cfg.warningMaxRows
    ) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningMinRows'],
        message: 'warningMinRows must be less than or equal to warningMaxRows',
      });
    }
    if (cfg.minRows !== undefined && cfg.warningMinRows !== undefined && cfg.warningMinRows <= cfg.minRows) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningMinRows'],
        message: 'warningMinRows must be strictly greater than minRows',
      });
    }
    if (cfg.maxRows !== undefined && cfg.warningMaxRows !== undefined && cfg.warningMaxRows >= cfg.maxRows) {
      ctx.addIssue({
        code: 'custom',
        path: ['warningMaxRows'],
        message: 'warningMaxRows must be strictly less than maxRows',
      });
    }
  });
export type DatasetRowCountConfig = z.output<typeof datasetRowCountConfigSchema>;

export type DataHealthConfig =
  | FreshnessConfig
  | QuarantineConfig
  | ConsumerLagConfig
  | DatasetFreshnessConfig
  | DatasetSchemaDriftConfig
  | DatasetRowCountConfig;

// --- Service input schemas ---

const baseRegisterFields = {
  name: dataHealthCheckNameSchema,
  description: z.string().max(500).optional(),
  cooldownSeconds: z.number().int().min(0).max(30 * 86_400).default(300),
  evalIntervalSeconds: z
    .number()
    .int()
    .min(MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS)
    .max(MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS)
    .optional(),
  enabled: z.boolean().default(true),
  /**
   * Optional external egress target identifier reserved for F3 delivery adapters
   * (e.g., `feishu:ops-webhook`). When omitted or `null`, alerts are local in-app inbox only.
   */
  egressTarget: dataHealthEgressTargetSchema.nullable().optional(),
};

export const registerDataHealthCheckSchema = z
  .discriminatedUnion('kind', [
    z.strictObject({
      ...baseRegisterFields,
      kind: z.literal('freshness'),
      target: freshnessTargetSchema,
      config: freshnessConfigSchema,
    }),
    z.strictObject({
      ...baseRegisterFields,
      kind: z.literal('quarantine_spike'),
      target: quarantineTargetSchema,
      config: quarantineConfigSchema,
    }),
    z.strictObject({
      ...baseRegisterFields,
      kind: z.literal('consumer_lag'),
      target: consumerLagTargetSchema,
      config: consumerLagConfigSchema,
    }),
    z.strictObject({
      ...baseRegisterFields,
      kind: z.literal('dataset_freshness'),
      target: datasetTargetSchema,
      config: datasetFreshnessConfigSchema,
    }),
    z.strictObject({
      ...baseRegisterFields,
      kind: z.literal('dataset_schema_drift'),
      target: datasetTargetSchema,
      config: datasetSchemaDriftConfigSchema,
    }),
    z.strictObject({
      ...baseRegisterFields,
      kind: z.literal('dataset_row_count'),
      target: datasetTargetSchema,
      config: datasetRowCountConfigSchema,
    }),
  ])
  .superRefine((val, ctx) => {
    if (val.kind === 'freshness' && val.config.alertOnSchedulePaused === true && val.target.kind !== 'pipeline') {
      ctx.addIssue({
        code: 'custom',
        path: ['config', 'alertOnSchedulePaused'],
        message: 'alertOnSchedulePaused is only supported for pipeline freshness targets',
      });
    }
  });
export type RegisterDataHealthCheckInput = z.input<typeof registerDataHealthCheckSchema>;

/** Service-compatible flat object wrapper for MCP tool schema extension (`safeExtend`). */
export const registerDataHealthCheckServiceSchema = z.strictObject({
  name: dataHealthCheckNameSchema,
  description: z.string().max(500).optional(),
  kind: dataHealthKindSchema,
  target: z.record(z.string(), z.unknown()),
  config: z.record(z.string(), z.unknown()),
  cooldownSeconds: z.number().int().min(0).max(30 * 86_400).optional(),
  evalIntervalSeconds: z
    .number()
    .int()
    .min(MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS)
    .max(MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS)
    .optional(),
  enabled: z.boolean().optional(),
  egressTarget: dataHealthEgressTargetSchema.nullable().optional(),
});

export const getDataHealthCheckSchema = z
  .strictObject({
    checkId: z.uuid().optional(),
    name: dataHealthCheckNameSchema.optional(),
  })
  .refine(v => Boolean(v.checkId) !== Boolean(v.name), 'Provide exactly one of checkId or name');

const checkPosition = z.strictObject({ created: z.iso.datetime({ precision: 6 }), id: z.uuid() });

export const listDataHealthChecksSchema = z.strictObject({
  cursor: z.base64url().min(1).max(1024).optional(),
  kind: dataHealthKindSchema.optional(),
  status: dataHealthStatusSchema.optional(),
  enabled: z.boolean().optional(),
  limit: z.number().int().min(1).max(200).default(100),
});

export const deleteDataHealthCheckSchema = z.strictObject({
  checkId: z.uuid(),
});

export const evaluateDataHealthCheckSchema = z.strictObject({
  checkId: z.uuid(),
});

export const evaluateDataHealthChecksSchema = z.strictObject({
  checkIds: z.array(z.uuid()).min(1).max(100).optional(),
  kind: dataHealthKindSchema.optional(),
  includeDisabled: z.boolean().default(false),
});

export const listDataHealthEvaluationsSchema = z.strictObject({
  checkId: z.uuid().optional(),
  status: dataHealthStatusSchema.optional(),
  limit: z.number().int().min(1).max(200).default(50),
});

export const readDataHealthMetricsSchema = z.strictObject({
  checkId: z.uuid(),
  metric: dataHealthMetricNameSchema.default('status_code'),
  from: z.iso.datetime({ offset: true }).optional(),
  to: z.iso.datetime({ offset: true }).optional(),
  limit: z.number().int().min(1).max(50_000).default(1_000),
  window: timeSeriesWindowSchema.optional(),
  interpolation: z.enum(['none', 'previous', 'linear']).default('none'),
});

export const listDataHealthAlertsSchema = z.strictObject({
  checkId: z.uuid().optional(),
  status: z.enum(['warning', 'critical', 'error']).optional(),
  deliveryState: dataHealthDeliveryStateSchema.optional(),
  egressTarget: dataHealthEgressTargetSchema.optional(),
  activeOnly: z.boolean().default(false),
  limit: z.number().int().min(1).max(200).default(50),
});

export const sweepPendingDataHealthAlertsSchema = z.strictObject({
  states: z.array(z.enum(['pending', 'delivery_unknown', 'rejected'])).min(1).max(3).default(['pending']),
  egressTarget: dataHealthEgressTargetSchema.optional(),
  checkId: z.uuid().optional(),
  activeOnly: z.boolean().default(false),
  limit: z.number().int().min(1).max(200).default(50),
});

export const recordAlertDeliveryOutcomeSchema = z.strictObject({
  alertId: z.uuid(),
  deliveryId: z.string().trim().min(1).max(128),
  attemptId: z.string().trim().min(1).max(128),
  outcome: z.enum(['accepted', 'delivered', 'business_rejected', 'transport_rejected', 'disconnect_after_send']),
  httpStatus: z.number().int().min(100).max(599).optional(),
  businessCode: z.union([z.number().int(), z.string().min(1).max(120)]).optional(),
  receiptId: z.string().trim().min(1).max(256).optional(),
  providerMessageId: z.string().trim().min(1).max(256).optional(),
  receiptConfirmed: z.boolean().optional(),
  error: z.string().max(500).optional(),
});

/**
 * Service-layer structural envelope for `record_data_health_alert_delivery`.
 * Allows missing proof fields (`deliveryId`, `attemptId`, `httpStatus`, `receiptId`, `businessCode`)
 * to reach `DataHealthEngine.recordAlertDeliveryOutcome` so they fail closed with HTTP 422
 * (`DataHealthDeliveryProofError`) rather than a generic 400 schema error.
 */
export const recordAlertDeliveryServiceSchema = z.strictObject({
  alertId: z.uuid(),
  deliveryId: z.string().max(128).optional(),
  attemptId: z.string().max(128).optional(),
  outcome: z.enum(['accepted', 'delivered', 'business_rejected', 'transport_rejected', 'disconnect_after_send']),
  httpStatus: z.number().int().min(100).max(599).optional(),
  businessCode: z.union([z.number().int(), z.string().max(120)]).nullable().optional(),
  receiptId: z.string().max(256).optional(),
  providerMessageId: z.string().max(256).optional(),
  receiptConfirmed: z.boolean().optional(),
  error: z.string().max(500).optional(),
});

export type DataHealthDeliveryOutcomeInput = z.output<typeof recordAlertDeliveryServiceSchema>['outcome'];
export type DataHealthDeliveryOutcome = DataHealthDeliveryOutcomeInput;

export interface DataHealthAlertDeliveryAttemptResult {
  attemptId: string;
  outcome: DataHealthDeliveryOutcome;
  httpStatus?: number;
  businessCode?: string | number;
  receiptId?: string;
  providerMessageId?: string;
  errorCode?: string;
  recordedAt?: string;
}

export interface DataHealthAlertDeliverer {
  deliver(alert: DataHealthAlertRecord, signal?: AbortSignal): Promise<DataHealthAlertDeliveryAttemptResult>;
}

export interface DataHealthTickResult {
  checkId: string;
  owner: string;
  ontology: string;
  status: DataHealthStatus;
  alertAction: 'none' | 'emitted' | 'suppressed';
}

export interface DataHealthAlertSweepResult {
  swept: number;
  delivered: number;
  unknown: number;
  rejected: number;
  errors: number;
}

// --- Output record interfaces ---

export interface DataHealthCheckRecord {
  id: string;
  owner: string;
  ontology: string;
  name: string;
  description: string | null;
  kind: DataHealthKind;
  target: Record<string, unknown>;
  config: Record<string, unknown>;
  cooldownSeconds: number;
  evalIntervalSeconds: number;
  nextEvalAt: string | null;
  lastScheduledAt: string | null;
  enabled: boolean;
  egressTarget: string | null;
  revision: number;
  lastStatus: DataHealthStatus | null;
  lastReasonCode: string | null;
  lastMeasuredValue: number | null;
  lastThreshold: number | null;
  lastMessage: string | null;
  lastEvaluatedAt: string | null;
  lastAlertedStatus: 'warning' | 'critical' | 'error' | null;
  lastAlertedDedupKey: string | null;
  lastAlertedAt: string | null;
  cooldownUntil: string | null;
  alertSequence: number;
  suppressedCount: number;
  lastRecoveredAt: string | null;
  timeSeriesRefs: Record<string, TimeSeriesRef>;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface DataHealthAlertAction {
  action: 'none' | 'emitted' | 'suppressed';
  dedupKey: string | null;
  alertId: string | null;
  notificationId: string | null;
  deliveryId: string | null;
  deliveryState: DataHealthDeliveryState | null;
  egressTarget: string | null;
  suppressedCount: number;
  cooldownUntil: string | null;
}

export interface DataHealthEvaluationRecord {
  id: string;
  owner: string;
  ontology: string;
  checkId: string;
  checkName: string;
  kind: DataHealthKind;
  targetType: string | null;
  targetId: string | null;
  targetSnapshot: Record<string, unknown>;
  configSnapshot: Record<string, unknown>;
  status: DataHealthStatus;
  previousStatus: DataHealthStatus | null;
  statusCode: 0 | 1 | 2 | 3;
  reasonCode: DataHealthReasonCode;
  measuredValue: number | null;
  threshold: number | null;
  unit: string | null;
  message: string;
  details: Record<string, unknown>;
  recovered: boolean;
  alert: DataHealthAlertAction;
  timeSeriesWritten: number;
  timeSeriesSeriesId: string;
  timeSeriesRefs: Record<string, TimeSeriesRef>;
  evaluatedBy: string;
  evaluatedAt: string;
}

export interface DataHealthDeliveryAttemptRecord {
  id: string;
  owner: string;
  ontology: string;
  alertId: string;
  deliveryId: string;
  attemptId: string;
  attemptSequence: number;
  outcome: DataHealthDeliveryOutcomeInput;
  resultingDeliveryState: Exclude<DataHealthDeliveryState, 'pending'>;
  httpStatus: number | null;
  businessCode: string | null;
  receiptId: string | null;
  errorCode: string | null;
  payloadFingerprint: string;
  recordedAt: string;
}

export interface DataHealthAlertRecord {
  id: string;
  owner: string;
  ontology: string;
  checkId: string | null;
  checkName: string;
  evaluationId: string | null;
  notificationId: string;
  deliveryId: string;
  egressTarget: string | null;
  deliveryState: DataHealthDeliveryState;
  deliveryAttemptCount: number;
  lastDeliveryAttemptId: string | null;
  deliveryReceiptId: string | null;
  deliverySemantics: typeof DATA_HEALTH_DELIVERY_SEMANTICS;
  deliveryHttpStatus: number | null;
  deliveryBusinessCode: string | null;
  deliveryError: string | null;
  lastDeliveryAttemptAt: string | null;
  deliveredAt: string | null;
  dedupKey: string;
  alertSequence: number;
  status: 'warning' | 'critical' | 'error';
  previousStatus: DataHealthStatus | null;
  reasonCode: DataHealthReasonCode;
  measuredValue: number | null;
  threshold: number | null;
  message: string;
  suppressedCount: number;
  cooldownUntil: string;
  details: Record<string, unknown>;
  emittedAt: string;
  lastSeenAt: string;
  recoveredAt: string | null;
}

export interface DataHealthDeliveryRecordResult extends DataHealthAlertRecord {
  replayed: boolean;
  attempt: DataHealthDeliveryAttemptRecord;
}

export interface DataHealthMetricsReadResult {
  checkId: string;
  metric: DataHealthMetricName;
  sync: string;
  seriesId: string;
  timeSeriesRef: TimeSeriesRef;
  engine: 'postgres';
  points?: TimeSeriesPoint[];
  buckets?: TimeSeriesBucket[];
}

export interface DataHealthBatchEvaluationSummary {
  ontology: string;
  overallStatus: DataHealthStatus;
  counts: Record<DataHealthStatus, number>;
  evaluatedCount: number;
  alertsEmitted: number;
  alertsSuppressed: number;
  results: DataHealthEvaluationRecord[];
}

export interface DataHealthEngineOptions {
  /** Authoritative server clock (injectable for deterministic testing). */
  now?: () => Date;
  /**
   * Selects the single exclusive external egress owner for newly emitted alerts:
   * - `'f3'` (default): routes alerts with `egressTarget` through F3 `NotificationEgressDispatcher`
   *   (`process_notifications` + `process_notification_dispatch`).
   * - `'legacy'`: routes alerts exclusively through `DataHealthAlertDeliverer` (`data_health_alert_dispatch`)
   *   without also enqueueing them into F3 `process_notification_dispatch`.
   */
  externalEgressOwner?: 'f3' | 'legacy';
}

export interface EvaluateDataHealthOptions {
  /** Explicit evaluation timestamp for deterministic testing (never exposed via untrusted HTTP input). */
  now?: Date;
  /**
   * Optional fenced evaluation lease token held by `DataHealthScheduler`. When provided,
   * `evaluateCheck` verifies inside its locked transaction that `eval_lease_token` still matches
   * and has not expired before persisting any evaluation, TimeSeries point, or alert, and
   * atomically advances `next_eval_at` / `last_scheduled_at` while clearing the lease.
   */
  expectedLeaseToken?: string;
  /** Periodic schedule interval (seconds) used when advancing `next_eval_at` on fenced completion. */
  scheduledIntervalSeconds?: number;
  /**
   * Optional fenced delivery claim token held by `sweepPendingAlertsForWorker` on the linked
   * `process_notifications` row. When provided, `recordAlertDeliveryOutcome` verifies and fences
   * completion against `delivery_claim_token = expectedDeliveryClaimToken`.
   */
  expectedDeliveryClaimToken?: string;
}

export interface DataHealthScheduledAlertEvent {
  checkId: string;
  owner: string;
  ontology: string;
  evaluation: DataHealthEvaluationRecord;
  alertId: string;
  notificationId: string;
  deliveryId: string;
  egressTarget: string | null;
}

export interface DataHealthSchedulerOptions {
  engine?: DataHealthEngine;
  notificationEgress?: NotificationEgressDispatcher;
  alertDeliverer?: DataHealthAlertDeliverer;
  defaultIntervalSeconds?: number;
  leaseMs?: number;
  now?: () => Date;
  /**
   * Optional lightweight deterministic zero-LLM Automate/alert consumer hook invoked
   * whenever a scheduled Data Health evaluation emits an unhealthy alert (0 LLM calls).
   */
  onAlert?: (event: DataHealthScheduledAlertEvent) => Promise<void> | void;
}

export interface DataHealthSchedulerTickOptions {
  defaultIntervalSeconds?: number;
  leaseMs?: number;
  now?: Date;
  /** Optional test hook invoked after acquiring the PG lease and before running evaluation. */
  onBeforeEvaluate?: (claimed: {
    checkId: string;
    owner: string;
    ontology: string;
    leaseToken: string;
  }) => Promise<void> | void;
  /** Optional test hook invoked after evaluation commits and before updating the dispatch row. */
  onAfterEvaluate?: (evaluation: DataHealthEvaluationRecord) => Promise<void> | void;
}

// --- Deterministic Helpers ---

/**
 * Canonical normalized delivery route key used to scope cooldown/dedup keys across
 * local in-app inbox (`in_app`) vs external egress targets (e.g. `feishu:new`).
 */
export function dataHealthDeliveryRouteKey(egressTarget?: string | null): string {
  const normalized = egressTarget?.trim();
  return normalized ? normalized : 'in_app';
}

export function dataHealthDedupKey(
  ontologyId: string,
  checkId: string,
  status: 'warning' | 'critical' | 'error',
  egressTarget?: string | null,
): string {
  const base = `data_health:${ontologyId}:${checkId}:${status}`;
  const routeKey = dataHealthDeliveryRouteKey(egressTarget);
  return routeKey === 'in_app' ? base : `${base}:route:${routeKey}`;
}

/**
 * Deterministic, opaque delivery identifier for an emitted Data Health alert episode.
 * Remains invariant across all retry and reconciliation attempts so `deliveryAttemptCount`
 * stays cleanly separated from receiver-deduplicated effective count (for sinks that enforce
 * server-side idempotency on `deliveryId`). External egress operates strictly under
 * `at_least_once` semantics: sinks without server-side idempotency may observe duplicate
 * deliveries upon retry or `delivery_unknown` reconciliation (never promising exactly-once).
 */
export function dataHealthDeliveryId(
  owner: string,
  ontologyId: string,
  checkId: string,
  dedupKey: string,
  alertSequence: number,
): string {
  const digest = createHash('sha256')
    .update(`${owner}\0${ontologyId}\0${checkId}\0${dedupKey}\0${alertSequence}`)
    .digest('hex')
    .slice(0, 32);
  return `dh_del_${digest}`;
}

const STRUCTURED_BUSINESS_CODE_PREFIXES = [
  'feishu:',
  'lark:',
  'dingtalk:',
  'wecom:',
  'wechat:',
  'slack:',
  'json_api:',
] as const;

export function requiresStructuredBusinessCode(egressTarget: string): boolean {
  const lower = egressTarget.trim().toLowerCase();
  return STRUCTURED_BUSINESS_CODE_PREFIXES.some(prefix => lower.startsWith(prefix));
}

export interface ExternalDeliveryClassification {
  deliveryState: Exclude<DataHealthDeliveryState, 'pending'>;
  businessCode: string | null;
  receiptId: string | null;
  errorCode: string | null;
  reason: string | null;
}

/**
 * Computes a deterministic SHA-256 fingerprint over the canonicalized external delivery
 * attempt payload so identical retries for `(deliveryId, attemptId)` replay idempotently
 * while contradictory payloads fail closed with `409 delivery_attempt_conflict`.
 */
export function computeDeliveryAttemptFingerprint(
  input: Omit<z.output<typeof recordAlertDeliveryServiceSchema>, 'alertId' | 'deliveryId' | 'attemptId'>,
): string {
  const canonical = {
    outcome: input.outcome,
    httpStatus: input.httpStatus ?? null,
    businessCodeType:
      input.businessCode === undefined
        ? 'undefined'
        : input.businessCode === null
          ? 'null'
          : typeof input.businessCode,
    businessCode:
      typeof input.businessCode === 'string'
        ? input.businessCode.trim()
        : input.businessCode ?? null,
    receiptId: (input.receiptId ?? input.providerMessageId ?? '').trim() || null,
    receiptConfirmed: input.receiptConfirmed ?? null,
    error: input.error !== undefined ? truncateMessage(input.error) : null,
  };
  return createHash('sha256').update(JSON.stringify(canonical)).digest('hex');
}

/**
 * Deterministically classifies and validates an external egress delivery attempt (reserved for F3 adapters).
 *
 * Hard delivery-status invariants:
 * - Post-accept disconnect or unconfirmed/lost receipt NEVER silently transitions to `delivered`
 *   or drops the alert; it remains in reconcilable `delivery_unknown`.
 * - HTTP 200 (or any 2xx) with an explicit non-zero numeric business rejection code (e.g., Feishu
 *   `code !== 0`) is NEVER recorded as `delivered`; it transitions to `rejected`.
 * - Non-2xx HTTP status or transport failure transitions to `rejected` (never `delivered`).
 * - Finalizing as `delivered` (`outcome = 'accepted' | 'delivered'`) REQUIRES explicit HTTP
 *   status `200..299`, a non-empty provider receipt (`receiptId` or `providerMessageId`), and
 *   for structured business-code sinks (e.g., `feishu:*`) explicit numeric `businessCode === 0`
 *   (`typeof businessCode === 'number' && businessCode === 0`, strictly rejecting `"OK"`, `"ok"`,
 *   `"0"`, `null`, `undefined`, etc. with HTTP 422 `INVALID_DELIVERY_PROOF` without mutating
 *   `delivery_state` in the sweep queue).
 */
export function classifyExternalDeliveryOutcome(
  input: Omit<z.output<typeof recordAlertDeliveryServiceSchema>, 'alertId' | 'deliveryId' | 'attemptId'>,
  egressTarget?: string | null,
): ExternalDeliveryClassification {
  const isStructuredSink = Boolean(egressTarget && requiresStructuredBusinessCode(egressTarget));
  const rawBusinessCode =
    input.businessCode !== undefined && input.businessCode !== null ? String(input.businessCode).trim() : '';
  const businessCode = rawBusinessCode.length > 0 ? rawBusinessCode : null;
  const isExplicitNumericZero =
    typeof input.businessCode === 'number' && Number.isInteger(input.businessCode) && input.businessCode === 0;
  const isExplicitNumericNonZero =
    typeof input.businessCode === 'number' && Number.isInteger(input.businessCode) && input.businessCode !== 0;
  const genericBusinessAccepted =
    isExplicitNumericZero || (businessCode !== null && (businessCode === '0' || businessCode.toLowerCase() === 'ok'));
  const isAcceptedOutcome = input.outcome === 'accepted' || input.outcome === 'delivered';
  const rawReceipt = (input.receiptId ?? input.providerMessageId ?? '').trim();
  const receiptId = rawReceipt.length > 0 ? rawReceipt : null;

  if (
    input.outcome === 'disconnect_after_send' ||
    (isAcceptedOutcome && input.receiptConfirmed === false)
  ) {
    return {
      deliveryState: 'delivery_unknown',
      businessCode,
      receiptId,
      errorCode: input.outcome === 'disconnect_after_send' ? 'DISCONNECT_AFTER_SEND' : 'RECEIPT_UNCONFIRMED',
      reason: truncateMessage(
        input.error ??
          'Connection lost or receipt unconfirmed after send; delivery outcome unknown and requires reconciliation',
      ),
    };
  }

  const genericBusinessRejected = !isStructuredSink && businessCode !== null && !genericBusinessAccepted;
  if (input.outcome === 'business_rejected' || isExplicitNumericNonZero || genericBusinessRejected) {
    return {
      deliveryState: 'rejected',
      businessCode,
      receiptId,
      errorCode: businessCode ? `BUSINESS_REJECTED:${businessCode}` : 'BUSINESS_REJECTED',
      reason: truncateMessage(
        input.error ??
          `External sink returned business rejection (httpStatus=${input.httpStatus ?? 'unknown'}, businessCode=${businessCode ?? 'unknown'})`,
      ),
    };
  }

  if (
    input.outcome === 'transport_rejected' ||
    (input.httpStatus !== undefined && (input.httpStatus < 200 || input.httpStatus >= 300))
  ) {
    return {
      deliveryState: 'rejected',
      businessCode,
      receiptId,
      errorCode: input.httpStatus !== undefined ? `HTTP_${input.httpStatus}` : 'TRANSPORT_REJECTED',
      reason: truncateMessage(
        input.error ?? `External sink rejected delivery (httpStatus=${input.httpStatus ?? 'unknown'})`,
      ),
    };
  }

  // Accepted / delivered proof validation: NEVER allow bare `{ outcome: 'accepted' }` without proof!
  if (input.httpStatus === undefined || input.httpStatus < 200 || input.httpStatus >= 300) {
    throw new DataHealthDeliveryProofError(
      'Accepted external delivery requires an explicit 2xx httpStatus (200..299)',
    );
  }
  if (!receiptId) {
    throw new DataHealthDeliveryProofError(
      'Accepted external delivery requires a non-empty provider confirmation receipt (receiptId or providerMessageId)',
    );
  }
  if (isStructuredSink && !isExplicitNumericZero) {
    throw new DataHealthDeliveryProofError(
      `Accepted external delivery for structured sink "${egressTarget}" requires explicit numeric businessCode === 0`,
    );
  }

  return {
    deliveryState: 'delivered',
    businessCode,
    receiptId,
    errorCode: null,
    reason: null,
  };
}

export function dataHealthSeriesId(
  ontologyId: string,
  checkId: string,
  metric: DataHealthMetricName,
): string {
  return `dh:${ontologyId}:${checkId}:${metric}`;
}

function metricUnit(metric: DataHealthMetricName): string | undefined {
  switch (metric) {
    case 'status_code': return 'status_code';
    case 'staleness_seconds':
    case 'running_build_seconds':
    case 'consumer_lag_age_seconds':
      return 'seconds';
    case 'consecutive_failures': return 'builds';
    case 'quarantined_rows':
    case 'dataset_row_count':
      return 'rows';
    case 'consumer_lag_commits': return 'commits';
    case 'dataset_schema_drift': return 'flag';
  }
}

export function dataHealthTimeSeriesRefs(
  ontologyId: string,
  checkId: string,
  kind: DataHealthKind,
): Record<string, TimeSeriesRef> {
  const ref = (metric: DataHealthMetricName): TimeSeriesRef => ({
    sync: DATA_HEALTH_TIME_SERIES_SYNC,
    seriesId: dataHealthSeriesId(ontologyId, checkId, metric),
    valueKind: 'numeric',
    unit: metricUnit(metric),
  });
  const base: Record<string, TimeSeriesRef> = {
    status_code: ref('status_code'),
  };
  if (kind === 'freshness') {
    base.staleness_seconds = ref('staleness_seconds');
    base.running_build_seconds = ref('running_build_seconds');
    base.consecutive_failures = ref('consecutive_failures');
  } else if (kind === 'quarantine_spike') {
    base.quarantined_rows = ref('quarantined_rows');
  } else if (kind === 'consumer_lag') {
    base.consumer_lag_commits = ref('consumer_lag_commits');
    base.consumer_lag_age_seconds = ref('consumer_lag_age_seconds');
  } else if (kind === 'dataset_freshness') {
    base.staleness_seconds = ref('staleness_seconds');
  } else if (kind === 'dataset_schema_drift') {
    base.dataset_schema_drift = ref('dataset_schema_drift');
  } else if (kind === 'dataset_row_count') {
    base.dataset_row_count = ref('dataset_row_count');
  }
  return base;
}

function parseTimestamp(value: unknown): Date | null {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) {
    const ms = value.getTime();
    return Number.isFinite(ms) ? new Date(ms) : null;
  }
  if (typeof value === 'number') {
    return Number.isFinite(value) ? new Date(value) : null;
  }
  const ms = Date.parse(String(value));
  return Number.isFinite(ms) ? new Date(ms) : null;
}

function iso(value: unknown): string | null {
  return parseTimestamp(value)?.toISOString() ?? null;
}

function toDate(value: Date | string): Date {
  const parsed = parseTimestamp(value);
  if (!parsed) throw new Error(`Invalid timestamp value: ${String(value)}`);
  return parsed;
}

function num(value: unknown): number | null {
  if (value === null || value === undefined) return null;
  const n = Number(value);
  return Number.isFinite(n) ? n : null;
}

function round3(value: number): number {
  return Math.round(value * 1000) / 1000;
}

function asRecord(value: unknown): Record<string, unknown> {
  return value && typeof value === 'object' && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function truncateMessage(message: string, maxLen = 500): string {
  return message.length <= maxLen ? message : `${message.slice(0, maxLen - 3)}...`;
}

// --- DDL ---

export function dataHealthTableStatements(schema: string): readonly string[] {
  return [
    `CREATE TABLE IF NOT EXISTS ${schema}.data_health_checks (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      name text NOT NULL,
      description text,
      kind text NOT NULL CHECK (kind IN ('freshness', 'quarantine_spike', 'consumer_lag', 'dataset_freshness', 'dataset_schema_drift', 'dataset_row_count')),
      target jsonb NOT NULL,
      config jsonb NOT NULL,
      cooldown_seconds integer NOT NULL DEFAULT 300 CHECK (cooldown_seconds >= 0 AND cooldown_seconds <= 2592000),
      eval_interval_seconds integer NOT NULL DEFAULT ${DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS} CHECK (eval_interval_seconds >= ${MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS} AND eval_interval_seconds <= ${MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS}),
      next_eval_at timestamptz,
      eval_lease_token uuid,
      eval_lease_expires_at timestamptz,
      last_scheduled_at timestamptz,
      enabled boolean NOT NULL DEFAULT true,
      egress_target text,
      revision integer NOT NULL DEFAULT 1,
      last_status text CHECK (last_status IS NULL OR last_status IN ('healthy', 'warning', 'critical', 'error')),
      last_reason_code text,
      last_measured_value double precision,
      last_threshold double precision,
      last_message text,
      last_evaluated_at timestamptz,
      last_alerted_status text CHECK (last_alerted_status IS NULL OR last_alerted_status IN ('warning', 'critical', 'error')),
      last_alerted_dedup_key text,
      last_alerted_at timestamptz,
      cooldown_until timestamptz,
      alert_sequence bigint NOT NULL DEFAULT 0,
      suppressed_count integer NOT NULL DEFAULT 0,
      last_recovered_at timestamptz,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, name)
    )`,
    `CREATE TABLE IF NOT EXISTS ${schema}.data_health_evaluations (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      check_id uuid NOT NULL REFERENCES ${schema}.data_health_checks(id) ON DELETE CASCADE,
      check_name text NOT NULL DEFAULT '',
      check_kind text NOT NULL DEFAULT 'freshness'
        CHECK (check_kind IN ('freshness', 'quarantine_spike', 'consumer_lag', 'dataset_freshness', 'dataset_schema_drift', 'dataset_row_count')),
      target_type text,
      target_id text,
      check_target jsonb NOT NULL DEFAULT '{}'::jsonb,
      check_config jsonb NOT NULL DEFAULT '{}'::jsonb,
      status text NOT NULL CHECK (status IN ('healthy', 'warning', 'critical', 'error')),
      previous_status text CHECK (previous_status IS NULL OR previous_status IN ('healthy', 'warning', 'critical', 'error')),
      status_code smallint NOT NULL CHECK (status_code IN (0, 1, 2, 3)),
      reason_code text NOT NULL,
      measured_value double precision,
      threshold double precision,
      unit text,
      message text NOT NULL,
      details jsonb NOT NULL DEFAULT '{}'::jsonb,
      recovered boolean NOT NULL DEFAULT false,
      alert_action text NOT NULL CHECK (alert_action IN ('none', 'emitted', 'suppressed')),
      dedup_key text,
      notification_id uuid,
      alert_egress_target text,
      alert_suppressed_count integer NOT NULL DEFAULT 0 CHECK (alert_suppressed_count >= 0),
      alert_cooldown_until timestamptz,
      time_series_written integer NOT NULL DEFAULT 0,
      timeseries_series_id text,
      time_series_refs jsonb NOT NULL DEFAULT '{}'::jsonb,
      evaluated_by text NOT NULL,
      evaluated_at timestamptz NOT NULL DEFAULT now()
    )`,
    `CREATE TABLE IF NOT EXISTS ${schema}.data_health_alerts (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      check_id uuid REFERENCES ${schema}.data_health_checks(id) ON DELETE SET NULL,
      check_name text NOT NULL DEFAULT '',
      evaluation_id uuid REFERENCES ${schema}.data_health_evaluations(id) ON DELETE SET NULL,
      notification_id uuid NOT NULL,
      delivery_id text NOT NULL,
      egress_target text,
      delivery_state text NOT NULL DEFAULT 'delivered'
        CHECK (delivery_state IN ('pending', 'delivered', 'delivery_unknown', 'rejected')),
      delivery_attempt_count integer NOT NULL DEFAULT 0 CHECK (delivery_attempt_count >= 0),
      last_delivery_attempt_id text,
      delivery_receipt_id text,
      delivery_http_status integer,
      delivery_business_code text,
      delivery_error text,
      last_delivery_attempt_at timestamptz,
      delivered_at timestamptz,
      dedup_key text NOT NULL,
      alert_sequence bigint NOT NULL,
      status text NOT NULL CHECK (status IN ('warning', 'critical', 'error')),
      previous_status text CHECK (previous_status IS NULL OR previous_status IN ('healthy', 'warning', 'critical', 'error')),
      reason_code text NOT NULL,
      measured_value double precision,
      threshold double precision,
      message text NOT NULL,
      suppressed_count integer NOT NULL DEFAULT 0,
      cooldown_until timestamptz NOT NULL,
      details jsonb NOT NULL DEFAULT '{}'::jsonb,
      emitted_at timestamptz NOT NULL,
      last_seen_at timestamptz NOT NULL,
      recovered_at timestamptz,
      UNIQUE (owner, ontology, check_id, alert_sequence),
      UNIQUE (owner, ontology, delivery_id)
    )`,
    `CREATE TABLE IF NOT EXISTS ${schema}.data_health_delivery_attempts (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      alert_id uuid NOT NULL REFERENCES ${schema}.data_health_alerts(id) ON DELETE CASCADE,
      delivery_id text NOT NULL,
      attempt_id text NOT NULL,
      attempt_sequence integer NOT NULL CHECK (attempt_sequence >= 1),
      outcome text NOT NULL
        CHECK (outcome IN ('accepted', 'delivered', 'business_rejected', 'transport_rejected', 'disconnect_after_send')),
      resulting_delivery_state text NOT NULL
        CHECK (resulting_delivery_state IN ('delivered', 'delivery_unknown', 'rejected')),
      http_status integer,
      business_code text,
      receipt_id text,
      error_code text,
      payload_fingerprint text NOT NULL,
      recorded_at timestamptz NOT NULL,
      UNIQUE (owner, alert_id, delivery_id, attempt_id),
      UNIQUE (owner, alert_id, attempt_sequence)
    )`,
  ];
}

// Match probeFreshness's two clocks. Completed builds share one index for both
// the latest success and the exact (completion, start, id) failure range.
export const PIPELINE_FRESHNESS_INDEXES = [
  {
    name: 'pipeline_builds_health_completed',
    table: 'pipeline_builds',
    definition: `(owner, ontology, pipeline_id, state, coalesce(finished_at, started_at) DESC, started_at DESC, id DESC)
      WHERE mode <> 'replay_quarantined' AND state <> 'running'`,
  },
  {
    name: 'pipeline_builds_health_running',
    table: 'pipeline_builds',
    definition: `(owner, ontology, pipeline_id, started_at, id)
      WHERE mode <> 'replay_quarantined' AND state = 'running'`,
  },
] as const;

export const DATA_HEALTH_PAGE_INDEX = {
  name: 'data_health_checks_page',
  table: 'data_health_checks',
  definition: '(owner, ontology, created_at DESC, id DESC)',
};

export const DATA_HEALTH_INDEXES: readonly { name: string; table: string; definition: string }[] = [
  {
    name: 'data_health_checks_lookup',
    table: 'data_health_checks',
    definition: '(owner, ontology, enabled, kind)',
  },
  {
    name: 'data_health_evaluations_check_idx',
    table: 'data_health_evaluations',
    definition: '(owner, ontology, check_id, evaluated_at DESC)',
  },
  {
    name: 'data_health_alerts_lookup',
    table: 'data_health_alerts',
    definition: '(owner, ontology, check_id, emitted_at DESC)',
  },
  {
    name: 'data_health_alerts_dedup_idx',
    table: 'data_health_alerts',
    definition: '(owner, ontology, dedup_key, emitted_at DESC)',
  },
  {
    name: 'data_health_alerts_delivery_backlog_idx',
    table: 'data_health_alerts',
    definition: "(owner, ontology, delivery_state, emitted_at ASC) WHERE delivery_state IN ('pending', 'delivery_unknown')",
  },
  {
    name: 'data_health_delivery_attempts_alert_idx',
    table: 'data_health_delivery_attempts',
    definition: '(owner, ontology, alert_id, attempt_sequence ASC)',
  },
];

/**
 * Non-RLS worker dispatch index tables (mirroring `pipeline_sync_schedules` / `workflow_monitor_schedule`)
 * so background workers can discover due checks and pending external alerts under `ENFORCE_OWNER_RLS=true`
 * without storing sensitive check/alert content. All actual check evaluations and alert reads/writes execute
 * strictly inside `db.withOwner(actorOwner, ...)` under PostgreSQL owner RLS.
 */
export function dataHealthDispatchTableStatements(schema: string): readonly string[] {
  return [
    `CREATE TABLE IF NOT EXISTS ${schema}.data_health_check_dispatch (
      check_id uuid PRIMARY KEY,
      owner text NOT NULL,
      actor_owner text NOT NULL,
      ontology text NOT NULL,
      enabled boolean NOT NULL DEFAULT true,
      interval_seconds integer NOT NULL DEFAULT 60 CHECK (interval_seconds >= 1),
      next_run_at timestamptz NOT NULL DEFAULT now(),
      claim_token uuid,
      lease_until timestamptz,
      updated_at timestamptz NOT NULL DEFAULT now()
    )`,
    `CREATE INDEX IF NOT EXISTS data_health_check_dispatch_due
      ON ${schema}.data_health_check_dispatch (enabled, next_run_at ASC, check_id ASC)
      WHERE enabled = true`,
    `CREATE TABLE IF NOT EXISTS ${schema}.data_health_alert_dispatch (
      alert_id uuid PRIMARY KEY,
      check_id uuid,
      owner text NOT NULL,
      actor_owner text NOT NULL,
      ontology text NOT NULL,
      delivery_state text NOT NULL CHECK (delivery_state IN ('pending', 'delivery_unknown')),
      emitted_at timestamptz NOT NULL,
      claim_token uuid,
      lease_until timestamptz,
      updated_at timestamptz NOT NULL DEFAULT now()
    )`,
    `CREATE INDEX IF NOT EXISTS data_health_alert_dispatch_pending
      ON ${schema}.data_health_alert_dispatch (delivery_state, emitted_at ASC, alert_id ASC)`,
  ];
}

export async function initializeDataHealth(db: Database): Promise<void> {
  const s = db.schema;
  const rawSchema = s.replace(/^"|"$/g, '').replaceAll('""', '"');
  const statements = [
    ...dataHealthTableStatements(s),
    `ALTER TABLE ${s}.data_health_checks ADD COLUMN IF NOT EXISTS client_id text`,
    `ALTER TABLE ${s}.data_health_alerts ADD COLUMN IF NOT EXISTS client_id text`,
    ...dataHealthSchedulerExpandColumns().map(
      col => `ALTER TABLE ${s}.data_health_checks ADD COLUMN IF NOT EXISTS ${col.column} ${col.definition}`,
    ),
    ...[...DATA_HEALTH_INDEXES, DATA_HEALTH_PAGE_INDEX, ...PIPELINE_FRESHNESS_INDEXES].map(
      idx => `CREATE INDEX IF NOT EXISTS ${idx.name} ON ${s}.${idx.table} ${idx.definition}`,
    ),
    ...dataHealthDispatchTableStatements(s),
    `CREATE INDEX IF NOT EXISTS data_health_checks_next_eval_idx ON ${s}.data_health_checks (owner, ontology, enabled, next_eval_at ASC) WHERE enabled = true`,
    `DO $dh_kind_widen$
    DECLARE
      schema_name text := '${rawSchema.replaceAll("'", "''")}';
      def text;
    BEGIN
      SELECT pg_get_constraintdef(c.oid) INTO def
      FROM pg_constraint c
      JOIN pg_class r ON r.oid = c.conrelid
      JOIN pg_namespace n ON n.oid = r.relnamespace
      WHERE n.nspname = schema_name AND r.relname = 'data_health_checks' AND c.conname = 'data_health_checks_kind_check';
      IF def IS NOT NULL AND position('dataset_freshness' IN def) = 0 THEN
        EXECUTE format('ALTER TABLE %I.data_health_checks DROP CONSTRAINT data_health_checks_kind_check', schema_name);
        EXECUTE format(
          'ALTER TABLE %I.data_health_checks ADD CONSTRAINT data_health_checks_kind_check CHECK (kind IN (''freshness'', ''quarantine_spike'', ''consumer_lag'', ''dataset_freshness'', ''dataset_schema_drift'', ''dataset_row_count''))',
          schema_name
        );
      END IF;

      SELECT pg_get_constraintdef(c.oid) INTO def
      FROM pg_constraint c
      JOIN pg_class r ON r.oid = c.conrelid
      JOIN pg_namespace n ON n.oid = r.relnamespace
      WHERE n.nspname = schema_name AND r.relname = 'data_health_evaluations' AND c.conname = 'data_health_evaluations_check_kind_check';
      IF def IS NOT NULL AND position('dataset_freshness' IN def) = 0 THEN
        EXECUTE format('ALTER TABLE %I.data_health_evaluations DROP CONSTRAINT data_health_evaluations_check_kind_check', schema_name);
        EXECUTE format(
          'ALTER TABLE %I.data_health_evaluations ADD CONSTRAINT data_health_evaluations_check_kind_check CHECK (check_kind IN (''freshness'', ''quarantine_spike'', ''consumer_lag'', ''dataset_freshness'', ''dataset_schema_drift'', ''dataset_row_count''))',
          schema_name
        );
      END IF;
    END $dh_kind_widen$`,
  ];
  await db.query(statements.join(';\n') + ';');
}

interface EgressTargetEndpointConfig {
  url: string;
  headers?: Record<string, string>;
  timeoutMs?: number;
  bearerToken?: string;
}

const egressTargetEntrySchema = z.union([
  z.url().max(2048),
  z.strictObject({
    url: z.url().max(2048),
    headers: z.record(z.string().min(1).max(64), z.string().max(1024)).optional(),
    timeoutMs: z.number().int().min(500).max(30_000).optional(),
    bearerToken: z.string().min(1).max(4096).optional(),
  }),
]);

const FORBIDDEN_EGRESS_HEADERS = new Set(['host', 'content-length', 'transfer-encoding', 'connection', 'proxy-authorization']);

function parseWebhookEndpointConfig(raw: unknown, allowLocalHttp: boolean): EgressTargetEndpointConfig {
  const parsed = egressTargetEntrySchema.parse(raw);
  const cfg: EgressTargetEndpointConfig = typeof parsed === 'string' ? { url: parsed } : parsed;
  validateHttpJsonUrlBase(cfg.url, allowLocalHttp);
  for (const key of Object.keys(cfg.headers ?? {})) {
    if (FORBIDDEN_EGRESS_HEADERS.has(key.toLowerCase())) {
      throw new InvalidInput(`Header "${key}" is forbidden on Data Health egress webhook`);
    }
  }
  return cfg;
}

async function pinnedWebhookPost(
  url: URL,
  bodyBytes: Buffer,
  headers: Record<string, string>,
  options: { timeoutMs: number; allowLocalHttp: boolean; signal?: AbortSignal },
): Promise<{ statusCode: number; body: Buffer; headers: http.IncomingHttpHeaders }> {
  const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
  const transport = url.protocol === 'https:' ? https : http;
  const customLookup: LookupFunction = (hostname, lookupOpts, cb) => {
    const opts = typeof lookupOpts === 'number' ? { family: lookupOpts } : lookupOpts;
    resolveValidatedAddresses(hostname, options.allowLocalHttp, defaultDnsLookup).then(
      records => {
        const filtered = opts.family && opts.family !== 0
          ? records.filter(r => r.family === opts.family)
          : records;
        if (!filtered.length) {
          cb(new InvalidInput('Data Health webhook host did not resolve to a compatible IP address') as NodeJS.ErrnoException, '', 4);
          return;
        }
        if (opts.all) {
          (cb as (err: NodeJS.ErrnoException | null, addresses: LookupAddress[]) => void)(null, filtered);
        } else {
          cb(null, filtered[0]!.address, filtered[0]!.family);
        }
      },
      err => cb(err as NodeJS.ErrnoException, '', 4),
    );
  };

  return new Promise((resolvePromise, rejectPromise) => {
    let settled = false;
    let requestFlushed = false;
    const finish = (err?: unknown, result?: { statusCode: number; body: Buffer; headers: http.IncomingHttpHeaders }) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (options.signal) options.signal.removeEventListener('abort', onAbort);
      if (err !== undefined) rejectPromise(err);
      else resolvePromise(result!);
    };

    const req = transport.request(
      {
        protocol: url.protocol,
        hostname: cleanHost,
        port: url.port ? Number(url.port) : undefined,
        path: `${url.pathname}${url.search}`,
        method: 'POST',
        headers: {
          ...headers,
          'content-length': String(bodyBytes.byteLength),
        },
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
        const chunks: Buffer[] = [];
        let total = 0;
        const maxResponseBytes = 256 * 1024;
        res.on('data', (chunk: Buffer | string) => {
          if (settled) return;
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          total += buf.byteLength;
          if (total <= maxResponseBytes) chunks.push(buf);
        });
        res.on('end', () => {
          if (!res.complete) {
            const err = new Error('Webhook upstream terminated response prematurely');
            (err as Error & { afterSend?: boolean }).afterSend = true;
            finish(err);
            return;
          }
          finish(undefined, {
            statusCode: res.statusCode ?? 0,
            body: Buffer.concat(chunks),
            headers: res.headers,
          });
        });
        res.on('aborted', () => {
          const err = new Error('Webhook upstream aborted response');
          (err as Error & { afterSend?: boolean }).afterSend = true;
          finish(err);
        });
        res.on('error', err => {
          (err as Error & { afterSend?: boolean }).afterSend = true;
          finish(err);
        });
      },
    );

    const onAbort = () => {
      const err = new Error('Data Health alert delivery aborted');
      (err as Error & { afterSend?: boolean }).afterSend = requestFlushed;
      finish(err);
      req.destroy(err);
    };
    if (options.signal) {
      if (options.signal.aborted) {
        onAbort();
        return;
      }
      options.signal.addEventListener('abort', onAbort, { once: true });
    }

    const timer = setTimeout(() => {
      const err = new Error(`Data Health webhook timed out after ${options.timeoutMs}ms`);
      (err as Error & { afterSend?: boolean }).afterSend = requestFlushed;
      finish(err);
      req.destroy(err);
    }, options.timeoutMs);
    timer.unref();

    req.on('error', err => {
      (err as Error & { afterSend?: boolean }).afterSend = requestFlushed;
      finish(err);
    });
    req.on('finish', () => {
      requestFlushed = true;
    });
    req.end(bodyBytes);
  });
}

/**
 * Configures an SSRF-hardened HTTP(S) webhook deliverer for background Data Health alert sweeps
 * from `FOUNDRY_DATA_HEALTH_WEBHOOK_URL` and/or `FOUNDRY_DATA_HEALTH_EGRESS_TARGETS_JSON`
 * (and `MDN_FOUNDRY_*` / `EIGOS_*` aliases). Returns `undefined` if neither env var is configured.
 */
export function configuredDataHealthAlertDeliverer(
  env: NodeJS.ProcessEnv = process.env,
  options?: { allowLocalHttp?: boolean },
): DataHealthAlertDeliverer | undefined {
  const allowLocalHttp = options?.allowLocalHttp ?? false;
  const defaultWebhookRaw = foundryEnv('DATA_HEALTH_WEBHOOK_URL', env)?.trim();
  const targetsJsonRaw = foundryEnv('DATA_HEALTH_EGRESS_TARGETS_JSON', env)?.trim();
  if (!defaultWebhookRaw && !targetsJsonRaw) return undefined;

  const defaultEndpoint = defaultWebhookRaw
    ? parseWebhookEndpointConfig(defaultWebhookRaw, allowLocalHttp)
    : undefined;
  const targetMap = new Map<string, EgressTargetEndpointConfig>();
  if (targetsJsonRaw) {
    let parsed: unknown;
    try {
      parsed = JSON.parse(targetsJsonRaw);
    } catch (error) {
      throw new InvalidInput(
        `Invalid FOUNDRY_DATA_HEALTH_EGRESS_TARGETS_JSON: ${error instanceof Error ? error.message : 'parse error'}`,
      );
    }
    if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
      throw new InvalidInput('FOUNDRY_DATA_HEALTH_EGRESS_TARGETS_JSON must be a JSON object mapping egress targets to webhook configs');
    }
    for (const [key, value] of Object.entries(parsed as Record<string, unknown>)) {
      targetMap.set(key, parseWebhookEndpointConfig(value, allowLocalHttp));
    }
  }

  return {
    async deliver(alert: DataHealthAlertRecord, signal?: AbortSignal): Promise<DataHealthAlertDeliveryAttemptResult> {
      const attemptId = `dh_att_${randomUUID().replaceAll('-', '')}`;
      const route = alert.egressTarget?.trim() ?? '';
      const endpoint = (route ? targetMap.get(route) : undefined)
        ?? targetMap.get('*')
        ?? targetMap.get('default')
        ?? defaultEndpoint;
      if (!endpoint) {
        return {
          attemptId,
          outcome: 'transport_rejected',
          errorCode: 'NO_EGRESS_TARGET_CONFIGURED',
          recordedAt: new Date().toISOString(),
        };
      }

      let parsedUrl: URL;
      try {
        parsedUrl = validateHttpJsonUrlBase(endpoint.url, allowLocalHttp);
      } catch (error) {
        return {
          attemptId,
          outcome: 'transport_rejected',
          errorCode: truncateMessage(error instanceof Error ? error.message : 'SSRF_BLOCKED', 120),
          recordedAt: new Date().toISOString(),
        };
      }

      const payload = Buffer.from(
        JSON.stringify({
          alertId: alert.id,
          deliveryId: alert.deliveryId,
          attemptId,
          owner: alert.owner,
          ontology: alert.ontology,
          checkId: alert.checkId,
          checkName: alert.checkName,
          egressTarget: alert.egressTarget,
          dedupKey: alert.dedupKey,
          status: alert.status,
          previousStatus: alert.previousStatus,
          reasonCode: alert.reasonCode,
          measuredValue: alert.measuredValue,
          threshold: alert.threshold,
          message: alert.message,
          emittedAt: alert.emittedAt,
          details: alert.details,
        }),
        'utf8',
      );
      const headers: Record<string, string> = {
        'content-type': 'application/json',
        accept: 'application/json',
        'x-foundry-delivery-id': alert.deliveryId,
        'x-foundry-attempt-id': attemptId,
        ...(endpoint.headers ?? {}),
        ...(endpoint.bearerToken ? { authorization: `Bearer ${endpoint.bearerToken}` } : {}),
      };

      try {
        const res = await pinnedWebhookPost(parsedUrl, payload, headers, {
          timeoutMs: endpoint.timeoutMs ?? 10_000,
          allowLocalHttp,
          signal,
        });
        const recordedAt = new Date().toISOString();
        if (res.statusCode < 200 || res.statusCode >= 300) {
          return {
            attemptId,
            outcome: 'transport_rejected',
            httpStatus: res.statusCode,
            errorCode: res.statusCode >= 300 && res.statusCode < 400
              ? `REDIRECT_FORBIDDEN_${res.statusCode}`
              : `HTTP_${res.statusCode}`,
            recordedAt,
          };
        }

        let jsonBody: Record<string, unknown> | null = null;
        const text = res.body.toString('utf8').trim();
        if (text.startsWith('{')) {
          try {
            const parsedBody: unknown = JSON.parse(text);
            if (parsedBody && typeof parsedBody === 'object' && !Array.isArray(parsedBody)) {
              jsonBody = parsedBody as Record<string, unknown>;
            }
          } catch {
            // Non-JSON 2xx response
          }
        }

        const dataObj = jsonBody?.data && typeof jsonBody.data === 'object' && !Array.isArray(jsonBody.data)
          ? (jsonBody.data as Record<string, unknown>)
          : undefined;
        const headerReceipt = (typeof res.headers['x-foundry-receipt-id'] === 'string' && res.headers['x-foundry-receipt-id'].trim())
          || (typeof res.headers['x-request-id'] === 'string' && res.headers['x-request-id'].trim())
          || undefined;
        const bodyReceipt = (typeof jsonBody?.receiptId === 'string' && jsonBody.receiptId.trim())
          || (typeof jsonBody?.providerMessageId === 'string' && jsonBody.providerMessageId.trim())
          || (typeof jsonBody?.message_id === 'string' && jsonBody.message_id.trim())
          || (typeof dataObj?.message_id === 'string' && dataObj.message_id.trim())
          || undefined;
        const receiptId = bodyReceipt ?? headerReceipt ?? `http:${res.statusCode}:${attemptId}`;

        const rawCode = jsonBody?.businessCode ?? jsonBody?.code ?? jsonBody?.StatusCode ?? jsonBody?.errcode;
        const businessCode =
          typeof rawCode === 'number' && Number.isInteger(rawCode)
            ? rawCode
            : typeof rawCode === 'string' && rawCode.trim()
              ? rawCode.trim()
              : undefined;

        const isStructured = Boolean(route && requiresStructuredBusinessCode(route));
        if (isStructured) {
          if (typeof businessCode === 'number' && businessCode === 0) {
            return {
              attemptId,
              outcome: 'delivered',
              httpStatus: res.statusCode,
              businessCode: 0,
              receiptId,
              recordedAt,
            };
          }
          return {
            attemptId,
            outcome: 'business_rejected',
            httpStatus: res.statusCode,
            ...(businessCode !== undefined ? { businessCode } : {}),
            receiptId,
            errorCode: businessCode !== undefined ? `BUSINESS_REJECTED:${businessCode}` : 'MISSING_STRUCTURED_BUSINESS_CODE',
            recordedAt,
          };
        }

        if (typeof businessCode === 'number' && businessCode !== 0) {
          return {
            attemptId,
            outcome: 'business_rejected',
            httpStatus: res.statusCode,
            businessCode,
            receiptId,
            errorCode: `BUSINESS_REJECTED:${businessCode}`,
            recordedAt,
          };
        }
        return {
          attemptId,
          outcome: 'delivered',
          httpStatus: res.statusCode,
          ...(businessCode !== undefined ? { businessCode } : {}),
          receiptId,
          recordedAt,
        };
      } catch (error) {
        const afterSend = Boolean((error as { afterSend?: boolean })?.afterSend);
        return {
          attemptId,
          outcome: afterSend ? 'disconnect_after_send' : 'transport_rejected',
          errorCode: truncateMessage(error instanceof Error ? error.message : 'DELIVERY_ERROR', 120),
          recordedAt: new Date().toISOString(),
        };
      }
    },
  };
}

// --- Row Mappers ---

function mapCheckRow(row: Record<string, unknown>): DataHealthCheckRecord {
  const id = String(row.id);
  const ontology = String(row.ontology);
  const kind = row.kind as DataHealthKind;
  return {
    id,
    owner: String(row.owner),
    ontology,
    name: String(row.name),
    description: row.description == null ? null : String(row.description),
    kind,
    target: asRecord(row.target),
    config: asRecord(row.config),
    cooldownSeconds: Number(row.cooldown_seconds),
    evalIntervalSeconds: Number(row.eval_interval_seconds ?? DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS),
    nextEvalAt: iso(row.next_eval_at),
    lastScheduledAt: iso(row.last_scheduled_at),
    enabled: Boolean(row.enabled),
    egressTarget: row.egress_target == null ? null : String(row.egress_target),
    revision: Number(row.revision ?? 1),
    lastStatus: (row.last_status as DataHealthStatus | null) ?? null,
    lastReasonCode: row.last_reason_code == null ? null : String(row.last_reason_code),
    lastMeasuredValue: num(row.last_measured_value),
    lastThreshold: num(row.last_threshold),
    lastMessage: row.last_message == null ? null : String(row.last_message),
    lastEvaluatedAt: iso(row.last_evaluated_at),
    lastAlertedStatus: (row.last_alerted_status as 'warning' | 'critical' | 'error' | null) ?? null,
    lastAlertedDedupKey: row.last_alerted_dedup_key == null ? null : String(row.last_alerted_dedup_key),
    lastAlertedAt: iso(row.last_alerted_at),
    cooldownUntil: iso(row.cooldown_until),
    alertSequence: Number(row.alert_sequence ?? 0),
    suppressedCount: Number(row.suppressed_count ?? 0),
    lastRecoveredAt: iso(row.last_recovered_at),
    timeSeriesRefs: dataHealthTimeSeriesRefs(ontology, id, kind),
    createdBy: String(row.created_by),
    createdAt: iso(row.created_at)!,
    updatedAt: iso(row.updated_at)!,
  };
}

function extractTargetIdentity(
  rawTarget: Record<string, unknown>,
  ontologyId: string,
): { targetType: string | null; targetId: string | null } {
  const kind = typeof rawTarget.kind === 'string' && rawTarget.kind.trim() ? rawTarget.kind.trim() : null;
  if (!kind) return { targetType: null, targetId: null };
  switch (kind) {
    case 'pipeline':
      return { targetType: kind, targetId: typeof rawTarget.pipelineId === 'string' ? rawTarget.pipelineId : null };
    case 'data_connection':
      return { targetType: kind, targetId: typeof rawTarget.connectionName === 'string' ? rawTarget.connectionName : null };
    case 'object_type':
      return { targetType: kind, targetId: typeof rawTarget.objectType === 'string' ? rawTarget.objectType : null };
    case 'datasource':
      return { targetType: kind, targetId: typeof rawTarget.datasource === 'string' ? rawTarget.datasource : null };
    case 'ontology':
      return { targetType: kind, targetId: ontologyId };
    case 'all_consumers':
      return { targetType: kind, targetId: 'all' };
    case 'consumer_kind':
      return { targetType: kind, targetId: typeof rawTarget.consumerKind === 'string' ? rawTarget.consumerKind : null };
    case 'consumer': {
      const ck = typeof rawTarget.consumerKind === 'string' ? rawTarget.consumerKind : '';
      const cid = typeof rawTarget.consumerId === 'string' ? rawTarget.consumerId : '';
      return { targetType: kind, targetId: ck && cid ? `${ck}:${cid}` : cid || ck || null };
    }
    case 'dataset': {
      const dsId = typeof rawTarget.datasetId === 'string' ? rawTarget.datasetId : '';
      const branch = typeof rawTarget.branch === 'string' && rawTarget.branch.trim() ? rawTarget.branch.trim() : 'master';
      return { targetType: kind, targetId: dsId ? `${dsId}@${branch}` : null };
    }
    default:
      return { targetType: kind, targetId: null };
  }
}

function mapDeliveryAttemptRow(row: Record<string, unknown>): DataHealthDeliveryAttemptRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    alertId: String(row.alert_id),
    deliveryId: String(row.delivery_id),
    attemptId: String(row.attempt_id),
    attemptSequence: Number(row.attempt_sequence),
    outcome: row.outcome as DataHealthDeliveryOutcomeInput,
    resultingDeliveryState: row.resulting_delivery_state as Exclude<DataHealthDeliveryState, 'pending'>,
    httpStatus: num(row.http_status),
    businessCode: row.business_code == null ? null : String(row.business_code),
    receiptId: row.receipt_id == null ? null : String(row.receipt_id),
    errorCode: row.error_code == null ? null : String(row.error_code),
    payloadFingerprint: String(row.payload_fingerprint),
    recordedAt: iso(row.recorded_at)!,
  };
}

function mapAlertRow(row: Record<string, unknown>): DataHealthAlertRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    checkId: row.check_id == null ? null : String(row.check_id),
    checkName: String(row.check_name ?? ''),
    evaluationId: row.evaluation_id == null ? null : String(row.evaluation_id),
    notificationId: String(row.notification_id),
    deliveryId: String(row.delivery_id),
    egressTarget: row.egress_target == null ? null : String(row.egress_target),
    deliveryState: (row.delivery_state as DataHealthDeliveryState) ?? 'delivered',
    deliveryAttemptCount: Number(row.delivery_attempt_count ?? 0),
    lastDeliveryAttemptId: row.last_delivery_attempt_id == null ? null : String(row.last_delivery_attempt_id),
    deliveryReceiptId: row.delivery_receipt_id == null ? null : String(row.delivery_receipt_id),
    deliverySemantics: DATA_HEALTH_DELIVERY_SEMANTICS,
    deliveryHttpStatus: num(row.delivery_http_status),
    deliveryBusinessCode: row.delivery_business_code == null ? null : String(row.delivery_business_code),
    deliveryError: row.delivery_error == null ? null : String(row.delivery_error),
    lastDeliveryAttemptAt: iso(row.last_delivery_attempt_at),
    deliveredAt: iso(row.delivered_at),
    dedupKey: String(row.dedup_key),
    alertSequence: Number(row.alert_sequence),
    status: row.status as 'warning' | 'critical' | 'error',
    previousStatus: (row.previous_status as DataHealthStatus | null) ?? null,
    reasonCode: row.reason_code as DataHealthReasonCode,
    measuredValue: num(row.measured_value),
    threshold: num(row.threshold),
    message: String(row.message),
    suppressedCount: Number(row.suppressed_count ?? 0),
    cooldownUntil: iso(row.cooldown_until)!,
    details: asRecord(row.details),
    emittedAt: iso(row.emitted_at)!,
    lastSeenAt: iso(row.last_seen_at)!,
    recoveredAt: iso(row.recovered_at),
  };
}

// --- Probe Outcome ---

interface MetricPointToEmit {
  metric: DataHealthMetricName;
  value: number;
  valueStr?: string;
}

// A scheduler may retry a just-started build once, without holding a transaction open.
const FRESHNESS_RECHECK_SECONDS = 5;
class RetryScheduledFreshness extends Error {}

interface ProbeOutcome {
  status: DataHealthStatus;
  reasonCode: DataHealthReasonCode;
  measuredValue: number | null;
  threshold: number | null;
  unit: string | null;
  message: string;
  details: Record<string, unknown>;
  extraMetrics: MetricPointToEmit[];
}

// --- Windowing helper for TimeSeries metric readback ---

const MAX_METRIC_BUCKETS = 50_000;

function aggregateValues(
  values: number[],
  op: z.output<typeof timeSeriesWindowSchema>['aggregate'],
): number | null {
  if (op === 'count') return values.length;
  if (!values.length) return null;
  if (op === 'first') return values[0]!;
  if (op === 'last') return values[values.length - 1]!;
  if (op === 'min') return Math.min(...values);
  if (op === 'max') return Math.max(...values);
  const total = values.reduce((a, b) => a + b, 0);
  return op === 'avg' ? total / values.length : total;
}

function computeMetricWindows(
  points: TimeSeriesPoint[],
  window: z.output<typeof timeSeriesWindowSchema>,
  interpolation: 'none' | 'previous' | 'linear',
  fromMs?: number,
  toMs?: number,
): TimeSeriesBucket[] {
  const numericPoints = points
    .filter(p => typeof p.value === 'number' && Number.isFinite(p.value))
    .map(p => ({ t: Date.parse(p.ts), v: p.value as number }))
    .sort((a, b) => a.t - b.t);
  if (!numericPoints.length) return [];
  const stepMs = window.kind === 'tumbling' ? window.sizeMs : (window.stepMs ?? window.sizeMs);
  const start = fromMs ?? Math.floor(numericPoints[0]!.t / stepMs) * stepMs;
  const end = toMs ?? numericPoints[numericPoints.length - 1]!.t + 1;
  if (end <= start) return [];
  if (interpolation !== 'none') {
    const estimated = Math.ceil((end - start) / stepMs);
    if (estimated > MAX_METRIC_BUCKETS) {
      throw new InvalidInput(
        `Interpolated metric window exceeds maximum of ${MAX_METRIC_BUCKETS} buckets; widen stepMs or narrow time range`,
      );
    }
  }
  const rawBuckets: { start: number; end: number; value: number | null; count: number; interpolated: boolean }[] = [];
  let leftIdx = 0;
  let bStart = start;
  while (bStart < end && rawBuckets.length < MAX_METRIC_BUCKETS) {
    const bEnd = bStart + window.sizeMs;
    while (leftIdx < numericPoints.length && numericPoints[leftIdx]!.t < bStart) leftIdx++;
    if (interpolation === 'none' && leftIdx < numericPoints.length && numericPoints[leftIdx]!.t >= bEnd) {
      const minStart = numericPoints[leftIdx]!.t - window.sizeMs + 1;
      const nextK = Math.max(1, Math.ceil((minStart - start) / stepMs));
      const jumped = start + nextK * stepMs;
      bStart = jumped > bStart ? jumped : bStart + stepMs;
      continue;
    }
    if (interpolation === 'none' && leftIdx >= numericPoints.length) break;
    const vals: number[] = [];
    for (let j = leftIdx; j < numericPoints.length && numericPoints[j]!.t < bEnd; j++) {
      vals.push(numericPoints[j]!.v);
    }
    if (vals.length || interpolation !== 'none') {
      rawBuckets.push({
        start: bStart,
        end: bEnd,
        value: aggregateValues(vals, window.aggregate),
        count: vals.length,
        interpolated: false,
      });
    }
    bStart += stepMs;
  }
  if (interpolation === 'previous') {
    let prev: number | null = null;
    for (const b of rawBuckets) {
      if (b.value !== null) prev = b.value;
      else if (prev !== null) {
        b.value = prev;
        b.interpolated = true;
      }
    }
  } else if (interpolation === 'linear') {
    for (let i = 0; i < rawBuckets.length; i++) {
      if (rawBuckets[i]!.value !== null) continue;
      let left = i - 1;
      while (left >= 0 && rawBuckets[left]!.value === null) left--;
      let right = i + 1;
      while (right < rawBuckets.length && rawBuckets[right]!.value === null) right++;
      if (left >= 0 && right < rawBuckets.length) {
        const ratio = (i - left) / (right - left);
        rawBuckets[i]!.value = rawBuckets[left]!.value! + ratio * (rawBuckets[right]!.value! - rawBuckets[left]!.value!);
        rawBuckets[i]!.interpolated = true;
      }
    }
  }
  return rawBuckets.map(b => ({
    bucketStart: new Date(b.start).toISOString(),
    bucketEnd: new Date(b.end).toISOString(),
    value: b.value,
    count: b.count,
    ...(b.interpolated ? { interpolated: true } : {}),
  }));
}

// --- Engine ---

export class DataHealthEngine {
  private readonly clock: () => Date;
  private readonly hasCustomClock: boolean;
  private readonly externalEgressOwner: 'f3' | 'legacy';

  constructor(private readonly db: Database, options?: DataHealthEngineOptions) {
    this.hasCustomClock = Boolean(options?.now);
    this.clock = options?.now ?? (() => new Date());
    this.externalEgressOwner = options?.externalEgressOwner ?? 'f3';
  }

  private assertLive(model: PublishedOntology): void {
    if (model.scenario) {
      throw new Conflict('Data health operations require a live publication');
    }
  }

  private async hasDispatchTable(
    table: 'data_health_check_dispatch' | 'data_health_alert_dispatch',
    client?: Sql,
  ): Promise<boolean> {
    const { rows } = await this.db.query<{ present: string | null }>(
      `SELECT to_regclass($1)::text AS present`,
      [`${this.db.schema}.${table}`],
      client,
    );
    return Boolean(rows[0]?.present);
  }

  private async syncCheckDispatch(
    params: {
      checkId: string;
      owner: string;
      actorOwner: string;
      ontology: string;
      enabled: boolean;
      intervalSeconds?: number;
      nextRunAt?: Date;
    },
    client?: Sql,
  ): Promise<void> {
    if (!(await this.hasDispatchTable('data_health_check_dispatch', client))) return;
    const s = this.db.schema;
    const interval = params.intervalSeconds ?? DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS;
    const explicitNextRunIso = params.nextRunAt ? params.nextRunAt.toISOString() : null;
    const fallbackNowIso = this.hasCustomClock ? this.clock().toISOString() : null;
    await this.db.query(
      `INSERT INTO ${s}.data_health_check_dispatch (
         check_id, owner, actor_owner, ontology, enabled, interval_seconds, next_run_at, updated_at
       )
       VALUES ($1,$2,$3,$4,$5,$6,COALESCE($9::timestamptz, $7::timestamptz, clock_timestamp()),clock_timestamp())
       ON CONFLICT (check_id) DO UPDATE SET
         owner = excluded.owner,
         actor_owner = excluded.actor_owner,
         ontology = excluded.ontology,
         enabled = excluded.enabled,
         interval_seconds = COALESCE($8, ${s}.data_health_check_dispatch.interval_seconds),
         next_run_at = CASE
           WHEN $9::timestamptz IS NOT NULL THEN $9::timestamptz
           WHEN excluded.enabled AND NOT ${s}.data_health_check_dispatch.enabled THEN COALESCE($7::timestamptz, clock_timestamp())
           ELSE ${s}.data_health_check_dispatch.next_run_at
         END,
         claim_token = CASE WHEN NOT excluded.enabled THEN NULL ELSE ${s}.data_health_check_dispatch.claim_token END,
         lease_until = CASE WHEN NOT excluded.enabled THEN NULL ELSE ${s}.data_health_check_dispatch.lease_until END,
         updated_at = clock_timestamp()`,
      [
        params.checkId,
        params.owner,
        params.actorOwner,
        params.ontology,
        params.enabled,
        interval,
        fallbackNowIso,
        params.intervalSeconds ?? null,
        explicitNextRunIso,
      ],
      client,
    );
  }

  private async deleteCheckDispatch(checkId: string, client?: Sql): Promise<void> {
    if (!(await this.hasDispatchTable('data_health_check_dispatch', client))) return;
    await this.db.query(
      `DELETE FROM ${this.db.schema}.data_health_check_dispatch WHERE check_id = $1`,
      [checkId],
      client,
    );
  }

  private async syncAlertDispatch(
    params: {
      alertId: string;
      checkId: string | null;
      owner: string;
      actorOwner: string;
      ontology: string;
      deliveryState: DataHealthDeliveryState;
      emittedAt: string;
    },
    client?: Sql,
  ): Promise<void> {
    if (!(await this.hasDispatchTable('data_health_alert_dispatch', client))) return;
    const s = this.db.schema;
    if (params.deliveryState === 'pending' || params.deliveryState === 'delivery_unknown') {
      await this.db.query(
        `INSERT INTO ${s}.data_health_alert_dispatch (
           alert_id, check_id, owner, actor_owner, ontology, delivery_state, emitted_at, updated_at
         )
         VALUES ($1,$2,$3,$4,$5,$6,$7::timestamptz,now())
         ON CONFLICT (alert_id) DO UPDATE SET
           check_id = excluded.check_id,
           owner = excluded.owner,
           actor_owner = excluded.actor_owner,
           ontology = excluded.ontology,
           delivery_state = excluded.delivery_state,
           claim_token = NULL,
           lease_until = NULL,
           updated_at = now()`,
        [
          params.alertId,
          params.checkId,
          params.owner,
          params.actorOwner,
          params.ontology,
          params.deliveryState,
          params.emittedAt,
        ],
        client,
      );
    } else {
      await this.db.query(
        `DELETE FROM ${s}.data_health_alert_dispatch WHERE alert_id = $1`,
        [params.alertId],
        client,
      );
    }
  }

  private async loadScopedWorkerAccess(
    owner: string,
    actorOwner: string,
    scopes: string[],
    ontology: string,
    clientId?: string,
  ): Promise<Access> {
    const baseAccess = await Access.load(
      this.db,
      { owner: actorOwner, scopes, clientId },
      undefined,
      [ontology],
    );
    const scoped = owner.startsWith('org:')
      ? baseAccess.forOrganization(owner.slice(4))
      : owner === SHARED_PUBLIC_SCOPE
        ? baseAccess.forSharedCatalog()
        : baseAccess;
    if (scoped.principal.owner !== owner) {
      throw new Conflict('Data health worker actor scope does not match target owner');
    }
    return scoped;
  }

  private checkClassificationRow(access: Access, raw: unknown): void {
    if (raw == null) return;
    const parsed = classificationSchema.safeParse(raw);
    if (parsed.success) {
      access.requireDataClassification(parsed.data);
    }
  }

  private async authorizeCheckTarget(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    rawKind: string,
    rawTarget: unknown,
    client?: Sql,
  ): Promise<void> {
    const s = this.db.schema;
    if (rawKind === 'freshness') {
      const targetParsed = freshnessTargetSchema.safeParse(rawTarget);
      if (!targetParsed.success) return;
      const target = targetParsed.data;
      if (target.kind === 'pipeline') {
        const pipeline = (
          await this.db.query<{ id: string; target_datasource: string }>(
            `SELECT id, target_datasource
             FROM ${s}.pipeline_definitions
             WHERE owner=$1 AND ontology=$2 AND id=$3`,
            [scopeOwner, model.document.id, target.pipelineId],
            client,
          )
        ).rows[0];
        if (!pipeline) return;
        authorizeDatasourceAccess(access, model, pipeline.target_datasource, false);
        const clsRows = (
          await this.db.query<{ output_classification: unknown }>(
            `SELECT DISTINCT output_classification
             FROM ${s}.pipeline_builds
             WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
               AND mode <> 'replay_quarantined'
               AND output_classification IS NOT NULL`,
            [scopeOwner, model.document.id, target.pipelineId],
            client,
          )
        ).rows;
        for (const r of clsRows) this.checkClassificationRow(access, r.output_classification);
        return;
      }
      if (target.kind === 'data_connection') {
        const conn = (
          await this.db.query<{ id: string; datasource: string | null; classification: unknown }>(
            `SELECT id, datasource, classification
             FROM ${s}.data_connections
             WHERE owner=$1 AND ontology=$2 AND name=$3`,
            [scopeOwner, model.document.id, target.connectionName],
            client,
          )
        ).rows[0];
        if (!conn) return;
        authorizeDatasourceAccess(access, model, conn.datasource, false);
        this.checkClassificationRow(access, conn.classification);
        const snapClsRows = (
          await this.db.query<{ classification: unknown }>(
            `SELECT DISTINCT classification
             FROM ${s}.input_snapshots
             WHERE owner=$1 AND ontology=$2 AND connection_id=$3
               AND classification IS NOT NULL`,
            [scopeOwner, model.document.id, conn.id],
            client,
          )
        ).rows;
        for (const r of snapClsRows) this.checkClassificationRow(access, r.classification);
        return;
      }
      if (target.kind === 'object_type') {
        if (!model.objects.has(target.objectType)) return;
        access.readMetadata(model, target.objectType);
        return;
      }
      return;
    }

    if (rawKind === 'quarantine_spike') {
      const targetParsed = quarantineTargetSchema.safeParse(rawTarget);
      if (!targetParsed.success) return;
      const target = targetParsed.data;
      if (target.kind === 'pipeline') {
        const pipeline = (
          await this.db.query<{ id: string; target_datasource: string }>(
            `SELECT id, target_datasource
             FROM ${s}.pipeline_definitions
             WHERE owner=$1 AND ontology=$2 AND id=$3`,
            [scopeOwner, model.document.id, target.pipelineId],
            client,
          )
        ).rows[0];
        if (!pipeline) return;
        authorizeDatasourceAccess(access, model, pipeline.target_datasource, false);
        const clsRows = (
          await this.db.query<{ q_cls: unknown; b_cls: unknown }>(
            `SELECT DISTINCT q.classification AS q_cls, b.output_classification AS b_cls
             FROM ${s}.quarantined_rows q
             JOIN ${s}.pipeline_builds b ON b.id = q.build_id AND b.owner = q.owner AND b.ontology = q.ontology
             WHERE q.owner=$1 AND q.ontology=$2 AND b.pipeline_id=$3`,
            [scopeOwner, model.document.id, target.pipelineId],
            client,
          )
        ).rows;
        for (const r of clsRows) {
          this.checkClassificationRow(access, r.q_cls);
          this.checkClassificationRow(access, r.b_cls);
        }
        const buildClsRows = (
          await this.db.query<{ output_classification: unknown }>(
            `SELECT DISTINCT output_classification
             FROM ${s}.pipeline_builds
             WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
               AND output_classification IS NOT NULL`,
            [scopeOwner, model.document.id, target.pipelineId],
            client,
          )
        ).rows;
        for (const r of buildClsRows) this.checkClassificationRow(access, r.output_classification);
        return;
      }
      if (target.kind === 'datasource') {
        if (!model.sources.has(target.datasource)) return;
        authorizeDatasourceAccess(access, model, target.datasource, false);
        const clsRows = (
          await this.db.query<{ q_cls: unknown; b_cls: unknown }>(
            `SELECT DISTINCT q.classification AS q_cls, b.output_classification AS b_cls
             FROM ${s}.quarantined_rows q
             LEFT JOIN ${s}.pipeline_builds b ON b.id = q.build_id AND b.owner = q.owner AND b.ontology = q.ontology
             WHERE q.owner=$1 AND q.ontology=$2 AND q.datasource=$3`,
            [scopeOwner, model.document.id, target.datasource],
            client,
          )
        ).rows;
        for (const r of clsRows) {
          this.checkClassificationRow(access, r.q_cls);
          this.checkClassificationRow(access, r.b_cls);
        }
        return;
      }
      if (target.kind === 'object_type') {
        if (!model.objects.has(target.objectType)) return;
        access.readMetadata(model, target.objectType);
        const clsRows = (
          await this.db.query<{ q_cls: unknown; b_cls: unknown }>(
            `SELECT DISTINCT q.classification AS q_cls, b.output_classification AS b_cls
             FROM ${s}.quarantined_rows q
             LEFT JOIN ${s}.pipeline_builds b ON b.id = q.build_id AND b.owner = q.owner AND b.ontology = q.ontology
             WHERE q.owner=$1 AND q.ontology=$2 AND q.object_type=$3`,
            [scopeOwner, model.document.id, target.objectType],
            client,
          )
        ).rows;
        for (const r of clsRows) {
          this.checkClassificationRow(access, r.q_cls);
          this.checkClassificationRow(access, r.b_cls);
        }
        return;
      }
      if (target.kind === 'ontology') {
        for (const ds of model.sources.keys()) {
          authorizeDatasourceAccess(access, model, ds, false);
        }
        const clsRows = (
          await this.db.query<{ datasource: string; q_cls: unknown; b_cls: unknown }>(
            `SELECT DISTINCT q.datasource, q.classification AS q_cls, b.output_classification AS b_cls
             FROM ${s}.quarantined_rows q
             LEFT JOIN ${s}.pipeline_builds b ON b.id = q.build_id AND b.owner = q.owner AND b.ontology = q.ontology
             WHERE q.owner=$1 AND q.ontology=$2`,
            [scopeOwner, model.document.id],
            client,
          )
        ).rows;
        for (const r of clsRows) {
          if (r.datasource && model.sources.has(r.datasource)) {
            authorizeDatasourceAccess(access, model, r.datasource, false);
          }
          this.checkClassificationRow(access, r.q_cls);
          this.checkClassificationRow(access, r.b_cls);
        }
        return;
      }
    }

    if (
      rawKind === 'dataset_freshness' ||
      rawKind === 'dataset_schema_drift' ||
      rawKind === 'dataset_row_count'
    ) {
      const targetParsed = datasetTargetSchema.safeParse(rawTarget);
      if (!targetParsed.success) return;
      const target = targetParsed.data;
      const present = (
        await this.db.query<{ present: string | null }>(
          `SELECT to_regclass($1)::text AS present`,
          [`${s}.datasets`],
          client,
        )
      ).rows[0]?.present;
      if (!present) return;

      const ds = (
        await this.db.query<{ id: string; classification: unknown }>(
          `SELECT id, classification
           FROM ${s}.datasets
           WHERE owner=$1 AND ontology=$2 AND id=$3`,
          [scopeOwner, model.document.id, target.datasetId],
          client,
        )
      ).rows[0];
      if (!ds) return;
      this.checkClassificationRow(access, ds.classification);

      const txClsRows = (
        await this.db.query<{ classification: unknown }>(
          `SELECT DISTINCT classification
           FROM ${s}.dataset_transactions
           WHERE owner=$1 AND ontology=$2 AND dataset_id=$3
             AND branch=$4 AND state='committed'
             AND classification IS NOT NULL`,
          [scopeOwner, model.document.id, target.datasetId, target.branch],
          client,
        )
      ).rows;
      for (const r of txClsRows) this.checkClassificationRow(access, r.classification);
      return;
    }
  }

  /** Check both the evidence at emission and the current check before either delivery adapter sends. */
  async authorizeAlertDelivery(access: Access, model: PublishedOntology, notificationId: string, client: Sql) {
    const owner = access.principal.owner;
    access.requireReadScope(owner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.query(
      `SELECT a.client_id, c.kind, c.target, e.check_kind, e.check_target
         FROM ${this.db.schema}.data_health_alerts a
         JOIN ${this.db.schema}.data_health_checks c ON c.id=a.check_id AND c.owner=a.owner AND c.ontology=a.ontology
         JOIN ${this.db.schema}.data_health_evaluations e ON e.id=a.evaluation_id AND e.owner=a.owner AND e.ontology=a.ontology
        WHERE a.owner=$1 AND a.ontology=$2 AND a.notification_id=$3`,
      [owner, model.document.id, notificationId], client,
    );
    if (!row || (row.client_id ?? undefined) !== access.principal.clientId) {
      throw new PermissionDenied('Data health alert authorization is unavailable');
    }
    await this.authorizeCheckTarget(access, model, owner, row.kind, row.target, client);
    if (row.check_kind !== row.kind || digest(row.check_target) !== digest(row.target)) {
      await this.authorizeCheckTarget(access, model, owner, row.check_kind, row.check_target, client);
    }
  }

  private async canAccessCheckTarget(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    rawKind: string,
    rawTarget: unknown,
    cache: Map<string, boolean>,
    client?: Sql,
  ): Promise<boolean> {
    const cacheKey = `${rawKind}:${JSON.stringify(rawTarget ?? null)}`;
    const cached = cache.get(cacheKey);
    if (cached !== undefined) return cached;
    try {
      await this.authorizeCheckTarget(access, model, scopeOwner, rawKind, rawTarget, client);
      cache.set(cacheKey, true);
      return true;
    } catch (error) {
      if (error instanceof PermissionDenied) {
        cache.set(cacheKey, false);
        return false;
      }
      throw error;
    }
  }

  private async projectionLineage(model: PublishedOntology, client?: Sql): Promise<string[]> {
    const { rows } = await this.db.query<{ projection: string }>(
      `WITH RECURSIVE lineage(digest, projection, prepared_from, depth) AS (
         SELECT digest, projection, prepared_from, 0
         FROM ${this.db.schema}.releases WHERE digest=$1
         UNION ALL
         SELECT r.digest, r.projection, r.prepared_from, l.depth + 1
         FROM ${this.db.schema}.releases r JOIN lineage l ON r.digest=l.prepared_from
         WHERE l.depth < 1024
       )
       SELECT projection FROM (
         SELECT projection, min(depth) AS first_depth
         FROM lineage
         WHERE projection IS NOT NULL
         GROUP BY projection
       ) ordered
       ORDER BY first_depth ASC`,
      [model.release],
      client,
    );
    const list = rows.map(r => r.projection);
    return list.includes(model.projection) ? list : [model.projection, ...list];
  }

  /**
   * Registers or updates a declarative Data Health check in the active owner/Organization and Ontology scope.
   * Rejects malformed check definitions or invalid threshold relationships immediately at registration time.
   */
  async registerCheck(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
  ): Promise<DataHealthCheckRecord> {
    this.assertLive(model);
    const parsed = registerDataHealthCheckSchema.safeParse(raw);
    if (!parsed.success) {
      const detail = parsed.error.issues.map(i => `${i.path.join('.') || 'input'}: ${i.message}`).join('; ');
      throw new InvalidInput(`Invalid data health check definition: ${detail}`);
    }
    const input = parsed.data;
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const id = randomUUID();
    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        await this.authorizeCheckTarget(access, model, scopeOwner, input.kind, input.target, client);
        const existingCheck = (
          await this.db.query<{ kind: string; target: unknown }>(
            `SELECT kind, target
             FROM ${this.db.schema}.data_health_checks
             WHERE owner=$1 AND ontology=$2 AND name=$3
             FOR UPDATE`,
            [scopeOwner, model.document.id, input.name],
            client,
          )
        ).rows[0];
        if (existingCheck) {
          await this.authorizeCheckTarget(access, model, scopeOwner, existingCheck.kind, existingCheck.target, client);
        }
        const explicitEvalInterval = input.evalIntervalSeconds !== undefined;
        const evalIntervalSeconds = input.evalIntervalSeconds ?? DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS;
        const initialNextEvalIso = this.hasCustomClock ? this.clock().toISOString() : null;
        const res = await this.db.query<Record<string, unknown>>(
          `INSERT INTO ${this.db.schema}.data_health_checks AS existing (
             id, owner, ontology, name, description, kind, target, config, cooldown_seconds,
             eval_interval_seconds, next_eval_at, enabled, egress_target, created_by, client_id
           )
           VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8::jsonb,$9,$10,COALESCE($11::timestamptz, clock_timestamp()),$12,$13,$14,$16)
           ON CONFLICT (owner, ontology, name) DO UPDATE SET
             description = excluded.description,
             client_id = excluded.client_id,
             kind = excluded.kind,
             target = excluded.target,
             config = excluded.config,
             cooldown_seconds = excluded.cooldown_seconds,
             eval_interval_seconds = CASE
               WHEN $15::boolean THEN excluded.eval_interval_seconds
               ELSE existing.eval_interval_seconds
             END,
             next_eval_at = CASE
               WHEN excluded.enabled AND NOT existing.enabled THEN COALESCE($11::timestamptz, clock_timestamp())
               WHEN existing.next_eval_at IS NULL THEN COALESCE($11::timestamptz, clock_timestamp())
               ELSE existing.next_eval_at
             END,
             eval_lease_token = CASE WHEN NOT excluded.enabled THEN NULL ELSE existing.eval_lease_token END,
             eval_lease_expires_at = CASE WHEN NOT excluded.enabled THEN NULL ELSE existing.eval_lease_expires_at END,
             enabled = excluded.enabled,
             egress_target = excluded.egress_target,
             revision = existing.revision + 1,
             last_alerted_status = CASE
               WHEN existing.kind IS DISTINCT FROM excluded.kind
                 OR existing.target IS DISTINCT FROM excluded.target
                 OR existing.egress_target IS DISTINCT FROM excluded.egress_target THEN NULL
               ELSE existing.last_alerted_status
             END,
             last_alerted_dedup_key = CASE
               WHEN existing.kind IS DISTINCT FROM excluded.kind
                 OR existing.target IS DISTINCT FROM excluded.target
                 OR existing.egress_target IS DISTINCT FROM excluded.egress_target THEN NULL
               ELSE existing.last_alerted_dedup_key
             END,
             cooldown_until = CASE
               WHEN existing.kind IS DISTINCT FROM excluded.kind
                 OR existing.target IS DISTINCT FROM excluded.target
                 OR existing.egress_target IS DISTINCT FROM excluded.egress_target THEN NULL
               ELSE existing.cooldown_until
             END,
             suppressed_count = CASE
               WHEN existing.kind IS DISTINCT FROM excluded.kind
                 OR existing.target IS DISTINCT FROM excluded.target
                 OR existing.egress_target IS DISTINCT FROM excluded.egress_target THEN 0
               ELSE existing.suppressed_count
             END,
             updated_at = now()
           RETURNING *`,
          [
            id,
            scopeOwner,
            model.document.id,
            input.name,
            input.description ?? null,
            input.kind,
            JSON.stringify(input.target),
            JSON.stringify(input.config),
            input.cooldownSeconds,
            evalIntervalSeconds,
            initialNextEvalIso,
            input.enabled,
            input.egressTarget ?? null,
            access.actorOwner,
            explicitEvalInterval,
            access.principal.clientId ?? null,
          ],
          client,
        );
        const saved = mapCheckRow(res.rows[0]!);
        await this.syncCheckDispatch(
          {
            checkId: saved.id,
            owner: saved.owner,
            actorOwner: access.actorOwner,
            ontology: saved.ontology,
            enabled: saved.enabled,
            intervalSeconds: saved.evalIntervalSeconds,
            nextRunAt: existingCheck ? undefined : (this.hasCustomClock ? this.clock() : undefined),
          },
          client,
        );
        this.db.recordTouchedScope(client, scopeOwner);
        return saved;
      }),
    );
  }

  /** Reads a registered Data Health check by checkId or name in the active scope. */
  async getCheck(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
  ): Promise<DataHealthCheckRecord> {
    this.assertLive(model);
    const input = getDataHealthCheckSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    return this.db.withOwner(access.actorOwner, async () => {
      const res = input.checkId
        ? await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${this.db.schema}.data_health_checks WHERE owner=$1 AND ontology=$2 AND id=$3`,
            [scopeOwner, model.document.id, input.checkId],
          )
        : await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${this.db.schema}.data_health_checks WHERE owner=$1 AND ontology=$2 AND name=$3`,
            [scopeOwner, model.document.id, input.name],
          );
      if (!res.rows[0]) throw new NotFound('Data health check not found');
      await this.authorizeCheckTarget(access, model, scopeOwner, String(res.rows[0].kind), res.rows[0].target);
      return mapCheckRow(res.rows[0]);
    });
  }

  /** Lists Data Health checks in the active scope. */
  async listChecks(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
  ): Promise<DataHealthCheckRecord[]> {
    return (await this.listCheckPage(access, model, raw)).items;
  }

  async listCheckPage(access: Access, model: PublishedOntology, raw: unknown = {}) {
    this.assertLive(model);
    const input = listDataHealthChecksSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const clauses = ['owner=$1', 'ontology=$2'];
    const values: unknown[] = [scopeOwner, model.document.id];
    if (input.kind) {
      values.push(input.kind);
      clauses.push(`kind=$${values.length}`);
    }
    if (input.status) {
      values.push(input.status);
      clauses.push(`last_status=$${values.length}`);
    }
    if (input.enabled !== undefined) {
      values.push(input.enabled);
      clauses.push(`enabled=$${values.length}`);
    }
    const scope = digest({ owner: scopeOwner, actor: access.actorOwner, release: model.release, ontology: model.document.id,
      enabled: input.enabled, kind: input.kind, status: input.status });
    let position: z.infer<typeof checkPosition> | undefined;
    if (input.cursor) {
      try {
        position = checkPosition.extend({ scope: z.literal(scope) }).parse(
          JSON.parse(Buffer.from(input.cursor, 'base64url').toString('utf8')),
        );
      } catch {
        throw new InvalidInput('Invalid data health check cursor');
      }
    }

    return this.db.withOwner(access.actorOwner, async () => {
      const cache = new Map<string, boolean>();
      const items: DataHealthCheckRecord[] = [];
      // Scan past hidden targets. Only a further visible row can justify exposing a cursor.
      // PostgreSQL timestamps have microsecond precision, which JS Date would truncate.
      let lastVisible: z.infer<typeof checkPosition> | undefined;
      const batch = Math.max(100, input.limit + 1);
      for (;;) {
        const after = position ? `AND (created_at, id) < ($${values.length + 1}::timestamptz, $${values.length + 2}::uuid)` : '';
        const { rows } = await this.db.query<Record<string, unknown> & { created: string; id: string }>(
          `SELECT *, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS created
           FROM ${this.db.schema}.data_health_checks
           WHERE ${clauses.join(' AND ')} ${after}
           ORDER BY created_at DESC, id DESC LIMIT ${batch}`,
          position ? [...values, position.created, position.id] : values,
        );
        for (const row of rows) {
          position = { created: row.created, id: row.id };
          if (!(await this.canAccessCheckTarget(access, model, scopeOwner, String(row.kind), row.target, cache))) continue;
          if (items.length === input.limit) {
            return { items, cursor: Buffer.from(JSON.stringify({ scope, ...lastVisible })).toString('base64url') };
          }
          items.push(mapCheckRow(row));
          lastVisible = position;
        }
        if (rows.length < batch) return { items, cursor: null };
      }
    });
  }

  /**
   * Deletes a registered Data Health check in the active scope.
   *
   * Fails closed with HTTP 409 (`unresolved_data_health_deliveries`) if any external alert
   * for this check still remains in `pending` or `delivery_unknown` state, preventing
   * check deletion from destroying unresolved delivery backlog items. Once settled, historical
   * alert audit rows are preserved (`check_id IS NULL`) via `ON DELETE SET NULL`.
   */
  async deleteCheck(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
  ): Promise<{ checkId: string; deleted: true }> {
    this.assertLive(model);
    const input = deleteDataHealthCheckSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        const locked = (
          await this.db.query<{ id: string; kind: string; target: unknown }>(
            `SELECT id, kind, target
             FROM ${this.db.schema}.data_health_checks
             WHERE owner=$1 AND ontology=$2 AND id=$3
             FOR UPDATE`,
            [scopeOwner, model.document.id, input.checkId],
            client,
          )
        ).rows[0];
        if (!locked) throw new NotFound('Data health check not found');
        await this.authorizeCheckTarget(access, model, scopeOwner, locked.kind, locked.target, client);

        const activeAlerts = (
          await this.db.query<{ delivery_state: DataHealthDeliveryState }>(
            `SELECT delivery_state
             FROM ${this.db.schema}.data_health_alerts
             WHERE owner=$1 AND ontology=$2 AND check_id=$3
               AND delivery_state <> 'delivered'
             FOR UPDATE`,
            [scopeOwner, model.document.id, input.checkId],
            client,
          )
        ).rows;
        const unresolved = activeAlerts.filter(
          row => row.delivery_state === 'pending' || row.delivery_state === 'delivery_unknown',
        ).length;
        if (unresolved > 0) {
          throw new UnresolvedDataHealthDeliveriesError(
            `Cannot delete data health check ${input.checkId}: ${unresolved} unresolved external alert delivery record(s) remain in pending or delivery_unknown state`,
          );
        }

        await this.db.query(
          `DELETE FROM ${this.db.schema}.data_health_checks
           WHERE owner=$1 AND ontology=$2 AND id=$3`,
          [scopeOwner, model.document.id, input.checkId],
          client,
        );
        await this.deleteCheckDispatch(input.checkId, client);
        this.db.recordTouchedScope(client, scopeOwner);
        return { checkId: input.checkId, deleted: true as const };
      }),
    );
  }

  /**
   * Deterministically evaluates one registered Data Health check with ZERO LLM calls,
   * persists the evaluation, emits TimeSeries numeric points, and emits or suppresses
   * cooldown-deduplicated alerts into `process_notifications` and `data_health_alerts`.
   */
  async evaluateCheck(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options?: EvaluateDataHealthOptions,
  ): Promise<DataHealthEvaluationRecord> {
    this.assertLive(model);
    const input = evaluateDataHealthCheckSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        const row = (
          await this.db.query<Record<string, unknown>>(
            `SELECT * FROM ${this.db.schema}.data_health_checks
             WHERE owner=$1 AND ontology=$2 AND id=$3
             FOR UPDATE`,
            [scopeOwner, model.document.id, input.checkId],
            client,
          )
        ).rows[0];
        if (!row) throw new NotFound('Data health check not found');

        const baseNow = options?.now ? new Date(options.now.getTime()) : this.clock();
        if (options?.expectedLeaseToken) {
          const liveToken = row.eval_lease_token == null ? null : String(row.eval_lease_token);
          const leaseExpires = parseTimestamp(row.eval_lease_expires_at);
          if (liveToken !== options.expectedLeaseToken || !leaseExpires) {
            throw new Conflict('Data health evaluation lease expired or was superseded');
          }
          if (options.now || this.hasCustomClock) {
            if (leaseExpires.getTime() <= baseNow.getTime()) {
              throw new Conflict('Data health evaluation lease expired before commit');
            }
          } else {
            const { rows: [leaseCheck] } = await this.db.query<{ alive: boolean }>(
              `SELECT ($1::timestamptz > clock_timestamp()) AS alive`,
              [leaseExpires.toISOString()],
              client,
            );
            if (!leaseCheck?.alive) {
              throw new Conflict('Data health evaluation lease expired before commit');
            }
          }
        }
        const prevEvalAt = parseTimestamp(row.last_evaluated_at);
        // When using real wall clock, keep rapid back-to-back evaluations strictly monotonic
        // while preserving full millisecond precision so consecutive TimeSeries points never
        // overwrite one another within the same ms.
        const evaluatedAt =
          !options?.now &&
          prevEvalAt &&
          baseNow.getTime() <= prevEvalAt.getTime() &&
          prevEvalAt.getTime() - baseNow.getTime() < 5_000
            ? new Date(prevEvalAt.getTime() + 1)
            : baseNow;

        return this.evaluateLockedCheck(access, model, scopeOwner, row, evaluatedAt, client, options);
      }),
    );
  }

  /**
   * Deterministically evaluates all enabled (or specified) Data Health checks in the active scope
   * with ZERO LLM calls and returns an aggregate summary.
   */
  async evaluateAll(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    options?: EvaluateDataHealthOptions,
  ): Promise<DataHealthBatchEvaluationSummary> {
    this.assertLive(model);
    const input = evaluateDataHealthChecksSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const checkIds = await this.db.withOwner(access.actorOwner, async () => {
      const clauses = ['owner=$1', 'ontology=$2'];
      const values: unknown[] = [scopeOwner, model.document.id];
      if (input.checkIds) {
        values.push(input.checkIds);
        clauses.push(`id=ANY($${values.length}::uuid[])`);
      }
      if (input.kind) {
        values.push(input.kind);
        clauses.push(`kind=$${values.length}`);
      }
      if (!input.includeDisabled && !input.checkIds) {
        clauses.push('enabled = true');
      }
      const res = await this.db.query<{ id: string; kind: string; target: unknown }>(
        `SELECT id, kind, target FROM ${this.db.schema}.data_health_checks
         WHERE ${clauses.join(' AND ')}
         ORDER BY created_at ASC, id ASC`,
        values,
      );
      if (input.checkIds) {
        return res.rows.map(r => r.id);
      }
      const cache = new Map<string, boolean>();
      const allowed: string[] = [];
      for (const row of res.rows) {
        if (await this.canAccessCheckTarget(access, model, scopeOwner, row.kind, row.target, cache)) {
          allowed.push(row.id);
        }
      }
      return allowed;
    });

    const results: DataHealthEvaluationRecord[] = [];
    for (const checkId of checkIds) {
      results.push(await this.evaluateCheck(access, model, { checkId }, options));
    }

    const counts: Record<DataHealthStatus, number> = {
      healthy: 0,
      warning: 0,
      critical: 0,
      error: 0,
    };
    let alertsEmitted = 0;
    let alertsSuppressed = 0;
    let worstCode: 0 | 1 | 2 | 3 = 0;
    for (const r of results) {
      counts[r.status]++;
      if (r.statusCode > worstCode) worstCode = r.statusCode;
      if (r.alert.action === 'emitted') alertsEmitted++;
      if (r.alert.action === 'suppressed') alertsSuppressed++;
    }
    const overallStatus: DataHealthStatus =
      worstCode === 3 ? 'error' : worstCode === 2 ? 'critical' : worstCode === 1 ? 'warning' : 'healthy';

    return {
      ontology: model.document.id,
      overallStatus,
      counts,
      evaluatedCount: results.length,
      alertsEmitted,
      alertsSuppressed,
      results,
    };
  }

  /** Lists historical Data Health evaluations (newest first). */
  async listEvaluations(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
  ): Promise<DataHealthEvaluationRecord[]> {
    this.assertLive(model);
    const input = listDataHealthEvaluationsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const clauses = ['e.owner=$1', 'e.ontology=$2'];
    const values: unknown[] = [scopeOwner, model.document.id];
    if (input.checkId) {
      values.push(input.checkId);
      clauses.push(`e.check_id=$${values.length}`);
    }
    if (input.status) {
      values.push(input.status);
      clauses.push(`e.status=$${values.length}`);
    }

    return this.db.withOwner(access.actorOwner, async () => {
      const cache = new Map<string, boolean>();
      const out: DataHealthEvaluationRecord[] = [];
      for await (const row of this.evaluationRows(clauses, values, input.limit)) {
        const checkId = String(row.check_id);
        const ontology = String(row.ontology);
        const kind = row.resolved_check_kind as DataHealthKind;
        const targetSnap = asRecord(row.check_target);
        const effectiveTarget = Object.keys(targetSnap).length > 0 ? targetSnap : row.live_check_target;
        if (!(await this.canAccessCheckTarget(access, model, scopeOwner, kind, effectiveTarget, cache))) {
          continue;
        }
        const storedRefs = asRecord(row.time_series_refs);
        const timeSeriesRefs =
          Object.keys(storedRefs).length > 0
            ? (storedRefs as Record<string, TimeSeriesRef>)
            : dataHealthTimeSeriesRefs(ontology, checkId, kind);
        const timeSeriesSeriesId =
          row.timeseries_series_id == null
            ? dataHealthSeriesId(ontology, checkId, 'status_code')
            : String(row.timeseries_series_id);
        const alertAction = row.alert_action as 'none' | 'emitted' | 'suppressed';
        const egressTarget =
          row.alert_egress_target != null
            ? String(row.alert_egress_target)
            : row.joined_alert_egress_target != null
              ? String(row.joined_alert_egress_target)
              : null;
        out.push({
          id: String(row.id),
          owner: String(row.owner),
          ontology,
          checkId,
          checkName: String(row.resolved_check_name ?? ''),
          kind,
          targetType: row.target_type == null ? null : String(row.target_type),
          targetId: row.target_id == null ? null : String(row.target_id),
          targetSnapshot: targetSnap,
          configSnapshot: asRecord(row.check_config),
          status: row.status as DataHealthStatus,
          previousStatus: (row.previous_status as DataHealthStatus | null) ?? null,
          statusCode: Number(row.status_code) as 0 | 1 | 2 | 3,
          reasonCode: row.reason_code as DataHealthReasonCode,
          measuredValue: num(row.measured_value),
          threshold: num(row.threshold),
          unit: row.unit == null ? null : String(row.unit),
          message: String(row.message),
          details: asRecord(row.details),
          recovered: Boolean(row.recovered),
          alert: {
            action: alertAction,
            dedupKey: row.dedup_key == null ? null : String(row.dedup_key),
            alertId: row.alert_id == null ? null : String(row.alert_id),
            notificationId: row.notification_id == null ? null : String(row.notification_id),
            deliveryId: row.alert_delivery_id == null ? null : String(row.alert_delivery_id),
            deliveryState: (row.alert_delivery_state as DataHealthDeliveryState | null) ?? null,
            egressTarget,
            suppressedCount: Number(row.alert_suppressed_count ?? 0),
            cooldownUntil: iso(row.alert_cooldown_until),
          },
          timeSeriesWritten: Number(row.time_series_written ?? 0),
          timeSeriesSeriesId,
          timeSeriesRefs,
          evaluatedBy: String(row.evaluated_by),
          evaluatedAt: iso(row.evaluated_at)!,
        });
        if (out.length >= input.limit) break;
      }
      return out;
    });
  }

  // Page before the joins. Advance on the last candidate even if the whole batch was hidden.
  // Keep the PostgreSQL timestamp as text so a JS Date cannot truncate the microseconds.
  private async *evaluationRows(clauses: string[], values: unknown[], limit: number) {
    let position: [string, string, string | null] | undefined;
    for (;;) {
      const batch = position ? Math.max(100, limit) : limit;
      // There is no unique constraint on alerts.evaluation_id. Revisit the boundary evaluation
      // for any remaining alerts and read one extra candidate in case none remain.
      const after = position
        ? `AND (e.evaluated_at, e.id) <= ($${values.length + 1}::timestamptz, $${values.length + 2}::uuid)`
        : '';
      const remaining = position ? `WHERE e.id <> $${values.length + 2} OR a.id < $${values.length + 3}::uuid` : '';
      const { rows } = await this.db.query<Record<string, unknown> & { page_time: string; id: string; alert_id: string | null }>(
        `SELECT e.*, e.evaluated_at::text AS page_time,
                coalesce(nullif(e.check_name, ''), c.name, '') AS resolved_check_name,
                coalesce(e.check_kind, c.kind, 'freshness') AS resolved_check_kind,
                c.target AS live_check_target,
                a.id AS alert_id, a.delivery_id AS alert_delivery_id,
                a.delivery_state AS alert_delivery_state, a.egress_target AS joined_alert_egress_target
         FROM (
           SELECT * FROM ${this.db.schema}.data_health_evaluations e
           WHERE ${clauses.join(' AND ')} ${after}
           ORDER BY e.evaluated_at DESC, e.id DESC LIMIT ${position ? batch + 1 : batch}
         ) e
         LEFT JOIN ${this.db.schema}.data_health_checks c ON c.id = e.check_id
         LEFT JOIN ${this.db.schema}.data_health_alerts a ON a.evaluation_id = e.id
           AND a.owner = e.owner AND a.ontology = e.ontology
         ${remaining}
         ORDER BY e.evaluated_at DESC, e.id DESC, a.id DESC LIMIT ${batch}`,
        position ? [...values, ...position] : values,
      );
      yield* rows;
      if (rows.length < batch) return;
      const last = rows.at(-1)!;
      position = [last.page_time, last.id, last.alert_id];
    }
  }

  /** Reads emitted Data Health metrics back from Foundry's native `time_series_points` store. */
  async readMetrics(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
  ): Promise<DataHealthMetricsReadResult> {
    this.assertLive(model);
    const input = readDataHealthMetricsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    return this.db.withOwner(access.actorOwner, async () => {
      const checkRow = (
        await this.db.query<{ id: string; kind: string; target: unknown }>(
          `SELECT id, kind, target FROM ${this.db.schema}.data_health_checks WHERE owner=$1 AND ontology=$2 AND id=$3`,
          [scopeOwner, model.document.id, input.checkId],
        )
      ).rows[0];
      if (!checkRow) throw new NotFound('Data health check not found');
      await this.authorizeCheckTarget(access, model, scopeOwner, checkRow.kind, checkRow.target);

      const sync = DATA_HEALTH_TIME_SERIES_SYNC;
      const seriesId = dataHealthSeriesId(model.document.id, input.checkId, input.metric);
      const timeSeriesRef: TimeSeriesRef = {
        sync,
        seriesId,
        valueKind: 'numeric',
        unit: metricUnit(input.metric),
      };
      const projections = await this.projectionLineage(model);

      let sql: string;
      let values: unknown[];
      if (projections.length === 1) {
        const clauses = ['owner=$1', 'projection=$2', 'sync=$3', 'series_id=$4'];
        values = [scopeOwner, projections[0]!, sync, seriesId];
        if (input.from) {
          values.push(input.from);
          clauses.push(`ts>=$${values.length}::timestamptz`);
        }
        if (input.to) {
          values.push(input.to);
          clauses.push(`ts<$${values.length}::timestamptz`);
        }
        values.push(input.limit);
        sql = `SELECT ts, value_num, value_str, observed_at
          FROM ${this.db.schema}.time_series_points
          WHERE ${clauses.join(' AND ')}
          ORDER BY ts ASC LIMIT $${values.length}`;
      } else {
        const rangeClauses: string[] = [];
        values = [scopeOwner, projections, sync, seriesId];
        if (input.from) {
          values.push(input.from);
          rangeClauses.push(`t.ts>=$${values.length}::timestamptz`);
        }
        if (input.to) {
          values.push(input.to);
          rangeClauses.push(`t.ts<$${values.length}::timestamptz`);
        }
        values.push(input.limit);
        const extraWhere = rangeClauses.length ? `WHERE ${rangeClauses.join(' AND ')}` : '';
        sql = `SELECT ts, value_num, value_str, observed_at FROM (
            SELECT DISTINCT ON (t.ts) t.ts, t.value_num, t.value_str, t.observed_at
            FROM unnest($2::text[]) WITH ORDINALITY AS p(proj, ord)
            JOIN ${this.db.schema}.time_series_points t
              ON t.owner=$1 AND t.projection=p.proj AND t.sync=$3 AND t.series_id=$4
            ${extraWhere}
            ORDER BY t.ts ASC, p.ord ASC
          ) merged
          ORDER BY ts ASC LIMIT $${values.length}`;
      }

      const { rows } = await this.db.query<{
        ts: Date;
        value_num: number | null;
        value_str: string | null;
        observed_at: Date;
      }>(sql, values);

      const points: TimeSeriesPoint[] = rows.map(r => ({
        ts: iso(r.ts) ?? String(r.ts),
        ...(r.value_num !== null ? { value: Number(r.value_num) } : {}),
        ...(r.value_str !== null ? { valueStr: r.value_str } : {}),
        observedAt: iso(r.observed_at) ?? String(r.observed_at),
      }));

      if (input.window) {
        const buckets = computeMetricWindows(
          points,
          input.window,
          input.interpolation,
          input.from ? Date.parse(input.from) : undefined,
          input.to ? Date.parse(input.to) : undefined,
        );
        return {
          checkId: input.checkId,
          metric: input.metric,
          sync,
          seriesId,
          timeSeriesRef,
          engine: 'postgres',
          buckets,
        };
      }
      return {
        checkId: input.checkId,
        metric: input.metric,
        sync,
        seriesId,
        timeSeriesRef,
        engine: 'postgres',
        points,
      };
    });
  }

  /** Lists deterministic Data Health alerts (newest first). */
  async listAlerts(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
  ): Promise<DataHealthAlertRecord[]> {
    this.assertLive(model);
    const input = listDataHealthAlertsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const clauses = ['a.owner=$1', 'a.ontology=$2'];
    const values: unknown[] = [scopeOwner, model.document.id];
    if (input.checkId) {
      values.push(input.checkId);
      clauses.push(`a.check_id=$${values.length}`);
    }
    if (input.status) {
      values.push(input.status);
      clauses.push(`a.status=$${values.length}`);
    }
    if (input.deliveryState) {
      values.push(input.deliveryState);
      clauses.push(`a.delivery_state=$${values.length}`);
    }
    if (input.egressTarget) {
      values.push(input.egressTarget);
      clauses.push(`a.egress_target=$${values.length}`);
    }
    if (input.activeOnly) {
      clauses.push('a.recovered_at IS NULL');
    }
    return this.visibleAlerts(access, model, clauses, values, input.limit, 'DESC');
  }

  /**
   * RLS-scoped startup / periodic backlog sweep for persisted undelivered external alerts
   * (`pending` by default, or `['pending', 'delivery_unknown']` / `['rejected']` for reconciliation).
   *
   * PostgreSQL `NOTIFY` is non-durable; alerts persisted while ZERO listener is connected
   * remain directly queryable via this FIFO sweep on consumer startup/restart without
   * requiring a second `NOTIFY` broadcast.
   *
   * Closed alerts whose parent check was deleted (`check_id IS NULL AND delivery_state IN
   * ('rejected', 'delivered')`) and local in-app-only alerts (`egress_target IS NULL`) are
   * excluded in SQL BEFORE `LIMIT` so historical closed rows can never starve active alerts
   * (historical audit rows remain fully readable via `listAlerts`).
   */
  async sweepPendingAlerts(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
  ): Promise<DataHealthAlertRecord[]> {
    this.assertLive(model);
    const input = sweepPendingDataHealthAlertsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const clauses = [
      'a.owner=$1',
      'a.ontology=$2',
      'a.delivery_state = ANY($3::text[])',
      'a.egress_target IS NOT NULL',
      "NOT (a.check_id IS NULL AND a.delivery_state IN ('rejected', 'delivered'))",
    ];
    const values: unknown[] = [scopeOwner, model.document.id, input.states];
    if (input.egressTarget) {
      values.push(input.egressTarget);
      clauses.push(`a.egress_target=$${values.length}`);
    }
    if (input.checkId) {
      values.push(input.checkId);
      clauses.push(`a.check_id=$${values.length}`);
    }
    if (input.activeOnly) {
      clauses.push('a.recovered_at IS NULL');
    }
    return this.visibleAlerts(access, model, clauses, values, input.limit, 'ASC');
  }

  private async visibleAlerts(
    access: Access,
    model: PublishedOntology,
    clauses: string[],
    values: unknown[],
    limit: number,
    direction: 'ASC' | 'DESC',
  ): Promise<DataHealthAlertRecord[]> {
    return this.db.withOwner(access.actorOwner, async () => {
      const cache = new Map<string, boolean>();
      const out: DataHealthAlertRecord[] = [];
      // Alert sequences are per check. ID breaks ties across checks in history and FIFO order.
      const order = `a.emitted_at ${direction}, a.alert_sequence ${direction}, a.id ${direction}`;
      const operator = direction === 'ASC' ? '>' : '<';
      let position: [string, string, string] | undefined;
      for (;;) {
        const batch = position ? Math.max(100, limit) : limit;
        const after = position
          ? `AND (a.emitted_at, a.alert_sequence, a.id) ${operator}
               ($${values.length + 1}::timestamptz, $${values.length + 2}::bigint, $${values.length + 3}::uuid)`
          : '';
        const { rows } = await this.db.query<Record<string, unknown> & { page_time: string; alert_sequence: string; id: string }>(
          `SELECT a.*, a.emitted_at::text AS page_time, coalesce(c.name, a.check_name, '') AS check_name,
                  coalesce(c.kind, e.check_kind) AS resolved_check_kind,
                  coalesce(c.target, e.check_target) AS resolved_check_target
           FROM (
             SELECT * FROM ${this.db.schema}.data_health_alerts a
             WHERE ${clauses.join(' AND ')} ${after}
             ORDER BY ${order} LIMIT ${batch}
           ) a
           LEFT JOIN ${this.db.schema}.data_health_checks c ON c.id = a.check_id
           LEFT JOIN ${this.db.schema}.data_health_evaluations e ON e.id = a.evaluation_id
           ORDER BY ${order}`,
          position ? [...values, ...position] : values,
        );
        for (const row of rows) {
          if (row.resolved_check_kind != null && !(await this.canAccessCheckTarget(
            access, model, access.principal.owner, String(row.resolved_check_kind), row.resolved_check_target, cache,
          ))) continue;
          out.push(mapAlertRow(row));
          if (out.length === limit) return out;
        }
        if (rows.length < batch) return out;
        const last = rows.at(-1)!;
        position = [last.page_time, last.alert_sequence, last.id];
      }
    });
  }

  /**
   * Lists immutable external delivery attempts recorded for an alert in monotonic sequence order.
   */
  async listAlertDeliveryAttempts(
    access: Access,
    model: PublishedOntology,
    raw: { alertId: string; limit?: number },
  ): Promise<DataHealthDeliveryAttemptRecord[]> {
    this.assertLive(model);
    const alertId = z.uuid().parse(raw.alertId);
    const limit = z.number().int().min(1).max(200).default(100).parse(raw.limit);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    return this.db.withOwner(access.actorOwner, async () => {
      const alertMeta = (
        await this.db.query<{ resolved_check_kind: string | null; resolved_check_target: unknown }>(
          `SELECT coalesce(c.kind, e.check_kind) AS resolved_check_kind,
                  coalesce(c.target, e.check_target) AS resolved_check_target
           FROM ${this.db.schema}.data_health_alerts a
           LEFT JOIN ${this.db.schema}.data_health_checks c ON c.id = a.check_id
           LEFT JOIN ${this.db.schema}.data_health_evaluations e ON e.id = a.evaluation_id
           WHERE a.owner=$1 AND a.ontology=$2 AND a.id=$3`,
          [scopeOwner, model.document.id, alertId],
        )
      ).rows[0];
      if (alertMeta?.resolved_check_kind) {
        await this.authorizeCheckTarget(
          access,
          model,
          scopeOwner,
          alertMeta.resolved_check_kind,
          alertMeta.resolved_check_target,
        );
      }
      const res = await this.db.query<Record<string, unknown>>(
        `SELECT *
         FROM ${this.db.schema}.data_health_delivery_attempts
         WHERE owner=$1 AND ontology=$2 AND alert_id=$3
         ORDER BY attempt_sequence ASC
         LIMIT $4`,
        [scopeOwner, model.document.id, alertId, limit],
      );
      return res.rows.map(mapDeliveryAttemptRow);
    });
  }

  /**
   * Records an external egress delivery attempt outcome for a Data Health alert (reserved for F3).
   *
   * Security, Idempotency & Proof Invariants:
   * - Gated strictly to callers holding the dedicated trusted delivery authority scope
   *   `data_health:delivery:write` (ordinary business operators receive 403 `PermissionDenied`).
   * - Requires bound non-empty `deliveryId` (strictly matched against the alert's immutable
   *   `delivery_id`, returning 409 `delivery_id_mismatch` on mismatch) and non-empty `attemptId`.
   * - Persists every distinct `(owner, alert_id, delivery_id, attempt_id)` into the immutable
   *   `data_health_delivery_attempts` ledger:
   *   - Identical canonical replay (`payload_fingerprint` match) returns `200` with `replayed: true`,
   *     current authoritative alert state, ZERO increment to `delivery_attempt_count`, and ZERO
   *     overwrite of `data_health_alerts` (even after newer attempts or `delivered` finalization).
   *   - Contradictory payload/outcome for an already-recorded `attemptId` fails closed with
   *     `409 delivery_attempt_conflict`.
   *   - Brand-new attempts against an already-`delivered` alert fail closed with
   *     `409 alert_already_delivered`.
   *   - Brand-new attempts against a deleted check's closed alert (`check_id IS NULL`) fail closed
   *     with `409 check_deleted_alert_closed`, preventing orphaned `delivery_unknown` rows.
   *   - Monotonic unresolved protection: while an alert is `delivery_unknown`, a brand-new `rejected`
   *     attempt is appended to the ledger without downgrading `delivery_state` from `delivery_unknown`
   *     to `rejected`, keeping `delete_data_health_check` blocked with `409` until resolved.
   * - Receipts are strictly bound per attempt (`delivery_receipt_id` is set directly from the new
   *   attempt's receipt without `COALESCE` inheritance from prior attempts).
   * - Finalizing as `delivered` requires explicit 2xx `httpStatus`, non-empty provider receipt
   *   (`receiptId` or `providerMessageId`), and for structured business-code sinks (e.g. `feishu:*`)
   *   explicit numeric `businessCode === 0`; missing/invalid proof fails closed with `422
   *   INVALID_DELIVERY_PROOF`, leaving `delivery_state` and the attempt ledger untouched.
   */
  async recordAlertDeliveryOutcome(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options?: EvaluateDataHealthOptions,
  ): Promise<DataHealthDeliveryRecordResult> {
    this.assertLive(model);
    requireScope(access.principal, DATA_HEALTH_DELIVERY_WRITE_SCOPE);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    return this.persistAlertDeliveryOutcome(access, model, raw, options);
  }

  // Public callers must pass the checks above. The worker must also be able to
  // close a claimed alert when revocation itself prevents delivery.
  private async persistAlertDeliveryOutcome(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options?: EvaluateDataHealthOptions,
  ): Promise<DataHealthDeliveryRecordResult> {
    const scopeOwner = access.principal.owner;
    const parsed = recordAlertDeliveryServiceSchema.safeParse(raw);
    if (!parsed.success) {
      const detail = parsed.error.issues.map(i => `${i.path.join('.') || 'input'}: ${i.message}`).join('; ');
      throw new DataHealthDeliveryProofError(`Invalid external delivery outcome payload: ${detail}`);
    }
    const input = parsed.data;
    const deliveryId = input.deliveryId?.trim() ?? '';
    if (!deliveryId) {
      throw new DataHealthDeliveryProofError(
        'Recording external delivery outcome requires a non-empty bound deliveryId',
      );
    }
    const attemptId = input.attemptId?.trim() ?? '';
    if (!attemptId) {
      throw new DataHealthDeliveryProofError(
        'Recording external delivery outcome requires a non-empty attemptId',
      );
    }

    const attemptedAt = options?.now ? new Date(options.now.getTime()) : this.clock();
    const attemptedAtIso = attemptedAt.toISOString();
    const payloadInput = {
      outcome: input.outcome,
      httpStatus: input.httpStatus,
      businessCode: input.businessCode,
      receiptId: input.receiptId,
      providerMessageId: input.providerMessageId,
      receiptConfirmed: input.receiptConfirmed,
      error: input.error,
    };
    const payloadFingerprint = computeDeliveryAttemptFingerprint(payloadInput);

    return this.db.withOwner(access.actorOwner, () =>
      this.db.transaction(async client => {
        const existing = (
          await this.db.query<Record<string, unknown>>(
            `SELECT a.*, coalesce(c.name, a.check_name, '') AS check_name
             FROM ${this.db.schema}.data_health_alerts a
             LEFT JOIN ${this.db.schema}.data_health_checks c ON c.id = a.check_id
             WHERE a.owner=$1 AND a.ontology=$2 AND a.id=$3
             FOR UPDATE OF a`,
            [scopeOwner, model.document.id, input.alertId],
            client,
          )
        ).rows[0];
        if (!existing) throw new NotFound('Data health alert not found');
        if (existing.egress_target == null) {
          throw new DataHealthDeliveryConflictError(
            'local_inbox_alert_only',
            'Cannot record external delivery outcome for a local-inbox-only alert',
          );
        }
        if (String(existing.delivery_id) !== deliveryId) {
          throw new DataHealthDeliveryConflictError(
            'delivery_id_mismatch',
            `Delivery ID mismatch for alert ${input.alertId}: provided "${deliveryId}" does not match persisted delivery_id`,
          );
        }

        // 1. Check immutable per-(owner, alert_id, delivery_id, attempt_id) attempt ledger first!
        const existingAttempt = (
          await this.db.query<Record<string, unknown>>(
            `SELECT *
             FROM ${this.db.schema}.data_health_delivery_attempts
             WHERE owner=$1 AND alert_id=$2 AND delivery_id=$3 AND attempt_id=$4`,
            [scopeOwner, input.alertId, deliveryId, attemptId],
            client,
          )
        ).rows[0];
        if (existingAttempt) {
          if (String(existingAttempt.payload_fingerprint) !== payloadFingerprint) {
            throw new DataHealthDeliveryConflictError(
              'delivery_attempt_conflict',
              `Delivery attempt "${attemptId}" for delivery "${deliveryId}" was already recorded with a different payload/outcome`,
            );
          }
          // Exact idempotent replay: ZERO attempt_count increment, ZERO overwrite of authoritative alert state!
          return {
            ...mapAlertRow(existing),
            replayed: true,
            attempt: mapDeliveryAttemptRow(existingAttempt),
          };
        }

        // 2. Brand-new attempt boundary guards:
        if (existing.delivery_state === 'delivered') {
          throw new DataHealthDeliveryConflictError(
            'alert_already_delivered',
            'Data health alert delivery is already finalized as delivered',
          );
        }
        if (existing.check_id == null) {
          throw new DataHealthDeliveryConflictError(
            'check_deleted_alert_closed',
            `Cannot record new delivery attempt "${attemptId}" for alert ${input.alertId}: parent data health check was deleted and alert is closed`,
          );
        }

        // Verify fenced delivery claim token on linked F3 process_notifications row before persisting.
        const existingNotificationId = existing.notification_id == null ? null : String(existing.notification_id);
        if (options?.expectedDeliveryClaimToken && existingNotificationId) {
          const pnLock = (
            await this.db.query<{ delivery_state: string; delivery_claim_token: string | null }>(
              `SELECT delivery_state, delivery_claim_token
                 FROM ${this.db.schema}.process_notifications
                WHERE id = $1 AND owner = $2 AND ontology = $3
                FOR UPDATE`,
              [existingNotificationId, scopeOwner, model.document.id],
              client,
            )
          ).rows[0];
          if (pnLock) {
            if (pnLock.delivery_state === 'delivered') {
              throw new DataHealthDeliveryConflictError(
                'alert_already_delivered',
                'Data health alert delivery is already finalized as delivered',
              );
            }
            if (pnLock.delivery_claim_token !== options.expectedDeliveryClaimToken) {
              throw new Conflict('Data health delivery claim lease was lost before completion');
            }
          }
        }

        const egressTarget = String(existing.egress_target);
        const classification = classifyExternalDeliveryOutcome(payloadInput, egressTarget);

        // 3. Insert immutable attempt row with strictly monotonic attempt_sequence!
        const seqStats = (
          await this.db.query<{ cnt: number; max_seq: number }>(
            `SELECT count(*)::int AS cnt, coalesce(max(attempt_sequence), 0)::int AS max_seq
             FROM ${this.db.schema}.data_health_delivery_attempts
             WHERE owner=$1 AND alert_id=$2`,
            [scopeOwner, input.alertId],
            client,
          )
        ).rows[0] ?? { cnt: 0, max_seq: 0 };
        const nextSequence = Number(seqStats.max_seq) + 1;
        const nextAttemptCount = Number(seqStats.cnt) + 1;

        const insertedAttempt = (
          await this.db.query<Record<string, unknown>>(
            `INSERT INTO ${this.db.schema}.data_health_delivery_attempts (
               id, owner, ontology, alert_id, delivery_id, attempt_id, attempt_sequence,
               outcome, resulting_delivery_state, http_status, business_code, receipt_id,
               error_code, payload_fingerprint, recorded_at
             )
             VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15::timestamptz)
             RETURNING *`,
            [
              randomUUID(),
              scopeOwner,
              model.document.id,
              input.alertId,
              deliveryId,
              attemptId,
              nextSequence,
              input.outcome,
              classification.deliveryState,
              input.httpStatus ?? null,
              classification.businessCode,
              classification.receiptId,
              classification.errorCode,
              payloadFingerprint,
              attemptedAtIso,
            ],
            client,
          )
        ).rows[0]!;

        // 4. Authoritative alert update:
        // - Monotonic unresolved protection: NEVER downgrade `delivery_unknown` to `rejected` on a new attempt!
        // - Per-attempt receipt binding: set `delivery_receipt_id` directly to THIS attempt's receipt (NO COALESCE)!
        // - `delivery_attempt_count` strictly equals COUNT(*) of distinct recorded attempts!
        const nextAlertDeliveryState: DataHealthDeliveryState =
          existing.delivery_state === 'delivery_unknown' && classification.deliveryState === 'rejected'
            ? 'delivery_unknown'
            : classification.deliveryState;

        const updated = (
          await this.db.query<Record<string, unknown>>(
            `UPDATE ${this.db.schema}.data_health_alerts
             SET delivery_state = $4,
                 delivery_attempt_count = $5,
                 last_delivery_attempt_id = $6,
                 delivery_receipt_id = $7,
                 delivery_http_status = $8,
                 delivery_business_code = $9,
                 delivery_error = $10,
                 last_delivery_attempt_at = $11::timestamptz,
                 delivered_at = CASE WHEN $4 = 'delivered' THEN $11::timestamptz ELSE NULL END
             WHERE owner=$1 AND ontology=$2 AND id=$3
             RETURNING *`,
            [
              scopeOwner,
              model.document.id,
              input.alertId,
              nextAlertDeliveryState,
              nextAttemptCount,
              attemptId,
              classification.receiptId,
              input.httpStatus ?? null,
              classification.businessCode,
              classification.reason,
              attemptedAtIso,
            ],
            client,
          )
        ).rows[0]!;
        await this.syncAlertDispatch(
          {
            alertId: input.alertId,
            checkId: updated.check_id == null ? null : String(updated.check_id),
            owner: scopeOwner,
            actorOwner: access.actorOwner,
            ontology: model.document.id,
            deliveryState: nextAlertDeliveryState,
            emittedAt: iso(updated.emitted_at) ?? attemptedAtIso,
          },
          client,
        );
        // Keep linked F3 process_notifications row and dispatch index consistent with direct adapter outcomes.
        const linkedNotificationId = updated.notification_id == null ? null : String(updated.notification_id);
        if (linkedNotificationId) {
          const pnDeliveryState: NotificationDeliveryState = nextAlertDeliveryState;
          const fencedClaim = options?.expectedDeliveryClaimToken;
          const pnParams: unknown[] = [
            linkedNotificationId,
            scopeOwner,
            model.document.id,
            pnDeliveryState,
            nextAttemptCount,
            input.httpStatus ?? null,
            classification.businessCode,
            classification.reason,
            classification.receiptId,
            attemptedAtIso,
          ];
          if (fencedClaim) pnParams.push(fencedClaim);
          const pnUpdated = (
            await this.db.query<{ available_at: Date; state: string; tenant_id: string | null; actor_owner: string | null }>(
              `UPDATE ${this.db.schema}.process_notifications
               SET delivery_state = $4,
                   attempt_count = GREATEST(attempt_count, $5),
                   last_http_status = $6,
                   last_business_code = $7,
                   last_error = $8,
                   delivery_receipt_id = COALESCE($9, delivery_receipt_id),
                   external_delivered_at = CASE WHEN $4 = 'delivered' THEN $10::timestamptz ELSE external_delivered_at END,
                   delivery_claim_token = NULL,
                   delivery_claim_expires_at = NULL
               WHERE id = $1 AND owner = $2 AND ontology = $3
                 AND egress_target IS NOT NULL
                 AND delivery_state <> 'delivered'${fencedClaim ? ' AND delivery_claim_token = $11' : ''}
               RETURNING available_at, state, tenant_id, actor_owner`,
              pnParams,
              client,
            )
          ).rows[0];
          if (pnUpdated) {
            await syncProcessNotificationDispatchTx(this.db, client, {
              notificationId: linkedNotificationId,
              owner: scopeOwner,
              actorOwner: pnUpdated.actor_owner ?? access.actorOwner,
              tenantId: pnUpdated.tenant_id ?? model.document.id,
              ontology: model.document.id,
              availableAt: pnUpdated.available_at,
              inboxState: pnUpdated.state,
              deliveryState: pnDeliveryState,
            });
          }
        }
        this.db.recordTouchedScope(client, scopeOwner);
        return {
          ...mapAlertRow({ ...updated, check_name: existing.check_name }),
          replayed: false,
          attempt: mapDeliveryAttemptRow(insertedAttempt),
        };
      }),
    );
  }

  /**
   * Worker tick: delegates to `DataHealthScheduler` for PG-leased (`FOR UPDATE SKIP LOCKED` +
   * `clock_timestamp()` + `eval_lease_token` fencing) check discovery and evaluation.
   */
  async tickOne(
    metadata: Metadata,
    options?: DataHealthSchedulerTickOptions,
  ): Promise<DataHealthTickResult | undefined> {
    const scheduler = new DataHealthScheduler(this.db, {
      engine: this,
      ...(this.hasCustomClock ? { now: this.clock } : {}),
    });
    return scheduler.tickOne(metadata, options);
  }

  /**
   * Worker backlog sweep: claims pending / `delivery_unknown` external Data Health alerts across
   * tenants (via non-RLS dispatch index under `ENFORCE_OWNER_RLS=true`, or directly when owner
   * isolation is disabled), reads each alert strictly inside its owner's RLS session, delivers via
   * `deliverer`, and records the cryptographically-bound attempt via `recordAlertDeliveryOutcome`.
   */
  async sweepPendingAlertsForWorker(
    metadata: Metadata,
    deliverer: DataHealthAlertDeliverer,
    options?: {
      limit?: number;
      states?: ('pending' | 'delivery_unknown')[];
      signal?: AbortSignal;
      claimLeaseMs?: number;
    },
  ): Promise<DataHealthAlertSweepResult> {
    const s = this.db.schema;
    const limit = Math.min(200, Math.max(1, Math.floor(options?.limit ?? 20)));
    const states: ('pending' | 'delivery_unknown')[] = options?.states?.length
      ? options.states
      : ['pending', 'delivery_unknown'];
    const claimLeaseMs = options?.claimLeaseMs !== undefined
      ? Math.min(300_000, Math.max(500, Math.floor(options.claimLeaseMs)))
      : 30_000;
    const now = this.clock();
    const nowIso = now.toISOString();
    const leaseUntilIso = new Date(now.getTime() + claimLeaseMs).toISOString();
    const claimToken = randomUUID();

    interface ClaimedAlert {
      alertId: string;
      owner: string;
      actorOwner: string;
      ontology: string;
      fromDispatch: boolean;
    }

    const useDispatch = await this.hasDispatchTable('data_health_alert_dispatch');
    let claimed: ClaimedAlert[] = [];

    if (useDispatch) {
      claimed = await this.db.transaction(async client => {
        const { rows } = this.hasCustomClock
          ? await this.db.query<{
              alert_id: string;
              owner: string;
              actor_owner: string;
              ontology: string;
            }>(
              `WITH candidates AS (
                 SELECT alert_id
                 FROM ${s}.data_health_alert_dispatch
                 WHERE delivery_state = ANY($1::text[])
                   AND (lease_until IS NULL OR lease_until <= $2::timestamptz)
                 ORDER BY emitted_at ASC, alert_id ASC
                 LIMIT $3
                 FOR UPDATE SKIP LOCKED
               )
               UPDATE ${s}.data_health_alert_dispatch d
               SET claim_token = $4,
                   lease_until = $5::timestamptz,
                   updated_at = $2::timestamptz
               FROM candidates
               WHERE d.alert_id = candidates.alert_id
               RETURNING d.alert_id, d.owner, d.actor_owner, d.ontology`,
              [states, nowIso, limit, claimToken, leaseUntilIso],
              client,
            )
          : await this.db.query<{
              alert_id: string;
              owner: string;
              actor_owner: string;
              ontology: string;
            }>(
              `WITH candidates AS (
                 SELECT alert_id
                 FROM ${s}.data_health_alert_dispatch
                 WHERE delivery_state = ANY($1::text[])
                   AND (lease_until IS NULL OR lease_until <= clock_timestamp())
                 ORDER BY emitted_at ASC, alert_id ASC
                 LIMIT $2
                 FOR UPDATE SKIP LOCKED
               )
               UPDATE ${s}.data_health_alert_dispatch d
               SET claim_token = $3,
                   lease_until = clock_timestamp() + ($4 * interval '1 millisecond'),
                   updated_at = clock_timestamp()
               FROM candidates
               WHERE d.alert_id = candidates.alert_id
               RETURNING d.alert_id, d.owner, d.actor_owner, d.ontology`,
              [states, limit, claimToken, claimLeaseMs],
              client,
            );
        return rows.map(row => ({
          alertId: String(row.alert_id),
          owner: String(row.owner),
          actorOwner: String(row.actor_owner),
          ontology: String(row.ontology),
          fromDispatch: true,
        }));
      });
    }

    if (!claimed.length && !this.db.ownerIsolation) {
      const { rows } = await this.db.query<{
        id: string;
        owner: string;
        actor_owner: string;
        ontology: string;
      }>(
        `SELECT a.id, a.owner, coalesce(c.created_by, a.owner) AS actor_owner, a.ontology
         FROM ${s}.data_health_alerts a
         LEFT JOIN ${s}.data_health_checks c ON c.id = a.check_id
         WHERE a.delivery_state = ANY($1::text[])
           AND a.egress_target IS NOT NULL
           AND a.check_id IS NOT NULL
         ORDER BY a.emitted_at ASC, a.alert_sequence ASC, a.id ASC
         LIMIT $2`,
        [states, limit],
      );
      claimed = rows.map(row => ({
        alertId: String(row.id),
        owner: String(row.owner),
        actorOwner: String(row.actor_owner),
        ontology: String(row.ontology),
        fromDispatch: false,
      }));
    }

    const result: DataHealthAlertSweepResult = {
      swept: 0,
      delivered: 0,
      unknown: 0,
      rejected: 0,
      errors: 0,
    };

    const releaseClaim = async (item: ClaimedAlert, remove: boolean): Promise<void> => {
      if (!item.fromDispatch) return;
      if (remove) {
        await this.db.query(
          `DELETE FROM ${s}.data_health_alert_dispatch WHERE alert_id = $1 AND claim_token = $2`,
          [item.alertId, claimToken],
        ).catch(() => {});
      } else {
        await this.db.query(
          `UPDATE ${s}.data_health_alert_dispatch
           SET claim_token = NULL, lease_until = NULL, updated_at = now()
           WHERE alert_id = $1 AND claim_token = $2`,
          [item.alertId, claimToken],
        ).catch(() => {});
      }
    };

    for (const item of claimed) {
      if (options?.signal?.aborted) {
        await releaseClaim(item, false);
        continue;
      }
      try {
        const model = await metadata.active(item.ontology);
        const alertRow = await this.db.withOwner(item.actorOwner, async () => {
          const { rows } = await this.db.query<Record<string, unknown>>(
            `SELECT a.*, coalesce(c.name, a.check_name, '') AS check_name
             FROM ${s}.data_health_alerts a
             LEFT JOIN ${s}.data_health_checks c ON c.id = a.check_id
             WHERE a.owner=$1 AND a.ontology=$2 AND a.id=$3`,
            [item.owner, item.ontology, item.alertId],
          );
          return rows[0];
        });
        if (!alertRow || alertRow.egress_target == null || alertRow.check_id == null) {
          await releaseClaim(item, true);
          continue;
        }
        const access = await this.loadScopedWorkerAccess(
          item.owner,
          item.actorOwner,
          ['ontology:read', 'ontology:write', 'data:read', 'data:write', DATA_HEALTH_DELIVERY_WRITE_SCOPE],
          item.ontology,
          alertRow.client_id == null ? undefined : String(alertRow.client_id),
        );
        const liveState = String(alertRow.delivery_state) as DataHealthDeliveryState;
        if (liveState === 'delivered' || liveState === 'rejected') {
          await releaseClaim(item, true);
          continue;
        }
        if (!states.includes(liveState)) {
          await releaseClaim(item, false);
          continue;
        }

        const alert = mapAlertRow(alertRow);

        // Acquire the EXACT SAME shared exclusive delivery claim on the linked
        // `process_notifications` row before invoking `deliverer.deliver` so legacy
        // `DataHealthAlertDeliverer` and F3 `NotificationEgressDispatcher` can NEVER
        // race to send the same alert twice even across independent worker replicas.
        let sharedClaimToken: string | null = null;
        if (alert.notificationId) {
          const pnClaimToken = randomUUID();
          const pnClaimStatus = await this.db.withOwner(access.actorOwner, () =>
            this.db.transaction(async tx => {
              const pnRow = (
                await this.db.query<{
                  id: string;
                  delivery_state: string;
                  delivery_claim_token: string | null;
                  claim_alive: boolean;
                }>(
                  `SELECT id,
                          delivery_state,
                          delivery_claim_token,
                          (delivery_claim_token IS NOT NULL AND delivery_claim_expires_at > clock_timestamp()) AS claim_alive
                     FROM ${s}.process_notifications
                    WHERE id = $1 AND owner = $2 AND ontology = $3
                    FOR UPDATE`,
                  [alert.notificationId, item.owner, item.ontology],
                  tx,
                )
              ).rows[0];
              if (!pnRow) return 'none' as const;
              if (pnRow.delivery_state === 'delivered') return 'already_delivered' as const;
              if (pnRow.claim_alive) return 'in_flight' as const;
              await this.db.query(
                `UPDATE ${s}.process_notifications
                    SET delivery_claim_token = $4,
                        delivery_claim_expires_at = clock_timestamp() + ($5 * interval '1 millisecond')
                  WHERE id = $1 AND owner = $2 AND ontology = $3`,
                [alert.notificationId, item.owner, item.ontology, pnClaimToken, claimLeaseMs],
                tx,
              );
              return 'claimed' as const;
            }),
          );
          if (pnClaimStatus === 'already_delivered') {
            await releaseClaim(item, true);
            continue;
          }
          if (pnClaimStatus === 'in_flight') {
            await releaseClaim(item, false);
            continue;
          }
          if (pnClaimStatus === 'claimed') {
            sharedClaimToken = pnClaimToken;
          }
        }

        // Renew active delivery leases periodically while slow legacy `deliverer.deliver` is in
        // flight so F3 `NotificationEgressDispatcher` or another worker cannot reclaim and send a
        // duplicate POST before this delivery completes.
        const heartbeatIntervalMs = Math.max(100, Math.floor(claimLeaseMs / 3));
        let renewingLease: Promise<void> | undefined;
        const leaseHeartbeat = setInterval(() => {
          if (renewingLease) return;
          renewingLease = (async () => {
            if (sharedClaimToken && alert.notificationId) {
              await this.db.withOwner(access.actorOwner, () =>
                this.db.query(
                  `UPDATE ${s}.process_notifications
                      SET delivery_claim_expires_at = clock_timestamp() + ($3 * interval '1 millisecond')
                    WHERE id = $1
                      AND delivery_claim_token = $2
                      AND delivery_claim_expires_at > clock_timestamp()
                      AND delivery_state <> 'delivered'`,
                  [alert.notificationId, sharedClaimToken, claimLeaseMs],
                ),
              );
            }
            if (item.fromDispatch) {
              await this.db.query(
                `UPDATE ${s}.data_health_alert_dispatch
                    SET lease_until = clock_timestamp() + ($3 * interval '1 millisecond'),
                        updated_at = clock_timestamp()
                  WHERE alert_id = $1
                    AND claim_token = $2
                    AND (lease_until IS NULL OR lease_until > clock_timestamp())`,
                [item.alertId, claimToken, claimLeaseMs],
              );
            }
          })()
            .catch(() => {})
            .finally(() => {
              renewingLease = undefined;
            });
        }, heartbeatIntervalMs);
        leaseHeartbeat.unref();

        let attempt: DataHealthAlertDeliveryAttemptResult;
        try {
          const allowed = await this.db.withOwner(access.actorOwner, () => this.db.transaction(async tx => {
            await access.refresh(tx);
            access.requireWriteScope(access.principal.owner);
            await this.authorizeAlertDelivery(access, model, alert.notificationId, tx);
          })).then(() => true, error => {
            if (error instanceof PermissionDenied || error instanceof NotFound) return false;
            throw error;
          });
          attempt = allowed ? await deliverer.deliver(alert, options?.signal) : {
            attemptId: randomUUID(), outcome: 'transport_rejected', errorCode: 'ALERT_ACCESS_DENIED',
          };
        } catch (deliverErr) {
          clearInterval(leaseHeartbeat);
          await renewingLease;
          if (sharedClaimToken && alert.notificationId) {
            await this.db
              .withOwner(access.actorOwner, () =>
                this.db.query(
                  `UPDATE ${s}.process_notifications
                      SET delivery_claim_token = NULL,
                          delivery_claim_expires_at = NULL
                    WHERE id = $1 AND delivery_claim_token = $2`,
                  [alert.notificationId, sharedClaimToken],
                ),
              )
              .catch(() => {});
          }
          throw deliverErr;
        } finally {
          clearInterval(leaseHeartbeat);
          await renewingLease;
        }
        const recorded = await this.persistAlertDeliveryOutcome(
          access,
          model,
          {
            alertId: alert.id,
            deliveryId: alert.deliveryId,
            attemptId: attempt.attemptId,
            outcome: attempt.outcome,
            ...(attempt.httpStatus !== undefined ? { httpStatus: attempt.httpStatus } : {}),
            ...(attempt.businessCode !== undefined ? { businessCode: attempt.businessCode } : {}),
            ...(attempt.receiptId !== undefined ? { receiptId: attempt.receiptId } : {}),
            ...(attempt.providerMessageId !== undefined ? { providerMessageId: attempt.providerMessageId } : {}),
            ...(attempt.errorCode !== undefined ? { error: attempt.errorCode } : {}),
          },
          {
            ...(attempt.recordedAt ? { now: new Date(attempt.recordedAt) } : {}),
            ...(sharedClaimToken ? { expectedDeliveryClaimToken: sharedClaimToken } : {}),
          },
        );
        result.swept++;
        if (recorded.deliveryState === 'delivered') result.delivered++;
        else if (recorded.deliveryState === 'delivery_unknown') result.unknown++;
        else if (recorded.deliveryState === 'rejected') result.rejected++;
      } catch (error) {
        if (
          error instanceof DataHealthDeliveryConflictError &&
          (error.reason === 'alert_already_delivered' || error.reason === 'check_deleted_alert_closed')
        ) {
          await releaseClaim(item, true);
          continue;
        }
        if (error instanceof Conflict && /delivery claim lease was lost/i.test(error.message)) {
          await releaseClaim(item, false);
          continue;
        }
        result.swept++;
        result.errors++;
        await releaseClaim(item, false);
      }
    }

    return result;
  }

  // --- Core Locked Evaluation + TimeSeries + Deterministic Alerting ---

  private async evaluateLockedCheck(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    checkRow: Record<string, unknown>,
    evaluatedAt: Date,
    client: Sql,
    options?: EvaluateDataHealthOptions,
  ): Promise<DataHealthEvaluationRecord> {
    const checkId = String(checkRow.id);
    const checkName = String(checkRow.name);
    const ontologyId = model.document.id;
    const rawKind = String(checkRow.kind);
    const egressTarget = checkRow.egress_target == null ? null : String(checkRow.egress_target);
    const previousStatus = (checkRow.last_status as DataHealthStatus | null) ?? null;
    const rawCooldown = Number(checkRow.cooldown_seconds);
    const cooldownSeconds = Number.isFinite(rawCooldown) && rawCooldown >= 0 ? Math.floor(rawCooldown) : 300;
    const revision = Math.max(1, Number(checkRow.revision ?? 1));

    // Enforce target datasource / object-type / classification ACLs BEFORE probe & persistence
    // so unauthorized callers fail closed with PermissionDenied without mutating check state or emitting alerts.
    await this.authorizeCheckTarget(access, model, scopeOwner, rawKind, checkRow.target, client);

    // Fail-closed probe inside a SAVEPOINT so any target error or corrupt config
    // still cleanly persists the `error` evaluation, TimeSeries `3`, and alert!
    let outcome: ProbeOutcome;
    await this.db.query('SAVEPOINT dh_probe', [], client);
    try {
      outcome = await this.runProbeFailClosed(access, model, scopeOwner, rawKind, checkRow.target, checkRow.config, evaluatedAt, client);
      await this.db.query('RELEASE SAVEPOINT dh_probe', [], client);
    } catch (error) {
      await this.db.query('ROLLBACK TO SAVEPOINT dh_probe', [], client);
      await this.db.query('RELEASE SAVEPOINT dh_probe', [], client);
      if (error instanceof PermissionDenied) throw error;
      const errMsg = error instanceof Error ? error.message : 'Unexpected evaluation error';
      outcome = {
        status: 'error',
        reasonCode: 'CHECK_EVALUATION_ERROR',
        measuredValue: null,
        threshold: null,
        unit: null,
        message: truncateMessage(`Check evaluation failed closed: ${errMsg}`),
        details: { error: errMsg.slice(0, 300) },
        extraMetrics: [],
      };
    }

    // A new build invalidates the previous skip receipt immediately. If this alone would
    // produce a warning, take a new scheduled sample shortly after commit. Never carry
    // the old verification forward or defer a manual check, critical alert or failure.
    if (options?.expectedLeaseToken && options.scheduledIntervalSeconds &&
        options.scheduledIntervalSeconds > FRESHNESS_RECHECK_SECONDS && previousStatus === 'healthy' &&
        outcome.status === 'warning' && outcome.reasonCode === 'STALE_DATA' &&
        outcome.details.runningBuildId && outcome.details.consecutiveFailures === 0 &&
        Number(outcome.details.runningSeconds) < FRESHNESS_RECHECK_SECONDS) {
      // The due window is anchored to the last sample, even across workers or successive builds.
      const { rows } = await this.db.query(
        `SELECT 1 FROM ${this.db.schema}.data_health_evaluations e
         JOIN ${this.db.schema}.pipeline_builds b ON b.owner=e.owner AND b.ontology=e.ontology
           AND b.id=$5 AND b.state='running' AND b.execution_lease_until > clock_timestamp()
         WHERE e.owner=$1 AND e.ontology=$2 AND e.check_id=$3 AND e.evaluated_at=$4
           AND e.status='healthy' AND e.details->>'receiptDigest' IS NOT NULL
           AND e.details->>'latestSucceededBuildId'=$6
           AND COALESCE($7::timestamptz, clock_timestamp()) < e.evaluated_at + ($8 * interval '1 second')
           AND e.measured_value + EXTRACT(EPOCH FROM (COALESCE($7::timestamptz, clock_timestamp()) - e.evaluated_at))
               + $9::int < $10::float8 LIMIT 1`,
        [scopeOwner, ontologyId, checkId, checkRow.last_evaluated_at,
          outcome.details.runningBuildId, outcome.details.latestSucceededBuildId, options.now ?? null,
          options.scheduledIntervalSeconds + FRESHNESS_RECHECK_SECONDS, FRESHNESS_RECHECK_SECONDS, outcome.threshold],
        client,
      );
      if (rows.length) throw new RetryScheduledFreshness();
    }

    const kindParsed = dataHealthKindSchema.safeParse(rawKind);
    const kind: DataHealthKind = kindParsed.success ? kindParsed.data : 'freshness';
    const statusCode = DATA_HEALTH_STATUS_CODE[outcome.status];
    const evaluationId = randomUUID();
    const isUnhealthy = outcome.status !== 'healthy';
    const recovered =
      outcome.status === 'healthy' &&
      previousStatus !== null &&
      previousStatus !== 'healthy';

    // 1. Emit structured numeric metrics into Foundry's native TimeSeries store (`time_series_points`).
    const metricsToWrite: MetricPointToEmit[] = [
      {
        metric: 'status_code',
        value: statusCode,
        valueStr: `${outcome.status}:${outcome.reasonCode}`,
      },
      ...outcome.extraMetrics.filter(m => Number.isFinite(m.value)),
    ];
    const commitSeq = await latestCommit(this.db, scopeOwner, client);
    const tsIso = evaluatedAt.toISOString();
    const tsRows = metricsToWrite.map(m => ({
      series_id: dataHealthSeriesId(ontologyId, checkId, m.metric),
      ts: tsIso,
      value_num: m.value,
      value_str: m.valueStr ?? null,
      observed_at: tsIso,
    }));
    await this.db.query(
      `INSERT INTO ${this.db.schema}.time_series_points (
         owner, projection, sync, series_id, ts, value_num, value_str, observed_at, commit_seq
       )
       SELECT $1, $2, $3, r.series_id, r.ts, r.value_num, r.value_str, r.observed_at, $4::bigint
       FROM jsonb_to_recordset($5::jsonb) AS r(
         series_id text, ts timestamptz, value_num double precision, value_str text, observed_at timestamptz
       )
       ON CONFLICT (owner, projection, sync, series_id, ts) DO UPDATE SET
         value_num = excluded.value_num,
         value_str = excluded.value_str,
         observed_at = excluded.observed_at,
         recorded_at = clock_timestamp(),
         commit_seq = excluded.commit_seq`,
      [scopeOwner, model.projection, DATA_HEALTH_TIME_SERIES_SYNC, commitSeq, JSON.stringify(tsRows)],
      client,
    );

    // 2. Deterministic Zero-LLM Alerting & Cooldown State Machine.
    let alertAction: 'none' | 'emitted' | 'suppressed' = 'none';
    let dedupKey: string | null = null;
    let alertId: string | null = null;
    let notificationId: string | null = null;
    let deliveryId: string | null = null;
    let alertDeliveryState: DataHealthDeliveryState | null = null;
    let nextAlertSequence = Number(checkRow.alert_sequence ?? 0);
    let nextSuppressedCount = Number(checkRow.suppressed_count ?? 0);
    let nextAlertedStatus: 'warning' | 'critical' | 'error' | null =
      (checkRow.last_alerted_status as 'warning' | 'critical' | 'error' | null) ?? null;
    let nextAlertedDedupKey: string | null =
      checkRow.last_alerted_dedup_key == null ? null : String(checkRow.last_alerted_dedup_key);
    let nextAlertedAt: Date | null = parseTimestamp(checkRow.last_alerted_at);
    let nextCooldownUntil: Date | null = parseTimestamp(checkRow.cooldown_until);
    let nextRecoveredAt: Date | null = parseTimestamp(checkRow.last_recovered_at);

    if (!isUnhealthy) {
      if (recovered) {
        nextRecoveredAt = evaluatedAt;
      }
      // Clean recovery / healthy state: reset active alert & cooldown so any subsequent outage alerts promptly!
      nextAlertedStatus = null;
      nextAlertedDedupKey = null;
      nextCooldownUntil = null;
      nextSuppressedCount = 0;
    } else {
      const unhealthyStatus = outcome.status as 'warning' | 'critical' | 'error';
      // Route-scoped dedup key: switching between local `in_app` and external egress targets
      // (or between distinct external routes) produces a distinct key so the new route emits
      // immediately into its own pending sweep queue instead of being suppressed by the old route.
      dedupKey = dataHealthDedupKey(ontologyId, checkId, unhealthyStatus, egressTarget);
      const insideCooldown =
        nextAlertedDedupKey === dedupKey &&
        nextCooldownUntil !== null &&
        evaluatedAt.getTime() < nextCooldownUntil.getTime();

      if (insideCooldown) {
        alertAction = 'suppressed';
        nextSuppressedCount = nextSuppressedCount + 1;
      } else {
        alertAction = 'emitted';
        nextAlertSequence = nextAlertSequence + 1;
        nextSuppressedCount = 0;
        nextAlertedStatus = unhealthyStatus;
        nextAlertedDedupKey = dedupKey;
        nextAlertedAt = evaluatedAt;
        nextCooldownUntil = new Date(evaluatedAt.getTime() + cooldownSeconds * 1000);
        alertId = randomUUID();
        notificationId = randomUUID();
        deliveryId = dataHealthDeliveryId(scopeOwner, ontologyId, checkId, dedupKey, nextAlertSequence);
        // `delivered` is recorded immediately ONLY for local in-app inbox persistence when no
        // external egress target is configured. When an external egress target (F3) is configured,
        // delivery MUST start in `pending` and transition only via verified egress outcomes.
        alertDeliveryState = egressTarget === null ? 'delivered' : 'pending';
      }
    }

    // 3. Persist immutable evaluation row with evaluation-time check/target/config/TimeSeries & alert snapshot!
    const targetSnapshot = asRecord(checkRow.target);
    const configSnapshot = asRecord(checkRow.config);
    const { targetType, targetId } = extractTargetIdentity(targetSnapshot, ontologyId);
    const evalTimeSeriesSeriesId = dataHealthSeriesId(ontologyId, checkId, 'status_code');
    const evalTimeSeriesRefs = dataHealthTimeSeriesRefs(ontologyId, checkId, kind);
    const evalAlertEgressTarget = alertAction === 'none' ? null : egressTarget;
    const evalAlertCooldownUntil = nextCooldownUntil ? nextCooldownUntil.toISOString() : null;

    await this.db.query(
      `INSERT INTO ${this.db.schema}.data_health_evaluations (
         id, owner, ontology, check_id, check_name, check_kind, target_type, target_id,
         check_target, check_config,
         status, previous_status, status_code, reason_code,
         measured_value, threshold, unit, message, details, recovered,
         alert_action, dedup_key, notification_id, alert_egress_target, alert_suppressed_count, alert_cooldown_until,
         time_series_written, timeseries_series_id, time_series_refs, evaluated_by, evaluated_at
       )
       VALUES (
         $1,$2,$3,$4,$5,$6,$7,$8,
         $9::jsonb,$10::jsonb,
         $11,$12,$13,$14,
         $15,$16,$17,$18,$19::jsonb,$20,
         $21,$22,$23,$24,$25,$26::timestamptz,
         $27,$28,$29::jsonb,$30,$31::timestamptz
       )`,
      [
        evaluationId,
        scopeOwner,
        ontologyId,
        checkId,
        checkName,
        kind,
        targetType,
        targetId,
        JSON.stringify(targetSnapshot),
        JSON.stringify(configSnapshot),
        outcome.status,
        previousStatus,
        statusCode,
        outcome.reasonCode,
        outcome.measuredValue,
        outcome.threshold,
        outcome.unit,
        outcome.message,
        JSON.stringify(outcome.details),
        recovered,
        alertAction,
        dedupKey,
        notificationId,
        evalAlertEgressTarget,
        nextSuppressedCount,
        evalAlertCooldownUntil,
        metricsToWrite.length,
        evalTimeSeriesSeriesId,
        JSON.stringify(evalTimeSeriesRefs),
        access.actorOwner,
        tsIso,
      ],
      client,
    );

    // 4. Emit or update deterministic native notification & alert ledger.
    if (
      alertAction === 'emitted' &&
      alertId &&
      notificationId &&
      deliveryId &&
      alertDeliveryState &&
      dedupKey &&
      nextCooldownUntil
    ) {
      const unhealthyStatus = outcome.status as 'warning' | 'critical' | 'error';
      const notifMessage = truncateMessage(
        `[${dedupKey}] ${outcome.reasonCode}: ${checkName} is ${unhealthyStatus} — ${outcome.message}`,
      );
      const triggerPayload = {
        ruleId: checkId,
        revision,
        sequence: String(nextAlertSequence),
        process: {
          type: 'DataHealthCheck',
          from: previousStatus,
          to: unhealthyStatus,
        },
      };
      const objectRef = { type: 'DataHealthCheck', id: checkId };
      const requestId = `${dedupKey}#${nextAlertSequence}`;

      // NOTE: `process_notifications.state = 'delivered'` represents LOCAL IN-APP INBOX
      // persistence ONLY (so the owner's Workbench inbox can list/acknowledge the notification
      // without Machinery's `ProcessNotifications.deliverOne()` dropping non-process rows).
      // External egress status is tracked natively via F3 (`delivery_state = 'pending'` when
      // `egressTarget` is configured, `'local_only'` for local-inbox-only alerts) AND mirrored
      // on `data_health_alerts.delivery_state` so `NotificationEgressDispatcher` delivers
      // Data Health alerts with ZERO LLM calls and full F3 receipt/SSRF/cap guarantees.
      const notifActorOwner = String(checkRow.created_by ?? access.actorOwner);
      const enqueueToF3 = egressTarget !== null && this.externalEgressOwner === 'f3';
      const pnDeliveryState: NotificationDeliveryState = enqueueToF3 ? 'pending' : 'local_only';
      const inferredEgressType = enqueueToF3
        ? (egressTarget.toLowerCase().startsWith('feishu') ? 'feishu_webhook' : 'webhook')
        : null;
      const pnCollapseSeconds = cooldownSeconds > 0 ? cooldownSeconds : null;
      const pnCollapseUntilIso = cooldownSeconds > 0 ? nextCooldownUntil.toISOString() : null;

      await this.db.query(
        `INSERT INTO ${this.db.schema}.process_notifications (
           id, owner, actor_owner, tenant_id, ontology, rule_id, request_id,
           object_ref, trigger, scopes, message,
           state, available_at, delivered_at,
           dedup_key, collapse_window_seconds, collapse_window_until,
           occurrence_count, first_seen_at, last_seen_at,
           delivery_id, delivery_state, attempt_count,
           egress_target, egress_type, delivery_semantics, client_id, member_access
         )
         VALUES (
           $1,$2,$3,$4,$5,$6,$7,
           $8::jsonb,$9::jsonb,$10::jsonb,$11,
           'delivered',$12::timestamptz,$12::timestamptz,
           $13,$14,$15::timestamptz,
           1,$12::timestamptz,$12::timestamptz,
           $16,$17,0,
           $18,$19,$20,$21,$22
         )
         ON CONFLICT (owner, request_id) DO NOTHING`,
        [
          notificationId,
          scopeOwner,
          notifActorOwner,
          ontologyId,
          ontologyId,
          checkId,
          requestId,
          JSON.stringify(objectRef),
          JSON.stringify(triggerPayload),
          JSON.stringify(access.principal.scopes),
          notifMessage,
          tsIso,
          dedupKey,
          pnCollapseSeconds,
          pnCollapseUntilIso,
          deliveryId,
          pnDeliveryState,
          enqueueToF3 ? egressTarget : null,
          inferredEgressType,
          DATA_HEALTH_DELIVERY_SEMANTICS,
          access.principal.clientId ?? null,
          access.principal.memberAccess ?? null,
        ],
        client,
      );

      if (enqueueToF3) {
        await syncProcessNotificationDispatchTx(this.db, client, {
          notificationId,
          owner: scopeOwner,
          actorOwner: notifActorOwner,
          tenantId: ontologyId,
          ontology: ontologyId,
          availableAt: evaluatedAt,
          inboxState: 'delivered',
          deliveryState: 'pending',
        });
      }

      const initialAttemptCount = egressTarget === null ? 1 : 0;
      const initialLastAttemptAt = egressTarget === null ? tsIso : null;
      const initialDeliveredAt = egressTarget === null ? tsIso : null;

      await this.db.query(
        `INSERT INTO ${this.db.schema}.data_health_alerts (
           id, owner, ontology, check_id, check_name, evaluation_id, notification_id,
           delivery_id, egress_target, delivery_state, delivery_attempt_count,
           last_delivery_attempt_at, delivered_at,
           dedup_key, alert_sequence,
           status, previous_status, reason_code, measured_value, threshold, message,
           suppressed_count, cooldown_until, details, emitted_at, last_seen_at, client_id
         )
         VALUES (
           $1,$2,$3,$4,$5,$6,$7,
           $8,$9,$10,$11,
           $12::timestamptz,$13::timestamptz,
           $14,$15,
           $16,$17,$18,$19,$20,$21,
           0,$22::timestamptz,$23::jsonb,$24::timestamptz,$24::timestamptz,$25
         )`,
        [
          alertId,
          scopeOwner,
          ontologyId,
          checkId,
          checkName,
          evaluationId,
          notificationId,
          deliveryId,
          egressTarget,
          alertDeliveryState,
          initialAttemptCount,
          initialLastAttemptAt,
          initialDeliveredAt,
          dedupKey,
          nextAlertSequence,
          unhealthyStatus,
          previousStatus,
          outcome.reasonCode,
          outcome.measuredValue,
          outcome.threshold,
          notifMessage,
          nextCooldownUntil.toISOString(),
          JSON.stringify(outcome.details),
          tsIso,
          access.principal.clientId ?? null,
        ],
        client,
      );

      if (egressTarget !== null) {
        await this.syncAlertDispatch(
          {
            alertId,
            checkId,
            owner: scopeOwner,
            actorOwner: notifActorOwner,
            ontology: ontologyId,
            deliveryState: alertDeliveryState,
            emittedAt: tsIso,
          },
          client,
        );
      }

      // Broadcast opaque, sensitive-free wake signals ONLY (zero LLM involvement).
      // PostgreSQL NOTIFY bypasses table RLS; consumers MUST query alert details via
      // RLS-protected reads (or startup/periodic backlog sweeps when offline during NOTIFY).
      await this.db.query(
        `SELECT pg_notify($1, $2)`,
        [DATA_HEALTH_NOTIFY_CHANNEL, DATA_HEALTH_WAKE_PAYLOAD],
        client,
      );
      if (enqueueToF3) {
        await this.db.query(
          `SELECT pg_notify($1, $2)`,
          [PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL, PROCESS_NOTIFICATIONS_WAKE_PAYLOAD],
          client,
        );
      }
    } else if (alertAction === 'suppressed' && dedupKey) {
      await this.db.query(
        `UPDATE ${this.db.schema}.data_health_alerts
         SET suppressed_count = suppressed_count + 1,
             last_seen_at = $4::timestamptz
         WHERE owner=$1 AND ontology=$2 AND check_id=$3 AND alert_sequence=$5`,
        [scopeOwner, ontologyId, checkId, tsIso, nextAlertSequence],
        client,
      );
    } else if (recovered) {
      await this.db.query(
        `UPDATE ${this.db.schema}.data_health_alerts
         SET recovered_at = $4::timestamptz
         WHERE owner=$1 AND ontology=$2 AND check_id=$3 AND recovered_at IS NULL`,
        [scopeOwner, ontologyId, checkId, tsIso],
        client,
      );
    }

    // 5. Update live check status & cooldown state atomically with full millisecond precision.
    // When executed under a fenced `DataHealthScheduler` lease (`expectedLeaseToken`), atomically
    // advance `next_eval_at` & `last_scheduled_at` and clear the lease in the same fenced UPDATE.
    const scheduledInterval = options?.scheduledIntervalSeconds !== undefined
      ? Math.max(MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS, Math.min(MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS, Math.floor(options.scheduledIntervalSeconds)))
      : Math.max(MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS, Number(checkRow.eval_interval_seconds ?? DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS));
    const useExplicitScheduleClock = Boolean(options?.now || this.hasCustomClock);
    const nextEvalAtIso = options?.expectedLeaseToken && useExplicitScheduleClock
      ? new Date(evaluatedAt.getTime() + scheduledInterval * 1000).toISOString()
      : null;

    const checkUpdateRes = options?.expectedLeaseToken
      ? useExplicitScheduleClock
        ? await this.db.query(
            `UPDATE ${this.db.schema}.data_health_checks
             SET last_status = $4,
                 last_reason_code = $5,
                 last_measured_value = $6,
                 last_threshold = $7,
                 last_message = $8,
                 last_evaluated_at = $9::timestamptz,
                 last_alerted_status = $10,
                 last_alerted_dedup_key = $11,
                 last_alerted_at = $12::timestamptz,
                 cooldown_until = $13::timestamptz,
                 alert_sequence = $14,
                 suppressed_count = $15,
                 last_recovered_at = $16::timestamptz,
                 next_eval_at = $17::timestamptz,
                 last_scheduled_at = $9::timestamptz,
                 eval_lease_token = NULL,
                 eval_lease_expires_at = NULL,
                 updated_at = now()
             WHERE owner=$1 AND ontology=$2 AND id=$3 AND eval_lease_token = $18`,
            [
              scopeOwner,
              ontologyId,
              checkId,
              outcome.status,
              outcome.reasonCode,
              outcome.measuredValue,
              outcome.threshold,
              outcome.message,
              tsIso,
              nextAlertedStatus,
              nextAlertedDedupKey,
              nextAlertedAt ? nextAlertedAt.toISOString() : null,
              nextCooldownUntil ? nextCooldownUntil.toISOString() : null,
              nextAlertSequence,
              nextSuppressedCount,
              nextRecoveredAt ? nextRecoveredAt.toISOString() : null,
              nextEvalAtIso,
              options.expectedLeaseToken,
            ],
            client,
          )
        : await this.db.query(
            `UPDATE ${this.db.schema}.data_health_checks
             SET last_status = $4,
                 last_reason_code = $5,
                 last_measured_value = $6,
                 last_threshold = $7,
                 last_message = $8,
                 last_evaluated_at = $9::timestamptz,
                 last_alerted_status = $10,
                 last_alerted_dedup_key = $11,
                 last_alerted_at = $12::timestamptz,
                 cooldown_until = $13::timestamptz,
                 alert_sequence = $14,
                 suppressed_count = $15,
                 last_recovered_at = $16::timestamptz,
                 next_eval_at = clock_timestamp() + make_interval(secs => $17),
                 last_scheduled_at = clock_timestamp(),
                 eval_lease_token = NULL,
                 eval_lease_expires_at = NULL,
                 updated_at = clock_timestamp()
             WHERE owner=$1 AND ontology=$2 AND id=$3 AND eval_lease_token = $18`,
            [
              scopeOwner,
              ontologyId,
              checkId,
              outcome.status,
              outcome.reasonCode,
              outcome.measuredValue,
              outcome.threshold,
              outcome.message,
              tsIso,
              nextAlertedStatus,
              nextAlertedDedupKey,
              nextAlertedAt ? nextAlertedAt.toISOString() : null,
              nextCooldownUntil ? nextCooldownUntil.toISOString() : null,
              nextAlertSequence,
              nextSuppressedCount,
              nextRecoveredAt ? nextRecoveredAt.toISOString() : null,
              scheduledInterval,
              options.expectedLeaseToken,
            ],
            client,
          )
      : await this.db.query(
          `UPDATE ${this.db.schema}.data_health_checks
           SET last_status = $4,
               last_reason_code = $5,
               last_measured_value = $6,
               last_threshold = $7,
               last_message = $8,
               last_evaluated_at = $9::timestamptz,
               last_alerted_status = $10,
               last_alerted_dedup_key = $11,
               last_alerted_at = $12::timestamptz,
               cooldown_until = $13::timestamptz,
               alert_sequence = $14,
               suppressed_count = $15,
               last_recovered_at = $16::timestamptz,
               updated_at = now()
           WHERE owner=$1 AND ontology=$2 AND id=$3`,
          [
            scopeOwner,
            ontologyId,
            checkId,
            outcome.status,
            outcome.reasonCode,
            outcome.measuredValue,
            outcome.threshold,
            outcome.message,
            tsIso,
            nextAlertedStatus,
            nextAlertedDedupKey,
            nextAlertedAt ? nextAlertedAt.toISOString() : null,
            nextCooldownUntil ? nextCooldownUntil.toISOString() : null,
            nextAlertSequence,
            nextSuppressedCount,
            nextRecoveredAt ? nextRecoveredAt.toISOString() : null,
          ],
          client,
        );
    if (options?.expectedLeaseToken && !checkUpdateRes.rowCount) {
      throw new Conflict('Data health evaluation lease was lost before completion');
    }
    this.db.recordTouchedScope(client, scopeOwner);

    return {
      id: evaluationId,
      owner: scopeOwner,
      ontology: ontologyId,
      checkId,
      checkName,
      kind,
      targetType,
      targetId,
      targetSnapshot,
      configSnapshot,
      status: outcome.status,
      previousStatus,
      statusCode,
      reasonCode: outcome.reasonCode,
      measuredValue: outcome.measuredValue,
      threshold: outcome.threshold,
      unit: outcome.unit,
      message: outcome.message,
      details: outcome.details,
      recovered,
      alert: {
        action: alertAction,
        dedupKey,
        alertId,
        notificationId,
        deliveryId,
        deliveryState: alertDeliveryState,
        egressTarget: evalAlertEgressTarget,
        suppressedCount: nextSuppressedCount,
        cooldownUntil: evalAlertCooldownUntil,
      },
      timeSeriesWritten: metricsToWrite.length,
      timeSeriesSeriesId: evalTimeSeriesSeriesId,
      timeSeriesRefs: evalTimeSeriesRefs,
      evaluatedBy: access.actorOwner,
      evaluatedAt: tsIso,
    };
  }

  // --- Fail-Closed Probes ---

  private async runProbeFailClosed(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    rawKind: string,
    rawTarget: unknown,
    rawConfig: unknown,
    now: Date,
    client: Sql,
  ): Promise<ProbeOutcome> {
    if (rawKind === 'freshness') {
      const targetParsed = freshnessTargetSchema.safeParse(rawTarget);
      const configParsed = freshnessConfigSchema.safeParse(rawConfig);
      if (!targetParsed.success || !configParsed.success) {
        return this.configErrorOutcome('freshness', targetParsed.success ? null : targetParsed.error, configParsed.success ? null : configParsed.error);
      }
      return this.probeFreshness(access, model, scopeOwner, targetParsed.data, configParsed.data, now, client);
    }

    if (rawKind === 'quarantine_spike') {
      const targetParsed = quarantineTargetSchema.safeParse(rawTarget);
      const configParsed = quarantineConfigSchema.safeParse(rawConfig);
      if (!targetParsed.success || !configParsed.success) {
        return this.configErrorOutcome('quarantine_spike', targetParsed.success ? null : targetParsed.error, configParsed.success ? null : configParsed.error);
      }
      return this.probeQuarantine(access, model, scopeOwner, targetParsed.data, configParsed.data, now, client);
    }

    if (rawKind === 'consumer_lag') {
      const targetParsed = consumerLagTargetSchema.safeParse(rawTarget);
      const configParsed = consumerLagConfigSchema.safeParse(rawConfig);
      if (!targetParsed.success || !configParsed.success) {
        return this.configErrorOutcome('consumer_lag', targetParsed.success ? null : targetParsed.error, configParsed.success ? null : configParsed.error);
      }
      return this.probeConsumerLag(model, scopeOwner, targetParsed.data, configParsed.data, now, client);
    }

    if (rawKind === 'dataset_freshness') {
      const targetParsed = datasetTargetSchema.safeParse(rawTarget);
      const configParsed = datasetFreshnessConfigSchema.safeParse(rawConfig);
      if (!targetParsed.success || !configParsed.success) {
        return this.configErrorOutcome('dataset_freshness', targetParsed.success ? null : targetParsed.error, configParsed.success ? null : configParsed.error);
      }
      return this.probeDatasetFreshness(access, model, scopeOwner, targetParsed.data, configParsed.data, now, client);
    }

    if (rawKind === 'dataset_schema_drift') {
      const targetParsed = datasetTargetSchema.safeParse(rawTarget);
      const configParsed = datasetSchemaDriftConfigSchema.safeParse(rawConfig);
      if (!targetParsed.success || !configParsed.success) {
        return this.configErrorOutcome('dataset_schema_drift', targetParsed.success ? null : targetParsed.error, configParsed.success ? null : configParsed.error);
      }
      return this.probeDatasetSchemaDrift(access, model, scopeOwner, targetParsed.data, configParsed.data, client);
    }

    if (rawKind === 'dataset_row_count') {
      const targetParsed = datasetTargetSchema.safeParse(rawTarget);
      const configParsed = datasetRowCountConfigSchema.safeParse(rawConfig);
      if (!targetParsed.success || !configParsed.success) {
        return this.configErrorOutcome('dataset_row_count', targetParsed.success ? null : targetParsed.error, configParsed.success ? null : configParsed.error);
      }
      return this.probeDatasetRowCount(access, model, scopeOwner, targetParsed.data, configParsed.data, client);
    }

    return {
      status: 'error',
      reasonCode: 'CHECK_EVALUATION_ERROR',
      measuredValue: null,
      threshold: null,
      unit: null,
      message: `Unsupported data health check kind "${rawKind}"`,
      details: { kind: rawKind },
      extraMetrics: [],
    };
  }

  private configErrorOutcome(
    kind: string,
    targetErr: z.ZodError | null,
    configErr: z.ZodError | null,
  ): ProbeOutcome {
    const parts: string[] = [];
    if (targetErr) {
      parts.push(`target(${targetErr.issues.map(i => `${i.path.join('.') || 'root'}: ${i.message}`).join(', ')})`);
    }
    if (configErr) {
      parts.push(`config(${configErr.issues.map(i => `${i.path.join('.') || 'root'}: ${i.message}`).join(', ')})`);
    }
    return {
      status: 'error',
      reasonCode: 'CHECK_EVALUATION_ERROR',
      measuredValue: null,
      threshold: null,
      unit: null,
      message: truncateMessage(`Invalid or corrupt ${kind} check configuration: ${parts.join('; ')}`),
      details: { kind, invalidConfiguration: parts },
      extraMetrics: [],
    };
  }

  private async probeFreshness(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    target: FreshnessTarget,
    config: FreshnessConfig,
    now: Date,
    client: Sql,
  ): Promise<ProbeOutcome> {
    const s = this.db.schema;

    if (target.kind === 'pipeline') {
      const pipeline = (
        await this.db.query<{ id: string; name: string; version: string; target_datasource: string }>(
          `SELECT id, name, version, target_datasource
           FROM ${s}.pipeline_definitions
           WHERE owner=$1 AND ontology=$2 AND id=$3`,
          [scopeOwner, model.document.id, target.pipelineId],
          client,
        )
      ).rows[0];
      if (!pipeline) {
        return {
          status: 'error',
          reasonCode: 'CHECK_EVALUATION_ERROR',
          measuredValue: null,
          threshold: config.maxStalenessSeconds,
          unit: 'seconds',
          message: `Target pipeline ${target.pipelineId} not found or deleted`,
          details: { targetKind: 'pipeline', pipelineId: target.pipelineId, missingTarget: true },
          extraMetrics: [],
        };
      }

      // Independent bounded queries avoid any fixed history-window truncation bug (e.g., 200 failed
      // builds must NEVER hide a fresh succeeded build, hide an older stuck running build, or
      // under-count consecutive failures up to `maxConsecutiveFailures <= 1000`).
      const latestBuild =
        (
          await this.db.query<{
            id: string;
            state: 'running' | 'succeeded' | 'aborted' | 'failed';
            mode: string;
            started_at: Date;
            finished_at: Date | null;
          }>(
            `SELECT id, state, mode, started_at, finished_at
             FROM ${s}.pipeline_builds
             WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3 AND mode <> 'replay_quarantined'
             ORDER BY started_at DESC, id DESC
             LIMIT 1`,
            [scopeOwner, model.document.id, target.pipelineId],
            client,
          )
        ).rows[0] ?? null;

      const latestSucceeded = latestBuild
        ? (
            await this.db.query<{
              id: string;
              started_at: Date;
              finished_at: Date | null;
            }>(
              `SELECT id, started_at, finished_at
               FROM ${s}.pipeline_builds
               WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
                 AND mode <> 'replay_quarantined'
                 AND state = 'succeeded'
               ORDER BY coalesce(finished_at, started_at) DESC, started_at DESC, id DESC
               LIMIT 1`,
              [scopeOwner, model.document.id, target.pipelineId],
              client,
            )
          ).rows[0] ?? null
        : null;

      const oldestRunning = latestBuild
        ? (
            await this.db.query<{
              id: string;
              started_at: Date;
            }>(
              `SELECT id, started_at
               FROM ${s}.pipeline_builds
               WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
                 AND mode <> 'replay_quarantined'
                 AND state = 'running'
               ORDER BY started_at ASC, id ASC
               LIMIT 1`,
              [scopeOwner, model.document.id, target.pipelineId],
              client,
            )
          ).rows[0] ?? null
        : null;

      // Exact consecutive failed/aborted builds since `latestSucceeded`, compared natively in PG
      // at full microsecond precision using the succeeded build's anchor row (single-pass COUNT(*),
      // no cap distortion when real failure streaks exceed `maxConsecutiveFailures`).
      const consecutiveFailures = latestBuild
        ? Number(
            (
              await this.db.query<{ cnt: number }>(
                latestSucceeded
                  ? `WITH anchor AS (
                       SELECT coalesce(finished_at, started_at) AS success_at, started_at, id
                       FROM ${s}.pipeline_builds
                       WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3 AND id=$4
                     )
                     SELECT count(*)::int AS cnt
                     FROM ${s}.pipeline_builds b
                     CROSS JOIN anchor a
                     WHERE b.owner=$1 AND b.ontology=$2 AND b.pipeline_id=$3
                       AND b.mode <> 'replay_quarantined'
                       AND b.state IN ('failed', 'aborted')
                       AND (coalesce(b.finished_at, b.started_at), b.started_at, b.id)
                           > (a.success_at, a.started_at, a.id)`
                  : `SELECT count(*)::int AS cnt
                     FROM ${s}.pipeline_builds
                     WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
                       AND mode <> 'replay_quarantined'
                       AND state IN ('failed', 'aborted')`,
                latestSucceeded
                  ? [scopeOwner, model.document.id, target.pipelineId, latestSucceeded.id]
                  : [scopeOwner, model.document.id, target.pipelineId],
                client,
              )
            ).rows[0]?.cnt ?? 0,
          )
        : 0;

      const extraMetrics: MetricPointToEmit[] = [
        { metric: 'consecutive_failures', value: consecutiveFailures },
      ];

      let stalenessSeconds: number | null = null;
      let lastSuccessAtIso: string | null = null;
      let verification = null;
      if (latestSucceeded) {
        const lastSuccessAt = toDate(latestSucceeded.finished_at ?? latestSucceeded.started_at);
        lastSuccessAtIso = lastSuccessAt.toISOString();
        if (latestBuild?.id === latestSucceeded.id && !oldestRunning && consecutiveFailures === 0) {
          verification = await verifiedInputTimes(this.db, client, access, model, pipeline.id, latestSucceeded.id, lastSuccessAt, now);
        }
        const effectiveAt = verification ? Date.parse(verification.upstreamCollectedAt) : lastSuccessAt.getTime();
        stalenessSeconds = round3(Math.max(0, (now.getTime() - effectiveAt) / 1000));
        extraMetrics.push({ metric: 'staleness_seconds', value: stalenessSeconds });
      }

      const stuckTimeoutSeconds = config.stuckBuildTimeoutSeconds ?? config.maxStalenessSeconds;
      let runningSeconds: number | null = null;
      if (oldestRunning) {
        runningSeconds = round3(Math.max(0, (now.getTime() - toDate(oldestRunning.started_at).getTime()) / 1000));
        extraMetrics.push({ metric: 'running_build_seconds', value: runningSeconds });
      }

      const baseDetails: Record<string, unknown> = {
        targetKind: 'pipeline',
        pipelineId: pipeline.id,
        pipelineName: `${pipeline.name}@${pipeline.version}`,
        targetDatasource: pipeline.target_datasource,
        latestBuildId: latestBuild?.id ?? null,
        latestBuildState: latestBuild?.state ?? null,
        latestSucceededBuildId: latestSucceeded?.id ?? null,
        lastSuccessAt: lastSuccessAtIso,
        ...(verification ?? {}),
        stalenessSeconds,
        consecutiveFailures,
        runningBuildId: oldestRunning?.id ?? null,
        runningSeconds,
        maxStalenessSeconds: config.maxStalenessSeconds,
        warningStalenessSeconds: config.warningStalenessSeconds ?? null,
        stuckBuildTimeoutSeconds: stuckTimeoutSeconds,
        maxConsecutiveFailures: config.maxConsecutiveFailures,
        ...(config.alertOnSchedulePaused === true ? { alertOnSchedulePaused: true } : {}),
      };

      // 0. Opt-in paused sync schedule check -> SCHEDULE_PAUSED (critical).
      if (config.alertOnSchedulePaused === true) {
        const pausedSchedule = (
          await this.db.query<{
            id: string;
            enabled: boolean;
            last_error: string | null;
            consecutive_failures: number;
            updated_at: Date;
          }>(
            `SELECT id, enabled, last_error, consecutive_failures, updated_at
             FROM ${s}.pipeline_sync_schedules
             WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
             LIMIT 1`,
            [scopeOwner, model.document.id, target.pipelineId],
            client,
          )
        ).rows[0] ?? null;
        if (pausedSchedule && !pausedSchedule.enabled) {
          const scheduleLastError = pausedSchedule.last_error == null ? null : String(pausedSchedule.last_error);
          const failClosed = typeof scheduleLastError === 'string' && scheduleLastError.startsWith('FAIL_CLOSED(');
          const pausedDetails: Record<string, unknown> = {
            ...baseDetails,
            alertOnSchedulePaused: true,
            scheduleId: pausedSchedule.id,
            scheduleEnabled: false,
            scheduleLastError,
            scheduleConsecutiveFailures: Number(pausedSchedule.consecutive_failures ?? 0),
            scheduleUpdatedAt: iso(pausedSchedule.updated_at),
            failClosed,
          };
          const pausedMsg = scheduleLastError
            ? `Pipeline ${pipeline.name}@${pipeline.version} sync schedule is paused (${scheduleLastError})`
            : `Pipeline ${pipeline.name}@${pipeline.version} sync schedule is paused`;
          return {
            status: 'critical',
            reasonCode: 'SCHEDULE_PAUSED',
            measuredValue: stalenessSeconds,
            threshold: config.maxStalenessSeconds,
            unit: 'seconds',
            message: truncateMessage(pausedMsg),
            details: pausedDetails,
            extraMetrics,
          };
        }
      }

      // 1. Zero builds ever recorded -> NEVER_SYNCED (critical).
      if (!latestBuild) {
        return {
          status: 'critical',
          reasonCode: 'NEVER_SYNCED',
          measuredValue: null,
          threshold: config.maxStalenessSeconds,
          unit: 'seconds',
          message: `Pipeline ${pipeline.name}@${pipeline.version} has never executed a build`,
          details: baseDetails,
          extraMetrics,
        };
      }

      // 2. Stuck running build past timeout -> STUCK_BUILD (critical).
      if (oldestRunning && runningSeconds !== null && runningSeconds > stuckTimeoutSeconds) {
        return {
          status: 'critical',
          reasonCode: 'STUCK_BUILD',
          measuredValue: runningSeconds,
          threshold: stuckTimeoutSeconds,
          unit: 'seconds',
          message: `Pipeline ${pipeline.name}@${pipeline.version} build ${oldestRunning.id} stuck running for ${runningSeconds}s (limit ${stuckTimeoutSeconds}s)`,
          details: baseDetails,
          extraMetrics,
        };
      }

      // 3. Consecutive failures reached threshold -> LAST_BUILD_FAILED (critical).
      if (consecutiveFailures >= config.maxConsecutiveFailures) {
        return {
          status: 'critical',
          reasonCode: 'LAST_BUILD_FAILED',
          measuredValue: consecutiveFailures,
          threshold: config.maxConsecutiveFailures,
          unit: 'builds',
          message: `Pipeline ${pipeline.name}@${pipeline.version} has ${consecutiveFailures} consecutive failed/aborted build(s) (threshold ${config.maxConsecutiveFailures})`,
          details: baseDetails,
          extraMetrics,
        };
      }

      // 4. Never succeeded (e.g., failed < maxConsecutiveFailures or only initial running build) -> critical.
      if (!latestSucceeded || stalenessSeconds === null) {
        const failed = consecutiveFailures > 0;
        return {
          status: 'critical',
          reasonCode: failed ? 'LAST_BUILD_FAILED' : 'NEVER_SYNCED',
          measuredValue: failed ? consecutiveFailures : null,
          threshold: failed ? config.maxConsecutiveFailures : config.maxStalenessSeconds,
          unit: failed ? 'builds' : 'seconds',
          message: failed
            ? `Pipeline ${pipeline.name}@${pipeline.version} has failed builds and zero successful builds`
            : `Pipeline ${pipeline.name}@${pipeline.version} has no successful build yet`,
          details: baseDetails,
          extraMetrics,
        };
      }

      // 5. Critical staleness breach -> STALE_DATA (critical).
      if (stalenessSeconds > config.maxStalenessSeconds) {
        return {
          status: 'critical',
          reasonCode: 'STALE_DATA',
          measuredValue: stalenessSeconds,
          threshold: config.maxStalenessSeconds,
          unit: 'seconds',
          message: `Pipeline ${pipeline.name}@${pipeline.version} stale for ${stalenessSeconds}s (max ${config.maxStalenessSeconds}s)`,
          details: baseDetails,
          extraMetrics,
        };
      }

      // 6. Partial failure streak below critical threshold -> LAST_BUILD_FAILED (warning).
      if (consecutiveFailures > 0) {
        return {
          status: 'warning',
          reasonCode: 'LAST_BUILD_FAILED',
          measuredValue: consecutiveFailures,
          threshold: config.maxConsecutiveFailures,
          unit: 'builds',
          message: `Pipeline ${pipeline.name}@${pipeline.version} has ${consecutiveFailures} recent failed build(s) (critical at ${config.maxConsecutiveFailures})`,
          details: baseDetails,
          extraMetrics,
        };
      }

      // 7. Warning staleness breach -> STALE_DATA (warning).
      if (config.warningStalenessSeconds !== undefined && stalenessSeconds > config.warningStalenessSeconds) {
        return {
          status: 'warning',
          reasonCode: 'STALE_DATA',
          measuredValue: stalenessSeconds,
          threshold: config.warningStalenessSeconds,
          unit: 'seconds',
          message: `Pipeline ${pipeline.name}@${pipeline.version} staleness ${stalenessSeconds}s exceeded warning threshold ${config.warningStalenessSeconds}s`,
          details: baseDetails,
          extraMetrics,
        };
      }

      // 8. Healthy!
      return {
        status: 'healthy',
        reasonCode: 'OK',
        measuredValue: stalenessSeconds,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Pipeline ${pipeline.name}@${pipeline.version} fresh (${stalenessSeconds}s <= ${config.maxStalenessSeconds}s)`,
        details: baseDetails,
        extraMetrics,
      };
    }

    if (target.kind === 'data_connection') {
      const conn = (
        await this.db.query<{ id: string; name: string }>(
          `SELECT id, name FROM ${s}.data_connections WHERE owner=$1 AND ontology=$2 AND name=$3`,
          [scopeOwner, model.document.id, target.connectionName],
          client,
        )
      ).rows[0];
      if (!conn) {
        return {
          status: 'error',
          reasonCode: 'CHECK_EVALUATION_ERROR',
          measuredValue: null,
          threshold: config.maxStalenessSeconds,
          unit: 'seconds',
          message: `Target data connection "${target.connectionName}" not found`,
          details: { targetKind: 'data_connection', connectionName: target.connectionName, missingTarget: true },
          extraMetrics: [],
        };
      }
      const snap = (
        await this.db.query<{ id: string; observed_at: Date; created_at: Date }>(
          `SELECT id, observed_at, created_at
           FROM ${s}.input_snapshots
           WHERE owner=$1 AND ontology=$2 AND connection_id=$3
           ORDER BY observed_at DESC, created_at DESC
           LIMIT 1`,
          [scopeOwner, model.document.id, conn.id],
          client,
        )
      ).rows[0];
      if (!snap) {
        return {
          status: 'critical',
          reasonCode: 'NEVER_SYNCED',
          measuredValue: null,
          threshold: config.maxStalenessSeconds,
          unit: 'seconds',
          message: `Data connection "${conn.name}" has never captured an input snapshot`,
          details: { targetKind: 'data_connection', connectionId: conn.id, connectionName: conn.name },
          extraMetrics: [],
        };
      }
      const latestAt = toDate(snap.observed_at ?? snap.created_at);
      const stalenessSeconds = round3(Math.max(0, (now.getTime() - latestAt.getTime()) / 1000));
      const extraMetrics: MetricPointToEmit[] = [{ metric: 'staleness_seconds', value: stalenessSeconds }];
      const details = {
        targetKind: 'data_connection',
        connectionId: conn.id,
        connectionName: conn.name,
        latestSnapshotId: snap.id,
        lastObservedAt: latestAt.toISOString(),
        stalenessSeconds,
        maxStalenessSeconds: config.maxStalenessSeconds,
        warningStalenessSeconds: config.warningStalenessSeconds ?? null,
      };
      if (stalenessSeconds > config.maxStalenessSeconds) {
        return {
          status: 'critical',
          reasonCode: 'STALE_DATA',
          measuredValue: stalenessSeconds,
          threshold: config.maxStalenessSeconds,
          unit: 'seconds',
          message: `Data connection "${conn.name}" stale for ${stalenessSeconds}s (max ${config.maxStalenessSeconds}s)`,
          details,
          extraMetrics,
        };
      }
      if (config.warningStalenessSeconds !== undefined && stalenessSeconds > config.warningStalenessSeconds) {
        return {
          status: 'warning',
          reasonCode: 'STALE_DATA',
          measuredValue: stalenessSeconds,
          threshold: config.warningStalenessSeconds,
          unit: 'seconds',
          message: `Data connection "${conn.name}" staleness ${stalenessSeconds}s exceeded warning threshold ${config.warningStalenessSeconds}s`,
          details,
          extraMetrics,
        };
      }
      return {
        status: 'healthy',
        reasonCode: 'OK',
        measuredValue: stalenessSeconds,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Data connection "${conn.name}" fresh (${stalenessSeconds}s <= ${config.maxStalenessSeconds}s)`,
        details,
        extraMetrics,
      };
    }

    // target.kind === 'object_type'
    if (!model.objects.has(target.objectType)) {
      return {
        status: 'error',
        reasonCode: 'CHECK_EVALUATION_ERROR',
        measuredValue: null,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Target object type "${target.objectType}" does not exist in active ontology "${model.document.id}"`,
        details: { targetKind: 'object_type', objectType: target.objectType, missingTarget: true },
        extraMetrics: [],
      };
    }
    access.readMetadata(model, target.objectType);
    const projections = await this.projectionLineage(model, client);
    const edit = (
      await this.db.query<{ latest_at: Date | null }>(
        `SELECT max(coalesce(observed_at, happened_at)) AS latest_at
         FROM ${s}.edit_history
         WHERE owner=$1 AND projection = ANY($2::text[]) AND type=$3`,
        [scopeOwner, projections, target.objectType],
        client,
      )
    ).rows[0];
    if (!edit?.latest_at) {
      return {
        status: 'critical',
        reasonCode: 'NEVER_SYNCED',
        measuredValue: null,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Object type "${target.objectType}" has no recorded updates`,
        details: { targetKind: 'object_type', objectType: target.objectType },
        extraMetrics: [],
      };
    }
    const latestUpdatedAt = toDate(edit.latest_at);
    const stalenessSeconds = round3(Math.max(0, (now.getTime() - latestUpdatedAt.getTime()) / 1000));
    const extraMetrics: MetricPointToEmit[] = [{ metric: 'staleness_seconds', value: stalenessSeconds }];
    const details = {
      targetKind: 'object_type',
      objectType: target.objectType,
      lastUpdatedAt: latestUpdatedAt.toISOString(),
      stalenessSeconds,
      maxStalenessSeconds: config.maxStalenessSeconds,
      warningStalenessSeconds: config.warningStalenessSeconds ?? null,
    };
    if (stalenessSeconds > config.maxStalenessSeconds) {
      return {
        status: 'critical',
        reasonCode: 'STALE_DATA',
        measuredValue: stalenessSeconds,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Object type "${target.objectType}" stale for ${stalenessSeconds}s (max ${config.maxStalenessSeconds}s)`,
        details,
        extraMetrics,
      };
    }
    if (config.warningStalenessSeconds !== undefined && stalenessSeconds > config.warningStalenessSeconds) {
      return {
        status: 'warning',
        reasonCode: 'STALE_DATA',
        measuredValue: stalenessSeconds,
        threshold: config.warningStalenessSeconds,
        unit: 'seconds',
        message: `Object type "${target.objectType}" staleness ${stalenessSeconds}s exceeded warning threshold ${config.warningStalenessSeconds}s`,
        details,
        extraMetrics,
      };
    }
    return {
      status: 'healthy',
      reasonCode: 'OK',
      measuredValue: stalenessSeconds,
      threshold: config.maxStalenessSeconds,
      unit: 'seconds',
      message: `Object type "${target.objectType}" fresh (${stalenessSeconds}s <= ${config.maxStalenessSeconds}s)`,
      details,
      extraMetrics,
    };
  }

  private async probeQuarantine(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    target: QuarantineTarget,
    config: QuarantineConfig,
    now: Date,
    client: Sql,
  ): Promise<ProbeOutcome> {
    const s = this.db.schema;
    const openOnly = config.openOnly ?? config.windowSeconds === undefined;
    const since = config.windowSeconds !== undefined
      ? new Date(now.getTime() - config.windowSeconds * 1000)
      : null;

    let count = 0;
    let scopeLabel = `ontology ${model.document.id}`;

    if (target.kind === 'pipeline') {
      const pipeline = (
        await this.db.query<{ id: string; name: string; version: string }>(
          `SELECT id, name, version FROM ${s}.pipeline_definitions WHERE owner=$1 AND ontology=$2 AND id=$3`,
          [scopeOwner, model.document.id, target.pipelineId],
          client,
        )
      ).rows[0];
      if (!pipeline) {
        return {
          status: 'error',
          reasonCode: 'CHECK_EVALUATION_ERROR',
          measuredValue: null,
          threshold: config.criticalThreshold,
          unit: 'rows',
          message: `Target pipeline ${target.pipelineId} not found or deleted`,
          details: { targetKind: 'pipeline', pipelineId: target.pipelineId, missingTarget: true },
          extraMetrics: [],
        };
      }
      scopeLabel = `pipeline ${pipeline.name}@${pipeline.version}`;
      const clauses = ['q.owner=$1', 'q.ontology=$2', 'b.pipeline_id=$3'];
      const values: unknown[] = [scopeOwner, model.document.id, target.pipelineId];
      if (openOnly) clauses.push(`q.state = 'open'`);
      if (since) {
        values.push(since.toISOString());
        clauses.push(`q.created_at >= $${values.length}::timestamptz`);
      }
      const row = (
        await this.db.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt
           FROM ${s}.quarantined_rows q
           JOIN ${s}.pipeline_builds b ON b.id = q.build_id AND b.owner = q.owner AND b.ontology = q.ontology
           WHERE ${clauses.join(' AND ')}`,
          values,
          client,
        )
      ).rows[0];
      count = Number(row?.cnt ?? 0);
    } else if (target.kind === 'datasource') {
      if (!model.sources.has(target.datasource)) {
        return {
          status: 'error',
          reasonCode: 'CHECK_EVALUATION_ERROR',
          measuredValue: null,
          threshold: config.criticalThreshold,
          unit: 'rows',
          message: `Target datasource "${target.datasource}" does not exist in active ontology "${model.document.id}"`,
          details: { targetKind: 'datasource', datasource: target.datasource, missingTarget: true },
          extraMetrics: [],
        };
      }
      authorizeDatasourceAccess(access, model, target.datasource, false);
      scopeLabel = `datasource ${target.datasource}`;
      const clauses = ['owner=$1', 'ontology=$2', 'datasource=$3'];
      const values: unknown[] = [scopeOwner, model.document.id, target.datasource];
      if (openOnly) clauses.push(`state = 'open'`);
      if (config.sourceKind) {
        values.push(config.sourceKind);
        clauses.push(`source_kind = $${values.length}`);
      }
      if (since) {
        values.push(since.toISOString());
        clauses.push(`created_at >= $${values.length}::timestamptz`);
      }
      const row = (
        await this.db.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${s}.quarantined_rows WHERE ${clauses.join(' AND ')}`,
          values,
          client,
        )
      ).rows[0];
      count = Number(row?.cnt ?? 0);
    } else if (target.kind === 'object_type') {
      if (!model.objects.has(target.objectType)) {
        return {
          status: 'error',
          reasonCode: 'CHECK_EVALUATION_ERROR',
          measuredValue: null,
          threshold: config.criticalThreshold,
          unit: 'rows',
          message: `Target object type "${target.objectType}" does not exist in active ontology "${model.document.id}"`,
          details: { targetKind: 'object_type', objectType: target.objectType, missingTarget: true },
          extraMetrics: [],
        };
      }
      access.readMetadata(model, target.objectType);
      scopeLabel = `object type ${target.objectType}`;
      const clauses = ['owner=$1', 'ontology=$2', 'object_type=$3'];
      const values: unknown[] = [scopeOwner, model.document.id, target.objectType];
      if (openOnly) clauses.push(`state = 'open'`);
      if (config.sourceKind) {
        values.push(config.sourceKind);
        clauses.push(`source_kind = $${values.length}`);
      }
      if (since) {
        values.push(since.toISOString());
        clauses.push(`created_at >= $${values.length}::timestamptz`);
      }
      const row = (
        await this.db.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${s}.quarantined_rows WHERE ${clauses.join(' AND ')}`,
          values,
          client,
        )
      ).rows[0];
      count = Number(row?.cnt ?? 0);
    } else {
      const clauses = ['owner=$1', 'ontology=$2'];
      const values: unknown[] = [scopeOwner, model.document.id];
      if (openOnly) clauses.push(`state = 'open'`);
      if (config.sourceKind) {
        values.push(config.sourceKind);
        clauses.push(`source_kind = $${values.length}`);
      }
      if (since) {
        values.push(since.toISOString());
        clauses.push(`created_at >= $${values.length}::timestamptz`);
      }
      const row = (
        await this.db.query<{ cnt: string }>(
          `SELECT count(*)::text AS cnt FROM ${s}.quarantined_rows WHERE ${clauses.join(' AND ')}`,
          values,
          client,
        )
      ).rows[0];
      count = Number(row?.cnt ?? 0);
    }

    const extraMetrics: MetricPointToEmit[] = [{ metric: 'quarantined_rows', value: count }];
    const details = {
      target,
      quarantinedRows: count,
      openOnly,
      windowSeconds: config.windowSeconds ?? null,
      warningThreshold: config.warningThreshold ?? null,
      criticalThreshold: config.criticalThreshold,
    };

    if (count > config.criticalThreshold) {
      return {
        status: 'critical',
        reasonCode: 'QUARANTINE_THRESHOLD_EXCEEDED',
        measuredValue: count,
        threshold: config.criticalThreshold,
        unit: 'rows',
        message: `Quarantined rows for ${scopeLabel} reached ${count} (critical threshold ${config.criticalThreshold})`,
        details,
        extraMetrics,
      };
    }
    if (config.warningThreshold !== undefined && count > config.warningThreshold) {
      return {
        status: 'warning',
        reasonCode: 'QUARANTINE_THRESHOLD_EXCEEDED',
        measuredValue: count,
        threshold: config.warningThreshold,
        unit: 'rows',
        message: `Quarantined rows for ${scopeLabel} reached ${count} (warning threshold ${config.warningThreshold})`,
        details,
        extraMetrics,
      };
    }
    return {
      status: 'healthy',
      reasonCode: 'OK',
      measuredValue: count,
      threshold: config.criticalThreshold,
      unit: 'rows',
      message: `Quarantined rows for ${scopeLabel} within bounds (${count} <= ${config.criticalThreshold})`,
      details,
      extraMetrics,
    };
  }

  private async consumerLagForOntology(
    scopeOwner: string,
    ontologyId: string,
    client: Sql,
  ): Promise<{ latestCommit: string; consumers: ConsumerLagEntry[] }> {
    const s = this.db.schema;
    const { rows } = await this.db.query<{
      latest_commit: string;
      kind: ConsumerLagEntry['kind'] | null;
      id: string | null;
      position: string | null;
      lag: string | null;
      oldest: Date | null;
    }>(
      `WITH consumers AS (
         SELECT 'subscription'::text AS kind, id::text AS id, position
         FROM ${s}.change_subscriptions
         WHERE owner=$1 AND ontology=$2 AND cancelled_at IS NULL
         UNION ALL
         SELECT 'observation'::text, id::text, watch_commit
         FROM ${s}.observation_interests
         WHERE owner=$1 AND ontology=$2 AND state='watching' AND watch_commit IS NOT NULL
         UNION ALL
         SELECT 'semantic_index'::text, c.name, c.position
         FROM ${s}.semantic_index_cursors c
         JOIN ${s}.ontology active ON active.id=c.ontology AND active.release=c.release
         WHERE c.owner=$1 AND c.ontology=$2 AND c.state='active'
         UNION ALL
         SELECT 'object_rule'::text, id::text, CASE WHEN process_cursor IS NOT NULL THEN process_commit ELSE match_commit END
         FROM ${s}.object_rules
         WHERE owner=$1 AND ontology=$2 AND enabled AND NOT (body ? 'machineryReview')
           AND (process_cursor IS NOT NULL OR match_commit IS NOT NULL)
       ),
       -- Include the oldest cursor itself so an up-to-date consumer can prove the
       -- latest scoped commit. An empty/ahead cursor set only needs the owner tip.
       recent AS MATERIALIZED (
         SELECT commit_seq, committed_at, xact
         FROM ${s}.change_commits
         WHERE owner = $1 AND commit_seq >= least(
           (SELECT min(position) FROM consumers),
           (SELECT max(commit_seq) FROM ${s}.change_commits WHERE owner=$1)
         )
         ORDER BY commit_seq DESC LIMIT 33
       ),
       recent_matches AS MATERIALIZED (
         SELECT cc.commit_seq, cc.committed_at
         FROM recent cc
         CROSS JOIN LATERAL (
           -- Probe by transaction and check each distinct release digest at most once.
           SELECT 1 FROM (
             SELECT release FROM ${s}.edit_history WHERE owner=$1 AND xact=cc.xact AND xact IS NOT NULL
             UNION
             SELECT release FROM ${s}.link_history WHERE owner=$1 AND xact=cc.xact
           ) h
           WHERE (SELECT r.body->>'id' FROM ${s}.releases r WHERE r.digest=h.release) = $2
           LIMIT 1
         ) hit
         WHERE (SELECT count(*) FROM recent) <= 32
       ),
       -- On overflow or no scoped match, the suffix cannot establish the latest
       -- commit and all lags. Resolve historical releases once for the full scan.
       scoped_releases AS MATERIALIZED (
         SELECT digest FROM ${s}.releases WHERE body->>'id'=$2
       ),
       ontology_commits AS (
         SELECT commit_seq, committed_at FROM recent_matches
         UNION ALL
         SELECT cc.commit_seq, cc.committed_at
         FROM ${s}.change_commits cc
         JOIN (
           SELECT h.xact FROM ${s}.edit_history h JOIN scoped_releases r ON r.digest=h.release
           WHERE h.owner=$1 AND h.xact IS NOT NULL
           UNION
           SELECT l.xact FROM ${s}.link_history l JOIN scoped_releases r ON r.digest=l.release
           WHERE l.owner=$1
         ) changes ON changes.xact=cc.xact
         WHERE cc.owner=$1 AND NOT EXISTS (SELECT 1 FROM recent_matches)
       ),
       latest AS (
         SELECT coalesce(max(commit_seq), 0)::bigint AS latest_commit FROM ontology_commits
       ),
       -- Only commits have non-null timestamps. Scan newest first, placing
       -- consumers before equal commits for strict > and null cursors first for zero lag.
       progress AS (
         SELECT kind, id, position, (count(committed_at) OVER pending)::text AS lag,
                min(committed_at) OVER pending AS oldest
         FROM (
           SELECT kind, id, position, NULL::timestamptz AS committed_at FROM consumers
           UNION ALL
           SELECT NULL, NULL, commit_seq, committed_at FROM ontology_commits
         ) events
         WINDOW pending AS (ORDER BY position DESC NULLS FIRST, (kind IS NULL) ASC ROWS UNBOUNDED PRECEDING)
       )
       SELECT l.latest_commit::text AS latest_commit,
              c.kind, c.id, c.position::text AS position, c.lag, c.oldest
       FROM latest l
       LEFT JOIN progress c ON c.kind IS NOT NULL
       ORDER BY c.kind, c.id`,
      [scopeOwner, ontologyId],
      client,
    );
    const latestCommitVal = rows[0]?.latest_commit ?? '0';
    const consumers: ConsumerLagEntry[] = rows
      .filter((row): row is { latest_commit: string; kind: ConsumerLagEntry['kind']; id: string; position: string; lag: string; oldest: Date | null } => row.kind !== null && row.id !== null)
      .map(row => ({
        kind: row.kind,
        id: row.id,
        position: row.position ?? '0',
        lagCommits: Number(row.lag ?? 0),
        oldestUnconsumedAt: row.oldest,
      }));
    return { latestCommit: latestCommitVal, consumers };
  }

  private async probeConsumerLag(
    model: PublishedOntology,
    scopeOwner: string,
    target: ConsumerLagTarget,
    config: ConsumerLagConfig,
    now: Date,
    client: Sql,
  ): Promise<ProbeOutcome> {
    const snapshot = await this.consumerLagForOntology(scopeOwner, model.document.id, client);
    let matching: ConsumerLagEntry[];
    if (target.kind === 'consumer') {
      matching = snapshot.consumers.filter(
        c => c.kind === target.consumerKind && c.id === target.consumerId,
      );
      if (!matching.length) {
        return {
          status: 'error',
          reasonCode: 'CHECK_EVALUATION_ERROR',
          measuredValue: null,
          threshold: config.criticalLagCommits ?? config.criticalLagAgeSeconds ?? null,
          unit: config.criticalLagCommits !== undefined ? 'commits' : 'seconds',
          message: `Target change consumer ${target.consumerKind}:${target.consumerId} not found or inactive`,
          details: { target, missingTarget: true, latestCommit: snapshot.latestCommit },
          extraMetrics: [],
        };
      }
    } else if (target.kind === 'consumer_kind') {
      matching = snapshot.consumers.filter(c => c.kind === target.consumerKind);
    } else {
      matching = snapshot.consumers;
    }

    if (config.requireConsumer && matching.length === 0) {
      return {
        status: 'error',
        reasonCode: 'CHECK_EVALUATION_ERROR',
        measuredValue: null,
        threshold: config.criticalLagCommits ?? config.criticalLagAgeSeconds ?? null,
        unit: config.criticalLagCommits !== undefined ? 'commits' : 'seconds',
        message: `No active change consumers matched target (${target.kind})`,
        details: { target, missingTarget: true, latestCommit: snapshot.latestCommit },
        extraMetrics: [],
      };
    }

    let maxLagCommits = 0;
    let maxLagAgeSeconds = 0;
    let worstConsumer: { kind: string; id: string; lagCommits: number; lagAgeSeconds: number } | null = null;
    for (const c of matching) {
      const age =
        c.lagCommits > 0 && c.oldestUnconsumedAt
          ? round3(Math.max(0, (now.getTime() - toDate(c.oldestUnconsumedAt).getTime()) / 1000))
          : 0;
      if (
        !worstConsumer ||
        c.lagCommits > worstConsumer.lagCommits ||
        (c.lagCommits === worstConsumer.lagCommits && age > worstConsumer.lagAgeSeconds)
      ) {
        worstConsumer = { kind: c.kind, id: c.id, lagCommits: c.lagCommits, lagAgeSeconds: age };
      }
      if (c.lagCommits > maxLagCommits) maxLagCommits = c.lagCommits;
      if (age > maxLagAgeSeconds) maxLagAgeSeconds = age;
    }

    const extraMetrics: MetricPointToEmit[] = [
      { metric: 'consumer_lag_commits', value: maxLagCommits },
      { metric: 'consumer_lag_age_seconds', value: maxLagAgeSeconds },
    ];
    const details = {
      target,
      latestCommit: snapshot.latestCommit,
      matchedConsumers: matching.length,
      maxLagCommits,
      maxLagAgeSeconds,
      worstConsumer,
      warningLagCommits: config.warningLagCommits ?? null,
      criticalLagCommits: config.criticalLagCommits ?? null,
      warningLagAgeSeconds: config.warningLagAgeSeconds ?? null,
      criticalLagAgeSeconds: config.criticalLagAgeSeconds ?? null,
    };

    const criticalCommitsBreached =
      config.criticalLagCommits !== undefined && maxLagCommits > config.criticalLagCommits;
    const criticalAgeBreached =
      config.criticalLagAgeSeconds !== undefined && maxLagAgeSeconds > config.criticalLagAgeSeconds;
    if (criticalCommitsBreached || criticalAgeBreached) {
      const useCommits = criticalCommitsBreached;
      return {
        status: 'critical',
        reasonCode: 'CONSUMER_LAG_EXCEEDED',
        measuredValue: useCommits ? maxLagCommits : maxLagAgeSeconds,
        threshold: useCommits ? config.criticalLagCommits! : config.criticalLagAgeSeconds!,
        unit: useCommits ? 'commits' : 'seconds',
        message: useCommits
          ? `Change consumer lag reached ${maxLagCommits} commits (critical threshold ${config.criticalLagCommits})`
          : `Change consumer lag age reached ${maxLagAgeSeconds}s (critical threshold ${config.criticalLagAgeSeconds}s)`,
        details,
        extraMetrics,
      };
    }

    const warningCommitsBreached =
      config.warningLagCommits !== undefined && maxLagCommits > config.warningLagCommits;
    const warningAgeBreached =
      config.warningLagAgeSeconds !== undefined && maxLagAgeSeconds > config.warningLagAgeSeconds;
    if (warningCommitsBreached || warningAgeBreached) {
      const useCommits = warningCommitsBreached;
      return {
        status: 'warning',
        reasonCode: 'CONSUMER_LAG_EXCEEDED',
        measuredValue: useCommits ? maxLagCommits : maxLagAgeSeconds,
        threshold: useCommits ? config.warningLagCommits! : config.warningLagAgeSeconds!,
        unit: useCommits ? 'commits' : 'seconds',
        message: useCommits
          ? `Change consumer lag reached ${maxLagCommits} commits (warning threshold ${config.warningLagCommits})`
          : `Change consumer lag age reached ${maxLagAgeSeconds}s (warning threshold ${config.warningLagAgeSeconds}s)`,
        details,
        extraMetrics,
      };
    }

    const primaryCommits = config.criticalLagCommits !== undefined;
    return {
      status: 'healthy',
      reasonCode: 'OK',
      measuredValue: primaryCommits ? maxLagCommits : maxLagAgeSeconds,
      threshold: primaryCommits ? config.criticalLagCommits! : config.criticalLagAgeSeconds!,
      unit: primaryCommits ? 'commits' : 'seconds',
      message: primaryCommits
        ? `Change consumer lag within bounds (${maxLagCommits} commits <= ${config.criticalLagCommits})`
        : `Change consumer lag age within bounds (${maxLagAgeSeconds}s <= ${config.criticalLagAgeSeconds}s)`,
      details,
      extraMetrics,
    };
  }

  private async loadDatasetBranchForProbe(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    target: DatasetTarget,
    client: Sql,
  ): Promise<
    | {
        ok: true;
        dataset: { id: string; name: string; schema: unknown; schemaDigest: string; classification: unknown };
        branch: { name: string; headTransactionId: string | null };
      }
    | { ok: false; message: string; details: Record<string, unknown> }
  > {
    const s = this.db.schema;
    const present = (
      await this.db.query<{ present: string | null }>(
        `SELECT to_regclass($1)::text AS present`,
        [`${s}.datasets`],
        client,
      )
    ).rows[0]?.present;
    if (!present) {
      return {
        ok: false,
        message: `Target dataset ${target.datasetId} not found (datasets storage not initialized)`,
        details: { targetKind: 'dataset', datasetId: target.datasetId, branch: target.branch, missingTarget: true },
      };
    }

    const ds = (
      await this.db.query<{
        id: string;
        name: string;
        schema: unknown;
        schema_digest: string;
        classification: unknown;
      }>(
        `SELECT id, name, schema, schema_digest, classification
         FROM ${s}.datasets
         WHERE owner=$1 AND ontology=$2 AND id=$3`,
        [scopeOwner, model.document.id, target.datasetId],
        client,
      )
    ).rows[0];
    if (!ds) {
      return {
        ok: false,
        message: `Target dataset ${target.datasetId} not found or deleted`,
        details: { targetKind: 'dataset', datasetId: target.datasetId, branch: target.branch, missingTarget: true },
      };
    }
    this.checkClassificationRow(access, ds.classification);

    const branchRow = (
      await this.db.query<{ name: string; head_transaction_id: string | null }>(
        `SELECT name, head_transaction_id
         FROM ${s}.dataset_branches
         WHERE owner=$1 AND ontology=$2 AND dataset_id=$3 AND name=$4`,
        [scopeOwner, model.document.id, target.datasetId, target.branch],
        client,
      )
    ).rows[0];
    if (!branchRow) {
      return {
        ok: false,
        message: `Target dataset "${ds.name}" branch "${target.branch}" not found`,
        details: {
          targetKind: 'dataset',
          datasetId: ds.id,
          datasetName: ds.name,
          branch: target.branch,
          missingTarget: true,
        },
      };
    }

    return {
      ok: true,
      dataset: {
        id: ds.id,
        name: ds.name,
        schema: ds.schema,
        schemaDigest: ds.schema_digest,
        classification: ds.classification,
      },
      branch: {
        name: branchRow.name,
        headTransactionId: branchRow.head_transaction_id ? String(branchRow.head_transaction_id) : null,
      },
    };
  }

  private async probeDatasetFreshness(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    target: DatasetTarget,
    config: DatasetFreshnessConfig,
    now: Date,
    client: Sql,
  ): Promise<ProbeOutcome> {
    const loaded = await this.loadDatasetBranchForProbe(access, model, scopeOwner, target, client);
    if (!loaded.ok) {
      return {
        status: 'error',
        reasonCode: 'CHECK_EVALUATION_ERROR',
        measuredValue: null,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: loaded.message,
        details: loaded.details,
        extraMetrics: [],
      };
    }

    const s = this.db.schema;
    const { dataset, branch } = loaded;
    if (!branch.headTransactionId) {
      return {
        status: 'critical',
        reasonCode: 'NEVER_SYNCED',
        measuredValue: null,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Dataset "${dataset.name}" branch "${branch.name}" has never committed a transaction`,
        details: {
          targetKind: 'dataset',
          datasetId: dataset.id,
          datasetName: dataset.name,
          branch: branch.name,
          headTransactionId: null,
          maxStalenessSeconds: config.maxStalenessSeconds,
          warningStalenessSeconds: config.warningStalenessSeconds ?? null,
        },
        extraMetrics: [],
      };
    }

    const headTx = (
      await this.db.query<{
        id: string;
        observed_at: Date;
        committed_at: Date | null;
        classification: unknown;
      }>(
        `SELECT id, observed_at, committed_at, classification
         FROM ${s}.dataset_transactions
         WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4 AND state='committed'`,
        [branch.headTransactionId, dataset.id, scopeOwner, model.document.id],
        client,
      )
    ).rows[0];
    if (!headTx) {
      return {
        status: 'error',
        reasonCode: 'CHECK_EVALUATION_ERROR',
        measuredValue: null,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Dataset "${dataset.name}" branch "${branch.name}" head transaction ${branch.headTransactionId} is missing`,
        details: {
          targetKind: 'dataset',
          datasetId: dataset.id,
          datasetName: dataset.name,
          branch: branch.name,
          headTransactionId: branch.headTransactionId,
          missingTarget: true,
        },
        extraMetrics: [],
      };
    }
    this.checkClassificationRow(access, headTx.classification);

    const latestAt = toDate(headTx.observed_at ?? headTx.committed_at ?? now);
    const stalenessSeconds = round3(Math.max(0, (now.getTime() - latestAt.getTime()) / 1000));
    const extraMetrics: MetricPointToEmit[] = [{ metric: 'staleness_seconds', value: stalenessSeconds }];
    const details = {
      targetKind: 'dataset',
      datasetId: dataset.id,
      datasetName: dataset.name,
      branch: branch.name,
      headTransactionId: headTx.id,
      lastObservedAt: latestAt.toISOString(),
      stalenessSeconds,
      maxStalenessSeconds: config.maxStalenessSeconds,
      warningStalenessSeconds: config.warningStalenessSeconds ?? null,
    };

    if (stalenessSeconds > config.maxStalenessSeconds) {
      return {
        status: 'critical',
        reasonCode: 'STALE_DATA',
        measuredValue: stalenessSeconds,
        threshold: config.maxStalenessSeconds,
        unit: 'seconds',
        message: `Dataset "${dataset.name}@${branch.name}" stale for ${stalenessSeconds}s (max ${config.maxStalenessSeconds}s)`,
        details,
        extraMetrics,
      };
    }
    if (config.warningStalenessSeconds !== undefined && stalenessSeconds > config.warningStalenessSeconds) {
      return {
        status: 'warning',
        reasonCode: 'STALE_DATA',
        measuredValue: stalenessSeconds,
        threshold: config.warningStalenessSeconds,
        unit: 'seconds',
        message: `Dataset "${dataset.name}@${branch.name}" staleness ${stalenessSeconds}s exceeded warning threshold ${config.warningStalenessSeconds}s`,
        details,
        extraMetrics,
      };
    }
    return {
      status: 'healthy',
      reasonCode: 'OK',
      measuredValue: stalenessSeconds,
      threshold: config.maxStalenessSeconds,
      unit: 'seconds',
      message: `Dataset "${dataset.name}@${branch.name}" fresh (${stalenessSeconds}s <= ${config.maxStalenessSeconds}s)`,
      details,
      extraMetrics,
    };
  }

  private async probeDatasetSchemaDrift(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    target: DatasetTarget,
    config: DatasetSchemaDriftConfig,
    client: Sql,
  ): Promise<ProbeOutcome> {
    const loaded = await this.loadDatasetBranchForProbe(access, model, scopeOwner, target, client);
    if (!loaded.ok) {
      return {
        status: 'error',
        reasonCode: 'CHECK_EVALUATION_ERROR',
        measuredValue: null,
        threshold: 0,
        unit: 'flag',
        message: loaded.message,
        details: loaded.details,
        extraMetrics: [],
      };
    }

    const s = this.db.schema;
    const { dataset, branch } = loaded;
    const dsSchema = datasetSchemaSpec.parse(dataset.schema);

    let currentSchema = dsSchema;
    let currentDigest = dataset.schemaDigest;
    let parentTxId: string | null = null;

    if (branch.headTransactionId) {
      const headTx = (
        await this.db.query<{
          id: string;
          parent_transaction_id: string | null;
          schema: unknown;
          schema_digest: string;
          classification: unknown;
        }>(
          `SELECT id, parent_transaction_id, schema, schema_digest, classification
           FROM ${s}.dataset_transactions
           WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4 AND state='committed'`,
          [branch.headTransactionId, dataset.id, scopeOwner, model.document.id],
          client,
        )
      ).rows[0];
      if (!headTx) {
        return {
          status: 'error',
          reasonCode: 'CHECK_EVALUATION_ERROR',
          measuredValue: null,
          threshold: 0,
          unit: 'flag',
          message: `Dataset "${dataset.name}@${branch.name}" head transaction ${branch.headTransactionId} is missing`,
          details: { targetKind: 'dataset', datasetId: dataset.id, branch: branch.name, missingTarget: true },
          extraMetrics: [],
        };
      }
      this.checkClassificationRow(access, headTx.classification);
      currentSchema = datasetSchemaSpec.parse(headTx.schema);
      currentDigest = headTx.schema_digest;
      parentTxId = headTx.parent_transaction_id ? String(headTx.parent_transaction_id) : null;
    }

    let drifted = false;
    let baselineDigest: string | null = config.expectedSchemaDigest ?? null;
    let diffSummary: ReturnType<typeof computeDatasetSchemaDiff> | null = null;

    if (config.expectedSchemaDigest) {
      if (currentDigest !== config.expectedSchemaDigest) {
        if (config.allowAdditiveChanges) {
          let baselineSchema =
            dataset.schemaDigest === config.expectedSchemaDigest ? dsSchema : null;
          if (!baselineSchema) {
            const matchedTx = (
              await this.db.query<{ schema: unknown; classification: unknown }>(
                `SELECT schema, classification
                 FROM ${s}.dataset_transactions
                 WHERE dataset_id=$1 AND owner=$2 AND ontology=$3 AND schema_digest=$4 AND state='committed'
                 ORDER BY committed_at DESC NULLS LAST
                 LIMIT 1`,
                [dataset.id, scopeOwner, model.document.id, config.expectedSchemaDigest],
                client,
              )
            ).rows[0];
            if (matchedTx) {
              this.checkClassificationRow(access, matchedTx.classification);
              baselineSchema = datasetSchemaSpec.parse(matchedTx.schema);
            }
          }
          if (baselineSchema) {
            diffSummary = computeDatasetSchemaDiff(baselineSchema, currentSchema);
            drifted = !(diffSummary.removed.length === 0 && diffSummary.changed.length === 0);
          } else {
            drifted = true;
          }
        } else {
          drifted = true;
        }
      }
    } else if (parentTxId) {
      const prevTx = (
        await this.db.query<{ schema: unknown; schema_digest: string; classification: unknown }>(
          `SELECT schema, schema_digest, classification
           FROM ${s}.dataset_transactions
           WHERE id=$1 AND dataset_id=$2 AND owner=$3 AND ontology=$4 AND state='committed'`,
          [parentTxId, dataset.id, scopeOwner, model.document.id],
          client,
        )
      ).rows[0];
      if (prevTx) {
        this.checkClassificationRow(access, prevTx.classification);
        baselineDigest = prevTx.schema_digest;
        if (currentDigest !== prevTx.schema_digest) {
          const prevSchema = datasetSchemaSpec.parse(prevTx.schema);
          diffSummary = computeDatasetSchemaDiff(prevSchema, currentSchema);
          drifted = config.allowAdditiveChanges
            ? !(diffSummary.removed.length === 0 && diffSummary.changed.length === 0)
            : true;
        }
      }
    }

    const driftFlag = drifted ? 1 : 0;
    const extraMetrics: MetricPointToEmit[] = [{ metric: 'dataset_schema_drift', value: driftFlag }];
    const details = {
      targetKind: 'dataset',
      datasetId: dataset.id,
      datasetName: dataset.name,
      branch: branch.name,
      headTransactionId: branch.headTransactionId,
      currentSchemaDigest: currentDigest,
      baselineSchemaDigest: baselineDigest,
      allowAdditiveChanges: config.allowAdditiveChanges,
      drifted,
      ...(diffSummary ? { diff: diffSummary } : {}),
    };

    if (drifted) {
      return {
        status: 'critical',
        reasonCode: 'DATASET_SCHEMA_DRIFT',
        measuredValue: 1,
        threshold: 0,
        unit: 'flag',
        message: `Dataset "${dataset.name}@${branch.name}" schema drifted (current=${currentDigest.slice(0, 12)}, expected=${baselineDigest ? baselineDigest.slice(0, 12) : 'baseline'})`,
        details,
        extraMetrics,
      };
    }

    return {
      status: 'healthy',
      reasonCode: 'OK',
      measuredValue: 0,
      threshold: 0,
      unit: 'flag',
      message: `Dataset "${dataset.name}@${branch.name}" schema matches expected baseline (${currentDigest.slice(0, 12)})`,
      details,
      extraMetrics,
    };
  }

  private async probeDatasetRowCount(
    access: Access,
    model: PublishedOntology,
    scopeOwner: string,
    target: DatasetTarget,
    config: DatasetRowCountConfig,
    client: Sql,
  ): Promise<ProbeOutcome> {
    const loaded = await this.loadDatasetBranchForProbe(access, model, scopeOwner, target, client);
    if (!loaded.ok) {
      return {
        status: 'error',
        reasonCode: 'CHECK_EVALUATION_ERROR',
        measuredValue: null,
        threshold: config.minRows ?? config.maxRows ?? config.warningMinRows ?? config.warningMaxRows ?? null,
        unit: 'rows',
        message: loaded.message,
        details: loaded.details,
        extraMetrics: [],
      };
    }

    const { dataset, branch } = loaded;
    const datasets = new Datasets(this.db, { now: this.clock });
    const view = await datasets.readBranchView(
      access,
      model,
      { datasetId: dataset.id, branch: branch.name, limit: 1, offset: 0 },
      client,
    );
    const totalRows = view.totalRows;
    const extraMetrics: MetricPointToEmit[] = [{ metric: 'dataset_row_count', value: totalRows }];
    const details = {
      targetKind: 'dataset',
      datasetId: dataset.id,
      datasetName: dataset.name,
      branch: branch.name,
      headTransactionId: view.headTransactionId,
      rowCount: totalRows,
      minRows: config.minRows ?? null,
      maxRows: config.maxRows ?? null,
      warningMinRows: config.warningMinRows ?? null,
      warningMaxRows: config.warningMaxRows ?? null,
    };

    if (config.minRows !== undefined && totalRows < config.minRows) {
      return {
        status: 'critical',
        reasonCode: 'DATASET_ROW_COUNT_OUT_OF_RANGE',
        measuredValue: totalRows,
        threshold: config.minRows,
        unit: 'rows',
        message: `Dataset "${dataset.name}@${branch.name}" row count ${totalRows} is below minRows ${config.minRows}`,
        details,
        extraMetrics,
      };
    }
    if (config.maxRows !== undefined && totalRows > config.maxRows) {
      return {
        status: 'critical',
        reasonCode: 'DATASET_ROW_COUNT_OUT_OF_RANGE',
        measuredValue: totalRows,
        threshold: config.maxRows,
        unit: 'rows',
        message: `Dataset "${dataset.name}@${branch.name}" row count ${totalRows} exceeds maxRows ${config.maxRows}`,
        details,
        extraMetrics,
      };
    }
    if (config.warningMinRows !== undefined && totalRows < config.warningMinRows) {
      return {
        status: 'warning',
        reasonCode: 'DATASET_ROW_COUNT_OUT_OF_RANGE',
        measuredValue: totalRows,
        threshold: config.warningMinRows,
        unit: 'rows',
        message: `Dataset "${dataset.name}@${branch.name}" row count ${totalRows} is below warningMinRows ${config.warningMinRows}`,
        details,
        extraMetrics,
      };
    }
    if (config.warningMaxRows !== undefined && totalRows > config.warningMaxRows) {
      return {
        status: 'warning',
        reasonCode: 'DATASET_ROW_COUNT_OUT_OF_RANGE',
        measuredValue: totalRows,
        threshold: config.warningMaxRows,
        unit: 'rows',
        message: `Dataset "${dataset.name}@${branch.name}" row count ${totalRows} exceeds warningMaxRows ${config.warningMaxRows}`,
        details,
        extraMetrics,
      };
    }

    return {
      status: 'healthy',
      reasonCode: 'OK',
      measuredValue: totalRows,
      threshold: config.minRows ?? config.maxRows ?? config.warningMinRows ?? config.warningMaxRows ?? null,
      unit: 'rows',
      message: `Dataset "${dataset.name}@${branch.name}" row count ${totalRows} within configured bounds`,
      details,
      extraMetrics,
    };
  }
}

/**
 * Native PostgreSQL-Leased Periodic Data Health Scheduler + Zero-LLM F3 External Delivery Bridge (Wave 2 F5).
 *
 * Hard Architectural Invariants:
 * 1. ZERO-LLM INVARIANT: Imports and invokes ZERO LLM drivers or `ModelEgress`.
 * 2. ATOMIC PG LEASE FENCING: Claims due enabled checks via `FOR UPDATE SKIP LOCKED` +
 *    `clock_timestamp()` lease expiry on `data_health_check_dispatch`, acquires an RLS-protected
 *    `eval_lease_token` on `data_health_checks`, verifies the lease inside the locked evaluation
 *    commit, and performs fenced completion updates (`WHERE check_id = $1 AND claim_token = $2`
 *    and `WHERE ... AND eval_lease_token = $token`) so concurrent worker replicas NEVER
 *    double-evaluate the same due check and survive crashes cleanly.
 * 3. ZERO IDLE WRITE CHURN: When zero checks are due, the CTE selects 0 rows and emits ZERO
 *    `UPDATE` mutations on `data_health_checks` or `data_health_check_dispatch`.
 * 4. F3 NATIVE EXTERNAL EGRESS: Red/unhealthy alerts with `egressTarget` flow natively through
 *    `NotificationEgressDispatcher` (`process_notifications` + `process_notification_dispatch` +
 *    `NOTIFY eigos_process_notifications`) with full SSRF, secret-ref auth, Feishu business-code
 *    verification, `delivery_unknown` handling, daily caps, and offline missed-NOTIFY RLS sweep.
 */
export class DataHealthScheduler {
  readonly engine: DataHealthEngine;
  private readonly notificationEgress?: NotificationEgressDispatcher;
  private readonly alertDeliverer?: DataHealthAlertDeliverer;
  private readonly defaultIntervalSeconds: number;
  private readonly leaseMs: number;
  private readonly clock: () => Date;
  private readonly hasCustomClock: boolean;
  private readonly onAlert?: (event: DataHealthScheduledAlertEvent) => Promise<void> | void;

  constructor(private readonly db: Database, options: DataHealthSchedulerOptions = {}) {
    this.hasCustomClock = Boolean(options.now);
    this.clock = options.now ?? (() => new Date());
    this.engine = options.engine ?? new DataHealthEngine(db, options.now ? { now: options.now } : undefined);
    this.notificationEgress = options.notificationEgress;
    this.alertDeliverer = options.alertDeliverer;
    this.defaultIntervalSeconds = options.defaultIntervalSeconds !== undefined
      ? Math.max(
          MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS,
          Math.min(MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS, Math.floor(options.defaultIntervalSeconds)),
        )
      : DEFAULT_DATA_HEALTH_EVAL_INTERVAL_SECONDS;
    this.leaseMs = options.leaseMs !== undefined
      ? Math.max(MIN_DATA_HEALTH_LEASE_MS, Math.min(MAX_DATA_HEALTH_LEASE_MS, Math.floor(options.leaseMs)))
      : DEFAULT_DATA_HEALTH_LEASE_MS;
    this.onAlert = options.onAlert;
  }

  private async hasTable(table: string): Promise<boolean> {
    const { rows } = await this.db.query<{ present: string | null }>(
      `SELECT to_regclass($1)::text AS present`,
      [`${this.db.schema}.${table}`],
    );
    return Boolean(rows[0]?.present);
  }

  private async loadScopedWorkerAccess(
    owner: string,
    actorOwner: string,
    scopes: string[],
    ontology: string,
    clientId?: string,
  ): Promise<Access> {
    const baseAccess = await Access.load(
      this.db,
      { owner: actorOwner, scopes, clientId },
      undefined,
      [ontology],
    );
    const scoped = owner.startsWith('org:')
      ? baseAccess.forOrganization(owner.slice(4))
      : owner === SHARED_PUBLIC_SCOPE
        ? baseAccess.forSharedCatalog()
        : baseAccess;
    if (scoped.principal.owner !== owner) {
      throw new Conflict('Data health worker actor scope does not match target owner');
    }
    return scoped;
  }

  /**
   * Evaluates at most one due enabled check. A deferred probe yields to the next due check.
   * Returns `undefined` without issuing any `UPDATE` mutations when zero checks are due.
   */
  async tickOne(
    metadata: Metadata,
    options?: DataHealthSchedulerTickOptions,
  ): Promise<DataHealthTickResult | undefined> {
    const s = this.db.schema;
    const useExplicitNow = options?.now !== undefined || this.hasCustomClock;
    const explicitNow = useExplicitNow
      ? (options?.now ? new Date(options.now.getTime()) : this.clock())
      : undefined;
    const explicitNowIso = explicitNow?.toISOString();
    const leaseMs = options?.leaseMs !== undefined
      ? Math.max(MIN_DATA_HEALTH_LEASE_MS, Math.min(MAX_DATA_HEALTH_LEASE_MS, Math.floor(options.leaseMs)))
      : this.leaseMs;
    const explicitLeaseIso = explicitNow ? new Date(explicitNow.getTime() + leaseMs).toISOString() : undefined;
    const configuredDefaultInterval = options?.defaultIntervalSeconds !== undefined
      ? Math.max(
          MIN_DATA_HEALTH_EVAL_INTERVAL_SECONDS,
          Math.min(MAX_DATA_HEALTH_EVAL_INTERVAL_SECONDS, Math.floor(options.defaultIntervalSeconds)),
        )
      : this.defaultIntervalSeconds;
    const claimToken = randomUUID();

    interface ClaimedCheck {
      checkId: string;
      owner: string;
      actorOwner: string;
      ontology: string;
      intervalSeconds: number;
      claimedAt: Date;
      fromDispatch: boolean;
    }

    const useDispatch = await this.hasTable('data_health_check_dispatch');
    let claimed: ClaimedCheck | undefined;

    if (useDispatch) {
      claimed = await this.db.transaction(async client => {
        const { rows } = useExplicitNow
          ? await this.db.query<{
              check_id: string;
              owner: string;
              actor_owner: string;
              ontology: string;
              interval_seconds: number;
              claimed_at: Date;
            }>(
              `WITH candidate AS (
                 SELECT check_id
                 FROM ${s}.data_health_check_dispatch
                 WHERE enabled = true
                   AND next_run_at <= $1::timestamptz
                   AND (lease_until IS NULL OR lease_until <= $1::timestamptz)
                 ORDER BY next_run_at ASC, check_id ASC
                 LIMIT 1
                 FOR UPDATE SKIP LOCKED
               )
               UPDATE ${s}.data_health_check_dispatch d
               SET claim_token = $2,
                   lease_until = $3::timestamptz,
                   updated_at = $1::timestamptz
               FROM candidate
               WHERE d.check_id = candidate.check_id
               RETURNING d.check_id, d.owner, d.actor_owner, d.ontology, d.interval_seconds, $1::timestamptz AS claimed_at`,
              [explicitNowIso, claimToken, explicitLeaseIso],
              client,
            )
          : await this.db.query<{
              check_id: string;
              owner: string;
              actor_owner: string;
              ontology: string;
              interval_seconds: number;
              claimed_at: Date;
            }>(
              `WITH candidate AS (
                 SELECT check_id
                 FROM ${s}.data_health_check_dispatch
                 WHERE enabled = true
                   AND next_run_at <= clock_timestamp()
                   AND (lease_until IS NULL OR lease_until <= clock_timestamp())
                 ORDER BY next_run_at ASC, check_id ASC
                 LIMIT 1
                 FOR UPDATE SKIP LOCKED
               )
               UPDATE ${s}.data_health_check_dispatch d
               SET claim_token = $1,
                   lease_until = clock_timestamp() + ($2 * interval '1 millisecond'),
                   updated_at = clock_timestamp()
               FROM candidate
               WHERE d.check_id = candidate.check_id
               RETURNING d.check_id, d.owner, d.actor_owner, d.ontology, d.interval_seconds, clock_timestamp() AS claimed_at`,
              [claimToken, leaseMs],
              client,
            );
        const row = rows[0];
        if (!row) return undefined;
        return {
          checkId: String(row.check_id),
          owner: String(row.owner),
          actorOwner: String(row.actor_owner),
          ontology: String(row.ontology),
          intervalSeconds: Math.max(1, Number(row.interval_seconds ?? configuredDefaultInterval)),
          claimedAt: toDate(row.claimed_at),
          fromDispatch: true,
        };
      });
    }

    const intervalOverride = options?.defaultIntervalSeconds !== undefined ? configuredDefaultInterval : null;

    if (!claimed && !this.db.ownerIsolation) {
      claimed = await this.db.transaction(async client => {
        const { rows } = useExplicitNow
          ? await this.db.query<{
              id: string;
              owner: string;
              created_by: string;
              ontology: string;
              eval_interval_seconds: number;
              claimed_at: Date;
            }>(
              `WITH candidate AS (
                 SELECT id
                 FROM ${s}.data_health_checks
                 WHERE enabled = true
                   AND (next_eval_at IS NULL OR next_eval_at <= $1::timestamptz)
                   AND (last_evaluated_at IS NULL OR last_evaluated_at + make_interval(secs => COALESCE($4::int, eval_interval_seconds)) <= $1::timestamptz)
                   AND (eval_lease_token IS NULL OR eval_lease_expires_at IS NULL OR eval_lease_expires_at <= $1::timestamptz)
                 ORDER BY COALESCE(next_eval_at, last_evaluated_at) ASC NULLS FIRST, id ASC
                 LIMIT 1
                 FOR UPDATE SKIP LOCKED
               )
               UPDATE ${s}.data_health_checks c
               SET eval_lease_token = $2,
                   eval_lease_expires_at = $3::timestamptz
               FROM candidate
               WHERE c.id = candidate.id
               RETURNING c.id, c.owner, c.created_by, c.ontology, c.eval_interval_seconds, $1::timestamptz AS claimed_at`,
              [explicitNowIso, claimToken, explicitLeaseIso, intervalOverride],
              client,
            )
          : await this.db.query<{
              id: string;
              owner: string;
              created_by: string;
              ontology: string;
              eval_interval_seconds: number;
              claimed_at: Date;
            }>(
              `WITH candidate AS (
                 SELECT id
                 FROM ${s}.data_health_checks
                 WHERE enabled = true
                   AND (next_eval_at IS NULL OR next_eval_at <= clock_timestamp())
                   AND (last_evaluated_at IS NULL OR last_evaluated_at + make_interval(secs => COALESCE($3::int, eval_interval_seconds)) <= clock_timestamp())
                   AND (eval_lease_token IS NULL OR eval_lease_expires_at IS NULL OR eval_lease_expires_at <= clock_timestamp())
                 ORDER BY COALESCE(next_eval_at, last_evaluated_at) ASC NULLS FIRST, id ASC
                 LIMIT 1
                 FOR UPDATE SKIP LOCKED
               )
               UPDATE ${s}.data_health_checks c
               SET eval_lease_token = $1,
                   eval_lease_expires_at = clock_timestamp() + ($2 * interval '1 millisecond')
               FROM candidate
               WHERE c.id = candidate.id
               RETURNING c.id, c.owner, c.created_by, c.ontology, c.eval_interval_seconds, clock_timestamp() AS claimed_at`,
              [claimToken, leaseMs, intervalOverride],
              client,
            );
        const row = rows[0];
        if (!row) return undefined;
        return {
          checkId: String(row.id),
          owner: String(row.owner),
          actorOwner: String(row.created_by),
          ontology: String(row.ontology),
          intervalSeconds: Math.max(1, Number(row.eval_interval_seconds ?? configuredDefaultInterval)),
          claimedAt: toDate(row.claimed_at),
          fromDispatch: false,
        };
      });
    }

    if (!claimed) return undefined;

    let effectiveInterval = options?.defaultIntervalSeconds !== undefined
      ? configuredDefaultInterval
      : claimed.intervalSeconds;

    // Acquire RLS-protected `eval_lease_token` on `data_health_checks` when claimed via dispatch table.
    // Enforce BOTH `next_eval_at` and `last_evaluated_at + eval_interval_seconds` guards so that if a
    // prior worker committed an evaluation and paused past its dispatch lease TTL before updating
    // `data_health_check_dispatch`, NO second worker can re-evaluate the check within the interval!
    if (claimed.fromDispatch) {
      const leased = await this.db.withOwner(claimed.actorOwner, async () => {
        const { rows } = useExplicitNow
          ? await this.db.query<{ id: string; eval_interval_seconds: number }>(
              `UPDATE ${s}.data_health_checks
               SET eval_lease_token = $4,
                   eval_lease_expires_at = $5::timestamptz
               WHERE owner = $1 AND ontology = $2 AND id = $3
                 AND enabled = true
                 AND (eval_lease_token IS NULL OR eval_lease_expires_at IS NULL OR eval_lease_expires_at <= $6::timestamptz)
                 AND (next_eval_at IS NULL OR next_eval_at <= $6::timestamptz)
                 AND (last_evaluated_at IS NULL OR last_evaluated_at + make_interval(secs => COALESCE($7::int, eval_interval_seconds)) <= $6::timestamptz)
               RETURNING id, eval_interval_seconds`,
              [claimed.owner, claimed.ontology, claimed.checkId, claimToken, explicitLeaseIso, explicitNowIso, intervalOverride],
            )
          : await this.db.query<{ id: string; eval_interval_seconds: number }>(
              `UPDATE ${s}.data_health_checks
               SET eval_lease_token = $4,
                   eval_lease_expires_at = clock_timestamp() + ($5 * interval '1 millisecond')
               WHERE owner = $1 AND ontology = $2 AND id = $3
                 AND enabled = true
                 AND (eval_lease_token IS NULL OR eval_lease_expires_at IS NULL OR eval_lease_expires_at <= clock_timestamp())
                 AND (next_eval_at IS NULL OR next_eval_at <= clock_timestamp())
                 AND (last_evaluated_at IS NULL OR last_evaluated_at + make_interval(secs => COALESCE($6::int, eval_interval_seconds)) <= clock_timestamp())
               RETURNING id, eval_interval_seconds`,
              [claimed.owner, claimed.ontology, claimed.checkId, claimToken, leaseMs, intervalOverride],
            );
        return rows[0];
      });

      if (!leased) {
        // Check was deleted/disabled, already evaluated within its interval, or another worker holds an active lease.
        const stillExists = await this.db.withOwner(claimed.actorOwner, async () => {
          const { rows } = useExplicitNow
            ? await this.db.query<{
                enabled: boolean;
                eval_interval_seconds: number;
                authoritative_next_eval_at: Date | null;
                not_yet_due: boolean;
              }>(
                `SELECT enabled,
                        eval_interval_seconds,
                        NULLIF(
                          GREATEST(
                            COALESCE(next_eval_at, '-infinity'::timestamptz),
                            CASE
                              WHEN last_evaluated_at IS NOT NULL
                              THEN last_evaluated_at + make_interval(secs => COALESCE($4::int, eval_interval_seconds))
                              ELSE '-infinity'::timestamptz
                            END
                          ),
                          '-infinity'::timestamptz
                        ) AS authoritative_next_eval_at,
                        (
                          (next_eval_at IS NOT NULL AND next_eval_at > $5::timestamptz)
                          OR (last_evaluated_at IS NOT NULL AND last_evaluated_at + make_interval(secs => COALESCE($4::int, eval_interval_seconds)) > $5::timestamptz)
                        ) AS not_yet_due
                 FROM ${s}.data_health_checks
                 WHERE owner = $1 AND ontology = $2 AND id = $3`,
                [claimed.owner, claimed.ontology, claimed.checkId, intervalOverride, explicitNowIso],
              )
            : await this.db.query<{
                enabled: boolean;
                eval_interval_seconds: number;
                authoritative_next_eval_at: Date | null;
                not_yet_due: boolean;
              }>(
                `SELECT enabled,
                        eval_interval_seconds,
                        NULLIF(
                          GREATEST(
                            COALESCE(next_eval_at, '-infinity'::timestamptz),
                            CASE
                              WHEN last_evaluated_at IS NOT NULL
                              THEN last_evaluated_at + make_interval(secs => COALESCE($4::int, eval_interval_seconds))
                              ELSE '-infinity'::timestamptz
                            END
                          ),
                          '-infinity'::timestamptz
                        ) AS authoritative_next_eval_at,
                        (
                          (next_eval_at IS NOT NULL AND next_eval_at > clock_timestamp())
                          OR (last_evaluated_at IS NOT NULL AND last_evaluated_at + make_interval(secs => COALESCE($4::int, eval_interval_seconds)) > clock_timestamp())
                        ) AS not_yet_due
                 FROM ${s}.data_health_checks
                 WHERE owner = $1 AND ontology = $2 AND id = $3`,
                [claimed.owner, claimed.ontology, claimed.checkId, intervalOverride],
              );
          return rows[0];
        });
        if (!stillExists) {
          await this.db.query(
            `DELETE FROM ${s}.data_health_check_dispatch WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken],
          ).catch(() => {});
        } else if (!stillExists.enabled) {
          await this.db.query(
            `UPDATE ${s}.data_health_check_dispatch
             SET enabled = false, claim_token = NULL, lease_until = NULL, updated_at = clock_timestamp()
             WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken],
          ).catch(() => {});
        } else if (stillExists.not_yet_due && stillExists.authoritative_next_eval_at) {
          const repairNextIso = toDate(stillExists.authoritative_next_eval_at).toISOString();
          const repairInterval = options?.defaultIntervalSeconds !== undefined
            ? configuredDefaultInterval
            : Math.max(1, Number(stillExists.eval_interval_seconds ?? effectiveInterval));
          await this.db.query(
            `UPDATE ${s}.data_health_check_dispatch
             SET next_run_at = GREATEST(next_run_at, $3::timestamptz),
                 interval_seconds = $4,
                 claim_token = NULL,
                 lease_until = NULL,
                 updated_at = clock_timestamp()
             WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken, repairNextIso, repairInterval],
          ).catch(() => {});
        } else {
          await this.db.query(
            `UPDATE ${s}.data_health_check_dispatch
             SET claim_token = NULL, lease_until = NULL, updated_at = clock_timestamp()
             WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken],
          ).catch(() => {});
        }
        return undefined;
      }

      if (options?.defaultIntervalSeconds === undefined && leased.eval_interval_seconds != null) {
        effectiveInterval = Math.max(1, Number(leased.eval_interval_seconds));
      }
    }

    if (options?.onBeforeEvaluate) {
      await options.onBeforeEvaluate({
        checkId: claimed.checkId,
        owner: claimed.owner,
        ontology: claimed.ontology,
        leaseToken: claimToken,
      });
    }

    const evalNow = useExplicitNow ? explicitNow! : undefined;
    const nextRunAtIso = useExplicitNow
      ? new Date(explicitNow!.getTime() + effectiveInterval * 1000).toISOString()
      : undefined;

    try {
      const model = await metadata.active(claimed.ontology);
      const { checkId, actorOwner, owner } = claimed;
      const saved = await this.db.withOwner(actorOwner, async () =>
        (await this.db.query<{ client_id: string | null }>(
          `SELECT client_id FROM ${s}.data_health_checks WHERE id=$1 AND owner=$2`, [checkId, owner],
        )).rows[0]);
      if (!saved) throw new Conflict('Scheduled check is unavailable');
      const access = await this.loadScopedWorkerAccess(
        claimed.owner,
        claimed.actorOwner,
        ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
        claimed.ontology,
        saved.client_id ?? undefined,
      );
      const evaluation = await this.engine.evaluateCheck(
        access,
        model,
        { checkId: claimed.checkId },
        {
          ...(evalNow ? { now: evalNow } : {}),
          expectedLeaseToken: claimToken,
          scheduledIntervalSeconds: effectiveInterval,
        },
      );

      if (options?.onAfterEvaluate) {
        await options.onAfterEvaluate(evaluation);
      }

      if (claimed.fromDispatch) {
        if (useExplicitNow) {
          await this.db.query(
            `UPDATE ${s}.data_health_check_dispatch
             SET next_run_at = GREATEST(next_run_at, $3::timestamptz),
                 interval_seconds = $4,
                 claim_token = NULL,
                 lease_until = NULL,
                 updated_at = $5::timestamptz
             WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken, nextRunAtIso, effectiveInterval, explicitNowIso],
          );
        } else {
          await this.db.query(
            `UPDATE ${s}.data_health_check_dispatch
             SET next_run_at = GREATEST(next_run_at, clock_timestamp() + ($3 * interval '1 second')),
                 interval_seconds = $3,
                 claim_token = NULL,
                 lease_until = NULL,
                 updated_at = clock_timestamp()
             WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken, effectiveInterval],
          );
        }
      }

      // Lightweight zero-LLM Automate/alert consumer notification hook (errors isolated).
      if (
        this.onAlert &&
        evaluation.alert.action === 'emitted' &&
        evaluation.alert.alertId &&
        evaluation.alert.notificationId &&
        evaluation.alert.deliveryId
      ) {
        try {
          await this.onAlert({
            checkId: evaluation.checkId,
            owner: evaluation.owner,
            ontology: evaluation.ontology,
            evaluation,
            alertId: evaluation.alert.alertId,
            notificationId: evaluation.alert.notificationId,
            deliveryId: evaluation.alert.deliveryId,
            egressTarget: evaluation.alert.egressTarget,
          });
        } catch {
          // Isolate consumer hook failures so scheduled evaluations stay resilient.
        }
      }

      return {
        checkId: evaluation.checkId,
        owner: evaluation.owner,
        ontology: evaluation.ontology,
        status: evaluation.status,
        alertAction: evaluation.alert.action,
      };
    } catch (error) {
      // Use the claim timestamp from PostgreSQL for both leases, including on skewed workers.
      const retryAt = error instanceof RetryScheduledFreshness
        ? new Date(claimed.claimedAt.getTime() + FRESHNESS_RECHECK_SECONDS * 1000).toISOString()
        : null;
      // Clear our fenced lease on data_health_checks ONLY if we still hold `claimToken`.
      await this.db
        .withOwner(claimed.actorOwner, () =>
          this.db.query(
            `UPDATE ${s}.data_health_checks
             SET eval_lease_token = NULL,
                 eval_lease_expires_at = NULL,
                 next_eval_at = GREATEST(next_eval_at, $5::timestamptz)
             WHERE owner = $1 AND ontology = $2 AND id = $3 AND eval_lease_token = $4`,
            [claimed.owner, claimed.ontology, claimed.checkId, claimToken, retryAt],
          ),
        )
        .catch(cause => { if (retryAt) throw cause; });

      if (error instanceof Conflict && /lease expired|lease was lost|superseded/i.test(error.message)) {
        // Another replica legitimately reclaimed this check after lease expiry; return cleanly.
        return undefined;
      }

      if (claimed.fromDispatch) {
        if (error instanceof NotFound) {
          await this.db.query(
            `DELETE FROM ${s}.data_health_check_dispatch WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken],
          );
          return undefined;
        }
        if (useExplicitNow || retryAt) {
          await this.db.query(
            `UPDATE ${s}.data_health_check_dispatch
             SET next_run_at = $3::timestamptz,
                 claim_token = NULL,
                 lease_until = NULL,
                 updated_at = $4::timestamptz
             WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken, retryAt ?? nextRunAtIso, claimed.claimedAt.toISOString()],
          ).catch(cause => { if (retryAt) throw cause; });
        } else {
          await this.db.query(
            `UPDATE ${s}.data_health_check_dispatch
             SET next_run_at = clock_timestamp() + ($3 * interval '1 second'),
                 claim_token = NULL,
                 lease_until = NULL,
                 updated_at = clock_timestamp()
             WHERE check_id = $1 AND claim_token = $2`,
            [claimed.checkId, claimToken, effectiveInterval],
          ).catch(() => {});
        }
      }
      // Returning undefined here would put the worker to sleep even when other checks are due.
      if (retryAt) return this.tickOne(metadata, options);
      throw error;
    }
  }

  /**
   * Sweeps pending external Data Health alerts with ZERO LLM calls:
   * - Uses explicit custom/legacy `alertDeliverer` when configured;
   * - Otherwise routes natively through F3's `NotificationEgressDispatcher` (full SSRF guard,
   *   secret-ref authorization, Feishu HTTP 200 business-code check, `delivery_unknown`, daily
   *   caps, exclusive delivery claim, and offline missed-NOTIFY restart RLS sweep).
   */
  async sweepAlerts(
    metadata: Metadata,
    options?: {
      limit?: number;
      includeUnknown?: boolean;
      signal?: AbortSignal;
      now?: Date;
      claimLeaseMs?: number;
    },
  ): Promise<DataHealthAlertSweepResult> {
    if (this.alertDeliverer) {
      return this.engine.sweepPendingAlertsForWorker(metadata, this.alertDeliverer, {
        limit: options?.limit,
        states: options?.includeUnknown === false ? ['pending'] : ['pending', 'delivery_unknown'],
        signal: options?.signal,
        claimLeaseMs: options?.claimLeaseMs,
      });
    }
    if (this.notificationEgress) {
      const res = await this.notificationEgress.sweepPendingDeliveriesForWorker(metadata, {
        limit: options?.limit,
        includeUnknown: options?.includeUnknown,
        signal: options?.signal,
        now: options?.now,
      });
      return {
        swept: res.swept,
        delivered: res.delivered,
        unknown: res.deliveryUnknown,
        rejected: res.rejected,
        errors: 0,
      };
    }
    return { swept: 0, delivered: 0, unknown: 0, rejected: 0, errors: 0 };
  }
}
