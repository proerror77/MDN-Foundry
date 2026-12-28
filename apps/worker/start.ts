import { Automation } from '../../packages/runtime/automation.js';
import type { Installation, InstalledRuntime } from '../../packages/runtime/installation.js';
import { checkInstallation, openInstallation } from '../../packages/runtime/open-installation.js';
import { Tasks } from '../../packages/runtime/tasks.js';
import { OntologyAgent, type AgentDriver } from '../../packages/runtime/agent.js';
import { configuredMdnAgentsSessionBridge, type MdnAgentsSessionBridge } from '../../packages/runtime/agents-session-bridge.js';
import { WorkflowMonitors } from '../../packages/runtime/workflow-monitors.js';
import { Worker } from './worker.js';
import { ScheduledActions, ScheduledActionRunner } from '../../packages/runtime/scheduled-actions.js';
import { assertOwnerIsolation } from '../../packages/runtime/owner-isolation.js';
import { configuredComponentSourceSecrets } from '../../packages/runtime/component-source-secrets.js';
import { ComputeRegistry } from '../../packages/runtime/compute-registry.js';
import { configuredModelEgress, type ModelEgressGateway } from '../../packages/runtime/model-egress.js';
import {
  configuredAllowLocalHttp,
  configuredDataConnectionAllowedPrivateHosts,
  configuredDataConnectionOptions,
  type DataConnectionOptions,
} from '../../packages/runtime/data-connections.js';
import {
  configuredDataHealthAlertDeliverer,
  DataHealthEngine,
  DataHealthScheduler,
  type DataHealthAlertDeliverer,
  type DataHealthScheduledAlertEvent,
} from '../../packages/runtime/data-health.js';
import {
  NotificationEgressDispatcher,
  configuredNotificationEgressSecretAllowlist,
} from '../../packages/runtime/notification-egress.js';
import { PipelineSyncScheduler } from '../../packages/runtime/pipeline-sync.js';
import { StagedOntologySqlService } from '../../packages/runtime/query-execution/staged-sql.js';
import type { Database } from '../../packages/runtime/database.js';
import type { Metadata } from '../../packages/runtime/metadata.js';

export function createWorker(
  db: Database,
  metadata: Metadata,
  capabilities: InstalledRuntime,
  driver: AgentDriver,
  env: NodeJS.ProcessEnv = process.env,
  options?: {
    dataConnections?: DataConnectionOptions;
    agentsSessionBridge?: MdnAgentsSessionBridge;
    configuredWorkflows?: boolean;
    modelEgress?: ModelEgressGateway;
    dataHealth?: boolean;
    dataHealthScheduler?: DataHealthScheduler;
    dataHealthAlertDeliverer?: DataHealthAlertDeliverer;
    dataHealthIntervalSeconds?: number;
    dataHealthLeaseMs?: number;
    dataHealthOnAlert?: (event: DataHealthScheduledAlertEvent) => Promise<void> | void;
    notificationEgress?: boolean;
    notificationEgressDispatcher?: NotificationEgressDispatcher;
  },
): Worker {
  const tasks = new Tasks(db, metadata);
  const workerResilience = capabilities.resilience ?? capabilities.functions.providerResilience;
  const workerModelEgress = options?.modelEgress ?? capabilities.modelEgress ?? configuredModelEgress(db, {
    resilience: workerResilience,
    env,
  });
  const connOpts = options?.dataConnections ?? configuredDataConnectionOptions(env);
  const computeSecrets = connOpts?.secrets ?? configuredComponentSourceSecrets(env);
  const resolvedAllowLocalHttp = connOpts?.allowLocalHttp ?? configuredAllowLocalHttp(env);
  const resolvedAllowedPrivateHosts = connOpts?.allowedPrivateHosts ?? configuredDataConnectionAllowedPrivateHosts(env);
  capabilities.functions.attachRuntime({
    db,
    computeRegistry: new ComputeRegistry(db, {
      secrets: computeSecrets,
      allowLocalHttp: resolvedAllowLocalHttp,
      dnsLookup: connOpts?.dnsLookup,
      resilience: workerResilience,
      modelEgress: workerModelEgress,
    }),
  });
  const pipelineSync = connOpts
    ? new PipelineSyncScheduler(db, {
        ...connOpts,
        allowLocalHttp: resolvedAllowLocalHttp,
        ...(resolvedAllowedPrivateHosts?.length ? { allowedPrivateHosts: resolvedAllowedPrivateHosts } : {}),
        functions: capabilities.functions,
      })
    : undefined;
  const dataHealthEnabled = options?.dataHealth ?? true;
  const dataHealthDeliverer = dataHealthEnabled
    ? (options?.dataHealthAlertDeliverer ?? configuredDataHealthAlertDeliverer(env, { allowLocalHttp: resolvedAllowLocalHttp }))
    : undefined;
  const dataHealthEngine = dataHealthEnabled
    ? new DataHealthEngine(db, { externalEgressOwner: dataHealthDeliverer ? 'legacy' : 'f3' })
    : undefined;
  const notificationEgressEnabled = options?.notificationEgress ?? true;
  const notificationEgressDispatcher = notificationEgressEnabled
    ? (options?.notificationEgressDispatcher ?? new NotificationEgressDispatcher(db, {
        allowLocalHttp: resolvedAllowLocalHttp,
        secrets: computeSecrets,
        allowedSecretRefs: configuredNotificationEgressSecretAllowlist(env),
        dnsLookup: connOpts?.dnsLookup,
        excludeDataHealthAlerts: Boolean(dataHealthDeliverer),
        env,
      }))
    : undefined;
  const dataHealthIntervalSeconds = options?.dataHealthIntervalSeconds;
  const dataHealthScheduler = dataHealthEnabled
    ? (options?.dataHealthScheduler ?? new DataHealthScheduler(db, {
        engine: dataHealthEngine,
        notificationEgress: notificationEgressDispatcher,
        alertDeliverer: dataHealthDeliverer,
        defaultIntervalSeconds: dataHealthIntervalSeconds,
        leaseMs: options?.dataHealthLeaseMs,
        onAlert: options?.dataHealthOnAlert,
      }))
    : undefined;
  const ontologyAgent = new OntologyAgent(db, metadata, tasks, capabilities, driver, {
    sandbox: db.sandboxEnabled,
    configuredWorkflows: options?.configuredWorkflows,
    modelEgress: workerModelEgress,
  });
  const agentsBridge = options?.agentsSessionBridge ?? configuredMdnAgentsSessionBridge(env, db);
  const agent = agentsBridge ? agentsBridge.wrapAgent(ontologyAgent) : ontologyAgent;
  let stagedSqlService: StagedOntologySqlService | undefined;
  try {
    stagedSqlService = new StagedOntologySqlService(db);
  } catch {
    stagedSqlService = undefined;
  }
  return new Worker(
    tasks,
    agent,
    new ScheduledActions(db, metadata, capabilities.scheduledTerminals),
    new ScheduledActionRunner(db, metadata, tasks, capabilities.actions),
    undefined,
    pipelineSync
      ? {
          tickOne: () => pipelineSync.tickOne(metadata),
          nextDelayMs: (maxMs?: number) => pipelineSync.nextDelayMs(maxMs),
        }
      : undefined,
    new WorkflowMonitors(db, metadata, metadata.ontologyId, new Automation(db,metadata,capabilities.actions)),
    dataHealthScheduler
      ? {
          tickOne: () =>
            dataHealthScheduler.tickOne(
              metadata,
              dataHealthIntervalSeconds !== undefined ? { defaultIntervalSeconds: dataHealthIntervalSeconds } : undefined,
            ),
          ...(dataHealthDeliverer || notificationEgressDispatcher
            ? {
                sweepAlerts: (signal: AbortSignal) =>
                  dataHealthScheduler.sweepAlerts(metadata, { signal }),
              }
            : {}),
          ...(dataHealthIntervalSeconds !== undefined
            ? { checkIntervalMs: Math.min(5000, Math.max(100, Math.round(dataHealthIntervalSeconds * 1000))) }
            : {}),
        }
      : undefined,
    notificationEgressDispatcher
      ? {
          sweepDeliveries: (signal: AbortSignal) =>
            notificationEgressDispatcher.sweepPendingDeliveriesForWorker(metadata, {
              signal,
              excludeDataHealthAlerts: Boolean(dataHealthDeliverer),
            }),
        }
      : undefined,
    stagedSqlService ? { reapExpired: () => stagedSqlService.reapExpired() } : undefined,
  );
}

export async function startWorker(installation: Installation) {
  const { db, metadata } = openInstallation(installation);
  await assertOwnerIsolation(db);
  const capabilities = installation.assemble(db);
  await checkInstallation(installation, metadata, capabilities);
  const driver = installation.driver();
  const worker = createWorker(db, metadata, capabilities, driver);
  process.on('SIGTERM', () => { void worker.stop(); });
  process.on('SIGINT', () => { void worker.stop(); });
  try { await worker.run(); } finally { await db.close(); }
}
