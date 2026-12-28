import { MachineryExecution } from '../../packages/runtime/machinery-execution.js';
import { MachineryWatchPlanner } from '../../packages/runtime/machinery-watch.js';
import { FunctionInvocations } from '../../packages/runtime/function-invocations.js';
import type { Installation } from '../../packages/runtime/installation.js';
import { checkInstallation, openInstallation } from '../../packages/runtime/open-installation.js';
import { ObservationInterests } from '../../packages/runtime/observation-interests.js';
import { PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL, ProcessNotifications } from '../../packages/runtime/process-notifications.js';
import { setTimeout as delay } from 'node:timers/promises';
import { foundryEnv } from '../../packages/core/env-compat.js';
import { assertOwnerIsolation } from '../../packages/runtime/owner-isolation.js';
import { Indexing, type IndexingRunOptions } from '../../packages/runtime/indexing.js';
import { Scenarios } from '../../packages/runtime/scenarios.js';
import { ScenarioEvaluations } from '../../packages/runtime/scenario-evaluation.js';
import { MachineryReviews } from '../../packages/runtime/machinery-reviews.js';
import { Automation } from '../../packages/runtime/automation.js';
import { dispatchAutomation } from './dispatch.js';
import { ChangeSubscriptions } from '../../packages/runtime/change-subscriptions.js';
import { SemanticIndexer } from '../../packages/runtime/semantic-indexer.js';
import { Tasks } from '../../packages/runtime/tasks.js';

export interface StartIndexerOptions {
  indexing?: IndexingRunOptions;
}

export async function startIndexer(installation: Installation, options: StartIndexerOptions = {}) {
  const { db, metadata } = openInstallation(installation);
  await assertOwnerIsolation(db);
  const notifications = new ProcessNotifications(db, metadata);
  const capabilities = installation.assemble(db);
  await checkInstallation(installation, metadata, capabilities);
  const indexing = new Indexing(db, metadata);
  const { effects } = capabilities;
  const automation = new Automation(db, metadata, capabilities.actions);
  const scenarios = new Scenarios(db);
  const observations = new ObservationInterests(db,metadata);
  const semanticIndexer = new SemanticIndexer(db, metadata, capabilities.functions);
  const subscriptions = new ChangeSubscriptions(db, new Tasks(db, metadata),
    new MachineryWatchPlanner(db, metadata, new MachineryExecution(db, capabilities.actions)), metadata);
  const machinery = new MachineryReviews(db, metadata, new ScenarioEvaluations(db, capabilities.actions, capabilities.functions));
  const controller = new AbortController();
  process.on('SIGTERM', () => controller.abort());
  process.on('SIGINT', () => controller.abort());
  const backoff = (errors: number) => Math.min(30_000, 250 * (2 ** Math.min(Math.max(0, errors - 1), 7)));
  const listenerIdleMs = Math.max(1000, Number(foundryEnv('INDEXER_LISTENER_IDLE_MS') ?? 5000) || 5000);
  const scenarioSyncIdleMs = Math.max(1000, Number(foundryEnv('SCENARIO_SYNC_IDLE_MS') ?? 30_000) || 30_000);
  let listenerHealthy = false;
  let effectSeq = 0;
  const effectWaiters = new Set<() => void>();
  const wakeEffects = () => {
    effectSeq++;
    for (const wake of [...effectWaiters]) wake();
  };
  const waitEffectIdle = () => new Promise<void>(resolve => {
    if (controller.signal.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      controller.signal.removeEventListener('abort', done);
      effectWaiters.delete(done);
      resolve();
    };
    const timer = setTimeout(done, listenerHealthy ? listenerIdleMs : 1000);
    controller.signal.addEventListener('abort', done, { once: true });
    effectWaiters.add(done);
  });
  async function deliverEffects() {
    let consecutiveErrors = 0;
    while (!controller.signal.aborted) {
      const seen = effectSeq;
      try {
        const ran = await effects.runOne(controller.signal);
        consecutiveErrors = 0;
        if (ran) continue;
        if (seen === effectSeq) await waitEffectIdle();
      } catch (error) {
        if (controller.signal.aborted) break;
        consecutiveErrors++;
        const waitMs = backoff(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'indexer_effects_error',
          consecutiveErrors,
          backoffMs: waitMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown effects error',
        }));
        await delay(waitMs, undefined, { signal: controller.signal }).catch(() => {});
      }
    }
  }
  const dispatch = () => dispatchAutomation({
    cleanup: () => scenarios.cleanup(),
    scans: [
      (since) => observations.scanCommittedChanges(since),
      () => observations.scanOne(),
      { run: (since) => automation.scanObjectRules(since), listenerIdleMs },
      { run: (since) => automation.scanProcessRules(since), listenerIdleMs },
      { run: (since) => subscriptions.scanOne(since), listenerIdleMs },
      { run: (since) => semanticIndexer.scanOne(since), listenerIdleMs },
      { run: () => notifications.deliverOne(), listenerIdleMs, wakeOn: 'notifications' },
    ],
    run: signal => automation.runOne(signal),
    pool: db.pool,
  }, controller.signal, 1000, {
    notificationChannel: PROCESS_NOTIFICATION_INBOX_NOTIFY_CHANNEL,
    runnerListenerIdleMs: listenerIdleMs,
    onAutomationNotification: () => wakeEffects(),
    onListenerState: (healthy) => {
      listenerHealthy = healthy;
      if (!healthy) wakeEffects();
    },
  });
  async function syncScenarios() {
    let consecutiveErrors = 0;
    while (!controller.signal.aborted) {
      try {
        const ran = await scenarios.syncOne(metadata);
        consecutiveErrors = 0;
        if (!ran) {
          await delay(scenarioSyncIdleMs, undefined, { signal: controller.signal }).catch(() => {});
        }
      } catch (error) {
        if (controller.signal.aborted) break;
        consecutiveErrors++;
        const waitMs = backoff(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'indexer_scenario_sync_error',
          consecutiveErrors,
          backoffMs: waitMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown scenario sync error',
        }));
        await delay(waitMs, undefined, { signal: controller.signal }).catch(() => {});
      }
    }
  }
  async function reviewProcesses() {
    let consecutiveErrors = 0;
    while (!controller.signal.aborted) {
      try {
        const ran = await machinery.scanOne();
        consecutiveErrors = 0;
        if (!ran) {
          await delay(60000, undefined, { signal: controller.signal }).catch(() => {});
        }
      } catch (error) {
        if (controller.signal.aborted) break;
        consecutiveErrors++;
        const waitMs = backoff(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'indexer_machinery_review_error',
          consecutiveErrors,
          backoffMs: waitMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown machinery review error',
        }));
        await delay(waitMs, undefined, { signal: controller.signal }).catch(() => {});
      }
    }
  }
  async function pruneFunctionInvocations() {
    const invocations = new FunctionInvocations(db);
    while (!controller.signal.aborted) {
      try { await invocations.prune(); }
      catch { console.error('Could not expire Function invocations'); }
      await delay(3600_000, undefined, { signal: controller.signal }).catch(() => {});
    }
  }
  const jobs = [indexing.run(controller.signal, options.indexing), dispatch(), deliverEffects(), syncScenarios(), reviewProcesses(), pruneFunctionInvocations()];
  try { await Promise.all(jobs); }
  catch (error) { if (!controller.signal.aborted) throw error; }
  finally { controller.abort(); await Promise.allSettled(jobs); await db.close(); }
}
