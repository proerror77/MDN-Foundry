import { MachineryExecution } from '../../packages/runtime/machinery-execution.js';
import { MachineryWatchPlanner } from '../../packages/runtime/machinery-watch.js';
import { FunctionInvocations } from '../../packages/runtime/function-invocations.js';
import type { Installation } from '../../packages/runtime/installation.js';
import { checkInstallation, openInstallation } from '../../packages/runtime/open-installation.js';
import { ObservationInterests } from '../../packages/runtime/observation-interests.js';
import { ProcessNotifications } from '../../packages/runtime/process-notifications.js';
import { setTimeout as delay } from 'node:timers/promises';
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
  const idle = () => delay(1000, undefined, { signal: controller.signal }).catch(() => {});
  const backoff = (errors: number) => Math.min(30_000, 250 * (2 ** Math.min(Math.max(0, errors - 1), 7)));
  async function deliverEffects() {
    let consecutiveErrors = 0;
    while (!controller.signal.aborted) {
      try {
        const ran = await effects.runOne(controller.signal);
        consecutiveErrors = 0;
        if (!ran) await idle();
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
      (since) => automation.scanObjectRules(since),
      (since) => automation.scanProcessRules(since),
      (since) => subscriptions.scanOne(since),
      (since) => semanticIndexer.scanOne(since),
      () => notifications.deliverOne(),
      () => scenarios.syncOne(metadata),
    ],
    run: signal => automation.runOne(signal),
    pool: db.pool,
  }, controller.signal);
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
  const jobs = [indexing.run(controller.signal, options.indexing), dispatch(), deliverEffects(), reviewProcesses(), pruneFunctionInvocations()];
  try { await Promise.all(jobs); }
  catch (error) { if (!controller.signal.aborted) throw error; }
  finally { controller.abort(); await Promise.allSettled(jobs); await db.close(); }
}
