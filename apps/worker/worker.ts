import { randomUUID } from 'node:crypto';
import { setImmediate as nextTurn } from 'node:timers/promises';
import type pg from 'pg';
import { TaskResult,PermissionDenied } from '../../packages/runtime/access.js';
import { BudgetExceededError, Conflict, RateLimitedError, ServiceUnavailable, TimeoutError } from '../../packages/core/identity.js';
import { OutcomeUnknownError } from '../../packages/core/errors.js';
import { foundryEnv } from '../../packages/core/env-compat.js';
import { withOperationTiming } from '../../packages/core/operation-timing.js';
import { profileDatabase, profileSummary, type DatabaseProfile } from '../../packages/core/database-profile.js';
import { Clarification } from '../../packages/runtime/agent.js';
import { Tasks, type Task } from '../../packages/runtime/tasks.js';
import { DeferredExecution } from '../../packages/runtime/scheduled-actions.js';
import { ProviderBudgetExceeded } from '../../packages/runtime/provider-budgets.js';
import { PermanentDeliveryError, RetryableDeliveryError } from '../../packages/runtime/agents-session-bridge.js';
import { DATA_HEALTH_NOTIFY_CHANNEL } from '../../packages/runtime/data-health.js';
import { PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL } from '../../packages/runtime/process-notifications.js';

type TaskLane = 'scheduled' | 'interactive';
type WorkerLane = TaskLane | 'pipeline-sync' | 'workflow-monitor' | 'data-health' | 'data-health-alerts' | 'notification-egress';

function workerBackoffMs(consecutiveErrors: number): number {
  return Math.min(30_000, 250 * (2 ** Math.min(Math.max(0, consecutiveErrors - 1), 7)));
}

export class Worker {
  private inboxDelay?: Promise<number>;
  private readonly controller = new AbortController();
  private readonly waiters = new Set<() => void>();
  private readonly dataHealthAlertWaiters = new Set<() => void>();
  private readonly notificationEgressWaiters = new Set<() => void>();
  private notifications = 0;
  private dataHealthAlertNotifications = 0;
  private notificationEgressNotifications = 0;
  private readonly deadLetterReapIntervalMs: number;
  constructor(
    private readonly tasks: Tasks,
    private readonly agent: { run(task: Task, signal: AbortSignal): Promise<unknown> },
    private readonly schedules?: { promoteOne(): Promise<boolean>; nextDelayMs?: (maxMs?: number) => Promise<number> },
    private readonly scheduledRunner?: { run(task: Task, signal: AbortSignal): Promise<unknown> },
    deadLetterReapIntervalMs = Math.max(100, Number(foundryEnv('TASK_REAP_INTERVAL_MS') ?? 5000) || 5000),
    private readonly pipelineSync?: { tickOne(): Promise<unknown>; nextDelayMs?: (maxMs?: number) => Promise<number> },
    private readonly monitors?: { tickOne(): Promise<boolean> },
    private readonly dataHealth?: {
      tickOne(): Promise<unknown>;
      sweepAlerts?: (signal: AbortSignal) => Promise<{ swept: number } | unknown>;
      checkIntervalMs?: number;
      alertSweepIntervalMs?: number;
    },
    private readonly notificationEgress?: {
      sweepDeliveries: (signal: AbortSignal) => Promise<{ swept: number; delivered?: number; deliveryUnknown?: number; rejected?: number } | unknown>;
      sweepIntervalMs?: number;
    },
    private readonly stagedSqlReaper?: {
      reapExpired(): Promise<unknown>;
      intervalMs?: number;
    },
  ) {
    this.deadLetterReapIntervalMs = deadLetterReapIntervalMs;
  }
  async runOne(lane?: WorkerLane): Promise<boolean> {
    if (lane === 'workflow-monitor') return this.monitors?.tickOne() ?? false;
    if (lane === 'pipeline-sync') {
      return this.runPipelineSyncOne();
    }
    if (lane === 'data-health') {
      return this.runDataHealthOne();
    }
    if (lane === 'data-health-alerts') {
      return this.runDataHealthAlertsOne();
    }
    if (lane === 'notification-egress') {
      return this.runNotificationEgressOne();
    }
    if (await this.runTaskOne(lane)) return true;
    if (lane !== 'interactive' && this.pipelineSync) {
      return this.runPipelineSyncOne();
    }
    return false;
  }
  private async runPipelineSyncOne(): Promise<boolean> {
    if (!this.pipelineSync) return false;
    return Boolean(await this.pipelineSync.tickOne());
  }
  private async runDataHealthOne(): Promise<boolean> {
    if (!this.dataHealth) return false;
    return Boolean(await this.dataHealth.tickOne());
  }
  private async runDataHealthAlertsOne(): Promise<boolean> {
    if (!this.dataHealth?.sweepAlerts) return false;
    const result = await this.dataHealth.sweepAlerts(this.controller.signal);
    if (result && typeof result === 'object' && 'swept' in result) {
      return Number((result as { swept?: unknown }).swept) > 0;
    }
    return Boolean(result);
  }
  private async runNotificationEgressOne(): Promise<boolean> {
    if (!this.notificationEgress) return false;
    const result = await this.notificationEgress.sweepDeliveries(this.controller.signal);
    if (result && typeof result === 'object' && 'swept' in result) {
      return Number((result as { swept?: unknown }).swept) > 0;
    }
    return Boolean(result);
  }
  private async runTaskOne(lane?: TaskLane): Promise<boolean> {
    if (lane !== 'interactive') {
      await this.schedules?.promoteOne();
    }
    const task = await this.tasks.claim(lane);
    if (!task) return false;
    const correlation = { taskId: task.id, workerRunId: randomUUID() };
    const startedAt = new Date().toISOString(), started = performance.now();
    console.info(JSON.stringify({
      event: 'worker_claim', ...correlation, startedAt, taskCreatedAt: task.created_at.toISOString(),
      taskAvailableAt: task.available_at?.toISOString(), taskClaimedAt: task.updated_at.toISOString(),
      queuedMs: task.available_at ? task.updated_at.getTime() - task.available_at.getTime() : undefined,
    }));
    let taskState = 'uncommitted', profile: DatabaseProfile | undefined;
    try {
      taskState = await this.tasks.db.withOwner(task.owner, () => withOperationTiming(correlation,
        () => profileDatabase(measured => { profile = measured; return this.execute(task); })));
    } finally {
      console.info(JSON.stringify({
        event: 'worker_finish', ...correlation, taskState, finishedAt: new Date().toISOString(),
        durationMs: Math.round(performance.now() - started), db: profile && profileSummary(profile),
      }));
    }
    return true;
  }
  private async execute(task: Task) {
    const controller = new AbortController(), signal = AbortSignal.any([controller.signal, this.controller.signal]);
    let renewing: Promise<void> | undefined;
    const timer = setInterval(() => {
      if (!renewing) renewing = this.tasks.renew(task).catch(() => controller.abort()).finally(() => { renewing = undefined; });
    }, 10000);
    timer.unref();
    try {
      if(task.input.scheduledAction&&!this.scheduledRunner)throw new Error('Scheduled Action runner is unavailable');
      const result = await (task.input.scheduledAction?this.scheduledRunner!:this.agent).run(task, signal);
      signal.throwIfAborted();
      await this.tasks.finish(task, 'completed', result instanceof TaskResult ? result.value : result, undefined, result instanceof TaskResult ? result.permissions : []);
      return 'completed';
    } catch (error) {
      if (error instanceof DeferredExecution) return await this.tasks.defer(task, error.until).then(() => 'deferred', () => 'uncommitted');
      // A provider call over its owner's budget waits for the budget instead of failing the task (runtime budget 06.3).
      if (error instanceof ProviderBudgetExceeded) return await this.tasks.postpone(task, error.until).then(() => 'deferred', () => 'uncommitted');
      if (error instanceof RateLimitedError) {
        const until = new Date(Date.now() + Math.max(1, error.retryAfter ?? 1) * 1000).toISOString();
        return await this.tasks.postpone(task, until).then(() => 'deferred', () => 'uncommitted');
      }
      if (error instanceof RetryableDeliveryError) return await this.tasks.postpone(task, error.until, {
        refundAttempt: error.refundAttempt,
        maxCooperativeRefunds: error.maxCooperativeRefunds,
      }).then(() => 'deferred', () => 'uncommitted');
      if (
        this.controller.signal.aborted
        && !(error instanceof PermanentDeliveryError)
        && !(error instanceof Clarification)
      ) {
        return await this.tasks.postpone(task, new Date().toISOString(), { refundAttempt: true }).then(() => 'deferred', () => 'uncommitted');
      }
      const clarification = error instanceof Clarification;
      const state = clarification ? 'input-required' : 'failed';
      if (!clarification) console.error('Inquiry execution failed', error instanceof Error ? error.message : 'Unknown error');
      const isFailClosedLedger = (error instanceof ServiceUnavailable || error instanceof TimeoutError) && error.details?.failClosed === true;
      const safeError = error instanceof Conflict
        || error instanceof PermissionDenied
        || error instanceof PermanentDeliveryError
        || error instanceof BudgetExceededError
        || error instanceof OutcomeUnknownError
        || isFailClosedLedger
        ? error.message
        : 'Execution failed. Check the original operation and configured source before retrying.';
      return await this.tasks.finish(task, state, clarification ? error.choices ?? null : null,
        clarification ? error.message : safeError, clarification ? error.permissions : [],
        clarification ? error.continuation : undefined).then(() => state, () => 'uncommitted');
    } finally { clearInterval(timer); await renewing; }
  }
  async run() {
    const listenDataHealth = Boolean(this.dataHealth?.sweepAlerts);
    const listenNotificationEgress = Boolean(this.notificationEgress);
    let listener: pg.PoolClient | undefined;
    let listenerBroken = true;
    let reconnecting: Promise<void> | undefined;
    let listenerConsecutiveErrors = 0;
    let nextListenerAttemptAt = 0;
    let listenerRetryTimer: ReturnType<typeof setTimeout> | undefined;
    const clearListenerRetryTimer = () => {
      if (listenerRetryTimer) {
        clearTimeout(listenerRetryTimer);
        listenerRetryTimer = undefined;
      }
    };
    const scheduleListenerRetry = () => {
      if (this.controller.signal.aborted || listenerRetryTimer) return;
      const delayMs = Math.max(0, nextListenerAttemptAt - Date.now());
      listenerRetryTimer = setTimeout(() => {
        listenerRetryTimer = undefined;
        ensureListener();
      }, delayMs);
      listenerRetryTimer.unref();
    };
    const connectListener = async () => {
      if (this.controller.signal.aborted) return;
      const prev = listener;
      listener = undefined;
      if (prev) {
        try { prev.release(true); } catch { /* Pool may have already released a broken client on 'error'. */ }
      }
      const client = await this.tasks.db.pool.connect();
      if (this.controller.signal.aborted) {
        try { client.release(); } catch { /* Already released. */ }
        return;
      }
      listener = client;
      listenerBroken = false;
      client.on('notification', (msg) => {
        if (listenDataHealth && msg.channel === DATA_HEALTH_NOTIFY_CHANNEL) {
          this.wakeDataHealthAlerts();
        } else if (listenNotificationEgress && msg.channel === PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL) {
          this.wakeNotificationEgress();
        } else {
          this.wake();
        }
      });
      client.on('error', () => {
        if (listener === client) {
          listenerBroken = true;
          ensureListener();
        }
        this.wake();
        if (listenDataHealth) this.wakeDataHealthAlerts();
        if (listenNotificationEgress) this.wakeNotificationEgress();
      });
      try {
        await client.query('LISTEN eigos_tasks');
        if (listenDataHealth) {
          await client.query(`LISTEN ${DATA_HEALTH_NOTIFY_CHANNEL}`);
        }
        if (listenNotificationEgress) {
          await client.query(`LISTEN ${PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL}`);
        }
        if (this.controller.signal.aborted) {
          if (listener === client) listener = undefined;
          if (!listenerBroken) {
            await client.query('UNLISTEN eigos_tasks').catch(() => {});
            if (listenDataHealth) await client.query(`UNLISTEN ${DATA_HEALTH_NOTIFY_CHANNEL}`).catch(() => {});
            if (listenNotificationEgress) await client.query(`UNLISTEN ${PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL}`).catch(() => {});
          }
          try { client.release(listenerBroken); } catch { /* Already released. */ }
          return;
        }
      } catch (error) {
        if (listener === client) {
          listener = undefined;
          listenerBroken = true;
        }
        try { client.release(true); } catch { /* Already released. */ }
        throw error;
      }
      listenerConsecutiveErrors = 0;
      nextListenerAttemptAt = 0;
      clearListenerRetryTimer();
      this.wake();
      if (listenDataHealth) this.wakeDataHealthAlerts();
      if (listenNotificationEgress) this.wakeNotificationEgress();
    };
    const ensureListener = () => {
      if (!listenerBroken || this.controller.signal.aborted || reconnecting) return;
      if (Date.now() < nextListenerAttemptAt) {
        scheduleListenerRetry();
        return;
      }
      clearListenerRetryTimer();
      reconnecting = connectListener()
        .catch((error) => {
          listenerBroken = true;
          if (!this.controller.signal.aborted) {
            listenerConsecutiveErrors++;
            const backoffMs = workerBackoffMs(listenerConsecutiveErrors);
            nextListenerAttemptAt = Date.now() + backoffMs;
            console.error(JSON.stringify({
              event: 'worker_listener_error',
              consecutiveErrors: listenerConsecutiveErrors,
              backoffMs,
              message: error instanceof Error ? error.message.slice(0, 240) : 'LISTEN reconnect failed',
            }));
            scheduleListenerRetry();
          }
        })
        .finally(() => { reconnecting = undefined; });
    };
    const consumers: Promise<void>[] = [];
    const releaseReaper = this.tasks.registerBackgroundReaper();
    try {
      try {
        await connectListener();
      } catch (error) {
        listenerBroken = true;
        if (!this.controller.signal.aborted) {
          listenerConsecutiveErrors = 1;
          const backoffMs = workerBackoffMs(listenerConsecutiveErrors);
          nextListenerAttemptAt = Date.now() + backoffMs;
          console.error(JSON.stringify({
            event: 'worker_listener_error',
            consecutiveErrors: listenerConsecutiveErrors,
            backoffMs,
            message: error instanceof Error ? error.message.slice(0, 240) : 'Initial LISTEN connection failed',
          }));
          scheduleListenerRetry();
        }
      }
      // Each Worker runs FOUNDRY_WORKER_SLOTS (or legacy EIGOS_WORKER_SLOTS) tasks at once, 4 by default (runtime budget 06.1).
      const slots = Math.max(1, Number(foundryEnv('WORKER_SLOTS') ?? 4) || 4);
      const isListenerHealthy = () => !listenerBroken;
      if (this.schedules && this.scheduledRunner) {
        // Provider-backed scheduled Actions have a slot even when every interactive slot is busy.
        consumers.push(
          this.consume('scheduled', ensureListener, isListenerHealthy),
          ...Array.from({ length: slots }, () => this.consume('interactive', ensureListener, isListenerHealthy)),
        );
      } else {
        consumers.push(...Array.from({ length: slots }, () => this.consume(undefined, ensureListener, isListenerHealthy)));
      }
      if (this.pipelineSync) {
        // Pipeline syncs run on their own dedicated loop so slow data syncs never starve scheduled_actions or interactive tasks.
        consumers.push(this.consumePipelineSync(ensureListener));
      }
      if (this.monitors) consumers.push(this.consumeMonitors());
      if (this.dataHealth) {
        consumers.push(this.consumeDataHealth(ensureListener));
      }
      if (this.dataHealth?.sweepAlerts) {
        consumers.push(this.consumeDataHealthAlerts(ensureListener));
      }
      if (this.notificationEgress) {
        consumers.push(this.consumeNotificationEgress(ensureListener));
      }
      consumers.push(this.reapDeadLettersLoop(ensureListener));
      await Promise.all(consumers);
    } finally {
      this.stop();
      clearListenerRetryTimer();
      await Promise.allSettled(consumers);
      await reconnecting;
      clearListenerRetryTimer();
      releaseReaper();
      if (listener) {
        const active = listener;
        listener = undefined;
        if (!listenerBroken) {
          await active.query('UNLISTEN eigos_tasks').catch(() => {});
          if (listenDataHealth) await active.query(`UNLISTEN ${DATA_HEALTH_NOTIFY_CHANNEL}`).catch(() => {});
          if (listenNotificationEgress) await active.query(`UNLISTEN ${PROCESS_NOTIFICATIONS_NOTIFY_CHANNEL}`).catch(() => {});
        }
        try { active.release(listenerBroken); } catch { /* Already released. */ }
      }
    }
  }
  private waitUntilAbort(delayMs: number): Promise<void> {
    if (this.controller.signal.aborted) return Promise.resolve();
    return new Promise<void>(resolve => {
      const done = () => {
        clearTimeout(timer);
        this.controller.signal.removeEventListener('abort', done);
        resolve();
      };
      const timer = setTimeout(done, delayMs);
      timer.unref();
      this.controller.signal.addEventListener('abort', done, { once: true });
    });
  }
  private async reapDeadLettersLoop(ensureListener?: () => void) {
    const stagedIntervalMs = Math.max(
      1_000,
      this.stagedSqlReaper?.intervalMs
        ?? (Number(foundryEnv('STAGED_SQL_REAP_INTERVAL_MS') ?? 60_000) || 60_000),
    );
    let lastStagedSweepAt = 0;
    while (!this.controller.signal.aborted) {
      ensureListener?.();
      try {
        await this.tasks.reapDeadLetters();
      } catch (error) {
        if (this.controller.signal.aborted) break;
        console.error('Task dead-letter reaper failed', error instanceof Error ? error.message : 'Unknown error');
      }
      if (this.stagedSqlReaper && Date.now() - lastStagedSweepAt >= stagedIntervalMs) {
        lastStagedSweepAt = Date.now();
        try {
          await this.stagedSqlReaper.reapExpired();
        } catch (error) {
          if (this.controller.signal.aborted) break;
          console.error('Staged SQL TTL reaper failed', error instanceof Error ? error.message : 'Unknown error');
        }
      }
      if (this.controller.signal.aborted) break;
      await this.waitUntilAbort(this.deadLetterReapIntervalMs);
    }
  }
  private waitOrWake(delayMs: number, sharedRead?: Promise<number>): Promise<number | undefined> {
    if (this.controller.signal.aborted) return Promise.resolve(undefined);
    return new Promise<number | undefined>(resolve => {
      const done = (delay?: number) => { clearTimeout(timer); this.waiters.delete(wake); resolve(delay); };
      const wake = () => done();
      const timer = setTimeout(wake, delayMs);
      timer.unref();
      this.waiters.add(wake);
      sharedRead?.then(done, wake);
    });
  }
  private waitOrWakeDataHealthAlerts(delayMs: number): Promise<void> {
    if (this.controller.signal.aborted) return Promise.resolve();
    return new Promise<void>(resolve => {
      const wake = () => { clearTimeout(timer); this.dataHealthAlertWaiters.delete(wake); resolve(); };
      const timer = setTimeout(wake, delayMs);
      timer.unref();
      this.dataHealthAlertWaiters.add(wake);
    });
  }
  private waitOrWakeNotificationEgress(delayMs: number): Promise<void> {
    if (this.controller.signal.aborted) return Promise.resolve();
    return new Promise<void>(resolve => {
      const wake = () => { clearTimeout(timer); this.notificationEgressWaiters.delete(wake); resolve(); };
      const timer = setTimeout(wake, delayMs);
      timer.unref();
      this.notificationEgressWaiters.add(wake);
    });
  }
  private async nextInboxDelay(seen: number) {
    const started = Date.now();
    let delay: number;
    if (!this.inboxDelay) {
      // Batch empty claims from this turn only. Close the batch before SQL
      // starts: later claims may have seen a postponement without NOTIFY.
      this.inboxDelay = nextTurn().then(() => {
        if (seen !== this.notifications || this.controller.signal.aborted) return 0;
        this.inboxDelay = undefined;
        return this.tasks.nextInboxDelay();
      });
      delay = await this.inboxDelay;
    } else {
      // Only the owner backs off on a failed read. Peers use their own
      // connections on failure or after the minimum poll interval.
      const shared = await this.waitOrWake(10, this.inboxDelay);
      if (seen !== this.notifications || this.controller.signal.aborted) return 0;
      delay = shared ?? await this.tasks.nextInboxDelay();
    }
    // Keep the independent five-second fallback for expired leases and
    // non-conversation tasks even when batching takes time.
    return Math.min(delay, Math.max(10, 5000 - (Date.now() - started)));
  }
  private async consume(lane?: TaskLane, ensureListener?: () => void, isListenerHealthy?: () => boolean) {
    let consecutiveErrors = 0;
    while (!this.controller.signal.aborted) {
      ensureListener?.();
      const seen = this.notifications;
      try {
        if (await this.runTaskOne(lane)) {
          consecutiveErrors = 0;
          continue;
        }
        consecutiveErrors = 0;
        if (seen !== this.notifications || this.controller.signal.aborted) continue;
        const delayMs = lane === 'scheduled'
          ? (this.schedules?.nextDelayMs ? await this.schedules.nextDelayMs(isListenerHealthy?.() ? 5000 : 1000) : 1000)
          : await this.nextInboxDelay(seen);
        if (seen !== this.notifications || this.controller.signal.aborted) continue;
        await this.waitOrWake(delayMs);
      } catch (error) {
        if (this.controller.signal.aborted) break;
        consecutiveErrors++;
        const backoffMs = workerBackoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'worker_consume_error',
          lane: lane ?? 'default',
          consecutiveErrors,
          backoffMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown worker error',
        }));
        await this.waitOrWake(backoffMs);
      }
    }
  }
  private async consumeMonitors() {
    while (!this.controller.signal.aborted) {
      try {
        if (await this.runOne('workflow-monitor')) continue;
      } catch {
        console.error('Workflow monitor observation failed, retry scheduled');
      }
      if (!this.controller.signal.aborted) await this.waitOrWake(5000);
    }
  }
  private async consumePipelineSync(ensureListener?: () => void) {
    let consecutiveErrors = 0;
    while (!this.controller.signal.aborted) {
      ensureListener?.();
      try {
        const ran = await this.runPipelineSyncOne();
        consecutiveErrors = 0;
        if (ran) continue;
        const delayMs = this.pipelineSync?.nextDelayMs ? await this.pipelineSync.nextDelayMs(5000) : 1000;
        await this.waitOrWake(delayMs);
      } catch (error) {
        if (this.controller.signal.aborted) break;
        consecutiveErrors++;
        const backoffMs = workerBackoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'worker_pipeline_sync_error',
          consecutiveErrors,
          backoffMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown pipeline sync error',
        }));
        await this.waitOrWake(backoffMs);
      }
    }
  }
  private async consumeDataHealth(ensureListener?: () => void) {
    const idleMs = Math.max(100, this.dataHealth?.checkIntervalMs ?? 5000);
    let consecutiveErrors = 0;
    while (!this.controller.signal.aborted) {
      ensureListener?.();
      try {
        const ran = await this.runDataHealthOne();
        consecutiveErrors = 0;
        if (ran) continue;
        await this.waitUntilAbort(idleMs);
      } catch (error) {
        if (this.controller.signal.aborted) break;
        consecutiveErrors++;
        const backoffMs = workerBackoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'worker_data_health_error',
          consecutiveErrors,
          backoffMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown data health error',
        }));
        await this.waitUntilAbort(backoffMs);
      }
    }
  }
  private async consumeDataHealthAlerts(ensureListener?: () => void) {
    const fallbackMs = Math.max(100, this.dataHealth?.alertSweepIntervalMs ?? 15_000);
    let consecutiveErrors = 0;
    while (!this.controller.signal.aborted) {
      ensureListener?.();
      const seen = this.dataHealthAlertNotifications;
      try {
        const result = await this.dataHealth!.sweepAlerts!(this.controller.signal);
        const stats = result && typeof result === 'object'
          ? (result as {
              swept?: unknown;
              delivered?: unknown;
              unknown?: unknown;
              rejected?: unknown;
              errors?: unknown;
            })
          : undefined;
        const swept = stats && 'swept' in stats ? Number(stats.swept) || 0 : (result ? 1 : 0);
        const hasDetailedStats = Boolean(
          stats && ('delivered' in stats || 'unknown' in stats || 'rejected' in stats || 'errors' in stats),
        );
        const unresolved = stats ? (Number(stats.unknown) || 0) + (Number(stats.errors) || 0) : 0;
        const progressed = stats ? (Number(stats.delivered) || 0) + (Number(stats.rejected) || 0) : swept;
        if (unresolved > 0) {
          consecutiveErrors++;
          const backoffMs = Math.min(fallbackMs, workerBackoffMs(consecutiveErrors));
          // Notifications wake idle sweeps, but must not accelerate unresolved retries.
          await this.waitUntilAbort(backoffMs);
          continue;
        }
        consecutiveErrors = 0;
        if (swept > 0 && (!hasDetailedStats || progressed > 0)) continue;
        if (seen !== this.dataHealthAlertNotifications || this.controller.signal.aborted) continue;
        await this.waitOrWakeDataHealthAlerts(fallbackMs);
      } catch (error) {
        if (this.controller.signal.aborted) break;
        consecutiveErrors++;
        const backoffMs = workerBackoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'worker_data_health_alert_sweep_error',
          consecutiveErrors,
          backoffMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown data health alert sweep error',
        }));
        await this.waitUntilAbort(backoffMs);
      }
    }
  }
  private async consumeNotificationEgress(ensureListener?: () => void) {
    const fallbackMs = Math.max(100, this.notificationEgress?.sweepIntervalMs ?? 15_000);
    let consecutiveErrors = 0;
    while (!this.controller.signal.aborted) {
      ensureListener?.();
      const seen = this.notificationEgressNotifications;
      try {
        const result = await this.notificationEgress!.sweepDeliveries(this.controller.signal);
        const stats = result && typeof result === 'object'
          ? (result as { swept?: unknown; delivered?: unknown; deliveryUnknown?: unknown; rejected?: unknown })
          : undefined;
        const swept = stats && 'swept' in stats ? Number(stats.swept) || 0 : (result ? 1 : 0);
        const unresolved = stats ? Number(stats.deliveryUnknown) || 0 : 0;
        const progressed = stats ? (Number(stats.delivered) || 0) + (Number(stats.rejected) || 0) : swept;
        if (unresolved > 0) {
          consecutiveErrors++;
          const backoffMs = Math.min(fallbackMs, workerBackoffMs(consecutiveErrors));
          // As in the alert lane, only shutdown may interrupt an unresolved retry delay.
          await this.waitUntilAbort(backoffMs);
          continue;
        }
        consecutiveErrors = 0;
        if (swept > 0 && progressed > 0) continue;
        if (seen !== this.notificationEgressNotifications || this.controller.signal.aborted) continue;
        await this.waitOrWakeNotificationEgress(fallbackMs);
      } catch (error) {
        if (this.controller.signal.aborted) break;
        consecutiveErrors++;
        const backoffMs = workerBackoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'worker_notification_egress_sweep_error',
          consecutiveErrors,
          backoffMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown notification egress sweep error',
        }));
        await this.waitUntilAbort(backoffMs);
      }
    }
  }
  private wake() {
    this.notifications++;
    this.inboxDelay = undefined;
    for (const waiter of this.waiters) waiter();
  }
  private wakeDataHealthAlerts() {
    this.dataHealthAlertNotifications++;
    for (const waiter of this.dataHealthAlertWaiters) waiter();
  }
  private wakeNotificationEgress() {
    this.notificationEgressNotifications++;
    for (const waiter of this.notificationEgressWaiters) waiter();
  }
  stop() { this.controller.abort(); this.wake(); this.wakeDataHealthAlerts(); this.wakeNotificationEgress(); }
}
