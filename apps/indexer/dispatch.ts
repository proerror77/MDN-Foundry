import { setTimeout as delay } from 'node:timers/promises';
import type pg from 'pg';
import { foundryEnv } from '../../packages/core/env-compat.js';

/** The Indexer's automation work: Scenario cleanup, rule scans and durable workflow runs. */
export interface AutomationDispatch {
  /** Removes expired Scenario state and reports whether more remains. */
  cleanup(): Promise<{ more: boolean }>;
  /** Independent change consumers; each scan reports whether it found work and receives the latest PG commit-wake timestamp when woken by `eigos_changes`. */
  scans: readonly ((notifiedAt?: string) => Promise<boolean>)[];
  /** Claims and executes one durable workflow run, reporting whether one was claimed. */
  run(signal: AbortSignal): Promise<boolean>;
  /** Optional PostgreSQL pool for LISTEN wakeup notifications on `eigos_automation`. */
  pool?: Pick<pg.Pool, 'connect'>;
}

export interface AutomationDispatchOptions {
  /** Number of concurrent workflow runner loops (default 1, or EIGOS_AUTOMATION_CONCURRENCY). */
  concurrency?: number;
  /** PostgreSQL LISTEN channel name for workflow wakes (default 'eigos_automation'). */
  channel?: string;
  /** PostgreSQL LISTEN channel name for committed change-feed wakes (default 'eigos_changes'). */
  changeChannel?: string;
}

function configuredConcurrency(explicit?: number): number {
  const envVal = foundryEnv('AUTOMATION_CONCURRENCY');
  const raw = explicit ?? (envVal
    ? Number.parseInt(envVal, 10) : 1);
  if (!Number.isFinite(raw) || raw < 1) return 1;
  return Math.min(32, Math.floor(raw));
}

/**
 * Runs Scenario cleanup, each scan and workflow execution in separate loops, so a slow run does not delay rule
 * discovery and a slow consumer does not delay the others. Runs stay durable rows claimed with leases; a productive
 * scan or a PostgreSQL `LISTEN eigos_automation` notification wakes idle runners, and `LISTEN eigos_changes` wakes
 * idle change consumers immediately after committed edits while polling remains as a fallback.
 * Each loop isolates transient errors with bounded exponential backoff so a temporary DB failure does not crash
 * the Indexer.
 */
export async function dispatchAutomation(
  parts: AutomationDispatch,
  signal: AbortSignal,
  idleMs = 1000,
  options: AutomationDispatchOptions = {},
) {
  const stop = new AbortController(), stopped = AbortSignal.any([signal, stop.signal]);
  const concurrency = configuredConcurrency(options.concurrency);
  const channel = options.channel ?? 'eigos_automation';
  const changeChannel = options.changeChannel ?? 'eigos_changes';
  if (!/^[a-z0-9_]+$/.test(channel) || !/^[a-z0-9_]+$/.test(changeChannel)) throw new Error('Invalid automation notification channel');
  let found = 0;
  let changeSeq = 0;
  let lastChangeAt: string | undefined;
  const waiters = new Set<() => void>();
  const scanWaiters = new Set<() => void>();
  const wakeAll = () => {
    found++;
    for (const wake of [...waiters]) wake();
  };
  const wakeScans = (payload?: string) => {
    changeSeq++;
    lastChangeAt = payload && !Number.isNaN(Date.parse(payload)) ? payload : new Date().toISOString();
    for (const wake of [...scanWaiters]) wake();
  };
  const waitWith = (set: Set<() => void>, ms: number) => new Promise<void>(resolve => {
    if (stopped.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      stopped.removeEventListener('abort', done);
      set.delete(done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    stopped.addEventListener('abort', done, { once: true });
    set.add(done);
  });
  const runnerIdle = () => waitWith(waiters, idleMs);
  const scanIdle = () => waitWith(scanWaiters, idleMs);
  const pause = (ms: number) => delay(ms, undefined, { signal: stopped }).catch(() => {});
  let listener: pg.PoolClient | undefined;
  let listenerError = false;
  let reconnecting: Promise<void> | undefined;
  const connectListener = async () => {
    if (!parts.pool || stopped.aborted) return;
    const prev = listener;
    const prevBroken = listenerError;
    listener = undefined;
    if (prev) {
      if (!prevBroken) {
        await prev.query(`UNLISTEN ${channel}`).catch(() => {});
        if (changeChannel !== channel) await prev.query(`UNLISTEN ${changeChannel}`).catch(() => {});
      }
      try { prev.release(true); } catch { /* Pool may have already released a broken client on 'error'. */ }
    }
    const client = await parts.pool.connect();
    if (stopped.aborted) {
      try { client.release(); } catch { /* Already released. */ }
      return;
    }
    listener = client;
    listenerError = false;
    client.on('notification', msg => {
      if (msg.channel === changeChannel) wakeScans(msg.payload);
      else wakeAll();
    });
    client.on('error', () => {
      if (listener === client) {
        listenerError = true;
      }
      wakeAll();
      wakeScans();
    });
    try {
      await client.query(`LISTEN ${channel}`);
      if (changeChannel !== channel) await client.query(`LISTEN ${changeChannel}`);
      if (stopped.aborted) {
        if (listener === client) listener = undefined;
        if (!listenerError) {
          await client.query(`UNLISTEN ${channel}`).catch(() => {});
          if (changeChannel !== channel) await client.query(`UNLISTEN ${changeChannel}`).catch(() => {});
        }
        try { client.release(listenerError); } catch { /* Already released. */ }
        return;
      }
    } catch (error) {
      if (listener === client) {
        listener = undefined;
        listenerError = true;
      }
      try { client.release(true); } catch { /* Already released. */ }
      throw error;
    }
  };
  const ensureListener = () => {
    if (!parts.pool || !listenerError || stopped.aborted || reconnecting) return;
    reconnecting = connectListener()
      .catch(() => { listenerError = true; })
      .finally(() => { reconnecting = undefined; });
  };
  const backoffMs = (errors: number) => Math.min(30_000, 250 * (2 ** Math.min(Math.max(0, errors - 1), 7)));
  async function cleanup() {
    let consecutiveErrors = 0;
    while (!stopped.aborted) {
      ensureListener();
      try {
        const cleaned = await parts.cleanup();
        consecutiveErrors = 0;
        await pause(cleaned.more ? Math.min(1000, idleMs) : 60000);
      } catch (error) {
        if (stopped.aborted) break;
        consecutiveErrors++;
        const waitMs = backoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'automation_cleanup_error',
          consecutiveErrors,
          backoffMs: waitMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown cleanup error',
        }));
        await pause(waitMs);
      }
    }
  }
  async function scan(scanOne: (notifiedAt?: string) => Promise<boolean>, index: number) {
    let consecutiveErrors = 0;
    while (!stopped.aborted) {
      ensureListener();
      const seen = changeSeq;
      try {
        const foundWork = await scanOne(lastChangeAt);
        consecutiveErrors = 0;
        if (foundWork) { wakeAll(); continue; }
        if (seen === changeSeq) await scanIdle();
      } catch (error) {
        if (stopped.aborted) break;
        consecutiveErrors++;
        const waitMs = backoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'automation_scan_error',
          scanIndex: index,
          consecutiveErrors,
          backoffMs: waitMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown scan error',
        }));
        await pause(waitMs);
      }
    }
  }
  async function run() {
    let consecutiveErrors = 0;
    while (!stopped.aborted) {
      const seen = found;
      try {
        // The process signal, not a sibling failure, interrupts a run already in progress.
        const ran = await parts.run(signal);
        consecutiveErrors = 0;
        if (ran) continue;
        if (seen === found) await runnerIdle();
      } catch (error) {
        if (stopped.aborted) break;
        consecutiveErrors++;
        const waitMs = backoffMs(consecutiveErrors);
        console.error(JSON.stringify({
          event: 'automation_run_error',
          consecutiveErrors,
          backoffMs: waitMs,
          message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown workflow runner error',
        }));
        await pause(waitMs);
      }
    }
  }
  let failure: { error: unknown } | undefined;
  const settle = (loop: Promise<void>) => loop.catch(error => { failure ??= { error }; stop.abort(); });
  try {
    if (parts.pool) {
      try {
        await connectListener();
      } catch (error) {
        listenerError = true;
        console.error(JSON.stringify({
          event: 'automation_listener_error',
          message: error instanceof Error ? error.message.slice(0, 240) : 'Initial LISTEN connection failed',
        }));
      }
    }
    const runners = Array.from({ length: concurrency }, () => settle(run()));
    await Promise.all([settle(cleanup()), ...parts.scans.map((scanOne, index) => settle(scan(scanOne, index))), ...runners]);
  } finally {
    stop.abort();
    await reconnecting;
    if (listener) {
      const active = listener;
      listener = undefined;
      if (!listenerError) {
        await active.query(`UNLISTEN ${channel}`).catch(() => {});
        if (changeChannel !== channel) await active.query(`UNLISTEN ${changeChannel}`).catch(() => {});
      }
      try { active.release(listenerError); } catch { /* Already released. */ }
    }
  }
  if (failure) throw failure.error;
}
