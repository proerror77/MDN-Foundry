import { setTimeout as delay } from 'node:timers/promises';
import type pg from 'pg';

/** The Indexer's automation work: Scenario cleanup, rule scans and durable workflow runs. */
export interface AutomationDispatch {
  /** Removes expired Scenario state and reports whether more remains. */
  cleanup(): Promise<{ more: boolean }>;
  /** Independent change consumers; each scan reports whether it found work. */
  scans: readonly (() => Promise<boolean>)[];
  /** Claims and executes one durable workflow run, reporting whether one was claimed. */
  run(signal: AbortSignal): Promise<boolean>;
  /** Optional PostgreSQL pool for LISTEN wakeup notifications on `eigos_automation`. */
  pool?: Pick<pg.Pool, 'connect'>;
}

export interface AutomationDispatchOptions {
  /** Number of concurrent workflow runner loops (default 1, or EIGOS_AUTOMATION_CONCURRENCY). */
  concurrency?: number;
  /** PostgreSQL LISTEN channel name (default 'eigos_automation'). */
  channel?: string;
}

function configuredConcurrency(explicit?: number): number {
  const raw = explicit ?? (process.env.EIGOS_AUTOMATION_CONCURRENCY
    ? Number.parseInt(process.env.EIGOS_AUTOMATION_CONCURRENCY, 10) : 1);
  if (!Number.isFinite(raw) || raw < 1) return 1;
  return Math.min(32, Math.floor(raw));
}

/**
 * Runs Scenario cleanup, each scan and workflow execution in separate loops, so a slow run does not delay rule
 * discovery and a slow consumer does not delay the others. Runs stay durable rows claimed with leases; a productive
 * scan or a PostgreSQL `LISTEN eigos_automation` notification wakes idle runners while polling remains as a fallback.
 * If any loop fails, the others stop after their current step and the first error is reported.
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
  if (!/^[a-z0-9_]+$/.test(channel)) throw new Error('Invalid automation notification channel');
  let found = 0;
  const waiters = new Set<() => void>();
  const wakeAll = () => {
    found++;
    for (const wake of [...waiters]) wake();
  };
  const runnerIdle = () => new Promise<void>(resolve => {
    if (stopped.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      stopped.removeEventListener('abort', done);
      waiters.delete(done);
      resolve();
    };
    const timer = setTimeout(done, idleMs);
    stopped.addEventListener('abort', done, { once: true });
    waiters.add(done);
  });
  const pause = (ms: number) => delay(ms, undefined, { signal: stopped }).catch(() => {});
  let listener: pg.PoolClient | undefined;
  let listenerError = false;
  if (parts.pool) {
    listener = await parts.pool.connect();
    listener.on('notification', () => wakeAll());
    listener.on('error', () => { listenerError = true; wakeAll(); });
    await listener.query(`LISTEN ${channel}`);
  }
  async function cleanup() {
    while (!stopped.aborted) {
      const cleaned = await parts.cleanup();
      await pause(cleaned.more ? Math.min(1000, idleMs) : 60000);
    }
  }
  async function scan(scanOne: () => Promise<boolean>) {
    while (!stopped.aborted) {
      if (await scanOne()) wakeAll();
      else await pause(idleMs);
    }
  }
  async function run() {
    while (!stopped.aborted) {
      const seen = found;
      // The process signal, not a sibling failure, interrupts a run already in progress.
      if (await parts.run(signal)) continue;
      if (seen === found) await runnerIdle();
    }
  }
  let failure: { error: unknown } | undefined;
  const settle = (loop: Promise<void>) => loop.catch(error => { failure ??= { error }; stop.abort(); });
  try {
    const runners = Array.from({ length: concurrency }, () => settle(run()));
    await Promise.all([settle(cleanup()), ...parts.scans.map(scanOne => settle(scan(scanOne))), ...runners]);
  } finally {
    if (listener) {
      await listener.query(`UNLISTEN ${channel}`).catch(() => {});
      listener.release(listenerError);
    }
  }
  if (failure) throw failure.error;
}
