import { setTimeout as delay } from 'node:timers/promises';
import type pg from 'pg';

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
  const raw = explicit ?? (process.env.EIGOS_AUTOMATION_CONCURRENCY
    ? Number.parseInt(process.env.EIGOS_AUTOMATION_CONCURRENCY, 10) : 1);
  if (!Number.isFinite(raw) || raw < 1) return 1;
  return Math.min(32, Math.floor(raw));
}

/**
 * Runs Scenario cleanup, each scan and workflow execution in separate loops, so a slow run does not delay rule
 * discovery and a slow consumer does not delay the others. Runs stay durable rows claimed with leases; a productive
 * scan or a PostgreSQL `LISTEN eigos_automation` notification wakes idle runners, and `LISTEN eigos_changes` wakes
 * idle change consumers immediately after committed edits while polling remains as a fallback.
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
    listener = undefined;
    if (prev) {
      await prev.query(`UNLISTEN ${channel}`).catch(() => {});
      if (changeChannel !== channel) await prev.query(`UNLISTEN ${changeChannel}`).catch(() => {});
      prev.release(true);
    }
    const client = await parts.pool.connect();
    listenerError = false;
    client.on('notification', msg => {
      if (msg.channel === changeChannel) wakeScans(msg.payload);
      else wakeAll();
    });
    client.on('error', () => { listenerError = true; wakeAll(); wakeScans(); });
    await client.query(`LISTEN ${channel}`);
    if (changeChannel !== channel) await client.query(`LISTEN ${changeChannel}`);
    listener = client;
  };
  const ensureListener = () => {
    if (!parts.pool || !listenerError || stopped.aborted || reconnecting) return;
    reconnecting = connectListener()
      .catch(() => { listenerError = true; })
      .finally(() => { reconnecting = undefined; });
  };
  if (parts.pool) await connectListener();
  async function cleanup() {
    while (!stopped.aborted) {
      ensureListener();
      const cleaned = await parts.cleanup();
      await pause(cleaned.more ? Math.min(1000, idleMs) : 60000);
    }
  }
  async function scan(scanOne: (notifiedAt?: string) => Promise<boolean>) {
    while (!stopped.aborted) {
      ensureListener();
      const seen = changeSeq;
      if (await scanOne(lastChangeAt)) { wakeAll(); continue; }
      if (seen === changeSeq) await scanIdle();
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
      if (changeChannel !== channel) await listener.query(`UNLISTEN ${changeChannel}`).catch(() => {});
      listener.release(listenerError);
    }
  }
  if (failure) throw failure.error;
}
