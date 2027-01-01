import { AsyncResource } from 'node:async_hooks';
import { pathToFileURL } from 'node:url';
import { Worker } from 'node:worker_threads';
import { z } from 'zod';
import { InvalidInput, ServiceUnavailable } from '../../packages/core/identity.js';
import { actionCallSchema } from '../../packages/ontology/invocation.js';
import type { Query } from '../../packages/runtime/objects.js';
import { querySchema } from '../../packages/runtime/query-contract.js';

export const codeModeInput = z.strictObject({
  code: z.string().trim().min(1).max(12_000),
});

export const codeModeActionCall = actionCallSchema.safeExtend({ scenarioId: z.never().optional() });

const defaultMaxRuns = 8;
const defaultMaxRunsPerOwner = 2;
const defaultMaxWarmWorkers = 4;
const defaultDeadlineMs = 8_000;
const maxQueries = 12;
const maxPageBytes = 128 * 1024, maxReadBytes = 512 * 1024, maxResultBytes = 64 * 1024;
function resolveWorkerUrl(): URL {
  const envWorker = process.env.FOUNDRY_CODE_MODE_WORKER_PATH?.trim();
  if (envWorker) return pathToFileURL(envWorker);
  if (typeof import.meta !== 'undefined' && typeof import.meta.url === 'string' && import.meta.url) {
    return new URL(import.meta.url.endsWith('.ts') ? './code-mode-worker.ts' : './code-mode-worker.js', import.meta.url);
  }
  throw new ServiceUnavailable('Code Mode worker path is not configured (set FOUNDRY_CODE_MODE_WORKER_PATH)');
}

export interface CodeModeOptions {
  maxRuns?: number;
  maxRunsPerOwner?: number;
  maxWarmWorkers?: number;
  deadlineMs?: number;
}

export interface CodeModeExecuteOptions {
  owner?: string;
}

type WorkerMessage =
  | { kind: 'request'; runId: number; operation: string; id: number; input: string }
  | { kind: 'invalid'; runId: number; message: string }
  | { kind: 'result'; runId: number; value: string }
  | { kind: 'cancelled'; runId: number };

function parseInput<T>(input: string, schema: z.ZodType<T>, label: string): T {
  if (Buffer.byteLength(input) > 16_384) throw new InvalidInput(label + ' input is too large');
  let args: unknown;
  try { args = JSON.parse(input); }
  catch { throw new InvalidInput(label + ' requires an object'); }
  const parsed = schema.safeParse(args);
  if (!parsed.success) {
    const issue = parsed.error.issues[0]!;
    const path = issue.path.length ? ' (' + issue.path.join('.') + ')' : '';
    throw new InvalidInput(`${label}${path}: ${issue.message.slice(0, 180)}`);
  }
  return parsed.data;
}

export class CodeMode {
  private running = 0;
  private readonly ownerRunning = new Map<string, number>();
  private readonly idleWorkers: Worker[] = [];
  private nextRunId = 0;
  private closed = false;
  private readonly maxRuns: number;
  private readonly maxRunsPerOwner: number;
  private readonly maxWarmWorkers: number;
  private readonly deadlineMs: number;

  constructor(options: CodeModeOptions = {}) {
    this.maxRuns = Math.max(1, options.maxRuns ?? defaultMaxRuns);
    this.maxRunsPerOwner = Math.max(1, options.maxRunsPerOwner ?? defaultMaxRunsPerOwner);
    this.maxWarmWorkers = Math.max(0, options.maxWarmWorkers ?? defaultMaxWarmWorkers);
    this.deadlineMs = Math.max(100, options.deadlineMs ?? defaultDeadlineMs);
  }

  private acquireWorker(): Worker {
    while (this.idleWorkers.length > 0) {
      const worker = this.idleWorkers.pop()!;
      worker.removeAllListeners('error');
      worker.removeAllListeners('exit');
      worker.ref();
      return worker;
    }
    const workerUrl = resolveWorkerUrl();
    return new Worker(workerUrl, {
      env: {},
      execArgv: workerUrl.pathname.endsWith('.ts') ? ['--experimental-strip-types'] : [],
      resourceLimits: { maxOldGenerationSizeMb: 64, stackSizeMb: 2 },
    });
  }

  private releaseHealthyWorker(worker: Worker) {
    if (this.closed || this.idleWorkers.length >= this.maxWarmWorkers) {
      void worker.terminate();
      return;
    }
    const evict = () => {
      const idx = this.idleWorkers.indexOf(worker);
      if (idx >= 0) this.idleWorkers.splice(idx, 1);
    };
    worker.once('error', evict);
    worker.once('exit', evict);
    worker.unref();
    this.idleWorkers.push(worker);
  }

  async close(): Promise<void> {
    this.closed = true;
    const workers = this.idleWorkers.splice(0);
    await Promise.allSettled(workers.map(worker => worker.terminate()));
  }

  async execute(
    code: string,
    query: (input: Query) => Promise<unknown>,
    signal: AbortSignal,
    stageAction?: (action: z.infer<typeof codeModeActionCall>) => void,
    options?: CodeModeExecuteOptions,
  ): Promise<unknown> {
    signal.throwIfAborted();
    const owner = options?.owner;
    if (owner !== undefined && (this.ownerRunning.get(owner) ?? 0) >= this.maxRunsPerOwner) {
      throw new ServiceUnavailable('Code Mode per-account concurrency limit reached. Retry or use query_ontology.');
    }
    if (this.running >= this.maxRuns) {
      throw new ServiceUnavailable('Code Mode is busy. Retry or use query_ontology.');
    }
    this.running++;
    if (owner !== undefined) {
      this.ownerRunning.set(owner, (this.ownerRunning.get(owner) ?? 0) + 1);
    }

    const runId = ++this.nextRunId;
    const worker = this.acquireWorker();
    let open = true;
    let workerSettledCleanly = false;
    let queries = 0, actionRequested = false, completed = 0, bytes = 0;
    const inFlight = new Set<Promise<void>>();

    const recycleOrTerminate = async () => {
      if (workerSettledCleanly) {
        this.releaseHealthyWorker(worker);
        return;
      }
      const cancelled = await new Promise<boolean>(resolve => {
        let settled = false;
        const done = (ok: boolean) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          worker.off('message', onMsg);
          worker.off('error', onBad);
          worker.off('exit', onBad);
          resolve(ok);
        };
        const onMsg = (msg: WorkerMessage) => {
          if (msg.runId === runId && (msg.kind === 'cancelled' || msg.kind === 'result' || msg.kind === 'invalid')) {
            done(true);
          }
        };
        const onBad = () => done(false);
        const timer = setTimeout(() => done(false), 100);
        timer.unref();
        worker.on('message', onMsg);
        worker.once('error', onBad);
        worker.once('exit', onBad);
        try {
          worker.postMessage({ kind: 'cancel', runId });
        } catch {
          done(false);
        }
      });
      if (cancelled) {
        this.releaseHealthyWorker(worker);
      } else {
        await worker.terminate().catch(() => {});
      }
    };

    try {
      return await new Promise<unknown>((resolve, reject) => {
        const end = (error?: unknown, value?: unknown) => {
          if (!open) return;
          open = false;
          clearTimeout(timeout);
          signal.removeEventListener('abort', abort);
          worker.off('message', onMessage);
          worker.off('error', unavailable);
          worker.off('exit', unavailable);
          if (error !== undefined) reject(error);
          else resolve(value);
        };
        const abort = () => end(signal.reason);
        const timeout = setTimeout(
          () => end(new InvalidInput('Code Mode timed out. Reduce the query or use query_ontology.')),
          this.deadlineMs,
        );
        signal.addEventListener('abort', abort, { once: true });
        const unavailable = () => end(new ServiceUnavailable('Code Mode runner stopped. Retry or use query_ontology.'));
        // A pooled worker emits in its creator's context. Bind reads to this call.
        const onMessage = AsyncResource.bind((message: WorkerMessage) => {
          if (!open || message.runId !== runId || message.kind === 'cancelled') return;
          if (message.kind === 'invalid') {
            workerSettledCleanly = true;
            return end(new InvalidInput('Code Mode program: ' + message.message));
          }
          if (message.kind === 'result') {
            workerSettledCleanly = true;
            const issued = queries + Number(actionRequested);
            if (!issued || completed !== issued) {
              return end(new InvalidInput('Await all queries and staged Actions before returning the result'));
            }
            if (Buffer.byteLength(message.value) > maxResultBytes) {
              return end(new InvalidInput('Code Mode result is too large. Return fewer fields or rows.'));
            }
            try { end(undefined, JSON.parse(message.value)); }
            catch { end(new InvalidInput('Return a JSON value')); }
            return;
          }
          const writing = message.operation === 'action';
          if (writing) {
            if (!stageAction || actionRequested) {
              return end(new InvalidInput('Only one Action can be staged in a write execution'));
            }
            actionRequested = true;
          } else if (message.operation !== 'query' || ++queries > maxQueries) {
            return end(new InvalidInput('Code Mode allows up to 12 queries per execution'));
          }
          const index = queries;
          // Dispatch read-only queries concurrently so guest `Promise.all([query(a), query(b)])` runs in parallel.
          const task = (async () => {
            if (!open) return;
            let result: unknown;
            if (writing) {
              stageAction!(parseInput(message.input, codeModeActionCall, 'Code Mode Action'));
              result = { staged: true };
            } else {
              result = await query(parseInput(message.input, querySchema, 'Code Mode query ' + index));
            }
            if (!open) return;
            const value = JSON.stringify(result);
            const size = Buffer.byteLength(value);
            bytes += size;
            if (size > maxPageBytes || bytes > maxReadBytes) {
              throw new InvalidInput('Code Mode read budget exceeded. Use select or a smaller limit.');
            }
            completed++;
            worker.postMessage({ kind: 'response', runId, id: message.id, value });
          })().catch(error => end(error));
          inFlight.add(task);
          void task.finally(() => inFlight.delete(task));
        });
        worker.on('error', unavailable);
        worker.once('exit', unavailable);
        worker.on('message', onMessage);
        worker.postMessage({
          kind: 'run',
          runId,
          code,
          writable: stageAction !== undefined,
          deadlineMs: this.deadlineMs,
        });
      });
    } finally {
      // Keep capacity occupied until any already-started database read and worker cleanup settle.
      void Promise.allSettled([recycleOrTerminate(), ...inFlight]).then(() => {
        this.running--;
        if (owner !== undefined) {
          const next = (this.ownerRunning.get(owner) ?? 1) - 1;
          if (next <= 0) this.ownerRunning.delete(owner);
          else this.ownerRunning.set(owner, next);
        }
      });
    }
  }
}
