import { spawn, type ChildProcess } from 'node:child_process';
import { createHash } from 'node:crypto';
import { chmodSync, lstatSync, mkdirSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createInterface } from 'node:readline';
import { foundryEnv } from '../core/env-compat.js';

/**
 * Client of the function host (`function-host/`, F1). The host runs Functions compiled to WebAssembly components of
 * the world `eigos:function/handler@0.2.0`, one fresh instance per call, within the limits each call gives.
 */

/** Limits of one call. The host refuses a call that asks for more than its maxima (`health().maxima`). */
export type FunctionLimits = { fuel: number; memoryMb: number; deadlineMs: number; inputBytes?: number; outputBytes?: number };
/** Why a call returned no output: the Function's own failure, or the limit or trap that stopped it. */
export type FunctionError =
  | { kind: 'failure'; code: string; message: string }
  | { kind: 'fuel' | 'memory' | 'deadline' | 'trap' | 'output'; message: string };
/** How a call ended, with the fuel it used, its duration including instantiation, and the end of its stderr. */
export type FunctionOutcome = ({ output: string; error?: undefined } | { output?: undefined; error: FunctionError })
  & { fuelUsed: number; ms: number; stderr?: string };
export type FunctionCallback = { url: string; token: string };
export type FunctionHostHealth = {
  status: 'ok'; protocol: number; world: string; components: number; capacity: number; slots: number; persistent: boolean;
  allocator?: 'pooling' | 'ondemand';
  batch?: boolean;
  batchCallbacks?: boolean;
  maxima: { fuel: number; memoryMb: number; deadlineMs: number; inputBytes: number; outputBytes: number; componentBytes: number };
  activeCalls?: number;
  inFlightCallbacks?: number;
  cacheHits?: number;
  cacheMisses?: number;
  slotWaitMsTotal?: number;
};
export type FunctionUpload = { sha256: string; cached: boolean; bytes?: number; precompiledBytes?: number; compileMs?: number; imports?: string[] };

/** The host refused a request: `status` 404 means it does not know the component, so upload it and call again. */
export class FunctionHostError extends Error {
  constructor(readonly status: number, message: string) {
    super(message);
    this.name = 'FunctionHostError';
  }
}

const running = new Set<ChildProcess>();
let stopAtExit = false;

export class FunctionHostClient {
  private constructor(readonly url: string, private readonly child?: ChildProcess) {}

  /** Starts the host binary on a free loopback port. Every host started here stops when this process exits. */
  static async start(binary: string, env: Record<string, string> = {}): Promise<FunctionHostClient> {
    const child = spawn(binary, [], { env: { ...process.env, ...env, EIGOS_FUNCTION_HOST_PORT: '0' }, stdio: ['ignore', 'pipe', 'inherit'] });
    running.add(child);
    child.once('exit', () => running.delete(child));
    if (!stopAtExit) {
      stopAtExit = true;
      process.once('exit', () => { for (const host of running) if (host.exitCode === null) host.kill('SIGTERM'); });
    }
    const lines = createInterface({ input: child.stdout! });
    const port = await new Promise<number>((resolve, reject) => {
      const fail = (error: unknown) => {
        lines.close();
        reject(error);
      };
      child.once('error', fail);
      child.once('exit', code => fail(new Error('Function host exited with ' + code)));
      lines.once('line', line => {
        lines.close();
        try {
          const { port } = JSON.parse(line) as { port: number };
          if (!Number.isInteger(port) || port < 1 || port > 65535) throw new Error('Function host reported an invalid port');
          resolve(port);
        } catch (error) {
          child.kill('SIGTERM');
          reject(error);
        }
      });
    });
    // The host answers over HTTP, so neither its process nor its output keeps this process running.
    child.unref();
    (child.stdout as unknown as { unref?: () => void }).unref?.();
    return new FunctionHostClient(`http://127.0.0.1:${port}`, child);
  }

  /** A client for a host service already running at `url`. */
  static connect(url: string) { return new FunctionHostClient(url.replace(/\/$/, '')); }

  /** The host process ID, when this client started it. */
  get pid() { return this.child?.pid; }

  async health(signal?: AbortSignal): Promise<FunctionHostHealth> {
    return await this.request('/health', { signal }) as FunctionHostHealth;
  }

  /** Uploads a component. The host checks and precompiles it, or answers at once when it already has it. */
  async upload(component: Uint8Array<ArrayBuffer>, signal?: AbortSignal): Promise<FunctionUpload> {
    const sha256 = createHash('sha256').update(component).digest('hex');
    return await this.request('/components', {
      method: 'POST', headers: { 'content-type': 'application/wasm', 'x-eigos-sha256': sha256 }, body: component, signal,
    }) as FunctionUpload;
  }

  /**
   * Calls the component with SHA-256 `sha256` on a JSON `input`. A refused call throws; a call that ran returns its
   * outcome. `callback` is where the call reads the Ontology, on a host of protocol 2.
   */
  async invoke(sha256: string, input: string, limits: FunctionLimits, signal?: AbortSignal,
    callback?: FunctionCallback): Promise<FunctionOutcome> {
    return await this.request('/invoke', {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ sha256, input, limits, ...(callback ? { callback } : {}) }), signal,
    }) as FunctionOutcome;
  }

  /**
   * Calls the component with SHA-256 `sha256` across a batch of JSON `inputs` in one HTTP roundtrip when the host
   * supports `/invoke-batch`, falling back to individual `/invoke` calls on older hosts.
   */
  async invokeBatch(sha256: string, inputs: readonly string[], limits: FunctionLimits, signal?: AbortSignal,
    callback?: FunctionCallback | readonly (FunctionCallback | undefined)[]): Promise<FunctionOutcome[]> {
    if (inputs.length === 0) return [];
    const perItemCallbacks = Array.isArray(callback)
      ? (callback as readonly (FunctionCallback | undefined)[])
      : undefined;
    const sharedCallback = Array.isArray(callback)
      ? undefined
      : (callback as FunctionCallback | undefined);
    if (perItemCallbacks && perItemCallbacks.length !== inputs.length) {
      throw new FunctionHostError(400, 'Per-item callbacks length must match inputs length');
    }
    if (!await this.supportsBatch()) {
      const outcomes: FunctionOutcome[] = [];
      for (let i = 0; i < inputs.length; i++) {
        outcomes.push(await this.invoke(sha256, inputs[i]!, limits, signal, perItemCallbacks ? perItemCallbacks[i] : sharedCallback));
      }
      return outcomes;
    }
    const maxChunkCount = 512;
    const maxWireBytes = 12 << 20;
    const maxRawBytes = 15 << 20;
    const outcomes: FunctionOutcome[] = [];
    let start = 0;
    while (start < inputs.length) {
      let end = start;
      // Account for JSON string re-escaping (`\"`, `\\`) + envelope slack so HTTP body stays well under 17 MiB DefaultBodyLimit.
      let wireBytes = 512 + (sharedCallback ? Buffer.byteLength(JSON.stringify(sharedCallback)) : 0);
      let rawBytes = 0;
      while (end < inputs.length && end - start < maxChunkCount) {
        const item = inputs[end]!;
        const cbWire = perItemCallbacks ? Buffer.byteLength(JSON.stringify(perItemCallbacks[end] ?? null)) + 1 : 0;
        const nextWire = Buffer.byteLength(JSON.stringify(item)) + 1 + cbWire;
        const nextRaw = Buffer.byteLength(item);
        if (end > start && (wireBytes + nextWire > maxWireBytes || rawBytes + nextRaw > maxRawBytes)) break;
        wireBytes += nextWire;
        rawBytes += nextRaw;
        end++;
      }
      const slice = inputs.slice(start, end);
      const callbackSlice = perItemCallbacks ? perItemCallbacks.slice(start, end).map(item => item ?? null) : undefined;
      try {
        const response = await this.request('/invoke-batch', {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({
            sha256,
            inputs: slice,
            limits,
            ...(sharedCallback ? { callback: sharedCallback } : {}),
            ...(callbackSlice ? { callbacks: callbackSlice } : {}),
          }),
          signal,
        }) as { outcomes: FunctionOutcome[] };
        outcomes.push(...response.outcomes);
      } catch (error) {
        // Older protocol-5 hosts reject unknown `callbacks` field with 422; preserve per-item isolation via `/invoke`.
        if (callbackSlice && error instanceof FunctionHostError && error.status === 422 && /callbacks/i.test(error.message)) {
          for (let i = 0; i < slice.length; i++) {
            outcomes.push(await this.invoke(sha256, slice[i]!, limits, signal, callbackSlice[i] ?? undefined));
          }
        } else {
          throw error;
        }
      }
      start = end;
    }
    return outcomes;
  }

  private cachedHealth?: Promise<FunctionHostHealth>;
  private async probeHealth(): Promise<FunctionHostHealth | undefined> {
    const pending = this.cachedHealth ??= this.health();
    try {
      return await pending;
    } catch {
      if (this.cachedHealth === pending) this.cachedHealth = undefined;
      return undefined;
    }
  }
  /** Whether the host answers protocol `level`: 2 adds the Ontology callback. A restarted host is reached by a new client. */
  async supports(level: number) {
    const health = await this.probeHealth();
    return (health?.protocol ?? 0) >= level;
  }

  /** Whether the host supports `POST /invoke-batch`. */
  async supportsBatch() {
    const health = await this.probeHealth();
    return Boolean(health?.batch);
  }

  /** Stops a host this client started, escalating to SIGKILL if it does not exit within `graceMs`. */
  async stop(graceMs = 5_000) {
    const child = this.child;
    if (!child || child.exitCode !== null || child.signalCode !== null) return;
    // Held until the host exits, so this process does not end first.
    child.ref();
    let killTimer: ReturnType<typeof setTimeout> | undefined;
    const exited = new Promise<void>(resolve => {
      child.once('exit', () => {
        if (killTimer) clearTimeout(killTimer);
        resolve();
      });
    });
    child.kill('SIGTERM');
    killTimer = setTimeout(() => {
      if (child.exitCode === null && child.signalCode === null) {
        try { child.kill('SIGKILL'); } catch { /* already exited */ }
      }
    }, Math.max(10, graceMs));
    killTimer.unref();
    await exited;
  }

  private async request(path: string, init: RequestInit) {
    const response = await fetch(this.url + path, init);
    const text = await response.text();
    if (!response.ok) {
      let message = text;
      try { message = (JSON.parse(text) as { error?: string }).error ?? text; } catch { /* a plain-text refusal */ }
      throw new FunctionHostError(response.status, message || response.statusText);
    }
    return JSON.parse(text) as unknown;
  }
}

let shared: Promise<FunctionHostClient> | undefined;
/**
 * The function host this process uses, or undefined when none is configured:
 * - with EIGOS_FUNCTION_HOST_URL, a host service already running there;
 * - with EIGOS_FUNCTION_HOST_BIN, a local host process, started on first use, with the data directory
 *   EIGOS_FUNCTION_HOST_DATA when set.
 * A local host that cannot be reached is started again on the next use.
 */
/**
 * Returns the persistent `.cwasm` AOT cache directory used by `defaultFunctionHost()` when
 * `EIGOS_FUNCTION_HOST_DATA` is unset, ensuring private `0o700` user ownership.
 */
export function defaultFunctionHostDataDir(): string {
  const uid = typeof process.getuid === 'function' ? String(process.getuid()) : 'default';
  const dir = join(tmpdir(), `mdn-foundry-fn-cache-${uid}`);
  mkdirSync(dir, { recursive: true, mode: 0o700 });
  const stat = lstatSync(dir);
  if (!stat.isDirectory() || stat.isSymbolicLink()) {
    throw new Error(`Function host cache path is not a regular directory: ${dir}`);
  }
  if (typeof process.getuid === 'function' && stat.uid !== process.getuid()) {
    throw new Error(`Function host cache directory is not owned by current user: ${dir}`);
  }
  try { chmodSync(dir, 0o700); } catch { /* Windows or restricted FS */ }
  return dir;
}

export function defaultFunctionHost(): Promise<FunctionHostClient> | undefined {
  const url = foundryEnv('FUNCTION_HOST_URL'), binary = foundryEnv('FUNCTION_HOST_BIN');
  if (url) return shared ??= Promise.resolve(FunctionHostClient.connect(url));
  if (!binary) return undefined;
  const dataDir = foundryEnv('FUNCTION_HOST_DATA') || defaultFunctionHostDataDir();
  const started = shared ??= FunctionHostClient.start(binary, { EIGOS_FUNCTION_HOST_DATA: dataDir }).catch(error => {
    if (shared === started) shared = undefined;
    throw error;
  });
  return started;
}
/** Forgets a local host that could not be reached, so the next use starts another. */
export function lostFunctionHost(host: FunctionHostClient) {
  if (foundryEnv('FUNCTION_HOST_URL')) return;
  void shared?.then(current => { if (current === host) { shared = undefined; void host.stop(); } }, () => undefined);
}
