import { spawn, type ChildProcess } from 'node:child_process';
import { createHash, randomBytes } from 'node:crypto';
import { accessSync, constants as fsConstants } from 'node:fs';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { parquetMetadata } from 'hyparquet';
import { foundryEnv } from '../../core/env-compat.js';
import { Conflict, InvalidInput, ServiceUnavailable } from '../../core/identity.js';
import type {
  BallistaCollectedOutput,
  BallistaStagedTransport,
} from './ballista-staged.js';
import type { BallistaStatus } from './store.js';

function findRepoRoot(): string {
  const here = dirname(fileURLToPath(import.meta.url));
  for (const rel of ['../../..', '../../../..', '../../../../..']) {
    const candidate = resolve(here, rel);
    try {
      accessSync(join(candidate, 'kernel', 'Cargo.toml'), fsConstants.R_OK);
      return candidate;
    } catch {
      // keep walking
    }
  }
  return resolve(here, '../../..');
}

export function resolveNativeBinary(
  envSuffix: string,
  binaryName: string,
  env: NodeJS.ProcessEnv = process.env,
): string | null {
  const override = foundryEnv(envSuffix, env)?.trim();
  if (override === 'disabled' || override === '0' || override === 'false') {
    return null;
  }
  if (override) {
    if (!isAbsolute(override)) {
      throw new InvalidInput(`FOUNDRY_${envSuffix} must be an absolute path`);
    }
    try {
      accessSync(override, fsConstants.X_OK);
      return override;
    } catch {
      throw new Conflict(`Configured FOUNDRY_${envSuffix} is not executable: ${override}`);
    }
  }
  const root = findRepoRoot();
  for (const profile of ['release', 'debug']) {
    const candidate = join(root, 'kernel', 'target', profile, binaryName);
    try {
      accessSync(candidate, fsConstants.X_OK);
      return candidate;
    } catch {
      // next
    }
  }
  return null;
}

export function resolveBallistaWorkerBinary(env: NodeJS.ProcessEnv = process.env): string | null {
  return resolveNativeBinary('BALLISTA_WORKER_BIN', 'eigos-ballista-worker', env);
}

export function resolveInputSnapshotBinary(env: NodeJS.ProcessEnv = process.env): string | null {
  return resolveNativeBinary('INPUT_SNAPSHOT_BIN', 'eigos-input-snapshot', env);
}

export interface NativeBallistaTransportOptions {
  /** One or more `eigos-ballista-worker` HTTP base URLs (e.g. `['http://127.0.0.1:50060', 'http://127.0.0.1:50061']`). */
  endpoints: readonly string[];
  /** Shared Bearer token authenticating traffic to the worker cluster (`FOUNDRY_BALLISTA_AUTH_TOKEN`). */
  authToken?: string;
  /** Per-RPC timeout in milliseconds (default 30_000). */
  requestTimeoutMs?: number;
  /** Custom `fetch` implementation for testing. */
  fetchImpl?: typeof fetch;
  /** Send raw Parquet bytes in `FBW1` binary framing instead of JSON Base64 (default `true`). */
  useBinaryFraming?: boolean;
  /** Automatically delete worker scratch artifacts once `collect()` finishes streaming all partitions (default `true`). */
  releaseOnCollect?: boolean;
}

const BINARY_FRAME_MAGIC = Buffer.from('FBW1', 'ascii');

/**
 * Encodes a zero-Base64 `FBW1` binary submission frame:
 * `[4B "FBW1"][u32 BE header_json_len][header_json][u32 BE file_count]([u32 BE file_len][raw_parquet])*`
 */
export function encodeBallistaBinaryFrame(
  headerObj: Record<string, unknown>,
  files: readonly Uint8Array[],
): Buffer<ArrayBuffer> {
  const headerBytes = Buffer.from(JSON.stringify(headerObj), 'utf8');
  const prefix = Buffer.allocUnsafe(12);
  BINARY_FRAME_MAGIC.copy(prefix, 0);
  prefix.writeUInt32BE(headerBytes.byteLength, 4);

  const countBuf = Buffer.allocUnsafe(4);
  countBuf.writeUInt32BE(files.length, 0);

  const chunks: Uint8Array[] = [prefix.subarray(0, 8), headerBytes, countBuf];
  for (const file of files) {
    const lenBuf = Buffer.allocUnsafe(4);
    lenBuf.writeUInt32BE(file.byteLength, 0);
    chunks.push(lenBuf, file);
  }
  return Buffer.concat(chunks);
}

interface WorkerStatusPayload {
  jobId: string;
  attemptId?: string;
  status: BallistaStatus;
  error?: string | null;
  partitionCount?: number;
  partitions?: { ordinal: number; rows: number; bytes: number }[];
  totalRows?: number;
  totalBytes?: number;
  scannedBytes?: number;
  wallMilliseconds?: number;
}

/**
 * Production native HTTP/Parquet `BallistaStagedTransport` communicating with one or more
 * stateless Rust `eigos-ballista-worker` nodes.
 *
 * Supports deterministic attempt-hashed shard routing on submission AND stateless cross-node
 * job discovery on `status` / `cancel` / `collect`, so a fresh Foundry observer process after
 * restart can reconcile any in-flight `jobId` without in-memory affinity state.
 */
export class NativeBallistaStagedTransport implements BallistaStagedTransport {
  private readonly endpoints: readonly string[];
  private readonly authToken?: string;
  private readonly timeoutMs: number;
  private readonly fetchImpl: typeof fetch;
  private readonly useBinaryFraming: boolean;
  private readonly releaseOnCollect: boolean;
  private readonly affinity = new Map<string, string>();

  constructor(options: NativeBallistaTransportOptions) {
    const cleaned = options.endpoints
      .map(u => u.trim().replace(/\/+$/, ''))
      .filter(Boolean);
    if (cleaned.length === 0) {
      throw new InvalidInput('NativeBallistaStagedTransport requires at least one worker endpoint');
    }
    for (const url of cleaned) {
      const parsed = new URL(url);
      if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
        throw new InvalidInput(`Unsupported Ballista worker endpoint protocol: ${parsed.protocol}`);
      }
    }
    this.endpoints = cleaned;
    this.authToken = options.authToken?.trim() || undefined;
    this.timeoutMs = Math.max(500, options.requestTimeoutMs ?? 30_000);
    this.fetchImpl = options.fetchImpl ?? globalThis.fetch;
    this.useBinaryFraming = options.useBinaryFraming ?? true;
    this.releaseOnCollect = options.releaseOnCollect ?? false;
  }

  private headers(extra?: Record<string, string>): Record<string, string> {
    return {
      ...(this.authToken ? { Authorization: `Bearer ${this.authToken}` } : {}),
      ...extra,
    };
  }

  private pickEndpointForAttempt(attemptId: string): string {
    if (this.endpoints.length === 1) return this.endpoints[0]!;
    const digestBuf = createHash('sha256').update(attemptId, 'utf8').digest();
    const slot = digestBuf.readUInt32BE(0) % this.endpoints.length;
    return this.endpoints[slot]!;
  }

  private orderedEndpointsForJob(jobId: string): string[] {
    const pinned = this.affinity.get(jobId);
    if (!pinned) {
      // Check `w<index>j...` convention first if present
      const match = /^w([0-9]+)j/i.exec(jobId);
      if (match) {
        const idx = Number(match[1]);
        if (Number.isInteger(idx) && idx >= 0 && idx < this.endpoints.length) {
          const guessed = this.endpoints[idx]!;
          return [guessed, ...this.endpoints.filter(e => e !== guessed)];
        }
      }
      return [...this.endpoints];
    }
    return [pinned, ...this.endpoints.filter(e => e !== pinned)];
  }

  private async requestJson<T>(endpoint: string, path: string, init: RequestInit): Promise<T> {
    const signal = AbortSignal.timeout(this.timeoutMs);
    let response: Response;
    try {
      response = await this.fetchImpl(`${endpoint}${path}`, {
        ...init,
        headers: this.headers(init.headers as Record<string, string> | undefined),
        signal,
      });
    } catch (error) {
      throw new ServiceUnavailable(
        `Ballista worker ${endpoint} is unreachable: ${error instanceof Error ? error.message : 'network error'}`,
      );
    }
    if (!response.ok) {
      const bodyText = await response.text().catch(() => '');
      let errDetail = bodyText;
      try {
        const parsed = JSON.parse(bodyText) as { error?: string };
        if (parsed.error) errDetail = parsed.error;
      } catch {
        // use raw text
      }
      if (response.status === 400 || response.status === 422) {
        throw new InvalidInput(`Ballista worker rejected request: ${errDetail || response.status}`);
      }
      if (response.status === 401 || response.status === 403) {
        throw new Conflict(`Ballista worker authentication failed (${response.status})`);
      }
      throw new ServiceUnavailable(`Ballista worker error (${response.status}): ${errDetail}`);
    }
    return (await response.json()) as T;
  }

  private async fetchPartitionBytes(endpoint: string, jobId: string, ordinal: number): Promise<Buffer<ArrayBuffer>> {
    const signal = AbortSignal.timeout(this.timeoutMs);
    let response: Response;
    try {
      response = await this.fetchImpl(
        `${endpoint}/v1/jobs/${encodeURIComponent(jobId)}/partitions/${ordinal}`,
        {
          method: 'GET',
          headers: this.headers(),
          signal,
        },
      );
    } catch (error) {
      throw new ServiceUnavailable(
        `Ballista worker partition download failed: ${error instanceof Error ? error.message : 'network error'}`,
      );
    }
    if (!response.ok) {
      throw new Conflict(`Failed to fetch Ballista result partition ${ordinal} (HTTP ${response.status})`);
    }
    const ab = await response.arrayBuffer();
    return Buffer.from(ab);
  }

  async submitOrderFilter(attemptId: string, files: readonly Uint8Array[]): Promise<string> {
    const endpoint = this.pickEndpointForAttempt(attemptId);
    if (this.useBinaryFraming) {
      const frame = encodeBallistaBinaryFrame({ attemptId }, files);
      const res = await this.requestJson<{ jobId: string }>(endpoint, '/v1/jobs/order-filter-binary', {
        method: 'POST',
        headers: { 'Content-Type': 'application/octet-stream' },
        body: frame,
      });
      this.affinity.set(res.jobId, endpoint);
      return res.jobId;
    }
    const payload = {
      attemptId,
      filesBase64: files.map(f => Buffer.from(f).toString('base64')),
    };
    const res = await this.requestJson<{ jobId: string }>(endpoint, '/v1/jobs/order-filter', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    this.affinity.set(res.jobId, endpoint);
    return res.jobId;
  }

  async submitSql(
    attemptId: string,
    request: Parameters<NonNullable<BallistaStagedTransport['submitSql']>>[1],
  ): Promise<string> {
    const endpoint = this.pickEndpointForAttempt(attemptId);
    const meta = {
      attemptId,
      sql: request.sql,
      parameters: request.parameters,
      objectTypes: request.objectTypes,
      linkTypes: request.linkTypes,
      ...(request.objectSchemas ? { objectSchemas: request.objectSchemas } : {}),
      ...(request.interfaceSchemas ? { interfaceSchemas: request.interfaceSchemas } : {}),
      ...(request.maxRows !== undefined ? { maxRows: request.maxRows } : {}),
    };
    if (this.useBinaryFraming) {
      const frame = encodeBallistaBinaryFrame(meta, request.files);
      const res = await this.requestJson<{ jobId: string }>(endpoint, '/v1/jobs/sql-binary', {
        method: 'POST',
        headers: { 'Content-Type': 'application/octet-stream' },
        body: frame,
      });
      this.affinity.set(res.jobId, endpoint);
      return res.jobId;
    }
    const payload = {
      ...meta,
      filesBase64: request.files.map(f => Buffer.from(f).toString('base64')),
    };
    const res = await this.requestJson<{ jobId: string }>(endpoint, '/v1/jobs/sql', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    });
    this.affinity.set(res.jobId, endpoint);
    return res.jobId;
  }

  private async locateJob(jobId: string): Promise<{ endpoint: string; info: WorkerStatusPayload } | null> {
    const candidates = this.orderedEndpointsForJob(jobId);
    let lastError: unknown;
    let reachableCount = 0;
    for (const endpoint of candidates) {
      try {
        const info = await this.requestJson<WorkerStatusPayload>(
          endpoint,
          `/v1/jobs/${encodeURIComponent(jobId)}`,
          { method: 'GET' },
        );
        reachableCount += 1;
        if (info.status !== 'unknown') {
          this.affinity.set(jobId, endpoint);
          return { endpoint, info };
        }
      } catch (error) {
        lastError = error;
      }
    }
    if (reachableCount === 0 && lastError) {
      throw lastError;
    }
    return null;
  }

  async status(jobId: string): Promise<BallistaStatus> {
    const located = await this.locateJob(jobId);
    return located ? located.info.status : 'unknown';
  }

  async cancel(jobId: string): Promise<boolean> {
    const located = await this.locateJob(jobId);
    const candidates = located ? [located.endpoint] : this.orderedEndpointsForJob(jobId);
    for (const endpoint of candidates) {
      const res = await this.requestJson<{ acknowledged: boolean }>(
        endpoint,
        `/v1/jobs/${encodeURIComponent(jobId)}/cancel`,
        { method: 'POST' },
      );
      if (res.acknowledged) {
        this.affinity.set(jobId, endpoint);
        return true;
      }
    }
    return false;
  }

  release(jobId: string): Promise<boolean> {
    return this.releaseJob(jobId);
  }

  async releaseJob(jobId: string): Promise<boolean> {
    const candidates = this.orderedEndpointsForJob(jobId);
    for (const endpoint of candidates) {
      try {
        const res = await this.requestJson<{ deleted: boolean }>(
          endpoint,
          `/v1/jobs/${encodeURIComponent(jobId)}`,
          { method: 'DELETE' },
        );
        if (res.deleted) {
          this.affinity.delete(jobId);
          return true;
        }
      } catch {
        // Best-effort worker cleanup; worker background TTL reaper handles unreachable nodes
      }
    }
    return false;
  }

  async collect(jobId: string): Promise<BallistaCollectedOutput> {
    const located = await this.locateJob(jobId);
    if (!located || located.info.status !== 'successful') {
      throw new Conflict(`Ballista job ${jobId} is not in a successful terminal state`);
    }
    const { endpoint, info } = located;
    const partitionCount = info.partitionCount ?? 0;
    if (partitionCount < 1) {
      throw new Conflict(`Ballista job ${jobId} completed with zero result partitions`);
    }

    const firstPartitionBytes = await this.fetchPartitionBytes(endpoint, jobId, 0);
    const schema = parquetMetadata(firstPartitionBytes, { geoparquet: false }).schema;
    const fetchMore = (ordinal: number) => this.fetchPartitionBytes(endpoint, jobId, ordinal);
    const shouldRelease = this.releaseOnCollect;
    const release = () => this.releaseJob(jobId);

    async function* streamPartitions() {
      yield { ordinal: 0, source: firstPartitionBytes };
      for (let ordinal = 1; ordinal < partitionCount; ordinal++) {
        const bytes = await fetchMore(ordinal);
        yield { ordinal, source: bytes };
      }
      if (shouldRelease) {
        await release().catch(() => {});
      }
    }

    return {
      schema,
      partitionCount,
      partitions: streamPartitions(),
      usage: {
        scannedBytes: info.scannedBytes ?? null,
        wallMilliseconds: info.wallMilliseconds ?? null,
      },
    };
  }
}

export function configuredBallistaTransport(
  env: NodeJS.ProcessEnv = process.env,
): NativeBallistaStagedTransport | undefined {
  const rawEndpoints = foundryEnv('BALLISTA_ENDPOINTS', env)?.trim();
  if (!rawEndpoints) return undefined;
  const endpoints = rawEndpoints.split(',').map(s => s.trim()).filter(Boolean);
  if (!endpoints.length) return undefined;
  const authToken = foundryEnv('BALLISTA_AUTH_TOKEN', env)?.trim() || undefined;
  return new NativeBallistaStagedTransport({ endpoints, authToken });
}

export interface LocalBallistaWorkerClusterOptions {
  workerCount?: number;
  maxConcurrencyPerWorker?: number;
  jobMemoryBytes?: number;
  maxPartitionRows?: number;
  jobTtlSeconds?: number;
  authToken?: string;
  workerBinary?: string;
}

export interface LocalBallistaWorkerCluster {
  readonly endpoints: readonly string[];
  readonly authToken: string;
  readonly transport: NativeBallistaStagedTransport;
  close(): Promise<void>;
}

/**
 * Spawns a managed local cluster of `1..N` native Rust `eigos-ballista-worker` processes
 * on loopback with Bearer token authentication and private temporary scratch roots.
 */
export async function spawnLocalBallistaWorkerCluster(
  options: LocalBallistaWorkerClusterOptions = {},
): Promise<LocalBallistaWorkerCluster> {
  const binary = options.workerBinary ?? resolveBallistaWorkerBinary();
  if (!binary) {
    throw new Conflict('Native eigos-ballista-worker binary is unavailable; build kernel first');
  }
  const count = Math.max(1, Math.min(16, Math.floor(options.workerCount ?? 2)));
  const authToken = options.authToken ?? randomBytes(24).toString('hex');
  const clusterDir = await mkdtemp(join(tmpdir(), 'foundry-ballista-cluster-'));
  const children: ChildProcess[] = [];
  const endpoints: string[] = [];

  try {
    for (let i = 0; i < count; i++) {
      const workerId = `w${i}`;
      const workDir = join(clusterDir, workerId);
      const child = spawn(
        binary,
        ['--bind', '127.0.0.1:0', '--worker-id', workerId, '--work-dir', workDir],
        {
          stdio: ['ignore', 'pipe', 'pipe'],
          env: {
            ...process.env,
            FOUNDRY_BALLISTA_AUTH_TOKEN: authToken,
            ...(options.maxConcurrencyPerWorker !== undefined
              ? { FOUNDRY_BALLISTA_MAX_CONCURRENCY: String(options.maxConcurrencyPerWorker) }
              : {}),
            ...(options.jobMemoryBytes !== undefined
              ? { FOUNDRY_BALLISTA_JOB_MEMORY_BYTES: String(options.jobMemoryBytes) }
              : {}),
            ...(options.maxPartitionRows !== undefined
              ? { FOUNDRY_BALLISTA_MAX_PARTITION_ROWS: String(options.maxPartitionRows) }
              : {}),
            ...(options.jobTtlSeconds !== undefined
              ? { FOUNDRY_BALLISTA_JOB_TTL_SECONDS: String(options.jobTtlSeconds) }
              : {}),
          },
        },
      );
      children.push(child);

      const readyUrl = await new Promise<string>((resolveReady, rejectReady) => {
        const timer = setTimeout(() => {
          rejectReady(new Error(`Timed out waiting for eigos-ballista-worker ${workerId} to bind`));
        }, 15_000);
        timer.unref();
        let stderrBuf = '';
        child.stderr?.on('data', chunk => {
          stderrBuf += String(chunk);
        });
        child.once('error', err => {
          clearTimeout(timer);
          rejectReady(err);
        });
        child.once('exit', code => {
          clearTimeout(timer);
          rejectReady(new Error(`eigos-ballista-worker ${workerId} exited early (code=${code}): ${stderrBuf}`));
        });
        const rl = createInterface({ input: child.stdout! });
        rl.on('line', line => {
          try {
            const parsed = JSON.parse(line) as { event?: string; url?: string };
            if (parsed.event === 'ballista_worker_ready' && parsed.url) {
              clearTimeout(timer);
              rl.close();
              resolveReady(parsed.url);
            }
          } catch {
            // ignore non-JSON lines
          }
        });
      });
      endpoints.push(readyUrl);
    }

    const transport = new NativeBallistaStagedTransport({ endpoints, authToken });
    return {
      endpoints,
      authToken,
      transport,
      async close() {
        await Promise.allSettled(
          children.map(
            child =>
              new Promise<void>(r => {
                if (child.exitCode !== null || child.killed) {
                  r();
                  return;
                }
                child.once('exit', () => r());
                child.kill('SIGTERM');
                setTimeout(() => {
                  if (child.exitCode === null) child.kill('SIGKILL');
                }, 2_000).unref();
              }),
          ),
        );
        await rm(clusterDir, { recursive: true, force: true }).catch(() => {});
      },
    };
  } catch (error) {
    for (const child of children) {
      if (child.exitCode === null) child.kill('SIGKILL');
    }
    await rm(clusterDir, { recursive: true, force: true }).catch(() => {});
    throw error;
  }
}
