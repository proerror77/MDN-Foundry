import { execFile } from 'node:child_process';
import { accessSync, constants as fsConstants, createReadStream } from 'node:fs';
import { mkdtemp, open, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, isAbsolute, join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { parquetMetadata, parquetReadObjects, parquetSchema, type SchemaElement, type SchemaTree } from 'hyparquet';
import { isListLike, isMapLike } from 'hyparquet/src/schema.js';
import { compressors } from 'hyparquet-compressors';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput } from '../core/identity.js';
import { compareWatermark, type ProbedColumnType, type ProbedSchema } from './data-connections.js';

const jsFallbackMaxFileBytes = 64 * 1024 * 1024;
const jsFallbackMaxDecodedBytes = 128 * 1024 * 1024;
const jsFallbackMaxPhysicalRows = 100_000;

const DEFAULT_NATIVE_MAX_FILE_BYTES = 1024 * 1024 * 1024; // 1 GiB default (configurable up to 16 GiB)
const HARD_NATIVE_MAX_FILE_BYTES = 16 * 1024 * 1024 * 1024;
const DEFAULT_NATIVE_MAX_PHYSICAL_ROWS = 5_000_000; // 5M rows default
const HARD_NATIVE_MAX_PHYSICAL_ROWS = 50_000_000;
const DEFAULT_BATCH_MEMORY_LIMIT_BYTES = 512 * 1024 * 1024; // 512 MiB DataFusion pool + disk spill

let cachedNativeBinary: string | null | undefined;
let cachedEnvOverride: string | undefined;

function findRepoRoot(): string {
  const here = dirname(fileURLToPath(import.meta.url));
  // Handles both source (`packages/runtime`) and compiled (`dist/packages/runtime` or `dist/engine/packages/runtime`).
  for (const rel of ['../..', '../../..', '../../../..']) {
    const candidate = resolve(here, rel);
    try {
      accessSync(join(candidate, 'kernel', 'Cargo.toml'), fsConstants.R_OK);
      return candidate;
    } catch {
      // keep walking up
    }
  }
  return resolve(here, '../..');
}

/**
 * Resolves the native Rust DataFusion streaming Parquet & batch SQL engine (`eigos-parquet-batch`),
 * checking `FOUNDRY_PARQUET_BATCH_BIN` (or `MDN_FOUNDRY_*` / `EIGOS_*`) first, then built binaries.
 */
export function resolveParquetBatchBinary(env: NodeJS.ProcessEnv = process.env): string | null {
  const envOverride = foundryEnv('PARQUET_BATCH_BIN', env)?.trim();
  if (envOverride === 'disabled' || envOverride === '0' || envOverride === 'false') {
    return null;
  }
  if (envOverride) {
    if (!isAbsolute(envOverride)) {
      throw new InvalidInput('FOUNDRY_PARQUET_BATCH_BIN must be an absolute path');
    }
    try {
      accessSync(envOverride, fsConstants.X_OK);
      return envOverride;
    } catch {
      throw new Conflict(`Configured FOUNDRY_PARQUET_BATCH_BIN is not executable: ${envOverride}`);
    }
  }
  if (cachedNativeBinary !== undefined && cachedEnvOverride === envOverride) {
    return cachedNativeBinary;
  }
  const root = findRepoRoot();
  const candidates = [
    join(root, 'kernel', 'target', 'release', 'eigos-parquet-batch'),
    join(root, 'kernel', 'target', 'debug', 'eigos-parquet-batch'),
  ];
  for (const candidate of candidates) {
    try {
      accessSync(candidate, fsConstants.X_OK);
      cachedNativeBinary = candidate;
      cachedEnvOverride = envOverride;
      return candidate;
    } catch {
      // continue
    }
  }
  cachedNativeBinary = null;
  cachedEnvOverride = envOverride;
  return null;
}

export function hasNativeParquetBatch(env: NodeJS.ProcessEnv = process.env): boolean {
  return resolveParquetBatchBinary(env) !== null;
}

export function parquetMaxFileBytes(env: NodeJS.ProcessEnv = process.env): number {
  const raw = foundryEnv('PARQUET_MAX_FILE_BYTES', env);
  if (raw) {
    const parsed = Number(raw);
    if (Number.isFinite(parsed) && parsed >= 1024) {
      return Math.min(HARD_NATIVE_MAX_FILE_BYTES, Math.floor(parsed));
    }
  }
  return hasNativeParquetBatch(env) ? DEFAULT_NATIVE_MAX_FILE_BYTES : jsFallbackMaxFileBytes;
}

export function parquetMaxPhysicalRows(env: NodeJS.ProcessEnv = process.env): number {
  const raw = foundryEnv('PARQUET_MAX_ROWS', env);
  if (raw) {
    const parsed = Number(raw);
    if (Number.isFinite(parsed) && parsed >= 1) {
      return Math.min(HARD_NATIVE_MAX_PHYSICAL_ROWS, Math.floor(parsed));
    }
  }
  return hasNativeParquetBatch(env) ? DEFAULT_NATIVE_MAX_PHYSICAL_ROWS : jsFallbackMaxPhysicalRows;
}

function mapNativeBatchError(stderrText: string, fallbackMessage: string): Error {
  const msg = stderrText.trim() || fallbackMessage;
  if (msg.startsWith('InvalidInput:')) {
    return new InvalidInput(msg.slice('InvalidInput:'.length).trim());
  }
  if (msg.startsWith('Conflict:')) {
    return new Conflict(msg.slice('Conflict:'.length).trim());
  }
  return new InvalidInput(msg);
}

async function execNativeParquetBatch(
  binary: string,
  args: readonly string[],
  options: { timeoutMs?: number; signal?: AbortSignal } = {},
): Promise<string> {
  const timeoutSignal = AbortSignal.timeout(options.timeoutMs ?? 120_000);
  const signal = options.signal ? AbortSignal.any([options.signal, timeoutSignal]) : timeoutSignal;
  signal.throwIfAborted();
  return new Promise<string>((resolvePromise, rejectPromise) => {
    const child = execFile(
      binary,
      [...args],
      {
        signal,
        killSignal: 'SIGKILL',
        encoding: 'utf8',
        maxBuffer: 16 * 1024 * 1024,
      },
      (error, stdout, stderr) => {
        void closed.then(() => {
          if (signal.aborted) {
            rejectPromise(signal.reason instanceof Error ? signal.reason : new Conflict('Parquet batch operation timed out'));
          } else if (error) {
            rejectPromise(mapNativeBatchError(stderr, error.message));
          } else {
            resolvePromise(stdout);
          }
        });
      },
    );
    const closed = new Promise<void>(r => {
      child.once('close', () => r());
    });
  });
}

export async function readNdjsonRowsFromFile(
  ndjsonPath: string,
  limit?: number,
): Promise<{ rowLocator: string; data: Record<string, unknown> }[]> {
  const rows: { rowLocator: string; data: Record<string, unknown> }[] = [];
  if (limit !== undefined && limit <= 0) return rows;
  const stream = createReadStream(ndjsonPath, { encoding: 'utf8', highWaterMark: 256 * 1024 });
  const rl = createInterface({ input: stream, crlfDelay: Infinity });
  try {
    for await (const line of rl) {
      if (!line.trim()) continue;
      rows.push(JSON.parse(line) as { rowLocator: string; data: Record<string, unknown> });
      if (limit !== undefined && rows.length >= limit) {
        break;
      }
    }
  } finally {
    rl.close();
    stream.destroy();
  }
  return rows;
}

export interface ParquetWatermarkScanSpec {
  column: string;
  columnType: ProbedColumnType;
  from?: string | null;
  to?: string | null;
  inclusive?: boolean;
  bounded?: boolean;
}

export interface ParquetScanOptions {
  offset?: number;
  limit?: number;
  maxRows?: number;
  maxFileBytes?: number;
  emitRows?: boolean;
  outputNdjsonPath?: string;
  watermark?: ParquetWatermarkScanSpec;
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface ParquetScanResult {
  schema: ProbedSchema;
  physicalRows: number;
  selectedRows: number;
  emittedRows: number;
  watermarkFrom: string | null;
  watermarkTo: string | null;
  rows: { rowLocator: string; data: Record<string, unknown> }[];
}

/**
 * Stream-scans a Parquet file on disk using the native Rust DataFusion reader (`eigos-parquet-batch`),
 * never loading the entire Parquet file into Node.js V8 heap.
 * Falls back to in-memory `hyparquet` only if the native binary is unavailable and the file fits <= 64 MiB.
 */
export async function scanParquetFile(
  parquetPath: string,
  options: ParquetScanOptions = {},
): Promise<ParquetScanResult> {
  const binary = resolveParquetBatchBinary();
  if (!binary) {
    const bytes = await readParquetFile(parquetPath);
    const probed = probeParquetBuffer(bytes);
    const allRows = await readParquetRows(bytes);
    let selected = allRows;
    let wmMin: string | null = null;
    let wmMax: string | null = null;
    if (options.watermark) {
      const wm = options.watermark;
      const col = probed.schema.columns.find(c => c.name === wm.column);
      if (!col) throw new InvalidInput('Missing Parquet watermark column: ' + wm.column);
      const wmType = wm.columnType ?? col.type;
      if (wm.bounded) {
        selected = allRows.filter(({ data }) => {
          if (data[wm.column] == null) return false;
          const val = String(data[wm.column]);
          if (wm.from != null) {
            const cmp = compareWatermark(val, wm.from, wmType);
            if (wm.inclusive ? cmp < 0 : cmp <= 0) return false;
          }
          if (wm.to != null && compareWatermark(val, wm.to, wmType) > 0) return false;
          return true;
        });
      }
      const marks = selected
        .filter(({ data }) => data[wm.column] != null)
        .map(({ data }) => String(data[wm.column]))
        .sort((a, b) => compareWatermark(a, b, wmType));
      if (marks.length) {
        wmMin = marks[0]!;
        wmMax = marks[marks.length - 1]!;
      }
    }
    if (options.maxRows !== undefined && selected.length > options.maxRows) {
      throw new Conflict(`Snapshot exceeds maxRows limit (${options.maxRows})`);
    }
    const start = options.offset ?? 0;
    const end = options.limit !== undefined ? start + options.limit : selected.length;
    const sliced = options.emitRows === false ? [] : selected.slice(start, end);
    if (options.outputNdjsonPath) {
      const ndjson = sliced.map(r => JSON.stringify(r)).join('\n') + (sliced.length ? '\n' : '');
      await writeFile(options.outputNdjsonPath, ndjson, { mode: 0o600 });
    }
    return {
      schema: probed.schema,
      physicalRows: probed.rowCount,
      selectedRows: selected.length,
      emittedRows: sliced.length,
      watermarkFrom: wmMin,
      watermarkTo: wmMax,
      rows: options.outputNdjsonPath ? [] : sliced,
    };
  }

  const maxFileBytes = options.maxFileBytes ?? parquetMaxFileBytes();
  const maxPhysical = parquetMaxPhysicalRows();
  const workDir = await mkdtemp(join(tmpdir(), 'foundry-pq-scan-'));
  const specPath = join(workDir, 'spec.json');
  const outPath = options.outputNdjsonPath ?? join(workDir, 'out.ndjson');
  const collectInMemory = options.emitRows !== false && !options.outputNdjsonPath;

  try {
    const spec = {
      parquetPath,
      offset: options.offset ?? 0,
      limit: options.limit ?? null,
      maxRows: options.maxRows ?? maxPhysical,
      maxFileBytes,
      emitRows: options.emitRows ?? true,
      ...(options.watermark
        ? {
            watermark: {
              column: options.watermark.column,
              columnType: options.watermark.columnType,
              from: options.watermark.from ?? null,
              to: options.watermark.to ?? null,
              inclusive: Boolean(options.watermark.inclusive),
              bounded: Boolean(options.watermark.bounded),
            },
          }
        : {}),
    };
    await writeFile(specPath, JSON.stringify(spec), { mode: 0o600 });
    const stdout = await execNativeParquetBatch(binary, ['scan', specPath, outPath], {
      timeoutMs: options.timeoutMs,
      signal: options.signal,
    });
    const summary = JSON.parse(stdout) as {
      schema: ProbedSchema;
      physicalRows: number;
      selectedRows: number;
      emittedRows: number;
      watermarkFrom: string | null;
      watermarkTo: string | null;
    };
    if (summary.physicalRows > maxPhysical && options.maxRows === undefined) {
      throw new Conflict(`Parquet snapshot exceeds physical row limit (${maxPhysical})`);
    }
    const rows = collectInMemory ? await readNdjsonRowsFromFile(outPath, options.limit) : [];
    return {
      schema: summary.schema,
      physicalRows: summary.physicalRows,
      selectedRows: summary.selectedRows,
      emittedRows: summary.emittedRows,
      watermarkFrom: summary.watermarkFrom,
      watermarkTo: summary.watermarkTo,
      rows,
    };
  } finally {
    await rm(workDir, { recursive: true, force: true });
  }
}

export interface DataFusionBatchInputTable {
  tableName: string;
  format: 'parquet' | 'ndjson';
  path: string;
  columns?: readonly { name: string; type: ProbedColumnType }[];
  hasRowLocator?: boolean;
}

export interface DataFusionBatchSqlSpec {
  inputs: readonly DataFusionBatchInputTable[];
  sql: string;
  memoryLimitBytes?: number;
  targetPartitions?: number;
  maxOutputRows?: number;
  timeoutMs?: number;
  signal?: AbortSignal;
}

export interface DataFusionBatchSqlResult {
  outputRows: number;
  columns: ProbedSchema['columns'];
  rows: { rowLocator: string; data: Record<string, unknown> }[];
}

/**
 * Executes an out-of-core DataFusion 56 SQL query across one or more Parquet / NDJSON files
 * using bounded `FairSpillPool` memory + temporary disk spill.
 */
export async function executeParquetBatchSql(
  spec: DataFusionBatchSqlSpec,
): Promise<DataFusionBatchSqlResult> {
  const binary = resolveParquetBatchBinary();
  if (!binary) {
    throw new Conflict('Native Rust DataFusion batch engine (eigos-parquet-batch) is unavailable');
  }
  const envMem = Number(foundryEnv('BATCH_MEMORY_LIMIT_BYTES') ?? 0);
  const memoryLimitBytes =
    spec.memoryLimitBytes ??
    (Number.isFinite(envMem) && envMem >= 16 * 1024 * 1024 ? Math.floor(envMem) : DEFAULT_BATCH_MEMORY_LIMIT_BYTES);

  const workDir = await mkdtemp(join(tmpdir(), 'foundry-df-batch-'));
  const specPath = join(workDir, 'spec.json');
  const outPath = join(workDir, 'out.ndjson');
  const spillDir = join(workDir, 'spill');
  try {
    await writeFile(
      specPath,
      JSON.stringify({
        inputs: spec.inputs.map(i => ({
          tableName: i.tableName,
          format: i.format,
          path: i.path,
          columns: i.columns ?? [],
          hasRowLocator: Boolean(i.hasRowLocator),
        })),
        sql: spec.sql,
        memoryLimitBytes,
        targetPartitions: spec.targetPartitions ?? 4,
        maxOutputRows: spec.maxOutputRows ?? parquetMaxPhysicalRows(),
        spillDir,
      }),
      { mode: 0o600 },
    );
    const stdout = await execNativeParquetBatch(binary, ['batch-sql', specPath, outPath], {
      timeoutMs: spec.timeoutMs ?? 180_000,
      signal: spec.signal,
    });
    const summary = JSON.parse(stdout) as {
      outputRows: number;
      columns: ProbedSchema['columns'];
    };
    const rows = await readNdjsonRowsFromFile(outPath);
    return {
      outputRows: summary.outputRows,
      columns: summary.columns,
      rows,
    };
  } finally {
    await rm(workDir, { recursive: true, force: true });
  }
}

/**
 * Streams an NDJSON file on disk into a Zstd-compressed Parquet file using the native Rust
 * ArrowWriter (`eigos-parquet-batch ndjson-to-parquet`) in bounded memory.
 */
export async function convertNdjsonToParquet(params: {
  ndjsonPath: string;
  parquetPath: string;
  columns: readonly { name: string; type: ProbedColumnType }[];
  rowGroupSize?: number;
  timeoutMs?: number;
}): Promise<{ rows: number; bytes: number }> {
  const binary = resolveParquetBatchBinary();
  if (!binary) {
    throw new Conflict('Native Rust Parquet writer (eigos-parquet-batch) is unavailable');
  }
  const workDir = await mkdtemp(join(tmpdir(), 'foundry-ndjson2pq-'));
  const specPath = join(workDir, 'spec.json');
  try {
    await writeFile(
      specPath,
      JSON.stringify({
        columns: params.columns,
        ...(params.rowGroupSize !== undefined ? { rowGroupSize: params.rowGroupSize } : {}),
      }),
      { mode: 0o600 },
    );
    const stdout = await execNativeParquetBatch(
      binary,
      ['ndjson-to-parquet', specPath, params.ndjsonPath, params.parquetPath],
      { timeoutMs: params.timeoutMs ?? 120_000 },
    );
    return JSON.parse(stdout) as { rows: number; bytes: number };
  } finally {
    await rm(workDir, { recursive: true, force: true });
  }
}

export async function readParquetFile(path: string): Promise<Buffer<ArrayBuffer>> {
  const file = await open(path, 'r');
  try {
    const initial = await file.stat({ bigint: true });
    const size = Number(initial.size);
    if (size > jsFallbackMaxFileBytes) throw new Conflict('Parquet file exceeds 64 MiB in-memory buffer limit; use streaming scanParquetFile');
    const bytes = Buffer.alloc(size);
    let offset = 0;
    while (offset < size) {
      const { bytesRead } = await file.read(bytes, offset, size - offset, offset);
      if (!bytesRead) throw new Conflict('Parquet file changed during capture');
      offset += bytesRead;
    }
    const final = await file.stat({ bigint: true });
    if (initial.size !== final.size || initial.ctimeNs !== final.ctimeNs) throw new Conflict('Parquet file changed during capture');
    return bytes;
  } finally {
    await file.close();
  }
}

function metadataFor(bytes: Buffer) {
  if (bytes.length < 12 || bytes.readUInt32LE(0) !== 0x31524150
    || bytes.readUInt32LE(bytes.length - 8) > 16 * 1024 * 1024) throw new InvalidInput('Invalid Parquet header or footer');
  try {
    // Keep binary data as bytes; GeoParquet annotations must not silently change the source representation.
    const metadata = parquetMetadata(bytes, { geoparquet: false });
    const sumRows = metadata.row_groups.reduce((total, group) => total + group.num_rows, 0n);
    if (sumRows !== metadata.num_rows || sumRows < 0n || sumRows > BigInt(Number.MAX_SAFE_INTEGER)) {
      throw new Error('Inconsistent Parquet row count');
    }
    if (metadata.schema.some(el => el.name === '__proto__')) throw new InvalidInput('Unsupported Parquet field name __proto__');
    const uncompressed = metadata.row_groups.reduce((sum, group) => sum + group.total_byte_size, 0n);
    if (sumRows > jsFallbackMaxPhysicalRows || uncompressed > jsFallbackMaxDecodedBytes) {
      throw new Conflict('Parquet snapshot exceeds decode limits');
    }
    for (const group of metadata.row_groups) {
      if (group.num_rows < 0n || group.total_byte_size < 0n) throw new Error('Invalid Parquet row group');
      for (const col of group.columns) {
        if (col.file_path) throw new InvalidInput('Parquet external column chunks are unsupported');
        if (!col.meta_data || col.meta_data.codec !== 'UNCOMPRESSED' && !Object.hasOwn(compressors, col.meta_data.codec)) {
          throw new InvalidInput('Unsupported Parquet codec: ' + String(col.meta_data?.codec));
        }
      }
    }
    return metadata;
  } catch (cause) {
    if (cause instanceof Conflict || cause instanceof InvalidInput) throw cause;
    throw new InvalidInput('Invalid Parquet metadata', { cause });
  }
}

function columnType({ element, children }: SchemaTree): ProbedColumnType {
  const logical = element.logical_type?.type ?? element.converted_type;
  if (children.length || element.repetition_type === 'REPEATED' || logical === 'JSON') return 'json';
  if (logical === 'TIME' || logical === 'TIME_MICROS' || logical === 'TIME_MILLIS') return 'string';
  if (logical === 'DECIMAL' || logical === 'STRING' || logical === 'UTF8' || logical === 'UUID' || logical === 'ENUM') return 'string';
  if (logical === 'DATE' || logical?.startsWith('TIMESTAMP') || element.type === 'INT96') return 'timestamp';
  switch (element.type) {
    case 'BOOLEAN': return 'boolean';
    case 'INT32': case 'INT64': return 'integer';
    case 'FLOAT': case 'DOUBLE': return 'number';
    case 'BYTE_ARRAY': case 'FIXED_LEN_BYTE_ARRAY': return logical === 'FLOAT16' ? 'number' : 'binary';
    default: return 'unknown';
  }
}

export function probeParquetBuffer(bytes: Buffer): { schema: ProbedSchema; rowCount: number } {
  const metadata = metadataFor(bytes);
  const columns = parquetSchema(metadata).children.map(field => ({
    name: field.element.name, type: columnType(field), nullable: field.element.repetition_type !== 'REQUIRED',
  }));
  return { schema: { format: 'parquet', columns }, rowCount: Number(metadata.num_rows) };
}

export async function probeParquetFile(
  path: string,
  sampleLimit = 0,
): Promise<{ schema: ProbedSchema; rowCount: number; sampleRows?: Record<string, unknown>[] }> {
  const binary = resolveParquetBatchBinary();
  if (binary) {
    const stdout = await execNativeParquetBatch(binary, ['probe', path, String(Math.max(0, Math.floor(sampleLimit)))]);
    const parsed = JSON.parse(stdout) as {
      schema: ProbedSchema;
      rowCount: number;
      sampleRows: Record<string, unknown>[];
    };
    if (parsed.rowCount > parquetMaxPhysicalRows()) {
      throw new Conflict('Parquet snapshot exceeds decode limits');
    }
    return sampleLimit > 0
      ? { schema: parsed.schema, rowCount: parsed.rowCount, sampleRows: parsed.sampleRows }
      : { schema: parsed.schema, rowCount: parsed.rowCount };
  }
  const bytes = await readParquetFile(path);
  const probed = probeParquetBuffer(bytes);
  if (sampleLimit > 0) {
    const sample = await readParquetRows(bytes, sampleLimit);
    return { ...probed, sampleRows: sample.map(r => r.data) };
  }
  return probed;
}

function exactDecimal(value: unknown, scale: number): string {
  let unscaled: bigint;
  if (value instanceof Uint8Array && value.length) {
    unscaled = BigInt.asIntN(value.length * 8, BigInt('0x' + Buffer.from(value).toString('hex')));
  } else if (typeof value === 'number' || typeof value === 'bigint') {
    unscaled = BigInt(value);
  } else {
    throw new InvalidInput('Invalid Parquet decimal');
  }
  const digits = (unscaled < 0n ? -unscaled : unscaled).toString().padStart(scale + 1, '0');
  return (unscaled < 0n ? '-' : '') + (scale ? digits.slice(0, -scale) + '.' + digits.slice(-scale) : digits);
}

function isoTime(ticks: bigint, digits: number): string {
  const unit = 10n ** BigInt(digits);
  const fraction = (ticks % unit + unit) % unit;
  const seconds = (ticks - fraction) / unit;
  return new Date(Number(seconds * 1000n)).toISOString().replace(/\.000Z$/, '.' + String(fraction).padStart(digits, '0') + 'Z');
}

function jsonValue(value: unknown, field?: SchemaTree): unknown {
  if (value == null) return null;
  if (Array.isArray(value)) {
    const list = field && isListLike(field) ? field.children[0] : undefined;
    const child = list ? list.children[0] ?? list : field;
    return value.map(item => jsonValue(item, child));
  }
  const el = field?.element;
  if (el?.converted_type === 'DECIMAL' || el?.logical_type?.type === 'DECIMAL') {
    return exactDecimal(value, el.logical_type?.type === 'DECIMAL' ? el.logical_type.scale : el.scale ?? 0);
  }
  const timeUnit = el?.logical_type?.type === 'TIME' ? el.logical_type.unit
    : el?.converted_type === 'TIME_MILLIS' ? 'MILLIS' : el?.converted_type === 'TIME_MICROS' ? 'MICROS' : undefined;
  if (timeUnit) {
    const time = isoTime(BigInt(String(value)), timeUnit === 'NANOS' ? 9 : timeUnit === 'MICROS' ? 6 : 3);
    if (!time.startsWith('1970-01-01T')) throw new InvalidInput('Invalid Parquet time of day');
    return time.slice(11, -1);
  }
  if (el?.logical_type?.type === 'TIMESTAMP' && !el.logical_type.isAdjustedToUTC && typeof value === 'string') return value.replace(/Z$/, '');
  if (typeof value === 'bigint') return Number.isSafeInteger(Number(value)) ? Number(value) : value.toString();
  if (typeof value === 'number' && !Number.isFinite(value)) throw new InvalidInput('Non-finite Parquet number cannot be stored as JSON');
  if (value instanceof Uint8Array) return Buffer.from(value).toString('base64');
  if (value instanceof Date) return value.toISOString();
  if (typeof value !== 'object') return value;
  const mapValue = field && isMapLike(field) ? field.children[0]?.children[1] : undefined;
  return Object.fromEntries(Object.entries(value).map(([key, v]) =>
    [key, jsonValue(v, mapValue ?? field?.children.find(child => child.element.name === key))]));
}

function decodeElement(el: SchemaElement): SchemaElement {
  // hyparquet's default DECIMAL conversion uses floating point. Decode its physical integer instead.
  if (el.logical_type?.type === 'DECIMAL' || el.converted_type === 'DECIMAL') {
    const scale = el.logical_type?.type === 'DECIMAL' ? el.logical_type.scale : el.scale ?? 0;
    if (!Number.isInteger(scale) || scale < 0 || scale > 255) throw new InvalidInput('Unsupported Parquet decimal scale');
    return { ...el, logical_type: undefined, converted_type: undefined };
  }
  if (el.logical_type?.type === 'DATE') return { ...el, converted_type: 'DATE' };
  if (el.logical_type?.type === 'JSON') return { ...el, converted_type: 'JSON' };
  if (el.logical_type?.type === 'ENUM' || el.converted_type === 'ENUM') return { ...el, converted_type: 'UTF8' };
  return el;
}

export async function readParquetRows(bytes: Buffer<ArrayBuffer>, limit?: number) {
  const metadata = metadataFor(bytes);
  const count = Number(metadata.num_rows);
  const end = Math.min(count, limit ?? count);
  if (!end) return [];
  const tree = parquetSchema(metadata);
  try {
    const rows = await parquetReadObjects({
      file: bytes.byteOffset === 0 && bytes.byteLength === bytes.buffer.byteLength ? bytes.buffer : Uint8Array.from(bytes).buffer,
      metadata: { ...metadata, schema: metadata.schema.map(decodeElement) },
      utf8: false, compressors, rowEnd: end,
      parsers: {
        timestampFromMilliseconds: value => isoTime(value, 3),
        timestampFromMicroseconds: value => isoTime(value, 6),
        timestampFromNanoseconds: value => isoTime(value, 9),
      },
    });
    if (rows.length !== end) throw new InvalidInput('Parquet row count differs from its footer');
    return rows.map((row, idx) => ({
      rowLocator: 'parquet:row=' + (idx + 1),
      data: jsonValue(row, tree) as Record<string, unknown>,
    }));
  } catch (cause) {
    if (cause instanceof InvalidInput) throw cause;
    throw new InvalidInput('Cannot read Parquet data pages: ' + (cause instanceof Error ? cause.message : 'invalid data'), { cause });
  }
}
