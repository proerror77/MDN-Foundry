import { open } from 'node:fs/promises';
import { parquetMetadata, parquetReadObjects, parquetSchema, type SchemaElement, type SchemaTree } from 'hyparquet';
import { isListLike, isMapLike } from 'hyparquet/src/schema.js';
import { compressors } from 'hyparquet-compressors';
import { Conflict, InvalidInput } from '../core/identity.js';
import type { ProbedColumnType, ProbedSchema } from './data-connections.js';

const maxFileBytes = 64 * 1024 * 1024;
const maxDecodedBytes = 128 * 1024 * 1024;
const maxPhysicalRows = 100_000;

export async function readParquetFile(path: string): Promise<Buffer<ArrayBuffer>> {
  const file = await open(path, 'r');
  try {
    const initial = await file.stat({ bigint: true });
    const size = Number(initial.size);
    if (size > maxFileBytes) throw new Conflict('Parquet file exceeds 64 MiB limit');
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
    if (sumRows > maxPhysicalRows || uncompressed > maxDecodedBytes) throw new Conflict('Parquet snapshot exceeds decode limits');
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

export async function probeParquetFile(path: string) {
  return probeParquetBuffer(await readParquetFile(path));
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
