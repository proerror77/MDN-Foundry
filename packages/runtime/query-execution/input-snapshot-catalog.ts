import { createHash } from 'node:crypto';
import { mkdir, mkdtemp, open, opendir, rename, rm, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import { z } from 'zod';
import { Conflict, digest } from '../../core/identity.js';
import { ontologyName } from '../../ontology/schema.js';
import { queryIdentity, queryInputSnapshotSchema, queryScopeSchema, queryUuid } from './contracts.js';
import type { InputSnapshotParquetCodec } from './input-snapshot-parquet.js';

const hashSchema = z.string().regex(/^[a-f0-9]{64}$/);
const fileSchema = z.string().regex(/^(?:manifest\.json|p[0-9]{4}\.(?:jsonl|parquet))$/);
export const snapshotCaps = Object.freeze({
  pageRows: 100, rowBytes: 64 * 1024, partitions: 1024, manifestBytes: 1024 * 1024,
  rows: 100_000, bytes: 128 * 1024 * 1024, timeoutMs: 60_000,
});
export const snapshotPartitionBytes = snapshotCaps.rowBytes * snapshotCaps.pageRows;
export const snapshotParquetBlockBytes = 2 * snapshotPartitionBytes + 1024 * 1024;
export const hashSnapshotBytes = (bytes: Buffer) => createHash('sha256').update(bytes).digest('hex');

export interface SnapshotStaging {
  write(name: string, bytes: Buffer, signal: AbortSignal): Promise<void>;
  read(name: string, maxBytes: number, signal: AbortSignal): Promise<Buffer>;
  list?(limit: number, signal: AbortSignal): Promise<string[]>;
  /** The atomic visibility point. Observe cancellation before committing, and never report failure after committing. */
  publish(signal: AbortSignal): Promise<void>;
  discard(): Promise<void>;
}

/** Private storage. Only verified writers publish, and readers need a trusted manifest reference. */
export interface InputSnapshotCatalog {
  stage(id: string, signal: AbortSignal): Promise<SnapshotStaging>;
  read(id: string, name: string, maxBytes: number, signal: AbortSignal): Promise<Buffer>;
  list?(id: string, limit: number, signal: AbortSignal): Promise<string[]>;
}

async function listBounded(path: string, limit: number, signal: AbortSignal): Promise<string[]> {
  signal.throwIfAborted();
  const entries: string[] = [];
  for await (const entry of await opendir(path)) {
    signal.throwIfAborted();
    if (!entry.isFile() || entries.length >= limit) throw new Conflict('Snapshot file inventory differs');
    entries.push(entry.name);
  }
  return entries;
}

export async function readBoundedSnapshotFile(path: string, maxBytes: number, signal: AbortSignal): Promise<Buffer> {
  signal.throwIfAborted();
  const file = await open(path, 'r');
  try {
    const stat = await file.stat();
    if (!stat.isFile() || stat.size > maxBytes) throw new Conflict('Snapshot file exceeds its size bound');
    const buffer = Buffer.alloc(stat.size + 1);
    let offset = 0;
    while (offset < buffer.length) {
      signal.throwIfAborted();
      const { bytesRead } = await file.read(buffer, offset, buffer.length - offset, offset);
      if (!bytesRead) break;
      offset += bytesRead;
    }
    if (offset !== stat.size) throw new Conflict('Snapshot file size changed during read');
    return buffer.subarray(0, offset);
  } finally { await file.close(); }
}

/** Disposable, single-host filesystem adapter. The root must be private to the service. */
export class LocalInputSnapshotCatalog implements InputSnapshotCatalog {
  private readonly root: string;

  constructor(root: string) { this.root = resolve(root); }

  async stage(id: string, signal: AbortSignal): Promise<SnapshotStaging> {
    const target = join(this.root, hashSchema.parse(id));
    signal.throwIfAborted();
    await mkdir(this.root, { mode: 0o700, recursive: true });
    const temporary = await mkdtemp(join(this.root, '.staging-'));
    const path = (name: string) => join(temporary, fileSchema.parse(name));
    return {
      write: (name, bytes, signal) => writeFile(path(name), bytes, { flag: 'wx', mode: 0o600, signal }),
      read: (name, maxBytes, signal) => readBoundedSnapshotFile(path(name), maxBytes, signal),
      list: (limit, signal) => listBounded(temporary, limit, signal),
      publish: async signal => {
        const manifest = await open(path('manifest.json'), 'r');
        await manifest.close();
        signal.throwIfAborted();
        try {
          // A published directory always contains a manifest. POSIX rename cannot replace it.
          await rename(temporary, target);
        } catch (error) {
          const code = (error as NodeJS.ErrnoException).code;
          if (code === 'ENOTEMPTY' || code === 'EEXIST') throw new Conflict('Snapshot request already published');
          throw error;
        }
      },
      discard: () => rm(temporary, { recursive: true, force: true }),
    };
  }

  read(id: string, name: string, maxBytes: number, signal: AbortSignal): Promise<Buffer> {
    return readBoundedSnapshotFile(join(this.root, hashSchema.parse(id), fileSchema.parse(name)), maxBytes, signal);
  }

  list(id: string, limit: number, signal: AbortSignal): Promise<string[]> {
    return listBounded(join(this.root, hashSchema.parse(id)), limit, signal);
  }
}

export const snapshotCellType = z.enum(['string', 'boolean', 'number', 'integer']);
const columnSchema = z.strictObject({ name: ontologyName, type: snapshotCellType, nullable: z.literal(true) });
const sectionSchema = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('object'), type: ontologyName, columns: z.array(columnSchema).max(30) }),
  z.strictObject({ kind: z.literal('link'), type: ontologyName, from: ontologyName, to: ontologyName }),
]);
export type SnapshotSection = z.infer<typeof sectionSchema>;
const partitionSchema = z.strictObject({
  file: z.string().regex(/^p[0-9]{4}\.jsonl$/),
  section: z.int().nonnegative(),
  rows: z.int().min(1).max(snapshotCaps.pageRows),
  bytes: z.int().min(1).max(snapshotPartitionBytes),
  sha256: hashSchema,
});
export type SnapshotPartition = z.infer<typeof partitionSchema>;
const parquetPartitionSchema = partitionSchema.extend({
  file: z.string().regex(/^p[0-9]{4}\.parquet$/),
  bytes: z.int().min(1).max(snapshotParquetBlockBytes),
  logicalSha256: hashSchema,
});
const { manifest: _manifest, ...inputFields } = queryInputSnapshotSchema.shape;
const provenance = z.strictObject(inputFields);

const manifestFields = {
  requestId: queryIdentity,
  scope: queryScopeSchema,
  storageId: queryUuid,
  input: provenance,
  sections: z.array(sectionSchema).min(1).max(32),
};
const manifestTotals = {
  rows: z.int().nonnegative(),
  bytes: z.int().nonnegative(),
  contentSha256: hashSchema,
};

export const inputSnapshotManifestSchema = z.discriminatedUnion('format', [
  z.strictObject({
    version: z.literal(1),
    format: z.literal('foundry-input-jsonl-v1'),
    ...manifestFields,
    partitions: z.array(partitionSchema).max(snapshotCaps.partitions),
    ...manifestTotals,
  }),
  z.strictObject({
    version: z.literal(1),
    format: z.literal('foundry-input-parquet-v1'),
    ...manifestFields,
    partitions: z.array(parquetPartitionSchema).max(snapshotCaps.partitions),
    ...manifestTotals,
  }),
]).refine(manifest => {
  const { sections, input } = manifest;
  if (input.scenario !== null || input.commitVector.length !== 1 ||
      input.commitVector[0]?.source !== `postgres-mvcc:${manifest.storageId}` ||
      !hashSchema.safeParse(input.commitVector[0].commit).success ||
      input.dependencies.digest !== digest(sections) ||
      digest(input.dependencies.objectTypes) !== digest(sections.filter(section => section.kind === 'object').map(section => section.type)) ||
      digest(input.dependencies.linkTypes) !== digest(sections.filter(section => section.kind === 'link').map(section => section.type))) return false;
  let rows = 0, bytes = 0, lastSection = 0;
  const extension = manifest.format === 'foundry-input-parquet-v1' ? 'parquet' : 'jsonl';
  for (const [index, part] of manifest.partitions.entries()) {
    if (part.file !== partitionName(index, extension) || part.section < lastSection || part.section >= manifest.sections.length) return false;
    lastSection = part.section;
    rows += part.rows;
    bytes += part.bytes;
  }
  return rows === manifest.rows && bytes === manifest.bytes
    && (manifest.format !== 'foundry-input-parquet-v1' || (rows <= snapshotCaps.rows && bytes <= snapshotCaps.bytes))
    && manifest.contentSha256 === digest({ sections: manifest.sections, partitions: manifest.partitions });
}, 'Snapshot manifest does not reconcile');
export type InputSnapshotManifest = z.infer<typeof inputSnapshotManifestSchema>;

export const snapshotCatalogId = (scope: InputSnapshotManifest['scope'], requestId: string) => digest({ scope, requestId });
export const partitionName = (index: number, extension: 'jsonl' | 'parquet' = 'jsonl') => `p${String(index).padStart(4, '0')}.${extension}`;

export function verifySnapshotInventory(partitions: readonly SnapshotPartition[], files: string[]): void {
  const remaining = new Set(['manifest.json', ...partitions.map(part => part.file)]);
  if (files.length !== remaining.size || files.some(file => !remaining.delete(file)))
    throw new Conflict('Snapshot file inventory differs');
}

export function verifySnapshotFile(part: SnapshotPartition, bytes: Buffer): void {
  if (bytes.length !== part.bytes || hashSnapshotBytes(bytes) !== part.sha256) throw new Conflict('Snapshot partition checksum differs');
}

export function verifySnapshotPartition(part: SnapshotPartition, bytes: Buffer): void {
  verifySnapshotFile(part, bytes);
  let rows = 0;
  for (const byte of bytes) if (byte === 10) rows++;
  if (rows !== part.rows || bytes.at(-1) !== 10) throw new Conflict('Snapshot partition row count differs');
}

/** Verify a published snapshot and each partition in bounded memory. This is an internal evidence read. */
export async function verifyInputSnapshot(
  catalog: InputSnapshotCatalog,
  scope: InputSnapshotManifest['scope'],
  requestId: string,
  reference: { ref: string; sha256: string },
  signal: AbortSignal,
  parquet?: InputSnapshotParquetCodec,
): Promise<InputSnapshotManifest> {
  const id = snapshotCatalogId(queryScopeSchema.parse(scope), queryIdentity.parse(requestId));
  if (reference.ref !== `${id}/manifest.json`) throw new Conflict('Snapshot manifest reference is outside its scope');
  const bytes = await catalog.read(id, 'manifest.json', snapshotCaps.manifestBytes, signal);
  if (hashSnapshotBytes(bytes) !== reference.sha256) throw new Conflict('Snapshot manifest checksum differs');
  const manifest = inputSnapshotManifestSchema.parse(JSON.parse(bytes.toString('utf8')));
  if (snapshotCatalogId(manifest.scope, manifest.requestId) !== id) throw new Conflict('Snapshot manifest scope differs');
  queryInputSnapshotSchema.parse({ ...manifest.input, manifest: reference });
  if (manifest.format === 'foundry-input-parquet-v1') {
    if (!parquet || !catalog.list) throw new Conflict('Parquet snapshot verification is unavailable');
    signal = AbortSignal.any([signal, AbortSignal.timeout(snapshotCaps.timeoutMs)]);
    verifySnapshotInventory(manifest.partitions, await catalog.list(id, manifest.partitions.length + 1, signal));
    for (const [blockIndex, part] of manifest.partitions.entries()) {
      signal.throwIfAborted();
      const data = await catalog.read(id, part.file, part.bytes, signal);
      verifySnapshotFile(part, data);
      const logicalSha256 = await parquet.verify({
        section: manifest.sections[part.section]!, sectionIndex: part.section, blockIndex, rows: part.rows,
      }, data, signal);
      if (logicalSha256 !== part.logicalSha256) throw new Conflict('Parquet snapshot logical checksum differs');
    }
  } else {
    for (const part of manifest.partitions) {
      signal.throwIfAborted();
      verifySnapshotPartition(part, await catalog.read(id, part.file, part.bytes, signal));
    }
  }
  signal.throwIfAborted();
  return manifest;
}
