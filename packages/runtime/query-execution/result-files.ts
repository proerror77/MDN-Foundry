import { createHash, randomUUID } from 'node:crypto';
import { addAbortListener } from 'node:events';
import { constants } from 'node:fs';
import { lstat, mkdir, open, opendir, rm } from 'node:fs/promises';
import { join } from 'node:path';
import { Conflict, InvalidInput } from '../../core/identity.js';

export const resultLimits = Object.freeze({
  partitions: 256,
  partitionBytes: 8 * 1024 * 1024,
  partitionRows: 10_000,
  totalBytes: 256 * 1024 * 1024,
  totalRows: 250_000,
  schemaBytes: 64 * 1024,
  pageRows: 1_000,
  pageBytes: 1024 * 1024,
  ttlMilliseconds: 24 * 60 * 60 * 1000,
});

export type PartitionSource = Uint8Array | AsyncIterable<Uint8Array>;
export const resultHash = (bytes: Uint8Array) => createHash('sha256').update(bytes).digest('hex');
const batchPattern = /^([1-9][0-9]{12})-[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/;
const filePattern = /^(schema|p[0-9]{1,3})$/;
const noEntry = (error: unknown) => (error as NodeJS.ErrnoException | null)?.code === 'ENOENT';

/** Stop waiting for a producer that fails to deliver its next partition or chunk before the lease. */
export async function* untilResultDeadline<T>(source: AsyncIterable<T>, signal: AbortSignal): AsyncGenerator<T> {
  const iterator = source[Symbol.asyncIterator]();
  let complete = false;
  try {
    for (;;) {
      if (signal.aborted) throw new Conflict('Query result staging deadline elapsed');
      let rejectOnAbort!: (error: Error) => void;
      const aborted = new Promise<never>((_, reject) => { rejectOnAbort = reject; });
      const listener = addAbortListener(signal, () => rejectOnAbort(new Conflict('Query result staging deadline elapsed')));
      let next: IteratorResult<T>;
      try {
        next = await Promise.race([iterator.next(), aborted]);
      } finally {
        listener[Symbol.dispose]();
      }
      if (next.done) {
        complete = true;
        return;
      }
      yield next.value;
    }
  } finally {
    // An async generator's return may itself queue behind a stalled next call.
    if (!complete) void Promise.resolve().then(() => iterator.return?.()).catch(() => {});
  }
}

/** Private, dedicated local root. Producers supply bytes, never paths. */
export class LocalQueryResultFiles {
  private readonly base: string;
  private readonly directory: string;

  constructor(root: string, namespace: string) {
    if (!/^[a-f0-9]{64}$/.test(namespace)) throw new InvalidInput('Invalid query result namespace');
    this.base = join(root, 'query-results-v1');
    this.directory = join(this.base, namespace);
  }

  async create(deadline: number): Promise<string> {
    const batch = `${deadline}-${randomUUID()}`;
    await mkdir(this.base, { recursive: true, mode: 0o700 });
    await this.checkDirectory(this.base);
    await mkdir(this.directory, { recursive: true, mode: 0o700 });
    await this.checkDirectory(this.directory);
    await mkdir(this.batchPath(batch), { mode: 0o700 });
    return batch;
  }

  private batchPath(batch: string) {
    if (!batchPattern.test(batch)) throw new InvalidInput('Invalid query result batch');
    return join(this.directory, batch);
  }

  private async checkDirectory(path: string) {
    if (!(await lstat(path)).isDirectory()) throw new Conflict('Invalid query result storage directory');
  }

  private async filePath(batch: string, file: string) {
    if (!filePattern.test(file)) throw new InvalidInput('Invalid query result file');
    await this.checkDirectory(this.base);
    await this.checkDirectory(this.directory);
    const path = this.batchPath(batch);
    await this.checkDirectory(path);
    return join(path, file);
  }

  async write(batch: string, name: string, source: PartitionSource, limit: number, signal: AbortSignal) {
    const file = await open(await this.filePath(batch, name), 'wx', 0o600);
    const hash = createHash('sha256');
    let bytes = 0;
    try {
      for await (const chunk of source instanceof Uint8Array ? [source] : untilResultDeadline(source, signal)) {
        if (signal.aborted) throw new Conflict('Query result staging deadline elapsed');
        if (!(chunk instanceof Uint8Array) || !chunk.byteLength || chunk.byteLength > limit - bytes) {
          throw new InvalidInput('Query result file exceeds its byte limit or contains invalid chunks');
        }
        // Snapshot mutable producer buffers before handing them to asynchronous I/O.
        const buffer = Buffer.from(chunk);
        hash.update(buffer);
        for (let offset = 0; offset < buffer.length;) {
          const { bytesWritten } = await file.write(buffer, offset, buffer.length - offset);
          if (!bytesWritten) throw new Conflict('Could not stage query result file');
          offset += bytesWritten;
        }
        bytes += buffer.length;
      }
      await file.sync();
      return { ref: `${batch}/${name}`, sha256: hash.digest('hex'), bytes };
    } finally {
      await file.close();
    }
  }

  async read(batch: string, name: string, sha256: string, limit: number, expectedBytes?: number) {
    try {
      const file = await open(await this.filePath(batch, name), constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
      try {
        const { size, mode } = await file.stat();
        if ((mode & constants.S_IFMT) !== constants.S_IFREG || size > limit || (expectedBytes !== undefined && size !== expectedBytes)) {
          throw new Conflict('Invalid query result file size or type');
        }
        const bytes = Buffer.alloc(size);
        for (let offset = 0; offset < size;) {
          const { bytesRead } = await file.read(bytes, offset, size - offset, offset);
          if (!bytesRead) throw new Conflict('Query result file is truncated');
          offset += bytesRead;
        }
        if ((await file.stat()).size !== size || resultHash(bytes) !== sha256) {
          throw new Conflict('Query result file checksum mismatch');
        }
        return bytes;
      } finally {
        await file.close();
      }
    } catch (error) {
      if (noEntry(error) || (error as NodeJS.ErrnoException | null)?.code === 'ELOOP') {
        throw new Conflict('Query result file is unavailable', { cause: error });
      }
      throw error;
    }
  }

  async sync(batch: string) {
    for (const path of [this.batchPath(batch), this.directory, this.base]) {
      const directory = await open(path, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
      try {
        await directory.sync();
      } finally {
        await directory.close();
      }
    }
  }

  /** Yield after every bounded group of entries so a background caller can pace the sweep. */
  async *reapExpired(now: number): AsyncGenerator<number> {
    let directory;
    try {
      await this.checkDirectory(this.base);
      await this.checkDirectory(this.directory);
      directory = await opendir(this.directory);
    } catch (error) {
      if (noEntry(error)) return;
      throw error;
    }
    let examined = 0;
    let removed = 0;
    for await (const entry of directory) {
      const match = batchPattern.exec(entry.name);
      if (entry.isDirectory() && match && Number(match[1]) <= now) {
        // Publication requires the same deadline to be in the future on the database clock.
        // A writer with an open file can finish after unlink, but cannot recreate the batch or publish it.
        await rm(this.batchPath(entry.name), { recursive: true, force: true });
        removed++;
      }
      if (++examined === 64) {
        yield removed;
        examined = 0;
        removed = 0;
      }
    }
    if (examined) yield removed;
  }
}
