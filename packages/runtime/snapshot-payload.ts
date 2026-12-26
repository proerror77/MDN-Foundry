import { createHash } from 'node:crypto';
import { link, lstat, mkdir, open, unlink, utimes, writeFile } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import { Conflict } from '../core/identity.js';
import type { Database, Sql } from './database.js';

const STREAM_CHUNK_BYTES = 256 * 1024;

export const pendingPayload = /^\.([0-9a-f]{64}\.[^/]*)\.[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\.pending$/;

export async function lockPayload(db: Database, tx: Sql, path: string) {
  await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
    [db.lockKey('snapshot-payload-retention', path)], tx);
}

// The pending name is also the recovery record. Link only a complete file and
// never replace a payload another capture already published.
export async function publishPayload(path: string, pending: string, bytes: Buffer): Promise<boolean> {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  try {
    const now = new Date();
    await utimes(path, now, now);
    return false;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
  }
  await writeFile(pending, bytes, { mode: 0o600, flag: 'wx' });
  await link(pending, path);
  return true;
}

/**
 * Compute SHA-256 of an existing file in bounded 256 KiB chunks while verifying
 * `size` and `ctimeNs` invariance across the read (zero whole-file V8 Buffer allocation).
 */
export async function hashFileStreaming(
  sourcePath: string,
  maxBytes?: number,
): Promise<{ sha256: string; byteLength: number }> {
  const handle = await open(sourcePath, 'r');
  try {
    const initial = await handle.stat({ bigint: true });
    if (!initial.isFile()) throw new Conflict('Snapshot file is not a regular file');
    const totalSize = Number(initial.size);
    if (maxBytes !== undefined && totalSize > maxBytes) {
      throw new Conflict(`Snapshot file exceeds ${Math.floor(maxBytes / (1024 * 1024))} MiB limit`);
    }
    const hash = createHash('sha256');
    const chunk = Buffer.allocUnsafe(Math.min(STREAM_CHUNK_BYTES, Math.max(1, totalSize)));
    let offset = 0;
    while (offset < totalSize) {
      const toRead = Math.min(chunk.length, totalSize - offset);
      const { bytesRead } = await handle.read(chunk, 0, toRead, offset);
      if (!bytesRead) throw new Conflict('File changed during streaming digest');
      hash.update(chunk.subarray(0, bytesRead));
      offset += bytesRead;
    }
    const final = await handle.stat({ bigint: true });
    if (initial.size !== final.size || initial.ctimeNs !== final.ctimeNs) {
      throw new Conflict('File changed during capture');
    }
    return { sha256: hash.digest('hex'), byteLength: totalSize };
  } finally {
    await handle.close();
  }
}

/**
 * Stream `sourcePath` into an exclusive staging file (`stagingPath`) in 256 KiB chunks,
 * computing SHA-256 on the fly and enforcing TOCTOU `size`/`ctimeNs` consistency.
 */
export async function stageAndHashFileStreaming(
  sourcePath: string,
  stagingPath: string,
  maxBytes?: number,
): Promise<{ sha256: string; byteLength: number }> {
  await mkdir(dirname(stagingPath), { recursive: true, mode: 0o700 });
  const src = await open(sourcePath, 'r');
  let dst: Awaited<ReturnType<typeof open>> | undefined;
  let succeeded = false;
  try {
    const initial = await src.stat({ bigint: true });
    if (!initial.isFile()) throw new Conflict('Source file is not a regular file');
    const totalSize = Number(initial.size);
    if (maxBytes !== undefined && totalSize > maxBytes) {
      throw new Conflict(`Parquet file exceeds ${Math.floor(maxBytes / (1024 * 1024))} MiB limit`);
    }
    dst = await open(stagingPath, 'wx', 0o600);
    const hash = createHash('sha256');
    const chunk = Buffer.allocUnsafe(Math.min(STREAM_CHUNK_BYTES, Math.max(1, totalSize)));
    let offset = 0;
    while (offset < totalSize) {
      const toRead = Math.min(chunk.length, totalSize - offset);
      const { bytesRead } = await src.read(chunk, 0, toRead, offset);
      if (!bytesRead) throw new Conflict('Parquet file changed during capture');
      const slice = chunk.subarray(0, bytesRead);
      hash.update(slice);
      let writtenOffset = 0;
      while (writtenOffset < bytesRead) {
        const { bytesWritten } = await dst.write(slice, writtenOffset, bytesRead - writtenOffset);
        if (!bytesWritten) throw new Conflict('Failed to stage snapshot payload');
        writtenOffset += bytesWritten;
      }
      offset += bytesRead;
    }
    const final = await src.stat({ bigint: true });
    if (initial.size !== final.size || initial.ctimeNs !== final.ctimeNs) {
      throw new Conflict('Parquet file changed during capture');
    }
    await dst.sync();
    succeeded = true;
    return { sha256: hash.digest('hex'), byteLength: totalSize };
  } finally {
    await dst?.close().catch(() => {});
    await src.close().catch(() => {});
    if (!succeeded) await unlink(stagingPath).catch(() => {});
  }
}

/**
 * Atomically publish an already-staged file (`stagedSourcePath`) via the `pending` recovery link
 * without buffering the payload in memory.
 */
export async function publishStagedPayload(
  path: string,
  pending: string,
  stagedSourcePath: string,
): Promise<boolean> {
  await mkdir(dirname(path), { recursive: true, mode: 0o700 });
  try {
    const now = new Date();
    await utimes(path, now, now);
    await unlink(stagedSourcePath).catch(() => {});
    return false;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
  }
  await link(stagedSourcePath, pending);
  await unlink(stagedSourcePath).catch(() => {});
  await link(pending, path);
  return true;
}

async function fileInfo(path: string) {
  try {
    return await lstat(path, { bigint: true });
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'ENOENT') throw error;
    return undefined;
  }
}

// The transaction may have committed even if COMMIT's response was lost.
// Serialize with capture and retention, then check both ownership of the inode
// and committed references. Never treat a restricted view as an empty table.
export async function reconcilePayload(db: Database, pending: string, dryRun = false, owner?: string) {
  const match = pendingPayload.exec(basename(pending));
  if (!match) return false;
  const path = join(dirname(pending), match[1]!);
  return db.transaction(async tx => {
    await lockPayload(db, tx, path);
    const staged = await fileInfo(pending);
    if (!staged?.isFile()) return false;
    const final = await fileInfo(path);
    if (final?.isFile() && final.dev === staged.dev && final.ino === staged.ino) {
      const visible = owner && db.ownerIsolation
        ? `${db.schema}.rls_can_read_scope($2)`
        : 'false';
      const result = await db.query(
        `SELECT (NOT row_security_active('${db.schema}.input_snapshots') OR ${visible}) AS can_check,
          EXISTS (SELECT 1 FROM ${db.schema}.input_snapshots
                  WHERE storage_uri=$1 AND payload_expired_at IS NULL) AS referenced`,
        owner && db.ownerIsolation ? [path, owner] : [path], tx,
      );
      if (!result.rows[0]?.referenced) {
        if (!result.rows[0]?.can_check) return false;
        if (!dryRun) await unlink(path);
      }
    }
    if (!dryRun) await unlink(pending).catch(error => {
      // A successful capture may already have removed its marker after COMMIT.
      if (error.code !== 'ENOENT') throw error;
    });
    return true;
  });
}
