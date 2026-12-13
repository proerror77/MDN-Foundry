import { link, lstat, mkdir, unlink, utimes, writeFile } from 'node:fs/promises';
import { basename, dirname, join } from 'node:path';
import type { Database, Sql } from './database.js';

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
