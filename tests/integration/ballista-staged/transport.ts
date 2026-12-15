import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { chmod, mkdtemp, rename, writeFile } from 'node:fs/promises';
import { dirname, join } from 'node:path';
import { promisify } from 'node:util';
import type { BallistaStagedTransport } from '../../../packages/runtime/query-execution/ballista-staged.js';
import { hashSnapshotBytes } from '../../../packages/runtime/query-execution/input-snapshot-catalog.js';
import { parquetQueryResultCodec } from '../../../packages/runtime/query-execution/result-codec.js';

const run = promisify(execFile);
export function fixtureTransport(fixture: string, inputRoot: string, diagnostic: (message: string) => void) {
  async function native(action: string, id?: string) {
    const { stdout, stderr } = await run('docker', ['exec', fixture + '-client', 'python', 'client.py', action,
      ...(id === undefined ? [] : [id])],
      { timeout: 15_000, maxBuffer: 4 * 1024 * 1024 });
    if (stderr.trim()) diagnostic(stderr.trim());
    return JSON.parse(stdout);
  }
  const transport: BallistaStagedTransport = {
    async submitOrderFilter(attempt, files) {
      const candidate = await mkdtemp(join(dirname(inputRoot), '.dispatch-'));
      for (const [index, bytes] of files.entries()) {
        await writeFile(join(candidate, `p${String(index).padStart(4, '0')}.parquet`), bytes, { mode: 0o444, flag: 'wx' });
      }
      const published = join(inputRoot, attempt);
      await rename(candidate, published);
      await chmod(published, 0o555);
      const result = await native('submit', attempt);
      assert.deepEqual(result.inputHashes, files.map(bytes => hashSnapshotBytes(Buffer.from(bytes))));
      diagnostic(JSON.stringify(result));
      return result.jobId;
    },
    async status(id) { return (await native('status', id)).status; },
    async cancel(id) { return (await native('cancel', id)).acknowledged; },
    async collect(id) {
      const result = await native('collect', id);
      const bytes = Buffer.from(result.parquet, 'base64');
      assert.equal(result.jobId, id);
      assert.equal(result.ordinal, 0);
      assert.equal(result.sha256, hashSnapshotBytes(bytes));
      const { schema, rows } = await parquetQueryResultCodec.decode(bytes);
      assert.equal(rows.length, result.rows);
      diagnostic(JSON.stringify({ flightJobId: id, rows: rows.length, parquetSha256: result.sha256 }));
      const output = { schema, partitions: (async function* () { yield { ordinal: 0, source: bytes }; })() };
      return output;
    },
  };
  return { native, transport };
}
