import { execFile } from 'node:child_process';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { isAbsolute, join } from 'node:path';
import { Conflict, InvalidInput } from '../../core/identity.js';
import {
  hashSnapshotBytes, readBoundedSnapshotFile, snapshotParquetBlockBytes, snapshotPartitionBytes, type SnapshotSection,
} from './input-snapshot-catalog.js';

export type SnapshotParquetBlock = {
  section: SnapshotSection;
  sectionIndex: number;
  blockIndex: number;
  rows: number;
};

type EncodedBlock = { bytes: Buffer; logicalSha256: string };

/** The executable is supplied by the trusted caller, never by a snapshot request. */
export class InputSnapshotParquetCodec {
  constructor(private readonly executable: string) {
    if (!isAbsolute(executable)) throw new InvalidInput('Snapshot Parquet executable must be an absolute path');
  }

  encode(block: SnapshotParquetBlock, source: Buffer, signal: AbortSignal): Promise<EncodedBlock> {
    return this.run(block, source, 'write', signal);
  }

  async verify(block: SnapshotParquetBlock, bytes: Buffer, signal: AbortSignal): Promise<string> {
    return (await this.run(block, bytes, 'read', signal)).logicalSha256;
  }

  private async run(block: SnapshotParquetBlock, data: Buffer, mode: 'read' | 'write', signal: AbortSignal): Promise<EncodedBlock> {
    signal.throwIfAborted();
    if (data.length > (mode === 'write' ? snapshotPartitionBytes : snapshotParquetBlockBytes))
      throw new Conflict('Snapshot Parquet input exceeds its size bound');
    const directory = await mkdtemp(join(tmpdir(), 'foundry-snapshot-parquet-'));
    const spec = join(directory, 'spec.json');
    const parquet = join(directory, 'block.parquet');
    const source = join(directory, 'source.jsonl');
    try {
      const options = { flag: 'wx', mode: 0o600, signal };
      await writeFile(spec, JSON.stringify(block), options);
      await writeFile(mode === 'write' ? source : parquet, data, options);
      const logical = await new Promise<Buffer>((resolve, reject) => {
        signal.throwIfAborted();
        const child = execFile(this.executable, [mode, spec, parquet, ...(mode === 'write' ? [source] : [])], {
          signal, killSignal: 'SIGKILL', encoding: 'buffer', maxBuffer: snapshotParquetBlockBytes,
        }, (error, stdout) => {
          void closed.then(() => {
            if (signal.aborted) reject(signal.reason);
            else if (error) reject(new Conflict(`Snapshot Parquet ${mode} rejected the block`));
            else resolve(stdout);
          });
        });
        // execFile can call back on abort before the child has closed the private files.
        const closed = new Promise<void>(resolve => { child.once('close', resolve); });
      });
      signal.throwIfAborted();
      const bytes = mode === 'write' ? await readBoundedSnapshotFile(parquet, snapshotParquetBlockBytes, signal) : data;
      return { bytes, logicalSha256: hashSnapshotBytes(logical) };
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }
}
