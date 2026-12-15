import { parquetMetadata } from 'hyparquet';
import { InvalidInput } from '../../core/identity.js';
import { probeParquetBuffer, readParquetRows } from '../parquet-input.js';
import { resultLimits } from './result-files.js';

export type ResultRow = Record<string, unknown>;

/** A server-selected decoder. It must fully decode a partition within its resource limits. */
export interface QueryResultCodec {
  readonly id: string;
  decode(bytes: Buffer<ArrayBuffer>): Promise<{ schema: unknown; rows: readonly ResultRow[] }>;
}

export const parquetQueryResultCodec: QueryResultCodec = Object.freeze({
  id: 'parquet-v1',
  async decode(bytes: Buffer<ArrayBuffer>) {
    const probe = probeParquetBuffer(bytes);
    if (probe.rowCount > resultLimits.partitionRows) throw new InvalidInput('Parquet result exceeds the partition row limit');
    // Bind the complete physical/logical schema, including decimal precision and nested column types.
    const schema = parquetMetadata(bytes, { geoparquet: false }).schema;
    const rows = (await readParquetRows(bytes)).map(row => row.data);
    if (rows.length !== probe.rowCount) throw new InvalidInput('Parquet decoded row count is inconsistent');
    return { schema, rows };
  },
});
