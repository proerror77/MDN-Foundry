import { z } from 'zod';
import { Conflict, InvalidInput, digest } from '../../core/identity.js';
import type { Access } from '../access.js';
import type { Database } from '../database.js';
import type { PublishedOntology } from '../metadata.js';
import { queryIdentity, queryScopeSchema, queryUuid, type QueryAttemptControl, type QueryAttemptTarget } from './contracts.js';
import { snapshotCatalogId, verifyInputSnapshot, verifySnapshotFile, type InputSnapshotCatalog } from './input-snapshot-catalog.js';
import type { InputSnapshotParquetCodec } from './input-snapshot-parquet.js';
import { QueryResultService, type QueryResultOutput } from './result-service.js';
import { QueryExecutionStore } from './store.js';

const plan = 'order-ids-with-at-least-three-units-v1';
export const ballistaStagedPlanDigest = digest({
  plan, source: 'Order', predicate: ['units', '>=', 3], select: ['id'], order: ['id', 'asc'],
});
const selection = z.strictObject({ plan: z.literal(plan), jobId: queryUuid, requestId: queryIdentity });
const executorId = z.string().regex(/^[A-Za-z0-9]{1,64}$/);
const installationSchema = queryScopeSchema.pick({ installationId: true, tenantId: true });
const inputShape = digest([{ kind: 'object', type: 'Order', columns: [{ name: 'units', type: 'integer', nullable: true }] }]);
const maxRows = 1_000;
const maxBytes = 2 * 1024 * 1024;
const maxFiles = 32;
const leaseMs = 30_000;

type Context = { access: Access; model: PublishedOntology };
type NativeStatus = 'unknown' | 'queued' | 'running' | 'failed' | 'cancelled' | 'successful';
type Receipt = Readonly<{ jobId: string; executorJobId: string }>;

/** Server composition supplies a private transport for the single reviewed plan. */
export interface BallistaStagedTransport {
  submitOrderFilter(attemptId: string, files: readonly Uint8Array[]): Promise<string>;
  status(jobId: string): Promise<NativeStatus>;
  cancel(jobId: string): Promise<boolean>;
  collect(jobId: string): Promise<Pick<QueryResultOutput, 'schema' | 'partitions'>>;
}

/** Internal integration. Receipts are valid only in the adapter instance that submitted them. */
export class BallistaStagedAdapter {
  private readonly store: QueryExecutionStore;
  private readonly control: Readonly<QueryAttemptControl>;
  private readonly receipts = new WeakMap<Receipt, QueryAttemptTarget>();

  constructor(private readonly db: Database, installation: z.input<typeof installationSchema>,
    private readonly catalog: InputSnapshotCatalog, private readonly parquet: InputSnapshotParquetCodec,
    private readonly results: QueryResultService, private readonly transport: BallistaStagedTransport) {
    let control!: Readonly<QueryAttemptControl>;
    this.store = new QueryExecutionStore(db, installationSchema.parse(installation), capability => { control = capability; });
    this.control = control;
  }

  async start(context: Context, raw: unknown, signal: AbortSignal): Promise<Receipt> {
    const { jobId, requestId } = selection.parse(raw);
    const job = await this.store.getJob(context, jobId);
    if (job.state !== 'accepted' || job.queryDigest !== ballistaStagedPlanDigest || job.resultKind !== 'table' || job.budget ||
      context.access.actorOwner !== context.access.principal.owner) {
      throw new InvalidInput('The accepted job is outside the reviewed staged query');
    }
    const verification = AbortSignal.any([signal, AbortSignal.timeout(20_000)]);
    const snapshot = await verifyInputSnapshot(this.catalog, job.scope, requestId, job.input.manifest, verification, this.parquet);
    const { rows: [storage] } = await this.db.query<{ id: string }>(
      `SELECT id::text FROM ${this.db.schema}.storage_identity WHERE singleton AND NOT pg_is_in_recovery()`,
    );
    if (snapshot.format !== 'foundry-input-parquet-v1' || snapshot.storageId !== storage?.id ||
      digest({ ...snapshot.input, manifest: job.input.manifest }) !== digest(job.input) || digest(snapshot.sections) !== inputShape ||
      !snapshot.rows || snapshot.rows > maxRows || snapshot.bytes > maxBytes || snapshot.partitions.length > maxFiles) {
      throw new InvalidInput('Snapshot is outside the reviewed staged query');
    }
    const snapshotId = snapshotCatalogId(job.scope, requestId);
    const files = [];
    for (const part of snapshot.partitions) {
      const bytes = await this.catalog.read(snapshotId, part.file, part.bytes, verification);
      // Send the bytes just checked, so the executor never reopens a mutable catalog path.
      verifySnapshotFile(part, bytes);
      files.push(bytes);
    }
    verification.throwIfAborted();
    const attempt = await this.store.claimAttempt(context, job.id, leaseMs, null);
    const target = {
      jobId, scope: job.scope, dataOwner: context.access.principal.owner,
      fence: { id: attempt.id, generation: attempt.generation },
    };
    try {
      signal.throwIfAborted();
      const executorJobId = executorId.parse(await this.transport.submitOrderFilter(attempt.id, files));
      const receipt = Object.freeze({ jobId, executorJobId });
      this.receipts.set(receipt, target);
      return receipt;
    } catch (error) {
      // The dispatch may have reached the scheduler even if the reply was lost.
      await this.control.requestStop(target);
      throw error;
    }
  }

  private target(receipt: Receipt) {
    const target = this.receipts.get(receipt);
    if (!target) throw new InvalidInput('Unknown staged query receipt');
    return target;
  }

  async forwardCancellation(context: Context, receipt: Receipt): Promise<{ acknowledged: boolean }> {
    const target = this.target(receipt);
    // A stale receipt must not cancel a replacement. The owning store accepts cancellation first.
    const job = await this.store.getJob(context, target.jobId);
    if (job.state !== 'cancelling' || job.generation !== target.fence.generation) return { acknowledged: false };
    // An acknowledgement never settles the local attempt.
    return { acknowledged: await this.transport.cancel(receipt.executorJobId) };
  }

  async observe(context: Context, receipt: Receipt): Promise<{ status: NativeStatus; resultId?: string }> {
    const target = this.target(receipt);
    const job = await this.store.getJob(context, target.jobId);
    const status = await this.transport.status(receipt.executorJobId);
    if (status === 'successful') {
      if (job.generation === target.fence.generation && job.resultId) return { status, resultId: job.resultId };
      if (job.state !== 'running' || job.generation !== target.fence.generation)
        throw new Conflict('Staged query attempt no longer holds the job');
      const output = await this.transport.collect(receipt.executorJobId);
      // The staged global sort must produce exactly one final partition.
      const resultId = await this.results.publish(context, target.jobId, target.fence, {
        ...output, partitionCount: 1, expiresAt: job.expiresAt,
      });
      return { status, resultId };
    }
    if (status === 'failed' || status === 'cancelled') {
      // Scheduler status alone does not certify that the executors stopped.
      await this.control.requestStop(target);
    }
    return { status };
  }
}
