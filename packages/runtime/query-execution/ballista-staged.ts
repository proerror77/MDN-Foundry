import { z } from 'zod';
import { Conflict, InvalidInput, digest } from '../../core/identity.js';
import type { Access } from '../access.js';
import type { Database } from '../database.js';
import type { PublishedOntology } from '../metadata.js';
import { queryIdentity, queryScopeSchema, queryUuid } from './contracts.js';
import { snapshotCatalogId, verifyInputSnapshot, verifySnapshotFile, type InputSnapshotCatalog } from './input-snapshot-catalog.js';
import type { InputSnapshotParquetCodec } from './input-snapshot-parquet.js';
import { QueryResultService, type QueryResultOutput } from './result-service.js';
import { ballistaStatus, QueryExecutionStore, type BallistaDispatchControl, type BallistaStatus } from './store.js';

const plan = 'order-ids-with-at-least-three-units-v1';
export const ballistaStagedPlanDigest = digest({
  plan, source: 'Order', predicate: ['units', '>=', 3], select: ['id'], order: ['id', 'asc'],
});
const selection = z.strictObject({ plan: z.literal(plan), jobId: queryUuid, requestId: queryIdentity });
const installationSchema = queryScopeSchema.pick({ installationId: true, tenantId: true });
const inputShape = digest([{ kind: 'object', type: 'Order', columns: [{ name: 'units', type: 'integer', nullable: true }] }]);
const maxRows = 1_000;
const maxBytes = 2 * 1024 * 1024;
const maxFiles = 32;
const leaseMs = 30_000;

type Context = { access: Access; model: PublishedOntology };
type Observation = { status: BallistaStatus; resultId?: string };

export interface BallistaStagedReconciliation {
  observe(attemptId: string): Promise<BallistaStatus>;
  forwardCancellation(attemptId: string): Promise<{ acknowledged: boolean }>;
}

/** Server composition supplies a private transport for the single reviewed plan. */
export interface BallistaStagedTransport {
  submitOrderFilter(attemptId: string, files: readonly Uint8Array[]): Promise<string>;
  status(jobId: string): Promise<BallistaStatus>;
  cancel(jobId: string): Promise<boolean>;
  collect(jobId: string): Promise<Pick<QueryResultOutput, 'schema' | 'partitions'>>;
}

/** The transport and scheduler identity come from server composition. */
export class BallistaStagedAdapter {
  private readonly store: QueryExecutionStore;
  readonly #control: Readonly<BallistaDispatchControl>;

  constructor(private readonly db: Database, installation: z.input<typeof installationSchema>,
    private readonly catalog: InputSnapshotCatalog, private readonly parquet: InputSnapshotParquetCodec,
    private readonly results: QueryResultService, private readonly transport: BallistaStagedTransport,
    schedulerId: string, bindReconciliation?: (control: Readonly<BallistaStagedReconciliation>) => void) {
    let control!: Readonly<BallistaDispatchControl>;
    this.store = new QueryExecutionStore(db, installationSchema.parse(installation), undefined, {
      schedulerId, bind: capability => { control = capability; },
    });
    this.#control = control;
    bindReconciliation?.(Object.freeze({
      observe: async (id: string) => (await this.#observe(await this.#control.load(id))).status,
      forwardCancellation: (id: string) => this.#forwardCancellation(id),
    }));
  }

  async start(context: Context, raw: unknown, signal: AbortSignal) {
    const { jobId, requestId } = selection.parse(raw);
    const job = await this.store.getJob(context, jobId);
    if (job.queryDigest !== ballistaStagedPlanDigest || job.resultKind !== 'table' || job.budget ||
      context.access.actorOwner !== context.access.principal.owner) {
      throw new InvalidInput('The accepted job is outside the reviewed staged query');
    }
    if (job.state !== 'accepted') throw new Conflict('Query job is terminal or awaits settlement of an active attempt');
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
    const files: Uint8Array[] = [];
    for (const part of snapshot.partitions) {
      const bytes = await this.catalog.read(snapshotId, part.file, part.bytes, verification);
      // Send the bytes just checked, so the executor never reopens a mutable catalog path.
      verifySnapshotFile(part, bytes);
      files.push(bytes);
    }
    verification.throwIfAborted();
    const dispatch = await this.store.claimBallistaDispatch(context, job.id, leaseMs, job.queryDigest, job.input);
    const receipt = await dispatch(attemptId => {
      verification.throwIfAborted();
      return this.transport.submitOrderFilter(attemptId, files);
    });
    // The receipt remains durable even if the caller lost authorization during the native call.
    const current = await this.getDispatch(context, jobId);
    if (current.fence.id !== receipt.attemptId) throw new Conflict('Ballista dispatch no longer holds the job');
    return receipt;
  }

  getDispatch(context: Context, jobId: string) {
    return this.store.getBallistaDispatch(context, jobId);
  }

  async #forwardCancellation(attemptId: string): Promise<{ acknowledged: boolean }> {
    const dispatch = await this.#control.load(attemptId);
    if (dispatch.state !== 'cancelling' || dispatch.upstreamId === null) return { acknowledged: false };
    const acknowledged = z.boolean().parse(await this.transport.cancel(dispatch.upstreamId));
    if (acknowledged) await this.#control.record(attemptId, dispatch.upstreamId, 'cancelAcknowledged');
    return { acknowledged };
  }

  async #observe(dispatch: Awaited<ReturnType<BallistaDispatchControl['load']>>) {
    const { fence, upstreamId } = dispatch;
    if (dispatch.state === 'succeeded') return { status: 'successful' as const, dispatch };
    if (!['running', 'cancelling', 'reconciling'].includes(dispatch.state)) {
      throw new Conflict('Ballista dispatch no longer holds the job');
    }
    let status: BallistaStatus;
    try {
      status = upstreamId === null ? 'unknown' : ballistaStatus.parse(await this.transport.status(upstreamId));
    } catch (error) {
      await this.#control.record(fence.id, upstreamId, 'unknown');
      throw error;
    }
    return { status, dispatch: await this.#control.record(fence.id, upstreamId, status) };
  }

  /** Scoped result handoff rechecks current read authority and the original publication fence. */
  async observe(context: Context, jobId: string): Promise<Observation> {
    const { status, dispatch } = await this.#observe(await this.getDispatch(context, jobId));
    const current = await this.getDispatch(context, jobId);
    if (current.fence.id !== dispatch.fence.id) throw new Conflict('Staged query attempt no longer holds the job');
    if (status !== 'successful') return { status };
    if (current.resultId) {
      await this.store.getResult(context, jobId, current.resultId);
      return { status, resultId: current.resultId };
    }
    if (current.state !== 'running' || current.upstreamId === null) {
      throw new Conflict('Staged query attempt no longer holds the job');
    }
    const output = await this.transport.collect(current.upstreamId);
    const resultId = await this.results.publish(context, jobId, current.fence, {
      ...output, partitionCount: 1, expiresAt: current.expiresAt,
    });
    return { status, resultId };
  }
}
