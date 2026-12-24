import { z } from 'zod';
import { Conflict, InvalidInput, digest } from '../../core/identity.js';
import { parseOntologySql, type SqlParamValue } from '../../ontology/model.js';
import type { Access } from '../access.js';
import type { Database } from '../database.js';
import type { PublishedOntology } from '../metadata.js';
import { ontologySqlParamSchema } from '../ontology-sql.js';
import { queryIdentity, queryScopeSchema, queryUuid } from './contracts.js';
import { snapshotCatalogId, verifyInputSnapshot, verifySnapshotFile, type InputSnapshotCatalog } from './input-snapshot-catalog.js';
import type { InputSnapshotParquetCodec } from './input-snapshot-parquet.js';
import { QueryResultService, type QueryResultOutput } from './result-service.js';
import { ballistaStatus, QueryExecutionStore, type BallistaDispatchControl, type BallistaStatus } from './store.js';

const plan = 'order-ids-with-at-least-three-units-v1';
export const STAGED_ONTOLOGY_SQL_PLAN = 'ontology-sql-v1';
export const ballistaStagedPlanDigest = digest({
  plan, source: 'Order', predicate: ['units', '>=', 3], select: ['id'], order: ['id', 'asc'],
});

export function stagedOntologySqlPlanDigest(
  sql: string,
  parameters: Record<string, SqlParamValue> = {},
): string {
  const sortedParams = Object.fromEntries(
    Object.entries(parameters).sort(([a], [b]) => a.localeCompare(b)),
  );
  return digest({ plan: STAGED_ONTOLOGY_SQL_PLAN, sql, parameters: sortedParams });
}

const legacySelection = z.strictObject({ plan: z.literal(plan), jobId: queryUuid, requestId: queryIdentity });
const generalizedSqlSelection = z.strictObject({
  plan: z.literal(STAGED_ONTOLOGY_SQL_PLAN),
  jobId: queryUuid,
  requestId: queryIdentity,
  query: z.string().min(1).max(65_536),
  parameters: z.record(z.string().min(1).max(128), ontologySqlParamSchema).optional(),
});
const selection = z.union([legacySelection, generalizedSqlSelection]);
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

/** Server composition supplies a private transport for reviewed legacy and generalized Ontology SQL staged plans. */
export interface BallistaStagedTransport {
  submitOrderFilter(attemptId: string, files: readonly Uint8Array[]): Promise<string>;
  submitSql?(
    attemptId: string,
    request: {
      sql: string;
      parameters: Record<string, SqlParamValue>;
      files: readonly Uint8Array[];
      objectTypes: readonly string[];
      linkTypes: readonly string[];
    },
  ): Promise<string>;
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
    const parsedSelection = selection.parse(raw);
    const { jobId, requestId } = parsedSelection;
    const job = await this.store.getJob(context, jobId);

    let sqlSubmission:
      | {
          sql: string;
          parameters: Record<string, SqlParamValue>;
          objectTypes: string[];
          linkTypes: string[];
        }
      | undefined;

    if (parsedSelection.plan === plan) {
      if (job.queryDigest !== ballistaStagedPlanDigest || job.resultKind !== 'table' || job.budget ||
        context.access.actorOwner !== context.access.principal.owner) {
        throw new InvalidInput('The accepted job is outside the reviewed staged query');
      }
    } else {
      if (!this.transport.submitSql) {
        throw new Conflict('Configured staged transport does not support generalized Ontology SQL execution');
      }
      if (job.resultKind !== 'table' || job.budget) {
        throw new InvalidInput('Generalized staged SQL requires an unbudgeted table query job');
      }
      const parsedSql = parseOntologySql(parsedSelection.query, context.model);
      const mergedParams: Record<string, SqlParamValue> = { ...parsedSql.declaredDefaults };
      if (parsedSelection.parameters) {
        for (const [key, value] of Object.entries(parsedSelection.parameters)) {
          const cleanKey = key.startsWith('$') || key.startsWith('@') ? key.slice(1) : key;
          mergedParams[cleanKey] = ontologySqlParamSchema.parse(value);
        }
      }
      for (const paramName of parsedSql.parameterNames) {
        if (!Object.hasOwn(mergedParams, paramName)) {
          throw new InvalidInput(`Missing required SQL parameter: $${paramName}`);
        }
      }
      const expectedDigest = stagedOntologySqlPlanDigest(parsedSql.sql, mergedParams);
      if (job.queryDigest !== expectedDigest) {
        throw new InvalidInput('Staged SQL query digest does not match the accepted job');
      }
      const requiredObjectTypes = new Set<string>(parsedSql.objectTypes);
      for (const ifaceName of parsedSql.interfaces) {
        for (const concrete of context.model.concreteTypes(ifaceName)) {
          requiredObjectTypes.add(concrete);
        }
      }
      const declaredObjects = new Set(job.input.dependencies.objectTypes);
      const declaredLinks = new Set(job.input.dependencies.linkTypes);
      for (const t of requiredObjectTypes) {
        if (!declaredObjects.has(t)) {
          throw new InvalidInput(`Staged SQL references ObjectType "${t}" not declared in job snapshot dependencies`);
        }
      }
      for (const l of parsedSql.linkTypes) {
        if (!declaredLinks.has(l)) {
          throw new InvalidInput(`Staged SQL references LinkType "${l}" not declared in job snapshot dependencies`);
        }
      }
      sqlSubmission = {
        sql: parsedSql.sql,
        parameters: mergedParams,
        objectTypes: [...requiredObjectTypes].sort(),
        linkTypes: [...parsedSql.linkTypes].sort(),
      };
    }

    if (job.state !== 'accepted') throw new Conflict('Query job is terminal or awaits settlement of an active attempt');
    const verification = AbortSignal.any([signal, AbortSignal.timeout(20_000)]);
    const snapshot = await verifyInputSnapshot(this.catalog, job.scope, requestId, job.input.manifest, verification, this.parquet);
    const { rows: [storage] } = await this.db.query<{ id: string }>(
      `SELECT id::text FROM ${this.db.schema}.storage_identity WHERE singleton AND NOT pg_is_in_recovery()`,
    );
    const shapeOk = parsedSelection.plan === plan
      ? digest(snapshot.sections) === inputShape
      : snapshot.sections.length > 0;
    if (snapshot.format !== 'foundry-input-parquet-v1' || snapshot.storageId !== storage?.id ||
      digest({ ...snapshot.input, manifest: job.input.manifest }) !== digest(job.input) || !shapeOk ||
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
      if (sqlSubmission) {
        return this.transport.submitSql!(attemptId, { ...sqlSubmission, files });
      }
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
