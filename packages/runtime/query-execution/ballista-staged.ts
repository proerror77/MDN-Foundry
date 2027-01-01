import { z } from 'zod';
import { Conflict, InvalidInput, digest } from '../../core/identity.js';
import { parseOntologySql, type SqlParamValue } from '../../ontology/model.js';
import type { Access } from '../access.js';
import type { Database } from '../database.js';
import type { PublishedOntology } from '../published-ontology.js';
import { ontologySqlParamSchema } from '../ontology-sql.js';
import { queryIdentity, queryScopeSchema, queryUuid, type QueryUsage } from './contracts.js';
import {
  snapshotCaps,
  snapshotCatalogId,
  snapshotCellType,
  verifyInputSnapshot,
  verifySnapshotFile,
  type InputSnapshotCatalog,
  type SnapshotSection,
} from './input-snapshot-catalog.js';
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
  options: { maxRows?: number } = {},
): string {
  const sortedParams = Object.fromEntries(
    Object.entries(parameters).sort(([a], [b]) => a.localeCompare(b)),
  );
  if (options.maxRows !== undefined) {
    return digest({ plan: STAGED_ONTOLOGY_SQL_PLAN, sql, parameters: sortedParams, maxRows: options.maxRows });
  }
  return digest({ plan: STAGED_ONTOLOGY_SQL_PLAN, sql, parameters: sortedParams });
}

const legacySelection = z.strictObject({ plan: z.literal(plan), jobId: queryUuid, requestId: queryIdentity });
const generalizedSqlSelection = z.strictObject({
  plan: z.literal(STAGED_ONTOLOGY_SQL_PLAN),
  jobId: queryUuid,
  requestId: queryIdentity,
  query: z.string().min(1).max(65_536),
  parameters: z.record(z.string().min(1).max(128), ontologySqlParamSchema).optional(),
  maxRows: z.number().int().min(1).max(250_000).optional(),
});
const selection = z.union([legacySelection, generalizedSqlSelection]);
const installationSchema = queryScopeSchema.pick({ installationId: true, tenantId: true });
const inputShape = digest([{ kind: 'object', type: 'Order', columns: [{ name: 'units', type: 'integer', nullable: true }] }]);

const defaultBounds = Object.freeze({
  maxRows: 1_000,
  maxBytes: 2 * 1024 * 1024,
  maxFiles: 32,
  leaseMs: 30_000,
});

export const ballistaStagedBoundsSchema = z.strictObject({
  maxRows: z.number().int().min(1).max(snapshotCaps.rows).default(defaultBounds.maxRows),
  maxBytes: z.number().int().min(1024).max(snapshotCaps.bytes).default(defaultBounds.maxBytes),
  maxFiles: z.number().int().min(1).max(snapshotCaps.partitions).default(defaultBounds.maxFiles),
  leaseMs: z.number().int().min(1_000).max(600_000).default(defaultBounds.leaseMs),
});
export type BallistaStagedBounds = z.input<typeof ballistaStagedBoundsSchema>;

export type StagedScalarColumnMeta = {
  name: string;
  type: 'string' | 'boolean' | 'number' | 'integer';
  nullable: boolean;
};

export interface StagedDeclaredObjectSchema {
  name: string;
  primaryKey?: string;
  columns: readonly StagedScalarColumnMeta[];
  hiddenColumns: readonly StagedScalarColumnMeta[];
}

export interface StagedDeclaredInterfaceSchema {
  name: string;
  columns: readonly StagedScalarColumnMeta[];
  concreteTypes: readonly string[];
  propertyMaps?: Readonly<Record<string, Readonly<Record<string, string>>>>;
}

export interface BallistaCollectedOutput extends Pick<QueryResultOutput, 'schema' | 'partitions'> {
  releaseAfterPublish?: () => Promise<unknown>;
  partitionCount?: number;
  usage?: Partial<Omit<QueryUsage, 'resultRows' | 'resultBytes'>>;
}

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
      objectSchemas?: readonly StagedDeclaredObjectSchema[];
      interfaceSchemas?: readonly StagedDeclaredInterfaceSchema[];
      maxRows?: number;
    },
  ): Promise<string>;
  status(jobId: string): Promise<BallistaStatus>;
  cancel(jobId: string): Promise<boolean>;
  collect(jobId: string): Promise<BallistaCollectedOutput>;
}

function buildObjectAndInterfaceSchemas(
  context: Context,
  objectTypes: readonly string[],
  interfaceNames: readonly string[],
  sections: readonly SnapshotSection[],
): {
  objectSchemas: StagedDeclaredObjectSchema[];
  interfaceSchemas: StagedDeclaredInterfaceSchema[];
} {
  const sectionByType = new Map<string, Extract<SnapshotSection, { kind: 'object' }>>();
  for (const sec of sections) {
    if (sec.kind === 'object') {
      sectionByType.set(sec.type, sec);
    }
  }
  const objectSchemas: StagedDeclaredObjectSchema[] = [];
  for (const typeName of objectTypes) {
    if (!context.model.objects.has(typeName)) continue;
    const def = context.model.object(typeName);
    const sec = sectionByType.get(typeName);
    const visibleNames = new Set<string>(sec?.columns.map(c => c.name) ?? []);
    const columns: StagedScalarColumnMeta[] = sec
      ? sec.columns.map(c => ({ name: c.name, type: c.type, nullable: true }))
      : [];
    const hiddenColumns: StagedScalarColumnMeta[] = [];

    for (const [propName, prop] of Object.entries(def.properties)) {
      if (prop.derived) continue;
      const parsedType = snapshotCellType.safeParse(prop.schema.type);
      if (!parsedType.success) continue;
      const vis = context.access.cellVisibility(context.model, typeName, propName);
      if (!vis.visible) {
        hiddenColumns.push({ name: propName, type: parsedType.data, nullable: true });
      } else if (!sec && !visibleNames.has(propName)) {
        columns.push({ name: propName, type: parsedType.data, nullable: true });
        visibleNames.add(propName);
      }
    }
    objectSchemas.push({
      name: typeName,
      primaryKey: def.primaryKey,
      columns,
      hiddenColumns,
    });
  }

  const interfaceSchemas: StagedDeclaredInterfaceSchema[] = [];
  for (const ifaceName of interfaceNames) {
    const ifaceDef = context.model.interfaces.get(ifaceName);
    if (!ifaceDef) continue;
    const cols: StagedScalarColumnMeta[] = [];
    for (const [propName, propDef] of Object.entries(ifaceDef.properties)) {
      const rawType = (propDef as { schema?: { type?: unknown }; type?: unknown }).schema?.type
        ?? (propDef as { type?: unknown }).type;
      const parsedType = snapshotCellType.safeParse(rawType);
      if (parsedType.success) {
        cols.push({ name: propName, type: parsedType.data, nullable: true });
      }
    }
    const concreteTypes = [...context.model.concreteTypes(ifaceName)].sort();
    const propertyMaps: Record<string, Record<string, string>> = {};
    for (const ct of concreteTypes) {
      if (!context.model.objects.has(ct)) continue;
      const binding = context.model.object(ct).interfaces[ifaceName];
      if (binding?.properties) {
        propertyMaps[ct] = { ...binding.properties };
      }
    }
    interfaceSchemas.push({
      name: ifaceName,
      columns: cols,
      concreteTypes,
      propertyMaps,
    });
  }
  return { objectSchemas, interfaceSchemas };
}

/** The transport and scheduler identity come from server composition. */
export class BallistaStagedAdapter {
  private readonly store: QueryExecutionStore;
  private readonly bounds: z.output<typeof ballistaStagedBoundsSchema>;
  readonly #control: Readonly<BallistaDispatchControl>;

  constructor(
    private readonly db: Database,
    installation: z.input<typeof installationSchema>,
    private readonly catalog: InputSnapshotCatalog,
    private readonly parquet: InputSnapshotParquetCodec,
    private readonly results: QueryResultService,
    private readonly transport: BallistaStagedTransport,
    schedulerId: string,
    bindReconciliation?: (control: Readonly<BallistaStagedReconciliation>) => void,
    bounds?: BallistaStagedBounds,
  ) {
    let control!: Readonly<BallistaDispatchControl>;
    this.bounds = ballistaStagedBoundsSchema.parse(bounds ?? {});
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
          interfaces: string[];
          maxRows?: number;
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
      const expectedDigest = stagedOntologySqlPlanDigest(parsedSql.sql, mergedParams, {
        maxRows: parsedSelection.maxRows,
      });
      if (job.queryDigest !== expectedDigest) {
        throw new InvalidInput('Staged SQL query digest does not match the accepted job');
      }
      const requiredObjectTypes = new Set<string>(parsedSql.objectTypes);
      for (const ifaceName of parsedSql.interfaces) {
        for (const concrete of context.model.concreteTypes(ifaceName)) {
          requiredObjectTypes.add(concrete);
        }
      }
      for (const linkName of parsedSql.linkTypes) {
        const link = context.model.links.get(linkName);
        if (link) {
          requiredObjectTypes.add(link.from.type);
          requiredObjectTypes.add(link.to.type);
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
        interfaces: [...parsedSql.interfaces].sort(),
        ...(parsedSelection.maxRows !== undefined ? { maxRows: parsedSelection.maxRows } : {}),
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
    const rowsOk = parsedSelection.plan === plan
      ? snapshot.rows > 0 && snapshot.rows <= this.bounds.maxRows
      : snapshot.rows >= 0 && snapshot.rows <= this.bounds.maxRows;
    if (
      snapshot.format !== 'foundry-input-parquet-v1' ||
      snapshot.storageId !== storage?.id ||
      digest({ ...snapshot.input, manifest: job.input.manifest }) !== digest(job.input) ||
      !shapeOk ||
      !rowsOk ||
      snapshot.bytes > this.bounds.maxBytes ||
      snapshot.partitions.length > this.bounds.maxFiles
    ) {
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
    const dispatch = await this.store.claimBallistaDispatch(context, job.id, this.bounds.leaseMs, job.queryDigest, job.input);
    const receipt = await dispatch(attemptId => {
      verification.throwIfAborted();
      if (sqlSubmission) {
        const { objectSchemas, interfaceSchemas } = buildObjectAndInterfaceSchemas(
          context,
          sqlSubmission.objectTypes,
          sqlSubmission.interfaces,
          snapshot.sections,
        );
        return this.transport.submitSql!(attemptId, {
          sql: sqlSubmission.sql,
          parameters: sqlSubmission.parameters,
          files,
          objectTypes: sqlSubmission.objectTypes,
          linkTypes: sqlSubmission.linkTypes,
          objectSchemas,
          interfaceSchemas,
          ...(sqlSubmission.maxRows !== undefined ? { maxRows: sqlSubmission.maxRows } : {}),
        });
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
    const normalizedUsage = output.usage
      ? {
          scannedBytes: output.usage.scannedBytes ?? null,
          shuffleBytes: output.usage.shuffleBytes ?? null,
          spillBytes: output.usage.spillBytes ?? null,
          cpuMilliseconds: output.usage.cpuMilliseconds ?? null,
          wallMilliseconds: output.usage.wallMilliseconds ?? null,
        }
      : undefined;
    const resultId = await this.results.publish(
      context,
      jobId,
      current.fence,
      {
        schema: output.schema,
        partitions: output.partitions,
        partitionCount: output.partitionCount ?? 1,
        expiresAt: current.expiresAt,
      },
      normalizedUsage,
    );
    // Until publication is durable the worker owns the only retryable copy.
    if (output.releaseAfterPublish) await output.releaseAfterPublish().catch(() => {});
    return { status, resultId };
  }
}
