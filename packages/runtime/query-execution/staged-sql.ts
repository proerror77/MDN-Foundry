import { createHash, randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { parquetSchema, type SchemaElement, type SchemaTree } from 'hyparquet';
import { isListLike } from 'hyparquet/src/schema.js';
import { z } from 'zod';
import { foundryEnv } from '../../core/env-compat.js';
import { Conflict, InvalidInput, NotFound, digest } from '../../core/identity.js';
import { parseOntologySql, type SqlParamValue } from '../../ontology/model.js';
import type { Access } from '../access.js';
import type { BlobStore } from '../blob-store.js';
import type { Database } from '../database.js';
import type { KernelClient } from '../kernel/client.js';
import type { KernelSource } from '../kernel/routing.js';
import type { PublishedOntology } from '../metadata.js';
import type { Objects } from '../objects.js';
import {
  executeOntologySql,
  ontologySqlParamSchema,
  type OntologySqlReadEvidence,
} from '../ontology-sql.js';
import {
  BallistaStagedAdapter,
  STAGED_ONTOLOGY_SQL_PLAN,
  stagedOntologySqlPlanDigest,
  type BallistaStagedBounds,
  type BallistaStagedReconciliation,
  type BallistaStagedTransport,
} from './ballista-staged.js';
import {
  queryIdentity,
  queryUuid,
  type QueryAttemptControl,
  type QueryInputSnapshot,
  type QueryJob,
  type QueryScope,
  type ResultManifest,
} from './contracts.js';
import {
  BlobBackedInputSnapshotCatalog,
  LocalInputSnapshotCatalog,
  snapshotCaps,
  snapshotCellType,
  type InputSnapshotCatalog,
} from './input-snapshot-catalog.js';
import { InputSnapshotParquetCodec } from './input-snapshot-parquet.js';
import { QueryInputSnapshotExporter } from './input-snapshot.js';
import {
  configuredBallistaTransport,
  resolveInputSnapshotBinary,
} from './native-ballista-transport.js';
import { QueryResultService } from './result-service.js';
import { initializeQueryExecution, QueryExecutionStore } from './store.js';

const DEFAULT_INSTALLATION_ID = 'foundry-runtime';
const DEFAULT_TENANT_ID = '00000000-0000-4000-8000-000000000001';
const DEFAULT_TTL_SECONDS = 3600;
const MAX_TTL_SECONDS = 86_400;
const DEFAULT_PAGE_LIMIT = 500;
const MAX_PAGE_LIMIT = 5_000;

export const stagedSqlEngineSchema = z.enum(['auto', 'kernel', 'ballista']);
export type StagedSqlEngine = z.infer<typeof stagedSqlEngineSchema>;

export const submitStagedSqlQuerySchema = z.strictObject({
  query: z.string().min(1).max(65_536),
  parameters: z.record(z.string().min(1).max(128), ontologySqlParamSchema).optional(),
  idempotencyKey: queryIdentity.optional(),
  logicalOperationId: queryUuid.optional(),
  maxRows: z.number().int().min(1).max(250_000).optional(),
  timeoutMs: z.number().int().min(100).max(300_000).optional(),
  ttlSeconds: z.number().int().min(60).max(MAX_TTL_SECONDS).default(DEFAULT_TTL_SECONDS),
  explain: z.boolean().optional(),
  executeImmediately: z.boolean().default(true),
  engine: stagedSqlEngineSchema.default('auto'),
});
export type SubmitStagedSqlQueryInput = z.input<typeof submitStagedSqlQuerySchema>;

export const getStagedSqlJobSchema = z.strictObject({
  jobId: queryUuid,
});

export const readStagedSqlResultSchema = z.strictObject({
  jobId: queryUuid,
  resultId: queryUuid.optional(),
  offset: z.number().int().min(0).default(0),
  limit: z.number().int().min(1).max(MAX_PAGE_LIMIT).default(DEFAULT_PAGE_LIMIT),
});

export const cancelStagedSqlJobSchema = z.strictObject({
  jobId: queryUuid,
});

export interface StagedSqlResultPayload {
  jobId: string;
  resultId: string;
  columns: { name: string; dataType: string }[];
  rows: Record<string, unknown>[];
  rowCount: number;
  totalRows: number;
  offset: number;
  hasMore: boolean;
  nextOffset: number | null;
  truncated: boolean;
  readEvidence: OntologySqlReadEvidence;
  explainPlan?: string;
  expiresAt: string;
  executionEngine?: 'kernel' | 'ballista';
}

export interface SubmitStagedSqlQueryResult {
  job: QueryJob;
  resultId: string | null;
  columns?: { name: string; dataType: string }[];
  rowCount?: number;
  truncated?: boolean;
  executionMs?: number;
  explainPlan?: string;
  readEvidence?: OntologySqlReadEvidence;
  executionEngine?: 'kernel' | 'ballista';
}

export function stagedSqlQueryDigest(
  sql: string,
  parameters: Record<string, SqlParamValue> = {},
  options: { maxRows?: number; explain?: boolean } = {},
): string {
  const sortedParams = Object.fromEntries(
    Object.entries(parameters).sort(([a], [b]) => a.localeCompare(b)),
  );
  return digest({
    plan: 'staged-ontology-sql-v1',
    sql,
    parameters: sortedParams,
    maxRows: options.maxRows ?? null,
    explain: Boolean(options.explain),
  });
}

function sha256Hex(payload: string): string {
  return createHash('sha256').update(payload, 'utf8').digest('hex');
}

function tenantUuidFor(scopeOwner: string): string {
  const hash = createHash('sha256').update(`mdn-staged-sql-tenant:${scopeOwner}`, 'utf8').digest('hex');
  return `${hash.slice(0, 8)}-${hash.slice(8, 12)}-4${hash.slice(13, 16)}-a${hash.slice(17, 20)}-${hash.slice(20, 32)}`;
}

export interface StagedBallistaRuntimeOptions {
  transport: BallistaStagedTransport;
  schedulerId?: string;
  catalog?: InputSnapshotCatalog;
  catalogRoot?: string;
  blobStore?: BlobStore;
  resultRoot: string;
  cursorKey: Uint8Array;
  snapshotBinary?: string;
  bounds?: BallistaStagedBounds;
  pollIntervalMs?: number;
}

export interface StagedOntologySqlServiceOptions {
  installationId?: string;
  tenantId?: string;
  kernel?: KernelClient;
  kernels?: KernelSource;
  ballista?: StagedBallistaRuntimeOptions;
}

interface BallistaWiring {
  schedulerId: string;
  transport: BallistaStagedTransport;
  catalog: InputSnapshotCatalog;
  codec: InputSnapshotParquetCodec;
  exporter: QueryInputSnapshotExporter;
  results: QueryResultService;
  adapter: BallistaStagedAdapter;
  reconciliation: Readonly<BallistaStagedReconciliation>;
  pollIntervalMs: number;
}

export interface StagedSqlRetentionOptions {
  now?: Date;
  /** Grace window (ms) after job/result expiration before terminal `query_jobs` ledger rows are purged. Default 0. */
  jobRetentionMs?: number;
  /** Age threshold (ms) for reaping published/staged input snapshot directories. Default 3_600_000 (1h). */
  snapshotTtlMs?: number;
  owner?: string;
  dryRun?: boolean;
}

export interface StagedSqlRetentionResult {
  dryRun: boolean;
  cutoff: string;
  deleted: {
    stagedQueryResults: number;
    stagedBallistaJobs: number;
    expiredAcceptedJobs: number;
    terminalQueryJobs: number;
    resultPartitionBatches: number;
    inputSnapshots: number;
    releasedWorkerJobs: number;
  };
}

interface StoredBallistaJobMetadata {
  requestId: string;
  sql: string;
  parameters: Record<string, SqlParamValue>;
  maxRows: number | null;
  columns: { name: string; dataType: string }[] | null;
  readEvidence: OntologySqlReadEvidence;
}

function inferColumnDataType(value: unknown): string {
  if (typeof value === 'boolean') return 'boolean';
  if (typeof value === 'number') return Number.isInteger(value) ? 'integer' : 'number';
  if (typeof value === 'string') return 'string';
  if (Array.isArray(value)) return 'array<unknown>';
  return 'unknown';
}

function parquetElementScalarDataType(element: SchemaElement): string {
  const logical = element.logical_type?.type ?? element.converted_type;
  if (logical === 'NULL') return 'null';
  if (logical === 'DECIMAL' || logical === 'FLOAT16') return 'number';
  if (logical === 'INTEGER') return 'integer';
  if (
    logical === 'STRING' ||
    logical === 'UTF8' ||
    logical === 'ENUM' ||
    logical === 'UUID' ||
    logical === 'JSON' ||
    logical === 'DATE' ||
    logical === 'TIME' ||
    logical === 'TIME_MILLIS' ||
    logical === 'TIME_MICROS' ||
    logical?.startsWith('TIMESTAMP')
  ) {
    return 'string';
  }
  switch (element.type) {
    case 'BOOLEAN':
      return 'boolean';
    case 'INT32':
    case 'INT64':
      return 'integer';
    case 'FLOAT':
    case 'DOUBLE':
      return 'number';
    case 'INT96':
      return 'string';
    case 'BYTE_ARRAY':
    case 'FIXED_LEN_BYTE_ARRAY':
      return 'binary';
    default:
      return 'unknown';
  }
}

function parquetFieldDataType(field: SchemaTree): string {
  const logical = field.element.logical_type?.type ?? field.element.converted_type;
  if (isListLike(field) || logical === 'LIST') {
    const listGroup = field.children[0];
    const itemField = listGroup ? (listGroup.children[0] ?? listGroup) : undefined;
    return `array<${itemField ? parquetFieldDataType(itemField) : 'unknown'}>`;
  }
  if (field.element.repetition_type === 'REPEATED' && field.children.length === 0) {
    return `array<${parquetElementScalarDataType(field.element)}>`;
  }
  if (field.children.length > 0) {
    return 'json';
  }
  return parquetElementScalarDataType(field.element);
}

function columnsFromDeclaredSchema(rawSchema: unknown): { name: string; dataType: string }[] | null {
  if (Array.isArray(rawSchema) && rawSchema.length > 0) {
    const first = rawSchema[0];
    if (first && typeof first === 'object' && 'name' in first && typeof (first as { name?: unknown }).name === 'string') {
      if ('dataType' in first && typeof (first as { dataType?: unknown }).dataType === 'string') {
        return (rawSchema as { name: string; dataType: string }[]).map(col => ({
          name: col.name,
          dataType: col.dataType,
        }));
      }
      try {
        const tree = parquetSchema({ schema: rawSchema as SchemaElement[] });
        return tree.children.map(field => ({
          name: field.element.name,
          dataType: parquetFieldDataType(field),
        }));
      } catch {
        return null;
      }
    }
  }
  if (rawSchema && typeof rawSchema === 'object' && 'columns' in rawSchema) {
    const cols = (rawSchema as { columns?: unknown }).columns;
    if (
      Array.isArray(cols) &&
      cols.every(
        c =>
          c &&
          typeof c === 'object' &&
          typeof (c as { name?: unknown }).name === 'string' &&
          typeof (c as { dataType?: unknown }).dataType === 'string',
      )
    ) {
      return (cols as { name: string; dataType: string }[]).map(col => ({
        name: col.name,
        dataType: col.dataType,
      }));
    }
  }
  return null;
}

function resolveConfiguredBallistaOptions(
  env: NodeJS.ProcessEnv = process.env,
): StagedBallistaRuntimeOptions | undefined {
  const transport = configuredBallistaTransport(env);
  if (!transport) return undefined;
  const workRoot = foundryEnv('BALLISTA_STORAGE_DIR', env)?.trim() || foundryEnv('PIPELINE_SNAPSHOT_DIR', env)?.trim();
  if (!workRoot) return undefined;
  const rawKey = foundryEnv('BALLISTA_CURSOR_KEY', env)?.trim();
  const cursorKey = rawKey
    ? createHash('sha256').update(rawKey, 'utf8').digest()
    : createHash('sha256').update(`mdn-ballista-cursor:${workRoot}`, 'utf8').digest();
  return {
    transport,
    schedulerId: foundryEnv('BALLISTA_SCHEDULER_ID', env)?.trim() || 'foundry-ballista-cluster',
    catalogRoot: join(workRoot, 'staged-input-catalog'),
    resultRoot: join(workRoot, 'staged-query-results'),
    cursorKey,
  };
}

/**
 * Generalized durable staged Ontology SQL execution service backed by `QueryExecutionStore`,
 * supporting BOTH:
 * 1. Fast in-memory DataFusion Query Kernel execution (`engine: 'kernel'`), and
 * 2. Distributed out-of-core Ballista staged execution (`engine: 'ballista'`) via verified
 *    MVCC `foundry-input-parquet-v1` snapshots, fenced `query_ballista_dispatches`, and
 *    multi-partition Parquet `QueryResultService` staging.
 */
export class StagedOntologySqlService {
  private readonly installation: Pick<QueryScope, 'installationId' | 'tenantId'>;
  private readonly store: QueryExecutionStore;
  private readonly attemptControl: Readonly<QueryAttemptControl>;
  private readonly ballista?: BallistaWiring;
  private initialized?: Promise<void>;

  constructor(
    private readonly db: Database,
    private readonly options: StagedOntologySqlServiceOptions = {},
  ) {
    this.installation = {
      installationId: options.installationId ?? DEFAULT_INSTALLATION_ID,
      tenantId: options.tenantId ?? DEFAULT_TENANT_ID,
    };
    let control!: Readonly<QueryAttemptControl>;
    this.store = new QueryExecutionStore(db, this.installation, cap => {
      control = cap;
    });
    this.attemptControl = control;

    const ballistaCfg = options.ballista ?? resolveConfiguredBallistaOptions();
    if (ballistaCfg) {
      const snapshotBin = ballistaCfg.snapshotBinary ?? resolveInputSnapshotBinary();
      if (!snapshotBin) {
        throw new Conflict('Ballista staged SQL requires the native eigos-input-snapshot binary');
      }
      const catalog =
        ballistaCfg.catalog ??
        (ballistaCfg.blobStore
          ? new BlobBackedInputSnapshotCatalog(ballistaCfg.blobStore)
          : ballistaCfg.catalogRoot
            ? new LocalInputSnapshotCatalog(ballistaCfg.catalogRoot)
            : (() => {
                throw new InvalidInput('Ballista staged SQL requires catalog, blobStore, or catalogRoot');
              })());
      const codec = new InputSnapshotParquetCodec(snapshotBin);
      const bounds: BallistaStagedBounds = ballistaCfg.bounds ?? {
        maxRows: snapshotCaps.rows,
        maxBytes: snapshotCaps.bytes,
        maxFiles: snapshotCaps.partitions,
        leaseMs: 120_000,
      };
      const exporter = new QueryInputSnapshotExporter(
        db,
        this.installation,
        catalog,
        {
          maxRows: bounds.maxRows ?? snapshotCaps.rows,
          maxBytes: bounds.maxBytes ?? snapshotCaps.bytes,
          maxPartitions: bounds.maxFiles ?? snapshotCaps.partitions,
          timeoutMs: 60_000,
        },
        codec,
      );
      const results = new QueryResultService(db, this.installation, ballistaCfg.resultRoot, ballistaCfg.cursorKey);
      const schedulerId = ballistaCfg.schedulerId ?? 'foundry-ballista-cluster';
      let reconciliation!: Readonly<BallistaStagedReconciliation>;
      const adapter = new BallistaStagedAdapter(
        db,
        this.installation,
        catalog,
        codec,
        results,
        ballistaCfg.transport,
        schedulerId,
        cap => {
          reconciliation = cap;
        },
        bounds,
      );
      this.ballista = {
        schedulerId,
        transport: ballistaCfg.transport,
        catalog,
        codec,
        exporter,
        results,
        adapter,
        reconciliation,
        pollIntervalMs: Math.max(10, ballistaCfg.pollIntervalMs ?? 50),
      };
    }
  }

  get hasBallistaBackend(): boolean {
    return this.ballista !== undefined;
  }

  private ensureInitialized(): Promise<void> {
    return this.initialized ??= (async () => {
      await initializeQueryExecution(this.db);
      await this.db.transaction(async client => {
        await this.db.query(
          'SELECT pg_advisory_xact_lock(hashtextextended($1,0))',
          [this.db.lockKey('staged-sql-results-schema')],
          client,
        );
        await this.db.query(
          `CREATE TABLE IF NOT EXISTS ${this.db.schema}.staged_query_results (
             result_id uuid PRIMARY KEY,
             job_id uuid NOT NULL REFERENCES ${this.db.schema}.query_jobs(id) ON DELETE CASCADE,
             installation text NOT NULL,
             tenant text NOT NULL,
             ontology text NOT NULL,
             actor text NOT NULL,
             data_owner text NOT NULL,
             columns jsonb NOT NULL,
             rows jsonb NOT NULL,
             row_count integer NOT NULL CHECK (row_count >= 0),
             truncated boolean NOT NULL,
             read_evidence jsonb NOT NULL,
             explain_plan text,
             created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
             expires_at timestamptz NOT NULL
           );
           CREATE INDEX IF NOT EXISTS staged_query_results_job_lookup
             ON ${this.db.schema}.staged_query_results (job_id, result_id);
           CREATE TABLE IF NOT EXISTS ${this.db.schema}.staged_ballista_jobs (
             job_id uuid PRIMARY KEY REFERENCES ${this.db.schema}.query_jobs(id) ON DELETE CASCADE,
             installation text NOT NULL,
             tenant text NOT NULL,
             ontology text NOT NULL,
             actor text NOT NULL,
             data_owner text NOT NULL,
             request_id text NOT NULL,
             sql_query text NOT NULL,
             parameters jsonb NOT NULL,
             max_rows integer,
             columns jsonb,
             read_evidence jsonb NOT NULL,
             created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
             expires_at timestamptz NOT NULL
           );`,
          [],
          client,
        );
      });
    })().catch(error => {
      this.initialized = undefined;
      throw error;
    });
  }

  private async buildKernelSnapshot(
    access: Access,
    model: PublishedOntology,
    graph: Objects,
    parsed: ReturnType<typeof parseOntologySql>,
  ): Promise<QueryInputSnapshot> {
    const objectTypes = new Set<string>(parsed.objectTypes);
    for (const ifaceName of parsed.interfaces) {
      for (const concrete of model.concreteTypes(ifaceName)) {
        objectTypes.add(concrete);
      }
    }
    for (const linkName of parsed.linkTypes) {
      const link = model.links.get(linkName);
      if (link) {
        objectTypes.add(link.from.type);
        objectTypes.add(link.to.type);
      }
    }
    const sortedObjects = [...objectTypes].sort();
    const sortedLinks = [...new Set(parsed.linkTypes)].sort();
    const watermarks = await this.db.getCommitWatermarks(graph.effectiveReadScopes);
    const commitVector = graph.effectiveReadScopes.map(scope => ({
      source: scope,
      commit: String(watermarks[scope] ?? 0),
    }));
    const depDigest = digest({ objectTypes: sortedObjects, linkTypes: sortedLinks });
    const manifestBody = JSON.stringify({
      release: model.release,
      projection: model.projection,
      commitVector,
      objectTypes: sortedObjects,
      linkTypes: sortedLinks,
    });
    const nowIso = (await this.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!.at.toISOString();
    return {
      version: 1,
      release: model.release,
      schemaDigest: model.digest,
      projection: model.projection,
      commitVector: commitVector.length ? commitVector : [{ source: access.principal.owner, commit: '0' }],
      manifest: {
        ref: `kernel-snapshot:${model.projection}:${sha256Hex(manifestBody).slice(0, 16)}`,
        sha256: sha256Hex(manifestBody),
      },
      policyDigest: access.visibilityDigest,
      dependencies: {
        digest: depDigest,
        objectTypes: sortedObjects,
        linkTypes: sortedLinks,
      },
      actualTime: nowIso,
      scenario: null,
    };
  }

  private async submitViaBallista(
    access: Access,
    model: PublishedOntology,
    input: z.output<typeof submitStagedSqlQuerySchema>,
    parsed: ReturnType<typeof parseOntologySql>,
    mergedParams: Record<string, SqlParamValue>,
  ): Promise<SubmitStagedSqlQueryResult> {
    const ballista = this.ballista;
    if (!ballista) {
      throw new Conflict('Distributed Ballista staged backend is not configured on this installation');
    }
    access.requireReadScope(access.principal.owner);

    const requiredObjectTypes = new Set<string>(parsed.objectTypes);
    for (const ifaceName of parsed.interfaces) {
      for (const concrete of model.concreteTypes(ifaceName)) {
        requiredObjectTypes.add(concrete);
      }
    }
    for (const linkName of parsed.linkTypes) {
      const link = model.links.get(linkName);
      if (link) {
        requiredObjectTypes.add(link.from.type);
        requiredObjectTypes.add(link.to.type);
      }
    }
    const sortedObjects = [...requiredObjectTypes].sort();
    if (sortedObjects.length === 0) {
      throw new InvalidInput('Distributed Ballista staged SQL must reference at least one ObjectType or Interface');
    }
    const sortedLinks = [...new Set(parsed.linkTypes)].sort();

    const objectsSelection = sortedObjects.map(typeName => {
      const def = model.object(typeName);
      const scalarFields = Object.entries(def.properties)
        .filter(([, prop]) => !prop.derived && snapshotCellType.safeParse(prop.schema.type).success)
        .map(([name]) => name)
        .sort()
        .slice(0, 30);
      return { type: typeName, fields: scalarFields };
    });

    const idempotencyKey = input.idempotencyKey ?? `staged-ballista:${randomUUID()}`;
    const logicalOperationId = input.logicalOperationId ?? randomUUID();
    const requestId = `staged-sql:${sha256Hex(`${access.actorOwner}:${access.principal.owner}:${model.document.id}:${idempotencyKey}`).slice(0, 32)}`;
    const timeoutMs = input.timeoutMs ?? 60_000;
    const signal = AbortSignal.timeout(timeoutMs);

    const started = performance.now();
    let parquetInput: QueryInputSnapshot;
    try {
      parquetInput = await ballista.exporter.export(
        { principal: access.principal, model },
        {
          requestId,
          kind: 'authorized-projection',
          objects: objectsSelection,
          links: sortedLinks,
          format: 'foundry-input-parquet-v1',
        },
        signal,
      );
    } catch (error) {
      // Idempotent retry with the exact same idempotencyKey may already have published this snapshot requestId.
      if (error instanceof Conflict && /already published/i.test(error.message)) {
        const existingScope: QueryScope = {
          actorId: access.actorOwner,
          installationId: this.installation.installationId,
          tenantId: this.installation.tenantId,
          ontologyId: model.document.id,
        };
        const snapId = digest({ scope: existingScope, requestId });
        const manifestBytes = await ballista.catalog.read(snapId, 'manifest.json', snapshotCaps.manifestBytes, signal);
        const manifestJson = JSON.parse(manifestBytes.toString('utf8')) as { input: Omit<QueryInputSnapshot, 'manifest'> };
        parquetInput = {
          ...manifestJson.input,
          manifest: { ref: `${snapId}/manifest.json`, sha256: sha256Hex(manifestBytes.toString('utf8')) },
        };
      } else {
        throw error;
      }
    }

    const queryDigest = stagedOntologySqlPlanDigest(parsed.sql, mergedParams, {
      maxRows: input.maxRows,
    });
    const nowRow = (await this.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!;
    const expiresAt = new Date(nowRow.at.getTime() + input.ttlSeconds * 1000).toISOString();

    const context = { access, model };
    const job = await this.store.accept(context, {
      idempotencyKey,
      logicalOperationId,
      queryDigest,
      resultKind: 'table',
      input: parquetInput,
      expiresAt,
      budget: null,
    });

    const readEvidence: OntologySqlReadEvidence = {
      ontology: model.document.id,
      release: model.release,
      objectTypes: [...parsed.objectTypes].sort(),
      interfaces: [...parsed.interfaces].sort(),
      linkTypes: sortedLinks,
      scenarioId: null,
    };

    await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `INSERT INTO ${this.db.schema}.staged_ballista_jobs
          (job_id, installation, tenant, ontology, actor, data_owner, request_id,
           sql_query, parameters, max_rows, columns, read_evidence, expires_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,$10,NULL,$11::jsonb,$12::timestamptz)
         ON CONFLICT (job_id) DO NOTHING`,
        [
          job.id,
          this.installation.installationId,
          this.installation.tenantId,
          model.document.id,
          access.actorOwner,
          access.principal.owner,
          requestId,
          parsed.sql,
          JSON.stringify(mergedParams),
          input.maxRows ?? null,
          JSON.stringify(readEvidence),
          job.expiresAt,
        ],
      ),
    );

    if (job.state === 'accepted') {
      await ballista.adapter.start(
        context,
        {
          plan: STAGED_ONTOLOGY_SQL_PLAN,
          jobId: job.id,
          requestId,
          query: input.query,
          parameters: mergedParams,
          ...(input.maxRows !== undefined ? { maxRows: input.maxRows } : {}),
        },
        signal,
      );
    }

    if (!input.executeImmediately) {
      const currentJob = await this.store.getJob(context, job.id);
      return {
        job: currentJob,
        resultId: currentJob.resultId,
        readEvidence,
        executionEngine: 'ballista',
      };
    }

    // Bounded observation loop until worker finishes or timeout expires
    const deadline = Date.now() + timeoutMs;
    let resultId: string | undefined = job.resultId ?? undefined;
    while (!resultId) {
      const obs = await ballista.adapter.observe(context, job.id);
      if (obs.status === 'successful' && obs.resultId) {
        resultId = obs.resultId;
        break;
      }
      if (obs.status === 'failed') {
        throw new Conflict(`Distributed Ballista staged job ${job.id} failed on worker`);
      }
      if (obs.status === 'cancelled') {
        throw new Conflict(`Distributed Ballista staged job ${job.id} was cancelled`);
      }
      if (Date.now() >= deadline) {
        throw new Conflict(`Timed out waiting for distributed Ballista staged job ${job.id} (status=${obs.status})`);
      }
      await delay(ballista.pollIntervalMs);
    }

    const settledJob = await this.store.getJob(context, job.id);
    const manifest = await this.store.getResult(context, job.id, resultId);
    const firstPage = await ballista.results.readPage(context, job.id, resultId, { limit: 1 });
    const columns = await this.inferAndPersistBallistaColumns(context, job.id, resultId, firstPage.rows);
    const executionMs = Math.max(0, Math.round(performance.now() - started));

    return {
      job: settledJob,
      resultId,
      columns,
      rowCount: manifest.rows,
      truncated: input.maxRows !== undefined && manifest.rows >= input.maxRows,
      executionMs,
      readEvidence,
      executionEngine: 'ballista',
    };
  }

  private async loadBallistaJobMeta(
    access: Access,
    model: PublishedOntology,
    jobId: string,
  ): Promise<StoredBallistaJobMetadata | null> {
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query<{
        request_id: string;
        sql_query: string;
        parameters: Record<string, SqlParamValue>;
        max_rows: number | null;
        columns: { name: string; dataType: string }[] | null;
        read_evidence: OntologySqlReadEvidence;
      }>(
        `SELECT request_id, sql_query, parameters, max_rows, columns, read_evidence
         FROM ${this.db.schema}.staged_ballista_jobs
         WHERE job_id=$1 AND installation=$2 AND tenant=$3
           AND ontology=$4 AND actor=$5 AND data_owner=$6`,
        [
          jobId,
          this.installation.installationId,
          this.installation.tenantId,
          model.document.id,
          access.actorOwner,
          access.principal.owner,
        ],
      ),
    );
    if (!row) return null;
    return {
      requestId: row.request_id,
      sql: row.sql_query,
      parameters: row.parameters,
      maxRows: row.max_rows,
      columns: row.columns,
      readEvidence: row.read_evidence,
    };
  }

  private async inferAndPersistBallistaColumns(
    context: { access: Access; model: PublishedOntology },
    jobId: string,
    resultId: string,
    sampleRows: readonly Record<string, unknown>[],
  ): Promise<{ name: string; dataType: string }[]> {
    const meta = await this.loadBallistaJobMeta(context.access, context.model, jobId);
    if (meta?.columns?.length) return meta.columns;
    let columns: { name: string; dataType: string }[] | null = null;
    if (this.ballista) {
      const declaredSchema = await this.ballista.results.readSchema(context, jobId, resultId).catch(() => null);
      columns = columnsFromDeclaredSchema(declaredSchema);
    }
    if (!columns) {
      const first = sampleRows[0];
      columns = first
        ? Object.entries(first).map(([name, val]) => ({ name, dataType: inferColumnDataType(val) }))
        : [];
    }
    if (columns.length > 0) {
      await this.db.withOwner(context.access.actorOwner, () =>
        this.db.query(
          `UPDATE ${this.db.schema}.staged_ballista_jobs SET columns=$2::jsonb WHERE job_id=$1`,
          [jobId, JSON.stringify(columns)],
        ),
      );
    }
    return columns;
  }

  private async reconcileBallistaIfRunning(
    context: { access: Access; model: PublishedOntology },
    job: QueryJob,
  ): Promise<QueryJob> {
    if (!this.ballista) return job;
    if (job.state !== 'running' && job.state !== 'cancelling') return job;
    const meta = await this.loadBallistaJobMeta(context.access, context.model, job.id);
    if (!meta) return job;
    if (job.state === 'running') {
      await this.ballista.adapter.observe(context, job.id).catch(() => {});
      return this.store.getJob(context, job.id);
    }
    return job;
  }

  async submit(
    access: Access,
    model: PublishedOntology,
    graph: Objects,
    raw: unknown,
  ): Promise<SubmitStagedSqlQueryResult> {
    if (model.scenario) {
      throw new Conflict('Staged Ontology SQL requires the live Ontology publication');
    }
    await this.ensureInitialized();
    const input = submitStagedSqlQuerySchema.parse(raw);

    // 1. Parse read-only Ontology SQL & bind parameters eagerly before accepting a durable job.
    const parsed = parseOntologySql(input.query, model);
    const mergedParams: Record<string, SqlParamValue> = { ...parsed.declaredDefaults };
    if (input.parameters) {
      for (const [key, value] of Object.entries(input.parameters)) {
        const cleanKey = key.startsWith('$') || key.startsWith('@') ? key.slice(1) : key;
        mergedParams[cleanKey] = ontologySqlParamSchema.parse(value);
      }
    }
    for (const paramName of parsed.parameterNames) {
      if (!Object.hasOwn(mergedParams, paramName)) {
        throw new InvalidInput(`Missing required SQL parameter: $${paramName}`);
      }
    }

    const useBallista =
      input.engine === 'ballista' ||
      (input.engine === 'auto' &&
        this.ballista !== undefined &&
        !input.explain &&
        (!input.executeImmediately || (input.maxRows !== undefined && input.maxRows > 10_000)));

    if (useBallista) {
      return this.submitViaBallista(access, model, input, parsed, mergedParams);
    }

    const kernelMaxRows = input.maxRows !== undefined ? Math.min(input.maxRows, 10_000) : undefined;
    const kernelTimeoutMs = input.timeoutMs !== undefined ? Math.min(input.timeoutMs, 30_000) : undefined;

    const queryDigest = stagedSqlQueryDigest(parsed.sql, mergedParams, {
      maxRows: kernelMaxRows,
      explain: input.explain,
    });
    const snapshot = await this.buildKernelSnapshot(access, model, graph, parsed);
    const nowRow = (await this.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!;
    const expiresAt = new Date(nowRow.at.getTime() + input.ttlSeconds * 1000).toISOString();
    const idempotencyKey = input.idempotencyKey ?? `staged-sql:${randomUUID()}`;
    const logicalOperationId = input.logicalOperationId ?? randomUUID();

    const context = { access, model };
    const job = await this.store.accept(context, {
      idempotencyKey,
      logicalOperationId,
      queryDigest,
      resultKind: 'table',
      input: snapshot,
      expiresAt,
      budget: null,
    });

    if (!input.executeImmediately || job.state !== 'accepted') {
      return { job, resultId: job.resultId, executionEngine: 'kernel' };
    }

    const leaseMs = Math.max(30_000, (kernelTimeoutMs ?? 30_000) + 15_000);
    const attempt = await this.store.claimAttempt(context, job.id, leaseMs, null);
    const target = {
      scope: job.scope,
      dataOwner: access.principal.owner,
      jobId: job.id,
      fence: { id: attempt.id, generation: attempt.generation },
    };

    const started = performance.now();
    try {
      const response = await executeOntologySql({
        db: this.db,
        model,
        access,
        graph,
        query: input.query,
        parameters: input.parameters,
        maxRows: kernelMaxRows,
        timeoutMs: kernelTimeoutMs,
        explain: input.explain,
        kernel: this.options.kernel,
        kernels: this.options.kernels,
      });
      const wallMilliseconds = Math.max(0, Math.round(performance.now() - started));
      const schemaJson = JSON.stringify(response.columns);
      const rowsJson = JSON.stringify(response.rows);
      const rowsBytes = Buffer.byteLength(rowsJson, 'utf8');
      const partitionRef = `staged-sql-p0:${randomUUID()}`;
      const schemaRef = `staged-sql-schema:${randomUUID()}`;
      const manifestWithoutChecksum = {
        version: 1 as const,
        kind: 'table' as const,
        rows: response.rowCount,
        bytes: rowsBytes,
        schema: { ref: schemaRef, sha256: sha256Hex(schemaJson) },
        partitions: [{ ref: partitionRef, sha256: sha256Hex(rowsJson), rows: response.rowCount, bytes: rowsBytes }],
        expiresAt: job.expiresAt,
        complete: true as const,
      };
      const manifest: ResultManifest = {
        ...manifestWithoutChecksum,
        checksum: digest(['staged-ontology-sql-v1', job.id, manifestWithoutChecksum]),
      };

      const resultId = await this.store.publish(
        context,
        job.id,
        { id: attempt.id, generation: attempt.generation },
        manifest,
        {
          scannedBytes: null,
          shuffleBytes: null,
          spillBytes: null,
          resultRows: response.rowCount,
          resultBytes: rowsBytes,
          cpuMilliseconds: null,
          wallMilliseconds,
        },
      );

      await this.db.withOwner(access.actorOwner, () =>
        this.db.query(
          `INSERT INTO ${this.db.schema}.staged_query_results
            (result_id, job_id, installation, tenant, ontology, actor, data_owner,
             columns, rows, row_count, truncated, read_evidence, explain_plan, expires_at)
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb,$10,$11,$12::jsonb,$13,$14::timestamptz)
           ON CONFLICT (result_id) DO NOTHING`,
          [
            resultId,
            job.id,
            this.installation.installationId,
            this.installation.tenantId,
            model.document.id,
            access.actorOwner,
            access.principal.owner,
            schemaJson,
            rowsJson,
            response.rowCount,
            response.truncated,
            JSON.stringify(response.readEvidence),
            response.explainPlan ?? null,
            job.expiresAt,
          ],
        ),
      );

      const settledJob = await this.store.getJob(context, job.id);
      return {
        job: settledJob,
        resultId,
        columns: response.columns,
        rowCount: response.rowCount,
        truncated: response.truncated,
        executionMs: response.executionMs,
        ...(response.explainPlan !== undefined ? { explainPlan: response.explainPlan } : {}),
        readEvidence: response.readEvidence,
        executionEngine: 'kernel',
      };
    } catch (error) {
      await this.attemptControl.settle(target, {
        settlementId: randomUUID(),
        outcome: 'failed',
        retry: false,
        usage: {
          scannedBytes: null,
          shuffleBytes: null,
          spillBytes: null,
          resultRows: null,
          resultBytes: null,
          cpuMilliseconds: null,
          wallMilliseconds: Math.max(0, Math.round(performance.now() - started)),
        },
      }).catch(() => {});
      throw error;
    }
  }

  async getJob(access: Access, model: PublishedOntology, raw: unknown): Promise<{ job: QueryJob }> {
    await this.ensureInitialized();
    const { jobId } = getStagedSqlJobSchema.parse(raw);
    const context = { access, model };
    const initial = await this.store.getJob(context, jobId);
    const job = await this.reconcileBallistaIfRunning(context, initial);
    return { job };
  }

  async readResult(access: Access, model: PublishedOntology, raw: unknown): Promise<StagedSqlResultPayload> {
    await this.ensureInitialized();
    const input = readStagedSqlResultSchema.parse(raw);
    const context = { access, model };
    let job = await this.store.getJob(context, input.jobId);
    job = await this.reconcileBallistaIfRunning(context, job);
    const resultId = input.resultId ?? job.resultId;
    if (!resultId) {
      throw new Conflict(`Staged SQL job ${job.id} has no completed result (state=${job.state})`);
    }
    const manifest = await this.store.getResult(context, job.id, resultId);

    // Check distributed Ballista Parquet result partitions first when job belongs to `staged_ballista_jobs`
    const ballistaMeta = await this.loadBallistaJobMeta(access, model, job.id);
    if (ballistaMeta && this.ballista) {
      const totalRows = manifest.rows;
      const collected: Record<string, unknown>[] = [];
      let seen = 0;
      const targetEnd = Math.min(totalRows, input.offset + input.limit);
      if (input.offset < totalRows) {
        for await (const page of this.ballista.results.readPages(context, job.id, resultId, {
          limit: Math.min(1000, Math.max(100, input.limit)),
        })) {
          const pageStart = seen;
          const pageEnd = seen + page.rows.length;
          seen = pageEnd;
          if (pageEnd <= input.offset) continue;
          const sliceFrom = Math.max(0, input.offset - pageStart);
          const sliceTo = Math.min(page.rows.length, targetEnd - pageStart);
          if (sliceTo > sliceFrom) {
            collected.push(...page.rows.slice(sliceFrom, sliceTo));
          }
          if (seen >= targetEnd) break;
        }
      }
      const columns = await this.inferAndPersistBallistaColumns(context, job.id, resultId, collected);
      const nextOffset = input.offset + collected.length < totalRows ? input.offset + collected.length : null;
      return {
        jobId: job.id,
        resultId,
        columns,
        rows: collected,
        rowCount: collected.length,
        totalRows,
        offset: input.offset,
        hasMore: nextOffset !== null,
        nextOffset,
        truncated: ballistaMeta.maxRows !== null && totalRows >= ballistaMeta.maxRows,
        readEvidence: ballistaMeta.readEvidence,
        expiresAt: manifest.expiresAt,
        executionEngine: 'ballista',
      };
    }

    const { rows: [stored] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query<{
        columns: { name: string; dataType: string }[];
        rows: Record<string, unknown>[];
        row_count: number;
        truncated: boolean;
        read_evidence: OntologySqlReadEvidence;
        explain_plan: string | null;
        expires_at: Date;
      }>(
        `SELECT columns, rows, row_count, truncated, read_evidence, explain_plan, expires_at
         FROM ${this.db.schema}.staged_query_results
         WHERE result_id=$1 AND job_id=$2 AND installation=$3 AND tenant=$4
           AND ontology=$5 AND actor=$6 AND data_owner=$7 AND expires_at > clock_timestamp()`,
        [
          resultId,
          job.id,
          this.installation.installationId,
          this.installation.tenantId,
          model.document.id,
          access.actorOwner,
          access.principal.owner,
        ],
      ),
    );
    if (!stored) {
      throw new NotFound('Staged SQL query result is unavailable or expired');
    }
    const allRows = Array.isArray(stored.rows) ? stored.rows : [];
    const totalRows = stored.row_count;
    const pageRows = allRows.slice(input.offset, input.offset + input.limit);
    const nextOffset = input.offset + pageRows.length < totalRows ? input.offset + pageRows.length : null;
    return {
      jobId: job.id,
      resultId,
      columns: stored.columns,
      rows: pageRows,
      rowCount: pageRows.length,
      totalRows,
      offset: input.offset,
      hasMore: nextOffset !== null,
      nextOffset,
      truncated: stored.truncated,
      readEvidence: stored.read_evidence,
      ...(stored.explain_plan !== null ? { explainPlan: stored.explain_plan } : {}),
      expiresAt: manifest.expiresAt,
      executionEngine: 'kernel',
    };
  }

  async cancel(access: Access, model: PublishedOntology, raw: unknown): Promise<{ job: QueryJob; cancelForwarded?: boolean }> {
    await this.ensureInitialized();
    const { jobId } = cancelStagedSqlJobSchema.parse(raw);
    const context = { access, model };
    const job = await this.store.cancel(context, jobId);
    let cancelForwarded: boolean | undefined;
    if (this.ballista) {
      const meta = await this.loadBallistaJobMeta(access, model, jobId);
      if (meta) {
        const dispatch = await this.ballista.adapter.getDispatch(context, jobId).catch(() => null);
        if (dispatch) {
          const ack = await this.ballista.reconciliation
            .forwardCancellation(dispatch.fence.id)
            .catch(() => ({ acknowledged: false }));
          cancelForwarded = ack.acknowledged;
        }
      }
    }
    return cancelForwarded !== undefined ? { job, cancelForwarded } : { job };
  }

  /**
   * Automatic TTL / GC reaper for expired Staged SQL results, Ballista dispatches, terminal jobs,
   * multi-partition Parquet result directories, input snapshots, and worker scratch directories.
   */
  async reapExpired(options: StagedSqlRetentionOptions = {}): Promise<StagedSqlRetentionResult> {
    const dryRun = options.dryRun ?? false;
    const owner = options.owner ?? null;
    const now = options.now ?? (await this.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!.at;
    const cutoffIso = now.toISOString();
    const jobCutoff = new Date(now.getTime() - Math.max(0, options.jobRetentionMs ?? 0)).toISOString();
    const snapshotCutoffMs = now.getTime() - Math.max(0, options.snapshotTtlMs ?? DEFAULT_TTL_SECONDS * 1000);
    const s = this.db.schema;

    const { rows: [reg] } = await this.db.query<{
      has_jobs: boolean;
      has_results: boolean;
      has_ballista: boolean;
    }>(
      `SELECT
         to_regclass($1) IS NOT NULL AS has_jobs,
         to_regclass($2) IS NOT NULL AS has_results,
         to_regclass($3) IS NOT NULL AS has_ballista`,
      [`${s}.query_jobs`, `${s}.staged_query_results`, `${s}.staged_ballista_jobs`],
    );

    let stagedQueryResults = 0;
    let stagedBallistaJobs = 0;
    let expiredAcceptedJobs = 0;
    let terminalQueryJobs = 0;
    const upstreamWorkerIds: string[] = [];

    if (reg?.has_jobs) {
      await this.db.transaction(async client => {
        if (reg.has_results) {
          if (dryRun) {
            const { rows: [r] } = await this.db.query<{ n: number }>(
              `SELECT count(*)::int AS n FROM ${s}.staged_query_results
               WHERE expires_at <= $1::timestamptz AND ($2::text IS NULL OR data_owner = $2)`,
              [cutoffIso, owner],
              client,
            );
            stagedQueryResults = r?.n ?? 0;
          } else {
            const res = await this.db.query(
              `DELETE FROM ${s}.staged_query_results
               WHERE expires_at <= $1::timestamptz AND ($2::text IS NULL OR data_owner = $2)`,
              [cutoffIso, owner],
              client,
            );
            stagedQueryResults = res.rowCount ?? 0;
          }
        }

        if (reg.has_ballista) {
          if (dryRun) {
            const { rows: [r] } = await this.db.query<{ n: number }>(
              `SELECT count(*)::int AS n FROM ${s}.staged_ballista_jobs
               WHERE expires_at <= $1::timestamptz AND ($2::text IS NULL OR data_owner = $2)`,
              [cutoffIso, owner],
              client,
            );
            stagedBallistaJobs = r?.n ?? 0;
          } else {
            const res = await this.db.query(
              `DELETE FROM ${s}.staged_ballista_jobs
               WHERE expires_at <= $1::timestamptz AND ($2::text IS NULL OR data_owner = $2)`,
              [cutoffIso, owner],
              client,
            );
            stagedBallistaJobs = res.rowCount ?? 0;
          }
        }

        if (dryRun) {
          const { rows: [acc] } = await this.db.query<{ n: number }>(
            `SELECT count(*)::int AS n FROM ${s}.query_jobs
             WHERE state = 'accepted' AND generation = 0 AND expires_at <= $1::timestamptz
               AND ($2::text IS NULL OR data_owner = $2)`,
            [cutoffIso, owner],
            client,
          );
          expiredAcceptedJobs = acc?.n ?? 0;
        } else {
          const accRes = await this.db.query(
            `UPDATE ${s}.query_jobs
             SET state = 'expired'
             WHERE state = 'accepted' AND generation = 0 AND expires_at <= $1::timestamptz
               AND ($2::text IS NULL OR data_owner = $2)`,
            [cutoffIso, owner],
            client,
          );
          expiredAcceptedJobs = accRes.rowCount ?? 0;
        }

        const { rows: doomedRows } = await this.db.query<{ id: string }>(
          `SELECT id::text AS id
           FROM ${s}.query_jobs
           WHERE state IN ('succeeded', 'failed', 'cancelled', 'expired')
             AND COALESCE(result_expires_at, expires_at) <= $1::timestamptz
             AND ($2::text IS NULL OR data_owner = $2)`,
          [jobCutoff, owner],
          client,
        );
        const doomedIds = doomedRows.map(r => r.id);
        terminalQueryJobs = doomedIds.length;

        if (!dryRun && doomedIds.length > 0) {
          const dispRes = await this.db.query<{ upstream_id: string | null }>(
            `DELETE FROM ${s}.query_ballista_dispatches
             WHERE job_id = ANY($1::uuid[])
             RETURNING upstream_id`,
            [doomedIds],
            client,
          );
          for (const d of dispRes.rows) {
            if (d.upstream_id) upstreamWorkerIds.push(d.upstream_id);
          }
          await this.db.query(
            `DELETE FROM ${s}.query_attempts WHERE job_id = ANY($1::uuid[])`,
            [doomedIds],
            client,
          );
          await this.db.query(
            `DELETE FROM ${s}.query_jobs WHERE id = ANY($1::uuid[])`,
            [doomedIds],
            client,
          );
        }
      });
    }

    let resultPartitionBatches = 0;
    let inputSnapshots = 0;
    let releasedWorkerJobs = 0;

    if (!dryRun && this.ballista) {
      if (options.now === undefined && owner === null) {
        for await (const count of this.ballista.results.reapExpired()) {
          resultPartitionBatches += count;
        }
      }
      if (this.ballista.catalog.reapSnapshotsOlderThan && owner === null) {
        inputSnapshots = await this.ballista.catalog.reapSnapshotsOlderThan(snapshotCutoffMs);
      }
      const releaseFn = (this.ballista.transport as { releaseJob?: (jobId: string) => Promise<boolean> }).releaseJob;
      if (typeof releaseFn === 'function') {
        for (const upstreamId of upstreamWorkerIds) {
          const ok = await releaseFn.call(this.ballista.transport, upstreamId).catch(() => false);
          if (ok) releasedWorkerJobs += 1;
        }
      }
    }

    return {
      dryRun,
      cutoff: cutoffIso,
      deleted: {
        stagedQueryResults,
        stagedBallistaJobs,
        expiredAcceptedJobs,
        terminalQueryJobs,
        resultPartitionBatches,
        inputSnapshots,
        releasedWorkerJobs,
      },
    };
  }
}

export { tenantUuidFor };
