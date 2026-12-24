import { createHash, randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, digest } from '../../core/identity.js';
import { parseOntologySql, type SqlParamValue } from '../../ontology/model.js';
import type { Access } from '../access.js';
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
  queryIdentity,
  queryUuid,
  type QueryAttemptControl,
  type QueryInputSnapshot,
  type QueryJob,
  type QueryScope,
  type ResultManifest,
} from './contracts.js';
import { initializeQueryExecution, QueryExecutionStore } from './store.js';

const DEFAULT_INSTALLATION_ID = 'foundry-runtime';
const DEFAULT_TENANT_ID = '00000000-0000-4000-8000-000000000001';
const DEFAULT_TTL_SECONDS = 3600;
const MAX_TTL_SECONDS = 86_400;
const DEFAULT_PAGE_LIMIT = 500;
const MAX_PAGE_LIMIT = 5_000;

export const submitStagedSqlQuerySchema = z.strictObject({
  query: z.string().min(1).max(65_536),
  parameters: z.record(z.string().min(1).max(128), ontologySqlParamSchema).optional(),
  idempotencyKey: queryIdentity.optional(),
  logicalOperationId: queryUuid.optional(),
  maxRows: z.number().int().min(1).max(10_000).optional(),
  timeoutMs: z.number().int().min(100).max(30_000).optional(),
  ttlSeconds: z.number().int().min(60).max(MAX_TTL_SECONDS).default(DEFAULT_TTL_SECONDS),
  explain: z.boolean().optional(),
  executeImmediately: z.boolean().default(true),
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

export interface StagedOntologySqlServiceOptions {
  installationId?: string;
  tenantId?: string;
  kernel?: KernelClient;
  kernels?: KernelSource;
}

/**
 * Generalized durable staged Ontology SQL execution service backed by `QueryExecutionStore`
 * and the isolated native DataFusion Query Kernel (`executeOntologySql`).
 *
 * Unlike the legacy single-plan Ballista prototype, any authorized read-only Ontology SQL query
 * can be submitted as a durable, idempotent, policy-digest-bound staged job, executed against
 * the DataFusion kernel, cancelled, and read back with bounded pagination under full CBAC/RLS.
 */
export class StagedOntologySqlService {
  private readonly installation: Pick<QueryScope, 'installationId' | 'tenantId'>;
  private readonly store: QueryExecutionStore;
  private readonly attemptControl: Readonly<QueryAttemptControl>;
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
             ON ${this.db.schema}.staged_query_results (job_id, result_id);`,
          [],
          client,
        );
      });
    })().catch(error => {
      this.initialized = undefined;
      throw error;
    });
  }

  private async buildSnapshot(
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

    const queryDigest = stagedSqlQueryDigest(parsed.sql, mergedParams, {
      maxRows: input.maxRows,
      explain: input.explain,
    });
    const snapshot = await this.buildSnapshot(access, model, graph, parsed);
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
      return { job, resultId: job.resultId };
    }

    const leaseMs = Math.max(30_000, (input.timeoutMs ?? 30_000) + 15_000);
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
        maxRows: input.maxRows,
        timeoutMs: input.timeoutMs,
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
    const job = await this.store.getJob({ access, model }, jobId);
    return { job };
  }

  async readResult(access: Access, model: PublishedOntology, raw: unknown): Promise<StagedSqlResultPayload> {
    await this.ensureInitialized();
    const input = readStagedSqlResultSchema.parse(raw);
    const context = { access, model };
    const job = await this.store.getJob(context, input.jobId);
    const resultId = input.resultId ?? job.resultId;
    if (!resultId) {
      throw new Conflict(`Staged SQL job ${job.id} has no completed result (state=${job.state})`);
    }
    const manifest = await this.store.getResult(context, job.id, resultId);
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
    };
  }

  async cancel(access: Access, model: PublishedOntology, raw: unknown): Promise<{ job: QueryJob }> {
    await this.ensureInitialized();
    const { jobId } = cancelStagedSqlJobSchema.parse(raw);
    const job = await this.store.cancel({ access, model }, jobId);
    return { job };
  }
}

export { tenantUuidFor };
