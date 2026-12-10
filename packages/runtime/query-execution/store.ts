import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, Unauthorized, digest, requireScope } from '../../core/identity.js';
import { Access } from '../access.js';
import type { Database, Sql } from '../database.js';
import type { PublishedOntology } from '../metadata.js';
import {
  acceptQuerySchema, queryAttemptFenceSchema, queryBudgetRefSchema, queryIdentity, queryScopeSchema, queryUsageSchema, queryUuid,
  resultManifestSchema, type AcceptQuery, type QueryAttempt, type QueryAttemptFence, type QueryAttemptState,
  type QueryBudgetRef, type QueryInputSnapshot, type QueryJob, type QueryJobState, type QueryScope, type QueryUsage, type ResultManifest,
} from './contracts.js';

/** Called explicitly by the future integration. Regular runtime initialization does not create these tables. */
export async function initializeQueryExecution(db: Database): Promise<void> {
  await db.transaction(async client => {
    await db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [db.lockKey('query-execution-schema')], client);
    await db.query(`
      CREATE TABLE IF NOT EXISTS ${db.schema}.query_jobs (
        id uuid PRIMARY KEY, version smallint NOT NULL DEFAULT 1 CHECK (version = 1),
        installation text NOT NULL, tenant text NOT NULL, ontology text NOT NULL,
        actor text NOT NULL, data_owner text NOT NULL,
        idempotency_key text NOT NULL, logical_operation_id uuid NOT NULL, fingerprint text NOT NULL,
        acceptance jsonb NOT NULL, accepted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        expires_at timestamptz NOT NULL,
        state text NOT NULL DEFAULT 'accepted' CHECK (state IN ('accepted','running','succeeded','failed','cancelled','expired')),
        generation integer NOT NULL DEFAULT 0 CHECK (generation >= 0),
        cancellation_requested_at timestamptz,
        result_id uuid UNIQUE, result_manifest jsonb, result_expires_at timestamptz,
        CHECK ((state = 'cancelled') = (cancellation_requested_at IS NOT NULL)),
        CHECK ((state = 'succeeded') = (result_id IS NOT NULL)),
        CHECK ((result_id IS NULL) = (result_manifest IS NULL)),
        CHECK ((result_id IS NULL) = (result_expires_at IS NULL)),
        CHECK (result_manifest IS NULL OR (result_manifest->'complete') IS NOT DISTINCT FROM 'true'::jsonb),
        UNIQUE (installation, tenant, ontology, actor, data_owner, idempotency_key),
        UNIQUE (installation, tenant, ontology, actor, logical_operation_id)
      );
      CREATE TABLE IF NOT EXISTS ${db.schema}.query_attempts (
        job_id uuid NOT NULL REFERENCES ${db.schema}.query_jobs(id), generation integer NOT NULL CHECK (generation > 0),
        id uuid NOT NULL UNIQUE, version smallint NOT NULL DEFAULT 1 CHECK (version = 1),
        state text NOT NULL CHECK (state IN ('running','succeeded','failed','cancelled','expired','superseded')),
        started_at timestamptz NOT NULL DEFAULT clock_timestamp(), lease_expires_at timestamptz NOT NULL,
        finished_at timestamptz, budget_ref jsonb, usage jsonb,
        CHECK ((state = 'running') = (finished_at IS NULL)),
        PRIMARY KEY (job_id, generation)
      );
      CREATE UNIQUE INDEX IF NOT EXISTS query_attempts_one_running ON ${db.schema}.query_attempts(job_id) WHERE state='running';
      CREATE UNIQUE INDEX IF NOT EXISTS query_attempts_budget_attempt ON ${db.schema}.query_attempts((budget_ref->>'attempt_id'));
      CREATE UNIQUE INDEX IF NOT EXISTS query_attempts_budget_lease ON ${db.schema}.query_attempts((budget_ref->>'lease_id'));
    `, [], client);
  });
}

type JobRow = {
  id: string;
  version: 1;
  fingerprint: string;
  acceptance: z.output<typeof acceptQuerySchema>;
  accepted_at: Date;
  expires_at: Date;
  state: QueryJobState;
  generation: number;
  cancellation_requested_at: Date | null;
  result_id: string | null;
};
type AttemptRow = {
  id: string;
  version: 1;
  generation: number;
  state: QueryAttemptState;
  started_at: Date;
  lease_expires_at: Date;
  finished_at: Date | null;
  budget_ref: QueryBudgetRef | null;
  usage: QueryUsage | null;
};
type QueryContext = { access: Access; model: PublishedOntology };
type InstallationScope = Pick<QueryScope, 'installationId' | 'tenantId'>;
const installationSchema = queryScopeSchema.pick({ installationId: true, tenantId: true });
const leaseSchema = z.int().min(1).max(86_400_000);
const jobFields = 'id, version, fingerprint, acceptance, accepted_at, expires_at, state, generation, cancellation_requested_at, result_id';

/**
 * Internal persistence for a server-authorized query. Access and model come from the trusted caller,
 * while installation and tenant come from server configuration. The store handles references only.
 */
export class QueryExecutionStore {
  private readonly installation: InstallationScope;

  constructor(private readonly db: Database, installation: InstallationScope) {
    this.installation = installationSchema.parse(installation);
  }

  private scope(context: QueryContext): QueryScope {
    if (!(context?.access instanceof Access)) throw new Unauthorized('Authenticated query execution access is required');
    requireScope(context.access.principal, 'ontology:read');
    return queryScopeSchema.parse({
      ...this.installation, actorId: context.access.actorOwner, ontologyId: context.model.document.id,
    });
  }

  private scopeValues(context: QueryContext, scope: QueryScope): string[] {
    return [scope.installationId, scope.tenantId, scope.ontologyId, scope.actorId, queryIdentity.parse(context.access.principal.owner)];
  }

  private async authorizeSnapshot(context: QueryContext, input: QueryInputSnapshot, client: Sql) {
    const { access, model } = context;
    if (model.evaluation || input.release !== model.release || input.schemaDigest !== model.digest ||
        input.projection !== model.projection || (input.scenario?.id ?? null) !== (model.scenario ?? null)) {
      throw new Conflict('Query snapshot does not match the authorized publication and Scenario');
    }
    await access.refresh(client, [model.document.id]);
    const { objectTypes, linkTypes } = input.dependencies;
    if (!objectTypes.length && !linkTypes.length) access.require(model.document.id, 'view_definition', model.document.id);
    for (const type of objectTypes) {
      model.object(type);
      access.readMetadata(model, type);
    }
    for (const type of linkTypes) {
      const link = model.links.get(type);
      if (!link) throw new InvalidInput('Unknown query snapshot link type');
      access.definition(model, 'link', type);
      access.readMetadata(model, link.from.type);
      access.readMetadata(model, link.to.type);
    }
    if (input.policyDigest !== access.visibilityDigest) throw new PermissionDenied('Query snapshot visibility has changed');
  }

  private job(scope: QueryScope, row: JobRow): QueryJob {
    const { logicalOperationId, queryDigest, resultKind, input, budget } = row.acceptance;
    return {
      version: row.version, id: row.id, scope, logicalOperationId, queryDigest, resultKind, input, budget,
      expiresAt: row.expires_at.toISOString(),
      state: row.state, generation: row.generation, acceptedAt: row.accepted_at.toISOString(),
      cancellationRequestedAt: row.cancellation_requested_at?.toISOString() ?? null, resultId: row.result_id,
    };
  }

  private attempt(job: JobRow, row: AttemptRow): QueryAttempt {
    return {
      version: row.version, id: row.id, jobId: job.id, generation: row.generation, state: row.state,
      budget: row.budget_ref,
      startedAt: row.started_at.toISOString(), leaseExpiresAt: row.lease_expires_at.toISOString(),
      finishedAt: row.finished_at?.toISOString() ?? null, usage: row.usage,
    };
  }

  async accept(context: QueryContext, raw: AcceptQuery): Promise<QueryJob> {
    const scope = this.scope(context);
    const input = acceptQuerySchema.parse(raw);
    const fingerprint = digest(input);
    const scopeValues = this.scopeValues(context, scope);
    return this.db.withOwner(context.access.principal.owner, () => this.db.transaction(async client => {
      await this.authorizeSnapshot(context, input.input, client);
      const { rows: [inserted] } = await this.db.query<JobRow>(`
        INSERT INTO ${this.db.schema}.query_jobs
          (installation, tenant, ontology, actor, data_owner, idempotency_key, id, logical_operation_id, fingerprint, acceptance, expires_at)
        SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,deadline.at
        FROM (SELECT LEAST($11::timestamptz,to_timestamp($12::double precision / 1000)) AS at) deadline
        WHERE deadline.at > clock_timestamp()
        ON CONFLICT DO NOTHING RETURNING ${jobFields}
      `, [...scopeValues, input.idempotencyKey, randomUUID(), input.logicalOperationId, fingerprint,
        JSON.stringify(input), input.expiresAt, input.budget?.deadline_unix_ms ?? null], client);
      if (inserted) return this.job(scope, inserted);
      const { rows: [previous] } = await this.db.query<JobRow>(`
        SELECT ${jobFields} FROM ${this.db.schema}.query_jobs
        WHERE (installation,tenant,ontology,actor,data_owner,idempotency_key)=($1,$2,$3,$4,$5,$6) FOR UPDATE
      `, [...scopeValues, input.idempotencyKey], client);
      if (previous?.fingerprint === fingerprint) return this.job(scope, await this.expireJob(previous, client));
      throw new Conflict(previous ? 'Query idempotency key has different input' : 'Query operation is already accepted or expired');
    }));
  }

  /** Every subsequent operation first locks the scoped job row, before looking at its attempts or result. */
  private async withJob<T>(context: QueryContext, jobId: string, action: (job: JobRow, scope: QueryScope, client: Sql) => Promise<T>) {
    const scope = this.scope(context);
    return this.db.withOwner(context.access.principal.owner, () => this.db.transaction(async client => {
      const { rows: [job] } = await this.db.query<JobRow>(`
        SELECT ${jobFields} FROM ${this.db.schema}.query_jobs
        WHERE (installation,tenant,ontology,actor,data_owner,id)=($1,$2,$3,$4,$5,$6) FOR UPDATE
      `, [...this.scopeValues(context, scope), queryUuid.parse(jobId)], client);
      if (!job) {
        await context.access.refresh(client, [scope.ontologyId]);
        throw new NotFound('Query job is unavailable');
      }
      await this.authorizeSnapshot(context, job.acceptance.input, client);
      return action(job, scope, client);
    }));
  }

  private async expireJob(job: JobRow, client: Sql): Promise<JobRow> {
    if (job.state !== 'accepted' && job.state !== 'running') return job;
    const { rows: [expired] } = await this.db.query<JobRow>(`
      UPDATE ${this.db.schema}.query_jobs SET state='expired'
      WHERE id=$1 AND expires_at <= clock_timestamp() RETURNING ${jobFields}
    `, [job.id], client);
    if (!expired) return job;
    if (job.state === 'running') await this.finishAttempt(job, 'expired', null, client);
    return expired;
  }

  getJob(context: QueryContext, jobId: string): Promise<QueryJob> {
    return this.withJob(context, jobId, async (job, scope, client) => this.job(scope, await this.expireJob(job, client)));
  }

  getAttempt(context: QueryContext, jobId: string, generation: number): Promise<QueryAttempt> {
    return this.withJob(context, jobId, async (job, _scope, client) => {
      await this.expireJob(job, client);
      const { rows: [row] } = await this.db.query<AttemptRow>(`
        SELECT * FROM ${this.db.schema}.query_attempts WHERE job_id=$1 AND generation=$2
      `, [job.id, z.int().min(1).max(2_147_483_647).parse(generation)], client);
      if (!row) throw new NotFound('Query attempt is unavailable');
      return this.attempt(job, row);
    });
  }

  async claimAttempt(context: QueryContext, jobId: string, leaseMilliseconds: number,
    budgetRef: QueryBudgetRef | null): Promise<QueryAttempt> {
    const lease = leaseSchema.parse(leaseMilliseconds);
    const budget = queryBudgetRefSchema.nullable().parse(budgetRef);
    return this.withJob(context, jobId, async (job, scope, client) => {
      this.checkBudget(job, scope, budget);
      if (job.state !== 'accepted' && job.state !== 'running') throw new Conflict('Query job is terminal');
      if (job.state === 'running') {
        if (budget) {
          const { rows: [previous] } = await this.db.query<AttemptRow>(`
            SELECT * FROM ${this.db.schema}.query_attempts
            WHERE job_id=$1 AND generation=$2 AND state='running'
              AND budget_ref->>'attempt_id'=$3 AND lease_expires_at > clock_timestamp()
          `, [job.id, job.generation, budget.attempt_id], client);
          if (previous) {
            if (digest(previous.budget_ref) !== digest(budget)) throw new Conflict('Query budget attempt has different input');
            return this.attempt(job, previous);
          }
        }
        const { rowCount } = await this.db.query(`
          UPDATE ${this.db.schema}.query_attempts SET state='superseded', finished_at=clock_timestamp()
          WHERE job_id=$1 AND generation=$2 AND state='running' AND lease_expires_at <= clock_timestamp()
        `, [job.id, job.generation], client);
        if (!rowCount) throw new Conflict('Query job still has an active attempt');
      }
      const { rows: [attempt] } = await this.db.query<AttemptRow>(`
        INSERT INTO ${this.db.schema}.query_attempts(job_id,generation,id,state,started_at,lease_expires_at,budget_ref)
        SELECT id,generation+1,$2,'running',timer.now,
          LEAST(expires_at,timer.now+($3 * INTERVAL '1 millisecond'),to_timestamp($5::double precision / 1000)),$4
        FROM ${this.db.schema}.query_jobs CROSS JOIN (SELECT clock_timestamp() AS now) timer
        WHERE id=$1 AND LEAST(expires_at,to_timestamp($5::double precision / 1000)) > timer.now
        ON CONFLICT DO NOTHING RETURNING *
      `, [job.id, randomUUID(), lease, budget && JSON.stringify(budget), budget?.lease_expires_at_unix_ms ?? null], client);
      if (!attempt) throw new Conflict('Query job or budget lease has expired, or the budget attempt was already used');
      await this.db.query(`UPDATE ${this.db.schema}.query_jobs SET state='running',generation=$2 WHERE id=$1`,
        [job.id, attempt.generation], client);
      return this.attempt(job, attempt);
    });
  }

  private checkBudget(job: JobRow, scope: QueryScope, ref: QueryBudgetRef | null): void {
    const intent = job.acceptance.budget;
    if (!intent && !ref) return;
    if (!intent || !ref || ref.actor_id !== scope.actorId || ref.installation_id !== scope.installationId ||
        ref.tenant_id !== scope.tenantId || ref.ontology_id !== scope.ontologyId ||
        ref.operation_id !== job.acceptance.logicalOperationId || ref.original_run_id !== intent.original_run_id ||
        ref.root_grant_id !== intent.root_grant_id || ref.child_grant_id !== intent.child_grant_id ||
        ref.deadline_unix_ms !== intent.deadline_unix_ms || ref.intent_fingerprint !== intent.intent_fingerprint) {
      throw new InvalidInput('Query reservation does not match the job scope and intent');
    }
  }

  private async finishAttempt(job: JobRow, state: Exclude<QueryAttemptState, 'running' | 'superseded'>,
    usage: QueryUsage | null, client: Sql, fence?: QueryAttemptFence): Promise<AttemptRow> {
    if (fence && (job.state !== 'running' || job.generation !== fence.generation)) {
      throw new Conflict('Query attempt no longer holds the job');
    }
    const { rows: [row] } = await this.db.query<AttemptRow>(`
      UPDATE ${this.db.schema}.query_attempts
      SET state=$3, finished_at=clock_timestamp(), usage=$4
      WHERE job_id=$1 AND generation=$2 AND state='running'
        AND ($5::uuid IS NULL OR (id=$5 AND lease_expires_at > clock_timestamp()))
      RETURNING *
    `, [job.id, job.generation, state, usage && JSON.stringify(usage), fence?.id ?? null], client);
    if (!row) throw new Conflict('Query attempt no longer holds a valid lease');
    return row;
  }

  async failAttempt(context: QueryContext, jobId: string, rawFence: QueryAttemptFence, retry: boolean, usage: QueryUsage | null): Promise<QueryAttempt> {
    const fence = queryAttemptFenceSchema.parse(rawFence);
    const measurements = queryUsageSchema.nullable().parse(usage);
    const nextState = z.boolean().parse(retry) ? 'accepted' : 'failed';
    return this.withJob(context, jobId, async (job, _scope, client) => {
      const attempt = await this.finishAttempt(job, 'failed', measurements, client, fence);
      await this.db.query(`UPDATE ${this.db.schema}.query_jobs SET state=$2 WHERE id=$1`, [job.id, nextState], client);
      return this.attempt(job, attempt);
    });
  }

  cancel(context: QueryContext, jobId: string): Promise<QueryJob> {
    return this.withJob(context, jobId, async (locked, scope, client) => {
      const job = await this.expireJob(locked, client);
      if (job.state !== 'accepted' && job.state !== 'running') return this.job(scope, job);
      const { rows: [cancelled] } = await this.db.query<JobRow>(`
        UPDATE ${this.db.schema}.query_jobs SET state='cancelled',cancellation_requested_at=clock_timestamp()
        WHERE id=$1 AND expires_at > clock_timestamp() RETURNING ${jobFields}
      `, [job.id], client);
      if (!cancelled) return this.job(scope, await this.expireJob(job, client));
      if (job.state === 'running') await this.finishAttempt(job, 'cancelled', null, client);
      return this.job(scope, cancelled);
    });
  }

  async publish(context: QueryContext, jobId: string, rawFence: QueryAttemptFence, rawManifest: ResultManifest,
    usage: QueryUsage | null): Promise<string> {
    const fence = queryAttemptFenceSchema.parse(rawFence);
    const manifest = resultManifestSchema.parse(rawManifest);
    const measurements = queryUsageSchema.nullable().parse(usage);
    if (!manifest.complete) throw new InvalidInput('Complete query results are required for publication');
    if ((measurements?.resultRows != null && measurements.resultRows !== manifest.rows) ||
        (measurements?.resultBytes != null && measurements.resultBytes !== manifest.bytes)) {
      throw new InvalidInput('Query usage and result manifest disagree');
    }
    return this.withJob(context, jobId, async (job, _scope, client) => {
      if (manifest.kind !== job.acceptance.resultKind) throw new InvalidInput('Query result kind differs from the accepted job');
      if (job.state === 'succeeded' && job.generation === fence.generation) {
        const { rows: [previous] } = await this.db.query<{ id: string; result_manifest: ResultManifest; usage: QueryUsage | null }>(`
          SELECT a.id, j.result_manifest, a.usage FROM ${this.db.schema}.query_jobs j
          JOIN ${this.db.schema}.query_attempts a ON a.job_id=j.id AND a.generation=j.generation
          WHERE j.id=$1 AND a.state='succeeded'
        `, [job.id], client);
        if (previous?.id === fence.id && digest(previous.result_manifest) === digest(manifest) &&
            digest(previous.usage) === digest(measurements)) return job.result_id!;
        throw new Conflict('Query result already published with different input');
      }
      const resultId = randomUUID();
      await this.finishAttempt(job, 'succeeded', measurements, client, fence);
      const { rowCount } = await this.db.query(`
        UPDATE ${this.db.schema}.query_jobs SET state='succeeded',result_id=$2,result_manifest=$3,result_expires_at=$4
        WHERE id=$1 AND expires_at > clock_timestamp() AND $4::timestamptz > clock_timestamp()
      `, [job.id, resultId, JSON.stringify(manifest), manifest.expiresAt], client);
      if (!rowCount) throw new Conflict('Query job or result has expired');
      return resultId;
    });
  }

  getResult(context: QueryContext, jobId: string, resultId: string): Promise<ResultManifest> {
    return this.withJob(context, jobId, async (job, _scope, client) => {
      const { rows: [result] } = await this.db.query<{ result_manifest: ResultManifest }>(`
        SELECT result_manifest FROM ${this.db.schema}.query_jobs
        WHERE id=$1 AND result_id=$2 AND state='succeeded' AND result_expires_at > clock_timestamp()
      `, [job.id, queryUuid.parse(resultId)], client);
      if (!result) throw new NotFound('Query result is unavailable');
      return result.result_manifest;
    });
  }
}
