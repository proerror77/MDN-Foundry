import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, Unauthorized, digest, requireScope } from '../../core/identity.js';
import { Access } from '../access.js';
import type { Database, Sql } from '../database.js';
import type { PublishedOntology } from '../published-ontology.js';
import {
  acceptQuerySchema, queryAttemptFenceSchema, queryAttemptSettlementSchema, queryAttemptTargetSchema,
  queryBudgetRefSchema, queryIdentity, queryScopeSchema, queryUsageSchema, queryUuid,
  resultManifestSchema, type AcceptQuery, type QueryAttempt, type QueryAttemptFence, type QueryAttemptState,
  type QueryAttemptControl, type QueryAttemptSettlement, type QueryAttemptTarget,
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
        state text NOT NULL DEFAULT 'accepted' CHECK (state IN ('accepted','running','cancelling','reconciling','succeeded','failed','cancelled','expired')),
        generation integer NOT NULL DEFAULT 0 CHECK (generation >= 0),
        cancellation_requested_at timestamptz,
        result_id uuid UNIQUE, result_manifest jsonb, result_expires_at timestamptz,
        CHECK ((state IN ('cancelling','cancelled')) = (cancellation_requested_at IS NOT NULL)),
        CHECK (state IN ('accepted','cancelled','expired') OR generation > 0),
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
        state text NOT NULL CHECK (state IN ('running','succeeded','failed','cancelled')),
        started_at timestamptz NOT NULL DEFAULT clock_timestamp(), lease_expires_at timestamptz NOT NULL,
        finished_at timestamptz, budget_ref jsonb, usage jsonb,
        settlement_id uuid UNIQUE, settlement_fingerprint text,
        CHECK ((state = 'running') = (finished_at IS NULL)),
        CHECK (state <> 'running' OR (usage IS NULL AND settlement_id IS NULL)),
        CHECK ((settlement_id IS NULL) = (settlement_fingerprint IS NULL)),
        CHECK (state NOT IN ('failed','cancelled') OR settlement_id IS NOT NULL),
        PRIMARY KEY (job_id, generation)
      );
      CREATE UNIQUE INDEX IF NOT EXISTS query_attempts_one_running ON ${db.schema}.query_attempts(job_id) WHERE state='running';
      CREATE UNIQUE INDEX IF NOT EXISTS query_attempts_budget_attempt ON ${db.schema}.query_attempts((budget_ref->>'attempt_id'));
      CREATE UNIQUE INDEX IF NOT EXISTS query_attempts_budget_lease ON ${db.schema}.query_attempts((budget_ref->>'lease_id'));
      CREATE UNIQUE INDEX IF NOT EXISTS query_attempts_exact_fence ON ${db.schema}.query_attempts(job_id,generation,id);
      CREATE TABLE IF NOT EXISTS ${db.schema}.query_ballista_dispatches (
        job_id uuid NOT NULL, generation integer NOT NULL, attempt_id uuid PRIMARY KEY,
        scheduler text NOT NULL, input_digest text NOT NULL CHECK (input_digest ~ '^[a-f0-9]{64}$'),
        decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        upstream_id text CHECK (upstream_id ~ '^[A-Za-z0-9]{1,64}$'), acknowledged_at timestamptz,
        observations jsonb NOT NULL DEFAULT '{}',
        CHECK ((upstream_id IS NULL) = (acknowledged_at IS NULL)),
        FOREIGN KEY (job_id,generation,attempt_id) REFERENCES ${db.schema}.query_attempts(job_id,generation,id),
        UNIQUE (job_id,generation), UNIQUE (scheduler,upstream_id)
      );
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
  settlement_id: string | null;
  settlement_fingerprint: string | null;
};
type QueryContext = { access: Access; model: PublishedOntology };
type InstallationScope = Pick<QueryScope, 'installationId' | 'tenantId'>;
const installationSchema = queryScopeSchema.pick({ installationId: true, tenantId: true });
const leaseSchema = z.int().min(1).max(86_400_000);
const ballistaNativeId = z.string().regex(/^[A-Za-z0-9]{1,64}$/);
export const ballistaStatus = z.enum(['unknown', 'queued', 'running', 'failed', 'cancelled', 'successful']);
export type BallistaStatus = z.infer<typeof ballistaStatus>;
const ballistaEvent = ballistaStatus.or(z.literal('cancelAcknowledged'));
type BallistaEvent = z.infer<typeof ballistaEvent>;
type DispatchRow = {
  attempt_id: string; input_digest: string; upstream_id: string | null;
  observations: Partial<Record<BallistaEvent, string>>;
};
type Dispatch = {
  fence: QueryAttemptFence; upstreamId: string | null; state: QueryJobState;
  expiresAt: string; resultId: string | null;
};
export interface BallistaDispatchControl {
  load(attemptId: string): Promise<Dispatch>;
  record(attemptId: string, upstreamId: string | null, event: BallistaEvent): Promise<Dispatch>;
}
function dispatchDigest(queryDigest: string, input: QueryInputSnapshot): string {
  return digest([queryDigest, input]);
}

const jobFields = 'id, version, fingerprint, acceptance, accepted_at, expires_at, state, generation, cancellation_requested_at, result_id';

/**
 * Internal persistence for a server-authorized query. Access and model come from the trusted caller,
 * while installation and tenant come from server configuration. The store handles references only.
 */
export class QueryExecutionStore {
  private readonly installation: InstallationScope;
  readonly #ballistaScheduler?: string;

  constructor(private readonly db: Database, installation: InstallationScope,
    bindAttemptControl?: (control: Readonly<QueryAttemptControl>) => void,
    ballista?: { schedulerId: string; bind?(control: Readonly<BallistaDispatchControl>): void }) {
    this.installation = installationSchema.parse(installation);
    // Server composition gives these closures only to its executor reconciliation component.
    bindAttemptControl?.(Object.freeze({
      requestStop: (target: QueryAttemptTarget) => this.#requestAttemptStop(target),
      settle: (target: QueryAttemptTarget, evidence: QueryAttemptSettlement) => this.#settleAttempt(target, evidence),
    }));
    if (ballista) {
      const scheduler = this.#ballistaScheduler = queryIdentity.parse(ballista.schedulerId);
      ballista.bind?.(Object.freeze({
        load: (id: string) => this.#withBallistaAttempt(scheduler, id, this.dispatchView),
        record: (id: string, upstreamId: string | null, event: BallistaEvent) => this.#withBallistaAttempt(
          scheduler, id, (job, row, client) => this.#recordBallista(job, row, upstreamId, ballistaEvent.parse(event), client)),
      }));
    }
  }

  private scope(context: QueryContext): QueryScope {
    if (!(context?.access instanceof Access)) throw new Unauthorized('Authenticated query execution access is required');
    requireScope(context.access.principal, 'ontology:read');
    return queryScopeSchema.parse({
      ...this.installation, actorId: context.access.actorOwner, ontologyId: context.model.document.id,
    });
  }

  private scopeValues(scope: QueryScope, dataOwner: string): string[] {
    return [scope.installationId, scope.tenantId, scope.ontologyId, scope.actorId, queryIdentity.parse(dataOwner)];
  }

  private async authorizeSnapshot(context: QueryContext, input: QueryInputSnapshot, client: Sql) {
    const { access, model } = context;
    if (input.scenario !== null || model.scenario !== undefined) {
      throw new Conflict('Query execution requires a verified Scenario overlay revision');
    }
    if (model.evaluation || input.release !== model.release || input.schemaDigest !== model.digest ||
        input.projection !== model.projection) {
      throw new Conflict('Query snapshot does not match the authorized publication');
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
    const scopeValues = this.scopeValues(scope, context.access.principal.owner);
    return this.db.withOwner(context.access.actorOwner, () => this.db.transaction(async client => {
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
      if (previous?.fingerprint === fingerprint) return this.job(scope, await this.observeDeadlines(previous, client));
      throw new Conflict(previous ? 'Query idempotency key has different input' : 'Query operation is already accepted or expired');
    }));
  }

  /** Every subsequent operation first locks the scoped job row, before looking at its attempts or result. */
  private async withJob<T>(context: QueryContext, jobId: string, action: (job: JobRow, scope: QueryScope, client: Sql) => Promise<T>) {
    const scope = this.scope(context);
    return this.#withLockedJob(scope, context.access.principal.owner, jobId, async (job, client) => {
      await this.authorizeSnapshot(context, job.acceptance.input, client);
      return action(job, scope, client);
    });
  }

  async #withLockedJob<T>(scope: QueryScope, dataOwner: string, jobId: string, action: (job: JobRow, client: Sql) => Promise<T>) {
    return this.db.withOwner(scope.actorId, () => this.db.transaction(async client => {
      const { rows: [job] } = await this.db.query<JobRow>(`
        SELECT ${jobFields} FROM ${this.db.schema}.query_jobs
        WHERE (installation,tenant,ontology,actor,data_owner,id)=($1,$2,$3,$4,$5,$6) FOR UPDATE
      `, [...this.scopeValues(scope, dataOwner), queryUuid.parse(jobId)], client);
      if (!job) throw new NotFound('Query job is unavailable');
      return action(job, client);
    }));
  }

  private async observeDeadlines(job: JobRow, client: Sql): Promise<JobRow> {
    if (job.state !== 'accepted' && job.state !== 'running') return job;
    const { rows: [updated] } = await this.db.query<JobRow>(`
      UPDATE ${this.db.schema}.query_jobs j
      SET state=CASE WHEN j.state='accepted' THEN 'expired' ELSE 'reconciling' END
      WHERE j.id=$1 AND (j.expires_at <= clock_timestamp() OR (j.state='running' AND EXISTS (
        SELECT 1 FROM ${this.db.schema}.query_attempts a WHERE a.job_id=j.id AND a.generation=j.generation
          AND a.state='running' AND a.lease_expires_at <= clock_timestamp()
      ))) RETURNING ${jobFields}
    `, [job.id], client);
    return updated ?? job;
  }

  getJob(context: QueryContext, jobId: string): Promise<QueryJob> {
    return this.withJob(context, jobId, async (job, scope, client) => this.job(scope, await this.observeDeadlines(job, client)));
  }

  getAttempt(context: QueryContext, jobId: string, generation: number): Promise<QueryAttempt> {
    return this.withJob(context, jobId, async (job, _scope, client) => {
      await this.observeDeadlines(job, client);
      const { rows: [row] } = await this.db.query<AttemptRow>(`
        SELECT * FROM ${this.db.schema}.query_attempts WHERE job_id=$1 AND generation=$2
      `, [job.id, z.int().min(1).max(2_147_483_647).parse(generation)], client);
      if (!row) throw new NotFound('Query attempt is unavailable');
      return this.attempt(job, row);
    });
  }

  async claimAttempt(context: QueryContext, jobId: string, leaseMilliseconds: number,
    budgetRef: QueryBudgetRef | null): Promise<QueryAttempt> {
    return this.#claimAttempt(context, jobId, leaseMilliseconds, budgetRef);
  }

  async claimBallistaDispatch(context: QueryContext, jobId: string, leaseMilliseconds: number,
    queryDigest: string, input: QueryInputSnapshot) {
    const scheduler = this.#requireBallistaScheduler();
    const inputDigest = dispatchDigest(queryDigest, input);
    const attempt = await this.#claimAttempt(context, jobId, leaseMilliseconds, null, { scheduler, inputDigest });
    const target = { jobId, fence: { id: attempt.id, generation: attempt.generation },
      scope: this.scope(context), dataOwner: context.access.principal.owner };
    let unused = true;
    return async (send: (attemptId: string) => Promise<string>) => {
      if (!unused) throw new Conflict('Ballista dispatch authority was already consumed');
      unused = false;
      try {
        // Recheck scoped authorization and cancellation after the decision commits.
        const current = await this.getBallistaDispatch(context, jobId);
        if (current.fence.id !== attempt.id || current.state !== 'running' || current.upstreamId !== null) {
          throw new Conflict('Ballista dispatch no longer holds the job');
        }
        const upstreamId = ballistaNativeId.parse(await send(attempt.id));
        await this.#attachBallista(target, scheduler, upstreamId);
        return { jobId, executorJobId: upstreamId, attemptId: attempt.id };
      } catch (error) {
        await this.#requestAttemptStop(target);
        throw error;
      }
    };
  }

  async #claimAttempt(context: QueryContext, jobId: string, leaseMilliseconds: number, budgetRef: QueryBudgetRef | null,
    dispatch?: { scheduler: string; inputDigest: string }): Promise<QueryAttempt> {
    const lease = leaseSchema.parse(leaseMilliseconds);
    const budget = queryBudgetRefSchema.nullable().parse(budgetRef);
    const claimed = await this.withJob(context, jobId, async (locked, scope, client) => {
      const job = await this.observeDeadlines(locked, client);
      this.checkBudget(job, scope, budget);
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
      }
      if (job.state !== 'accepted') return null;
      if (budget && budget.lease_expires_at_unix_ms <= Date.now()) {
        throw new Conflict('Query job or budget lease has expired, or the budget attempt was already used');
      }
      if (dispatch && dispatch.inputDigest !== this.jobDispatchDigest(job)) {
        throw new Conflict('Ballista dispatch input differs from the accepted job');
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
      if (dispatch) {
        await this.db.query(`
          INSERT INTO ${this.db.schema}.query_ballista_dispatches(job_id,generation,attempt_id,scheduler,input_digest)
          VALUES($1,$2,$3,$4,$5)
        `, [job.id, attempt.generation, attempt.id, dispatch.scheduler, dispatch.inputDigest], client);
      }
      return this.attempt(job, attempt);
    });
    if (!claimed) throw new Conflict('Query job is terminal or awaits settlement of an active attempt');
    return claimed;
  }

  private jobDispatchDigest(job: JobRow) {
    return dispatchDigest(job.acceptance.queryDigest, job.acceptance.input);
  }

  private dispatchView(job: JobRow, row: DispatchRow): Dispatch {
    return {
      fence: { id: row.attempt_id, generation: job.generation },
      upstreamId: row.upstream_id, state: job.state, expiresAt: job.expires_at.toISOString(), resultId: job.result_id,
    };
  }

  async #dispatchRow(job: JobRow, scheduler: string, client: Sql, attemptId?: string): Promise<DispatchRow> {
    const { rows: [row] } = await this.db.query<DispatchRow>(`
      SELECT attempt_id,input_digest,upstream_id,observations FROM ${this.db.schema}.query_ballista_dispatches
      WHERE job_id=$1 AND generation=$2 AND scheduler=$3 AND ($4::uuid IS NULL OR attempt_id=$4)
    `, [job.id, job.generation, scheduler, attemptId ?? null], client);
    if (!row || row.input_digest !== this.jobDispatchDigest(job)) throw new NotFound('Ballista dispatch is unavailable');
    return row;
  }

  #requireBallistaScheduler() {
    if (this.#ballistaScheduler === undefined) throw new Conflict('Ballista scheduler is unavailable');
    return this.#ballistaScheduler;
  }

  getBallistaDispatch(context: QueryContext, jobId: string): Promise<Dispatch> {
    const scheduler = this.#requireBallistaScheduler();
    return this.withJob(context, jobId, async (locked, _scope, client) => {
      const job = await this.observeDeadlines(locked, client);
      return this.dispatchView(job, await this.#dispatchRow(job, scheduler, client));
    });
  }

  async #withBallistaAttempt<T>(scheduler: string, id: string,
    action: (job: JobRow, row: DispatchRow, client: Sql) => T | Promise<T>): Promise<T> {
    const attemptId = queryUuid.parse(id);
    // The server's capability resolves scope from storage. No actor or owner enters this interface.
    const { rows: [target] } = await this.db.query<{
      job_id: string; generation: number; ontology: string; actor: string; data_owner: string;
    }>(`
      SELECT d.job_id,d.generation,j.ontology,j.actor,j.data_owner FROM ${this.db.schema}.query_ballista_dispatches d
      JOIN ${this.db.schema}.query_jobs j ON j.id=d.job_id
      WHERE d.attempt_id=$1 AND d.scheduler=$2 AND (j.installation,j.tenant)=($3,$4)
    `, [attemptId, scheduler, this.installation.installationId, this.installation.tenantId]);
    if (!target) throw new NotFound('Ballista dispatch is unavailable');
    const scope = { ...this.installation, ontologyId: target.ontology, actorId: target.actor };
    return this.#withSettlementTarget({
      scope, dataOwner: target.data_owner, jobId: target.job_id, fence: { id: attemptId, generation: target.generation },
    }, async (locked, _attempt, client) => {
      const job = await this.observeDeadlines(locked, client);
      return action(job, await this.#dispatchRow(job, scheduler, client, attemptId), client);
    });
  }

  async #attachBallista(target: QueryAttemptTarget, scheduler: string, upstreamId: string): Promise<void> {
    await this.#withSettlementTarget(target, async (job, attempt, client) => {
      const row = await this.#dispatchRow(job, scheduler, client, attempt.id);
      if (row.upstream_id === upstreamId) return;
      if (row.upstream_id !== null || attempt.state !== 'running') throw new Conflict('Ballista receipt no longer holds the attempt');
      await this.db.query(`
        UPDATE ${this.db.schema}.query_ballista_dispatches SET upstream_id=$2,acknowledged_at=clock_timestamp()
        WHERE attempt_id=$1 AND upstream_id IS NULL
      `, [attempt.id, upstreamId], client);
    });
  }

  async #recordBallista(job: JobRow, row: DispatchRow, upstreamId: string | null, event: BallistaEvent, client: Sql) {
    if (row.upstream_id !== upstreamId) throw new Conflict('Ballista dispatch receipt changed during reconciliation');
    if (upstreamId === null && event !== 'unknown') throw new Conflict('Ballista dispatch receipt is unavailable');
    if (!row.observations[event]) {
      await this.db.query(`
        UPDATE ${this.db.schema}.query_ballista_dispatches
        SET observations=observations || jsonb_build_object($2::text,clock_timestamp()) WHERE attempt_id=$1
      `, [row.attempt_id, event], client);
    }
    const requiresStop = event === 'failed' || event === 'cancelled' || (event === 'unknown' && upstreamId === null);
    if (job.state === 'running' && requiresStop) {
      await this.db.query(`UPDATE ${this.db.schema}.query_jobs SET state='reconciling' WHERE id=$1`, [job.id], client);
      return this.dispatchView({ ...job, state: 'reconciling' }, row);
    }
    return this.dispatchView(job, row);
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

  private async finishSuccessfulAttempt(job: JobRow, usage: QueryUsage | null, client: Sql, fence: QueryAttemptFence): Promise<void> {
    if (job.state !== 'running' || job.generation !== fence.generation) {
      throw new Conflict('Query attempt no longer holds the job');
    }
    const { rowCount } = await this.db.query(`
      UPDATE ${this.db.schema}.query_attempts
      SET state='succeeded', finished_at=clock_timestamp(), usage=$3
      WHERE job_id=$1 AND generation=$2 AND state='running' AND id=$4 AND lease_expires_at > clock_timestamp()
        AND NOT EXISTS (
          SELECT 1 FROM ${this.db.schema}.query_ballista_dispatches d WHERE d.attempt_id=$4
            AND (d.upstream_id IS NULL OR NOT (d.observations ? 'successful'))
        )
    `, [job.id, job.generation, usage && JSON.stringify(usage), fence.id], client);
    if (!rowCount) throw new Conflict('Query attempt no longer holds a valid lease');
  }

  async #withSettlementTarget<T>(rawTarget: QueryAttemptTarget, action: (job: JobRow, attempt: AttemptRow, client: Sql) => Promise<T>) {
    const { scope, dataOwner, jobId, fence } = queryAttemptTargetSchema.parse(rawTarget);
    if (scope.installationId !== this.installation.installationId || scope.tenantId !== this.installation.tenantId) {
      throw new NotFound('Query job is unavailable');
    }
    return this.#withLockedJob(scope, dataOwner, jobId, async (job, client) => {
      const { rows: [attempt] } = await this.db.query<AttemptRow>(`
        SELECT * FROM ${this.db.schema}.query_attempts WHERE job_id=$1 AND generation=$2 AND id=$3
      `, [job.id, fence.generation, fence.id], client);
      if (!attempt) throw new NotFound('Query attempt is unavailable');
      return action(job, attempt, client);
    });
  }

  async #requestAttemptStop(target: QueryAttemptTarget): Promise<void> {
    await this.#withSettlementTarget(target, async (job, attempt, client) => {
      if (job.state === 'running' && job.generation === attempt.generation && attempt.state === 'running') {
        await this.db.query(`UPDATE ${this.db.schema}.query_jobs SET state='reconciling' WHERE id=$1`, [job.id], client);
      }
    });
  }

  async #settleAttempt(target: QueryAttemptTarget, rawEvidence: QueryAttemptSettlement): Promise<QueryAttempt> {
    const evidence = queryAttemptSettlementSchema.parse(rawEvidence);
    const fingerprint = digest(evidence);
    return this.#withSettlementTarget(target, async (job, attempt, client) => {
      if (attempt.state !== 'running') {
        if (attempt.settlement_id === evidence.settlementId && attempt.settlement_fingerprint === fingerprint) {
          return this.attempt(job, attempt);
        }
        throw new Conflict('Query attempt already has a different terminal outcome');
      }
      if (job.generation !== attempt.generation || !['running', 'cancelling', 'reconciling'].includes(job.state)) {
        throw new Conflict('Query attempt does not match the outstanding generation');
      }
      const { rows: [settled] } = await this.db.query<AttemptRow>(`
        UPDATE ${this.db.schema}.query_attempts
        SET state=$3, finished_at=clock_timestamp(), usage=$4, settlement_id=$5, settlement_fingerprint=$6
        WHERE job_id=$1 AND generation=$2 RETURNING *
      `, [job.id, attempt.generation, evidence.outcome, evidence.usage && JSON.stringify(evidence.usage), evidence.settlementId, fingerprint], client);
      await this.db.query(`
        UPDATE ${this.db.schema}.query_jobs SET state=CASE
          WHEN state='cancelling' THEN 'cancelled'
          WHEN expires_at <= clock_timestamp() THEN 'expired'
          WHEN $2::boolean THEN 'accepted'
          ELSE 'failed'
        END WHERE id=$1
      `, [job.id, evidence.retry], client);
      return this.attempt(job, settled!);
    });
  }

  cancel(context: QueryContext, jobId: string): Promise<QueryJob> {
    return this.withJob(context, jobId, async (locked, scope, client) => {
      const job = await this.observeDeadlines(locked, client);
      if (!['accepted', 'running', 'reconciling'].includes(job.state)) return this.job(scope, job);
      const { rows: [cancelled] } = await this.db.query<JobRow>(`
        UPDATE ${this.db.schema}.query_jobs
        SET state=CASE WHEN state='accepted' THEN 'cancelled' ELSE 'cancelling' END,cancellation_requested_at=clock_timestamp()
        WHERE id=$1 AND expires_at > clock_timestamp() RETURNING ${jobFields}
      `, [job.id], client);
      return this.job(scope, cancelled ?? await this.observeDeadlines(job, client));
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
      await this.finishSuccessfulAttempt(job, measurements, client, fence);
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
