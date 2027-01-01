import { applyLegacyActionInput, legacyActionInput } from './legacy-action-input.js';
import { randomUUID } from 'node:crypto';
import { AsyncLocalStorage } from 'node:async_hooks';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied, SourceReadFailure, digest, requireScope, type Principal } from '../core/identity.js';
import { foundryEnv } from '../core/env-compat.js';
import type { Sql } from './database.js';
import { Database } from './database.js';
import { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Access, type Requirement } from './access.js';
import type { ScheduledCall } from './scheduled-actions.js';
import type { CognitiveContext } from './cognitive-workflow.js';
import { Clarification, taskInputAnswerSchema, placeAmendmentSchema, actionContinuationSchema, placeSelectionSchema, type ActionContinuation } from './clarification.js';
import { recordActionConfirmation } from './action-confirmation.js';
export { placeAmendmentSchema, placeSelectionSchema, taskInputAnswerSchema, taskPlaceAmendmentSchema } from './clarification.js';
import { parseSubmission, storedInputSchema, submitSchema, taskActionSchema, taskOptions } from './task-input.js';
export { routeInputSchema, submitSchema, type RouteInput } from './task-input.js';

export interface CodeExecutionRecord {
  digest: string;
  value?: unknown;
  requirements?: Requirement[];
}

export type TaskKind = 'user' | 'foundry_change_wake';

export const DEFAULT_MAX_COOPERATIVE_REFUNDS = 5;
export const RESERVED_CHANGE_WAKE_REQUEST_ID_PREFIX = 'subscription:';
export const REDACTED_CHANGE_WAKE_ERROR = 'Change-subscription wake delivery failed';

export interface Task { id: string; owner: string; request_id: string; task_kind?: TaskKind; ontology?: string; input: z.infer<typeof storedInputSchema> & {scheduledAction?:ScheduledCall; codeDigest?: string; codeResult?: { value: unknown; requirements: Requirement[] }}; release: string; scopes: string[]; state: string; token: string | null; result: unknown; result_permissions?: Requirement[] | null; error: string | null; created_at: Date; available_at?: Date; first_claimed_at?: Date | null; updated_at: Date; execution_step?:number; attempts?: number; max_attempts?: number; cooperative_refunds?: number; conversation_id?: string | null; cognitive_context?: CognitiveContext | null }
type InboxTask = Task & { conversation_batch: string; message_count: number; collecting: boolean };
const batchWindowMs = 2000;
const maxBatchMessages = 16;
const maxBatchLength = 16000;
const claimContended = Symbol('claim contended');
const scheduled = "t.input ? 'scheduledAction'";
const runningInteractive = (table: string, owner: string) => `(SELECT count(*) FROM ${table} w
  WHERE w.owner=${owner} AND w.state='working' AND w.lease_until>=clock_timestamp() AND NOT (w.input ? 'scheduledAction'))`;
const headOfConversation = (table: string) => `NOT EXISTS (
  SELECT 1 FROM ${table} sibling WHERE sibling.owner=t.owner AND sibling.ontology=t.ontology AND sibling.conversation_id=t.conversation_id
    AND sibling.id<>t.id AND sibling.state IN('submitted','working','input-required')
    AND ((sibling.state='working' AND (
      t.state='submitted' OR sibling.lease_until>=now() OR sibling.conversation_batch<t.conversation_batch
    )) OR (
      t.state='submitted' AND sibling.conversation_batch<t.conversation_batch
      AND (sibling.state='submitted' OR (
        sibling.state='input-required' AND sibling.input#>>'{placeContinuation,waitingFor}' IS DISTINCT FROM 'retry-source'
      ))
    )))`;

const atHead = (table: string) => `(t.conversation_id IS NULL OR ${headOfConversation(table)})`;
const withinShare = (table: string) => `((${scheduled}) OR ${runningInteractive(table, 't.owner')}<$1)`;

export const taskPrincipal = (task: Task): Principal =>
  ({ owner: task.owner, scopes: task.scopes, memberAccess: task.input.memberAccess, clientId: task.input.paClient });
export const currentTaskExecution = new AsyncLocalStorage<{ task: Task; tasks: Tasks }>();
export type TaskResultProjection = (result: unknown) => unknown;

export function redactPublicChangeWakeResult(result: unknown): { delivered: boolean; deliveryCount: number } | null {
  if (result === null || result === undefined) return null;
  if (typeof result === 'object' && !Array.isArray(result)) {
    const record = result as { delivered?: unknown; deliveries?: unknown };
    const delivered = record.delivered === true;
    const deliveryCount = Array.isArray(record.deliveries) ? record.deliveries.length : 0;
    return { delivered, deliveryCount };
  }
  return { delivered: false, deliveryCount: 0 };
}

export function publicTaskResult(task: Task, project: TaskResultProjection): unknown {
  if (task.task_kind === 'foundry_change_wake') {
    return redactPublicChangeWakeResult(task.result);
  }
  return project(task.result);
}

export function publicTaskError(task: Task): string | null {
  if (task.task_kind === 'foundry_change_wake') {
    return task.error !== null ? REDACTED_CHANGE_WAKE_ERROR : null;
  }
  return task.error;
}

export const publicTask = (task: Task, project: TaskResultProjection) => {
  const wait = task.input.placeContinuation;
  const pending = task.state === 'input-required' && task.result != null ? wait?.pending : undefined;
  const legacy = pending && wait ? legacyActionInput(wait) : undefined;
  return { id: task.id, ...(task.conversation_id ? { conversationId: task.conversation_id } : {}),
    state: task.state, result: publicTaskResult(task, project), error: publicTaskError(task), createdAt: task.created_at, updatedAt: task.updated_at,
    ...(pending && wait ? { inputRequest: { requestId: pending.id, purpose: pending.purpose,
      ...(legacy ? { responseSchema: legacy.responseSchema } : {}) } } : {}) };
};
export class Tasks {
  private lastDeadLetterReapAt = 0;
  private backgroundReapers = 0;
  private activeReap?: Promise<number>;
  /**
   * `ownerSlots` is how many interactive tasks of one owner may run at once across all Workers (runtime budget 06.1), from
   * EIGOS_TASK_OWNER_SLOTS, 2 by default.
   */
  constructor(readonly db: Database, private readonly metadata: Metadata,
    private readonly ownerSlots = Math.max(1, Number(foundryEnv('TASK_OWNER_SLOTS') ?? 2) || 2),
    private readonly deadLetterReapIntervalMs = Math.max(100, Number(foundryEnv('TASK_REAP_INTERVAL_MS') ?? 5000) || 5000)) {}
  /** Marks an active background dead-letter reaper (e.g. Worker.run()) so claim() skips fallback reaping. */
  registerBackgroundReaper(): () => void {
    this.backgroundReapers++;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.backgroundReapers = Math.max(0, this.backgroundReapers - 1);
    };
  }
  /** Transitions expired working tasks that exhausted max_attempts into failed (dead-lettered). */
  async reapDeadLetters(lane?: 'scheduled' | 'interactive'): Promise<number> {
    if (this.activeReap && !lane) return this.activeReap;
    const run = (async () => {
      const kind = lane === 'scheduled' ? ` AND ${scheduled}` : lane === 'interactive' ? ` AND NOT (${scheduled})` : '';
      const table = `${this.db.schema}.tasks`;
      const deadLettered = await this.db.query<{ id: string; owner: string; conversation_id: string | null }>(
        `WITH dead AS (
          SELECT t.id FROM ${table} t
          WHERE t.state='working' AND t.lease_until<now() AND t.attempts>=t.max_attempts${kind}
          FOR UPDATE OF t SKIP LOCKED LIMIT 100
        )
        UPDATE ${table} t
        SET state='failed',
            error='Task exceeded max attempts after lease expiration (dead-lettered)',
            token=NULL,lease_until=NULL,updated_at=clock_timestamp()
        FROM dead WHERE t.id=dead.id
        RETURNING t.id,t.owner,t.conversation_id`,
      );
      this.lastDeadLetterReapAt = performance.now();
      for (const dead of deadLettered.rows) {
        console.error(JSON.stringify({
          event: 'task_dead_letter', taskId: dead.id, owner: dead.owner,
          reason: 'max_attempts_exceeded_after_lease_expiration',
        }));
      }
      if (deadLettered.rows.some(dead => dead.conversation_id)) {
        await this.db.query("SELECT pg_notify('eigos_tasks','ready')");
      }
      return deadLettered.rows.length;
    })();
    if (!lane) {
      const tracked = run.finally(() => { if (this.activeReap === tracked) this.activeReap = undefined; });
      this.activeReap = tracked;
      return tracked;
    }
    return run;
  }
  async findByRequestId(
    principal: Principal,
    requestId: string,
    {
      ontologyId = this.metadata.ontologyId,
      codeDigest,
      authorize,
    }: {
      ontologyId?: string;
      codeDigest?: string;
      authorize?: (client: Sql) => Promise<void>;
    } = {},
  ): Promise<{ task: Task; value?: unknown } | undefined> {
    requireScope(principal, 'tasks:read');
    const parsedRequestId = submitSchema.shape.requestId.parse(requestId);
    const found = await this.db.transaction(async client => {
      await authorize?.(client);
      const table = `${this.db.schema}.tasks`, events = `${this.db.schema}.task_inbox_events`;
      const { owner } = principal;
      await this.lockInboxKey(client, ['request', ontologyId, owner, parsedRequestId]);
      const existing = (await this.db.query(`SELECT t.*,e.input_digest AS event_digest FROM ${events} e
        JOIN ${table} t ON t.id=e.task_id AND t.owner=e.owner WHERE e.owner=$1 AND e.request_id=$2 AND e.ontology=$3`,
        [owner, parsedRequestId, ontologyId], client)).rows[0];
      const prior = (existing ?? (await this.db.query(`SELECT * FROM ${table} WHERE owner=$1 AND request_id=$2 AND ontology=$3`,
        [owner, parsedRequestId, ontologyId], client)).rows[0]) as Task | undefined;
      if (!prior) return undefined;
      if (prior.input.paClient !== principal.clientId && (prior.input.paClient || await Access.taskClient(this.db, principal, client))) {
        throw new Conflict('Request ID belongs to another PA');
      }
      if (codeDigest !== undefined && prior.input.codeDigest !== codeDigest) {
        throw new Conflict('Request ID already used with different input');
      }
      let value: unknown = undefined;
      if (prior.input.codeResult) {
        const access = await Access.load(this.db, principal, client);
        if (!await access.canReturn(prior.input.codeResult.requirements, client)) {
          throw new PermissionDenied('Result permissions changed');
        }
        value = prior.input.codeResult.value;
      }
      return { task: prior, value };
    });
    if (!found) return undefined;
    return { task: await this.visible(principal, found.task), value: found.value };
  }
  async submit(principal: Principal, raw: unknown, options: {
    assignConversation?: boolean; authorize?: (client: Sql) => Promise<void>; actionInvocation?: z.infer<typeof taskActionSchema>;
    transaction?: Sql; expectedRelease?: string; ontologyId?: string; admit?: (client: Sql, model: PublishedOntology) => Promise<void>;
    codeExecution?: CodeExecutionRecord; maxAttempts?: number;
  } = {}): Promise<Task> {
    return this.submitInternal(principal, raw, { ...options, taskKind: 'user' });
  }
  /**
   * Server-internal entrypoint used exclusively by `ChangeSubscriptions` to submit authenticated
   * `foundry_change_wake` tasks. Public entrypoints always write `task_kind = 'user'`.
   */
  async submitChangeWake(
    principal: Principal,
    raw: { requestId: string; conversationId: string; message: string },
    options: {
      ontologyId?: string;
      expectedRelease?: string;
      admit?: (client: Sql, model: PublishedOntology) => Promise<void>;
      transaction?: Sql;
      maxAttempts?: number;
    } = {},
  ): Promise<Task> {
    return this.submitInternal(principal, raw, { ...options, taskKind: 'foundry_change_wake' });
  }
  private async submitInternal(principal: Principal, raw: unknown, { assignConversation = false, authorize, actionInvocation, expectedRelease, ontologyId = this.metadata.ontologyId, admit, transaction, codeExecution, taskKind, maxAttempts }: {
    assignConversation?: boolean; authorize?: (client: Sql) => Promise<void>; actionInvocation?: z.infer<typeof taskActionSchema>;
    transaction?: Sql; expectedRelease?: string; ontologyId?: string; admit?: (client: Sql, model: PublishedOntology) => Promise<void>;
    codeExecution?: CodeExecutionRecord; taskKind: TaskKind; maxAttempts?: number;
  }): Promise<Task> {
    requireScope(principal, 'tasks:write');
    const input = parseSubmission(raw);
    if (taskKind === 'user' && input.requestId.toLowerCase().startsWith(RESERVED_CHANGE_WAKE_REQUEST_ID_PREFIX)) {
      throw new InvalidInput('Request ID prefix "subscription:" is reserved for internal change-subscription wakes');
    }
    const effectiveMaxAttempts = maxAttempts !== undefined ? Math.max(1, Math.floor(maxAttempts)) : 3;
    const invocation = actionInvocation && taskActionSchema.parse(actionInvocation);
    const fingerprint = digest(
      codeExecution
        ? { ...input, codeDigest: codeExecution.digest }
        : invocation
          ? { ...input, actionInvocation: invocation }
          : input,
    );
    const stored = { ...input, ...(principal.memberAccess ? { memberAccess: true } : {}), ...(principal.clientId ? { paClient: principal.clientId } : {}),
      ...(invocation ? { actionInvocation: invocation } : {}),
      ...(codeExecution ? {
        codeDigest: codeExecution.digest,
        codeResult: { value: codeExecution.value, requirements: codeExecution.requirements ?? [] },
      } : {}) };
    const persist = async (client: Sql) => {
      await authorize?.(client);
      const table = `${this.db.schema}.tasks`, events = `${this.db.schema}.task_inbox_events`;
      const { owner } = principal;
      // The same delivery may arrive through any gateway, including from a different process.
      await this.lockInboxKey(client, ['request', ontologyId, owner, input.requestId]);
      const existing = (await this.db.query(`SELECT t.*,e.input_digest AS event_digest FROM ${events} e
        JOIN ${table} t ON t.id=e.task_id AND t.owner=e.owner WHERE e.owner=$1 AND e.request_id=$2 AND e.ontology=$3`, [owner, input.requestId, ontologyId], client)).rows[0];
      const prior = existing ?? (await this.db.query(`SELECT * FROM ${table} WHERE owner=$1 AND request_id=$2 AND ontology=$3`, [owner, input.requestId, ontologyId], client)).rows[0];
      if (prior) {
        if ((prior.task_kind ?? 'user') !== taskKind) throw new Conflict('Request ID already used with different input');
        if (prior.input.paClient !== principal.clientId && (prior.input.paClient || await Access.taskClient(this.db, principal, client))) throw new Conflict('Request ID belongs to another PA');
        if (codeExecution) {
          if (prior.input.codeDigest !== codeExecution.digest) throw new Conflict('Request ID already used with different input');
          if (prior.input.codeResult) {
            const replayAccess = await Access.load(this.db, principal, client);
            if (!await replayAccess.canReturn(prior.input.codeResult.requirements, client)) {
              throw new PermissionDenied('Result permissions changed');
            }
          }
          return prior as Task;
        }
        if (prior.input.codeDigest !== undefined || (prior.event_digest ?? prior.input_digest) !== fingerprint) {
          throw new Conflict('Request ID already used with different input');
        }
        return prior as Task;
      }
      const model = await this.metadata.active(ontologyId, client, true);
      if (expectedRelease !== undefined && model.release !== expectedRelease)
        throw new Conflict('The publication changed. Rediscover the Action before retrying.');
      await admit?.(client, model);
      const id = randomUUID();
      const conversation = input.conversationId ?? (assignConversation ? id : null);
      const scopes = [...principal.scopes];
      let latestBatch = 0n;
      let latest: InboxTask | undefined;
      if (conversation) {
        await this.lockInboxKey(client, ['conversation', ontologyId, owner, conversation]);
        const batchRow = (await this.db.query<{ max_batch: string }>(
          `SELECT COALESCE(MAX(conversation_batch),0)::text AS max_batch FROM ${table}
           WHERE owner=$1 AND conversation_id=$2 AND ontology=$3`,
          [owner, conversation, ontologyId], client,
        )).rows[0];
        latestBatch = BigInt(batchRow?.max_batch ?? '0');
        latest = (await this.db.query<InboxTask>(
          `SELECT *,state='submitted' AND attempts=0 AND first_claimed_at IS NULL AND available_at>clock_timestamp() AS collecting FROM ${table}
           WHERE owner=$1 AND conversation_id=$2 AND ontology=$3 AND task_kind=$4 ORDER BY conversation_batch DESC LIMIT 1`,
          [owner, conversation, ontologyId, taskKind], client,
        )).rows[0];
      }
      let submitted: Task | undefined, position = 1;
      if (!invocation && !latest?.input.actionInvocation && latest?.collecting && latest.message_count < maxBatchMessages && latest.release === model.release
          && (latest.max_attempts ?? 3) === effectiveMaxAttempts
          && digest([...new Set(latest.scopes)].sort()) === digest([...new Set(scopes)].sort())
          && latest.input.message.length + 1 + input.message.length <= maxBatchLength
          && Boolean(latest.input.memberAccess) === Boolean(principal.memberAccess)
          && latest.input.paClient === ('paClient' in stored ? stored.paClient : undefined)
          && digest(taskOptions.parse(latest.input)) === digest(taskOptions.parse(input))) {
        const merged = { ...latest.input, message: `${latest.input.message}\n${input.message}` };
        submitted = (await this.db.query<Task>(`UPDATE ${table} SET input=$2,input_digest=$3,message_count=$4,updated_at=clock_timestamp()
          WHERE id=$1 AND state='submitted' AND attempts=0 AND first_claimed_at IS NULL AND task_kind=$5 AND available_at>clock_timestamp() RETURNING *`,
          [latest.id, merged, digest(merged), latest.message_count + 1, taskKind], client)).rows[0];
        if (submitted) position = latest.message_count + 1;
      }
      if (!submitted) {
        const batch = conversation ? (latestBatch + 1n).toString() : null;
        submitted = (await this.db.query<Task>(`INSERT INTO ${table}(id,owner,request_id,input_digest,input,release,scopes,conversation_id,conversation_batch,available_at,task_kind,max_attempts)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,clock_timestamp()+$10::int*interval '1 ms',$11,$12) ON CONFLICT(ontology,owner,request_id) DO NOTHING RETURNING *`,
          [id, owner, input.requestId, fingerprint, stored, model.release, JSON.stringify(scopes), conversation, batch, conversation ? batchWindowMs : 0, taskKind, effectiveMaxAttempts], client)).rows[0];
        if (!submitted) throw new Conflict('Request ID already used with different input');
      }
      if (conversation) await this.db.query(`INSERT INTO ${events}(owner,request_id,input_digest,message,task_id,position,ontology) VALUES($1,$2,$3,$4,$5,$6,$7)`,
        [owner, input.requestId, fingerprint, input.message, submitted.id, position, ontologyId], client);
      await this.db.query("SELECT pg_notify('eigos_tasks','ready')", [], client);
      return submitted;
    };
    return this.visible(principal, transaction ? await persist(transaction) : await this.db.transaction(persist));
  }
  private async lockInboxKey(client: Sql, key: string[]) {
    await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [this.db.lockKey('task-inbox', ...key)], client);
  }
  async visible(principal: Principal, task: Task): Promise<Task> {
    if (task.owner !== principal.owner || (task.input.paClient !== principal.clientId && await Access.taskClient(this.db, principal))) {
      throw new NotFound('Task is unavailable');
    }
    if (task.result !== null && (!task.result_permissions || !await (await Access.load(this.db, principal)).canReturn(task.result_permissions))) return { ...task, result: null, error: 'Result access is unavailable' };
    return task;
  }
  async get(principal: Principal, id: string, scope: 'owner' | 'client' = 'owner'): Promise<Task> {
    requireScope(principal, 'tasks:read'); z.uuid().parse(id);
    const task = (await this.db.query<Task>(`SELECT * FROM ${this.db.schema}.tasks WHERE owner=$1 AND id=$2`, [principal.owner, id])).rows[0];
    // Legacy tasks without a PA binding are only available to owner-scoped readers.
    if (!task || (scope === 'client' && (!task.input.paClient || task.input.paClient !== principal.clientId))) {
      throw new NotFound('Task is unavailable');
    }
    return this.visible(principal, task);
  }
  async cancel(principal: Principal, id: string): Promise<Task> {
    requireScope(principal, 'tasks:write'); z.uuid().parse(id);
    const task = await this.db.transaction(async client => {
      const table = `${this.db.schema}.tasks`;
      const existing = (await this.db.query<Task>(
        `SELECT * FROM ${table} WHERE owner=$1 AND id=$2 FOR UPDATE`,
        [principal.owner, id],
        client,
      )).rows[0];
      if ((!existing || existing.input.paClient !== principal.clientId) && await Access.taskClient(this.db, principal, client))
        throw new NotFound('Task is unavailable');
      if (!existing) throw new Conflict('Task is unavailable or already terminal');
      if (existing.input.paClient && existing.input.paClient !== principal.clientId) {
        throw new NotFound('Task belongs to the original client');
      }
      if (!['submitted', 'working', 'input-required'].includes(existing.state)) {
        throw new Conflict('Task is unavailable or already terminal');
      }
      const result = await this.db.query<Task & { wake: unknown }>(
        `UPDATE ${table} SET state='canceled',token=NULL,lease_until=NULL,updated_at=now()
          WHERE owner=$1 AND id=$2 AND state IN('submitted','working','input-required')
          RETURNING *, ${this.slotReleaseWake(existing)} AS wake`,
        [principal.owner, id],
        client,
      );
      if (!result.rows[0]) throw new Conflict('Task is unavailable or already terminal');
      const { wake: _, ...canceled } = result.rows[0];
      const continuation = canceled.input.placeContinuation;
      if (continuation) {
        const model = await this.metadata.get(canceled.release, client);
        await recordActionConfirmation(this.db, model, await Access.load(this.db, principal, client), canceled, client, continuation, 'canceled');
      }
      return canceled;
    });
    return this.visible(principal, task);
  }
  selectPlaces(principal: Principal, id: string, input: unknown): Promise<Task> {
    return this.continueTaskInput(principal, id, { kind: 'select', places: placeSelectionSchema.parse(input) });
  }
  amendPlace(principal: Principal, id: string, input: unknown): Promise<Task> {
    return this.continueTaskInput(principal, id, { kind: 'amend', amendment: placeAmendmentSchema.parse(input) });
  }
  answerInput(principal: Principal, id: string, input: unknown): Promise<Task> {
    return this.continueTaskInput(principal, id, taskInputAnswerSchema.parse(input));
  }
  async resumeInput(principal: Principal, task: Task, response: unknown, client: Sql) {
    const access = await Access.load(this.db, principal, client);
    if (access.taskClient && task.input.paClient !== access.taskClient) throw new NotFound('Task is unavailable');
    if (task.input.paClient && task.input.paClient !== principal.clientId)
      throw new NotFound('The Action input belongs to the original client');
    if (!task.result_permissions || !await access.canReturn(task.result_permissions, client))
      throw new Conflict('Task input permissions changed');
    const nextInput = applyLegacyActionInput(task, response);
    const continuation = task.input.placeContinuation;
    if (continuation) {
      const model = await this.metadata.get(task.release, client);
      await recordActionConfirmation(this.db, model, access, task, client, continuation, 'confirmed');
    }
    const changed = await this.db.query<Task>(`UPDATE ${this.db.schema}.tasks SET input=$2::jsonb,
      state='submitted',error=NULL,result=NULL,result_permissions=NULL,execution_step=execution_step+1,attempts=0,cooperative_refunds=0,
      available_at=clock_timestamp(),updated_at=clock_timestamp() WHERE id=$1 RETURNING *`,
      [task.id, JSON.stringify(nextInput)], client);
    await this.db.query("SELECT pg_notify('eigos_tasks','ready')", [], client);
    return changed.rows[0]!;
  }
  private async continueTaskInput(
    principal: Principal, id: string, response: unknown,
  ): Promise<Task> {
    requireScope(principal, 'tasks:write'); z.uuid().parse(id);
    return this.db.transaction(async client => {
      const table = `${this.db.schema}.tasks`;
      const task = (await this.db.query<Task>(`SELECT * FROM ${table} WHERE owner=$1 AND id=$2 AND state='input-required' FOR UPDATE`,
        [principal.owner, id], client)).rows[0];
      if (!task && await Access.taskClient(this.db, principal, client)) throw new NotFound('Task is unavailable');
      if (!task) throw new Conflict('The task is not waiting for input');
      const resumed = await this.resumeInput(principal, task, response, client);
      const pending = task.input.placeContinuation?.pending;
      if (pending) await this.db.query(`UPDATE ${this.db.schema}.pa_requests SET response=$2,response_digest=$3
        WHERE id=$1 AND response_digest IS NULL`, [pending.id, response, digest(response)], client);
      return resumed;
    });
  }
  async claim(lane?: 'scheduled' | 'interactive'): Promise<Task | undefined> {
    // Concurrent claimers can each advance this owner's turn once before its share fills.
    const maxClaimAttempts = Math.max(4, this.ownerSlots);
    const tryClaim = async () => {
      const skippedConversationTasks = new Set<string>();
      for (let attempt = 0; attempt < maxClaimAttempts; attempt++) {
        const task = await this.claimOnce(lane, skippedConversationTasks);
        if (task !== claimContended) {
          if (task || skippedConversationTasks.size === 0) return task;
          skippedConversationTasks.clear();
          continue;
        }
        // Start a fresh transaction so the rejected task and its owner no longer hold locks.
      }
      return undefined;
    };
    const claimed = await tryClaim();
    if (claimed) return claimed;
    if (this.backgroundReapers === 0 && (this.lastDeadLetterReapAt === 0 || performance.now() - this.lastDeadLetterReapAt >= this.deadLetterReapIntervalMs)) {
      const reaped = await this.reapDeadLetters(lane);
      if (reaped > 0) return tryClaim();
    }
    return undefined;
  }
  private async claimOnce(
    lane?: 'scheduled' | 'interactive',
    skippedIds?: Set<string>,
  ): Promise<Task | typeof claimContended | undefined> {
    const kind = lane === 'scheduled' ? ` AND ${scheduled}` : lane === 'interactive' ? ` AND NOT (${scheduled})` : '';
    const table = `${this.db.schema}.tasks`;
    const params: unknown[] = lane === 'scheduled' ? [] : [this.ownerSlots];
    const share = lane === 'scheduled' ? '' : ` AND ${withinShare(table)}`;
    let skipClause = '';
    if (skippedIds && skippedIds.size > 0) {
      params.push([...skippedIds]);
      skipClause = ` AND NOT (t.id = ANY($${params.length}::uuid[]))`;
    }
    if (!skippedIds?.size) {
      const hasDue = (await this.db.query(
        `SELECT 1 FROM ${table} t
          WHERE ((t.state='submitted' AND t.available_at<=now())
             OR (t.state='working' AND t.lease_until<now() AND t.attempts<t.max_attempts))${kind}
          LIMIT 1`,
      )).rows.length > 0;
      if (!hasDue) return undefined;
    }
    return this.db.transaction(async client => {
      // Owners take turns (06.2). Only interactive tasks are subject to the per-owner slot limit (06.1).
      const candidate = (await this.db.query<Pick<Task, 'id' | 'owner' | 'conversation_id'> & { scheduled: boolean; turn_served_at: string | null }>(
        `SELECT t.id,t.owner,t.conversation_id,(${scheduled}) AS scheduled,turn.served_at::text AS turn_served_at
        FROM ${table} t LEFT JOIN ${this.db.schema}.task_turns turn ON turn.owner=t.owner
        WHERE ((t.state='submitted' AND t.available_at<=now()) OR (t.state='working' AND t.lease_until<now() AND t.attempts<t.max_attempts))
          AND ${atHead(table)}${kind}${share}${skipClause}
        ORDER BY coalesce(turn.served_at,'-infinity'::timestamptz),t.available_at,t.created_at FOR UPDATE OF t SKIP LOCKED LIMIT 1`,
        params, client)).rows[0];
      if (!candidate) return undefined;
      if (!candidate.scheduled) {
        // Serialize interactive claims for the same owner across Workers, then recheck its share.
        await this.db.query('SELECT pg_advisory_xact_lock(hashtextextended($1,0))', [this.db.lockKey('task-owner-claim', candidate.owner)], client);
        const { rows: [current] } = await this.db.query<{ n: string; turn_served_at: string | null }>(
          `SELECT ${runningInteractive(table, '$1')}::text AS n, (SELECT served_at::text FROM ${this.db.schema}.task_turns
            WHERE owner=$1) AS turn_served_at`, [candidate.owner], client);
        // A concurrent claim may have filled this owner's share or moved it behind other waiting owners.
        if (Number(current!.n) >= this.ownerSlots || current!.turn_served_at !== candidate.turn_served_at) return claimContended;
      }
      if (candidate.conversation_id) {
        // A paused source retry can rejoin while another Worker is selecting a later batch.
        const key = this.db.lockKey('task-inbox-claim', candidate.owner, candidate.conversation_id);
        const lock = await this.db.query<{ acquired: boolean }>(
          'SELECT pg_try_advisory_xact_lock(hashtextextended($1,0)) AS acquired', [key], client);
        if (!lock.rows[0]!.acquired) {
          skippedIds?.add(candidate.id);
          return claimContended;
        }
      }
      // Recheck in a fresh statement after taking the conversation lock.
      const result = await this.db.query<Task>(`UPDATE ${table} t SET state='working',token=$2,
        lease_until=clock_timestamp()+interval '30 seconds',attempts=attempts+1,
        first_claimed_at=COALESCE(first_claimed_at,clock_timestamp()),updated_at=clock_timestamp()
        WHERE t.id=$1 AND ${atHead(table)} RETURNING t.*`, [candidate.id, randomUUID()], client);
      if (result.rows[0]) await this.db.query(`INSERT INTO ${this.db.schema}.task_turns(owner,served_at) VALUES($1,clock_timestamp())
        ON CONFLICT (owner) DO UPDATE SET served_at=excluded.served_at`, [candidate.owner], client);
      return result.rows[0];
    });
  }
  async nextInboxDelay() {
    const table = `${this.db.schema}.tasks`;
    // A full owner's ready inbox cannot run. Slot releases notify us, but lease expiry has no writer.
    // Only called after an empty claim. Already-due rows may be locked, so retry them at
    // 250 ms without taking locks here or delaying an earlier upcoming deadline.
    const result = await this.db.query<{ delay_ms: number }>(`
      SELECT GREATEST(10, LEAST(5000, MIN(CASE WHEN due<=now() THEN 250
        ELSE CEIL(EXTRACT(EPOCH FROM (due-now()))*1000) END)))::int AS delay_ms
      FROM (
        SELECT t.available_at AS due FROM ${table} t
        WHERE t.state='submitted' AND t.conversation_id IS NOT NULL
          AND t.available_at<now()+interval '5 seconds'
          AND ${headOfConversation(table)} AND ${withinShare(table)}
        UNION ALL
        SELECT t.lease_until FROM ${table} t
        WHERE t.state='working' AND NOT (${scheduled}) AND t.lease_until<now()+interval '5 seconds'
          AND (t.lease_until>=now() OR (t.attempts<t.max_attempts AND ${atHead(table)} AND ${withinShare(table)}))
      ) deadlines`, [this.ownerSlots]);
    return result.rows[0]!.delay_ms;
  }
  // Run in the releasing UPDATE. PostgreSQL delivers the wake only on commit.
  private slotReleaseWake(task: Task, advanceConversation = true) {
    const wake = "pg_notify('eigos_tasks','ready')";
    if (task.input.scheduledAction) return 'NULL';
    if (task.conversation_id && advanceConversation) return wake;
    if (task.state !== 'working') return 'NULL';
    // A regular task can hold the last slot. Avoid waking every worker when nobody is waiting.
    return `(SELECT ${wake} FROM ${this.db.schema}.tasks pending
      WHERE pending.owner=tasks.owner AND pending.id<>tasks.id
        AND ((pending.state='submitted' AND pending.conversation_id IS NOT NULL)
          OR (pending.state='working' AND pending.lease_until<now() AND pending.attempts<pending.max_attempts))
      LIMIT 1)`;
  }
  private leaseRow() {
    return `SELECT id, lease_until FROM ${this.db.schema}.tasks
      WHERE id=$1 AND owner=$2 AND token=$3 AND state='working'`;
  }
  async current(task: Task, client: Sql = this.db.pool, lock = false) {
    // A lock wait can outlast the lease. Check database time only after acquiring the row.
    const sql = lock
      ? `WITH locked AS MATERIALIZED (${this.leaseRow()} FOR UPDATE)
         SELECT 1 FROM locked WHERE lease_until>clock_timestamp()`
      : `SELECT 1 FROM (${this.leaseRow()}) AS candidate WHERE lease_until>clock_timestamp()`;
    const result = await this.db.query(sql, [task.id, task.owner, task.token], client);
    if (!result.rowCount) throw new Conflict('Task was canceled or its execution lease ended');
  }
  async renew(task: Task) {
    const result = await this.db.taskRenewalTransaction(client => this.db.query(
      `WITH locked AS MATERIALIZED (${this.leaseRow()} FOR NO KEY UPDATE)
       UPDATE ${this.db.schema}.tasks AS t SET lease_until=clock_timestamp()+interval '30 seconds'
       FROM locked WHERE t.id=locked.id AND locked.lease_until>clock_timestamp()`,
      [task.id, task.owner, task.token], client,
    ));
    if (!result.rowCount) throw new Conflict('Execution lease ended');
  }
  async defer(task:Task,until:string){
    if(!task.input.scheduledAction||Date.parse(until)<=Date.now()||Date.parse(until)>=Date.parse(task.input.scheduledAction.deadline))throw new Conflict('Invalid scheduled continuation');
    await this.db.transaction(async client=>{
      await this.current(task,client,true);
      await this.db.query(`UPDATE ${this.db.schema}.tasks SET state='submitted',available_at=$2,execution_step=execution_step+1,attempts=0,cooperative_refunds=0,token=NULL,lease_until=NULL,updated_at=now() WHERE id=$1`,[task.id,until],client);
      await this.db.query(`UPDATE ${this.db.schema}.scheduled_actions SET continue_at=NULL WHERE owner=$1 AND id=$2 AND task_id=$3`,[task.owner,task.input.scheduledAction!.scheduleId,task.id],client);
    });
  }
  /**
   * Puts a task back in the queue until `until`, as when its owner's budget for a provider is used up. It then runs again
   * from the start, as a task whose lease expired does; its Actions are idempotent by request.
   * When `refundAttempt` is true, the attempt increment from `claim()` is refunded
   * up to `maxCooperativeRefunds` (default 5) so rolling restarts do not exhaust the task's retry budget while still
   * preventing infinite abort loops.
   */
  async postpone(task: Task, until: string, options?: { refundAttempt?: boolean; maxCooperativeRefunds?: number }) {
    if (!Number.isFinite(Date.parse(until))) throw new Conflict('Invalid task retry time');
    const refundCap = options?.refundAttempt
      ? Math.max(0, Math.floor(options.maxCooperativeRefunds ?? DEFAULT_MAX_COOPERATIVE_REFUNDS))
      : undefined;
    return this.requeue(task, until, refundCap);
  }
  requeueAfterStop(task: Task) {
    // Immediate handoff uses the same database clock as claim(), even if the worker runs ahead.
    return this.requeue(task, null, DEFAULT_MAX_COOPERATIVE_REFUNDS);
  }
  private async requeue(task: Task, until: string | null, refundCap?: number) {
    await this.db.transaction(async client => {
      await this.current(task, client, true);
      if (refundCap !== undefined) {
        await this.db.query(
          `UPDATE ${this.db.schema}.tasks
           SET state='submitted',
               available_at=COALESCE($2::timestamptz,clock_timestamp()),
               attempts=CASE WHEN cooperative_refunds < $3 THEN GREATEST(0, attempts-1) ELSE attempts END,
               cooperative_refunds=CASE WHEN cooperative_refunds < $3 THEN cooperative_refunds+1 ELSE cooperative_refunds END,
               token=NULL,
               lease_until=NULL,
               updated_at=now()
           WHERE id=$1 RETURNING ${this.slotReleaseWake(task, false)}`,
          [task.id, until, refundCap], client,
        );
      } else {
        await this.db.query(
          `UPDATE ${this.db.schema}.tasks SET state='submitted',available_at=$2,token=NULL,lease_until=NULL,updated_at=now()
           WHERE id=$1 RETURNING ${this.slotReleaseWake(task, false)}`,
          [task.id, until], client,
        );
      }
    });
  }
  async finish(task: Task, state: 'completed' | 'failed' | 'input-required', result: unknown,
    error?: string, permissions: Requirement[] = [], pending?: ActionContinuation) {
    await this.db.transaction(async client => {
      await this.current(task, client, true);
      if (pending && !pending.pending) {
        const legacy = legacyActionInput(pending);
        if (legacy) {
          const id = randomUUID();
          const request = { ...legacy, actionRequestId: pending.requestId, legacy: true };
          await this.db.query(`INSERT INTO ${this.db.schema}.pa_requests(id,task_id,owner,request_key,request)
            VALUES($1,$2,$3,$4,$5)`, [id, task.id, task.owner, digest([pending.requestId, id]), request], client);
          pending = { ...pending, pending: { id, capability: legacy.capability, purpose: legacy.purpose } };
        }
      }
      const continuation = pending ?? task.input.placeContinuation;
      const access = result !== null || continuation
        ? await Access.load(this.db, taskPrincipal(task), client) : undefined;
      if (result !== null && !await access!.canReturn(permissions, client)) throw new Conflict('Result permissions changed');
      if (continuation && (state !== 'input-required' || pending)) {
        const model = await this.metadata.get(task.release, client);
        await recordActionConfirmation(this.db, model, access!, task, client, continuation, state === 'input-required' ? 'awaiting-input' : state);
      }
      await this.db.query(`UPDATE ${this.db.schema}.tasks SET state=$2,result=$3,error=$4,result_permissions=$5,token=NULL,
        lease_until=NULL,updated_at=clock_timestamp(),
        input=CASE WHEN $6::jsonb IS NULL THEN input-'placeContinuation'
          ELSE jsonb_set(input,'{placeContinuation}',$6::jsonb) END WHERE id=$1
          RETURNING ${this.slotReleaseWake(task, state !== 'input-required' || pending?.waitingFor === 'retry-source')}`,
        [task.id, state, result ?? null, error ?? null, JSON.stringify(permissions),
          pending ? JSON.stringify(actionContinuationSchema.parse(pending)) : null], client);
    });
  }
  async readSource<T>(task: Task, name: string, input: unknown, invoke: () => Promise<T>): Promise<T> {
    const fingerprint = digest(input);
    const prior = await this.db.transaction(async client => {
      await this.current(task, client, true);
      const row = await this.db.query(`SELECT state,input_digest,result,lease_token FROM ${this.db.schema}.source_calls WHERE task_id=$1 AND name=$2`, [task.id, name], client);
      if (row.rows[0]) {
        if (row.rows[0].input_digest !== fingerprint) throw new Conflict('Original source call has different input');
        if(row.rows[0].state==='completed')return { result: row.rows[0].result as T };
        const previous = row.rows[0];
        if (previous.state === 'failed') throw new SourceReadFailure('The original supplier read failed');
        // An interrupted read may be repeated by a new lease. External mutations use their own operation journal.
        const interrupted = previous.state === 'running' && previous.lease_token && previous.lease_token !== task.token;
        if (previous.state !== 'waiting_pa' && !interrupted) throw new Conflict('Original source call has an unresolved result');
        await this.db.query(`UPDATE ${this.db.schema}.source_calls SET state='running',lease_token=$3 WHERE task_id=$1 AND name=$2`, [task.id, name, task.token], client);
        return undefined;
      }
      await this.db.query(`INSERT INTO ${this.db.schema}.source_calls(task_id,name,state,input_digest,lease_token) VALUES($1,$2,'running',$3,$4)`, [task.id, name, fingerprint, task.token], client);
      return undefined;
    });
    if (prior) return prior.result;
    let result:T;
    try { result = await invoke(); }
    catch (error) {
      // PA reads and supplier failures are distinct. An explicit source retry
      // advances the execution step and gets a fresh read journal key.
      const state = error instanceof Clarification ? 'waiting_pa'
        : error instanceof SourceReadFailure ? 'failed' : undefined;
      if (state) await this.db.transaction(async client => {
        await this.current(task, client, true);
        await this.db.query(`UPDATE ${this.db.schema}.source_calls SET state=$4
          WHERE task_id=$1 AND name=$2 AND state='running' AND lease_token=$3`,
          [task.id, name, task.token, state], client);
      });
      throw error;
    }
    await this.db.transaction(async client => {
      await this.current(task, client, true);
      await this.db.query(`UPDATE ${this.db.schema}.source_calls SET state='completed',result=$3 WHERE task_id=$1 AND name=$2`, [task.id, name, result], client);
    });
    return result;
  }
}
