import { AsyncLocalStorage } from 'node:async_hooks';
import { Conflict, digest } from '../core/identity.js';
import { Database, type Sql } from './database.js';
import { PermissionDenied, type Requirement } from './access.js';
import type { Objects } from './objects.js';
import { ActionWriteBudgets, ProviderBudgets, ProviderResilience, type ProviderResiliencePermit } from './provider-budgets.js';

type Reader = Pick<Objects, 'access' | 'read'>;

export interface ActiveProviderResilienceScope {
  provider: string;
  resilience: ProviderResilience;
  permitHeld: boolean;
  sourcePermit?: { owner: string; permit: ProviderResiliencePermit; busy: boolean };
  signal?: AbortSignal;
}

export const activeProviderResilienceScope = new AsyncLocalStorage<ActiveProviderResilienceScope>();

export async function withProviderPermit<T>(
  resilience: ProviderResilience,
  permit: ProviderResiliencePermit,
  owner: string,
  signal: AbortSignal,
  run: () => Promise<T>,
): Promise<T> {
  const scope: ActiveProviderResilienceScope = {
    provider: permit.provider, resilience, permitHeld: resilience.hasPolicy(permit.provider),
    sourcePermit: { owner, permit, busy: false }, signal,
  };
  try {
    return await activeProviderResilienceScope.run(scope, run);
  } finally {
    // A scheduled continuation may retain the async scope after the call ends.
    scope.permitHeld = false;
    delete scope.sourcePermit;
  }
}

export interface ExternalOperationsOptions {
  provider?: string;
  resilience?: ProviderResilience;
  budgets?: ProviderBudgets;
}

export interface ExternalOperationCallOptions {
  provider?: string;
  signal?: AbortSignal;
  operation?: string;
}

const observing = new AsyncLocalStorage<boolean>();
/** Observation Actions may reconcile an existing operation, but cannot claim a new supplier mutation. */
export function withoutExternalDispatch<T>(operation:()=>Promise<T>):Promise<T>{
  return observing.run(true,operation);
}
export function isObservingExternalOperations(): boolean {
  return Boolean(observing.getStore());
}
export class UnknownExternalOperation extends Conflict {}
/** Provider mutations are recorded before dispatch. A lost response is an
 * unresolved original operation, never permission to submit another order. */
export class ExternalOperations {
  private readonly writeBudgets: ActionWriteBudgets;
  private readonly defaultProvider?: string;
  private readonly resilience?: ProviderResilience;
  private readonly defaultResilience: ProviderResilience;
  private readonly budgets?: ProviderBudgets;

  constructor(private readonly db: Database, options?: ExternalOperationsOptions) {
    this.writeBudgets = new ActionWriteBudgets(db);
    this.defaultProvider = options?.provider;
    this.resilience = options?.resilience;
    this.defaultResilience = new ProviderResilience(undefined, { db });
    this.budgets = options?.budgets;
  }

  private resolveResilience(callOptions?: ExternalOperationCallOptions) {
    const scope = activeProviderResilienceScope.getStore();
    const provider = callOptions?.provider ?? this.defaultProvider ?? scope?.provider;
    const resilience = this.resilience ?? scope?.resilience ?? this.defaultResilience;
    const signal = callOptions?.signal ?? scope?.signal;
    const inheritedPermit = Boolean(
      provider && scope?.permitHeld && scope.provider === provider && scope.resilience === resilience,
    );
    return { provider, resilience, signal, inheritedPermit };
  }
  async inspect(owner: string, key: string, client?: Sql) {
    const row = (
      await this.db.query(
        `SELECT state,created_at,updated_at FROM ${this.db.schema}.external_operations WHERE owner=$1 AND operation_key=$2`,
        [owner, key], client,
      )
    ).rows[0];
    return row ? { state: row.state, createdAt: row.created_at, updatedAt: row.updated_at } : null;
  }
  private async original(owner: string, key: string, scope: unknown, reader?: Reader) {
    const row = (
      await this.db.query(`SELECT * FROM ${this.db.schema}.external_operations WHERE owner=$1 AND operation_key=$2`, [
        owner,
        key,
      ])
    ).rows[0];
    if (!row) return;
    if (row.scope_digest !== digest(scope)) throw new Conflict('External operation key is bound to different input');
    const requirements = row.requirements as Requirement[];
    if (!Array.isArray(requirements))
      throw new PermissionDenied('Original operation permission evidence is unavailable');
    if (requirements.length) {
      if (!reader || reader.access.principal.owner !== owner || !(await reader.access.canReturn(requirements)))
        throw new PermissionDenied('Original operation data permissions changed');
      for (const requirement of requirements)
        reader.access.require(requirement.ontology, requirement.permission, requirement.resource, true);
      const rows = new Map(
        requirements.flatMap((requirement) =>
          requirement.row
            ? [
                [
                  JSON.stringify([requirement.row.type, requirement.row.id]),
                  { type: requirement.row.type, id: requirement.row.id },
                ] as const,
              ]
            : [],
        ),
      );
      for (const ref of rows.values()) await reader.read(ref);
    }
    return row;
  }
  async recover<T>(owner: string, key: string, scope: unknown, reader?: Reader): Promise<T | undefined> {
    const row = await this.original(owner, key, scope, reader);
    if (!row) return;
    if (row.state !== 'confirmed')
      throw new UnknownExternalOperation(
        'The original external operation may have been dispatched; reconcile it before any further submission',
      );
    return row.result as T;
  }
  /** Promote an existing dispatch only with independent evidence for the original request. */
  async reconcile<T>(
    owner: string,
    key: string,
    scope: unknown,
    guard: (client: Sql) => Promise<void>,
    readback: () => Promise<T | undefined>,
    reader?: Reader,
    options?: ExternalOperationCallOptions,
  ): Promise<T | undefined> {
    const row = await this.original(owner, key, scope, reader);
    if (!row) return;
    if (row.state === 'confirmed') return row.result as T;
    const { provider, resilience, signal, inheritedPermit } = this.resolveResilience(options);
    const executeReadback = async () => {
      if (provider && !inheritedPermit && this.budgets) {
        await this.budgets.take(owner, provider);
        signal?.throwIfAborted();
      }
      return readback();
    };
    const result = provider && !inheritedPermit
      ? await resilience.execute(
          provider,
          { owner, allowReadReconcile: true, operation: options?.operation ?? 'external_operation.reconcile' },
          () => executeReadback(),
          signal,
        )
      : await executeReadback();
    if (result === undefined) return;
    const updated = await this.db.transaction(async client => {
      await guard(client);
      return this.db.query(
        `UPDATE ${this.db.schema}.external_operations SET state='confirmed',result=$3,updated_at=now()
          WHERE owner=$1 AND operation_key=$2 AND scope_digest=$4 AND state IN ('dispatched','unknown')
          RETURNING result`,
        [owner, key, result, digest(scope)], client,
      );
    });
    return updated.rowCount ? result : this.recover<T>(owner, key, scope, reader);
  }
  async run<T>(
    owner: string,
    key: string,
    scope: unknown,
    guard: (client: Sql) => Promise<void>,
    invoke: () => Promise<T>,
    reader?: Reader,
    origin?: { requestId?: string; taskId?: string },
    options?: ExternalOperationCallOptions,
  ): Promise<T> {
    const previous = await this.recover<T>(owner, key, scope, reader);
    if (previous !== undefined) return previous;
    const { provider, resilience, signal, inheritedPermit } = this.resolveResilience(options);
    // Admit bulkhead concurrency & circuit breaker BEFORE persisting `dispatched` state so a rejected call never orphans an operation.
    const permit = provider && !inheritedPermit && resilience.hasPolicy(provider)
      ? (resilience.isDistributed
          ? await resilience.acquireAsync(provider, { owner, operation: options?.operation ?? 'external_operation.run' })
          : resilience.acquire(provider, { owner, operation: options?.operation ?? 'external_operation.run' }))
      : undefined;
    try {
      if (provider && !inheritedPermit && this.budgets) {
        try {
          await this.budgets.take(owner, provider);
          signal?.throwIfAborted();
        } catch (error) {
          permit?.recordNeutral();
          throw error;
        }
      }
      try {
        await this.db.transaction(async (client) => {
          await guard(client);
          await this.claimDispatch(client, owner, key, scope, reader, origin);
        });
      } catch (error) {
        permit?.recordNeutral();
        throw error;
      }
      try {
        const result = await invoke();
        permit?.recordSuccess();
        // Preserve provider success even if task cancellation or a later graph
        // commit fails. Recovery can project the same receipt without dispatch.
        const updated = await this.db.query(
          `UPDATE ${this.db.schema}.external_operations SET state='confirmed',result=$3,updated_at=now()
            WHERE owner=$1 AND operation_key=$2 AND scope_digest=$4 AND state='dispatched' RETURNING result`,
          [owner, key, result, digest(scope)],
        );
        if (updated.rowCount) return result;
        const recovered = await this.recover<T>(owner, key, scope, reader);
        if (recovered === undefined) throw new UnknownExternalOperation('The original dispatch record is unavailable');
        return recovered;
      } catch (error) {
        permit?.recordError(error, signal);
        await this.db
          .query(
            `UPDATE ${this.db.schema}.external_operations SET state='unknown',updated_at=now() WHERE owner=$1 AND operation_key=$2 AND state='dispatched'`,
            [owner, key],
          )
          .catch(() => {});
        throw new UnknownExternalOperation(
          'The original external operation has an unresolved result; automatic resubmission is disabled',
          { cause: error },
        );
      }
    } finally {
      if (permit?.releaseAsync) {
        await permit.releaseAsync();
      } else {
        permit?.release();
      }
    }
  }
  /** Claim an external operation in the same transaction that makes it dispatchable. */
  async claimDispatch(
    client: Sql, owner: string, key: string, scope: unknown,
    reader?: Reader, origin?: { requestId?: string; taskId?: string },
  ) {
    if(observing.getStore())throw new PermissionDenied('An observation cannot dispatch a supplier mutation');
    const claimed = await this.db.query(
      `INSERT INTO ${this.db.schema}.external_operations(owner,operation_key,scope_digest,state,requirements,request_id,task_id)
        VALUES($1,$2,$3,'dispatched',$4,$5,$6) ON CONFLICT DO NOTHING RETURNING operation_key`,
      [owner, key, digest(scope), JSON.stringify(reader?.access.dataRequirements() ?? []), origin?.requestId ?? null, origin?.taskId ?? null],
      client,
    );
    if (!claimed.rowCount)
      throw new UnknownExternalOperation('Original external operation already exists; inspect it without resubmitting');
    // The claim and the charge commit together. A replay, permission failure or exhausted burst cannot spend a token.
    await this.writeBudgets.take(owner, client);
  }
}
