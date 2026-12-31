import { developmentSandboxEnabled } from '../core/sandbox-mode.js';
import { foundryEnv } from '../core/env-compat.js';
import { commitWatermarksSql } from './commit-watermarks.js';
import { flushFunctionInvocations } from './function-invocations.js';
import { AsyncLocalStorage } from 'node:async_hooks';
import { setTimeout as delay } from 'node:timers/promises';
import { activeProfiles, chargeProfiles, profileDatabase, type DatabaseProfile } from '../core/database-profile.js';
import { recordOperationEvent } from '../core/operation-timing.js';
import { digest } from '../core/identity.js';
import pg, { type PoolClient, type QueryResultRow } from 'pg';
import { implementationDigest } from './implementation.js';
import { memberCollaborationOrgPrefixes } from './organizations.js';

// pg-pool removes its idle error listener while a client is checked out. A server timeout
// between statements then emits 'error' on the client without a pending query to reject.
function guardTransactionClient(client: PoolClient) {
  let disconnect: Error | undefined;
  let rollbackFailed = false;
  const onError = (error: Error) => { disconnect ??= error; };
  client.on('error', onError);
  return {
    assertConnected() {
      if (disconnect) throw disconnect;
    },
    async abort(error: unknown, rollback: () => Promise<unknown>): Promise<never> {
      if (disconnect) throw disconnect;
      try { await rollback(); } catch { rollbackFailed = true; }
      throw error;
    },
    release() {
      client.removeListener('error', onError);
      client.release(disconnect !== undefined || rollbackFailed);
    },
  };
}

export interface OwnerSessionOptions {
  memberAccess?: boolean;
  memberCollabPrefixes?: readonly string[];
  ontology?: string;
}

interface OwnerSessionState {
  owner: string;
  memberAccess: boolean;
  memberCollabPrefixes: readonly string[];
  ontology?: string;
}

export type Sql = Pick<pg.Pool, 'query'> | Pick<PoolClient, 'query'>;
/** Thrown inside an object-scoped commit whose conflicts object locks cannot bound; the commit reruns exclusively. */
export class ExclusiveScopeRequired extends Error {
  constructor(readonly reason: string) { super(`Object-scoped commit needs the exclusive edit lock: ${reason}`); }
}
interface ObjectScope { held: Map<string, 'shared' | 'exclusive'>; escalated?: string }
/**
 * Object locks one object-scoped transaction may hold. Advisory locks share PostgreSQL's lock table with every
 * session, so a larger commit takes the exclusive owner lock instead of exhausting it.
 */
export const objectLockBudget = 128;
/** Tables whose rows object locks protect; statements on them must come from code that took those locks. */
const ontologyData = /\.(?:objects|object_unique_keys|links|source_values|object_edits|edit_history|scenario_objects|scenario_links)\b/;

/** Connections a process keeps to PostgreSQL. A Worker needs about one per slot and two more. */
const poolSize = () => Math.min(100, Math.max(2, Number(foundryEnv('DB_POOL_MAX') ?? 8) || 8));
/** Session default lock_timeout (ms) so write transactions avoid an extra SET LOCAL lock_timeout round trip. */
const defaultLockTimeoutMs = () => Math.max(100, Number(foundryEnv('DB_LOCK_TIMEOUT_MS') ?? 2000) || 2000);
const DEFAULT_WATERMARK_TTL_MS = 30_000;
const MAX_WATERMARK_ENTRIES = 4096;
const REPLICA_IDENTITY_TTL_MS = 60_000;
const GLOBAL_WATERMARK_KEY = '\0global';
const WRITE_STATEMENT = /\b(?:INSERT|UPDATE|DELETE|MERGE|TRUNCATE|CREATE|ALTER|DROP|COPY)\b/i;
const COMMIT_MUTATION_TABLE = /\b(?:edit_history|link_history|change_commits|objects|links|source_values|object_edits)\b/i;
const INTROSPECTION_MUTATION_TABLE = /\b(?:solution_installations|pipeline_definitions|object_rules|releases|ontology)\b/i;
const SECURITY_MUTATION_TABLE = /\b(?:resource_grants|client_clearances|on_behalf_of_clients|property_security|object_policies|security_memberships|ontology_resource_projects|accounts|organizations|organization_members|security_epoch)\b/i;
const REPEATABLE_READ_STATEMENT = /\bSET\s+TRANSACTION\s+ISOLATION\s+LEVEL\s+REPEATABLE\s+READ\b/i;
const TRANSACTION_END_OR_DYNAMIC = /\b(?:COMMIT|BEGIN|ABORT|START\s+TRANSACTION|PREPARE\s+TRANSACTION|CALL)\b|\bROLLBACK\b(?!\s+(?:WORK\s+|TRANSACTION\s+)?TO\b)|\bDO\s+(?:LANGUAGE\s+\S+\s+)?(?:\$|')|\bISOLATION\s+LEVEL\s+READ\s+(?:COMMITTED|UNCOMMITTED)\b/i;
const SAVEPOINT_OR_EPOCH_BUMP = /\b(?:SAVEPOINT|ROLLBACK|bump_security_epoch)\b/i;

function parseLsn(lsn: string): bigint {
  const slash = lsn.indexOf('/');
  if (slash <= 0) return 0n;
  try {
    return (BigInt('0x' + lsn.slice(0, slash)) << 32n) | BigInt('0x' + lsn.slice(slash + 1));
  } catch {
    return 0n;
  }
}

function maxLsn(a: string | undefined, b: string | undefined): string | undefined {
  if (!a) return b;
  if (!b) return a;
  return parseLsn(a) >= parseLsn(b) ? a : b;
}

export type ReadReplicaConsistency = 'strong' | 'causal';

export {
  computeOntologyRuntimeId,
  computeOntologyRuntimeIds,
  resolveRuntimeId,
  type OntologyImplementationDigestMapInput,
  type OntologyRuntimeIdMapInput,
  type OntologyRuntimeIdOptions,
  type OntologyRuntimeIdsInput,
  type RuntimeIdSource,
} from './runtime-id.js';
import {
  computeOntologyRuntimeId,
  computeOntologyRuntimeIds,
  isOntologyRuntimeIdOptions,
  type OntologyRuntimeIdsInput,
} from './runtime-id.js';

export interface ReadQueryOptions {
  /**
   * Read-replica freshness guarantee:
   * - `'strong'` (default): obtains the primary's current WAL LSN (`pg_current_wal_lsn()`) before
   *   routing to `queryPool`, preserving cross-process freshness across Worker and Gateway instances.
   * - `'causal'`: explicit opt-in that avoids per-read primary LSN probes by tracking in-process
   *   per-owner write watermarks (plus any caller-supplied `minLsn`).
   */
  consistency?: ReadReplicaConsistency;
  minLsn?: string;
}

const defaultReadReplicaConsistency = (): ReadReplicaConsistency =>
  foundryEnv('READ_REPLICA_CONSISTENCY') === 'causal' ? 'causal' : 'strong';

export class Database {
  readonly pool: pg.Pool;
  private taskRenewalPool?: pg.Pool;
  readonly schema: string;
  readonly queryPool?: pg.Pool;
  queries = 0;
  private readonly ownerContext = new AsyncLocalStorage<OwnerSessionState>();
  private readonly transactionOwners = new WeakMap<Sql, OwnerSessionState>();
  private readonly transactionMutated = new WeakSet<Sql>();
  private readonly transactionTouchedOwners = new WeakMap<Sql, Set<string>>();
  private readonly transactionSecurity = new WeakMap<Sql, { id: number; repeatableRead: boolean; securityVersion: number }>();
  private nextTransactionId = 1;
  private readonly editLocks = new WeakMap<Sql, { since: number; profiles: readonly DatabaseProfile[] }>();
  private readonly sharedEditLocks = new WeakSet<Sql>();
  private readonly objectScopes = new WeakMap<Sql, ObjectScope>();
  /**
   * The last statement queued on each dedicated connection. A connection runs one statement at a time, so callers that
   * issue several at once on a transaction (derived-property enrichment does) take turns here, in call order as pg's
   * own queue ordered them, instead of calling `client.query` while it is busy, which pg 8 deprecates and pg 9 rejects.
   */
  private readonly connectionTurns = new WeakMap<Sql, Promise<void>>();
  private readonly connectionAliases = new WeakMap<Sql, Sql>();
  private readonly objectAccess = new AsyncLocalStorage<true>();
  private readonly objectLockReportMs = Number(foundryEnv('OBJECT_LOCK_REPORT_MS') ?? 0);
  private readonly connectionString: string;
  private readonly rawSchema: string;
  private storageIdentityId?: string;
  private storageIdentityPending?: Promise<string>;
  private primaryFreshnessNext?: Promise<{ id: string; position: string }>;
  private primaryFreshnessInFlight?: Promise<{ id: string; position: string }>;
  private primaryLsnNext?: Promise<string | undefined>;
  private primaryLsnInFlight?: Promise<string | undefined>;
  private readonly verifiedReplicaClients = new WeakMap<PoolClient, { id: string; verifiedAt: number }>();
  private readonly writeWatermarks = new Map<string, { position: string | null; expiresAt: number }>();
  private readonly transactionCommitMutated = new WeakSet<Sql>();
  private readonly transactionIntrospectionMutated = new WeakSet<Sql>();
  private commitWatermarkWriteSeq = 0;
  private introspectionWriteSeq = 0;
  private syncedCommitWriteSeq = -1;
  private readonly commitWatermarks = new Map<string, number>();
  private readonly seededCommitScopes = new Set<string>();
  private commitListener?: pg.Client;
  private commitListenerReady = false;
  private commitListenerConnecting?: Promise<boolean>;
  private commitListenerSyncNext?: Promise<boolean>;
  private commitListenerSyncInFlight?: Promise<boolean>;
  private closed = false;
  private readonly ontologyRuntimeIdMap = new Map<string, string>();
  constructor(connectionString: string, schema = 'eigos', readonly runtimeId = implementationDigest(),
    queryConnectionString?: string, readonly ownerIsolation = foundryEnv('ENFORCE_OWNER_RLS') === 'true',
    readonly sandboxEnabled = developmentSandboxEnabled(),
    readonly readReplicaConsistency: ReadReplicaConsistency = defaultReadReplicaConsistency(),
    ontologyRuntimeIds?: OntologyRuntimeIdsInput) {
    if (!/^(?:foundry|eigos)(?:_[a-z0-9]+)*$/.test(schema)) throw new Error('Invalid schema');
    if (ontologyRuntimeIds) {
      this.registerOntologyRuntimeIds(ontologyRuntimeIds);
    }
    this.connectionString = connectionString;
    this.rawSchema = schema;
    this.schema = `"${schema}"`;
    // Each process sizes its own pool (runtime budget 06.3): EIGOS_DB_POOL_MAX, 8 by default.
    this.pool = this.primaryPool(poolSize());
    if (queryConnectionString) {
      this.queryPool = new pg.Pool({connectionString:queryConnectionString,max:8,connectionTimeoutMillis:1000,statement_timeout:10000,options:'-c default_transaction_read_only=on'});
      this.queryPool.on('error',()=>{});
    }
  }
  private primaryPool(max: number, idleTimeoutMillis = 10_000) {
    // Session lock_timeout matches the 2s write-transaction budget so transaction() needs no extra SET LOCAL RTT.
    const pool = new pg.Pool({
      connectionString: this.connectionString, max, idleTimeoutMillis,
      connectionTimeoutMillis: 5000, statement_timeout: 10000, lock_timeout: defaultLockTimeoutMs(),
    });
    pool.on('error', error => process.stderr.write(`PostgreSQL connection error: ${error.name}\n`));
    return pool;
  }
  /** Snapshot of configured per-ontology runtimeIds (empty when only the host default `runtimeId` is used). */
  get ontologyRuntimeIds(): ReadonlyMap<string, string> {
    return new Map(this.ontologyRuntimeIdMap);
  }
  /** Resolves the active runtimeId for `ontologyId`, falling back to the host `runtimeId` when unconfigured. */
  runtimeIdForOntology(ontologyId?: string): string {
    if (!ontologyId) return this.runtimeId;
    return this.ontologyRuntimeIdMap.get(ontologyId) ?? this.runtimeId;
  }
  /** Registers an explicit runtimeId for one co-hosted ontology. */
  setOntologyRuntimeId(ontologyId: string, runtimeId: string): void {
    const id = ontologyId.trim();
    const rtid = runtimeId.trim();
    if (!id) throw new Error('Ontology ID must be a non-empty string');
    if (!rtid) throw new Error(`Runtime ID for ontology "${id}" must be a non-empty string`);
    this.ontologyRuntimeIdMap.set(id, rtid);
  }
  /** Computes and registers the runtimeId for one co-hosted ontology from its implementation SHA-256 and engine core digest. */
  setOntologyImplementationDigest(
    ontologyId: string,
    implementationSha256: string | null,
    engineCoreDigest = implementationDigest(),
  ): string {
    const rtid = computeOntologyRuntimeId(engineCoreDigest, implementationSha256);
    this.setOntologyRuntimeId(ontologyId, rtid);
    return rtid;
  }
  /** Registers one or more per-ontology runtimeIds or implementation digests. */
  registerOntologyRuntimeIds(input: OntologyRuntimeIdsInput, defaultEngineCoreDigest?: string): void {
    if (input instanceof Map) {
      for (const [ontologyId, rtid] of input.entries()) {
        this.setOntologyRuntimeId(ontologyId, rtid);
      }
      return;
    }
    if (isOntologyRuntimeIdOptions(input)) {
      if (input.implementationDigests) {
        const core = input.engineCoreDigest ?? defaultEngineCoreDigest ?? implementationDigest();
        for (const [ontologyId, rtid] of Object.entries(computeOntologyRuntimeIds(core, input.implementationDigests))) {
          this.setOntologyRuntimeId(ontologyId, rtid);
        }
      }
      if (input.ontologyRuntimeIds) {
        const entries = input.ontologyRuntimeIds instanceof Map
          ? [...input.ontologyRuntimeIds.entries()]
          : Object.entries(input.ontologyRuntimeIds);
        for (const [ontologyId, rtid] of entries) {
          this.setOntologyRuntimeId(ontologyId, rtid);
        }
      }
      return;
    }
    for (const [ontologyId, rtid] of Object.entries(input)) {
      this.setOntologyRuntimeId(ontologyId, rtid);
    }
  }
  /** Routes statements issued through a wrapped transaction handle onto the underlying connection's turn queue. */
  aliasConnection(wrapper: Sql, underlying: Sql): void {
    this.connectionAliases.set(wrapper, this.connectionAliases.get(underlying) ?? underlying);
  }
  /** Runs `statement` when the statements queued before it on a dedicated connection are done; pools run it at once. */
  private onConnection<T>(client: Sql, statement: () => Promise<T>): Promise<T> {
    if (client === this.pool || client === this.queryPool || client instanceof pg.Pool) return statement();
    const connection = this.connectionAliases.get(client) ?? client;
    const turn = (this.connectionTurns.get(connection) ?? Promise.resolve()).then(statement);
    this.connectionTurns.set(connection, turn.then(() => undefined, () => undefined));
    return turn;
  }
  async query<T extends QueryResultRow = QueryResultRow>(text: string, values: unknown[] = [], client: Sql = this.pool): Promise<pg.QueryResult<T>> {
    if (this.ownerIsolation && client === this.pool && this.ownerContext.getStore()) {
      return this.transaction(connection => this.query<T>(text, values, connection));
    }
    if (this.objectScopes.has(client) && !this.objectAccess.getStore() && ontologyData.test(text))
      this.requireExclusive(client, 'unlocked Ontology data statement');
    const rawWrite = WRITE_STATEMENT.test(text);
    const isWrite = Boolean(this.queryPool) && rawWrite;
    const isCommitMutation = rawWrite && COMMIT_MUTATION_TABLE.test(text);
    const isIntrospectionMutation = rawWrite && INTROSPECTION_MUTATION_TABLE.test(text);
    if (client !== this.pool && client !== this.queryPool) {
      if (isWrite) this.transactionMutated.add(client);
      if (isCommitMutation) this.transactionCommitMutated.add(client);
      if (isIntrospectionMutation) this.transactionIntrospectionMutated.add(client);
    }
    const txSecurity = client !== this.pool && client !== this.queryPool ? this.transactionSecurity.get(client) : undefined;
    const endsOrDynamicTx = Boolean(txSecurity && TRANSACTION_END_OR_DYNAMIC.test(text));
    if (txSecurity) {
      if (endsOrDynamicTx) {
        txSecurity.repeatableRead = false;
        txSecurity.securityVersion++;
      } else if ((WRITE_STATEMENT.test(text) && SECURITY_MUTATION_TABLE.test(text)) || SAVEPOINT_OR_EPOCH_BUMP.test(text)) {
        txSecurity.securityVersion++;
      }
    }
    this.queries++;
    const profiles = activeProfiles(), started = performance.now();
    try {
      const result = await this.onConnection(client, () => client.query<T>(text, values));
      if (txSecurity && !endsOrDynamicTx && REPEATABLE_READ_STATEMENT.test(text)) {
        txSecurity.repeatableRead = true;
      }
      if (isWrite && client === this.pool) {
        this.recordWriteWatermark(null, this.ownerIsolation ? this.ownerContext.getStore()?.owner : undefined);
      }
      if (isCommitMutation && client === this.pool) {
        this.commitWatermarkWriteSeq++;
        this.introspectionWriteSeq++;
      } else if (isIntrospectionMutation && client === this.pool) {
        this.introspectionWriteSeq++;
      }
      return result;
    }
    catch (error) {
      if ((error as { code?: unknown } | null)?.code === '55P03') chargeProfiles(profiles, 'lockTimeouts', 1);
      throw error;
    } finally {
      chargeProfiles(profiles, 'statements', 1);
      chargeProfiles(profiles, 'durationMs', performance.now() - started);
    }
  }
  /** Times acquiring the Ontology edit locks and how long the transaction then holds them. */
  async acquireEditLocks(client: Sql, acquire: () => Promise<void>) {
    const profiles = activeProfiles(), started = performance.now();
    try { await acquire(); }
    finally { chargeProfiles(profiles, 'editLockWaitMs', performance.now() - started); }
    if (client !== this.pool && client !== this.queryPool && !this.editLocks.has(client))
      this.editLocks.set(client, { since: performance.now(), profiles });
  }
  lockKey(namespace: string, ...parts: string[]): string {
    return JSON.stringify([this.schema, namespace, ...parts]);
  }
  private ownerSessionSql(session: OwnerSessionState): string {
    const parts = [
      `SET LOCAL eigos.owner TO ${pg.escapeLiteral(session.owner)}`,
      `SET LOCAL eigos.member_access TO ${pg.escapeLiteral(session.memberAccess ? 'true' : '')}`,
      `SET LOCAL eigos.member_collab_prefixes TO ${pg.escapeLiteral(JSON.stringify(session.memberCollabPrefixes))}`,
      `SET LOCAL eigos.ontology TO ${pg.escapeLiteral(session.ontology ?? '')}`,
    ];
    return parts.join('; ');
  }
  private resolveOwnerSession(owner: string, options?: OwnerSessionOptions): OwnerSessionState {
    const outer = this.ownerContext.getStore();
    const inheritOuter = Boolean(outer && outer.owner === owner && options === undefined);
    const memberAccess = inheritOuter ? outer!.memberAccess : Boolean(options?.memberAccess);
    const memberCollabPrefixes = inheritOuter
      ? outer!.memberCollabPrefixes
      : (options?.memberCollabPrefixes ? [...options.memberCollabPrefixes] : [...memberCollaborationOrgPrefixes()]);
    const ontology = inheritOuter ? outer!.ontology : options?.ontology;
    return { owner, memberAccess, memberCollabPrefixes, ...(ontology ? { ontology } : {}) };
  }
  withOwner<T>(owner: string, operation: () => T, options?: OwnerSessionOptions): T {
    if (!this.ownerIsolation) return operation();
    return this.ownerContext.run(this.resolveOwnerSession(owner, options), operation);
  }
  /**
   * Whether row security lets this context read the owner's rows: owner isolation is off, or the operation runs in
   * the owner's context. Readers that bypass row security, such as the query kernel, answer only where this holds.
   */
  readsAsOwner(owner: string) { return !this.ownerIsolation || this.ownerContext.getStore()?.owner === owner; }
  private recordTouchedOwner(client: Sql, owner: string) {
    if (!owner) return;
    let touched = this.transactionTouchedOwners.get(client);
    if (!touched) {
      touched = new Set();
      this.transactionTouchedOwners.set(client, touched);
    }
    touched.add(owner);
  }
  recordTouchedScope(client: Sql, owner: string) {
    if (!this.ownerIsolation) return;
    const actor = this.ownerContext.getStore()?.owner;
    this.recordTouchedOwner(client, actor && actor !== owner ? GLOBAL_WATERMARK_KEY : owner);
  }
  async setOwner(client: Sql, owner: string, options?: OwnerSessionOptions) {
    if (!this.ownerIsolation) return;
    if (client === this.pool || client === this.queryPool) throw new Error('Owner context requires a database transaction');
    const prior = this.transactionOwners.get(client);
    const session: OwnerSessionState = options
      ? this.resolveOwnerSession(owner, options)
      : (prior && prior.owner === owner
        ? prior
        : {
          owner,
          memberAccess: Boolean(owner !== '' && this.ownerContext.getStore()?.owner === owner && this.ownerContext.getStore()?.memberAccess),
          memberCollabPrefixes: [...memberCollaborationOrgPrefixes()],
          ...(this.ownerContext.getStore()?.owner === owner && this.ownerContext.getStore()?.ontology
            ? { ontology: this.ownerContext.getStore()!.ontology }
            : {}),
        });
    await this.query(this.ownerSessionSql(session), [], client);
    this.transactionOwners.set(client, session);
    this.recordTouchedOwner(client, owner);
  }
  async withTransactionOwner<T>(client: Sql, owner: string, operation: () => Promise<T>, options?: OwnerSessionOptions): Promise<T> {
    if (!this.ownerIsolation) return operation();
    const prior = this.transactionOwners.get(client);
    const next = this.resolveOwnerSession(owner, options);
    const same = Boolean(
      prior
      && prior.owner === next.owner
      && prior.memberAccess === next.memberAccess
      && (prior.ontology ?? '') === (next.ontology ?? '')
      && JSON.stringify(prior.memberCollabPrefixes) === JSON.stringify(next.memberCollabPrefixes),
    );
    if (same) return operation();
    await this.query(this.ownerSessionSql(next), [], client);
    this.transactionOwners.set(client, next);
    this.recordTouchedOwner(client, next.owner);
    const restore = async () => {
      const target: OwnerSessionState = prior ?? {
        owner: '',
        memberAccess: false,
        memberCollabPrefixes: [...memberCollaborationOrgPrefixes()],
      };
      await this.query(this.ownerSessionSql(target), [], client);
      if (prior) this.transactionOwners.set(client, prior);
      else this.transactionOwners.delete(client);
    };
    let result: T;
    try { result = await operation(); }
    catch (error) {
      await restore().catch(() => {});
      throw error;
    }
    await restore();
    return result;
  }
  measureQueries<T>(operation: (count: () => number) => Promise<T>) {
    return profileDatabase(profile => operation(() => profile.statements));
  }
  /** Whether this transaction shares the owner's Ontology edit lock because it locks the objects it touches. */
  sharesEditLocks(client: Sql) { return this.sharedEditLocks.has(client); }
  /** Object locks one object-scoped transaction may hold before it reruns with the exclusive owner lock. */
  get objectLockBudget() { return objectLockBudget; }
  /** Whether this transaction locks the objects it touches instead of the whole owner. */
  objectScoped(client: Sql) { return this.objectScopes.has(client); }
  /** Runs Ontology data statements that the caller has covered with object locks. */
  withObjectAccess<T>(run: () => T): T { return this.objectAccess.run(true, run); }
  /**
   * In an object-scoped transaction, abandons the attempt because an operation's conflicts cannot be bounded
   * by object locks; the transaction then reruns with the exclusive owner lock. Elsewhere it does nothing.
   */
  requireExclusive(client: Sql, reason: string) {
    const scope = this.objectScopes.get(client);
    if (!scope) return;
    scope.escalated ??= reason;
    throw new ExclusiveScopeRequired(reason);
  }
  /** Takes shared or exclusive locks on object keys for the rest of an object-scoped transaction, in key order. */
  async lockObjects(client: Sql, keys: readonly string[], mode: 'shared' | 'exclusive') {
    const scope = this.objectScopes.get(client);
    if (!scope) return;
    const needed = [...new Set(keys)].filter(key => {
      const held = scope.held.get(key);
      return !held || mode === 'exclusive' && held === 'shared';
    }).sort();
    if (!needed.length) return;
    if (scope.held.size + needed.filter(key => !scope.held.has(key)).length > objectLockBudget)
      this.requireExclusive(client, 'object lock budget');
    const lock = mode === 'exclusive' ? 'pg_advisory_xact_lock' : 'pg_advisory_xact_lock_shared';
    if (Number.isFinite(this.objectLockReportMs) && this.objectLockReportMs > 0) {
      // The dependent CTEs place the timestamps on either side of one PostgreSQL lock acquisition.
      // The lateral query follows the sorted inputs and keeps all of the locks in the original transaction.
      const { rows } = await this.query<{ key: string; wait_ms: number }>(`SELECT key, wait_ms
        FROM unnest($1::text[]) AS keys(key)
        CROSS JOIN LATERAL (
          WITH started AS MATERIALIZED (SELECT clock_timestamp() AS at, keys.key AS lock_key),
               acquired AS MATERIALIZED (SELECT at, ${lock}(hashtextextended(lock_key,0)) FROM started)
          SELECT 1000 * EXTRACT(EPOCH FROM clock_timestamp() - at)::double precision AS wait_ms FROM acquired
        ) wait WHERE wait_ms >= $2`, [needed, this.objectLockReportMs], client);
      for (const row of rows)
        recordOperationEvent('object_lock_wait', { objectKey: digest(row.key), mode, waitMs: Math.round(row.wait_ms) });
    } else {
      await this.query(`SELECT ${lock}(hashtextextended(key,0)) FROM unnest($1::text[]) AS keys(key)`, [needed], client);
    }
    for (const key of needed) scope.held.set(key, mode);
  }
  /**
   * Runs an Action commit that locks only what it touches: the owner's edit lock is shared, every object it reads
   * is locked shared and every object it writes, or whose relationships it changes, exclusively, until COMMIT.
   * Commits on unrelated objects therefore proceed in parallel without depending on predicate locks. A set query,
   * an unlocked Ontology data statement or a deadlock reruns the commit once with the exclusive owner lock, which
   * never overlaps shared holders; the escalation also applies when the commit code caught it.
   */
  async objectScopedTransaction<T>(action: (client: PoolClient) => Promise<T>, operation?: string): Promise<T> {
    const profiles = activeProfiles();
    try {
      return await this.transaction(async client => {
        const scope: ObjectScope = { held: new Map() };
        this.objectScopes.set(client, scope);
        this.sharedEditLocks.add(client);
        try {
          const result = await action(client);
          if (scope.escalated) throw new ExclusiveScopeRequired(scope.escalated);
          return result;
        } catch (error) {
          if (scope.escalated && !(error instanceof ExclusiveScopeRequired)) throw new ExclusiveScopeRequired(scope.escalated);
          throw error;
        } finally {
          this.objectScopes.delete(client);
          this.sharedEditLocks.delete(client);
        }
      });
    } catch (error) {
      const code = (error as { code?: unknown } | null)?.code;
      const reason = error instanceof ExclusiveScopeRequired ? error.reason : code === '40P01' ? 'deadlock' : undefined;
      if (!reason) throw error;
      chargeProfiles(profiles, 'commitFallbacks', 1);
      recordOperationEvent('commit_fallback', { operation, reason, code: typeof code === 'string' ? code : undefined });
      await delay(Math.random() * 5);
      return this.transaction(action);
    }
  }
  /**
   * Reruns a write transaction that timed out waiting for a lock, after a growing backoff, until `signal` ends
   * or 30 seconds pass. Contention then queues the work instead of failing it at the 2-second lock_timeout; each
   * attempt still releases its connection while it backs off.
   */
  async waitForLocks<T>(run: () => Promise<T>, signal: AbortSignal): Promise<T> {
    const deadline = AbortSignal.any([signal, AbortSignal.timeout(30_000)]);
    for (let attempt = 1; ; attempt++) {
      try { return await run(); }
      catch (error) {
        if ((error as { code?: unknown } | null)?.code !== '55P03' || deadline.aborted) throw error;
        await delay(Math.min(1000, 50 * 2 ** attempt) * (0.5 + Math.random() / 2), undefined, { signal: deadline }).catch(() => { throw error; });
      }
    }
  }
  /** Records a causal write watermark for read-replica routing (bounded LRU with TTL). */
  recordWriteWatermark(position: string | null, owner?: string, ttlMs = DEFAULT_WATERMARK_TTL_MS) {
    const key = owner ?? GLOBAL_WATERMARK_KEY;
    const now = Date.now();
    const expiresAt = now + Math.max(1, ttlMs);
    const existing = this.writeWatermarks.get(key);
    let nextPosition: string | null;
    if (existing && existing.expiresAt > now) {
      nextPosition = position === null || existing.position === null ? null : maxLsn(existing.position, position)!;
    } else {
      nextPosition = position;
    }
    this.writeWatermarks.delete(key);
    this.writeWatermarks.set(key, { position: nextPosition, expiresAt });
    while (this.writeWatermarks.size > MAX_WATERMARK_ENTRIES) {
      const oldest = this.writeWatermarks.keys().next().value;
      if (oldest === undefined) break;
      this.writeWatermarks.delete(oldest);
    }
  }
  private readActiveWatermark(key: string, now: number): { position: string | null; expiresAt: number } | undefined {
    const entry = this.writeWatermarks.get(key);
    if (!entry) return undefined;
    if (entry.expiresAt <= now) {
      this.writeWatermarks.delete(key);
      return undefined;
    }
    return entry;
  }
  private resolvePendingWatermark(key: string, original: { position: string | null; expiresAt: number }, position: string) {
    const current = this.writeWatermarks.get(key);
    if (current === original && current.position === null) {
      current.position = position;
    }
  }
  private clearSatisfiedWatermarks(satisfiedLsn: string, owner?: string) {
    const satisfied = parseLsn(satisfiedLsn);
    const keys = owner ? [owner, GLOBAL_WATERMARK_KEY] : [GLOBAL_WATERMARK_KEY];
    for (const key of keys) {
      const entry = this.writeWatermarks.get(key);
      if (entry && entry.position !== null && parseLsn(entry.position) <= satisfied) {
        this.writeWatermarks.delete(key);
      }
    }
  }
  private async queryPrimaryMetadata<T extends QueryResultRow>(text: string): Promise<pg.QueryResult<T>> {
    this.queries++;
    const profiles = activeProfiles(), started = performance.now();
    try {
      return await this.pool.query<T>(text);
    } finally {
      chargeProfiles(profiles, 'statements', 1);
      chargeProfiles(profiles, 'durationMs', performance.now() - started);
    }
  }
  private async getStorageIdentityId(): Promise<string> {
    if (this.storageIdentityId) return this.storageIdentityId;
    if (!this.storageIdentityPending) {
      this.storageIdentityPending = (async () => {
        const row = (await this.queryPrimaryMetadata<{ id: string }>(`SELECT id::text AS id FROM ${this.schema}.storage_identity WHERE singleton=true`)).rows[0];
        if (!row?.id) throw new Error('Storage identity is unavailable');
        this.storageIdentityId = row.id;
        return row.id;
      })().finally(() => { this.storageIdentityPending = undefined; });
    }
    return this.storageIdentityPending;
  }
  private getPrimaryFreshness(): Promise<{ id: string; position: string }> {
    if (!this.primaryFreshnessNext) {
      this.primaryFreshnessNext = (async () => {
        await Promise.resolve();
        this.primaryFreshnessNext = undefined;
        if (this.primaryFreshnessInFlight) {
          await this.primaryFreshnessInFlight.catch(() => {});
        }
        const active = (async () => {
          if (this.storageIdentityId) {
            const row = (await this.queryPrimaryMetadata<{ position: string }>('SELECT pg_current_wal_lsn()::text AS position')).rows[0];
            if (!row?.position) throw new Error('Storage identity is unavailable');
            return { id: this.storageIdentityId, position: row.position };
          }
          const row = (await this.queryPrimaryMetadata<{ id: string; position: string }>(
            `SELECT id::text AS id, pg_current_wal_lsn()::text AS position FROM ${this.schema}.storage_identity WHERE singleton=true`,
          )).rows[0];
          if (!row?.id || !row?.position) throw new Error('Storage identity is unavailable');
          this.storageIdentityId = row.id;
          return row;
        })().finally(() => {
          if (this.primaryFreshnessInFlight === active) {
            this.primaryFreshnessInFlight = undefined;
          }
        });
        this.primaryFreshnessInFlight = active;
        return active;
      })();
    }
    return this.primaryFreshnessNext;
  }
  private probePrimaryLsn(): Promise<string | undefined> {
    if (this.primaryFreshnessNext) {
      return this.primaryFreshnessNext.then(r => r.position);
    }
    if (!this.primaryLsnNext) {
      this.primaryLsnNext = (async () => {
        await Promise.resolve();
        this.primaryLsnNext = undefined;
        if (this.primaryFreshnessInFlight) {
          await this.primaryFreshnessInFlight.catch(() => {});
        }
        if (this.primaryLsnInFlight) {
          await this.primaryLsnInFlight.catch(() => {});
        }
        const active = this.queryPrimaryMetadata<{ position: string }>('SELECT pg_current_wal_lsn()::text AS position')
          .then(res => res.rows[0]?.position)
          .finally(() => {
            if (this.primaryLsnInFlight === active) {
              this.primaryLsnInFlight = undefined;
            }
          });
        this.primaryLsnInFlight = active;
        return active;
      })();
    }
    return this.primaryLsnNext;
  }
  private ensureCommitListener(): Promise<boolean> {
    if (this.closed) return Promise.resolve(false);
    if (this.commitListenerReady && this.commitListener) return Promise.resolve(true);
    if (this.commitListenerConnecting) return this.commitListenerConnecting;
    this.commitListenerConnecting = (async () => {
      const client = new pg.Client({ connectionString: this.connectionString, connectionTimeoutMillis: 2000 });
      const dropListener = () => {
        if (this.commitListener === client) {
          this.commitListener = undefined;
          this.commitListenerReady = false;
          this.seededCommitScopes.clear();
        }
      };
      client.on('error', dropListener);
      client.on('end', dropListener);
      client.on('notification', msg => {
        if (msg.channel !== 'eigos_change_commits' || !msg.payload) return;
        try {
          const parsed = JSON.parse(msg.payload) as { schema?: string; owner?: string; commit?: number | string };
          if (parsed.schema === this.rawSchema && typeof parsed.owner === 'string') {
            const seq = Number(parsed.commit);
            if (Number.isFinite(seq)) {
              const prev = this.commitWatermarks.get(parsed.owner) ?? 0;
              if (seq > prev) this.commitWatermarks.set(parsed.owner, seq);
            }
          }
        } catch {
          // Ignore malformed external NOTIFY payloads.
        }
      });
      try {
        await client.connect();
        if (this.closed) {
          await client.end().catch(() => {});
          return false;
        }
        await client.query('LISTEN eigos_change_commits');
        const rel = `${this.schema}.change_commits`;
        const trig = (await client.query<{ active: boolean }>(
          `SELECT EXISTS (
             SELECT 1 FROM pg_catalog.pg_trigger
             WHERE tgrelid = pg_catalog.to_regclass($1)
               AND tgname = 'eigos_notify_change_commit'
               AND NOT tgisinternal
           ) AS active`,
          [rel],
        )).rows[0];
        if (!trig?.active || this.closed) {
          await client.end().catch(() => {});
          return false;
        }
        (client as unknown as { connection?: { stream?: { unref?: () => void } } }).connection?.stream?.unref?.();
        this.commitListener = client;
        this.commitListenerReady = true;
        return true;
      } catch {
        await client.end().catch(() => {});
        return false;
      } finally {
        this.commitListenerConnecting = undefined;
      }
    })();
    return this.commitListenerConnecting;
  }
  /**
   * Synchronizes the persistent `eigos_change_commits` listener socket via an O(1) `SELECT 1` barrier
   * (serializing concurrent callers onto at most one in-flight flush) so queued `NOTIFY` frames are
   * processed before reading `this.commitWatermarks` without scanning `change_commits`.
   */
  private syncCommitListener(): Promise<boolean> {
    if (!this.commitListenerReady || !this.commitListener || this.closed) return Promise.resolve(false);
    if (!this.commitListenerSyncNext) {
      this.commitListenerSyncNext = (async () => {
        await Promise.resolve();
        if (this.commitListenerSyncInFlight) {
          await this.commitListenerSyncInFlight.catch(() => {});
        }
        this.commitListenerSyncNext = undefined;
        const client = this.commitListener;
        if (!this.commitListenerReady || !client || this.closed) return false;
        const stream = (client as unknown as { connection?: { stream?: { ref?: () => void; unref?: () => void } } }).connection?.stream;
        let active!: Promise<boolean>;
        active = (async () => {
          stream?.ref?.();
          try {
            await client.query('SELECT 1');
            return true;
          } catch {
            if (this.commitListener === client) {
              this.commitListener = undefined;
              this.commitListenerReady = false;
              this.seededCommitScopes.clear();
            }
            return false;
          } finally {
            stream?.unref?.();
            if (this.commitListenerSyncInFlight === active) {
              this.commitListenerSyncInFlight = undefined;
            }
          }
        })();
        this.commitListenerSyncInFlight = active;
        return active;
      })();
    }
    return this.commitListenerSyncNext;
  }
  /** Monotonic local sequence bumped on writes to introspection-backed tables or object/link commits. */
  get introspectionMutationSeq(): number {
    return this.introspectionWriteSeq;
  }
  async getCommitWatermarks(scopes: readonly string[]): Promise<Record<string, number>> {
    if (!scopes.length) return {};
    const live = await this.ensureCommitListener();
    if (live && this.syncedCommitWriteSeq === this.commitWatermarkWriteSeq && scopes.every(s => this.seededCommitScopes.has(s))) {
      if (await this.syncCommitListener()) {
        const cached: Record<string, number> = {};
        for (const s of scopes) cached[s] = this.commitWatermarks.get(s) ?? 0;
        return cached;
      }
    }
    const writeSeqBefore = this.commitWatermarkWriteSeq;
    const fresh: Record<string, number> = {};
    if (scopes.length === 1) {
      const { rows: [row] } = await this.query<{ commit: string }>(
        `SELECT coalesce(max(commit_seq),0)::text AS commit FROM ${this.schema}.change_commits WHERE owner=$1`,
        [scopes[0]],
      );
      fresh[scopes[0]!] = Number(row?.commit ?? 0);
    } else {
      const { rows } = await this.query<{ owner: string; commit: string }>(
        `SELECT owner, c::text AS commit FROM (${commitWatermarksSql(this.schema)}) mc`,
        [scopes],
      );
      for (const r of rows) fresh[r.owner] = Number(r.commit);
    }
    if (live) {
      for (const s of scopes) {
        const val = Math.max(this.commitWatermarks.get(s) ?? 0, fresh[s] ?? 0);
        this.commitWatermarks.set(s, val);
        fresh[s] = val;
      }
      if (this.commitWatermarkWriteSeq === writeSeqBefore) {
        for (const s of scopes) this.seededCommitScopes.add(s);
        this.syncedCommitWriteSeq = writeSeqBefore;
      }
    }
    const out: Record<string, number> = {};
    for (const s of scopes) out[s] = fresh[s] ?? 0;
    return out;
  }
  /** Snapshot-invariant state for an open managed transaction, or undefined for pools/unmanaged clients. */
  transactionSecuritySnapshot(client?: Sql): { id: number; repeatableRead: boolean; securityVersion: number } | undefined {
    if (!client || client === this.pool || client === this.queryPool) return undefined;
    const state = this.transactionSecurity.get(client);
    return state ? { id: state.id, repeatableRead: state.repeatableRead, securityVersion: state.securityVersion } : undefined;
  }
  async transaction<T>(action: (client: PoolClient) => Promise<T>): Promise<T> {
    return this.runTransaction(this.pool, action);
  }
  /** One lazy primary connection per Database, shared across tasks and kept warm between 10s renewals. */
  async taskRenewalTransaction<T>(action: (client: PoolClient) => Promise<T>): Promise<T> {
    if (this.closed) throw new Error('Database is closed');
    return this.runTransaction(this.taskRenewalPool ??= this.primaryPool(1, 30_000), action);
  }
  private async runTransaction<T>(pool: pg.Pool, action: (client: PoolClient) => Promise<T>): Promise<T> {
    const client = await pool.connect();
    const guard = guardTransactionClient(client);
    try {
      const session = this.ownerIsolation ? this.ownerContext.getStore() : undefined;
      if (session) {
        await this.query(`BEGIN; ${this.ownerSessionSql(session)}`, [], client);
        this.transactionOwners.set(client, session);
        this.recordTouchedOwner(client, session.owner);
      } else {
        await this.query('BEGIN', [], client);
      }
      this.transactionSecurity.set(client, { id: this.nextTransactionId++, repeatableRead: false, securityVersion: 0 });
      guard.assertConnected();
      const result = await action(client);
      guard.assertConnected();
      if (this.queryPool && this.transactionMutated.has(client)) {
        const committed = await this.query<{ position: string }>('COMMIT; SELECT pg_current_wal_lsn()::text AS position', [], client);
        const results = Array.isArray(committed) ? committed : [committed];
        const position = results.at(-1)?.rows?.[0]?.position ?? null;
        const owners = this.transactionTouchedOwners.get(client);
        if (owners && owners.size > 0) {
          for (const touched of owners) this.recordWriteWatermark(position, touched);
        } else {
          this.recordWriteWatermark(position, undefined);
        }
      } else {
        await this.query('COMMIT', [], client);
      }
      if (this.transactionCommitMutated.has(client)) {
        this.commitWatermarkWriteSeq++;
        this.introspectionWriteSeq++;
      } else if (this.transactionIntrospectionMutated.has(client)) {
        this.introspectionWriteSeq++;
      }
      return result;
    } catch (error) {
      // After the statements already queued on this connection, so none of them runs outside the transaction.
      return await guard.abort(error, () => this.onConnection(client, () => client.query('ROLLBACK')));
    } finally {
      const held = this.editLocks.get(client);
      if (held) {
        chargeProfiles(held.profiles, 'editLockHoldMs', performance.now() - held.since);
        this.editLocks.delete(client);
      }
      this.transactionSecurity.delete(client);
      this.transactionMutated.delete(client);
      this.transactionCommitMutated.delete(client);
      this.transactionIntrospectionMutated.delete(client);
      this.transactionTouchedOwners.delete(client);
      this.transactionOwners.delete(client);
      guard.release();
    }
  }
  private async readTransaction<T extends QueryResultRow>(pool: pg.Pool, text: string, values: unknown[], authority?: { id: string; position?: string }): Promise<{ result?: pg.QueryResult<T>; fallback?: 'identity_mismatch' | 'replica_lag' }> {
    const connection = await pool.connect();
    const guard = guardTransactionClient(connection);
    try {
      const session = this.ownerIsolation ? this.ownerContext.getStore() : undefined;
      if (session) {
        await connection.query(`BEGIN READ ONLY; ${this.ownerSessionSql(session)}`);
        this.transactionOwners.set(connection, session);
      } else {
        await connection.query('BEGIN READ ONLY');
      }
      if (authority) {
        const verified = this.verifiedReplicaClients.get(connection);
        const now = Date.now();
        const identityFresh = Boolean(verified && verified.id === authority.id && now - verified.verifiedAt < REPLICA_IDENTITY_TTL_MS);
        if (authority.position) {
          if (identityFresh) {
            const replica = (await connection.query<{ current: boolean }>(
              `SELECT NOT pg_is_in_recovery() OR pg_last_wal_replay_lsn()>=$1::pg_lsn AS current`,
              [authority.position],
            )).rows[0];
            if (!replica?.current) {
              await connection.query('ROLLBACK');
              return { fallback: 'replica_lag' };
            }
          } else {
            const replica = (await connection.query<{ id: string; current: boolean }>(
              `SELECT id::text AS id, NOT pg_is_in_recovery() OR pg_last_wal_replay_lsn()>=$1::pg_lsn AS current FROM ${this.schema}.storage_identity`,
              [authority.position],
            )).rows[0];
            if (replica?.id !== authority.id || !replica.current) {
              const fallback = replica?.id !== authority.id ? 'identity_mismatch' : 'replica_lag';
              if (replica?.id !== authority.id) this.verifiedReplicaClients.delete(connection);
              await connection.query('ROLLBACK');
              return { fallback };
            }
            this.verifiedReplicaClients.set(connection, { id: replica.id, verifiedAt: now });
          }
        } else if (!identityFresh) {
          const replica = (await connection.query<{ id: string }>(
            `SELECT id::text AS id FROM ${this.schema}.storage_identity`,
          )).rows[0];
          if (replica?.id !== authority.id) {
            this.verifiedReplicaClients.delete(connection);
            await connection.query('ROLLBACK');
            return { fallback: 'identity_mismatch' };
          }
          this.verifiedReplicaClients.set(connection, { id: replica.id, verifiedAt: now });
        }
      }
      guard.assertConnected();
      const result = await this.query<T>(text, values, connection);
      guard.assertConnected();
      await connection.query('COMMIT');
      return { result };
    } catch (error) {
      return await guard.abort(error, () => connection.query('ROLLBACK'));
    } finally {
      this.transactionOwners.delete(connection);
      guard.release();
    }
  }
  async readQuery<T extends QueryResultRow = QueryResultRow>(text: string, values: unknown[] = [], client: Sql = this.pool, options?: ReadQueryOptions) {
    if (!this.queryPool || client !== this.pool) return this.query<T>(text, values, client);
    const consistency = options?.consistency ?? this.readReplicaConsistency;
    const owner = this.ownerIsolation ? this.ownerContext.getStore()?.owner : undefined;
    let expectedId: string;
    let requiredLsn: string | undefined = options?.minLsn;

    if (consistency === 'strong') {
      // Default cross-process freshness barrier: read primary's current WAL LSN so writes committed by
      // other processes (e.g. Worker -> Gateway) are always observed or safely fall back to primary.
      const primary = await this.getPrimaryFreshness();
      expectedId = primary.id;
      requiredLsn = maxLsn(primary.position, requiredLsn);
    } else {
      // Explicit opt-in causal mode: avoids per-read primary LSN probes using cached storage_identity
      // plus bounded in-process per-owner write watermarks (and any caller-supplied minLsn).
      expectedId = await this.getStorageIdentityId();
      const now = Date.now();
      const ownerEntry = owner ? this.readActiveWatermark(owner, now) : undefined;
      const globalEntry = this.readActiveWatermark(GLOBAL_WATERMARK_KEY, now);
      if ((ownerEntry && ownerEntry.position === null) || (globalEntry && globalEntry.position === null)) {
        const current = await this.probePrimaryLsn();
        if (current) {
          if (ownerEntry && ownerEntry.position === null && owner) this.resolvePendingWatermark(owner, ownerEntry, current);
          if (globalEntry && globalEntry.position === null) this.resolvePendingWatermark(GLOBAL_WATERMARK_KEY, globalEntry, current);
          requiredLsn = maxLsn(requiredLsn, current);
        }
      }
      requiredLsn = maxLsn(requiredLsn, maxLsn(ownerEntry?.position ?? undefined, globalEntry?.position ?? undefined));
    }

    let fallbackReason: 'identity_mismatch' | 'replica_lag' | 'replica_error' = 'replica_error';
    try {
      const attempt = await this.readTransaction<T>(this.queryPool, text, values, { id: expectedId, position: requiredLsn });
      if (attempt.result) {
        if (requiredLsn) this.clearSatisfiedWatermarks(requiredLsn, owner);
        return attempt.result;
      }
      fallbackReason = attempt.fallback ?? 'replica_lag';
    } catch (error) {
      if ((error as { code?: string }).code === '25006') throw error;
      fallbackReason = 'replica_error';
      // A pooler may ignore startup options. Both paths use explicit read-only transactions.
    }
    recordOperationEvent('read_replica_fallback', { reason: fallbackReason });
    return (await this.readTransaction<T>(this.pool, text, values)).result!;
  }
  async close() {
    this.closed = true;
    this.commitListenerReady = false;
    this.seededCommitScopes.clear();
    this.commitWatermarks.clear();
    this.primaryFreshnessNext = undefined;
    this.primaryFreshnessInFlight = undefined;
    this.primaryLsnNext = undefined;
    this.primaryLsnInFlight = undefined;
    this.commitListenerSyncNext = undefined;
    this.commitListenerSyncInFlight = undefined;
    const listener = this.commitListener;
    this.commitListener = undefined;
    if (listener) await listener.end().catch(() => {});
    this.writeWatermarks.clear();
    this.storageIdentityId = undefined;
    await flushFunctionInvocations(this);
    await this.taskRenewalPool?.end();
    await this.queryPool?.end();
    await this.pool.end();
  }

  // Other repositories load this class from the built engine and call this method.
  // Import at call time to keep schema owners out of the static dependency graph.
  async initialize() {
    const { initializeDatabase } = await import('./schema.js');
    await initializeDatabase(this);
  }
}
