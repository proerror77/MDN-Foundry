import { AsyncLocalStorage } from 'node:async_hooks';
import { randomUUID } from 'node:crypto';
import { foundryEnv } from '../core/env-compat.js';
import { runtimeMetrics } from '../core/metrics.js';
import type { KernelOperation } from './kernel/routing.js';
import { profileDatabase } from '../core/database-profile.js';
import { Conflict, digest, PermissionDenied } from '../core/identity.js';
import type { Access } from './access.js';
import type { Database } from './database.js';
import type { PublishedOntology } from './metadata.js';
import type { Query } from './objects.js';
import type { Task } from './tasks.js';

export function queryUsageDdl(schema: string) {
  return `CREATE TABLE IF NOT EXISTS ${schema}.query_usage_v1 (
    operation_id uuid PRIMARY KEY,
    storage_id uuid NOT NULL,
    task_id uuid NOT NULL REFERENCES ${schema}.tasks(id),
    worker_run_id uuid NOT NULL,
    actor_owner text NOT NULL,
    release text NOT NULL,
    projection text NOT NULL,
    fingerprint text NOT NULL,
    logical_requests smallint NOT NULL DEFAULT 1 CHECK (logical_requests=1),
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    measured jsonb,
    CHECK ((finished_at IS NULL) = (measured IS NULL))
  )`;
}

export async function initializeQueryUsage(db: Database) {
  await db.query(queryUsageDdl(db.schema));
}

// Per-call telemetry is separate from the durable worker receipt below. A top-level
// read may never attempt the kernel or may fail after a successful kernel answer.
type ReadRoute = 'reference' | 'shadow' | 'served' | 'declined' | 'unavailable' | 'failed' | 'lost' | 'error';
const readRoute = new AsyncLocalStorage<{ route: ReadRoute } | null>();

export function markReadRoute(route: ReadRoute) {
  const state = readRoute.getStore();
  if (state) state.route = route;
}

/** Opt in with FOUNDRY_KERNEL_ROUTE_METRICS=true. Histogram counts are the denominator:
 * one sample per outer query, follow, evaluate or aggregate (one page per call).
 * Nested reference reads cannot overwrite their caller's outcome or add another sample. */
export function measureReadRoute<T>(operation: KernelOperation, read: () => Promise<T>): Promise<T> {
  const parent = readRoute.getStore();
  if (parent === null) return read();
  if (parent) return readRoute.run(null, read);
  if (foundryEnv('KERNEL_ROUTE_METRICS') !== 'true') return read();
  const state: { route: ReadRoute } = { route: 'reference' };
  return readRoute.run(state, async () => {
    const start = performance.now();
    let outcome = 'error';
    try {
      const result = await read();
      outcome = 'returned';
      return result;
    } finally {
      runtimeMetrics.kernelRouteDurationMs.observe(performance.now() - start, { operation, route: state.route, outcome });
    }
  });
}

type RouteOutcome = 'served' | 'fallback' | 'error';
const routing = new AsyncLocalStorage<Record<RouteOutcome, number>>();

/** Counts route decisions that reach kernelAnswer, including declines before any wire request. */
export function recordQueryUsageRoute(outcome: RouteOutcome) {
  const counters = routing.getStore();
  if (counters) counters[outcome]++;
}

type Operation = {
  id: string;
  taskId: string;
  workerRunId: string;
  actorOwner: string;
  release: string;
  projection: string;
  fingerprint: string;
};
type Measurement = {
  outcome: 'returned' | 'denied' | 'error';
  databaseCalls: number;
  databaseRoundTripMs: number;
  kernelRoutes: Record<RouteOutcome, number>;
};

function operationValues(operation: Operation) {
  return [operation.id, operation.taskId, operation.workerRunId, operation.actorOwner, operation.release,
    operation.projection, operation.fingerprint];
}

const operationKey = 'operation_id=$1 AND task_id=$2 AND worker_run_id=$3 AND actor_owner=$4';
const operationMatch = operationKey + ' AND release=$5 AND projection=$6 AND fingerprint=$7';

/** Journal a read before executing it. An admitted operation with no measurement represents unknown work. */
export async function beginQueryUsage(db: Database, operation: Operation, task: Task) {
  const result = await db.query(`INSERT INTO ${db.schema}.query_usage_v1
    (operation_id,task_id,worker_run_id,actor_owner,release,projection,fingerprint,storage_id)
    SELECT $1,id,$3,owner,release,$6,$7,(SELECT id FROM ${db.schema}.storage_identity WHERE singleton)
    FROM ${db.schema}.tasks
    WHERE id=$2 AND owner=$4 AND release=$5 AND token=$8 AND state='working' AND lease_until>clock_timestamp()
    FOR UPDATE
    ON CONFLICT (operation_id) DO NOTHING`, [...operationValues(operation), task.token]);
  if (result.rowCount) return;
  const previous = await db.query<{ matches: boolean; sealed: boolean }>(
    `SELECT release=$5 AND projection=$6 AND fingerprint=$7 AS matches,measured IS NOT NULL AS sealed
      FROM ${db.schema}.query_usage_v1 WHERE ${operationKey}`, operationValues(operation));
  const row = previous.rows[0];
  if (row?.matches) {
    throw new Conflict(row.sealed ? 'Query operation already completed' : 'Query operation outcome is unknown');
  }
  throw new Conflict(row ? 'Query operation already used with different input' : 'Query operation could not be admitted');
}

/** Replaying the exact terminal measurement is a no-op, including after an ambiguous database acknowledgement. */
export async function sealQueryUsage(db: Database, operation: Operation, measured: Measurement) {
  const values = [...operationValues(operation), JSON.stringify(measured)];
  try {
    const result = await db.query(`UPDATE ${db.schema}.query_usage_v1 SET measured=$8::jsonb,finished_at=clock_timestamp()
      WHERE ${operationMatch} AND measured IS NULL`, values);
    if (result.rowCount) return;
  } catch (error) {
    // A committed UPDATE may have lost its acknowledgement. Only an exact primary readback establishes success.
    if (await hasMeasurement(db, values)) return;
    throw error;
  }
  if (!await hasMeasurement(db, values)) throw new Conflict('Query usage receipt conflicts with the recorded operation');
}

async function hasMeasurement(db: Database, values: string[]) {
  const result = await db.query(`SELECT 1 FROM ${db.schema}.query_usage_v1
    WHERE ${operationMatch} AND measured=$8::jsonb`, values);
  return result.rowCount === 1;
}

export async function measureQueryUsage<T>(db: Database, task: Task, workerRunId: string, access: Access,
  model: PublishedOntology, query: Query, read: () => Promise<T>): Promise<T> {
  const operation: Operation = {
    id: randomUUID(), taskId: task.id, workerRunId, actorOwner: access.actorOwner, release: model.release,
    projection: model.projection,
    fingerprint: digest(['query_ontology', query, [...access.readableScopes].sort()]),
  };
  await db.withOwner(access.actorOwner, () => beginQueryUsage(db, operation, task));
  const kernelRoutes = { served: 0, fallback: 0, error: 0 };
  const { execution, measured } = await profileDatabase(async profile => {
    const execution = await routing.run(kernelRoutes, async () => {
      try { return { outcome: 'returned', value: await read() } as const; }
      catch (error) { return { outcome: error instanceof PermissionDenied ? 'denied' : 'error', error } as const; }
    });
    const measured: Measurement = {
      outcome: execution.outcome, databaseCalls: profile.statements,
      databaseRoundTripMs: profile.durationMs, kernelRoutes: { ...kernelRoutes },
    };
    return { execution, measured };
  });
  await db.withOwner(access.actorOwner, () => sealQueryUsage(db, operation, measured));
  if (execution.outcome !== 'returned') throw execution.error;
  return execution.value;
}
