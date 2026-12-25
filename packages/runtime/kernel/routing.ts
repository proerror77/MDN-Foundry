import { unprofiled } from '../../core/database-profile.js';
import { canonical } from '../../core/identity.js';
import { foundryEnv } from '../../core/env-compat.js';
import { runtimeMetrics } from '../../core/metrics.js';
import { recordOperationEvent } from '../../core/operation-timing.js';
import type { ObjectData } from '../../ontology/schema.js';
import type { Access } from '../access.js';
import type { Database } from '../database.js';
import type { PublishedOntology } from '../metadata.js';
import { markReadRoute, recordQueryUsageRoute } from '../query-usage.js';
import { KernelFailed, type KernelClient } from './client.js';
import { defaultKernels, kernelMode, type KernelMode, type KernelRegistry } from './registry.js';

/**
 * How Object Sets and queries use the query kernel: routing, shadow comparisons and kernel cursors, shared by
 * `ObjectSets` and `Objects.query`.
 */

/** Where evaluations find their kernels: the process's registry, or a stand-in for one. */
export type KernelSource = Pick<KernelRegistry, 'kernelFor'> & Partial<Pick<KernelRegistry, 'reload' | 'lost' | 'invalidateProjection'>>;
/** How an evaluation uses the query kernel: its mode and where it finds its kernels. */
export type KernelUse = { mode: KernelMode; registry: KernelSource };
/** The process's kernel use, from EIGOS_KERNEL and the process's kernels. */
export const defaultKernelUse = (): KernelUse => ({ mode: kernelMode(), registry: defaultKernels() });

/** A kernel cursor: the evaluation it continues, where the next page starts, and the members it was computed over. */
export type KernelCursor = { identity: string; offset: number; membership: string };
export const encodeKernelCursor = (cursor: KernelCursor) => Buffer.from(JSON.stringify({ kernel: cursor })).toString('base64url');
export function kernelCursor(cursor: string): KernelCursor | undefined {
  try {
    const value = (JSON.parse(Buffer.from(cursor, 'base64url').toString()) as { kernel?: Partial<KernelCursor> }).kernel;
    return value && typeof value.identity === 'string' && Number.isInteger(value.offset) && value.offset! >= 0 && typeof value.membership === 'string'
      ? value as KernelCursor : undefined;
  } catch { return undefined; }
}
/** Where a reference cursor's page starts. */
export function referenceOffset(cursor: string) {
  try { return Math.max(0, Number((JSON.parse(Buffer.from(cursor, 'base64url').toString()) as { offset?: number }).offset) || 0); }
  catch { return 0; }
}

/** Runs an operation with a fork of the principal's access in its own egress scope, and reports what it recorded. */
async function isolated<T>(access: Access, operation: (fork: Access) => Promise<T>) {
  const fork = await access.fork();
  const measured = await fork.measureEgress(() => operation(fork));
  return { result: measured.result, classification: measured.classification, requirements: measured.requirements, markings: fork.readMarkingsSnapshot() };
}
type Recorded = Awaited<ReturnType<typeof isolated<unknown>>>;
/** Ontology values of objects: a missing value and null are the same value. */
export const ontologyValues = (items: readonly ObjectData[]) => items.map(item => ({ ref: item.ref, revision: item.revision,
  properties: Object.fromEntries(Object.entries(item.properties).filter(([, value]) => value !== null && value !== undefined)) }));
/**
 * How the kernel's answer differs from the reference's, or undefined: the results; the rows, markings and classification
 * recorded; and the type-level dependencies, of which the kernel may record more (it checks types while planning, also
 * for inputs that turn out empty).
 */
function shadowMismatch(expected: Recorded, actual: Recorded): string | undefined {
  if (canonical(expected.result) !== canonical(actual.result)) return 'result';
  const rows = (recorded: Recorded) => recorded.requirements.flatMap(item => item.row ? [item.row.type + '/' + item.row.id] : []).sort();
  if (canonical(rows(expected)) !== canonical(rows(actual))) return 'row dependencies';
  if (canonical(expected.markings) !== canonical(actual.markings)) return 'read markings';
  if (canonical(expected.classification) !== canonical(actual.classification)) return 'classification';
  const typeLevel = (recorded: Recorded) => new Set(recorded.requirements.filter(item => !item.row && item.permission !== 'view_property').map(item => canonical(item)));
  const recorded = typeLevel(actual);
  if ([...typeLevel(expected)].some(item => !recorded.has(item))) return 'type-level dependencies';
  return undefined;
}
function reportShadow(mismatch: string) {
  const message = `Query kernel shadow mismatch (${mismatch})`;
  if (foundryEnv('KERNEL_SHADOW_STRICT') === 'true') throw new Error(message);
  console.warn(message);
}
/**
 * How the shadow comparisons of this process went:
 * - compared;
 * - declined, when the kernel left the evaluation to the reference;
 * - skipped, when the owner committed during the comparison;
 * - stale, when the kernel differed until it loaded the projection again, because it missed writes outside the commit
 *   log;
 * - aborted, when a comparison that ran after its request failed, for example because the data was gone;
 * - unavailable, when the runtime could not obtain a kernel for this projection.
 * With EIGOS_KERNEL_SHADOW_REPORT=true, printed once when the process exits.
 */
export type KernelOperation = 'query' | 'follow' | 'evaluate' | 'aggregate';
const emptyShadowCounts = () => ({ compared: 0, declined: 0, skipped: 0, stale: 0, aborted: 0, unavailable: 0 });
const shadowCounts = emptyShadowCounts();
const shadowOperations = new Map<KernelOperation, ReturnType<typeof emptyShadowCounts>>();
let shadowReport = false;
function countShadow(outcome: keyof typeof shadowCounts, operation: KernelOperation) {
  shadowCounts[outcome]++;
  const counts = shadowOperations.get(operation) ?? emptyShadowCounts();
  counts[outcome]++;
  shadowOperations.set(operation, counts);
  if (!shadowReport && foundryEnv('KERNEL_SHADOW_REPORT') === 'true') {
    shadowReport = true;
    process.once('exit', () => {
      console.error(JSON.stringify({ event: 'kernel_shadow', ...shadowCounts }));
      for (const [operation, outcomes] of shadowOperations)
        console.error(JSON.stringify({ event: 'kernel_shadow_operation', operation, ...outcomes }));
    });
  }
}

/** All readable scopes' latest commits and, in a Scenario, its revision in one SQL round-trip: a comparison that sees either change is skipped. */
async function versionStamp(db: Database, model: PublishedOntology, access: Access) {
  const scopes = access.readableScopes;
  const actor = access.actorOwner;
  if (!model.scenario) {
    const { rows } = await db.query<{ owner: string; commit: string }>(
      `SELECT owner, max(commit_seq)::text AS commit FROM ${db.schema}.change_commits WHERE owner = ANY($1::text[]) GROUP BY owner ORDER BY owner`,
      [scopes],
    );
    return rows.map(r => `${r.owner}:${r.commit}`).join(',');
  }
  const { rows: [row] } = await db.query<{ commits: string; revision: string | null }>(
    `SELECT
       coalesce((SELECT string_agg(owner || ':' || c::text, ',' ORDER BY owner)
                   FROM (SELECT owner, max(commit_seq) AS c FROM ${db.schema}.change_commits WHERE owner = ANY($1::text[]) GROUP BY owner) mc), '') AS commits,
       (SELECT s.revision::text FROM ${db.schema}.scenarios s
         WHERE s.id = $2 AND (s.owner = $3 OR s.owner = ANY($1::text[]))
         LIMIT 1) AS revision`,
    [scopes, model.scenario, actor],
  );
  return `${row?.commits ?? ''}|${row?.revision ?? ''}`;
}

/**
 * Compares the kernel's answer with the reference's, each on a fork of the principal's access, outside every database
 * profile. With EIGOS_KERNEL_SHADOW_STRICT=true the comparison finishes before the request answers, so a mismatch
 * fails it; otherwise it runs after the request answers, adding no latency.
 */
export async function compareWithKernel(db: Database, registry: KernelSource, access: Access, model: PublishedOntology, operation: KernelOperation, _input: unknown,
  reference: (fork: Access) => Promise<unknown>, kernel: (client: KernelClient, fork: Access) => Promise<unknown | undefined>) {
  markReadRoute('shadow');
  let reported = false;
  function finish(outcome: keyof typeof shadowCounts | 'mismatch') {
    reported = true;
    if (foundryEnv('KERNEL_ROUTE_METRICS') === 'true') runtimeMetrics.kernelShadowTotal.inc({ operation, outcome });
    // Keep legacy shadow report totals stable: mismatches were completed comparisons.
    countShadow(outcome === 'mismatch' ? 'compared' : outcome, operation);
  }
  const compare = async () => {
    const client = await registry.kernelFor(db, model, true);
    if (!client) return finish('unavailable');
    const before = await versionStamp(db, model, access);
    const expected = await isolated(access, reference);
    const viaKernel = () => isolated(access, fork => kernel(client, fork));
    let actual = await viaKernel();
    if (await versionStamp(db, model, access) !== before) return finish('skipped');
    if (actual.result === undefined) return finish('declined');
    let mismatch = shadowMismatch(expected, actual);
    if (mismatch && registry.reload) {
      // Writes outside the commit log are invisible to the kernel until it loads the projection again.
      await registry.reload(db, model);
      actual = await viaKernel();
      if (await versionStamp(db, model, access) !== before) return finish('skipped');
      if (actual.result === undefined) return finish('declined');
      mismatch = shadowMismatch(expected, actual);
      if (!mismatch) return finish('stale');
    }
    finish(mismatch ? 'mismatch' : 'compared');
    if (mismatch) reportShadow(mismatch);
  };
  if (foundryEnv('KERNEL_SHADOW_STRICT') === 'true') {
    const counted = db.queries;
    try { await unprofiled(compare); }
    catch (error) { if (!reported) finish('aborted'); throw error; }
    finally { db.queries = counted; }
    return;
  }
  void unprofiled(compare).catch(() => { if (!reported) finish('aborted'); });
}

/**
 * The kernel's answer, or undefined when the kernel failed, so that the reference answers. A routed query never fails
 * because of the kernel: a lost kernel is set aside until its registry opens it again.
 */
export async function kernelAnswer<T>(db: Database, registry: KernelSource, model: PublishedOntology, answer: () => Promise<T | undefined>): Promise<T | undefined> {
  try {
    const result = await answer();
    markReadRoute(result === undefined ? 'declined' : 'served');
    recordQueryUsageRoute(result === undefined ? 'fallback' : 'served');
    if (result === undefined) recordOperationEvent('kernel_fallback', { reason: 'declined' }, { log: false });
    return result;
  } catch (error) {
    if (!(error instanceof KernelFailed)) {
      markReadRoute('error');
      recordQueryUsageRoute('error');
      throw error;
    }
    markReadRoute(error.lost ? 'lost' : 'failed');
    recordQueryUsageRoute('fallback');
    console.warn(`Query kernel failed, so the reference answers: ${error.message}`);
    recordOperationEvent('kernel_fallback', { reason: error.lost ? 'lost' : 'failed' });
    if (error.lost) registry.lost?.(db, model);
    return undefined;
  }
}
