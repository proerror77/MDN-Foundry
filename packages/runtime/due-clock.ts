import { z } from 'zod';
import { Conflict, InvalidInput, PermissionDenied, digest, requireScope } from '../core/identity.js';
import type { ObjectData, ObjectRef } from '../ontology/schema.js';
import type { workflowSchema } from './automation.js';
import type { Objects } from './objects.js';
import { nestedValue, propertyPathSchema } from './query-filter.js';

export const dueAtSchema = z.strictObject({
  property: propertyPathSchema,
  graceSeconds: z.number().int().min(0).max(31_536_000).default(0),
});
type Clock = z.output<typeof dueAtSchema>;
const timestamp = z.iso.datetime({ offset: true });

export function validateClock(graph: Objects, type: string, clock: Clock, workflow: z.output<typeof workflowSchema>) {
  const { access, model } = graph;
  requireScope(access.principal, 'ontology:read');
  access.readMetadata(model, type);
  const root = clock.property.split('.')[0]!;
  if (!access.property(model, type, root)) throw new PermissionDenied('Due-time property is unavailable');
  const schema = model.propertyPath(type, clock.property);
  if (model.object(type).properties[root]?.derived || schema.type !== 'string' || schema.format !== 'date-time')
    throw new InvalidInput('Due time requires a stored date-time property');
  const step = workflow.steps[0];
  if (workflow.proposal || workflow.steps.length !== 1 || !step || step.when || step.skipIfUnrelated || (step.repeat ?? 1) !== 1)
    throw new Conflict('Due-time rules require one unconditional local Action');
  const action = model.action(step.action);
  if (action.effects?.length || (action.function && model.functions.get(action.function)?.source)
      || !Object.entries(step.input).some(([key, value]) => 'object' in value && action.objectParameters[key] === type)
      || !Object.values(step.input).some(value => 'property' in value && value.property === '$revision'))
    throw new Conflict('Due-time Action must be local and bind the target and its current revision');
}

export async function clockTime(graph: Objects): Promise<number> {
  const result = await graph.db.query('SELECT floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint AS ms', [], graph.client);
  return Number(result.rows[0]!.ms);
}

// Only visible live values can arm a trigger. Missing optional timestamps remain unscheduled.
export async function dueObservation(graph: Objects, item: ObjectData, clock: Clock, now: number, waiting?: ObjectRef[]): Promise<string | null> {
  if (!await graph.propertyVisible(item.ref, clock.property.split('.')[0]!))
    throw new PermissionDenied('Due-time property is unavailable');
  const value = nestedValue(item.properties, clock.property);
  if (value == null) return null;
  const parsed = timestamp.safeParse(value);
  if (!parsed.success || !Number.isFinite(Date.parse(parsed.data)))
    throw new InvalidInput('Due time requires an ISO timestamp with a time zone');
  // Date.parse truncates fractional milliseconds. Round up so we never dispatch early.
  const roundUp = /\.\d{3}\d*[1-9]\d*(?:Z|[+-])/.test(parsed.data) ? 1 : 0;
  const due = Date.parse(parsed.data) + roundUp + clock.graceSeconds * 1000;
  if (due <= now) return digest([item.ref, due]);
  waiting?.push(item.ref);
  return null;
}

// A caller's 128-character request ID cannot collide with this internal key. The request
// identity survives upgrades, but the execution fingerprint still pins the scanned release.
export function isClockRun(requestId: string): boolean {
  return requestId.length > 128 && requestId.startsWith('rule:due:');
}

export function clockRun(ruleId: string, revision: number, release: string, observation: string, objectRevision: number) {
  const id = digest([ruleId, revision, observation, objectRevision]);
  const requestId = ['rule', 'due', ruleId, revision, observation, objectRevision, id].join(':');
  return { requestId, fingerprint: digest([requestId, release]) };
}

// Some Actions commit without exiting the predicate, including writes of the same values.
// Preserve the original match once its receipt exists. A stale, uncommitted revision can re-arm.
export async function clockCommitted(graph: Objects, requestId: string): Promise<boolean> {
  const { db, client, owner } = graph;
  const result = await db.query(
    `SELECT 1 FROM ${db.schema}.workflow_runs r
     JOIN ${db.schema}.actions a ON a.owner=r.owner AND a.request_id='workflow:' || r.id::text || ':0'
     WHERE r.owner=$1 AND r.request_id=$2`, [owner, requestId], client);
  return Boolean(result.rowCount);
}
