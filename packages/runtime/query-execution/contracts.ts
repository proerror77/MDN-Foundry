import { z } from 'zod';

// Keep each indexed scope component bounded in PostgreSQL's UTF-8 encoding.
export const queryIdentity = z.string().min(1).max(200).refine(value => Buffer.byteLength(value) <= 200 && !value.includes('\0'));
export const queryCount = z.int().nonnegative();
export const queryUuid = z.uuid().transform(value => value.toLowerCase());
export const queryInstant = z.iso.datetime({ offset: true });
const sha256 = z.string().regex(/^[a-f0-9]{64}$/);
const opaqueRef = z.string().min(1).max(512).refine(value => !value.includes('\0'));

export const queryScopeSchema = z.strictObject({
  actorId: queryIdentity,
  installationId: queryIdentity,
  tenantId: queryUuid,
  ontologyId: queryIdentity,
});
export type QueryScope = z.infer<typeof queryScopeSchema>;

// These are query execution units. Null means measurement is unavailable; zero means measured zero.
export const queryUsageSchema = z.strictObject({
  scannedBytes: queryCount.nullable(),
  shuffleBytes: queryCount.nullable(),
  spillBytes: queryCount.nullable(),
  resultRows: queryCount.nullable(),
  resultBytes: queryCount.nullable(),
  cpuMilliseconds: queryCount.nullable(),
  wallMilliseconds: queryCount.nullable(),
});
export type QueryUsage = z.infer<typeof queryUsageSchema>;

const unixMilliseconds = z.int().positive();
const budgetIdentity = queryIdentity.refine(value =>
  value.trim() === value && !/^\p{White_Space}|\p{White_Space}$/u.test(value),
'Budget identity must have no surrounding whitespace');
const budgetUuid = queryUuid.refine(value => value !== '00000000-0000-0000-0000-000000000000', 'Budget UUID must be nonnil');
const budgetIntentFields = {
  original_run_id: budgetUuid,
  root_grant_id: budgetUuid,
  child_grant_id: budgetUuid.optional(),
  deadline_unix_ms: unixMilliseconds,
  intent_fingerprint: sha256,
};
const distinctBudgetGrants = (value: { root_grant_id: string; child_grant_id?: string }) =>
  value.child_grant_id !== value.root_grant_id;
const childGrantIssue = { path: ['child_grant_id'], message: 'Child grant must differ from root grant' };
export const queryBudgetIntentSchema = z.strictObject(budgetIntentFields).refine(distinctBudgetGrants, childGrantIssue);
export type QueryBudgetIntent = z.infer<typeof queryBudgetIntentSchema>;

/** Agents issues this wire reference for one physical dispatch. The Foundry attempt fence is separate. */
export const queryBudgetRefSchema = z.strictObject({
  version: z.literal(1),
  tenant_id: budgetUuid,
  actor_id: budgetIdentity,
  installation_id: budgetIdentity,
  ontology_id: budgetIdentity,
  ...budgetIntentFields,
  operation_id: budgetUuid,
  attempt_id: budgetUuid,
  reservation_generation: z.int().positive(),
  lease_id: budgetUuid,
  lease_expires_at_unix_ms: unixMilliseconds,
}).refine(distinctBudgetGrants, childGrantIssue);
export type QueryBudgetRef = z.infer<typeof queryBudgetRefSchema>;

const checkedRef = z.strictObject({ ref: opaqueRef, sha256 });
/** An immutable evidence reference supplied by the authorized producer. */
export const queryInputSnapshotSchema = z.strictObject({
  version: z.literal(1),
  release: sha256,
  schemaDigest: sha256,
  projection: opaqueRef,
  commitVector: z.array(z.strictObject({ source: opaqueRef, commit: opaqueRef })).min(1).max(10_000),
  manifest: checkedRef,
  policyDigest: sha256,
  dependencies: z.strictObject({
    digest: sha256,
    objectTypes: z.array(queryIdentity).max(1000),
    linkTypes: z.array(queryIdentity).max(1000),
  }),
  actualTime: queryInstant,
  scenario: z.strictObject({ id: opaqueRef, revision: queryCount }).nullable(),
}).refine(input => new Set(input.commitVector.map(entry => entry.source)).size === input.commitVector.length,
  'A snapshot must have one committed version per source');
export type QueryInputSnapshot = z.infer<typeof queryInputSnapshotSchema>;

const resultKind = z.enum(['object-set', 'table', 'aggregation']);
const resultPartition = checkedRef.extend({ rows: queryCount, bytes: queryCount });
export const resultManifestSchema = z.strictObject({
  version: z.literal(1),
  kind: resultKind,
  rows: queryCount,
  bytes: queryCount,
  schema: checkedRef,
  checksum: sha256, // Producer checksum for the complete result.
  partitions: z.array(resultPartition).max(10_000),
  expiresAt: queryInstant,
  complete: z.boolean(),
}).refine(manifest => {
  const refs = new Set<string>();
  let rows = 0, bytes = 0;
  for (const partition of manifest.partitions) {
    if (refs.has(partition.ref)) return false;
    refs.add(partition.ref);
    rows += partition.rows;
    bytes += partition.bytes;
  }
  return rows === manifest.rows && bytes === manifest.bytes;
}, 'Result partitions must be unique and reconcile to the manifest totals');
export type ResultManifest = z.infer<typeof resultManifestSchema>;

export const acceptQuerySchema = z.strictObject({
  idempotencyKey: queryIdentity,
  logicalOperationId: queryUuid,
  queryDigest: sha256,
  resultKind,
  input: queryInputSnapshotSchema,
  expiresAt: queryInstant,
  budget: queryBudgetIntentSchema.nullable(),
});
export type AcceptQuery = z.input<typeof acceptQuerySchema>;

export type QueryJobState = 'accepted' | 'running' | 'cancelling' | 'reconciling' | 'succeeded' | 'failed' | 'cancelled' | 'expired';
export interface QueryJob {
  version: 1;
  id: string;
  scope: QueryScope;
  logicalOperationId: string;
  queryDigest: string;
  resultKind: ResultManifest['kind'];
  input: QueryInputSnapshot;
  budget: QueryBudgetIntent | null;
  state: QueryJobState;
  generation: number;
  acceptedAt: string;
  expiresAt: string;
  cancellationRequestedAt: string | null;
  resultId: string | null;
}

export const queryAttemptFenceSchema = z.strictObject({ id: queryUuid, generation: z.int().min(1).max(2_147_483_647) });
export type QueryAttemptFence = z.infer<typeof queryAttemptFenceSchema>;
export type QueryAttemptState = 'running' | 'succeeded' | 'failed' | 'cancelled';
export interface QueryAttempt extends QueryAttemptFence {
  version: 1;
  jobId: string;
  budget: QueryBudgetRef | null;
  state: QueryAttemptState;
  startedAt: string;
  leaseExpiresAt: string;
  finishedAt: string | null;
  usage: QueryUsage | null;
}

export const queryAttemptTargetSchema = z.strictObject({
  scope: queryScopeSchema,
  dataOwner: queryIdentity,
  jobId: queryUuid,
  fence: queryAttemptFenceSchema,
});
export type QueryAttemptTarget = z.infer<typeof queryAttemptTargetSchema>;

/** Trusted executor evidence captured after the physical attempt reached a terminal outcome. */
export const queryAttemptSettlementSchema = z.strictObject({
  settlementId: queryUuid,
  outcome: z.enum(['succeeded', 'failed', 'cancelled']),
  retry: z.boolean(),
  usage: queryUsageSchema.nullable(),
});
export type QueryAttemptSettlement = z.infer<typeof queryAttemptSettlementSchema>;

/** Injected only into the server component that can verify executor stops and completions. */
export interface QueryAttemptControl {
  requestStop(target: QueryAttemptTarget): Promise<void>;
  settle(target: QueryAttemptTarget, evidence: QueryAttemptSettlement): Promise<QueryAttempt>;
}
