import { z } from 'zod';
import { Conflict, NotFound, requireScope } from '../core/identity.js';
import { classificationSchema } from '../ontology/classification.js';
import { objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import { Access, PermissionDenied, resource, type Requirement } from './access.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { workflowLlmSchema } from './workflow-llm.js';

const sha256 = z.string().regex(/^[a-f0-9]{64}$/);
const name = z.string().min(1).max(128);
const ledgerId = z.string().min(1).max(200);
const revision = z.number().int().positive();
const ownerId = z.string().min(1).max(200);
const events = z.discriminatedUnion('kind', [
  z.strictObject({ kind: z.literal('source'), source: name, callId: sha256.optional(), receipt: objectRefSchema }),
  z.strictObject({ kind: z.literal('action-read'), function: name }),
  z.strictObject({ kind: z.literal('document'), ref: objectRefSchema, revision }),
  z.strictObject({ kind: z.literal('model'), state: z.enum(['started', 'completed', 'paused', 'failed', 'canceled']),
    model: name.max(160), attempt: name.optional(), durationMs: z.number().int().nonnegative().optional(),
    ledgerEntryId: ledgerId.optional(), budgetReservationId: ledgerId.optional() }),
  z.strictObject({ kind: z.literal('workflow-model'), attempt: name,
    workflow: z.strictObject({ id: z.uuid(), revision, step: name }),
    configurationDigest: sha256, effectiveModel: workflowLlmSchema.shape.model,
    ledgerEntryId: ledgerId.optional(), budgetReservationId: ledgerId.optional() }),
  z.strictObject({
    kind: z.literal('model-egress'),
    route: z.enum(['compute_registry', 'component_model', 'ontology_agent', 'workflow_step', 'trial_workflow_step']),
    provider: name.max(160),
    model: name.max(160),
    outcome: z.enum(['succeeded', 'unsent', 'failed_unbilled', 'outcome_unknown', 'failed', 'canceled']),
    budgetReservationId: ledgerId.optional(),
    idempotencyKey: z.string().min(1).max(256).optional(),
    ledgerStatus: z.enum(['reserved', 'dispatching', 'dispatched', 'held_unknown', 'expired_held_unknown', 'settled', 'released']).optional(),
    reconcilePending: z.boolean().optional(),
    ledgerEntryId: ledgerId.optional(),
    inputTokens: z.number().int().nonnegative().optional(),
    outputTokens: z.number().int().nonnegative().optional(),
    actualCostMicrousd: z.number().int().nonnegative().optional(),
  }),
  z.strictObject({ kind: z.literal('egress'), state: z.enum(['allowed', 'blocked']), policyDigest: sha256,
    documentRefs: z.array(objectRefSchema).max(50).optional(),
    code: z.enum(['access_revoked', 'egress_policy_denied', 'invalid_context', 'tool_permission_denied']).optional() }),
  z.strictObject({ kind: z.literal('proposal') }),
  z.strictObject({ kind: z.literal('workflow'), runId: z.uuid(), state: z.enum(['waiting-approval', 'expired', 'failed']) }),
  z.strictObject({ kind: z.literal('approval'), revision, snapshot: sha256, reviewer: ownerId.optional(), decision: z.literal('rejected').optional() }),
  z.strictObject({ kind: z.literal('merge'), revision, approvalSnapshot: sha256.optional() }),
  z.strictObject({ kind: z.literal('map-place-correction'), side: z.enum(['origin', 'destination']),
    previousRelease: sha256, previousState: z.enum(['input-required', 'canceled']) }),
  z.strictObject({ kind: z.literal('commitment-receipt'), merchantAgent: name,
    step: z.enum(['hold', 'confirm', 'cancel', 'fulfill']), merchantRef: name,
    termsDigest: sha256, keyId: name, issuer: name.optional(), verifiedAt: name }),
  z.strictObject({
    kind: z.literal('external-run'),
    externalRunId: name,
    sourceSystem: name.optional(),
    pipelineBuildId: z.uuid().optional(),
    bundleDigest: z.string().min(1).max(128).optional(),
  }),
  z.strictObject({
    kind: z.literal('pipeline-build'),
    buildId: z.uuid(),
    pipelineId: z.uuid(),
    inputSnapshotIds: z.array(z.uuid()).max(32).optional(),
  }),
  z.strictObject({
    kind: z.literal('compute'),
    invocationId: z.uuid(),
    endpointRid: name,
    endpointName: name,
    endpointKind: z.enum(['ml_model', 'llm_model', 'optimizer', 'gpu_compute', 'vector_service']),
    functionName: name.optional(),
    modelArtifactDigest: sha256.optional(),
    modelName: name.optional(),
    modelVersion: name.optional(),
    servedModelArtifactDigest: name.optional(),
    servedDigestMismatch: z.boolean().optional(),
    status: z.enum(['pending', 'queued', 'running', 'succeeded', 'failed', 'unknown']),
    inputDigest: sha256,
    outputDigest: sha256.optional(),
    durationMs: z.number().int().nonnegative(),
    ledgerEntryId: ledgerId.optional(),
    budgetReservationId: ledgerId.optional(),
  }),
]);
export type TraceEvent = z.infer<typeof events>;

const traceAnchor = z.strictObject({
  owner: ownerId, release: name, projection: name,
  taskId: z.uuid().optional(), scenarioId: z.uuid().optional(), requestId: name.optional(),
  externalRunId: name.optional(), pipelineBuildId: z.uuid().optional(),
}).refine(anchor => anchor.taskId || anchor.scenarioId || anchor.requestId, 'Trace needs a durable task, Scenario or Action identity');
export type TraceAnchor = z.infer<typeof traceAnchor>;

export const executionTraceSchema = z.strictObject({
  taskId: z.uuid().optional(),
  requestId: name.optional(),
  externalRunId: name.optional(),
  pipelineBuildId: z.uuid().optional(),
  after: z.string().regex(/^(0|[1-9][0-9]{0,18})$/).refine(value => BigInt(value) <= 9223372036854775807n).default('0'),
  limit: z.number().int().min(1).max(100).default(50),
}).refine(
  input => [input.taskId, input.requestId, input.externalRunId, input.pipelineBuildId].filter(Boolean).length === 1,
  'Select exactly one taskId, requestId, externalRunId, or pipelineBuildId',
);

export const recordTraceCorrelationSchema = z.strictObject({
  taskId: z.uuid().optional(),
  scenarioId: z.uuid().optional(),
  requestId: name.optional(),
  externalRunId: name,
  sourceSystem: name.optional(),
  pipelineBuildId: z.uuid().optional(),
  bundleDigest: z.string().min(1).max(128).optional(),
}).refine(
  input => Boolean(input.taskId || input.scenarioId || input.requestId),
  'Correlation requires a durable taskId, scenarioId, or requestId',
);

export async function initializeExecutionTrace(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.execution_trace (
    sequence bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, owner text NOT NULL,
    release text NOT NULL REFERENCES ${db.schema}.releases(digest), projection text NOT NULL,
    task_id uuid, scenario_id uuid, request_id text, event jsonb NOT NULL,
    requirements jsonb NOT NULL, occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (task_id IS NOT NULL OR scenario_id IS NOT NULL OR request_id IS NOT NULL)
  );
  ALTER TABLE ${db.schema}.execution_trace ADD COLUMN IF NOT EXISTS external_run_id text;
  ALTER TABLE ${db.schema}.execution_trace ADD COLUMN IF NOT EXISTS pipeline_build_id uuid;
  CREATE INDEX IF NOT EXISTS execution_trace_task ON ${db.schema}.execution_trace(owner,task_id,sequence) WHERE task_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS execution_trace_scenario ON ${db.schema}.execution_trace(owner,scenario_id,sequence) WHERE scenario_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS execution_trace_action ON ${db.schema}.execution_trace(owner,request_id,sequence) WHERE request_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS execution_trace_external_run ON ${db.schema}.execution_trace(owner,external_run_id,sequence) WHERE external_run_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS execution_trace_pipeline_build ON ${db.schema}.execution_trace(owner,pipeline_build_id,sequence) WHERE pipeline_build_id IS NOT NULL;
  CREATE OR REPLACE FUNCTION ${db.schema}.reject_execution_trace_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    RAISE EXCEPTION 'Execution trace is append-only';
  END $$;
  CREATE OR REPLACE TRIGGER execution_trace_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON ${db.schema}.execution_trace
    FOR EACH STATEMENT EXECUTE FUNCTION ${db.schema}.reject_execution_trace_mutation();
  ALTER TABLE ${db.schema}.external_operations ADD COLUMN IF NOT EXISTS request_id text;
  ALTER TABLE ${db.schema}.external_operations ADD COLUMN IF NOT EXISTS task_id uuid;
  CREATE INDEX IF NOT EXISTS external_operations_action ON ${db.schema}.external_operations(owner,request_id) WHERE request_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS external_operations_task ON ${db.schema}.external_operations(owner,task_id) WHERE task_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS edit_history_action_trace ON ${db.schema}.edit_history(owner,request_id,sequence) WHERE request_id IS NOT NULL;
  CREATE INDEX IF NOT EXISTS edit_history_task_trace ON ${db.schema}.edit_history(owner,task_id,release,request_id) WHERE task_id IS NOT NULL;`);
}

/** Add causal evidence to the owning transaction without copying the operation's payload. */
export async function appendTrace(db: Database, anchor: TraceAnchor, data: TraceEvent, client?: Sql, requirements: readonly Requirement[] = []): Promise<void> {
  const origin = traceAnchor.parse(anchor), event = events.parse(data);
  if (event.kind === 'egress' && event.state === 'blocked' && event.documentRefs?.length) throw new Error('Blocked egress cannot record document identifiers');
  const externalRunId = origin.externalRunId ?? (event.kind === 'external-run' ? event.externalRunId : null);
  const pipelineBuildId = origin.pipelineBuildId
    ?? (event.kind === 'external-run' ? event.pipelineBuildId ?? null : event.kind === 'pipeline-build' ? event.buildId : null);
  const write = (connection: Sql) => db.withTransactionOwner(connection, origin.owner, async () => {
    const recorded = await db.query(
      `WITH RECURSIVE active_lineage(digest, projection, prepared_from, body_id) AS (
         SELECT p.digest, p.projection, p.prepared_from, p.body->>'id'
           FROM ${db.schema}.releases p
          WHERE p.digest=$2 AND p.projection=$3
         UNION ALL
         SELECT prev.digest, prev.projection, prev.prepared_from, prev.body->>'id'
           FROM active_lineage cur
           JOIN ${db.schema}.releases prev
             ON prev.digest = cur.prepared_from
            AND prev.state = 'retired'
            AND prev.projection = cur.projection
            AND prev.body->>'id' = cur.body_id
       )
       INSERT INTO ${db.schema}.execution_trace(owner,release,projection,task_id,scenario_id,request_id,external_run_id,pipeline_build_id,event,requirements)
       SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10 FROM ${db.schema}.releases p WHERE p.digest=$2 AND p.projection=$3
       AND ($4::uuid IS NULL OR EXISTS(
         SELECT 1 FROM ${db.schema}.tasks t
          WHERE t.owner=$1 AND t.id=$4
            AND (t.release=$2 OR ($5::uuid IS NOT NULL AND t.state='completed' AND EXISTS(SELECT 1 FROM active_lineage al WHERE al.digest=t.release)))
       ))
       AND ($5::uuid IS NULL OR EXISTS(
         SELECT 1 FROM ${db.schema}.scenarios s
          WHERE s.owner=$1 AND s.id=$5
            AND (
              s.release=$2
              OR (
                s.kind='persisted'
                AND (s.workflow_run_id IS NOT NULL OR jsonb_array_length(s.reviewers) > 0)
                AND EXISTS(SELECT 1 FROM active_lineage al WHERE al.digest=s.release)
              )
            )
       ))`,
      [
        origin.owner, origin.release, origin.projection, origin.taskId ?? null, origin.scenarioId ?? null,
        origin.requestId ?? null, externalRunId, pipelineBuildId, event, JSON.stringify(requirements),
      ],
      connection,
    );
    if (!recorded.rowCount) throw new NotFound('Execution trace origin is unavailable');
  });
  if (client && client !== db.pool) await write(client);
  else if (!db.ownerIsolation) await write(db.pool);
  else await db.withOwner(origin.owner, () => db.transaction(write));
}

type TraceRow = {
  sequence: string; release: string; projection: string; task_id: string | null; scenario_id: string | null;
  request_id: string | null; external_run_id: string | null; pipeline_build_id: string | null;
  occurred_at: Date; event: unknown; requirements: Requirement[];
};
type ActionRow = {
  request_id: string; action: string; release: string; projection: string; task_id: string | null;
  applied_at: Date; executor_kind: string | null; executor_id: string | null; changes: boolean; result: unknown;
};
type Root = {
  taskId: string | null;
  taskIds: string[];
  requestIds: string[];
  release: string;
  releases: string[];
  projection: string;
  state?: string;
};

// Delegated trace reads must check all task links before pagination. Older Actions
// can have only an edit-history link. An Action without any task is still valid.
function actionTaskVisible(schema: string, client: `$${number}`) {
  return `(${client}::text IS NULL OR
    CASE WHEN a.task_id IS NOT NULL THEN EXISTS (
      SELECT 1 FROM ${schema}.tasks bound WHERE bound.owner=a.owner AND bound.id=a.task_id
        AND bound.input->>'paClient'=${client}
    ) ELSE NOT EXISTS (
      SELECT 1 FROM ${schema}.edit_history h
      LEFT JOIN ${schema}.tasks bound ON bound.owner=h.owner AND bound.id::text=h.task_id
      WHERE h.owner=a.owner AND h.release=a.release AND h.request_id=a.request_id AND h.task_id IS NOT NULL
        AND bound.input->>'paClient' IS DISTINCT FROM ${client}
    ) END)`;
}

// A correlation can carry only a request ID, or link both an Action and a task.
function traceTaskVisible(schema: string, row: 't' | 'op', client: `$${number}`) {
  return `(${client}::text IS NULL OR (
    (${row}.task_id IS NULL OR EXISTS (
      SELECT 1 FROM ${schema}.tasks bound WHERE bound.owner=${row}.owner AND bound.id=${row}.task_id
        AND bound.input->>'paClient'=${client}
    )) AND NOT EXISTS (
      SELECT 1 FROM ${schema}.actions a WHERE a.owner=${row}.owner AND a.request_id=${row}.request_id
        AND NOT ${actionTaskVisible(schema, client)}
    )
  ))`;
}

function authorizePipelineBuild(
  access: Access,
  model: PublishedOntology,
  targetDatasource: string,
  outputClassification: unknown,
): void {
  access.definition(model, 'datasource', targetDatasource);
  const sourceDef = model.sources.get(targetDatasource);
  if (!sourceDef) throw new NotFound('Datasource mapping is unavailable');
  const provider = model.functions.get(sourceDef.function)?.source;
  if (provider) access.source(model, provider);
  access.requireDataClassification(classificationSchema.parse(outputClassification));
}

export class ExecutionTrace {
  constructor(private readonly db: Database, private readonly metadata: Metadata) {}

  /**
   * Attach a durable external correlation anchor (external agent run ID, upstream D1 pipeline build ID,
   * and/or D2 candidate bundle digest) to an owned task, Scenario, or committed Action.
   */
  async recordCorrelation(access: Access, model: PublishedOntology, raw: unknown): Promise<{
    owner: string;
    release: string;
    projection: string;
    taskId: string | null;
    scenarioId: string | null;
    requestId: string | null;
    externalRunId: string;
    sourceSystem: string | null;
    pipelineBuildId: string | null;
    bundleDigest: string | null;
  }> {
    requireScope(access.principal, 'ontology:write');
    access.requireWriteScope(access.principal.owner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const input = recordTraceCorrelationSchema.parse(raw);
    const owner = access.principal.owner;
    const schema = this.db.schema;

    return this.db.withOwner(access.actorOwner, async () => {
      let release: string | undefined;
      let projection: string | undefined;

      if (input.taskId) {
        const row = (await this.db.query<{ release: string; projection: string }>(
          `SELECT t.release, p.projection
           FROM ${schema}.tasks t JOIN ${schema}.releases p ON p.digest=t.release
           WHERE t.id=$1 AND t.owner=$2 AND p.body->>'id'=$3
             AND ($4::text IS NULL OR t.input->>'paClient'=$4)`,
          [input.taskId, owner, model.document.id, access.taskClient],
        )).rows[0];
        if (!row) throw new NotFound('Task is unavailable for trace correlation');
        release = row.release;
        projection = row.projection;
      }

      if (input.scenarioId) {
        const row = (await this.db.query<{ release: string; projection: string }>(
          `SELECT s.release, p.projection
           FROM ${schema}.scenarios s JOIN ${schema}.releases p ON p.digest=s.release
           WHERE s.id=$1 AND s.owner=$2 AND p.body->>'id'=$3`,
          [input.scenarioId, owner, model.document.id],
        )).rows[0];
        if (!row) throw new NotFound('Scenario is unavailable for trace correlation');
        if (release && release !== row.release) throw new Conflict('Scenario release does not match task release');
        release = row.release;
        projection = row.projection;
      }

      if (input.requestId) {
        const row = (await this.db.query<{ action: string; release: string; projection: string }>(
          `SELECT a.action, a.release, p.projection
           FROM ${schema}.actions a JOIN ${schema}.releases p ON p.digest=a.release
           WHERE a.request_id=$1 AND a.owner=$2 AND p.body->>'id'=$3
             AND ${actionTaskVisible(schema, '$4')}`,
          [input.requestId, owner, model.document.id, access.taskClient],
        )).rows[0];
        if (!row || !access.allows({ ontology: model.document.id, permission: 'apply_action', resource: resource(model.document.id, 'action', row.action) })) {
          throw new NotFound('Action request is unavailable for trace correlation');
        }
        if (release && release !== row.release) throw new Conflict('Action release does not match anchor release');
        release = row.release;
        projection = row.projection;
      }

      if (!release || !projection) {
        throw new NotFound('Execution trace origin is unavailable');
      }

      if (input.pipelineBuildId) {
        const buildRow = (await this.db.query<{ output_classification: unknown; target_datasource: string }>(
          `SELECT b.output_classification, p.target_datasource
           FROM ${schema}.pipeline_builds b
           JOIN ${schema}.pipeline_definitions p ON p.id = b.pipeline_id
           WHERE b.id=$1 AND b.owner=$2 AND b.ontology=$3`,
          [input.pipelineBuildId, owner, model.document.id],
        )).rows[0];
        if (!buildRow) throw new NotFound('Referenced pipeline build not found');
        authorizePipelineBuild(access, model, buildRow.target_datasource, buildRow.output_classification);
      }

      if (input.bundleDigest) {
        const bundleRow = (await this.db.query<{ bundle_digest: string }>(
          `SELECT bundle_digest FROM ${schema}.candidate_bundles
           WHERE bundle_digest=$1 AND owner=$2 AND ontology=$3`,
          [input.bundleDigest, owner, model.document.id],
        )).rows[0];
        if (!bundleRow) throw new NotFound('Referenced candidate bundle not found');
      }

      const event: TraceEvent = {
        kind: 'external-run',
        externalRunId: input.externalRunId,
        ...(input.sourceSystem ? { sourceSystem: input.sourceSystem } : {}),
        ...(input.pipelineBuildId ? { pipelineBuildId: input.pipelineBuildId } : {}),
        ...(input.bundleDigest ? { bundleDigest: input.bundleDigest } : {}),
      };

      await this.db.transaction(async tx => {
        const recorded = await this.db.query(
          `INSERT INTO ${schema}.execution_trace(owner,release,projection,task_id,scenario_id,request_id,external_run_id,pipeline_build_id,event,requirements)
           SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10 FROM ${schema}.releases p WHERE p.digest=$2 AND p.projection=$3`,
          [
            owner,
            release,
            projection,
            input.taskId ?? null,
            input.scenarioId ?? null,
            input.requestId ?? null,
            input.externalRunId,
            input.pipelineBuildId ?? null,
            event,
            JSON.stringify(access.dataRequirements()),
          ],
          tx,
        );
        if (!recorded.rowCount) throw new NotFound('Execution trace origin is unavailable');
      });

      return {
        owner,
        release,
        projection,
        taskId: input.taskId ?? null,
        scenarioId: input.scenarioId ?? null,
        requestId: input.requestId ?? null,
        externalRunId: input.externalRunId,
        sourceSystem: input.sourceSystem ?? null,
        pipelineBuildId: input.pipelineBuildId ?? null,
        bundleDigest: input.bundleDigest ?? null,
      };
    });
  }

  async read(access: Access, ontology: string, raw: unknown) {
    requireScope(access.principal, 'ontology:read');
    requireScope(access.principal, 'tasks:read');
    access.requireReadScope(access.principal.owner);
    access.require(ontology, 'view_definition', ontology);
    const input = executionTraceSchema.parse(raw), { owner } = access.principal;
    return this.db.withOwner(access.actorOwner, async () => {
      const root = await this.root(access, ontology, input);
      const db = this.db, schema = db.schema;
      const scenarios = (await db.query<{ scenario_id: string }>(`SELECT DISTINCT scenario_id FROM (
        SELECT scenario_id FROM ${schema}.execution_trace t WHERE owner=$1 AND release=ANY($2::text[])
          AND ${traceTaskVisible(schema, 't', '$7')}
          AND (task_id=ANY($3::uuid[]) OR request_id=ANY($4::text[])
            OR ($5::text IS NOT NULL AND external_run_id=$5)
            OR ($6::uuid IS NOT NULL AND pipeline_build_id=$6))
          AND scenario_id IS NOT NULL
        UNION ALL SELECT scenario_id FROM ${schema}.scenario_actions WHERE owner=$1 AND task_id=ANY($3::uuid[])
      ) related ORDER BY scenario_id LIMIT 100`, [
        owner, root.releases, root.taskIds, root.requestIds, input.externalRunId ?? null, input.pipelineBuildId ?? null, access.taskClient,
      ])).rows.map(row => row.scenario_id);

      const rows = (await db.query<TraceRow>(`SELECT t.sequence::text,t.release,t.projection,t.task_id,t.scenario_id,t.request_id,t.external_run_id,t.pipeline_build_id,t.occurred_at,t.event,t.requirements
        FROM ${schema}.execution_trace t
        JOIN ${schema}.releases p ON p.digest=t.release
        WHERE t.owner=$1 AND p.body->>'id'=$11 AND t.sequence>$8::bigint
          AND ${traceTaskVisible(schema, 't', '$12')}
          AND (
            ($10::boolean AND t.task_id=ANY($3::uuid[]))
            OR ($6::text IS NOT NULL AND t.external_run_id=$6)
            OR ($7::uuid IS NOT NULL AND t.pipeline_build_id=$7)
            OR (t.release=ANY($2::text[]) AND (t.task_id=ANY($3::uuid[]) OR t.request_id=ANY($4::text[]) OR t.scenario_id=ANY($5::uuid[])))
          )
        ORDER BY t.sequence::bigint LIMIT $9`,
        [
          owner, root.releases, root.taskIds, root.requestIds, scenarios,
          input.externalRunId ?? null, input.pipelineBuildId ?? null,
          input.after, input.limit + 1, Boolean(input.taskId), ontology, access.taskClient,
        ])).rows;

      const model = await this.metadata.active(ontology);
      const visibleActions = await this.actions(access, ontology, root, scenarios);
      const actionIds = visibleActions.map(row => row.request_id);
      const graph = new Objects(db, model, access);
      const actions = [];
      for (const row of visibleActions) {
        const ref = objectRefSchema.safeParse(row.result);
        const resultRef = ref.success && await this.visibleObject(graph, ref.data) ? ref.data : undefined;
        actions.push({ requestId: row.request_id, taskId: row.task_id, action: row.action, release: row.release,
          projection: row.projection, executorKind: row.executor_kind, executorId: row.executor_id, appliedAt: row.applied_at, journaled: row.changes,
          ...(resultRef ? { resultRef } : {}) });
      }
      const visibleEvents = [];
      const externalRunIds = new Set<string>();
      const pipelineBuildIds = new Set<string>();
      const buildClearanceCache = new Map<string, boolean>();
      const canSeePipelineBuild = async (buildId: string): Promise<boolean> => {
        const cached = buildClearanceCache.get(buildId);
        if (cached !== undefined) return cached;
        const buildRow = (await db.query<{ output_classification: unknown; target_datasource: string }>(
          `SELECT b.output_classification, p.target_datasource
           FROM ${schema}.pipeline_builds b
           JOIN ${schema}.pipeline_definitions p ON p.id = b.pipeline_id
           WHERE b.id=$1 AND b.owner=$2 AND b.ontology=$3`,
          [buildId, owner, ontology],
        )).rows[0];
        let allowed = false;
        if (buildRow) {
          try {
            authorizePipelineBuild(access, model, buildRow.target_datasource, buildRow.output_classification);
            allowed = true;
          } catch {
            allowed = false;
          }
        }
        buildClearanceCache.set(buildId, allowed);
        return allowed;
      };
      for (const row of rows.slice(0, input.limit)) {
        const parsed = events.safeParse(row.event);
        if (!parsed.success || !Array.isArray(row.requirements) || !await access.canReturn(row.requirements)) continue;
        const event = parsed.data;
        const linkedBuildId = row.pipeline_build_id
          ?? (event.kind === 'external-run' ? event.pipelineBuildId ?? null : event.kind === 'pipeline-build' ? event.buildId : null);
        if (linkedBuildId && !(await canSeePipelineBuild(linkedBuildId))) continue;
        const requestId = row.request_id && actionIds.includes(row.request_id) ? row.request_id : null;
        if ((event.kind === 'merge' || event.kind === 'action-read') && !requestId) continue;
        const receipt = event.kind === 'source' ? await this.visibleObject(graph, event.receipt) : undefined;
        if (event.kind === 'source' && !receipt) continue;
        const refs = event.kind === 'document' ? [event.ref] : event.kind === 'egress' ? event.documentRefs ?? [] : [];
        if (!await this.referencesVisible(graph, refs)) continue;
        const evidence = receipt?.properties.evidence;
        if (row.external_run_id) externalRunIds.add(row.external_run_id);
        if (linkedBuildId) pipelineBuildIds.add(linkedBuildId);
        visibleEvents.push({ sequence: row.sequence, at: row.occurred_at, release: row.release, projection: row.projection,
          taskId: row.task_id, scenarioId: row.scenario_id, requestId,
          ...(row.external_run_id ? { externalRunId: row.external_run_id } : {}),
          ...(linkedBuildId ? { pipelineBuildId: linkedBuildId } : {}),
          ...event,
          ...(typeof evidence === 'string' ? { evidence } : {}) });
      }
      const { effects, external } = await this.outcomes(access, root, actionIds);
      const history = (await db.query<{ request_id: string; sequence: string; type: string; id: string }>(`SELECT request_id,sequence::text,type,id
        FROM ${schema}.edit_history WHERE owner=$1 AND request_id=ANY($2::text[]) ORDER BY sequence::bigint LIMIT 100`,
        [owner, actionIds])).rows;
      const visibleHistory = [];
      for (const row of history)
        if (await this.visibleObject(graph, row)) visibleHistory.push({ requestId: row.request_id, sequence: row.sequence });

      const sources = root.taskIds.length ? (await db.query<{ name: string; state: string }>(`SELECT name,state FROM ${schema}.source_calls
        WHERE task_id=ANY($1::uuid[]) AND name=ANY($2::text[]) ORDER BY name`, [
        root.taskIds, visibleEvents.flatMap(event => event.kind === 'source' && event.callId ? [event.callId] : []),
      ])).rows : [];
      if (!await access.canReturn(access.dataRequirements())) throw new PermissionDenied('Trace permissions changed');
      return {
        taskId: root.taskId, state: root.state, release: root.release, projection: root.projection,
        externalRunIds: [...externalRunIds].sort(),
        pipelineBuildIds: [...pipelineBuildIds].sort(),
        events: visibleEvents,
        actions,
        editHistory: visibleHistory,
        sourceCalls: sources.map(row => ({ callId: row.name, state: row.state })),
        effects, external,
        ...(rows.length > input.limit ? { next: rows[input.limit - 1]!.sequence } : {}),
      };
    });
  }

  private async root(access: Access, ontology: string, input: z.output<typeof executionTraceSchema>): Promise<Root> {
    const { db } = this, { owner } = access.principal;
    if (input.taskId) {
      const row = (await db.query<{ id: string; release: string; projection: string; state: string }>(`SELECT t.id,t.release,p.projection,t.state
        FROM ${db.schema}.tasks t JOIN ${db.schema}.releases p ON p.digest=t.release
        WHERE t.id=$1 AND t.owner=$2 AND p.body->>'id'=$3
          AND ($4::text IS NULL OR t.input->>'paClient'=$4)`, [input.taskId, owner, ontology, access.taskClient])).rows[0];
      if (row) return { taskId: row.id, taskIds: [row.id], requestIds: [], release: row.release, releases: [row.release], projection: row.projection, state: row.state };
    } else if (input.requestId) {
      const row = (await db.query<ActionRow>(`SELECT a.action,a.task_id,a.release,p.projection FROM ${db.schema}.actions a
        JOIN ${db.schema}.releases p ON p.digest=a.release WHERE a.owner=$1 AND a.request_id=$2 AND p.body->>'id'=$3
          AND ${actionTaskVisible(db.schema, '$4')}`,
        [owner, input.requestId, ontology, access.taskClient])).rows[0];
      if (row && access.allows({ ontology, permission: 'apply_action', resource: resource(ontology, 'action', row.action) }))
        return {
          taskId: row.task_id,
          taskIds: row.task_id ? [row.task_id] : [],
          requestIds: [input.requestId],
          release: row.release,
          releases: [row.release],
          projection: row.projection,
        };
    } else if (input.externalRunId || input.pipelineBuildId) {
      if (input.pipelineBuildId) {
        const buildRow = (await db.query<{ output_classification: unknown; target_datasource: string }>(
          `SELECT b.output_classification, p.target_datasource
           FROM ${db.schema}.pipeline_builds b
           JOIN ${db.schema}.pipeline_definitions p ON p.id = b.pipeline_id
           WHERE b.id=$1 AND b.owner=$2 AND b.ontology=$3`,
          [input.pipelineBuildId, owner, ontology],
        )).rows[0];
        if (!buildRow) throw new NotFound('Execution trace is unavailable');
        try {
          const activeModel = await this.metadata.active(ontology);
          authorizePipelineBuild(access, activeModel, buildRow.target_datasource, buildRow.output_classification);
        } catch {
          throw new NotFound('Execution trace is unavailable');
        }
      }
      const matches = (await db.query<{ release: string; projection: string; task_id: string | null; request_id: string | null }>(
        `SELECT DISTINCT t.release, p.projection, t.task_id, t.request_id
         FROM ${db.schema}.execution_trace t
         JOIN ${db.schema}.releases p ON p.digest=t.release
         WHERE t.owner=$1 AND p.body->>'id'=$2
           AND ${traceTaskVisible(db.schema, 't', '$5')}
           AND (($3::text IS NOT NULL AND t.external_run_id=$3) OR ($4::uuid IS NOT NULL AND t.pipeline_build_id=$4))`,
        [owner, ontology, input.externalRunId ?? null, input.pipelineBuildId ?? null, access.taskClient],
      )).rows;
      if (matches.length) {
        const first = matches[0]!;
        const taskIds = [...new Set(matches.map(m => m.task_id).filter((v): v is string => Boolean(v)))];
        const requestIds = [...new Set(matches.map(m => m.request_id).filter((v): v is string => Boolean(v)))];
        const releases = [...new Set(matches.map(m => m.release))];
        return {
          taskId: taskIds[0] ?? null,
          taskIds,
          requestIds,
          release: first.release,
          releases,
          projection: first.projection,
        };
      }
    }
    throw new NotFound('Execution trace is unavailable');
  }

  private async actions(access: Access, ontology: string, root: Root, scenarios: string[]) {
    const { db } = this, schema = db.schema;
    const rows = (await db.query<ActionRow>(`SELECT a.request_id,a.action,a.release,p.projection,
      coalesce(a.task_id,history.task_id) AS task_id,a.applied_at,a.executor_kind,a.executor_id,a.result,
      EXISTS(SELECT 1 FROM ${schema}.action_changes j WHERE j.owner=a.owner AND j.request_id=a.request_id) AS changes
      FROM ${schema}.actions a JOIN ${schema}.releases p ON p.digest=a.release
      LEFT JOIN LATERAL (
        SELECT h.task_id::uuid AS task_id FROM ${schema}.edit_history h
        WHERE a.task_id IS NULL AND h.owner=a.owner AND h.release=a.release AND h.request_id=a.request_id
          AND h.task_id=ANY($3::text[]) LIMIT 1
      ) history ON true
      WHERE a.owner=$1 AND a.release=ANY($2::text[])
        AND ${actionTaskVisible(schema, '$7')}
        AND (a.task_id=ANY($4::uuid[]) OR a.request_id=ANY($5::text[]) OR history.task_id IS NOT NULL
          OR EXISTS(SELECT 1 FROM ${schema}.execution_trace t
          WHERE t.owner=a.owner AND t.release=a.release AND t.request_id=a.request_id AND t.scenario_id=ANY($6::uuid[])
            AND t.event->>'kind'='merge' AND ${traceTaskVisible(schema, 't', '$7')}))
      ORDER BY a.applied_at,a.request_id LIMIT 100`, [
      access.principal.owner, root.releases, root.taskIds, root.taskIds, root.requestIds, scenarios, access.taskClient,
    ])).rows;
    return rows.filter(row => {
      const actionResource = resource(ontology, 'action', row.action);
      if (!access.allows({ ontology, permission: 'apply_action', resource: actionResource })) return false;
      access.require(ontology, 'apply_action', actionResource, true);
      return true;
    });
  }

  private async outcomes(access: Access, root: Root, requestIds: string[]) {
    const { db } = this, { owner } = access.principal;
    const rows = (await db.query<{ id: string; request_id: string; state: string; attempts: number; requirements: Requirement[] }>(
      `SELECT id,request_id,state,attempts,requirements FROM ${db.schema}.action_effects
        WHERE owner=$1 AND release=ANY($2::text[]) AND request_id=ANY($3::text[]) ORDER BY id LIMIT 100`, [owner, root.releases, requestIds])).rows;
    const effects = [];
    for (const row of rows)
      if (Array.isArray(row.requirements) && await access.canReturn(row.requirements))
        effects.push({ id: row.id, requestId: row.request_id, state: row.state, attempts: row.attempts });

    const receipts = (await db.query<{ operation_key: string; request_id: string | null; effect_id: string | null; state: string;
      created_at: Date; updated_at: Date; requirements: Requirement[] }>(`SELECT op.operation_key,coalesce(effect.request_id,op.request_id) AS request_id,
      effect.id AS effect_id,op.state,op.created_at,op.updated_at,op.requirements
      FROM ${db.schema}.external_operations op LEFT JOIN ${db.schema}.action_effects effect
        ON effect.owner=op.owner AND effect.id=op.operation_key AND effect.id=ANY($4::text[])
      WHERE op.owner=$1 AND (op.task_id=ANY($2::uuid[]) OR op.request_id=ANY($3::text[]) OR effect.id IS NOT NULL)
        AND ${traceTaskVisible(db.schema, 'op', '$5')}
        ORDER BY op.created_at,op.operation_key LIMIT 100`, [owner, root.taskIds, requestIds, effects.map(row => row.id), access.taskClient])).rows;
    const external = [];
    for (const row of receipts)
      if (Array.isArray(row.requirements) && await access.canReturn(row.requirements))
        external.push({ receiptId: row.operation_key, requestId: row.request_id && requestIds.includes(row.request_id) ? row.request_id : null,
          effectId: row.effect_id, state: row.state, dispatchedAt: row.created_at, updatedAt: row.updated_at });
    return { effects, external };
  }

  private async referencesVisible(graph: Objects, refs: ObjectRef[]) {
    for (const ref of refs)
      if (!await this.visibleObject(graph, ref)) return false;
    return true;
  }

  private async visibleObject(graph: Objects, ref: ObjectRef) {
    const { model, access } = graph;
    if (!model.objects.has(ref.type) || !access.canRead(model, ref.type)) return;
    try {
      const item = await graph.read({ type: ref.type, id: ref.id });
      if (item.properties[model.object(ref.type).primaryKey] === ref.id) return item;
    } catch (error) {
      if (!(error instanceof PermissionDenied || error instanceof NotFound)) throw error;
    }
  }
}
