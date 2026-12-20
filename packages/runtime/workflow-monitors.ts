import { randomUUID } from 'node:crypto';
import { publicationHistory, requireIndependentReviewer } from './workflow-evidence.js';
import { checkPolicy } from './workflow-graph-policy.js';
import type { Automation } from './automation.js';
import { z } from 'zod';
import { Conflict, NotFound, PermissionDenied, requireScope } from '../core/identity.js';
import { objectRefSchema } from '../ontology/schema.js';
import { Access, type ScopedPrincipal } from './access.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import { Objects } from './objects.js';
import { isSharedScopeOwner } from './organizations.js';
import { inspectWorkflowAdoption, inspectWorkflowAdoptionSchema } from './workflow-adoption.js';

const id = z.uuid().transform(s => s.toLowerCase());
export const workflowMonitorSchema = inspectWorkflowAdoptionSchema.safeExtend({
  expectedGeneration: z.string().regex(/^[1-9][0-9]{0,18}$/).refine(s => BigInt(s) <= 9223372036854775807n),
});
export const configureMonitorSchema = workflowMonitorSchema.safeExtend({ enabled: z.boolean() });
export const adjudicateOutcomeSchema = workflowMonitorSchema.safeExtend({ runId: id, accepted: z.boolean() });
type Target = z.output<typeof workflowMonitorSchema>;
type Schedule = Target & { owner: string; principal: ScopedPrincipal };

// Like workflow_runs, the dispatch index is visible to workers. All observations,
// alerts and adjudications live separately under owner isolation.
export function workflowMonitorTables(s: string) {
  return `
    CREATE TABLE IF NOT EXISTS ${s}.workflow_monitor_schedule (
      owner text NOT NULL, ontology text NOT NULL, workflow_id uuid NOT NULL,
      generation bigint NOT NULL, base_revision integer NOT NULL, candidate_revision integer NOT NULL,
      principal jsonb NOT NULL, enabled boolean NOT NULL, stopped text,
      due_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (owner,ontology,workflow_id,generation)
    );
    CREATE TABLE IF NOT EXISTS ${s}.workflow_monitor_reports (
      owner text NOT NULL, ontology text NOT NULL, workflow_id uuid NOT NULL, generation bigint NOT NULL,
      report jsonb NOT NULL, checked_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (owner,ontology,workflow_id,generation)
    );
    CREATE TABLE IF NOT EXISTS ${s}.workflow_monitor_alerts (
      owner text NOT NULL, ontology text NOT NULL, workflow_id uuid NOT NULL, generation bigint NOT NULL,
      reason text NOT NULL, observed_at timestamptz NOT NULL DEFAULT now(),
      PRIMARY KEY (owner,ontology,workflow_id,generation,reason)
    );
    CREATE TABLE IF NOT EXISTS ${s}.workflow_outcomes (
      owner text NOT NULL, ontology text NOT NULL, run_id uuid PRIMARY KEY REFERENCES ${s}.workflow_runs(id) ON DELETE CASCADE,
      accepted boolean NOT NULL, reviewer text NOT NULL, adjudicated_at timestamptz NOT NULL DEFAULT now(),
      review_evidence_digest text
    )`;
}

export const workflowMonitorIndex = {
  name: 'workflow_monitor_due', table: 'workflow_monitor_schedule', definition: '(ontology,due_at) WHERE enabled',
};

export async function initializeWorkflowMonitors(db: Database) {
  const { name, table, definition } = workflowMonitorIndex;
  await db.query(`${workflowMonitorTables(db.schema)};
    ALTER TABLE ${db.schema}.workflow_outcomes ADD COLUMN IF NOT EXISTS review_evidence_digest text;
    CREATE INDEX IF NOT EXISTS ${name} ON ${db.schema}.${table} ${definition}`);
}

function authorize(access: Access, ontology: string, write = false) {
  requireScope(access.principal, 'ontology:read');
  requireScope(access.principal, 'tasks:read');
  if (write) requireScope(access.principal, 'ontology:write');
  access.require(ontology, 'manage_definition', ontology, true);
  access.requireWriteScope(access.principal.owner);
}

export class WorkflowMonitors {
  constructor(private db: Database, private metadata: Metadata, private ontology: string, private automation?: Automation) {}

  private async scope(access: Access, client: Sql, write = false) {
    await this.db.setOwner(client, access.actorOwner);
    await access.refresh(client);
    authorize(access, this.ontology, write);
    return access.principal.owner;
  }

  async adjudicate(access: Access, raw: unknown) {
    const { runId, accepted, ...target } = adjudicateOutcomeSchema.parse(raw);
    const db = this.db;
    return db.transaction(async client => {
      const owner = await this.scope(access, client, true);
      // Hold the publication lock through insertion, including on re-publication of the same revision.
      const report = await inspectWorkflowAdoption(db, this.metadata, this.ontology, access, target, client);
      if (!report.baseline || !report.candidate) throw new Conflict('Requires adjacent verified publications');
      const { rows: [run] } = await db.query<{
        executor: string;
        publisher: string;
        objectRef: unknown;
      }>(`
        SELECT coalesce(r.actor_owner,r.owner) AS executor,p.actor AS publisher,r.object_ref AS "objectRef"
        FROM ${db.schema}.workflow_runs r
        JOIN ${db.schema}.workflow_publications p ON p.workflow_id=r.workflow_id AND p.owner=r.owner
          AND p.ontology=r.ontology AND p.release=r.release AND p.generation=r.publication_generation
          AND p.revision=r.workflow_revision AND p.target_type=r.object_ref->>'type'
        JOIN ${db.schema}.workflow_revisions v ON v.workflow_id=p.workflow_id AND v.owner=p.owner
          AND v.ontology=p.ontology AND v.revision=p.revision AND v.body_digest=p.body_digest AND v.body=r.body
        WHERE r.owner=$1 AND r.ontology=$2 AND r.workflow_id=$3 AND r.id=$4
          AND p.generation IN ($5::bigint,$6::bigint) AND p.release=$7
          AND r.state='completed' AND r.attempts>0 AND p.kind IN ('publish','rollback') FOR SHARE OF r`,
      [owner, this.ontology, target.workflowId, runId, report.baseline.generation, report.candidate.generation, report.release], client);
      if (!run) throw new NotFound('Completed published run unavailable');
      const model = await this.metadata.active(this.ontology,client,true);
      const { origin } = await publicationHistory(db,client,owner,model,target.workflowId,target.expectedGeneration);
      requireIndependentReviewer(access.actorOwner,run.executor,run.publisher,origin);
      const graph = new Objects(db, model, access, client);
      const object = objectRefSchema.parse(run.objectRef);
      await graph.read(object);
      const steps = await db.query<{ requirements: Parameters<Access['canReturn']>[0]; read_markings: unknown }>(
        `SELECT requirements, read_markings FROM ${db.schema}.workflow_steps WHERE run_id=$1 ORDER BY position`,
        [runId], client,
      );
      for (const step of steps.rows) {
        const requirements = isSharedScopeOwner(access.principal.owner)
          ? access.rebindCollaborativeRequirements(step.requirements) : step.requirements;
        if (!Array.isArray(step.read_markings)
          || !step.read_markings.every((k: string) => access.securityMarkings.includes(k))
          || !await access.canReturn(requirements, client)) {
          throw new PermissionDenied('Review requires visible workflow steps');
        }
      }
      await this.scope(access, client, true);
      if (!await access.canReturn(access.dataRequirements(), client)) {
        throw new PermissionDenied('Review permissions changed');
      }
      const saved = await db.query(`INSERT INTO ${db.schema}.workflow_outcomes(owner,ontology,run_id,accepted,reviewer)
        VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, [owner, this.ontology, runId, accepted, access.actorOwner], client);
      if (!saved.rowCount) throw new Conflict('Run already adjudicated');
      return { ...target, runId, accepted, reviewer: access.actorOwner };
    });
  }

  async configure(access: Access, raw: unknown) {
    const { enabled, ...target } = configureMonitorSchema.parse(raw);
    const db = this.db;
    return db.transaction(async client => {
      const owner = await this.scope(access, client, true);
      const params = [owner, this.ontology, target.workflowId, target.expectedGeneration,
        target.baseRevision, target.candidateRevision];
      if (enabled) {
        const report = await inspectWorkflowAdoption(db, this.metadata, this.ontology, access, target, client);
        if (!report.baseline || !report.candidate) throw new Conflict('Requires adjacent verified publications');
        await db.query(`INSERT INTO ${db.schema}.workflow_monitor_schedule
          (owner,ontology,workflow_id,generation,base_revision,candidate_revision,principal,enabled)
          VALUES ($1,$2,$3,$4,$5,$6,$7,true)
          ON CONFLICT (owner,ontology,workflow_id,generation) DO UPDATE
          SET enabled=true, stopped=NULL, principal=excluded.principal, due_at=now()`,
        [...params, access.principal], client);
        await db.query(`DELETE FROM ${db.schema}.workflow_monitor_reports
          WHERE owner=$1 AND ontology=$2 AND workflow_id=$3 AND generation=$4`, params.slice(0, 4), client);
      } else {
        const changed = await db.query(`UPDATE ${db.schema}.workflow_monitor_schedule SET enabled=false,stopped='disabled'
          WHERE owner=$1 AND ontology=$2 AND workflow_id=$3 AND generation=$4 AND base_revision=$5 AND candidate_revision=$6`,
        params, client);
        if (!changed.rowCount) throw new NotFound('Monitor unavailable');
      }
      return { ...target, enabled };
    });
  }

  async inspect(access: Access, raw: unknown) {
    const target = workflowMonitorSchema.parse(raw);
    const db = this.db;
    return db.transaction(async client => {
      const owner = await this.scope(access, client);
      const release = (await this.metadata.active(this.ontology, client, true)).release;
      const { rows: [item] } = await db.query(`
        SELECT m.enabled,m.stopped,r.report,r.checked_at AS "checkedAt",
          w.publication_generation=m.generation AND w.published_revision=m.candidate_revision AND w.published_release=$7 AS current,
          (SELECT coalesce(jsonb_agg(jsonb_build_object('reason',reason,'observedAt',observed_at) ORDER BY reason),'[]')
           FROM ${db.schema}.workflow_monitor_alerts a WHERE a.owner=m.owner AND a.ontology=m.ontology
             AND a.workflow_id=m.workflow_id AND a.generation=m.generation) AS alerts
        FROM ${db.schema}.workflow_monitor_schedule m
        LEFT JOIN ${db.schema}.workflow_monitor_reports r USING(owner,ontology,workflow_id,generation)
        LEFT JOIN ${db.schema}.workflows w ON w.id=m.workflow_id AND w.owner=m.owner AND w.ontology=m.ontology
        WHERE m.owner=$1 AND m.ontology=$2 AND m.workflow_id=$3 AND m.generation=$4
          AND m.base_revision=$5 AND m.candidate_revision=$6`,
      [owner, this.ontology, target.workflowId, target.expectedGeneration, target.baseRevision, target.candidateRevision, release], client);
      if (!item) throw new NotFound('Monitor unavailable');
      return { ...target, enabled: Boolean(item.current && item.enabled), checkedAt: item.checkedAt,
        stopped: item.current || item.stopped==='rolled_back' ? item.stopped : 'stale_publication', alerts: item.alerts,
        report: item.current && item.enabled && !item.stopped ? item.report : null };
    });
  }

  private async rollbackRegression(access: Access, client: Sql, target: Target) {
    if (!this.automation) return false;
    const model = await this.metadata.active(this.ontology,client,true);
    const owner = access.principal.owner;
    const { origin,previous,current } = await publicationHistory(this.db,client,owner,model,target.workflowId,target.expectedGeneration);
    if (!origin?.automatic || !origin.autoRollback || !current || !previous) return false;
    if (current.revision !== target.candidateRevision || previous.revision !== target.baseRevision
        || origin.publisher !== access.actorOwner) return false;
    authorize(access,this.ontology,true);
    const policy = checkPolicy(model,{
      owner,actor:access.actorOwner,workflowId:target.workflowId,baseRevision:target.baseRevision,
      expectedGeneration:previous.generation,candidateBodyDigest:current.bodyDigest,
    },this.automation.workflowInputSchema.parse(previous.body),this.automation.workflowInputSchema.parse(current.body));
    if (!origin.policyDigest || !policy.autoRollback || policy.approvedBy === origin.proposer) return false;
    await this.automation.rollbackWorkflow(access,model,{
      id:target.workflowId,revision:previous.revision,targetType:previous.target,
      expectedGeneration:current.generation,requestId:randomUUID(),
    },client);
    return true;
  }

  async tickOne() {
    const db = this.db;
    return db.transaction(async client => {
      const { rows: [row] } = await db.query<Schedule>(`
        SELECT owner,principal,workflow_id AS "workflowId",generation::text AS "expectedGeneration",
          base_revision AS "baseRevision", candidate_revision AS "candidateRevision"
        FROM ${db.schema}.workflow_monitor_schedule
        WHERE enabled AND ontology=$1 AND due_at<=now() ORDER BY due_at LIMIT 1 FOR UPDATE SKIP LOCKED`, [this.ontology], client);
      if (!row) return false;
      const { owner, principal, ...target } = row;
      const params = [owner, this.ontology, target.workflowId, target.expectedGeneration];
      let stopped: string | null = null;
      await db.query('SAVEPOINT monitor_observation', [], client);
      try {
        if (principal.owner !== owner) throw new PermissionDenied('Invalid monitor owner');
        const access = await Access.load(db, principal, client);
        await db.setOwner(client, access.actorOwner);
        const report = await inspectWorkflowAdoption(db, this.metadata, this.ontology, access, target, client);
        if (report.status === 'stale_publication') stopped = report.status;
        await db.query(`INSERT INTO ${db.schema}.workflow_monitor_reports(owner,ontology,workflow_id,generation,report)
          VALUES ($1,$2,$3,$4,$5) ON CONFLICT (owner,ontology,workflow_id,generation)
          DO UPDATE SET report=excluded.report, checked_at=now()`, [...params, report], client);
        for (const reason of report.reasons) {
          await db.query(`INSERT INTO ${db.schema}.workflow_monitor_alerts(owner,ontology,workflow_id,generation,reason)
            VALUES ($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`, [...params, reason], client);
        }
        if (report.status==='regression' && report.rollback) {
          // Preserve monitoring evidence when authorization expired or the rollback cannot be admitted.
          await db.query('SAVEPOINT monitor_recovery',[],client);
          try {
            if (await this.rollbackRegression(access,client,target)) stopped='rolled_back';
          } catch (error) {
            await db.query('ROLLBACK TO SAVEPOINT monitor_recovery',[],client);
            if (!(error instanceof PermissionDenied || error instanceof Conflict || error instanceof NotFound)) throw error;
            stopped='rollback_not_authorized';
          }
        }
      } catch (error) {
        await db.query('ROLLBACK TO SAVEPOINT monitor_observation', [], client);
        stopped = error instanceof PermissionDenied ? 'permission_revoked'
          : error instanceof NotFound ? 'unavailable' : 'observation_failed';
      }
      await db.query(`UPDATE ${db.schema}.workflow_monitor_schedule SET due_at=now()+interval '60 seconds',
        enabled=($5::text IS NULL OR $5='observation_failed'),stopped=$5 WHERE owner=$1 AND ontology=$2 AND workflow_id=$3 AND generation=$4`,
      [...params, stopped], client);
      return true;
    });
  }
}
