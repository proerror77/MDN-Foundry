import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, NotFound } from '../core/identity.js';
import { Access, resource } from './access.js';
import {
  DataConnections,
  InputSnapshots,
  type DataConnectionOptions,
} from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { Metadata, PublishedOntology } from './metadata.js';
import { Pipelines, type PipelineBuildRecord, type PipelinesOptions } from './pipelines.js';

export const configurePipelineSyncScheduleSchema = z.strictObject({
  pipelineId: z.uuid(),
  intervalSeconds: z.number().int().min(10).max(86_400 * 30),
  mode: z.enum(['full', 'incremental']).default('incremental'),
  enabled: z.boolean().default(true),
  startImmediately: z.boolean().default(false),
});

export const setPipelineSyncScheduleEnabledSchema = z.strictObject({
  pipelineId: z.uuid(),
  enabled: z.boolean(),
});

export interface PipelineSyncScheduleRecord {
  id: string;
  owner: string;
  ontology: string;
  pipelineId: string;
  intervalSeconds: number;
  mode: 'full' | 'incremental';
  enabled: boolean;
  nextRunAt: string;
  lastRunAt: string | null;
  lastBuildId: string | null;
  lastError: string | null;
  consecutiveFailures: number;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export async function initializePipelineSyncSchedules(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.pipeline_sync_schedules (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      pipeline_id uuid NOT NULL REFERENCES ${s}.pipeline_definitions(id) ON DELETE CASCADE,
      interval_seconds integer NOT NULL CHECK (interval_seconds >= 10),
      mode text NOT NULL CHECK (mode IN ('full', 'incremental')) DEFAULT 'incremental',
      enabled boolean NOT NULL DEFAULT true,
      next_run_at timestamptz NOT NULL,
      last_run_at timestamptz,
      last_build_id uuid REFERENCES ${s}.pipeline_builds(id),
      last_error text,
      consecutive_failures integer NOT NULL DEFAULT 0,
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, pipeline_id)
    );
    CREATE INDEX IF NOT EXISTS pipeline_sync_schedules_due
      ON ${s}.pipeline_sync_schedules (enabled, next_run_at ASC);
  `);
}

function mapScheduleRow(row: Record<string, unknown>): PipelineSyncScheduleRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    pipelineId: String(row.pipeline_id),
    intervalSeconds: Number(row.interval_seconds),
    mode: row.mode as 'full' | 'incremental',
    enabled: Boolean(row.enabled),
    nextRunAt: new Date(String(row.next_run_at)).toISOString(),
    lastRunAt: row.last_run_at ? new Date(String(row.last_run_at)).toISOString() : null,
    lastBuildId: row.last_build_id ? String(row.last_build_id) : null,
    lastError: row.last_error ? String(row.last_error) : null,
    consecutiveFailures: Number(row.consecutive_failures ?? 0),
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

export interface PipelineSyncTickResult {
  scheduleId: string;
  pipelineId: string;
  owner: string;
  ontology: string;
  ok: boolean;
  build?: PipelineBuildRecord;
  error?: string;
}

export class PipelineSyncScheduler {
  private readonly connections: DataConnections;
  private readonly snapshots: InputSnapshots;
  private readonly pipelines: Pipelines;

  constructor(
    private readonly db: Database,
    options: DataConnectionOptions & Partial<PipelinesOptions>,
  ) {
    this.connections = new DataConnections(db, options);
    this.snapshots = new InputSnapshots(db, options);
    this.pipelines = new Pipelines(db, options);
  }

  async configure(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<PipelineSyncScheduleRecord> {
    const input = configurePipelineSyncScheduleSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    const pipeline = await this.pipelines.get(access, model, input.pipelineId, client);
    access.require(model.document.id, 'ingest_source', resource(model.document.id, 'datasource', pipeline.targetDatasource));

    const nextRunAt = input.startImmediately
      ? new Date()
      : new Date(Date.now() + input.intervalSeconds * 1000);
    const id = randomUUID();
    const row = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `INSERT INTO ${this.db.schema}.pipeline_sync_schedules
          (id, owner, ontology, pipeline_id, interval_seconds, mode, enabled, next_run_at, created_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
         ON CONFLICT (owner, ontology, pipeline_id) DO UPDATE SET
           interval_seconds = excluded.interval_seconds,
           mode = excluded.mode,
           enabled = excluded.enabled,
           next_run_at = excluded.next_run_at,
           created_by = excluded.created_by,
           updated_at = now()
         RETURNING *`,
        [
          id,
          scopeOwner,
          model.document.id,
          pipeline.id,
          input.intervalSeconds,
          input.mode,
          input.enabled,
          nextRunAt,
          access.actorOwner,
        ],
        client,
      );
      return res.rows[0]!;
    });
    return mapScheduleRow(row);
  }

  async list(access: Access, model: PublishedOntology, client?: Sql): Promise<PipelineSyncScheduleRecord[]> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    const rows = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `SELECT * FROM ${this.db.schema}.pipeline_sync_schedules
         WHERE owner=$1 AND ontology=$2
         ORDER BY created_at DESC`,
        [scopeOwner, model.document.id],
        client,
      );
      return res.rows;
    });
    return rows.map(mapScheduleRow);
  }

  async setEnabled(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<PipelineSyncScheduleRecord> {
    const input = setPipelineSyncScheduleEnabledSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    const pipeline = await this.pipelines.get(access, model, input.pipelineId, client);
    access.require(model.document.id, 'ingest_source', resource(model.document.id, 'datasource', pipeline.targetDatasource));
    const row = await this.db.withOwner(access.actorOwner, async () => {
      const res = await this.db.query(
        `UPDATE ${this.db.schema}.pipeline_sync_schedules
         SET enabled=$4, updated_at=now()
         WHERE owner=$1 AND ontology=$2 AND pipeline_id=$3
         RETURNING *`,
        [scopeOwner, model.document.id, pipeline.id, input.enabled],
        client,
      );
      return res.rows[0];
    });
    if (!row) throw new NotFound('Pipeline sync schedule not found');
    return mapScheduleRow(row);
  }

  /**
   * Claims one due enabled schedule using `FOR UPDATE SKIP LOCKED`, captures fresh snapshots (advancing
   * incremental watermarks automatically from the latest snapshot), runs the pipeline under the configuring
   * actor's current live permissions, and updates schedule state.
   */
  async tickOne(metadata: Metadata, now = new Date()): Promise<PipelineSyncTickResult | null> {
    const s = this.db.schema;
    const leaseUntil = new Date(now.getTime() + 60_000);
    const claimed = await this.db.transaction(async client => {
      const { rows } = await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${s}.pipeline_sync_schedules
         WHERE enabled = true AND next_run_at <= $1
         ORDER BY next_run_at ASC
         FOR UPDATE SKIP LOCKED
         LIMIT 1`,
        [now],
        client,
      );
      if (!rows[0]) return null;
      const schedule = mapScheduleRow(rows[0]);
      await this.db.query(
        `UPDATE ${s}.pipeline_sync_schedules SET next_run_at=$2, updated_at=now() WHERE id=$1`,
        [schedule.id, leaseUntil],
        client,
      );
      return schedule;
    });
    if (!claimed) return null;

    const observedAt = now.toISOString();
    try {
      const model = await metadata.active(claimed.ontology);
      const baseAccess = await Access.load(this.db, {
        owner: claimed.createdBy,
        scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
      });
      const access = claimed.owner.startsWith('org:')
        ? baseAccess.forOrganization(claimed.owner.slice(4))
        : baseAccess;
      if (access.principal.owner !== claimed.owner) {
        throw new Conflict('Schedule actor scope does not match target owner');
      }

      const pipeline = await this.pipelines.get(access, model, claimed.pipelineId);
      const inputSnapshots: Record<string, string> = {};
      for (const inputDef of pipeline.definition.inputs) {
        const conn = await this.connections.get(access, model, inputDef.connectionName);
        let watermarkFrom: string | undefined;
        if (claimed.mode === 'incremental' && conn.syncMode === 'incremental') {
          const prior = await this.snapshots.list(access, model, conn.name);
          const latestWm = prior.find(snap => snap.watermarkTo !== null)?.watermarkTo;
          if (latestWm) watermarkFrom = latestWm;
        }
        const snap = await this.snapshots.capture(access, model, {
          connectionName: conn.name,
          observedAt,
          ...(watermarkFrom ? { watermarkFrom } : {}),
        });
        inputSnapshots[inputDef.alias] = snap.id;
      }

      const build = await this.pipelines.run(access, model, {
        pipelineId: pipeline.id,
        inputSnapshots,
        mode: claimed.mode,
        observedAt,
      });

      const nextRunAt = new Date(now.getTime() + claimed.intervalSeconds * 1000);
      await this.db.withOwner(claimed.createdBy, () =>
        this.db.query(
          `UPDATE ${s}.pipeline_sync_schedules
           SET last_run_at=$2, last_build_id=$3, last_error=NULL, consecutive_failures=0, next_run_at=$4, updated_at=now()
           WHERE id=$1`,
          [claimed.id, now, build.id, nextRunAt],
        ),
      );
      return {
        scheduleId: claimed.id,
        pipelineId: claimed.pipelineId,
        owner: claimed.owner,
        ontology: claimed.ontology,
        ok: true,
        build,
      };
    } catch (error) {
      const message = error instanceof Error ? error.message.slice(0, 500) : 'Pipeline sync failed';
      const failures = claimed.consecutiveFailures + 1;
      const backoffSeconds = Math.min(3600, claimed.intervalSeconds * Math.pow(2, Math.min(failures - 1, 4)));
      const nextRunAt = new Date(now.getTime() + backoffSeconds * 1000);
      await this.db.withOwner(claimed.createdBy, () =>
        this.db.query(
          `UPDATE ${s}.pipeline_sync_schedules
           SET last_run_at=$2, last_error=$3, consecutive_failures=$4, next_run_at=$5, updated_at=now()
           WHERE id=$1`,
          [claimed.id, now, message, failures, nextRunAt],
        ),
      );
      return {
        scheduleId: claimed.id,
        pipelineId: claimed.pipelineId,
        owner: claimed.owner,
        ontology: claimed.ontology,
        ok: false,
        error: message,
      };
    }
  }
}
