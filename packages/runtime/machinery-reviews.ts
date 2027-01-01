import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, NotFound, requireScope } from '../core/identity.js';
import { ontologyName } from '../ontology/schema.js';
import { Access, PermissionDenied } from './access.js';
import { decodeWorkerPrincipal } from './stored-principal.js';
import type { Database, Sql } from './database.js';
import { analyzeMachinery, listMachineryProcesses, machineryAnalysisSchema } from './machinery-analysis.js';
import type { Metadata } from './metadata.js';
import type { PublishedOntology } from './published-ontology.js';
import { runEvaluationSuiteSchema, type ScenarioEvaluations } from './scenario-evaluation.js';

const day = 86400000;
export const machineryReviewSchema = z.strictObject({
  id: z.uuid().optional(),
  revision: z.number().int().min(0).default(0),
  name: z.string().min(1).max(200),
  type: ontologyName,
  periodDays: z.number().int().min(1).max(90).default(7),
  durationClock: z.enum(['recordedAt', 'observedAt']).default('recordedAt'),
  minCases: z.number().int().min(1).max(20000).default(2),
  enabled: z.boolean().default(false),
  evaluation: runEvaluationSuiteSchema.optional(),
});
const reviewDefinition = machineryReviewSchema.omit({ id: true, revision: true, enabled: true });
const checkpointSchema = z.strictObject({
  release: z.string(), from: z.iso.datetime(), to: z.iso.datetime(),
  evaluation: z.strictObject({ run: z.uuid(), rejected: z.number().int().nonnegative(), completed: z.number().int().nonnegative() }).optional(),
});
type Checkpoint = z.output<typeof checkpointSchema>;
type RuleRow = {
  id: string; owner: string; actor_owner?: string | null; ontology: string; revision: number; enabled: boolean;
  body: { machineryReview: unknown; checkpoint?: unknown; attemptedRelease?: string }; scopes: unknown;
  last_scan: Date | null; last_scan_us?: string | null; error: string | null;
};

export class MachineryReviews {
  constructor(private readonly db: Database, private readonly metadata: Metadata, private readonly evaluations?: ScenarioEvaluations) {}

  private definition(access: Access, model: PublishedOntology, row: RuleRow) {
    const definition = reviewDefinition.parse(row.body.machineryReview);
    if (!listMachineryProcesses(access, model).items.some(process => process.type === definition.type))
      throw new NotFound('Machinery review is unavailable');
    return definition;
  }

  async save(access: Access, model: PublishedOntology, input: z.output<typeof machineryReviewSchema>) {
    requireScope(access.principal, 'ontology:read');
    if ((input.id === undefined) !== (input.revision === 0)) throw new Conflict('Supply the current revision when updating a review');
    const { id, revision, enabled, ...definition } = input;
    if (!listMachineryProcesses(access, model).items.some(process => process.type === input.type))
      throw new NotFound('Machinery process is unavailable');
    if (definition.evaluation) requireScope(access.principal, 'ontology:write');
    const owner = access.principal.owner;
    access.requireWriteScope(owner);
    type Saved = { id: string; revision: number };
    return this.db.transaction(async client => {
      await access.refresh(client);
      access.requireWriteScope(owner);
      if ((await this.metadata.active(model.document.id, client)).release !== model.release)
        throw new Conflict('The process publication changed');
      const body = { machineryReview: definition };
      const scopes = JSON.stringify(access.principal.scopes);
      const { clientId, memberAccess } = access.principal;
      const result = id
        ? await this.db.query<Saved>(`UPDATE ${this.db.schema}.object_rules
            SET name=$4,body=$5,enabled=$6,scopes=$7,actor_owner=$9,client_id=$10,member_access=$11,revision=revision+1,error=NULL,last_scan=NULL
            WHERE id=$1 AND owner=$2 AND ontology=$3 AND revision=$8 AND body ? 'machineryReview'
            RETURNING id,revision`, [id, owner, model.document.id, input.name, body, enabled, scopes, revision, access.actorOwner, clientId ?? null, memberAccess ?? null], client)
        : await this.db.query<Saved>(`INSERT INTO ${this.db.schema}.object_rules(id,owner,actor_owner,ontology,name,body,revision,enabled,scopes,client_id,member_access)
            VALUES($1,$2,$3,$4,$5,$6,1,$7,$8,$9,$10) RETURNING id,revision`,
          [randomUUID(), owner, access.actorOwner, model.document.id, input.name, body, enabled, scopes, clientId ?? null, memberAccess ?? null], client);
      if (!result.rowCount) throw new Conflict('Machinery review changed or is unavailable');
      return { ...definition, ...result.rows[0]!, enabled };
    });
  }

  async list(access: Access, model: PublishedOntology) {
    const types = listMachineryProcesses(access, model).items.map(process => process.type);
    const { rows } = await this.db.query<RuleRow>(`SELECT * FROM ${this.db.schema}.object_rules
      WHERE owner=$1 AND ontology=$2 AND body->'machineryReview'->>'type'=ANY($3::text[])
      ORDER BY name,id LIMIT 101`, [access.principal.owner, model.document.id, types]);
    return { items: rows.slice(0, 100).map(row => ({
      ...reviewDefinition.parse(row.body.machineryReview), id: row.id, revision: row.revision, enabled: row.enabled,
      lastScan: row.last_scan, checkpoint: row.body.checkpoint ? checkpointSchema.parse(row.body.checkpoint) : null,
      error: row.error, status: row.error ? 'failed' : !row.body.checkpoint ? 'pending'
        : checkpointSchema.parse(row.body.checkpoint).release !== model.release ? 'stale' : 'ready',
    })), hasMore: rows.length > 100 };
  }

  private async report(access: Access, model: PublishedOntology, row: RuleRow, checkpoint: Checkpoint) {
    const definition = this.definition(access, model, row);
    if (checkpoint.release !== model.release) throw new Conflict('The publication changed. Run the review again.');
    return this.db.withOwner(access.actorOwner, () => analyzeMachinery(this.db, access, model,
      machineryAnalysisSchema.parse({
        type: definition.type, from: checkpoint.from, to: checkpoint.to,
        mining: { minCases: definition.minCases }, includeIdle: false, durationClock: definition.durationClock,
      })));
  }

  /**
   * Phase 1 (read-only, 0ms publication advisory lock): runs process mining analysis and any optional
   * scenario evaluation trial completely outside the `pg_advisory_xact_lock_shared('publication', ontology)`
   * commit transaction so heavy analysis cannot block `Metadata.activate({ online: true })`.
   */
  private async prepareCompute(access: Access, model: PublishedOntology, row: RuleRow, refreshOnly = false) {
    if ((await this.metadata.active(model.document.id)).release !== model.release)
      throw new Conflict('The process publication changed');
    const definition = this.definition(access, model, row);
    const to = (await this.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!.at;
    const previous = refreshOnly ? checkpointSchema.parse(row.body.checkpoint) : undefined;
    const checkpoint: Checkpoint = { release: model.release, to: previous?.to ?? to.toISOString(),
      from: previous?.from ?? new Date(to.getTime() - definition.periodDays * day).toISOString() };
    const report = await this.report(access, model, row, checkpoint);
    await this.db.withOwner(access.actorOwner, async () => {
      if (!await access.canReturn(access.dataRequirements()))
        throw new Conflict('Machinery review permissions changed');
    });
    let preparedEval: Awaited<ReturnType<ScenarioEvaluations['prepareSuiteRun']>> | undefined;
    if (definition.evaluation && !refreshOnly) {
      requireScope(access.principal, 'ontology:write');
      access.requireWriteScope(access.principal.owner);
      if (!this.evaluations) throw new Conflict('Scheduled evaluation is unavailable');
      preparedEval = await this.evaluations.prepareSuiteRun(access, model, definition.evaluation);
      checkpoint.evaluation = {
        run: preparedEval.result.run,
        rejected: preparedEval.result.summary.reduce((sum, variant) => sum + variant.rejected, 0),
        completed: preparedEval.result.summary.reduce((sum, variant) => sum + variant.completed, 0),
      };
    }
    return { definition, to, checkpoint, report, preparedEval };
  }

  /**
   * Phase 2 (short atomic commit): locks the review row FIRST (`FOR UPDATE [SKIP LOCKED]`), briefly acquires
   * `pg_advisory_xact_lock_shared('publication', ontology)` to confirm the active release has not switched,
   * re-verifies permissions, persists any evaluation receipt, and updates the checkpoint.
   */
  private async commitCompute(
    access: Access,
    model: PublishedOntology,
    row: RuleRow,
    prepared: Awaited<ReturnType<MachineryReviews['prepareCompute']>>,
    refreshOnly: boolean,
    skipLocked: boolean,
  ): Promise<
    | { status: 'committed'; report: Awaited<ReturnType<MachineryReviews['report']>> }
    | { status: 'skip_candidate' }
    | { status: 'release_changed' }
  > {
    return this.db.transaction(async client => {
      const locked = (
        await this.db.query<RuleRow>(
          `SELECT *, to_char(last_scan AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS last_scan_us
           FROM ${this.db.schema}.object_rules
           WHERE id=$1 AND owner=$2 AND ontology=$3 AND revision=$4 AND body ? 'machineryReview'
             ${skipLocked ? 'AND enabled FOR UPDATE SKIP LOCKED' : 'FOR UPDATE'}`,
          [row.id, row.owner, row.ontology, row.revision],
          client,
        )
      ).rows[0];
      if (!locked) {
        if (skipLocked) return { status: 'skip_candidate' as const };
        throw new Conflict('Machinery review changed or is unavailable');
      }
      if (skipLocked) {
        if ((locked.last_scan_us ?? null) !== (row.last_scan_us ?? null)
            || (locked.body.attemptedRelease ?? null) !== (row.body.attemptedRelease ?? null)) {
          return { status: 'skip_candidate' as const };
        }
      }

      await this.db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))',
        [this.db.lockKey('publication', model.document.id)], client);
      if ((await this.metadata.active(model.document.id, client)).release !== model.release) {
        if (skipLocked) return { status: 'release_changed' as const };
        throw new Conflict('The process publication changed');
      }
      let securityDrifted = false;
      await this.db.withTransactionOwner(client, access.actorOwner, async () => {
        try {
          await access.refresh(client);
        } catch (error) {
          if (skipLocked && error instanceof PermissionDenied && error.message === 'Permission changed during execution') {
            securityDrifted = true;
            return;
          }
          throw error;
        }
        // Exclude temporary trial-variant scenario row requirements (rolled back at SAVEPOINT scenario_variant)
        // while still re-verifying all live row, security-digest, grant, and org read/write scope requirements.
        const liveRequirements = access.dataRequirements().filter(req => !req.row?.scenario);
        if (
          !await access.canReturn(liveRequirements, client)
          || !access.canReadScope(access.principal.owner)
          || (prepared.preparedEval && !access.canWriteScope(access.principal.owner))
        ) {
          throw new Conflict('Machinery review permissions changed');
        }
      });
      if (securityDrifted) return { status: 'release_changed' as const };
      if (prepared.preparedEval) {
        if (!this.evaluations) throw new Conflict('Scheduled evaluation is unavailable');
        await this.evaluations.persistSuiteRun(access, model, prepared.preparedEval, client);
      }
      // Persist the authorized analysis window, not a cache of protected object data.
      await this.db.query(`UPDATE ${this.db.schema}.object_rules SET last_scan=$2,error=NULL,body=$3 WHERE id=$1`,
        [row.id, refreshOnly ? row.last_scan : prepared.to, {
          machineryReview: prepared.definition,
          checkpoint: prepared.checkpoint,
          attemptedRelease: model.release,
        }], client);
      return { status: 'committed' as const, report: prepared.report };
    });
  }

  async read(access: Access, model: PublishedOntology, id: string, run: boolean) {
    const result = await this.db.query<RuleRow>(`SELECT * FROM ${this.db.schema}.object_rules
      WHERE id=$1 AND owner=$2 AND ontology=$3 AND body ? 'machineryReview'`,
      [id, access.principal.owner, model.document.id]);
    const row = result.rows[0];
    if (!row) throw new NotFound('Machinery review is unavailable');
    if (run) {
      const prepared = await this.prepareCompute(access, model, row, false);
      const committed = await this.commitCompute(access, model, row, prepared, false, false);
      if (committed.status !== 'committed') throw new Conflict('Machinery review changed or is unavailable');
      return committed.report;
    }
    if (!row.body.checkpoint) throw new Conflict('This Machinery review has no completed analysis');
    return this.report(access, model, row, checkpointSchema.parse(row.body.checkpoint));
  }

  async scanOne(): Promise<boolean> {
    const due = `(rule.last_scan IS NULL OR rule.last_scan <= clock_timestamp() -
      (rule.body->'machineryReview'->>'periodDays')::integer * interval '24 hours')`;
    const candidates = (
      await this.db.query<RuleRow & { current_release: string; periodic_due: boolean }>(
        `SELECT rule.*,
          to_char(rule.last_scan AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS last_scan_us,
          ontology.release AS current_release,${due} AS periodic_due
        FROM ${this.db.schema}.object_rules rule JOIN ${this.db.schema}.ontology ontology ON ontology.id=rule.ontology
        WHERE rule.enabled AND rule.body ? 'machineryReview'
          AND (${due} OR (rule.body ? 'checkpoint'
            AND rule.body->'checkpoint'->>'release' IS DISTINCT FROM ontology.release
            AND rule.body->>'attemptedRelease' IS DISTINCT FROM ontology.release))
        ORDER BY rule.last_scan NULLS FIRST,rule.id`,
      )
    ).rows;
    if (!candidates.length) return false;

    for (const row of candidates) {
      const lockKey = this.db.lockKey('machinery-review', row.id);
      const lockClient = await this.db.pool.connect();
      let locked = false;
      let releaseWithError = false;
      try {
        const acquired = await lockClient.query<{ locked: boolean }>(
          'SELECT pg_try_advisory_lock(hashtextextended($1, 0)) AS locked',
          [lockKey],
        );
        locked = Boolean(acquired.rows[0]?.locked);
        if (!locked) continue;

        let releaseAtStart = row.current_release;
        try {
          const actorOwner = row.actor_owner ?? row.owner;
          const principal = decodeWorkerPrincipal(row.owner, row, actorOwner);
          requireScope(principal, 'ontology:read');
          const model = await this.metadata.active(row.ontology);
          releaseAtStart = model.release;
          const access = await Access.load(this.db, principal);
          const prepared = await this.prepareCompute(access, model, row, !row.periodic_due);
          const result = await this.commitCompute(access, model, row, prepared, !row.periodic_due, true);
          if (result.status === 'skip_candidate') continue;
          return true;
        } catch (error) {
          const code = (error as { code?: string }).code;
          if (code === '55P03' || code === '40001' || code === '40P01') return true;
          // If publication or security epoch drifted mid-computation, abort cleanly without stamping an error.
          try {
            if ((await this.metadata.active(row.ontology)).release !== releaseAtStart) return true;
          } catch { /* fall through to error recording */ }
          if (error instanceof PermissionDenied && error.message === 'Permission changed during execution') {
            return true;
          }
          if (!(error instanceof NotFound || error instanceof Conflict || error instanceof PermissionDenied || error instanceof z.ZodError) && !code)
            process.stderr.write('Machinery review scan failed\n');
          const updated = await this.db.query(`UPDATE ${this.db.schema}.object_rules
            SET last_scan=CASE WHEN $2 THEN clock_timestamp() ELSE last_scan END,
            body=jsonb_set(body,'{attemptedRelease}',to_jsonb($3::text)),
            error='Review failed; verify process permissions, publication and analysis window'
            WHERE id=$1 AND revision=$4 AND enabled
              AND to_char(last_scan AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') IS NOT DISTINCT FROM $5
              AND (body->>'attemptedRelease') IS NOT DISTINCT FROM $6`,
            [row.id, row.periodic_due, releaseAtStart, row.revision, row.last_scan_us ?? null, row.body.attemptedRelease ?? null]);
          if (!updated.rowCount) continue;
          return true;
        }
      } finally {
        if (locked) {
          try {
            await lockClient.query('SELECT pg_advisory_unlock(hashtextextended($1, 0))', [lockKey]);
          } catch {
            releaseWithError = true;
          }
        }
        lockClient.release(releaseWithError);
      }
    }
    return false;
  }
}
