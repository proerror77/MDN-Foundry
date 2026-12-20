import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { z } from 'zod';
import { Conflict, NotFound, digest } from '../core/identity.js';
import { profileDatabase, profileSummary, type DatabaseProfile } from '../core/database-profile.js';
import { Access, type Permission } from './access.js';
import type { Database, Sql } from './database.js';
import { Metadata, type PublishedOntology } from './metadata.js';
import { Objects } from './objects.js';

export const indexingStreamInputSchema = z.strictObject({
  source: z.string().min(1).max(80), stream: z.string().min(1).max(128),
  mode: z.enum(['batch','stream']).default('stream'), observedAt: z.iso.datetime({offset:true}),
  rows: z.array(z.record(z.string(),z.unknown())).max(1000),
  deleted: z.array(z.string().min(1).max(200)).max(1000).default([]),
});
export const indexingInputSchema = indexingStreamInputSchema.extend({
  offset: z.number().int().positive().max(Number.MAX_SAFE_INTEGER),
  mode: z.enum(['batch','stream']),
});
// Only Pipelines may enqueue a reference to the transformed rows staged in its build transaction.
const replacementSchema = z.strictObject({ buildId: z.uuid(), fingerprint: z.string().regex(/^[a-f0-9]{64}$/) });
const storedInputSchema = indexingInputSchema.extend({ replacement: replacementSchema.optional() });
type StoredInput = z.output<typeof storedInputSchema>;

export type IndexingInput = z.input<typeof indexingInputSchema>;
export type IndexingStreamInput = z.input<typeof indexingStreamInputSchema>;

export async function initializeIndexing(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.index_streams (
    owner text NOT NULL, ontology text NOT NULL, source text NOT NULL, stream text NOT NULL,
    applied_offset bigint NOT NULL DEFAULT 0, updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(owner,ontology,source,stream));
    ALTER TABLE ${db.schema}.index_streams ADD COLUMN IF NOT EXISTS replacement_at timestamptz;
    ALTER TABLE ${db.schema}.index_streams ADD COLUMN IF NOT EXISTS replacement_digest text;
    CREATE TABLE IF NOT EXISTS ${db.schema}.index_transactions (
      id uuid PRIMARY KEY, owner text NOT NULL, ontology text NOT NULL, release text NOT NULL REFERENCES ${db.schema}.releases(digest),
      source text NOT NULL, stream text NOT NULL, offset_value bigint NOT NULL, mode text NOT NULL,
      digest text NOT NULL, input jsonb NOT NULL, scopes jsonb NOT NULL,
      state text NOT NULL DEFAULT 'pending' CHECK(state IN('pending','applied','failed','canceled')),
      attempts integer NOT NULL DEFAULT 0, error text, submitted_at timestamptz NOT NULL DEFAULT now(), applied_at timestamptz,
      UNIQUE(owner,ontology,source,stream,offset_value));
    ALTER TABLE ${db.schema}.index_transactions DROP CONSTRAINT IF EXISTS index_transactions_state_check;
    ALTER TABLE ${db.schema}.index_transactions ADD CONSTRAINT index_transactions_state_check CHECK(state IN('pending','applied','failed','canceled'));
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS actor_owner text;
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS applied_to_projection boolean;
    ALTER TABLE ${db.schema}.index_transactions ADD COLUMN IF NOT EXISTS retry_at timestamptz;
    CREATE INDEX IF NOT EXISTS index_transactions_queue ON ${db.schema}.index_transactions(state,submitted_at);`);
}

function authorize(access: Access, model: PublishedOntology, name: string) {
  access.definition(model,'datasource',name);
  access.require(model.document.id,'ingest_source' as Permission,`${model.document.id}/datasource/${name}`);
  const source = model.sources.get(name);
  if (!source) throw new NotFound('Datasource mapping is unavailable');
  const provider = model.functions.get(source.function)?.source;
  if (provider) access.source(model,provider);
  return source;
}
export function resolveSourcePath(row: Record<string, unknown>, path: string): unknown {
  return path.split('.').reduce<unknown>((value, key) => {
    if (!value || typeof value !== 'object') return undefined;
    if (key === '__proto__' || key === 'constructor' || key === 'prototype') return undefined;
    return Object.hasOwn(value, key) ? Reflect.get(value, key) : undefined;
  }, row);
}

function mapRows(model: PublishedOntology, input: z.output<typeof indexingInputSchema>) {
  const source = model.sources.get(input.source);
  if (!source) throw new NotFound('Datasource mapping is unavailable');
  const type = model.object(source.objectType);
  const rows = input.rows.map(row => {
    const properties = Object.fromEntries(Object.entries(source.properties).map(([field,path]) => [field, resolveSourcePath(row, path)]));
    const rawId = properties[type.primaryKey];
    const id = typeof rawId === 'number' && Number.isSafeInteger(rawId) ? String(rawId) : rawId;
    if (typeof id !== 'string' || !id) throw new Conflict('Datasource row requires its declared primary key');
    const ref = {type:type.apiName,id};
    return {ref,properties:model.parseObject(ref,properties)};
  });
  const identifiers = [...rows.map(row=>row.ref.id),...input.deleted];
  if (new Set(identifiers).size !== identifiers.length) throw new Conflict('A source transaction must contain each object once');
  return [...rows,...input.deleted.map(id=>({ref:{type:type.apiName,id},properties:null}))];
}

export class Indexing {
  constructor(private readonly db: Database, private readonly metadata = new Metadata(db)) {}
  async submit(access: Access, model: PublishedOntology, raw: unknown) {
    const input = indexingInputSchema.parse(raw);
    if (JSON.stringify(input).length > 2_000_000) throw new Conflict('Source transaction exceeds the payload limit');
    if (model.scenario) throw new Conflict('Indexing requires a live publication');
    await access.refresh(); authorize(access,model,input.source);
    const fingerprint = digest({input,release:model.release});
    return this.db.transaction(async client => {
      await this.db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))',[this.db.lockKey('publication', model.document.id)],client);
      if ((await this.metadata.active(model.document.id,client)).release !== model.release) throw new Conflict('Indexing publication changed');
      const findPrevious = () => this.db.query(`SELECT id,digest,state,input,release FROM ${this.db.schema}.index_transactions WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4 AND offset_value=$5`,[access.principal.owner,model.document.id,input.source,input.stream,input.offset],client);
      let row = (await findPrevious()).rows[0];
      if (!row) {
        mapRows(model,input);
        await this.db.query(`INSERT INTO ${this.db.schema}.index_streams(owner,ontology,source,stream) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`,[access.principal.owner,model.document.id,input.source,input.stream],client);
        await this.db.query(`SELECT applied_offset FROM ${this.db.schema}.index_streams WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4 FOR UPDATE`,[access.principal.owner,model.document.id,input.source,input.stream],client);
        await this.db.query(`INSERT INTO ${this.db.schema}.index_transactions(id,owner,actor_owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT(owner,ontology,source,stream,offset_value) DO NOTHING`,[randomUUID(),access.principal.owner,access.actorOwner,model.document.id,model.release,input.source,input.stream,input.offset,input.mode,fingerprint,input,JSON.stringify(access.principal.scopes)],client);
        row = (await findPrevious()).rows[0]!;
      }
      // Producer identity is the immutable payload at this offset. Its original publication stays pinned across retries.
      if (digest(row.input) !== digest(input)) throw new Conflict('Source offset already contains another transaction');
      if (row.digest !== digest({input:row.input,release:row.release})) throw new Conflict('Stored source transaction differs from its fingerprint');
      await access.refresh(client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')",[],client);
      return {id:String(row.id),state:String(row.state),offset:input.offset,provenance:'authenticated_producer'};
    });
  }
  /**
   * Allocates the next monotonic stream offset under an exclusive stream row lock and enqueues a standard
   * index_transactions record. Used by Inbound Listeners and Stream Proxy so pushed events flow through
   * the exact same Indexing -> Objects.ingestBatch -> change_commits pipeline with zero parallel write path.
   */
  async submitNext(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    options: { client?: Sql; provenance?: string; replacement?: z.output<typeof replacementSchema> } = {},
  ) {
    const base = indexingStreamInputSchema.parse(raw);
    if (JSON.stringify(base).length > 2_000_000) throw new Conflict('Source transaction exceeds the payload limit');
    if (model.scenario) throw new Conflict('Indexing requires a live publication');
    await access.refresh(options.client);
    authorize(access, model, base.source);
    const run = async (client: Sql) => {
      await this.db.query('SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))', [this.db.lockKey('publication', model.document.id)], client);
      if ((await this.metadata.active(model.document.id, client)).release !== model.release) throw new Conflict('Indexing publication changed');
      await this.db.query(
        `INSERT INTO ${this.db.schema}.index_streams(owner,ontology,source,stream) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`,
        [access.principal.owner, model.document.id, base.source, base.stream],
        client,
      );
      const streamRow = (await this.db.query<{ applied_offset: string }>(
        `SELECT applied_offset::text FROM ${this.db.schema}.index_streams WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4 FOR UPDATE`,
        [access.principal.owner, model.document.id, base.source, base.stream],
        client,
      )).rows[0]!;
      const maxRow = (await this.db.query<{ max_offset: string | null }>(
        `SELECT max(offset_value)::text AS max_offset FROM ${this.db.schema}.index_transactions WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,
        [access.principal.owner, model.document.id, base.source, base.stream],
        client,
      )).rows[0];
      const highest = Math.max(Number(streamRow.applied_offset), Number(maxRow?.max_offset ?? 0));
      const offset = highest + 1;
      if (!Number.isSafeInteger(offset)) throw new Conflict('Stream offset exceeds safe integer range');
      const input: StoredInput = options.replacement
        ? { ...base, offset, replacement: replacementSchema.parse(options.replacement) } : { ...base, offset };
      mapRows(model, input);
      const id = randomUUID();
      const fingerprint = digest({ input, release: model.release });
      await this.db.query(
        `INSERT INTO ${this.db.schema}.index_transactions(id,owner,actor_owner,ontology,release,source,stream,offset_value,mode,digest,input,scopes)
          VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)`,
        [id, access.principal.owner, access.actorOwner, model.document.id, model.release, input.source, input.stream, offset, input.mode, fingerprint, input, JSON.stringify(access.principal.scopes)],
        client,
      );
      await access.refresh(client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')", [], client);
      return { id, state: 'pending', offset, provenance: options.provenance ?? 'stream_proxy' };
    };
    return options.client ? run(options.client) : this.db.transaction(run);
  }
  async inspect(access: Access, model: PublishedOntology, id: string, includeStream = false) {
    z.uuid().parse(id); await access.refresh();
    // Keep ordinary receipt polling point-only. A diagnostic read uses one snapshot, even while
    // workers advance the cursor. Only the unacknowledged suffix contributes to age and depth.
    const fields = includeStream ? `,
      (s.applied_offset+1)::text AS next_offset, backlog.*,
      h.id AS head_id,h.state AS head_state,h.attempts AS head_attempts,h.retry_at,
      h.retry_at > statement_timestamp() AS waiting,
      h.release=$4 AND h.release=live.release AS current_release,
      CASE WHEN c.state='applied' AND c.applied_to_projection AND c.release=$4 AND c.release=live.release
        THEN c.input->>'observedAt' END AS projected_observation` : '';
    const joins = includeStream ? `
      LEFT JOIN ${this.db.schema}.ontology live ON live.id=t.ontology
      LEFT JOIN ${this.db.schema}.index_transactions h ON
        (h.owner,h.ontology,h.source,h.stream,h.offset_value)=(t.owner,t.ontology,t.source,t.stream,s.applied_offset+1)
      LEFT JOIN ${this.db.schema}.index_transactions c ON
        (c.owner,c.ontology,c.source,c.stream,c.offset_value)=(t.owner,t.ontology,t.source,t.stream,s.applied_offset)
      CROSS JOIN LATERAL (
        SELECT count(*) AS outstanding, max(q.offset_value)::text AS highest,
          floor(extract(epoch FROM statement_timestamp()-min(q.submitted_at))*1000) AS oldest_ms
        FROM ${this.db.schema}.index_transactions q
        WHERE (q.owner,q.ontology,q.source,q.stream)=(t.owner,t.ontology,t.source,t.stream)
          AND q.offset_value>s.applied_offset
      ) backlog` : '';
    const params = [access.principal.owner, model.document.id, id];
    if (includeStream) params.push(model.release);
    const row = (await this.db.query(`SELECT t.id,t.source,t.stream,t.offset_value::text AS offset,t.mode,t.state,t.attempts,t.error,t.submitted_at,t.applied_at,t.release,t.digest,s.applied_offset::text${fields}
      FROM ${this.db.schema}.index_transactions t JOIN ${this.db.schema}.index_streams s USING(owner,ontology,source,stream)
      ${joins}
      WHERE t.owner=$1 AND t.ontology=$2 AND t.id=$3`,params)).rows[0];
    if (!row) throw new NotFound('Index transaction is unavailable');
    authorize(access,model,row.source); await access.refresh();
    const streamStatus = includeStream ? {
      status: !row.head_id ? (row.highest == null ? 'idle' : 'gap')
        : row.head_state !== 'pending' ? row.head_state : row.waiting ? 'backoff' : 'ready',
      nextOffset: String(row.next_offset),
      highestSubmittedOffset: String(row.highest ?? row.applied_offset),
      outstanding: Number(row.outstanding),
      oldestOutstandingAgeMs: row.oldest_ms == null ? null : Math.max(0, Number(row.oldest_ms)),
      head: row.head_id ? {
        id: String(row.head_id), attempts: Number(row.head_attempts), retryAt: row.retry_at as Date | null,
        // Eligibility is advisory. retry() rechecks the pinned release, permissions and original input.
        retryEligible: row.head_state === 'failed' && row.current_release === true &&
          access.principal.scopes.includes('ontology:write') && access.canWriteScope(access.principal.owner),
      } : null,
      // Canceled offsets, superseded data and pre-proof receipts do not certify a projection.
      projectedAtCursor: row.projected_observation == null ? null : {
        offset: String(row.applied_offset), observedAt: String(row.projected_observation),
      },
    } : undefined;
    return { ...(streamStatus && { streamStatus }), id:String(row.id),source:String(row.source),stream:String(row.stream),offset:String(row.offset),mode:String(row.mode),state:String(row.state),attempts:Number(row.attempts),error:row.error as string|null,submittedAt:row.submitted_at as Date,appliedAt:row.applied_at as Date|null,release:String(row.release),digest:String(row.digest),applied_offset:String(row.applied_offset),provenance:'authenticated_producer'};
  }
  async retry(access: Access, model: PublishedOntology, id: string) {
    await this.inspect(access,model,id);
    await this.db.transaction(async client => {
      await access.refresh(client);
      const row=(await this.db.query(`SELECT * FROM ${this.db.schema}.index_transactions WHERE id=$1 AND owner=$2 FOR UPDATE`,[id,access.principal.owner],client)).rows[0];
      if (!row || row.state !== 'failed') throw new Conflict('Only failed index transactions can retry');
      const input=storedInputSchema.parse(row.input);
      authorize(access,model,input.source); mapRows(model,input);
      if ((await this.metadata.active(model.document.id,client,true)).release !== model.release) throw new Conflict('Indexing publication changed');
      // Original input/digest remain immutable; a retry is only allowed for its pinned publication.
      if (row.release !== model.release) throw new Conflict('Retry the original publication or submit a new stream for the new publication');
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='pending',error=NULL,retry_at=NULL WHERE id=$1`,[id],client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')",[],client);
    });
    return this.inspect(access,model,id);
  }
  async cancel(access: Access, model: PublishedOntology, id: string) {
    z.uuid().parse(id);
    await this.db.transaction(async client => {
      await access.refresh(client);
      const row = (await this.db.query(`SELECT source,state FROM ${this.db.schema}.index_transactions WHERE id=$1 AND owner=$2 AND ontology=$3 FOR UPDATE`,[id,access.principal.owner,model.document.id],client)).rows[0];
      if (!row) throw new NotFound('Index transaction is unavailable');
      authorize(access,model,row.source);
      if (row.state === 'applied') throw new Conflict('Applied index transactions cannot be canceled');
      if (row.state === 'canceled') return;
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='canceled',error=NULL,retry_at=NULL WHERE id=$1`,[id],client);
      await access.refresh(client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')",[],client);
    });
    return this.inspect(access,model,id);
  }
  private async applyReplacement(
    graph: Objects, input: StoredInput, replacement: z.output<typeof replacementSchema>, indexTx: string,
  ): Promise<void> {
    const { db, model, owner, client } = graph;
    const scope = [owner, model.document.id, input.source];
    const build = (await db.query<{ emitted_rows: string }>(
      `SELECT b.emitted_rows FROM ${db.schema}.pipeline_builds b
       JOIN ${db.schema}.pipeline_definitions p ON p.id=b.pipeline_id
       WHERE b.owner=$1 AND b.ontology=$2 AND p.target_datasource=$3 AND b.id=$4 AND b.release=$5
         AND b.state='succeeded' AND b.mode='full' AND b.quarantined_rows=0 AND $6::uuid=ANY(b.index_tx_ids)`,
      [...scope, replacement.buildId, model.release, indexTx], client,
    )).rows[0];
    if (!build) throw new Conflict('Authoritative pipeline output is unavailable');

    const objectType = model.sources.get(input.source)!.objectType;
    const batchSize = 1000;
    let emitted = 0;
    let cursor: string | null = null;
    for (;;) {
      const { rows }: { rows: { id: string; index_payload: Record<string, unknown> }[] } = await db.query(
        `SELECT id,index_payload FROM ${db.schema}.pipeline_row_outcomes
         WHERE build_id=$1 AND owner=$2 AND index_payload IS NOT NULL AND ($3::uuid IS NULL OR id>$3)
         ORDER BY id LIMIT $4`, [replacement.buildId, owner, cursor, batchSize], client,
      );
      if (!rows.length) break;
      const payloads = rows.map(row => row.index_payload);
      await graph.ingestBatch(mapRows(model, { ...input, rows: payloads }), input.source, input.observedAt);
      emitted += rows.length;
      cursor = rows[rows.length - 1]!.id;
    }
    if (emitted !== Number(build.emitted_rows)) throw new Conflict('Staged row count differs from the build receipt');

    let lastId: string | null = null;
    for (;;) {
      const { rows }: { rows: { id: string }[] } = await db.query(
        `SELECT s.id FROM ${db.schema}.source_values s
         WHERE s.projection=$1 AND s.owner=$2 AND s.type=$3 AND s.source=$4 AND s.properties IS NOT NULL
           AND ($5::text IS NULL OR s.id>$5) AND s.observed_at <= $6
           AND NOT EXISTS (SELECT 1 FROM ${db.schema}.pipeline_row_outcomes r
             WHERE r.build_id=$7 AND r.owner=s.owner AND r.object_type=s.type AND r.object_id=s.id AND r.outcome IN ('emitted','merged'))
         ORDER BY s.id LIMIT $8`,
        [model.projection, owner, objectType, input.source, lastId, input.observedAt, replacement.buildId, batchSize], client,
      );
      if (!rows.length) break;
      await graph.ingestBatch(rows.map(({ id }) => ({ ref: { type: objectType, id }, properties: null })), input.source, input.observedAt);
      lastId = rows[rows.length - 1]!.id;
    }
    await db.query(
      `UPDATE ${db.schema}.index_streams SET replacement_at=$5,replacement_digest=$6
       WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,
      [...scope, input.stream, input.observedAt, replacement.fingerprint], client,
    );
  }
  async runOne(): Promise<boolean> {
    return profileDatabase(profile => this.applyOne(profile));
  }
  private async applyOne(profile: DatabaseProfile): Promise<boolean> {
    let selected: string | undefined, source: string | undefined, objects: number | undefined, state = 'applied';
    let sqlState: string | undefined, retryMs: number | undefined, attempt = 0;
    const started = performance.now();
    try {
      return await this.db.objectScopedTransaction(async client => {
        const row = (await this.db.query(`SELECT t.* FROM ${this.db.schema}.index_transactions t
          JOIN ${this.db.schema}.index_streams s USING(owner,ontology,source,stream)
          WHERE t.state IN('pending','canceled') AND t.offset_value=s.applied_offset+1
            AND (t.retry_at IS NULL OR t.retry_at <= now())
            AND ($1::uuid IS NULL OR t.id=$1)
          ORDER BY t.submitted_at FOR UPDATE OF t,s SKIP LOCKED LIMIT 1`,[selected ?? null],client)).rows[0];
        // The existing exclusive fallback reruns this callback. It must not switch to another stream.
        if (!row) { selected = undefined; return false; }
        selected=String(row.id); source=String(row.source);
        attempt = Number(row.attempts) + 1;
        if (row.state === 'canceled') {
          state='canceled';
          await this.db.query(`UPDATE ${this.db.schema}.index_streams SET applied_offset=$5,updated_at=now() WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,[row.owner,row.ontology,row.source,row.stream,row.offset_value],client);
          await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET applied_at=now() WHERE id=$1`,[row.id],client);
          return true;
        }
        const actorOwner = row.actor_owner ? String(row.actor_owner) : String(row.owner);
        await this.db.setOwner(client, actorOwner);
        const model=await this.metadata.get(row.release,client);
        const principalInput = row.actor_owner
          ? { owner: String(row.owner), actorOwner, scopes: row.scopes }
          : { owner: String(row.owner), scopes: row.scopes };
        const access=await Access.load(this.db,principalInput,client,[String(row.ontology)]);
        access.requireWriteScope(String(row.owner));
        const input=storedInputSchema.parse(row.input); authorize(access,model,input.source);
        const graph=new Objects(this.db,model,access,client,{requestId:String(row.id),executor:{kind:'indexer',id:'eigos-indexer'}});
        // Replacement enumerates all current source-owned keys while ordinary object writes take the shared lock.
        if (input.replacement) this.db.requireExclusive(client, 'authoritative datasource replacement');
        // Keep the queue claim across rollback, but undo every projection and cursor write.
        // The writer pool has a 10s statement budget. Never extend a shorter session lock timeout.
        await this.db.query(`SAVEPOINT index_apply;
          SELECT set_config('lock_timeout','2s',true)
          WHERE current_setting('lock_timeout')::interval NOT BETWEEN interval '1ms' AND interval '2s'`,[],client);
        try {
          await graph.lockWrites();
          const latest = (await this.db.query<{ replacement_at: Date; replacement_digest: string }>(
            `SELECT replacement_at,replacement_digest FROM ${this.db.schema}.index_streams
             WHERE owner=$1 AND ontology=$2 AND source=$3 AND replacement_at IS NOT NULL
             ORDER BY replacement_at DESC LIMIT 1`, [graph.owner, model.document.id, input.source], client,
          )).rows[0];
          const observed = Date.parse(input.observedAt), watermark = latest?.replacement_at.getTime() ?? -Infinity;
          if (latest && observed === watermark && input.replacement && latest.replacement_digest !== input.replacement.fingerprint)
            throw new Conflict('One snapshot observation time contains different datasource outputs');
          // Objects resolves source values with user edits and journals changes in this transaction.
          const applyToProjection = observed > watermark;
          if (applyToProjection) {
            if (input.replacement) await this.applyReplacement(graph, input, input.replacement, String(row.id));
            else {
              const batch=mapRows(model,input); objects=batch.length;
              await graph.ingestBatch(batch,input.source,input.observedAt);
            }
          }
          await access.refresh(client,[String(row.ontology)]);
          await this.db.query(`UPDATE ${this.db.schema}.index_streams SET applied_offset=$5,updated_at=now() WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,[row.owner,row.ontology,row.source,row.stream,input.offset],client);
          await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='applied',attempts=attempts+1,error=NULL,retry_at=NULL,applied_at=now(),applied_to_projection=$2 WHERE id=$1`,[row.id,applyToProjection],client);
          return true;
        } catch (error) {
          // Never infer lock contention from cancellation (57014) or an ambiguous commit.
          // Database.objectScopedTransaction already handles deadlocks and scope escalation.
          if (!(error instanceof pg.DatabaseError) || error.code !== '55P03') throw error;
          await this.db.query('ROLLBACK TO SAVEPOINT index_apply', [], client);
          sqlState = error.code;
          retryMs = attempt < 3 ? 1000 * 2 ** (attempt - 1) : undefined;
          state = retryMs ? 'pending' : 'failed';
          await this.db.query(`UPDATE ${this.db.schema}.index_transactions
            SET state=$2,attempts=attempts+1,error='LockUnavailable',
              retry_at=clock_timestamp()+$3::int * interval '1 millisecond'
            WHERE id=$1`, [selected, state, retryMs ?? null], client);
          return true;
        }
      }, 'indexing.apply');
    } catch (error) {
      if (!selected) throw error;
      state='failed';
      retryMs = undefined;
      if (error instanceof pg.DatabaseError) sqlState = error.code;
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='failed',attempts=attempts+1,error=$2,retry_at=NULL
        WHERE id=$1 AND state='pending' AND attempts=$3`,[selected,error instanceof Error ? error.name : 'IndexingError',attempt - 1]);
      return true;
    } finally {
      if (selected) console.info(JSON.stringify({
        event: 'index_apply', transactionId: selected, source, objects, state, attempt, sqlState, retryMs,
        durationMs: Math.round(performance.now() - started), db: profileSummary(profile),
      }));
    }
  }
  async run(signal: AbortSignal) {
    let listener: pg.PoolClient | undefined;
    let wake: (() => void) | undefined;
    let listenerBroken = true;
    let reconnecting: Promise<void> | undefined;
    const connectListener = async () => {
      if (signal.aborted) return;
      const prev = listener;
      listener = undefined;
      if (prev) {
        try { prev.release(true); } catch { /* Pool may have already released a broken client on 'error'. */ }
      }
      const client = await this.db.pool.connect();
      if (signal.aborted) {
        client.release();
        return;
      }
      listener = client;
      listenerBroken = false;
      client.on('notification', () => wake?.());
      client.on('error', () => {
        if (listener === client) listenerBroken = true;
        wake?.();
      });
      try {
        await client.query('LISTEN eigos_indexing');
      } catch (error) {
        if (listener === client) {
          listener = undefined;
          listenerBroken = true;
        }
        try { client.release(true); } catch { /* Already released. */ }
        throw error;
      }
    };
    const ensureListener = async () => {
      if (!listenerBroken || signal.aborted) return;
      if (!reconnecting) {
        reconnecting = connectListener()
          .catch(() => { listenerBroken = true; })
          .finally(() => { reconnecting = undefined; });
      }
      await reconnecting;
    };
    const abort = () => wake?.();
    signal.addEventListener('abort', abort);
    try {
      await ensureListener();
      let consecutiveErrors = 0;
      while (!signal.aborted) {
        try {
          await ensureListener();
          const ran = await this.runOne();
          consecutiveErrors = 0;
          if (ran) continue;
          await Promise.race([new Promise<void>(resolve => { wake = resolve; }), delay(1000, undefined, { signal }).catch(() => {})]);
        } catch (error) {
          if (signal.aborted) break;
          consecutiveErrors++;
          const backoffMs = Math.min(30_000, 250 * (2 ** Math.min(consecutiveErrors - 1, 7)));
          console.error(JSON.stringify({
            event: 'indexing_loop_error',
            consecutiveErrors,
            backoffMs,
            message: error instanceof Error ? error.message.slice(0, 240) : 'Unknown indexing loop error',
          }));
          await delay(backoffMs, undefined, { signal }).catch(() => {});
        }
      }
    } finally {
      signal.removeEventListener('abort', abort);
      await reconnecting;
      if (listener) {
        if (!listenerBroken) await listener.query('UNLISTEN eigos_indexing').catch(() => {});
        try { listener.release(listenerBroken); } catch { /* Already released. */ }
      }
    }
  }
}
