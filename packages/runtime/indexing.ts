import { randomUUID } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import type pg from 'pg';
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
export type IndexingInput = z.input<typeof indexingInputSchema>;
export type IndexingStreamInput = z.input<typeof indexingStreamInputSchema>;

export async function initializeIndexing(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.index_streams (
    owner text NOT NULL, ontology text NOT NULL, source text NOT NULL, stream text NOT NULL,
    applied_offset bigint NOT NULL DEFAULT 0, updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY(owner,ontology,source,stream));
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
  return path.split('.').reduce<unknown>((value, key) => (value && typeof value === 'object' ? Reflect.get(value, key) : undefined), row);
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
    options: { client?: Sql; provenance?: string } = {},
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
      const input: z.output<typeof indexingInputSchema> = { ...base, offset };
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
  async inspect(access: Access, model: PublishedOntology, id: string) {
    z.uuid().parse(id); await access.refresh();
    const row = (await this.db.query(`SELECT t.id,t.source,t.stream,t.offset_value::text AS offset,t.mode,t.state,t.attempts,t.error,t.submitted_at,t.applied_at,t.release,t.digest,s.applied_offset::text
      FROM ${this.db.schema}.index_transactions t JOIN ${this.db.schema}.index_streams s USING(owner,ontology,source,stream)
      WHERE t.owner=$1 AND t.ontology=$2 AND t.id=$3`,[access.principal.owner,model.document.id,id])).rows[0];
    if (!row) throw new NotFound('Index transaction is unavailable');
    authorize(access,model,row.source); await access.refresh();
    return {id:String(row.id),source:String(row.source),stream:String(row.stream),offset:String(row.offset),mode:String(row.mode),state:String(row.state),attempts:Number(row.attempts),error:row.error as string|null,submittedAt:row.submitted_at as Date,appliedAt:row.applied_at as Date|null,release:String(row.release),digest:String(row.digest),applied_offset:String(row.applied_offset),provenance:'authenticated_producer'};
  }
  async retry(access: Access, model: PublishedOntology, id: string) {
    await this.inspect(access,model,id);
    await this.db.transaction(async client => {
      await access.refresh(client);
      const row=(await this.db.query(`SELECT * FROM ${this.db.schema}.index_transactions WHERE id=$1 AND owner=$2 FOR UPDATE`,[id,access.principal.owner],client)).rows[0];
      if (!row || row.state !== 'failed') throw new Conflict('Only failed index transactions can retry');
      const input=indexingInputSchema.parse(row.input);
      authorize(access,model,input.source); mapRows(model,input);
      if ((await this.metadata.active(model.document.id,client,true)).release !== model.release) throw new Conflict('Indexing publication changed');
      // Original input/digest remain immutable; a retry is only allowed for its pinned publication.
      if (row.release !== model.release) throw new Conflict('Retry the original publication or submit a new stream for the new publication');
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='pending',error=NULL WHERE id=$1`,[id],client);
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
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='canceled',error=NULL WHERE id=$1`,[id],client);
      await access.refresh(client);
      await this.db.query("SELECT pg_notify('eigos_indexing','ready')",[],client);
    });
    return this.inspect(access,model,id);
  }
  async runOne(): Promise<boolean> {
    return profileDatabase(profile => this.applyOne(profile));
  }
  private async applyOne(profile: DatabaseProfile): Promise<boolean> {
    let selected: string | undefined, source: string | undefined, objects: number | undefined, state = 'applied';
    const started = performance.now();
    try {
      return await this.db.objectScopedTransaction(async client => {
        const row = (await this.db.query(`SELECT t.* FROM ${this.db.schema}.index_transactions t
          JOIN ${this.db.schema}.index_streams s USING(owner,ontology,source,stream)
          WHERE t.state IN('pending','canceled') AND t.offset_value=s.applied_offset+1
          ORDER BY t.submitted_at FOR UPDATE OF t,s SKIP LOCKED LIMIT 1`,[],client)).rows[0];
        if (!row) return false;
        selected=String(row.id); source=String(row.source);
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
        const input=indexingInputSchema.parse(row.input); authorize(access,model,input.source);
        const graph=new Objects(this.db,model,access,client,{requestId:String(row.id),executor:{kind:'indexer',id:'eigos-indexer'}});
        await graph.lockWrites();
        // Objects resolves source values with user edits and journals changes in this transaction.
        const batch=mapRows(model,input); objects=batch.length;
        await graph.ingestBatch(batch,input.source,input.observedAt);
        await access.refresh(client,[String(row.ontology)]);
        await this.db.query(`UPDATE ${this.db.schema}.index_streams SET applied_offset=$5,updated_at=now() WHERE owner=$1 AND ontology=$2 AND source=$3 AND stream=$4`,[row.owner,row.ontology,row.source,row.stream,input.offset],client);
        await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='applied',attempts=attempts+1,error=NULL,applied_at=now() WHERE id=$1`,[row.id],client);
        return true;
      }, 'indexing.apply');
    } catch (error) {
      if (!selected) throw error;
      state='failed';
      await this.db.query(`UPDATE ${this.db.schema}.index_transactions SET state='failed',attempts=attempts+1,error=$2 WHERE id=$1 AND state='pending'`,[selected,error instanceof Error ? error.name : 'IndexingError']);
      return true;
    } finally {
      if (selected) console.info(JSON.stringify({
        event: 'index_apply', transactionId: selected, source, objects, state,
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
      while (!signal.aborted) {
        await ensureListener();
        if (await this.runOne()) continue;
        await Promise.race([new Promise<void>(resolve => { wake = resolve; }), delay(1000)]);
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
