import { randomUUID } from 'node:crypto';
import { Conflict, digest, LimitExceededError } from '../core/identity.js';
import type { ObjectData, ObjectRef } from '../ontology/schema.js';
import type { Objects } from './objects.js';

type Candidate = {
  objectDigest: string;
  revision: number;
  evidenceDigest: string;
  planned: boolean;
  prior: boolean;
  canceled: boolean;
};
export type FrozenBatch = {
  review: string;
  snapshot: string;
  commit: string;
  page: number;
  total: number;
  last: boolean;
  expiresAt: number;
  items: Candidate[];
  canDispatch: false;
};
type Snapshot = { snapshot: string; commit: string; total: number; pages: number; read: (index: number) => Promise<Candidate[]> };
type Session = { expiresAt: number; hashes: string[] };
const stale = () => new Conflict('Frozen review changed, incomplete or expired; restart at the first page');

/** Only hashes are retained. A restart, timeout or concurrent advance invalidates the caller's continuation. */
export class FrozenRuleReviews {
  readonly #sessions = new Map<string, Session>();
  #lookup(review: string) {
    const state = this.#sessions.get(review);
    if (!state || state.expiresAt <= Date.now()) throw stale();
    return state;
  }
  async next(current: Snapshot, previous?: FrozenBatch): Promise<FrozenBatch> {
    const review = previous?.review ?? randomUUID();
    const prior = previous && this.#lookup(review);
    if (previous && (previous.last || prior?.hashes.at(-1) !== digest(previous))) throw stale();
    const state = prior ?? { hashes: [], expiresAt: Date.now() + 300_000 };
    const { snapshot, commit, total, pages, read } = current;
    const page = state.hashes.length;
    if (page >= pages || previous && previous.snapshot !== snapshot) throw stale();
    const result: FrozenBatch = { review, snapshot, commit, page, total, last: page + 1 === pages,
      expiresAt: state.expiresAt, items: await read(page), canDispatch: false };
    // Never advance across an await without rechecking the exact previous position.
    for (const [id, entry] of this.#sessions) if (entry.expiresAt <= Date.now()) this.#sessions.delete(id);
    if (state.expiresAt <= Date.now() || this.#sessions.get(review) !== prior) throw stale();
    if (!prior && this.#sessions.size >= 128) throw new LimitExceededError('Too many frozen reviews in progress');
    this.#sessions.set(review, { expiresAt: state.expiresAt, hashes: [...state.hashes, digest(result)] });
    return result;
  }
  async verify(current: Snapshot, pages: readonly FrozenBatch[]) {
    const first = pages[0];
    if (!first || pages.length !== current.pages || first.snapshot !== current.snapshot) throw stale();
    const state = this.#lookup(first.review);
    if (state.hashes.length !== pages.length) throw stale();
    let prior = 0, canceled = 0, planned = 0;
    for (const [i, page] of pages.entries()) {
      if (state.hashes[i] !== digest(page)) throw stale();
      const items = await current.read(i);
      if (digest(items) !== digest(page.items)) throw stale();
      for (const item of items) {
        if (item.prior) prior++;
        if (item.canceled) canceled++;
        if (item.planned) planned++;
      }
    }
    if (this.#lookup(first.review) !== state) throw stale();
    this.#sessions.delete(first.review);
    return { snapshot: current.snapshot, commit: current.commit, total: current.total, planned, prior, canceled,
      receiptDigest: digest(state.hashes), canDispatch: false as const };
  }
}

type Run = { objectRef: ObjectRef; requestId: string; triggerDepth: number };
export async function frozenSnapshot(graph: Objects, ruleId: string, workflow: string, binding: unknown, commit: string,
  objects: ObjectData[], size: number, plan: (refs: ObjectRef[]) => Promise<Run[]>): Promise<Snapshot> {
  const { db, client, model, owner } = graph;
  const membership = objects.map(item => [digest(item.ref), item.revision]);
  const keys = new Set(membership.map(([key]) => key));
  if (keys.size !== objects.length) throw stale();
  const previous = (await db.query(`SELECT * FROM ${db.schema}.rule_matches WHERE rule_id=$1 ORDER BY type,id`, [ruleId], client)).rows;
  if (previous.some(m => m.matched && !keys.has(digest({ type: m.type, id: m.id }))))
    throw new Conflict('Reconcile removed matches before reviewing a frozen initialization');
  // Cancellation and retries do not necessarily advance the object commit journal.
  // Pin visible history on every page, including pages not yet issued.
  const history = new Map<string, { id: string; state: string; request_id: string; updated: string }[]>();
  for (let start = 0; start < objects.length; start += size) {
    const refs = objects.slice(start, start + size).map(o => JSON.stringify(o.ref));
    const rows = (await db.query(`SELECT h.id,h.request_id,h.object_ref,h.state,h.updated_at::text AS updated,
        (h.process_trigger IS NOT NULL OR coalesce(h.actor_owner,h.owner)<>$5
          OR jsonb_path_exists(h.body, '$.steps[*] ? (exists(@.when) || exists(@.skipIfUnrelated))')) AS restricted
      FROM ${db.schema}.workflow_runs h WHERE h.owner=$1 AND h.ontology=$2 AND h.workflow_id=$3
        AND h.object_ref=ANY($4::jsonb[]) ORDER BY h.id`,
      [owner, model.document.id, workflow, refs, graph.access.actorOwner], client)).rows;
    for (const row of rows) {
      if (row.restricted) throw new Conflict('Workflow history requires a separate visibility review');
      const key = digest(row.object_ref);
      const entries = history.get(key) ?? [];
      entries.push({ id: row.id, state: row.state, request_id: row.request_id, updated: row.updated });
      history.set(key, entries);
    }
  }
  const snapshot = digest({ binding, commit, membership, previous, history: [...history] });
  const pages = Math.max(1, Math.ceil(objects.length / size));
  return { snapshot, commit, total: objects.length, pages, async read(index) {
    const slice = objects.slice(index * size, (index + 1) * size);
    if (!slice.length) return [];
    const runs = new Map((await plan(slice.map(item => item.ref))).map(run => [digest(run.objectRef), run]));
    const requestIds = [...runs.values()].map(run => run.requestId);
    const collision = await db.query(`SELECT 1 FROM ${db.schema}.workflow_runs h
      JOIN unnest($2::text[], $3::jsonb[]) AS wanted(request_id, ref) ON wanted.request_id=h.request_id
      WHERE h.owner=$1 AND (h.ontology<>$4 OR h.workflow_id IS DISTINCT FROM $5 OR h.object_ref<>wanted.ref) LIMIT 1`,
      [owner, requestIds, [...runs.values()].map(run => JSON.stringify(run.objectRef)), model.document.id, workflow], client);
    if (collision.rows.length) throw new Conflict('Workflow request belongs to another target');
    return slice.map(item => {
      const objectDigest = digest(item.ref);
      const run = runs.get(objectDigest);
      const earlier = history.get(objectDigest) ?? [];
      return { objectDigest, revision: item.revision, planned: !!run,
        canceled: earlier.some(h => h.state === 'canceled'), prior: earlier.some(h => h.state !== 'canceled'),
        evidenceDigest: digest([item.revision, run?.requestId, run?.triggerDepth, earlier]) };
    });
  } };
}
