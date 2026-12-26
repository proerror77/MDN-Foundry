import type { Ontology } from '../ontology/model.js';
import { collectDerivedWhereFields, type DerivedExpression, type ObjectRef } from '../ontology/schema.js';
import type { Database, Sql } from './database.js';
import { queryFields } from './objects.js';

/**
 * Commit-ordered reads of an owner's committed changes for consumers that keep their own position.
 *
 * A position is a commit number of `change_commits`. An owner's commits are numbered in the order they become visible,
 * so a consumer that has read every commit up to N has seen everything the owner committed before N; a commit
 * still in progress is numbered later. Each read is bounded by a window of commits, and the caller stores the
 * returned end as its next position in the same transaction as the work it did.
 */

/** The owner's last numbered commit visible to this transaction, `'0'` when none. */
export async function latestCommit(db: Database, owner: string, client: Sql) {
  const { rows: [row] } = await db.query(`SELECT coalesce(max(commit_seq),0)::text AS commit FROM ${db.schema}.change_commits WHERE owner=$1`,
    [owner], client);
  return String(row!.commit);
}

/** What a consumer's answer depends on: changes outside it cannot change the answer. */
export type ChangeFootprint = {
  /** Object types whose committed edits can change the answer. */
  types: string[];
  /** Link types whose committed link or unlink changes can change the answer. */
  links: string[];
  /** True when only an object's own stored properties decide its answer, so a change can affect only the changed object. */
  local: boolean;
};

type FootprintQuery = Parameters<typeof queryFields>[0] & { type: string; from?: { object: ObjectRef; link: string; as?: string } };

/**
 * The footprint of an object-set query and optional watched relationship paths. Derived properties add the links and
 * object types their expressions navigate. Interface queries and relationship sources are never local.
 */
export function queryFootprint(model: Ontology, query: FootprintQuery, watches: readonly { path: readonly string[] }[] = []): ChangeFootprint {
  const types = new Set<string>(), links = new Set<string>();
  const roots = model.concreteTypes(query.type), view = query.type;
  let local = roots.length === 1 && roots[0] === view && !query.from;
  const expanded = new Set<string>();
  const property = (type: string, name: string) => {
    const key = type + '.' + name;
    if (expanded.has(key)) return;
    expanded.add(key);
    const derived = model.object(type).properties[name]?.derived;
    if (derived) expression(type, derived);
  };
  const expression = (type: string, node: DerivedExpression): void => {
    if (node.op === 'literal') return;
    if (node.op === 'property' || node.op === 'timeseries') return property(type, node.property.split('.')[0]!);
    if (node.op === 'linked') {
      let target = type;
      for (const step of node.path) {
        const navigation = model.navigation(target, step.link, step.as ?? target);
        links.add(navigation.link);
        target = navigation.target;
        types.add(target);
      }
      if (node.where) {
        for (const field of collectDerivedWhereFields(node.where)) {
          property(target, field.split('.')[0]!);
        }
      }
      if (node.property) property(target, node.property.split('.')[0]!);
      return;
    }
    if (node.op === 'coalesce') {
      expression(type, node.value);
      expression(type, node.fallback);
      return;
    }
    if (node.op === 'case') {
      for (const b of node.branches) {
        expression(type, b.when);
        expression(type, b.then);
      }
      expression(type, node.else);
      return;
    }
    expression(type, node.left);
    expression(type, node.right);
  };
  for (const type of roots) types.add(type);
  for (const field of queryFields(query)) {
    const name = field.split('.')[0]!;
    for (const type of roots) {
      const actual = type === view ? name : model.propertyName(type, view, name);
      if (actual === undefined) continue;
      if (model.object(type).properties[actual]?.derived) local = false;
      property(type, actual);
    }
  }
  if (query.from) {
    const navigation = model.navigation(query.from.object.type, query.from.link, query.from.as ?? query.from.object.type);
    links.add(navigation.link);
  }
  for (const watch of watches) {
    if (watch.path.length) local = false;
    for (const root of roots) {
      let target = root;
      for (const step of watch.path) {
        const navigation = model.navigation(target, step);
        links.add(navigation.link);
        target = navigation.target;
        types.add(target);
      }
    }
  }
  return { types: [...types].sort(), links: [...links].sort(), local };
}

/** The commits after `after` and through `through` that one read covers, in commit order. */
const window = (db: Database) => `SELECT commit_seq,xact FROM ${db.schema}.change_commits
  WHERE owner=$1 AND commit_seq>$2::bigint AND commit_seq<=$3::bigint ORDER BY commit_seq LIMIT $4`;

/**
 * The distinct objects of `types` that commits after `after` (through `through`, at most `commits` commits) edited.
 * `refs` is undefined when more than `objects` objects changed; the caller then re-evaluates from the full state.
 * `end` is the last commit read, or `through` when the window reached it.
 */
export async function changedObjects(db: Database, owner: string, projection: string, types: readonly string[], client: Sql,
  after: string, through: string, limits: { commits?: number; objects?: number } = {}) {
  const commits = limits.commits ?? 500, objects = limits.objects ?? 1000;
  // The LIMIT inside the per-commit probe keeps the planner on the edit_history_commit index instead of
  // flattening the probe into a scan of the whole history table.
  const { rows } = await db.query(`WITH commits AS (${window(db)})
    SELECT (SELECT max(commit_seq) FROM commits)::text AS "windowEnd", (SELECT count(*) FROM commits)::int AS "commitCount", changed.type, changed.id
    FROM (SELECT 1) one LEFT JOIN LATERAL (
      SELECT DISTINCT h.type, h.id FROM commits c CROSS JOIN LATERAL (
        SELECT h.type, h.id FROM ${db.schema}.edit_history h
        WHERE h.xact=c.xact AND h.xact IS NOT NULL AND h.owner=$1 AND h.type=ANY($5::text[]) AND h.projection=$6 LIMIT 100000) h
      LIMIT $7) changed ON true`, [owner, after, through, commits, types, projection, objects + 1], client);
  const end = rows[0]!.commitCount < commits ? through : String(rows[0]!.windowEnd ?? through);
  const changed: ObjectRef[] = rows.filter(row => row.type !== null).map(row => ({ type: String(row.type), id: String(row.id) }));
  return { refs: changed.length > objects ? undefined : changed, end };
}

/**
 * Whether commits after `after` (through `through`, at most `commits` commits) changed anything in `footprint`.
 * `end` is the last commit read, or `through` when the window reached it.
 */
export async function footprintChanged(db: Database, owner: string, footprint: ChangeFootprint, client: Sql,
  after: string, through: string, commits = 500) {
  const { rows: [row] } = await db.query(`WITH commits AS (${window(db)})
    SELECT (SELECT max(commit_seq) FROM commits)::text AS "windowEnd", (SELECT count(*) FROM commits)::int AS "commitCount",
      EXISTS (SELECT 1 FROM commits c WHERE
        EXISTS (SELECT 1 FROM ${db.schema}.edit_history h WHERE h.xact=c.xact AND h.xact IS NOT NULL AND h.owner=$1 AND h.type=ANY($5::text[]) LIMIT 1)
        OR EXISTS (SELECT 1 FROM ${db.schema}.link_history l WHERE l.xact=c.xact AND l.owner=$1 AND l.type=ANY($6::text[]) LIMIT 1)) AS changed`,
    [owner, after, through, commits, footprint.types, footprint.links], client);
  return { changed: Boolean(row!.changed), end: row!.commitCount < commits ? through : String(row!.windowEnd ?? through) };
}

/**
 * What commits after `after` (through `through`, at most `commits` commits) changed in `footprint`: its object types
 * that were edited and its link types that were linked or unlinked. `end` is the last commit read, or `through` when the
 * window reached it.
 */
export async function footprintChanges(db: Database, owner: string, footprint: ChangeFootprint, client: Sql,
  after: string, through: string, ontology: string, commits = 500) {
  const { rows: [row] } = await db.query<{ windowEnd: string | null; commitCount: number; types: string[]; links: string[] }>(`WITH commits AS (${window(db)})
    SELECT (SELECT max(commit_seq) FROM commits)::text AS "windowEnd", (SELECT count(*) FROM commits)::int AS "commitCount",
      ARRAY(SELECT DISTINCT h.type FROM commits c JOIN ${db.schema}.edit_history h ON h.xact=c.xact AND h.owner=$1
        JOIN ${db.schema}.releases r ON r.digest=h.release AND r.body->>'id'=$7
        WHERE h.xact IS NOT NULL AND h.type=ANY($5::text[]) ORDER BY 1) AS types,
      ARRAY(SELECT DISTINCT l.type FROM commits c JOIN ${db.schema}.link_history l ON l.xact=c.xact AND l.owner=$1
        JOIN ${db.schema}.releases r ON r.digest=l.release AND r.body->>'id'=$7
        WHERE l.type=ANY($6::text[]) ORDER BY 1) AS links`,
    [owner, after, through, commits, footprint.types, footprint.links, ontology], client);
  return { types: row!.types, links: row!.links, end: row!.commitCount < commits ? through : String(row!.windowEnd ?? through) };
}

/**
 * Whether commits after `after` (through `through`, at most `commits` commits) edited any of `refs` or added/removed
 * any link in `links` touching `refs`. Used by Funnel-backed object watchers such as `ObservationInterests`.
 */
export async function objectsOrLinksTouched(
  db: Database,
  owner: string,
  refs: readonly ObjectRef[],
  links: readonly string[],
  client: Sql,
  after: string,
  through: string,
  commits = 500,
) {
  if (!refs.length) return { touched: false, end: through };
  const refJson = JSON.stringify(refs.map(({ type, id }) => ({ type, id })));
  const { rows: [row] } = await db.query<{ windowEnd: string | null; commitCount: number; touched: boolean }>(`WITH commits AS (${window(db)}),
    watched AS (SELECT type, id FROM jsonb_to_recordset($5::jsonb) AS w(type text, id text))
    SELECT (SELECT max(commit_seq) FROM commits)::text AS "windowEnd", (SELECT count(*) FROM commits)::int AS "commitCount",
      EXISTS (SELECT 1 FROM commits c WHERE
        EXISTS (SELECT 1 FROM ${db.schema}.edit_history h JOIN watched w ON h.type=w.type AND h.id=w.id
          WHERE h.xact=c.xact AND h.xact IS NOT NULL AND h.owner=$1 LIMIT 1)
        OR ($6::text[] <> '{}'::text[] AND EXISTS (SELECT 1 FROM ${db.schema}.link_history l
          JOIN watched w ON (l.from_type=w.type AND l.from_id=w.id) OR (l.to_type=w.type AND l.to_id=w.id)
          WHERE l.xact=c.xact AND l.owner=$1 AND l.type=ANY($6::text[]) LIMIT 1))) AS touched`,
    [owner, after, through, commits, refJson, links], client);
  return { touched: Boolean(row!.touched), end: row!.commitCount < commits ? through : String(row!.windowEnd ?? through) };
}

export type ConsumerLagEntry = {
  kind: 'subscription' | 'observation' | 'semantic_index' | 'object_rule';
  id: string;
  position: string;
  lagCommits: number;
  oldestUnconsumedAt: Date | null;
};

/** Commit-log consumer lag for one owner across all Funnel 05.4 consumers (scaling 09.3 observability). */
export async function consumerLag(db: Database, owner: string, client?: Sql): Promise<{ latestCommit: string; consumers: ConsumerLagEntry[] }> {
  const run = async (sql: Sql) => {
    const s = db.schema;
    const latest = await latestCommit(db, owner, sql);
    const { rows } = await db.query<{ kind: ConsumerLagEntry['kind']; id: string; position: string; lag: string; oldest: Date | null }>(`
      WITH consumers AS (
        SELECT 'subscription'::text AS kind, id::text AS id, position FROM ${s}.change_subscriptions WHERE owner=$1 AND cancelled_at IS NULL
        UNION ALL
        SELECT 'observation'::text, id::text, watch_commit FROM ${s}.observation_interests WHERE owner=$1 AND state='watching' AND watch_commit IS NOT NULL
        UNION ALL
        SELECT 'semantic_index'::text, c.name, c.position
          FROM ${s}.semantic_index_cursors c
          JOIN ${s}.ontology active ON active.id=c.ontology AND active.release=c.release
          WHERE c.owner=$1 AND c.state='active'
        UNION ALL
        SELECT 'object_rule'::text, id::text, CASE WHEN process_cursor IS NOT NULL THEN process_commit ELSE match_commit END
          FROM ${s}.object_rules WHERE owner=$1 AND enabled AND NOT (body ? 'machineryReview')
            AND (process_cursor IS NOT NULL OR match_commit IS NOT NULL)
      )
      SELECT c.kind, c.id, c.position::text AS position,
        (SELECT count(*)::text FROM ${s}.change_commits cc WHERE cc.owner=$1 AND cc.commit_seq > c.position AND cc.commit_seq <= $2::bigint) AS lag,
        (SELECT min(cc.committed_at) FROM ${s}.change_commits cc WHERE cc.owner=$1 AND cc.commit_seq > c.position AND cc.commit_seq <= $2::bigint) AS oldest
      FROM consumers c ORDER BY c.kind, c.id`, [owner, latest], sql);
    return {
      latestCommit: latest,
      consumers: rows.map(row => ({
        kind: row.kind,
        id: row.id,
        position: row.position,
        lagCommits: Number(row.lag),
        oldestUnconsumedAt: row.oldest,
      })),
    };
  };
  return client ? run(client) : db.withOwner(owner, () => db.transaction(run));
}
