import type { Database, Sql } from './database.js';

/**
 * Latest committed position per distinct requested owner ($1::text[]), omitting
 * owners with no history. Keep the singleton ANY and both ordering keys together:
 * with plain equality PostgreSQL can drop the owner sort key and walk the global
 * sequence index backwards through every commit for an absent owner. This form
 * allows a bounded reverse probe of change_commits_order (owner, commit_seq).
 */
export function commitWatermarksSql(schema: string) {
  return `SELECT latest.owner, latest.commit_seq AS c
    FROM (SELECT DISTINCT unnest($1::text[]) AS owner) requested
    CROSS JOIN LATERAL (
      SELECT owner, commit_seq FROM ${schema}.change_commits
      WHERE owner = ANY(ARRAY[requested.owner])
      ORDER BY owner DESC, commit_seq DESC LIMIT 1
    ) latest`;
}

/** The owner's last numbered commit visible to this transaction, `'0'` when none. */
export async function latestCommit(db: Database, owner: string, client: Sql) {
  const { rows: [row] } = await db.query(`SELECT coalesce(max(commit_seq),0)::text AS commit FROM ${db.schema}.change_commits WHERE owner=$1`,
    [owner], client);
  return String(row!.commit);
}
