import { Conflict, digest } from '../core/identity.js';
import type { Database, Sql } from './database.js';

interface WorkflowIdentity {
  id: string;
  owner: string;
  ontology: string;
}

interface WorkflowSnapshot {
  body: unknown;
  revision: number;
}

interface WorkflowHead extends WorkflowSnapshot {
  owner: string;
  published_body: unknown;
  published_revision: number | null;
}

export async function initializeWorkflowRevisions(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.workflow_revisions (
    workflow_id uuid NOT NULL REFERENCES ${db.schema}.workflows(id),
    owner text NOT NULL, ontology text NOT NULL, revision integer NOT NULL CHECK (revision > 0),
    body jsonb NOT NULL, body_digest text NOT NULL, saved_by text,
    PRIMARY KEY (workflow_id, revision)
  );
  CREATE OR REPLACE FUNCTION ${db.schema}.reject_workflow_revision_mutation()
    RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    RAISE EXCEPTION 'Workflow revisions are append-only';
  END $$;
  CREATE OR REPLACE TRIGGER workflow_revisions_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON ${db.schema}.workflow_revisions
    FOR EACH STATEMENT EXECUTE FUNCTION ${db.schema}.reject_workflow_revision_mutation();`);
}

export async function readWorkflowRevision(db: Database, identity: WorkflowIdentity, revision: number, client?: Sql) {
  const { rows: [row] } = await db.query<WorkflowSnapshot & { body_digest: string; saved_by: string | null }>(
    `SELECT revision, body, body_digest, saved_by FROM ${db.schema}.workflow_revisions
     WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND revision=$4`,
    [identity.id, identity.owner, identity.ontology, revision], client,
  );
  return row;
}

async function recordWorkflowRevision(db: Database, client: Sql, identity: WorkflowIdentity,
  snapshot: WorkflowSnapshot, savedBy: string) {
  await db.query(
    `INSERT INTO ${db.schema}.workflow_revisions(workflow_id,owner,ontology,revision,body,body_digest,saved_by)
     SELECT id,owner,ontology,revision,body,$5,$6 FROM ${db.schema}.workflows
     WHERE id=$1 AND owner=$2 AND ontology=$3 AND revision=$4`,
    [identity.id, identity.owner, identity.ontology, snapshot.revision, digest(snapshot.body), savedBy], client,
  );
}

/** Preserve the two snapshots that older installations still have, under the head's row lock. */
export async function retainWorkflowHead(db: Database, client: Sql, identity: WorkflowIdentity, head: WorkflowHead) {
  const hasSeparatePublication = head.published_revision !== null && head.published_revision !== head.revision
    && head.published_body !== null;
  await db.query(
    `INSERT INTO ${db.schema}.workflow_revisions(workflow_id,owner,ontology,revision,body,body_digest)
     SELECT w.id,w.owner,w.ontology,s.revision,s.body,s.body_digest
     FROM ${db.schema}.workflows w CROSS JOIN LATERAL (
       VALUES (w.revision,w.body,$4::text),(w.published_revision,w.published_body,$5::text)
     ) AS s(revision,body,body_digest)
     WHERE w.id=$1 AND w.owner=$2 AND w.ontology=$3 AND s.body_digest IS NOT NULL
     ON CONFLICT (workflow_id, revision) DO NOTHING`,
    [identity.id, identity.owner, identity.ontology, digest(head.body),
      hasSeparatePublication ? digest(head.published_body) : null], client,
  );
}

export async function lockWorkflowHead(db: Database, client: Sql, key: Omit<WorkflowIdentity, 'owner'>, owner?: string) {
  const { rows: [row] } = await db.query<WorkflowHead>(
    `SELECT owner, body, revision, published_body, published_revision FROM ${db.schema}.workflows
     WHERE id=$1 AND ontology=$2 AND body->>'kind' IS NULL ${owner === undefined ? '' : 'AND owner=$3'}
     FOR UPDATE`,
    owner === undefined ? [key.id, key.ontology] : [key.id, key.ontology, owner], client,
  );
  return row;
}

export async function saveWorkflowRevision(db: Database, client: Sql, record: WorkflowIdentity & {
  name: string; body: unknown; revision: number; savedBy: string;
}) {
  if (record.revision === 0) {
    await insertWorkflowRecord(db, client, record);
    const snapshot = await readWorkflowRecord(db, record, client);
    const revision = Number(snapshot!.revision);
    await recordWorkflowRevision(db, client, record, { body: snapshot!.body, revision }, record.savedBy);
    return revision;
  }
  const head = await lockWorkflowHead(db, client, record, record.owner);
  if (!head || head.revision !== record.revision) throw new Conflict('Workflow changed or is unavailable');
  await retainWorkflowHead(db, client, record, head);
  const { rows: [snapshot] } = await db.query<WorkflowSnapshot>(
    `UPDATE ${db.schema}.workflows SET name=$2,body=$3,revision=revision+1
     WHERE id=$1 RETURNING body,revision`, [record.id, record.name, record.body], client,
  );
  await recordWorkflowRevision(db, client, record, snapshot!, record.savedBy);
  return snapshot!.revision;
}

export async function readWorkflowRecord(db: Database, identity: WorkflowIdentity, client?: Sql,
  kind: string | null = null, lock = false) {
  const { rows } = await db.query<{ body: unknown; revision: string }>(
    `SELECT body,revision FROM ${db.schema}.workflows
     WHERE id=$1 AND owner=$2 AND ontology=$3 AND body->>'kind' IS NOT DISTINCT FROM $4::text
     ${lock ? 'FOR SHARE' : ''}`,
    [identity.id, identity.owner, identity.ontology, kind], client,
  );
  return rows[0];
}

export async function readRuleWorkflowPublication(db: Database, identity: WorkflowIdentity, client: Sql, lock = false) {
  // Publication copies the exact immutable revision into this snapshot. Pre-history publications also have this snapshot.
  const { rows: [row] } = await db.query<{
    id: string; published_body: unknown; published_revision: number | null;
    published_release: string | null; published_target: string | null;
  }>(
    `SELECT id,published_body,published_revision,published_release,published_target
     FROM ${db.schema}.workflows
     WHERE id=$1 AND owner=$2 AND ontology=$3 AND body->>'kind' IS NULL ${lock ? 'FOR SHARE' : ''}`,
    [identity.id, identity.owner, identity.ontology], client,
  );
  return row;
}

export function insertWorkflowRecord(db: Database, client: Sql, record: WorkflowIdentity & { name: string; body: unknown }) {
  return db.query<{ revision: string }>(
    `INSERT INTO ${db.schema}.workflows(id,owner,ontology,name,body,revision) VALUES($1,$2,$3,$4,$5,1)
     RETURNING revision`,
    [record.id, record.owner, record.ontology, record.name, record.body], client,
  );
}
