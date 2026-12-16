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
  publication_generation: string;
}

// Keep initialization and the online expansion on the same PostgreSQL predicate.
export const workflowRevisionSourceCheck =
  "(source = ANY (ARRAY['manual'::text, 'provisioning'::text, 'evolve_candidate'::text]))";

export async function initializeWorkflowRevisions(db: Database) {
  await db.query(`ALTER TABLE ${db.schema}.workflows
    ADD COLUMN IF NOT EXISTS publication_generation bigint NOT NULL DEFAULT 0;
  CREATE OR REPLACE FUNCTION ${db.schema}.advance_workflow_publication_generation()
    RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    NEW.publication_generation := OLD.publication_generation + 1;
    RETURN NEW;
  END $$;
  CREATE OR REPLACE TRIGGER workflow_publication_generation
    BEFORE UPDATE OF published_body, published_revision, published_release, published_target
    ON ${db.schema}.workflows FOR EACH ROW
    EXECUTE FUNCTION ${db.schema}.advance_workflow_publication_generation();
  CREATE TABLE IF NOT EXISTS ${db.schema}.workflow_revisions (
    workflow_id uuid NOT NULL REFERENCES ${db.schema}.workflows(id),
    owner text NOT NULL, ontology text NOT NULL, revision integer NOT NULL CHECK (revision > 0),
    body jsonb NOT NULL, body_digest text NOT NULL, saved_by text,
    source text NOT NULL DEFAULT 'manual' CHECK ${workflowRevisionSourceCheck},
    source_ref text,
    base_revision integer,
    PRIMARY KEY (workflow_id, revision)
  );
  ALTER TABLE ${db.schema}.workflow_revisions
    ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'manual' CHECK ${workflowRevisionSourceCheck},
    ADD COLUMN IF NOT EXISTS source_ref text,
    ADD COLUMN IF NOT EXISTS base_revision integer;
  CREATE OR REPLACE FUNCTION ${db.schema}.reject_workflow_revision_mutation()
    RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    RAISE EXCEPTION 'Workflow revisions are append-only';
  END $$;
  CREATE TABLE IF NOT EXISTS ${db.schema}.workflow_publications (
    workflow_id uuid NOT NULL REFERENCES ${db.schema}.workflows(id),
    generation bigint NOT NULL, owner text NOT NULL, ontology text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('publish','withdraw','rollback')),
    actor text NOT NULL, previous_revision integer, revision integer, body_digest text,
    release text NOT NULL, target_type text, source_generation bigint,
    request_id uuid, request_digest text, recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, generation), UNIQUE (owner, ontology, request_id),
    CHECK ((kind='rollback') = (request_id IS NOT NULL AND request_digest IS NOT NULL AND source_generation IS NOT NULL)),
    FOREIGN KEY (workflow_id, revision) REFERENCES ${db.schema}.workflow_revisions(workflow_id, revision),
    FOREIGN KEY (workflow_id, source_generation) REFERENCES ${db.schema}.workflow_publications(workflow_id, generation)
  );
  CREATE INDEX IF NOT EXISTS workflow_publications_history ON ${db.schema}.workflow_publications
    (workflow_id, revision, target_type, generation DESC) WHERE kind='publish';
  CREATE OR REPLACE FUNCTION ${db.schema}.reject_workflow_publication_mutation()
    RETURNS trigger LANGUAGE plpgsql AS $$
  BEGIN
    RAISE EXCEPTION 'Workflow publications are append-only';
  END $$;
  CREATE OR REPLACE TRIGGER workflow_publications_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON ${db.schema}.workflow_publications
    FOR EACH STATEMENT EXECUTE FUNCTION ${db.schema}.reject_workflow_publication_mutation();
  CREATE OR REPLACE TRIGGER workflow_revisions_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON ${db.schema}.workflow_revisions
    FOR EACH STATEMENT EXECUTE FUNCTION ${db.schema}.reject_workflow_revision_mutation();`);
}

export type WorkflowRevisionSource = 'manual' | 'provisioning' | 'evolve_candidate';

export async function readWorkflowRevision(db: Database, identity: WorkflowIdentity, revision: number, client?: Sql) {
  const { rows: [row] } = await db.query<WorkflowSnapshot & { body_digest: string; saved_by: string | null }>(
    `SELECT revision, body, body_digest, saved_by FROM ${db.schema}.workflow_revisions
     WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND revision=$4`,
    [identity.id, identity.owner, identity.ontology, revision], client,
  );
  return row;
}

export async function readWorkflowRevisionWithMeta(db: Database, identity: WorkflowIdentity, revision: number, client?: Sql) {
  const { rows: [row] } = await db.query<WorkflowSnapshot & {
    body_digest: string;
    saved_by: string | null;
    source: WorkflowRevisionSource;
    source_ref: string | null;
    base_revision: number | null;
  }>(
    `SELECT revision, body, body_digest, saved_by, source, source_ref, base_revision
       FROM ${db.schema}.workflow_revisions
      WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND revision=$4`,
    [identity.id, identity.owner, identity.ontology, revision], client,
  );
  return row;
}

/**
 * Create an immutable `evolve_candidate` revision in `workflow_revisions` without modifying the human
 * draft (`workflows.body` / `workflows.revision`). Must be called while holding `lockWorkflowHead`.
 */
export async function createWorkflowCandidateRevisionRecord(
  db: Database,
  client: Sql,
  identity: WorkflowIdentity,
  candidate: {
    headRevision: number;
    body: unknown;
    savedBy: string;
    baseRevision: number;
    sourceRef?: string | null;
  },
) {
  const { rows: [maxRow] } = await db.query<{ max_revision: number | null }>(
    `SELECT max(revision)::int AS max_revision FROM ${db.schema}.workflow_revisions WHERE workflow_id=$1`,
    [identity.id],
    client,
  );
  const nextRevision = Math.max(candidate.headRevision, Number(maxRow?.max_revision ?? 0)) + 1;
  const bodyDigest = digest(candidate.body);
  await db.query(
    `INSERT INTO ${db.schema}.workflow_revisions
       (workflow_id, owner, ontology, revision, body, body_digest, saved_by, source, source_ref, base_revision)
     VALUES ($1,$2,$3,$4,$5,$6,$7,'evolve_candidate',$8,$9)`,
    [
      identity.id,
      identity.owner,
      identity.ontology,
      nextRevision,
      candidate.body,
      bodyDigest,
      candidate.savedBy,
      candidate.sourceRef ?? null,
      candidate.baseRevision,
    ],
    client,
  );
  return { revision: nextRevision, bodyDigest };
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

export async function lockWorkflowHead(db: Database, client: Sql, key: Omit<WorkflowIdentity, 'owner'>, owner: string) {
  const { rows: [row] } = await db.query<WorkflowHead & { published_release: string | null; published_target: string | null }>(
    `SELECT owner, body, revision, published_body, published_revision, published_release, published_target, publication_generation::text
     FROM ${db.schema}.workflows
     WHERE id=$1 AND ontology=$2 AND owner=$3 AND body->>'kind' IS NULL
     FOR UPDATE`,
    [key.id, key.ontology, owner], client,
  );
  return row;
}

export async function readWorkflowPublicationSource(db: Database, client: Sql, identity: WorkflowIdentity,
  revision: number, targetType: string, bodyDigest: string) {
  const { rows: [row] } = await db.query<{ generation: string; release: string }>(
    `SELECT generation::text, release FROM ${db.schema}.workflow_publications
     WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND revision=$4 AND target_type=$5 AND body_digest=$6
       AND kind='publish' ORDER BY workflow_publications.generation DESC LIMIT 1`,
    [identity.id, identity.owner, identity.ontology, revision, targetType, bodyDigest], client,
  );
  return row;
}

interface PublicationEvent {
  generation: string;
  previous_revision: number | null;
  revision: number;
  release: string;
  target_type: string;
  body_digest: string;
  source_generation: string;
  request_id: string;
  request_digest: string;
  actor: string;
}

export function rollbackReceipt(id: string, event: PublicationEvent) {
  return { id, requestId: event.request_id, generation: event.generation, previousRevision: event.previous_revision,
    revision: event.revision, release: event.release, targetType: event.target_type, bodyDigest: event.body_digest,
    sourceGeneration: event.source_generation };
}

export async function readWorkflowRollback(db: Database, client: Sql, identity: WorkflowIdentity, requestId: string) {
  const { rows: [row] } = await db.query<PublicationEvent>(
    `SELECT generation::text,previous_revision,revision,release,target_type,body_digest,source_generation::text,
            request_id,request_digest,actor
     FROM ${db.schema}.workflow_publications WHERE owner=$1 AND ontology=$2 AND request_id=$3
       AND kind='rollback'`, [identity.owner, identity.ontology, requestId], client,
  );
  return row;
}

export async function recordWorkflowPublication(db: Database, client: Sql, identity: WorkflowIdentity,
  event: { kind: 'publish' | 'withdraw' | 'rollback'; actor: string; generation: string; previousRevision: number | null;
    release: string; revision?: number; targetType?: string; bodyDigest?: string; sourceGeneration?: string;
    requestId?: string; requestDigest?: string }) {
  const result = await db.query(
    `INSERT INTO ${db.schema}.workflow_publications
     (workflow_id,owner,ontology,kind,actor,generation,previous_revision,release,revision,target_type,body_digest,
      source_generation,request_id,request_digest)
     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
     ON CONFLICT (owner, ontology, request_id) DO NOTHING`,
    [identity.id, identity.owner, identity.ontology, event.kind, event.actor, event.generation,
      event.previousRevision, event.release, event.revision, event.targetType, event.bodyDigest,
      event.sourceGeneration, event.requestId, event.requestDigest], client,
  );
  if (!result.rowCount) throw new Conflict('Workflow rollback request ID already belongs to a different request');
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
  const { rows: [maxRow] } = await db.query<{ max_revision: number | null }>(
    `SELECT max(revision)::int AS max_revision FROM ${db.schema}.workflow_revisions WHERE workflow_id=$1`,
    [record.id],
    client,
  );
  const nextRevision = Math.max(head.revision, Number(maxRow?.max_revision ?? 0)) + 1;
  const { rows: [snapshot] } = await db.query<WorkflowSnapshot>(
    `UPDATE ${db.schema}.workflows SET name=$2,body=$3,revision=$4
     WHERE id=$1 AND owner=$5 AND ontology=$6 RETURNING body,revision`,
    [record.id, record.name, record.body, nextRevision, record.owner, record.ontology], client,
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
    published_release: string | null; published_target: string | null; publication_generation: string;
  }>(
    `SELECT id,published_body,published_revision,published_release,published_target,publication_generation::text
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
