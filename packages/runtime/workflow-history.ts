import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, digest, requireScope } from '../core/identity.js';
import type { Access } from './access.js';
import { tryComputeWorkflowConfigDigest } from './automation.js';
import type { Database, Sql } from './database.js';
import type { Metadata } from './metadata.js';
import { readWorkflowRevision, readWorkflowRevisionWithMeta, type WorkflowRevisionSource } from './workflow-records.js';

const releaseSchema = z.string().regex(/^[0-9a-f]{64}$/);
const revisionSchema = z.number().int().min(1).max(2_147_483_647);
const selection = z.strictObject({ id: z.uuid().transform(id => id.toLowerCase()), release: releaseSchema });
export const workflowHistoryPageSchema = selection.extend({
  limit: z.number().int().min(1).max(100).default(50),
  cursor: z.string().min(1).max(256).regex(/^[A-Za-z0-9_-]+$/).optional(),
});
export const workflowRevisionSchema = selection.extend({ revision: revisionSchema });
export const workflowRevisionDiffSchema = selection.extend({ fromRevision: revisionSchema, toRevision: revisionSchema });
export const inspectWorkflowRevisionsSchema = z.strictObject({
  workflowId: z.uuid().transform(id => id.toLowerCase()),
  release: releaseSchema.optional(),
  revision: revisionSchema.optional(),
  fromRevision: revisionSchema.optional(),
  toRevision: revisionSchema.optional(),
  limit: z.number().int().min(1).max(100).default(25),
}).refine(
  input => (input.fromRevision === undefined) === (input.toRevision === undefined),
  'Supply both fromRevision and toRevision to diff revisions',
);
type Selection = z.output<typeof selection>;
type PageInput = z.output<typeof workflowHistoryPageSchema>;
type HistoryKind = 'revision' | 'publication';

interface Head {
  draftRevision: number;
  publishedRevision: number | null;
  publishedRelease: string | null;
  publicationGeneration: string;
}
interface RevisionMetadata {
  revision: number;
  bodyDigest: string;
  savedBy: string | null;
}
interface Publication {
  generation: string;
  kind: 'publish' | 'withdraw' | 'rollback';
  actor: string;
  previousRevision: number | null;
  revision: number | null;
  bodyDigest: string | null;
  release: string;
  targetType: string | null;
  sourceGeneration: string | null;
  requestId: string | null;
  recordedAt: string;
}

const cursorValue = z.strictObject({
  scope: releaseSchema,
  before: z.string().regex(/^[1-9][0-9]{0,18}$/),
});
const cursorScope = (input: Selection, owner: string, ontology: string, kind: HistoryKind) =>
  digest([owner, ontology, input.release, input.id, kind]);

function cursorBefore(cursor: string | undefined, scope: string, kind: HistoryKind) {
  if (cursor === undefined) return null;
  try {
    const parsed = cursorValue.parse(JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')));
    const max = kind === 'revision' ? 2_147_483_647n : 9_223_372_036_854_775_807n;
    if (parsed.scope === scope && BigInt(parsed.before) <= max) return parsed.before;
  } catch {
    throw new InvalidInput('Workflow history cursor is invalid');
  }
  throw new InvalidInput('Workflow history cursor does not match this selection');
}

function historyPage<T>(rows: T[], limit: number, scope: string, position: (item: T) => string) {
  const items = rows.slice(0, limit);
  const last = items.at(-1);
  const cursor = last && rows.length > limit
    ? Buffer.from(JSON.stringify({ scope, before: position(last) })).toString('base64url')
    : null;
  return { items, cursor };
}

const maxDiffSnapshotBytes = 128 * 1024;
const maxDiffOutputBytes = 64 * 1024;
const maxDiffChanges = 64;
const maxDiffDepth = 32;
interface Change { path: string; before?: unknown; after?: unknown }

function diffLimit() {
  return new Conflict('Workflow revision comparison exceeds its size or complexity limit');
}

function compareSnapshots(before: unknown, after: unknown) {
  const changes: Change[] = [];
  let bytes = 2; // JSON array brackets.
  const walk = (path: string, left: unknown, right: unknown, depth: number) => {
    if (left === right) return;
    if (depth > maxDiffDepth) throw diffLimit();
    if (left !== null && right !== null && typeof left === 'object' && typeof right === 'object'
        && Array.isArray(left) === Array.isArray(right)) {
      const leftFields = left as Record<string, unknown>;
      const rightFields = right as Record<string, unknown>;
      for (const key of [...new Set([...Object.keys(left), ...Object.keys(right)])].sort()) {
        const segment = key.replaceAll('~', '~0').replaceAll('/', '~1');
        walk(path + '/' + segment, Object.hasOwn(left, key) ? leftFields[key] : undefined,
          Object.hasOwn(right, key) ? rightFields[key] : undefined, depth + 1);
      }
      return;
    }
    const change = { path, ...(left === undefined ? {} : { before: left }), ...(right === undefined ? {} : { after: right }) };
    bytes += Buffer.byteLength(JSON.stringify(change)) + Number(changes.length > 0);
    if (changes.length >= maxDiffChanges || bytes > maxDiffOutputBytes) throw diffLimit();
    changes.push(change);
  };
  walk('', before, after, 0);
  return changes;
}

/** Definition operator reads over persisted workflow records in the selected owner and live Ontology. */
export class WorkflowHistory {
  constructor(private readonly db: Database, private readonly metadata: Metadata, private readonly ontology: string) {}

  private async read<T extends object>(access: Access, input: Selection, kind: HistoryKind,
    query: (client: Sql, owner: string, head: Head) => Promise<T>) {
    requireScope(access.principal, 'ontology:read');
    const { owner } = access.principal;
    const ontology = this.ontology;
    access.require(ontology, kind === 'revision' ? 'edit_definition' : 'manage_definition', ontology, true);
    access.requireWriteScope(owner);
    return this.db.transaction(async client => {
      await this.db.setOwner(client, owner);
      const current = await this.metadata.active(ontology, client, true);
      if (current.release !== input.release) throw new Conflict('Workflow history requires the current Ontology release');
      const { rows: [head] } = await this.db.query<Head>(`
        SELECT revision AS "draftRevision", published_revision AS "publishedRevision",
               published_release AS "publishedRelease", publication_generation::text AS "publicationGeneration"
        FROM ${this.db.schema}.workflows
        WHERE id=$1 AND owner=$2 AND ontology=$3 AND body->>'kind' IS NULL
        FOR SHARE`, [input.id, owner, ontology], client);
      await access.refresh(client);
      access.requireWriteScope(owner);
      if (!head) throw new NotFound('Workflow is unavailable');
      const result = await query(client, owner, head);
      await access.refresh(client);
      access.requireWriteScope(owner);
      return { id: input.id, release: current.release, ...result };
    });
  }

  listRevisions(access: Access, raw: unknown) {
    const input = workflowHistoryPageSchema.parse(raw);
    return this.read(access, input, 'revision', async (client, owner, head) => {
      const scope = cursorScope(input, owner, this.ontology, 'revision');
      const before = cursorBefore(input.cursor, scope, 'revision');
      const { rows } = await this.db.query<RevisionMetadata>(`
        SELECT revision, body_digest AS "bodyDigest", saved_by AS "savedBy"
        FROM ${this.db.schema}.workflow_revisions
        WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND ($4::int IS NULL OR revision < $4)
        ORDER BY revision DESC LIMIT $5`, [input.id, owner, this.ontology, before, input.limit + 1], client);
      return {
        draftRevision: head.draftRevision, publishedRevision: head.publishedRevision,
        publishedRelease: head.publishedRelease,
        ...historyPage(rows, input.limit, scope, item => String(item.revision)),
      };
    });
  }

  getRevision(access: Access, raw: unknown) {
    const input = workflowRevisionSchema.parse(raw);
    return this.read(access, input, 'revision', async (client, owner) => {
      const row = await readWorkflowRevision(this.db, { id: input.id, owner, ontology: this.ontology }, input.revision, client);
      if (!row) throw new NotFound('Workflow revision is absent from recorded history');
      const configDigest = tryComputeWorkflowConfigDigest(row.body);
      return {
        revision: row.revision,
        body: row.body,
        bodyDigest: row.body_digest,
        ...(configDigest ? { configDigest } : {}),
        savedBy: row.saved_by,
      };
    });
  }

  diffRevisions(access: Access, raw: unknown) {
    const input = workflowRevisionDiffSchema.parse(raw);
    return this.read(access, input, 'revision', async (client, owner) => {
      const { rows } = await this.db.query<{ revision: number; bodyDigest: string; body: unknown }>(`
        SELECT revision, body_digest AS "bodyDigest",
               CASE WHEN octet_length(body::text) <= $5 THEN body END AS body
        FROM ${this.db.schema}.workflow_revisions
        WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND revision=ANY($4::int[])`,
      [input.id, owner, this.ontology, [input.fromRevision, input.toRevision], maxDiffSnapshotBytes], client);
      const from = rows.find(row => row.revision === input.fromRevision);
      const to = rows.find(row => row.revision === input.toRevision);
      if (!from || !to) throw new NotFound('Workflow revision is absent from recorded history');
      if (from.body === null || to.body === null) throw diffLimit();
      return {
        fromRevision: from.revision, fromDigest: from.bodyDigest,
        toRevision: to.revision, toDigest: to.bodyDigest,
        changes: from.revision === to.revision ? [] : compareSnapshots(from.body, to.body),
      };
    });
  }

  listPublications(access: Access, raw: unknown) {
    const input = workflowHistoryPageSchema.parse(raw);
    return this.read(access, input, 'publication', async (client, owner, head) => {
      const scope = cursorScope(input, owner, this.ontology, 'publication');
      const before = cursorBefore(input.cursor, scope, 'publication');
      const { rows } = await this.db.query<Publication>(`
        SELECT generation::text, kind, actor, previous_revision AS "previousRevision", revision,
               body_digest AS "bodyDigest", release, target_type AS "targetType",
               source_generation::text AS "sourceGeneration", request_id AS "requestId",
               to_char(recorded_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS "recordedAt"
        FROM ${this.db.schema}.workflow_publications p
        WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND ($4::bigint IS NULL OR p.generation < $4)
        ORDER BY p.generation DESC LIMIT $5`, [input.id, owner, this.ontology, before, input.limit + 1], client);
      return { ...head, ...historyPage(rows, input.limit, scope, item => item.generation) };
    });
  }

  /**
   * Governed MCP & Workbench readback of workflow revision metadata, optional exact snapshot, and
   * optional bounded diff. Requires `ontology:read` + `edit_definition` on the Ontology.
   */
  inspectRevisions(access: Access, raw: unknown) {
    const input = inspectWorkflowRevisionsSchema.parse(raw);
    requireScope(access.principal, 'ontology:read');
    const { owner } = access.principal;
    const ontology = this.ontology;
    access.require(ontology, 'edit_definition', ontology, true);
    access.requireWriteScope(owner);
    return this.db.transaction(async client => {
      await this.db.setOwner(client, owner);
      const current = await this.metadata.active(ontology, client, true);
      if (input.release && current.release !== input.release) {
        throw new Conflict('Workflow history requires the current Ontology release');
      }
      const { rows: [head] } = await this.db.query<Head & { name: string; publishedTarget: string | null }>(`
        SELECT name, revision AS "draftRevision", published_revision AS "publishedRevision",
               published_release AS "publishedRelease", published_target AS "publishedTarget",
               publication_generation::text AS "publicationGeneration"
        FROM ${this.db.schema}.workflows
        WHERE id=$1 AND owner=$2 AND ontology=$3 AND body->>'kind' IS NULL
        FOR SHARE`, [input.workflowId, owner, ontology], client);
      await access.refresh(client);
      access.requireWriteScope(owner);
      if (!head) throw new NotFound('Workflow is unavailable');

      const { rows: rawRevisionRows } = await this.db.query<{
        revision: number;
        body: unknown;
        bodyDigest: string;
        savedBy: string | null;
        source: WorkflowRevisionSource;
        sourceRef: string | null;
        baseRevision: number | null;
      }>(`
        SELECT revision, body, body_digest AS "bodyDigest", saved_by AS "savedBy",
               source, source_ref AS "sourceRef", base_revision AS "baseRevision"
        FROM ${this.db.schema}.workflow_revisions
        WHERE workflow_id=$1 AND owner=$2 AND ontology=$3
        ORDER BY revision DESC LIMIT $4`, [input.workflowId, owner, ontology, input.limit], client);

      const revisionRows = rawRevisionRows.map(({ body, ...meta }) => ({
        ...meta,
        configDigest: tryComputeWorkflowConfigDigest(body),
      }));

      let publishedConfigDigest: string | null = null;
      if (head.publishedRevision !== null) {
        const listedPublished = revisionRows.find(row => row.revision === head.publishedRevision);
        if (listedPublished) {
          publishedConfigDigest = listedPublished.configDigest;
        } else {
          const pubRow = await readWorkflowRevision(
            this.db,
            { id: input.workflowId, owner, ontology },
            head.publishedRevision,
            client,
          );
          publishedConfigDigest = pubRow ? tryComputeWorkflowConfigDigest(pubRow.body) : null;
        }
      }

      let snapshot: {
        revision: number;
        body: unknown;
        bodyDigest: string;
        configDigest: string | null;
        savedBy: string | null;
        source: WorkflowRevisionSource;
        sourceRef: string | null;
        baseRevision: number | null;
      } | undefined;
      if (input.revision !== undefined) {
        const row = await readWorkflowRevisionWithMeta(
          this.db,
          { id: input.workflowId, owner, ontology },
          input.revision,
          client,
        );
        if (!row) throw new NotFound('Workflow revision is absent from recorded history');
        snapshot = {
          revision: row.revision,
          body: row.body,
          bodyDigest: row.body_digest,
          configDigest: tryComputeWorkflowConfigDigest(row.body),
          savedBy: row.saved_by,
          source: row.source,
          sourceRef: row.source_ref,
          baseRevision: row.base_revision,
        };
      }

      let diff: {
        fromRevision: number;
        fromDigest: string;
        toRevision: number;
        toDigest: string;
        changes: Change[];
      } | undefined;
      if (input.fromRevision !== undefined && input.toRevision !== undefined) {
        const { rows: diffRows } = await this.db.query<{ revision: number; bodyDigest: string; body: unknown }>(`
          SELECT revision, body_digest AS "bodyDigest",
                 CASE WHEN octet_length(body::text) <= $5 THEN body END AS body
          FROM ${this.db.schema}.workflow_revisions
          WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND revision=ANY($4::int[])`,
        [input.workflowId, owner, ontology, [input.fromRevision, input.toRevision], maxDiffSnapshotBytes], client);
        const from = diffRows.find(row => row.revision === input.fromRevision);
        const to = diffRows.find(row => row.revision === input.toRevision);
        if (!from || !to) throw new NotFound('Workflow revision is absent from recorded history');
        if (from.body === null || to.body === null) throw diffLimit();
        diff = {
          fromRevision: from.revision,
          fromDigest: from.bodyDigest,
          toRevision: to.revision,
          toDigest: to.bodyDigest,
          changes: from.revision === to.revision ? [] : compareSnapshots(from.body, to.body),
        };
      }

      await access.refresh(client);
      access.requireWriteScope(owner);
      return {
        workflowId: input.workflowId,
        ontology,
        release: current.release,
        name: head.name,
        draftRevision: head.draftRevision,
        publishedRevision: head.publishedRevision,
        publishedConfigDigest,
        publishedRelease: head.publishedRelease,
        publishedTarget: head.publishedTarget,
        publicationGeneration: head.publicationGeneration,
        revisions: revisionRows,
        ...(snapshot ? { snapshot } : {}),
        ...(diff ? { diff } : {}),
      };
    });
  }
}
