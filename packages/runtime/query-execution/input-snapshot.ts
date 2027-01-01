import { z } from 'zod';
import { Conflict, InvalidInput, PermissionDenied, digest, requireScope, type Principal } from '../../core/identity.js';
import { documentChunkType } from '../../ontology/documents.js';
import { processLogTarget } from '../../ontology/process-definition.js';
import { ontologyName } from '../../ontology/schema.js';
import { Access, type ScopedPrincipal } from '../access.js';
import type { Database, Sql } from '../database.js';
import { Metadata } from '../metadata.js';
import type { PublishedOntology } from '../published-ontology.js';
import { isPrivateOwner } from '../organizations.js';
import { scenarioMetadataType } from '../../ontology/scenario-definition.js';
import { viewTables } from '../scenario-store.js';
import { queryIdentity, queryInputSnapshotSchema, queryScopeSchema, type QueryInputSnapshot } from './contracts.js';
import {
  hashSnapshotBytes, inputSnapshotManifestSchema, partitionName, snapshotCaps, snapshotCatalogId,
  snapshotCellType, verifySnapshotFile, verifySnapshotInventory, verifySnapshotPartition, type InputSnapshotCatalog,
  type InputSnapshotManifest, type SnapshotPartition, type SnapshotSection, type SnapshotStaging,
} from './input-snapshot-catalog.js';
import type { InputSnapshotParquetCodec } from './input-snapshot-parquet.js';

const requestSchema = z.strictObject({
  requestId: queryIdentity,
  kind: z.enum(['owner-projection', 'authorized-projection']),
  objects: z.array(z.strictObject({ type: ontologyName, fields: z.array(ontologyName).max(30) })).min(1).max(16),
  links: z.array(ontologyName).max(16),
  format: z.enum(['foundry-input-jsonl-v1', 'foundry-input-parquet-v1']).default('foundry-input-jsonl-v1'),
  minCommit: z.unknown().optional(),
});
const boundsSchema = z.strictObject({
  pageRows: z.int().min(1).max(snapshotCaps.pageRows).default(100),
  rowBytes: z.int().min(1).max(snapshotCaps.rowBytes).default(snapshotCaps.rowBytes),
  maxRows: z.int().min(1).max(snapshotCaps.rows).default(25_000),
  maxBytes: z.int().min(1).max(snapshotCaps.bytes).default(64 * 1024 * 1024),
  maxPartitions: z.int().min(1).max(snapshotCaps.partitions).default(snapshotCaps.partitions),
  timeoutMs: z.int().min(1).max(snapshotCaps.timeoutMs).default(20_000),
});
type Bounds = z.output<typeof boundsSchema>;
type Request = z.output<typeof requestSchema>;
const installationSchema = queryScopeSchema.pick({ installationId: true, tenantId: true });
type Installation = z.infer<typeof installationSchema>;
type AuthorizedContext = { principal: ScopedPrincipal; model: PublishedOntology };
type Page = { payload: string | null; next: string[] | null };
type SectionPlan = { schema: SnapshotSection; page(after: string[]): Promise<Page[]> };

function unique<T>(values: readonly T[]): T[] {
  if (new Set(values).size !== values.length) throw new InvalidInput('Duplicate snapshot selection');
  return [...values];
}

function sectionPlans(db: Database, client: Sql, access: Access, model: PublishedOntology, request: Request, bounds: Bounds): SectionPlan[] {
  const owner = access.principal.owner;
  const isMultiScope = request.kind === 'authorized-projection';
  if (isMultiScope) {
    access.requireReadScope(owner);
  }
  const tables = viewTables(db, model, owner, []);
  const selected = new Set(unique(request.objects.map(object => object.type)));
  const objectPlans = [...request.objects].sort((a, b) => a.type.localeCompare(b.type, 'en')).map(({ type, fields }): SectionPlan => {
    if (type === scenarioMetadataType || type === documentChunkType || processLogTarget(model, type))
      throw new InvalidInput('Query input snapshot requires ordinary stored object types');
    const definition = model.object(type);
    access.readMetadata(model, type);
    const typeScopes = [...access.readScopesForType(model, type)];
    if (!isMultiScope && !typeScopes.includes(owner)) {
      throw new InvalidInput('Query input snapshot requires a private owner projection');
    }
    const identity = access.cellVisibility(model, type, definition.primaryKey);
    if (!identity.visible || identity.policy) throw new PermissionDenied('Snapshot object identity must be visible');
    const columns = unique(fields).sort().flatMap(name => {
      const property = definition.properties[name];
      const physicalType = snapshotCellType.safeParse(property?.schema.type);
      if (!property || property.derived || !physicalType.success)
        throw new InvalidInput('Query input snapshot requires top-level stored scalar fields');
      const propCls = property.classification;
      if (propCls && !access.canSeeModelData(propCls)) return [];
      return access.cellVisibility(model, type, name).visible
        ? [{ name, type: physicalType.data, nullable: true as const }] : [];
    });
    const schema = { kind: 'object' as const, type, columns };
    if (isMultiScope) {
      return {
        schema,
        async page(after) {
          if (typeScopes.length === 0) return [];
          const args: unknown[] = [model.projection, typeScopes, type, after[0] ?? null, bounds.pageRows, bounds.rowBytes];
          const policy = access.rowSql(model, type, args, 'o.properties');
          const cells = columns.flatMap(column => {
            const name = '$' + args.push(column.name);
            return [`${name}::text`, `CASE WHEN ${access.cellSql(model, type, column.name, args, 'page.properties')} THEN page.properties->${name}::text END`];
          });
          return (await db.query<Page>(`
            WITH page AS MATERIALIZED (
              SELECT DISTINCT ON (o.id) o.id, o.revision, o.properties
              FROM ${tables.objects} o
              WHERE o.projection=$1 AND o.owner=ANY($2::text[]) AND o.type=$3
                AND ($4::text IS NULL OR o.id>$4) AND ${policy}
              ORDER BY o.id, array_position($2::text[], o.owner)
              LIMIT $5
            ), encoded AS MATERIALIZED (
              SELECT id, jsonb_build_object('id',id,'revision',revision::text,'properties',jsonb_build_object(${cells.join(',')}))::text AS payload
              FROM page
            )
            SELECT CASE WHEN octet_length(payload)<$6 THEN payload END AS payload,
                   CASE WHEN octet_length(payload)<$6 THEN ARRAY[id] END AS next
            FROM encoded ORDER BY id`, args, client)).rows;
        },
      };
    }
    return {
      schema,
      async page(after) {
        const args: unknown[] = [model.projection, owner, type, after[0] ?? null, bounds.pageRows, bounds.rowBytes];
        const policy = access.rowSql(model, type, args, 'o.properties');
        const cells = columns.flatMap(column => {
          const name = '$' + args.push(column.name);
          return [`${name}::text`, `CASE WHEN ${access.cellSql(model, type, column.name, args, 'page.properties')} THEN page.properties->${name}::text END`];
        });
        return (await db.query<Page>(`
          WITH page AS MATERIALIZED (
            SELECT o.id, o.revision, o.properties FROM ${tables.objects} o
            WHERE o.projection=$1 AND o.owner=$2 AND o.type=$3 AND ($4::text IS NULL OR o.id>$4) AND ${policy}
            ORDER BY o.id LIMIT $5
          ), encoded AS MATERIALIZED (
            SELECT id, jsonb_build_object('id',id,'revision',revision::text,'properties',jsonb_build_object(${cells.join(',')}))::text AS payload
            FROM page
          )
          SELECT CASE WHEN octet_length(payload)<$6 THEN payload END AS payload,
                 CASE WHEN octet_length(payload)<$6 THEN ARRAY[id] END AS next
          FROM encoded ORDER BY id`, args, client)).rows;
      },
    };
  });
  const linkPlans = unique(request.links).sort().map((type): SectionPlan => {
    const link = model.links.get(type);
    if (!link || !selected.has(link.from.type) || !selected.has(link.to.type))
      throw new InvalidInput('Snapshot links require both object types in the projection');
    access.definition(model, 'link', type);
    const schema = { kind: 'link' as const, type, from: link.from.type, to: link.to.type };
    if (isMultiScope) {
      const linkScopes = [...access.readableScopes];
      const fromScopes = [...access.readScopesForType(model, schema.from)];
      const toScopes = [...access.readScopesForType(model, schema.to)];
      return {
        schema,
        async page(after) {
          if (linkScopes.length === 0 || fromScopes.length === 0 || toScopes.length === 0) return [];
          const args: unknown[] = [
            model.projection,
            linkScopes,
            type,
            schema.from,
            schema.to,
            fromScopes,
            toScopes,
            after[0] ?? null,
            after[1] ?? null,
            bounds.pageRows,
            bounds.rowBytes,
          ];
          const fromPolicy = access.rowSql(model, schema.from, args, 'f.properties');
          const toPolicy = access.rowSql(model, schema.to, args, 't.properties');
          return (await db.query<Page>(`
            WITH page AS MATERIALIZED (
              SELECT DISTINCT l.from_id, l.to_id
              FROM ${tables.links} l
              JOIN ${tables.objects} f
                ON (f.projection,f.owner,f.type,f.id)=(l.projection,COALESCE(l.from_scope,l.owner),l.from_type,l.from_id)
              JOIN ${tables.objects} t
                ON (t.projection,t.owner,t.type,t.id)=(l.projection,COALESCE(l.to_scope,l.owner),l.to_type,l.to_id)
              WHERE l.projection=$1 AND l.owner=ANY($2::text[]) AND l.type=$3 AND l.from_type=$4 AND l.to_type=$5
                AND COALESCE(l.from_scope,l.owner)=ANY($6::text[])
                AND COALESCE(l.to_scope,l.owner)=ANY($7::text[])
                AND ($8::text IS NULL OR (l.from_id,l.to_id)>($8,$9))
                AND ${fromPolicy} AND ${toPolicy}
              ORDER BY l.from_id,l.to_id LIMIT $10
            ), encoded AS MATERIALIZED (
              SELECT *, jsonb_build_object('fromId',from_id,'toId',to_id)::text AS payload FROM page
            )
            SELECT CASE WHEN octet_length(payload)<$11 THEN payload END AS payload,
                   CASE WHEN octet_length(payload)<$11 THEN ARRAY[from_id,to_id] END AS next
            FROM encoded ORDER BY from_id,to_id`, args, client)).rows;
        },
      };
    }
    return {
      schema,
      async page(after) {
        const args: unknown[] = [
          model.projection, owner, type, schema.from, schema.to, after[0] ?? null, after[1] ?? null, bounds.pageRows, bounds.rowBytes,
        ];
        const fromPolicy = access.rowSql(model, schema.from, args, 'f.properties');
        const toPolicy = access.rowSql(model, schema.to, args, 't.properties');
        return (await db.query<Page>(`
          WITH page AS MATERIALIZED (
            SELECT l.from_id, l.to_id
            FROM ${tables.links} l
            JOIN ${tables.objects} f ON (f.projection,f.owner,f.type,f.id)=(l.projection,l.owner,l.from_type,l.from_id)
            JOIN ${tables.objects} t ON (t.projection,t.owner,t.type,t.id)=(l.projection,l.owner,l.to_type,l.to_id)
            WHERE l.projection=$1 AND l.owner=$2 AND l.type=$3 AND l.from_type=$4 AND l.to_type=$5
              AND COALESCE(l.from_scope,l.owner)=$2 AND COALESCE(l.to_scope,l.owner)=$2
              AND ($6::text IS NULL OR (l.from_id,l.to_id)>($6,$7))
              AND ${fromPolicy} AND ${toPolicy}
            ORDER BY l.from_id,l.to_id LIMIT $8
          ), encoded AS MATERIALIZED (
            SELECT *, jsonb_build_object('fromId',from_id,'toId',to_id)::text AS payload FROM page
          )
          SELECT CASE WHEN octet_length(payload)<$9 THEN payload END AS payload,
                 CASE WHEN octet_length(payload)<$9 THEN ARRAY[from_id,to_id] END AS next
          FROM encoded ORDER BY from_id,to_id`, args, client)).rows;
      },
    };
  });
  return [...objectPlans, ...linkPlans];
}

async function streamSections(
  plans: SectionPlan[], staging: SnapshotStaging, bounds: Bounds, signal: AbortSignal,
) {
  const partitions: SnapshotPartition[] = [];
  let rows = 0, bytes = 0;
  for (const [section, plan] of plans.entries()) {
    let after: string[] = [];
    for (;;) {
      signal.throwIfAborted();
      const page = await plan.page(after);
      signal.throwIfAborted();
      if (!page.length) break;
      const lines = page.map(row => {
        if (row.payload === null) throw new Conflict('Snapshot export exceeded row byte limit');
        return row.payload;
      });
      const payload = Buffer.from(lines.join('\n') + '\n', 'utf8');
      rows += page.length;
      bytes += payload.length;
      if (rows > bounds.maxRows || bytes > bounds.maxBytes || partitions.length >= bounds.maxPartitions)
        throw new Conflict('Snapshot export exceeded its row, byte or partition limit');
      const file = partitionName(partitions.length);
      await staging.write(file, payload, signal);
      partitions.push({ file, section, rows: page.length, bytes: payload.length, sha256: hashSnapshotBytes(payload) });
      if (page.length < bounds.pageRows) break;
      after = page.at(-1)!.next!;
    }
  }
  return { partitions, rows, bytes };
}

async function encodeParquetSnapshot(
  manifest: InputSnapshotManifest, source: SnapshotStaging, target: SnapshotStaging,
  codec: InputSnapshotParquetCodec, bounds: Bounds, signal: AbortSignal,
): Promise<InputSnapshotManifest> {
  const partitions = [];
  let bytes = 0;
  for (const [blockIndex, part] of manifest.partitions.entries()) {
    signal.throwIfAborted();
    const payload = await source.read(part.file, part.bytes, signal);
    verifySnapshotPartition(part, payload);
    const encoded = await codec.encode({
      section: manifest.sections[part.section]!, sectionIndex: part.section, blockIndex, rows: part.rows,
    }, payload, signal);
    bytes += encoded.bytes.length;
    if (bytes > bounds.maxBytes) throw new Conflict('Parquet snapshot exceeded its output byte limit');
    const block = {
      ...part, file: partitionName(blockIndex, 'parquet'), bytes: encoded.bytes.length,
      sha256: hashSnapshotBytes(encoded.bytes), logicalSha256: encoded.logicalSha256,
    };
    await target.write(block.file, encoded.bytes, signal);
    partitions.push(block);
  }
  return inputSnapshotManifestSchema.parse({
    ...manifest, format: 'foundry-input-parquet-v1', partitions, bytes,
    contentSha256: digest({ sections: manifest.sections, partitions }),
  });
}

/** Internal producer for private-owner live projections. The caller supplies authenticated server context. */
export class QueryInputSnapshotExporter {
  private readonly installation: Installation;
  private readonly bounds: Bounds;

  constructor(private readonly db: Database, installation: z.input<typeof installationSchema>, private readonly catalog: InputSnapshotCatalog,
    bounds?: z.input<typeof boundsSchema>, private readonly parquet?: InputSnapshotParquetCodec) {
    this.installation = installationSchema.parse(installation);
    this.bounds = boundsSchema.parse(bounds ?? {});
  }

  async export(context: AuthorizedContext, raw: unknown, cancellation: AbortSignal): Promise<QueryInputSnapshot> {
    const request = requestSchema.parse(raw);
    if (Object.hasOwn(request, 'minCommit')) throw new InvalidInput('Minimum commit is unsupported for an observed PostgreSQL MVCC cut');
    const { model } = context;
    const principal = { ...context.principal, scopes: [...context.principal.scopes] };
    if (model.scenario !== undefined || model.evaluation !== undefined) throw new InvalidInput('Snapshot Scenario and overlay exports are unsupported');
    requireScope(principal, 'ontology:read');
    if (request.kind === 'owner-projection') {
      if (!isPrivateOwner(principal.owner) || (principal.actorOwner && principal.actorOwner !== principal.owner))
        throw new PermissionDenied('Snapshot export requires a private actor projection');
    }
    const actorOwner = request.kind === 'authorized-projection'
      ? (principal.actorOwner ?? principal.owner)
      : principal.owner;
    const scope = queryScopeSchema.parse({ ...this.installation, actorId: actorOwner, ontologyId: model.document.id });
    const id = snapshotCatalogId(scope, request.requestId);
    const signal = AbortSignal.any([cancellation, AbortSignal.timeout(this.bounds.timeoutMs)]);
    const parquet = request.format === 'foundry-input-parquet-v1';
    if (parquet && (!this.parquet || !this.catalog.list)) throw new Conflict('Parquet snapshot publication is unavailable');
    let staging: SnapshotStaging | undefined;
    let parquetStaging: SnapshotStaging | undefined;
    try {
      signal.throwIfAborted();
      const ownerSessionOpts = request.kind === 'authorized-projection'
        ? { memberAccess: Boolean(principal.memberAccess), ontology: scope.ontologyId }
        : undefined;
      const capture = await this.db.withOwner(scope.actorId, () => this.db.transaction(async client => {
        signal.throwIfAborted();
        await this.db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY', [], client);
        await this.db.query(`SET LOCAL statement_timeout = ${Math.min(this.bounds.timeoutMs, 5000)}`, [], client);
        // This first data statement takes the same MVCC cut that subsequent Access and graph reads use.
        const { rows: [cut] } = await this.db.query<{ storage: string; mvcc: string; observed: Date }>(`
          SELECT id::text AS storage, pg_current_snapshot()::text AS mvcc, statement_timestamp() AS observed
          FROM ${this.db.schema}.storage_identity WHERE singleton AND NOT pg_is_in_recovery()`, [], client);
        if (!cut) throw new Conflict('Snapshot export requires the identified PostgreSQL primary');
        const active = await new Metadata(this.db).active(scope.ontologyId, client);
        if (model.release !== active.release || model.projection !== active.projection || model.digest !== active.digest)
          throw new Conflict('Snapshot publication is no longer active');
        const access = await Access.load(this.db, principal, client, [scope.ontologyId]);
        const plans = sectionPlans(this.db, client, access, active, request, this.bounds);
        const sections = plans.map(plan => plan.schema);
        signal.throwIfAborted();
        const candidate = staging = await this.catalog.stage(id, signal);
        const content = await streamSections(plans, candidate, this.bounds, signal);
        signal.throwIfAborted();
        const manifest = inputSnapshotManifestSchema.parse({
          version: 1, format: 'foundry-input-jsonl-v1', requestId: request.requestId, scope, storageId: cut.storage,
          input: {
            version: 1, release: active.release, schemaDigest: active.digest, projection: active.projection, scenario: null,
            commitVector: [{ source: `postgres-mvcc:${cut.storage}`, commit: digest(cut.mvcc) }],
            actualTime: cut.observed.toISOString(), policyDigest: access.visibilityDigest,
            dependencies: {
              digest: digest(sections),
              objectTypes: sections.filter(section => section.kind === 'object').map(section => section.type),
              linkTypes: sections.filter(section => section.kind === 'link').map(section => section.type),
            },
          },
          sections, ...content, contentSha256: digest({ sections, partitions: content.partitions }),
        });
        return { manifest, candidate };
      }), ownerSessionOpts);
      signal.throwIfAborted();
      let { manifest, candidate } = capture;
      if (parquet) {
        parquetStaging = await this.catalog.stage(id, signal);
        if (!parquetStaging.list) throw new Conflict('Parquet snapshot staging inventory is unavailable');
        manifest = await encodeParquetSnapshot(manifest, candidate, parquetStaging, this.parquet!, this.bounds, signal);
        await candidate.discard();
        staging = undefined;
        candidate = parquetStaging;
      }
      if (!parquet) {
        for (const part of manifest.partitions) {
          signal.throwIfAborted();
          verifySnapshotPartition(part, await candidate.read(part.file, part.bytes, signal));
        }
      }
      const bytes = Buffer.from(JSON.stringify(manifest), 'utf8');
      if (bytes.length > snapshotCaps.manifestBytes) throw new Conflict('Snapshot manifest exceeded its byte bound');
      const input = queryInputSnapshotSchema.parse({
        ...manifest.input, manifest: { ref: `${id}/manifest.json`, sha256: hashSnapshotBytes(bytes) },
      });
      await candidate.write('manifest.json', bytes, signal);
      if (!bytes.equals(await candidate.read('manifest.json', bytes.length, signal))) throw new Conflict('Snapshot manifest readback differs');
      if (parquet) {
        for (const part of manifest.partitions) {
          signal.throwIfAborted();
          verifySnapshotFile(part, await candidate.read(part.file, part.bytes, signal));
        }
        verifySnapshotInventory(manifest.partitions, await candidate.list!(manifest.partitions.length + 1, signal));
      }
      await candidate.publish(signal);
      return input;
    } catch (error) {
      const cleanup = await Promise.allSettled([staging, parquetStaging].map(async stage => stage?.discard()));
      const failures = cleanup.flatMap(result => result.status === 'rejected' ? [result.reason] : []);
      if (failures.length) throw new AggregateError([error, ...failures], 'Snapshot export and cleanup failed');
      signal.throwIfAborted();
      throw error;
    }
  }
}
