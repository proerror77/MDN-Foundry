import { createHash, randomUUID } from 'node:crypto';
import { z } from 'zod';
import { Conflict, NotFound } from '../core/identity.js';
import { objectRefSchema, type ObjectRef } from '../ontology/schema.js';
import { withScenarioEvaluation, type FunctionContext, type FunctionHandler } from './functions.js';
import { geometryUploadCriterion } from '../ontology/applications.js';
import { Access } from './access.js';
import { Database } from './database.js';
import { Objects } from './objects.js';
import { querySchema } from './query-contract.js';
import type { PublishedOntology } from './published-ontology.js';
import type { Actions } from './actions.js';

const name = z.string().min(1).max(200);
export const objectViewSchema = z.strictObject({
  type: z.string(),
  title: name,
  properties: z.array(z.string()).max(30),
  links: z.array(z.string()).max(20),
  actions: z.array(z.string()).max(20),
  revision: z.number().int().min(0),
});
export const graphSchema = z.strictObject({
  object: objectRefSchema,
  depth: z.number().int().min(1).max(3).default(1),
  limit: z.number().int().min(1).max(150).default(60),
  truncate: z.boolean().default(false),
});
export const mapSchema = z.strictObject({ query: querySchema, property: z.string().default('coordinates') });
export async function initializeApplications(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.object_views(owner text NOT NULL,ontology text NOT NULL,type text NOT NULL,title text NOT NULL,body jsonb NOT NULL,revision integer NOT NULL,PRIMARY KEY(owner,ontology,type));
  CREATE TABLE IF NOT EXISTS ${db.schema}.geometry_blobs(ontology text NOT NULL,owner text NOT NULL,digest text NOT NULL,format text NOT NULL,bytes bytea NOT NULL,created_at timestamptz NOT NULL DEFAULT now(),PRIMARY KEY(ontology,owner,digest));
    ALTER TABLE ${db.schema}.geometry_blobs ADD COLUMN IF NOT EXISTS ontology text NOT NULL DEFAULT 'Eigos';
    ALTER TABLE ${db.schema}.geometry_blobs DROP CONSTRAINT IF EXISTS geometry_blobs_pkey;
    ALTER TABLE ${db.schema}.geometry_blobs ADD PRIMARY KEY(ontology,owner,digest);`);
}
function validateGeometry(bytes: Buffer, format: string) {
  const text = () => bytes.toString('utf8');
  if (format === 'glb') {
    if (
      bytes.length < 20 ||
      bytes.readUInt32LE(0) !== 0x46546c67 ||
      bytes.readUInt32LE(4) !== 2 ||
      bytes.readUInt32LE(8) !== bytes.length
    )
      throw new Conflict('Invalid GLB container');
  } else if (format === 'gltf') {
    let data: Record<string, unknown>;
    try {
      data = JSON.parse(text());
    } catch {
      throw new Conflict('Invalid GLTF JSON');
    }
    if ((data.asset as { version?: unknown } | undefined)?.version !== '2.0')
      throw new Conflict('GLTF 2.0 is required');
  } else if (format === 'obj') {
    if (!/^v\s+[-+.\d]/m.test(text()) || !/^f\s+\d/m.test(text()))
      throw new Conflict('OBJ requires vertices and faces');
  } else if (format === 'stl') {
    const binary = bytes.length >= 84 && 84 + bytes.readUInt32LE(80) * 50 === bytes.length;
    if (
      !binary &&
      (!/^\s*solid\b/.test(text()) || !text().includes('facet normal') || !text().includes('endfacet'))
    )
      throw new Conflict('Invalid STL model');
  } else if (
    format === 'ply' &&
    (!text().startsWith('ply') || !text().slice(0, 10000).includes('end_header'))
  )
    throw new Conflict('Invalid PLY model');
}
export class Applications {
  constructor(private readonly db: Database) {}
  async saveView(access: Access, model: PublishedOntology, raw: unknown) {
    const input = objectViewSchema.parse(raw);
    access.readMetadata(model, input.type);
    for (const field of input.properties) model.propertyName(input.type, input.type, field);
    for (const link of input.links) model.navigation(input.type, link);
    for (const action of input.actions) {
      model.action(action);
      access.definition(model, 'action', action);
    }
    return this.db.transaction(async (client) => {
      const result = await this.db.query(
        `INSERT INTO ${this.db.schema}.object_views(owner,ontology,type,title,body,revision) SELECT $1,$2,$3,$4,$5,1 WHERE $6=0
      ON CONFLICT(owner,ontology,type) DO UPDATE SET title=excluded.title,body=excluded.body,revision=object_views.revision+1 WHERE object_views.revision=$6 RETURNING revision`,
        [access.principal.owner, model.document.id, input.type, input.title, input, input.revision],
        client,
      );
      if (!result.rowCount && input.revision > 0) {
        const updated = await this.db.query(
          `UPDATE ${this.db.schema}.object_views SET title=$4,body=$5,revision=revision+1 WHERE owner=$1 AND ontology=$2 AND type=$3 AND revision=$6 RETURNING revision`,
          [access.principal.owner, model.document.id, input.type, input.title, input, input.revision],
          client,
        );
        if (!updated.rowCount) throw new Conflict('Object view changed');
        await access.refresh(client);
        return { ...input, revision: updated.rows[0]!.revision };
      }
      if (!result.rowCount) throw new Conflict('Object view already exists');
      await access.refresh(client);
      return { ...input, revision: result.rows[0]!.revision };
    });
  }
  async view(access: Access, model: PublishedOntology, type: string) {
    access.readMetadata(model, type);
    const row = (
      await this.db.query(
        `SELECT body,revision FROM ${this.db.schema}.object_views WHERE owner=$1 AND ontology=$2 AND type=$3`,
        [access.principal.owner, model.document.id, type],
      )
    ).rows[0];
    const definitions = access.hasClearanceLimit() ? access.describe(model) : undefined;
    const fields = definitions ? definitions.objectTypes.find(item => item.apiName === type)?.properties ?? {} : model.object(type).properties;
    const links = definitions && new Set(definitions.linkTypes.map(item => item.apiName));
    const actions = definitions && new Set(definitions.actionTypes.map(item => item.apiName));
    const visible = (view: {
      type: string;
      title: string;
      properties: string[];
      links: string[];
      actions: string[];
      revision: number;
    }) => ({
      ...view,
      properties: view.properties.filter((field) => Object.hasOwn(fields, field) && (!definitions || access.cellVisibility(model, type, field).visible)),
      links: view.links.filter((name) => {
        try {
          const navigation = model.navigation(type, name);
          return (links ? links.has(navigation.link) : access.canDefine(model, 'link', navigation.link)) && access.canRead(model, navigation.target);
        } catch {
          return false;
        }
      }),
      actions: view.actions.filter(
        (name) => actions ? actions.has(name) : model.actions.has(name) && access.canDefine(model, 'action', name),
      ),
    });
    if (row) return visible({ ...row.body, revision: row.revision });
    if (!access.principal.owner.startsWith('org:') && access.organizations.size === 1) {
      const [soleOrgId] = access.organizations.keys();
      if (soleOrgId) {
        const orgRow = (
          await this.db.query(
            `SELECT body FROM ${this.db.schema}.object_views WHERE owner=$1 AND ontology=$2 AND type=$3`,
            [`org:${soleOrgId}`, model.document.id, type],
          )
        ).rows[0];
        if (orgRow) return visible({ ...orgRow.body, revision: 0 });
      }
    }
    return visible({
      type,
      title: model.object(type).displayName,
      properties: Object.entries(model.object(type).properties)
        .filter(([,definition])=>definition.renderHints?.hidden!==true&&definition.renderHints?.visibility!=='hidden')
        .sort((a,b)=>Number(b[1].renderHints?.prominent===true||b[1].renderHints?.visibility==='prominent')-Number(a[1].renderHints?.prominent===true||a[1].renderHints?.visibility==='prominent'))
        .map(([name])=>name),
      links: [...model.links.values()].flatMap((link) =>
        [link.from, link.to].filter((side) => side.type === type).map((side) => side.name),
      ),
      actions: [],
      revision: 0,
    });
  }
  async graph(access: Access, model: PublishedOntology, raw: unknown) {
    const input = graphSchema.parse(raw),
      objects = new Objects(this.db, model, access);
    const root = await objects.read(input.object),
      nodes = new Map([[JSON.stringify(root.ref), root]]),
      edges: Array<{ type: string; name: string; from: ObjectRef; to: ObjectRef }> = [],
      seenEdges = new Set<string>(),
      nodeOwners = new Map<string, Map<string, string>>();
    const recordOwner = (type: string, id: string, owner: string | undefined) => {
      if (!owner) return;
      let byId = nodeOwners.get(type);
      if (!byId) {
        byId = new Map();
        nodeOwners.set(type, byId);
      }
      if (!byId.has(id)) byId.set(id, owner);
    };
    recordOwner(root.ref.type, root.ref.id, objects.lastReadOwnerFor(root.ref));
    const linksByType = new Map<string, Array<{ type: string; name: string; target: string }>>();
    const authorizedLinksFor = (sourceType: string) => {
      let cached = linksByType.get(sourceType);
      if (!cached) {
        cached = [];
        for (const link of model.links.values()) {
          for (const side of [link.from, link.to]) {
            if (side.type !== sourceType) continue;
            if (!access.canDefine(model, 'link', link.apiName)) continue;
            const target = model.navigation(sourceType, side.name).target;
            if (!access.canRead(model, target)) continue;
            cached.push({ type: link.apiName, name: side.name, target });
          }
        }
        linksByType.set(sourceType, cached);
      }
      return cached;
    };
    const BATCH_CONCURRENCY = 6;
    const runBounded = async <T, R>(items: readonly T[], concurrency: number, worker: (item: T) => Promise<R>): Promise<R[]> => {
      const results = new Array<R>(items.length);
      let cursor = 0;
      const lanes = Math.min(concurrency, items.length);
      await Promise.all(
        Array.from({ length: lanes }, async () => {
          while (true) {
            const index = cursor++;
            if (index >= items.length) return;
            results[index] = await worker(items[index]!);
          }
        }),
      );
      return results;
    };
    let truncated = false;
    let frontier: ObjectRef[] = [root.ref];
    for (let depth = 0; depth < input.depth; depth++) {
      if (!frontier.length) break;
      if (input.truncate && nodes.size >= input.limit && truncated) break;
      // Group frontier refs by type while preserving deterministic order.
      const refsByType = new Map<string, ObjectRef[]>();
      for (const ref of frontier) {
        let list = refsByType.get(ref.type);
        if (!list) {
          list = [];
          refsByType.set(ref.type, list);
        }
        list.push(ref);
      }
      type BatchTask = { sourceType: string; link: { type: string; name: string; target: string }; sources: ObjectRef[] };
      const tasks: BatchTask[] = [];
      for (const [sourceType, sources] of refsByType) {
        for (const link of authorizedLinksFor(sourceType)) {
          tasks.push({ sourceType, link, sources });
        }
      }
      if (!tasks.length) break;
      const batchResults = new Map<string, Awaited<ReturnType<Objects['followBatch']>>>();
      const executeTasks = async (slice: readonly BatchTask[]) => {
        const outputs = await runBounded(slice, BATCH_CONCURRENCY, task =>
          objects.followBatch(task.sources, task.link.name, task.sourceType, task.sourceType, {
            perSourceLimit: input.limit,
            truncate: input.truncate,
            sourceOwners: nodeOwners.get(task.sourceType),
            sourcesVerified: true,
          }),
        );
        for (let i = 0; i < slice.length; i++) {
          const task = slice[i]!;
          const result = outputs[i]!;
          batchResults.set(`${task.sourceType}\0${task.link.name}`, result);
          for (const [targetId, owner] of result.targetOwners) {
            recordOwner(task.link.target, targetId, owner);
          }
        }
      };
      const next: ObjectRef[] = [];
      const applyLinkNeighbors = (ref: ObjectRef, link: { type: string; name: string; target: string }) => {
        const result = batchResults.get(`${ref.type}\0${link.name}`);
        if (!result) return;
        if (result.truncated) truncated = true;
        const neighbors = result.bySource.get(ref.id) ?? [];
        for (const neighbor of neighbors) {
          const key = JSON.stringify(neighbor.ref);
          if (!nodes.has(key)) {
            if (nodes.size >= input.limit) {
              if (!input.truncate) {
                throw new Conflict('Graph exceeds the selected node limit; reduce depth');
              }
              truncated = true;
              continue;
            }
            nodes.set(key, neighbor);
            next.push(neighbor.ref);
          }
          const edgeKey = JSON.stringify([link.type, link.name, ref.type, ref.id, neighbor.ref.type, neighbor.ref.id]);
          if (!seenEdges.has(edgeKey)) {
            seenEdges.add(edgeKey);
            edges.push({ type: link.type, name: link.name, from: ref, to: neighbor.ref });
          }
        }
      };
      // For a single-node frontier (depth 0), chunk by link wave so strict early termination skips excess link queries.
      if (frontier.length === 1 && input.truncate) {
        const ref = frontier[0]!;
        for (let offset = 0; offset < tasks.length; offset += BATCH_CONCURRENCY) {
          if (nodes.size >= input.limit && truncated) break;
          const wave = tasks.slice(offset, offset + BATCH_CONCURRENCY);
          await executeTasks(wave);
          for (const task of wave) {
            applyLinkNeighbors(ref, task.link);
          }
        }
      } else {
        await executeTasks(tasks);
        for (const ref of frontier) {
          if (input.truncate && nodes.size >= input.limit && truncated) break;
          for (const link of authorizedLinksFor(ref.type)) {
            applyLinkNeighbors(ref, link);
          }
        }
      }
      if (input.truncate && nodes.size >= input.limit && truncated) break;
      frontier = next;
    }
    return { nodes: [...nodes.values()], edges, truncated, limit: input.limit };
  }
  async map(access: Access, model: PublishedOntology, raw: unknown) {
    const input = mapSchema.parse(raw),
      page = await new Objects(this.db, model, access).query(input.query);
    return {
      ...page,
      items: page.items.flatMap((object) => {
        const coordinates = object.properties[input.property] as { lat?: unknown; lng?: unknown } | undefined;
        if (
          !coordinates ||
          typeof coordinates.lat !== 'number' ||
          typeof coordinates.lng !== 'number' ||
          !Number.isFinite(coordinates.lat) ||
          !Number.isFinite(coordinates.lng)
        )
          return [];
        return [
          {
            ...object,
            latitude: coordinates.lat,
            longitude: coordinates.lng,
            coordinateSystem: object.properties.coordinateSystem ?? 'unspecified',
          },
        ];
      }),
    };
  }
  async upload(access: Access, model: PublishedOntology, actions: Actions, bytes: Buffer, raw: unknown) {
    const input = z
      .strictObject({
        name,
        format: z.enum(['glb', 'gltf', 'obj', 'stl', 'ply']),
        units: z.string().min(1).max(30).default('file units'),
      })
      .parse(raw);
    if (!bytes.length || bytes.length > 20 * 1024 * 1024)
      throw new Conflict('Model must be between 1 byte and 20 MiB');
    validateGeometry(bytes, input.format);
    access.action(model, 'RegisterGeometry');
    const hash = createHash('sha256').update(bytes).digest('hex');
    await this.db.query(
      `INSERT INTO ${this.db.schema}.geometry_blobs(ontology,owner,digest,format,bytes) VALUES($1,$2,$3,$4,$5) ON CONFLICT DO NOTHING`,
      [model.document.id, access.principal.owner, hash, input.format, bytes],
    );
    return actions.apply(
      access,
      model,
      'RegisterGeometry',
      {
        id: hash,
        name: input.name,
        format: input.format,
        contentHash: hash,
        byteLength: bytes.length,
        units: input.units,
      },
      // The blob/object identity deduplicates content. Each upload is a new registration attempt,
      // so another publication or a prior compensation cannot reuse a retired Action receipt.
      'geometry:' + randomUUID(),
    );
  }
  async download(access: Access, model: PublishedOntology, id: string) {
    const object = await new Objects(this.db, model, access).read({ type: 'GeometryAsset', id });
    const row = (
      await this.db.query(
        `SELECT bytes,format FROM ${this.db.schema}.geometry_blobs WHERE owner=$1 AND digest=$2 AND ontology=$3`,
        [access.principal.owner, object.properties.contentHash, model.document.id],
      )
    ).rows[0];
    if (!row) throw new NotFound('Model file is unavailable');
    await access.refresh();
    return row;
  }
}
export function applicationFunctions(db: Database): ReadonlyMap<string, FunctionHandler> {
  const matchesUpload = async (input: Record<string, unknown>, context: FunctionContext) => {
    const { id, contentHash, format, byteLength } = input;
    if (id !== contentHash) return false;
    const { rows } = await db.query(
      `SELECT format,octet_length(bytes) AS size FROM ${db.schema}.geometry_blobs
        WHERE owner=$1 AND digest=$2 AND ontology=$3`,
      [context.principal.owner, contentHash, context.objects.model.document.id],
      context.scenarioEvaluation?.client,
    );
    const row = rows[0];
    return row?.format === format && row?.size === byteLength;
  };
  return new Map<string, FunctionHandler>([
    [geometryUploadCriterion, withScenarioEvaluation(matchesUpload)],
    [
      'registerGeometry',
      async (input, context) => {
        if (!context.edit) throw new Conflict('Model registration requires an Action');
        if (!await matchesUpload(input, context)) throw new Conflict('Uploaded model does not match its metadata');
        const ref = { type: 'GeometryAsset', id: String(input.id) };
        return context.edit(ref, async (graph) => {
          await graph.create(ref, input);
        });
      },
    ],
    [
      'annotateGeometry',
      async (input, context) => {
        if (!context.edit) throw new Conflict('Model annotations require an Action');
        const asset = objectRefSchema.parse(input.asset);
        if (asset.type !== 'GeometryAsset') throw new Conflict('Select a geometry asset');
        await context.objects.read(asset);
        const points = z
          .array(z.tuple([z.number().finite(), z.number().finite(), z.number().finite()]))
          .min(1)
          .max(2)
          .parse(input.points);
        if (input.kind === 'measurement' && points.length !== 2)
          throw new Conflict('A measurement requires two positions');
        if (input.kind === 'section' && (points.length !== 2 || Math.hypot(...points[1]!) === 0))
          throw new Conflict('A section requires a position and nonzero normal');
        const distance =
          input.kind === 'measurement' && points.length === 2
            ? Math.hypot(...points[0]!.map((value, index) => value - points[1]![index]!))
            : 0;
        const ref = { type: 'GeometryAnnotation', id: String(input.id) };
        return context.edit(ref, async (graph) => {
          await graph.create(ref, {
            id: ref.id,
            name: input.name,
            note: input.note,
            kind: input.kind,
            points,
            distance,
            createdAt: new Date().toISOString(),
          });
          await graph.link({ type: 'GeometryAnnotationAsset', from: ref, to: asset });
        });
      },
    ],
  ]);
}
