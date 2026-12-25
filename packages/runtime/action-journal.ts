import { combineClassification } from '../ontology/classification.js';
import { HotEditBuffer } from './hot-edit-buffer.js';
import { Conflict, NotFound, digest } from '../core/identity.js';
import type { LinkData, ObjectRef } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { Database } from './database.js';
import { Objects, type ObjectCreateInput, type ScenarioObjectWrite } from './objects.js';
import { SHARED_PUBLIC_SCOPE, parseOrgScopeOwner } from './organizations.js';
import { objectLinks, objectLinksBatch } from './scenario-store.js';

type Snapshot = { revision: number; properties: Record<string, unknown> } | null;
export interface ObjectChange {
  ref: ObjectRef;
  before: Snapshot;
  after: Snapshot;
  afterLinks: unknown[];
}
export interface LinkChange {
  edge: LinkData;
  owner?: string;
  fromScope?: string | null;
  toScope?: string | null;
  before: boolean;
  after: boolean;
  beforeProperties?: Record<string, unknown> | null;
  afterProperties?: Record<string, unknown> | null;
}

function bareEdge(edge: LinkData): LinkData {
  return { type: edge.type, from: edge.from, to: edge.to };
}

function edgeKey(edge: LinkData, owner: string): string {
  return digest({ owner, ...bareEdge(edge) });
}

export async function initializeActionUndo(db: Database) {
  await db.query(`CREATE TABLE IF NOT EXISTS ${db.schema}.action_changes(
    owner text NOT NULL,request_id text NOT NULL,release text NOT NULL,action text NOT NULL,result jsonb NOT NULL,
    objects jsonb NOT NULL,links jsonb NOT NULL,undone_by text,PRIMARY KEY(owner,request_id));
    CREATE TABLE IF NOT EXISTS ${db.schema}.action_undo_requests(
    owner text NOT NULL,request_id text NOT NULL,original_request_id text NOT NULL,result jsonb NOT NULL,
    PRIMARY KEY(owner,request_id));`);
}

/** Records only touched objects and links on the Action's existing transaction. */
export class JournalObjects extends Objects {
  private readonly beforeObjects = new Map<string, { ref: ObjectRef; before: Snapshot }>();
  private readonly beforeLinks = new Map<
    string,
    {
      owner: string;
      edge: LinkData;
      fromScope?: string | null;
      toScope?: string | null;
      before: boolean;
      beforeProperties: Record<string, unknown> | null;
    }
  >();
  private async snapshot(ref: ObjectRef): Promise<Snapshot> {
    const buffered=HotEditBuffer.for(this.client,this.model,this.owner,ref);
    if (buffered) return buffered.snapshot();
    const row = (
      await this.db.query(
        `SELECT revision,properties FROM ${this.db.schema}.objects WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4`,
        [this.model.projection, this.owner, ref.type, ref.id],
        this.client,
      )
    ).rows[0];
    return row ? { revision: Number(row.revision), properties: row.properties } : null;
  }
  private async remember(ref: ObjectRef) {
    const key = digest(ref);
    if (!this.beforeObjects.has(key)) this.beforeObjects.set(key, { ref, before: await this.snapshot(ref) });
  }
  private async linkSnapshot(
    edge: LinkData,
    owner = this.owner,
  ): Promise<{ present: boolean; fromScope?: string | null; toScope?: string | null; properties: Record<string, unknown> | null }> {
    const row = (
      await this.db.query<{ from_scope: string | null; to_scope: string | null; properties: Record<string, unknown> | null }>(
        `SELECT from_scope,to_scope,properties FROM ${this.db.schema}.links WHERE projection=$1 AND owner=$2 AND type=$3 AND from_type=$4 AND from_id=$5 AND to_type=$6 AND to_id=$7`,
        [
          this.model.projection,
          owner,
          edge.type,
          edge.from.type,
          edge.from.id,
          edge.to.type,
          edge.to.id,
        ],
        this.client,
      )
    ).rows[0];
    return row
      ? { present: true, fromScope: row.from_scope ?? null, toScope: row.to_scope ?? null, properties: row.properties ?? null }
      : { present: false, properties: null };
  }
  private async rememberLink(edge: LinkData, owner = this.owner) {
    const bare = bareEdge(edge);
    const key = edgeKey(bare, owner);
    if (!this.beforeLinks.has(key)) {
      const snap = await this.linkSnapshot(bare, owner);
      this.beforeLinks.set(key, {
        owner,
        edge: bare,
        ...(snap.present ? { fromScope: snap.fromScope, toScope: snap.toScope } : {}),
        before: snap.present,
        beforeProperties: snap.properties,
      });
    }
  }
  protected override onObjectsCreated(refs: readonly ObjectRef[]) {
    for (const ref of refs) {
      const key = digest(ref);
      if (!this.beforeObjects.has(key)) this.beforeObjects.set(key, { ref, before: null });
    }
  }
  protected override onObjectUpserted(ref: ObjectRef, before: { revision: number; properties: Record<string, unknown> } | null) {
    const key = digest(ref);
    if (!this.beforeObjects.has(key)) this.beforeObjects.set(key, { ref, before });
  }
  protected override onLinksAdded(
    entries: readonly {
      owner: string;
      edge: LinkData;
      fromScope: string | null;
      toScope: string | null;
      existed: boolean;
      beforeProperties: Record<string, unknown> | null;
      afterProperties: Record<string, unknown> | null;
    }[],
  ) {
    for (const entry of entries) {
      const bare = bareEdge(entry.edge);
      const key = edgeKey(bare, entry.owner);
      if (!this.beforeLinks.has(key)) {
        this.beforeLinks.set(key, {
          owner: entry.owner,
          edge: bare,
          fromScope: entry.fromScope,
          toScope: entry.toScope,
          before: entry.existed,
          beforeProperties: entry.existed ? entry.beforeProperties : null,
        });
      }
    }
  }
  protected override onLinksRemoved(
    removed: readonly {
      owner: string;
      edge: LinkData;
      fromScope: string | null;
      toScope: string | null;
      properties: Record<string, unknown> | null;
    }[],
  ) {
    for (const item of removed) {
      const bare = bareEdge(item.edge);
      const key = edgeKey(bare, item.owner);
      if (!this.beforeLinks.has(key)) {
        this.beforeLinks.set(key, {
          owner: item.owner,
          edge: bare,
          fromScope: item.fromScope,
          toScope: item.toScope,
          before: true,
          beforeProperties: item.properties ?? null,
        });
      }
    }
  }
  override async create(ref: ObjectRef, properties: Record<string, unknown>) {
    return this.createBatch([{ ref, properties }]);
  }
  override async createBatch(items: readonly ObjectCreateInput[]) {
    return super.createBatch(items);
  }
  override async edit(ref: ObjectRef, revision: number, fields: Record<string, unknown>, expected?: Record<string, unknown>) {
    await this.lockObjects([ref], 'exclusive');
    await this.remember(ref);
    return super.edit(ref, revision, fields, expected);
  }
  override async remove(ref: ObjectRef, revision: number) {
    await this.lockObjects([ref], 'exclusive');
    await this.remember(ref);
    return super.remove(ref, revision);
  }
  override async writeScenarioObjects(edits: readonly ScenarioObjectWrite[]) {
    if (!edits.length) return;
    this.requireExclusive('Scenario batch write');
    await this.lockWrites();
    const unseen = edits.map(edit => edit.ref).filter(ref => !this.beforeObjects.has(digest(ref)));
    const snapshots = await this.liveSnapshots(unseen);
    for (const ref of unseen) {
      const key = digest(ref);
      this.beforeObjects.set(key, { ref, before: snapshots.get(key) ?? null });
    }
    return super.writeScenarioObjects(edits);
  }
  override async ingestBatch(
    rows: readonly { ref: ObjectRef; properties: Record<string, unknown> | null }[],
    source = 'default',
    observedAt?: string,
  ) {
    await this.lockObjects(rows.map(row => row.ref), 'exclusive');
    for (const row of rows) {
      await this.remember(row.ref);
      for (const link of await objectLinks(this.db, this.model, this.owner, row.ref, this.client)) {
        await this.rememberLink({
          type: link.type,
          from: { type: link.from_type, id: link.from_id },
          to: { type: link.to_type, id: link.to_id },
        });
      }
    }
    return super.ingestBatch(rows, source, observedAt);
  }
  private async liveLinks(edges: readonly LinkData[], owner = this.owner) {
    const found = new Map<string, Record<string, unknown> | null>();
    if (!edges.length) return found;
    const { rows } = await this.db.query<{
      type: string;
      from_type: string;
      from_id: string;
      to_type: string;
      to_id: string;
      properties: Record<string, unknown> | null;
    }>(`
      SELECT l.type,l.from_type,l.from_id,l.to_type,l.to_id,l.properties FROM ${this.db.schema}.links l
      JOIN jsonb_to_recordset($3::jsonb) AS e(type text,from_type text,from_id text,to_type text,to_id text)
        ON (l.type,l.from_type,l.from_id,l.to_type,l.to_id)=(e.type,e.from_type,e.from_id,e.to_type,e.to_id)
      WHERE l.projection=$1 AND l.owner=$2`, [this.model.projection, owner, JSON.stringify(edges.map(edge => ({
        type: edge.type, from_type: edge.from.type, from_id: edge.from.id, to_type: edge.to.type, to_id: edge.to.id,
      })))], this.client);
    for (const row of rows) {
      const edge: LinkData = {
        type: row.type,
        from: { type: row.from_type, id: row.from_id },
        to: { type: row.to_type, id: row.to_id },
      };
      found.set(edgeKey(edge, owner), row.properties ?? null);
    }
    return found;
  }
  private async rememberLinksBatch(edges: readonly LinkData[], owner = this.owner) {
    if (!edges.length) return;
    const unseen = edges.map(bareEdge).filter(edge => !this.beforeLinks.has(edgeKey(edge, owner)));
    if (!unseen.length) return;
    const before = await this.liveLinks(unseen, owner);
    for (const edge of unseen) {
      const key = edgeKey(edge, owner);
      if (this.beforeLinks.has(key)) continue;
      this.beforeLinks.set(key, {
        owner,
        edge,
        before: before.has(key),
        beforeProperties: before.has(key) ? (before.get(key) ?? null) : null,
      });
    }
  }
  private async rememberScenarioLinks(edges: readonly LinkData[]) {
    if (!edges.length) return;
    this.requireExclusive('Scenario link writes');
    await this.lockWrites();
    await this.rememberLinksBatch(edges, this.owner);
  }
  override async linkBatch(
    edges: readonly LinkData[],
    scenarioMerge = false,
    replaceProperties = scenarioMerge,
    explicitEndpointScopes?: readonly ({ fromScope?: string | null; toScope?: string | null } | undefined)[],
  ) {
    return super.linkBatch(edges, scenarioMerge, replaceProperties, explicitEndpointScopes);
  }
  override async unlinkScenarioLinks(edges: readonly LinkData[]) {
    await this.rememberScenarioLinks(edges);
    return super.unlinkScenarioLinks(edges);
  }
  override async unlink(
    edge: LinkData,
    explicitScopes?: { fromScope?: string | null; toScope?: string | null },
  ) {
    await this.lockObjects([edge.from, edge.to], 'exclusive');
    await this.rememberLink(edge);
    return super.unlink(edge, explicitScopes);
  }
  async changes() {
    const objects: ObjectChange[] = [],
      links: LinkChange[] = [];
    // Compatible hot edits share one unflushed row, but each original request needs its own undo snapshot.
    const only = this.beforeObjects.size === 1 ? this.beforeObjects.values().next().value : undefined;
    const buffer = only && HotEditBuffer.for(this.client,this.model,this.owner,only.ref);
    const coveredObjects = new Set<string>();
    const coveredLinkKeys = new Set<string>();
    if (buffer && only) {
      const after = buffer.snapshot();
      if (digest(only.before) !== digest(after)) {
        const afterLinks = await buffer.links(() => objectLinks(this.db,this.model,this.owner,only.ref,this.client));
        objects.push({...only,after,afterLinks});
      }
    } else {
      const after = await this.liveSnapshots([...this.beforeObjects.values()].map(item => item.ref));
      const changed = [...this.beforeObjects].flatMap(([key, item]) => {
        const snapshot = after.get(key) ?? null;
        return digest(item.before) === digest(snapshot) ? [] : [{ ...item, after: snapshot }];
      });
      const edges = await objectLinksBatch(this.db, this.model, this.owner, changed.map(item => item.ref), this.client);
      for (const item of changed) {
        const key = digest(item.ref);
        const incident = edges.get(key) ?? [];
        objects.push({ ...item, afterLinks: incident });
        coveredObjects.add(key);
        for (const raw of incident as { type: string; from_type: string; from_id: string; to_type: string; to_id: string }[]) {
          coveredLinkKeys.add(edgeKey({
            type: raw.type,
            from: { type: raw.from_type, id: raw.from_id },
            to: { type: raw.to_type, id: raw.to_id },
          }, this.owner));
        }
      }
    }
    const needsLiveProbe = (item: { owner: string; edge: LinkData }) => {
      if (item.owner !== this.owner) return true;
      const linkProps = this.model.links.get(item.edge.type)?.properties;
      if (linkProps && Object.keys(linkProps).length > 0) return true;
      return !coveredObjects.has(digest(item.edge.from)) && !coveredObjects.has(digest(item.edge.to));
    };
    const byOwner = new Map<string, LinkData[]>();
    for (const item of this.beforeLinks.values()) {
      if (!needsLiveProbe(item)) continue;
      const list = byOwner.get(item.owner) ?? [];
      list.push(item.edge);
      byOwner.set(item.owner, list);
    }
    const liveByOwner = new Map<string, Map<string, Record<string, unknown> | null>>();
    for (const [owner, ownerEdges] of byOwner) {
      liveByOwner.set(owner, await this.liveLinks(ownerEdges, owner));
    }
    for (const [key, item] of this.beforeLinks) {
      const probed = needsLiveProbe(item);
      const liveMap = probed ? liveByOwner.get(item.owner)! : undefined;
      const after = probed ? liveMap!.has(key) : coveredLinkKeys.has(key);
      const afterProperties = probed && after ? (liveMap!.get(key) ?? null) : null;
      const changed =
        item.before !== after ||
        digest({ value: item.beforeProperties }) !== digest({ value: afterProperties });
      if (changed) {
        links.push({
          edge: item.edge,
          ...(item.owner !== this.owner ? { owner: item.owner } : {}),
          ...(item.fromScope !== undefined ? { fromScope: item.fromScope } : {}),
          ...(item.toScope !== undefined ? { toScope: item.toScope } : {}),
          before: item.before,
          after,
          beforeProperties: item.beforeProperties,
          afterProperties,
        });
      }
    }
    return { objects, links };
  }
}

export async function compensate(graph: Objects, objects: ObjectChange[], links: LinkChange[]) {
  const equal = (left: unknown, right: unknown) => digest({ value: left }) === digest({ value: right });
  for (const change of objects) {
    const row = (
      await graph.db.query(
        `SELECT revision,properties FROM ${graph.db.schema}.objects WHERE projection=$1 AND owner=$2 AND type=$3 AND id=$4`,
        [graph.model.projection, graph.owner, change.ref.type, change.ref.id],
        graph.client,
      )
    ).rows[0];
    const live = row ? { revision: Number(row.revision), properties: row.properties } : undefined;
    if (live) await graph.read(change.ref);
    if (change.after) {
      if (
        !live ||
        live.revision !== change.after.revision ||
        digest(live.properties) !== digest(change.after.properties)
      )
        throw new Conflict('An edited object changed after this Action');
      if (
        digest(await objectLinks(graph.db, graph.model, graph.owner, change.ref, graph.client)) !==
        digest(change.afterLinks)
      )
        throw new Conflict('An edited object has newer relationships');
    } else if (live) throw new Conflict('A deleted object has been recreated');
    if (change.before) {
      graph.access.readRow(graph.model, change.ref.type, change.before.properties);
      const changed = [
        ...new Set([
          ...Object.keys(change.before.properties),
          ...Object.keys(change.after?.properties ?? {}),
        ]),
      ].filter(
        (field) => !change.after || !equal(change.before!.properties[field], change.after.properties[field]),
      );
      if (
        changed.some(
          (field) => !graph.access.cell(graph.model, change.ref.type, field, change.before!.properties),
        )
      )
        throw new Conflict('Undo would restore a hidden property');
    }
  }
  let actorAccessPromise: Promise<Access> | undefined;
  const getActorAccess = () => (actorAccessPromise ??= graph.access.asActor(graph.client));
  const scopedGraphCache = new Map<string, Objects>();
  const graphForLinkOwner = async (linkOwner: string): Promise<Objects> => {
    if (linkOwner === graph.owner) return graph;
    const cached = scopedGraphCache.get(linkOwner);
    if (cached) return cached;
    const actorAccess = await getActorAccess();
    let scopedAccess: Access;
    if (linkOwner === SHARED_PUBLIC_SCOPE) {
      scopedAccess = actorAccess.forSharedCatalog();
    } else {
      const orgId = parseOrgScopeOwner(linkOwner);
      if (orgId) {
        scopedAccess = actorAccess.forOrganization(orgId);
      } else if (linkOwner === actorAccess.actorOwner) {
        scopedAccess = actorAccess;
      } else {
        throw new Conflict('Undo requires write access to the affected cross-scope relationship');
      }
    }
    const scoped = new Objects(graph.db, graph.model, scopedAccess, graph.client, graph.change);
    scopedGraphCache.set(linkOwner, scoped);
    return scoped;
  };
  for (const change of links) {
    graph.access.definition(graph.model, 'link', change.edge.type);
    const linkOwner = change.owner ?? graph.owner;
    if (change.owner && change.owner !== graph.owner) {
      const actorAccess = await getActorAccess();
      if (!actorAccess.canWriteScope(linkOwner, graph.model.document.id)) {
        throw new Conflict('Undo requires write access to the affected cross-scope relationship');
      }
    }
    const row = (
      await graph.db.query<{ properties: Record<string, unknown> | null }>(
        `SELECT properties FROM ${graph.db.schema}.links WHERE projection=$1 AND owner=$2 AND type=$3 AND from_type=$4 AND from_id=$5 AND to_type=$6 AND to_id=$7`,
        [
          graph.model.projection,
          linkOwner,
          change.edge.type,
          change.edge.from.type,
          change.edge.from.id,
          change.edge.to.type,
          change.edge.to.id,
        ],
        graph.client,
      )
    ).rows[0];
    const present = row !== undefined;
    if (present !== change.after) throw new Conflict('A relationship changed after this Action');
    if (present && change.afterProperties !== undefined && !equal(row.properties ?? null, change.afterProperties ?? null)) {
      throw new Conflict('A relationship changed after this Action');
    }
    if (change.before) {
      const linkDef = graph.model.links.get(change.edge.type);
      const declared = linkDef?.properties ?? {};
      const beforeProps = change.beforeProperties ?? {};
      const afterProps = change.afterProperties ?? {};
      const linkBaseLabel = combineClassification(graph.model.document.classification, linkDef?.classification);
      for (const [propName, propDef] of Object.entries(declared)) {
        if (equal(beforeProps[propName], afterProps[propName])) continue;
        const propLabel = combineClassification(linkBaseLabel, propDef.classification);
        if (!graph.access.canSeeModelData(propLabel)) {
          throw new Conflict('Undo would restore a hidden link property');
        }
      }
    }
  }
  for (const change of links) {
    if (!change.before && change.after) {
      const linkGraph = await graphForLinkOwner(change.owner ?? graph.owner);
      const explicitScopes =
        change.fromScope !== undefined || change.toScope !== undefined
          ? { fromScope: change.fromScope, toScope: change.toScope }
          : undefined;
      await linkGraph.unlink(bareEdge(change.edge), explicitScopes);
    }
  }
  for (const change of objects) {
    if (!change.before) continue;
    if (!change.after) await graph.create(change.ref, change.before.properties);
    else {
      const fields = Object.fromEntries(
        [...new Set([...Object.keys(change.before.properties), ...Object.keys(change.after.properties)])]
          .filter((field) => !equal(change.before!.properties[field], change.after!.properties[field]))
          .map((field) => [field, change.before!.properties[field]]),
      );
      await graph.edit(change.ref, change.after.revision, fields);
    }
  }
  for (const change of objects)
    if (!change.before && change.after) await graph.remove(change.ref, change.after.revision);
  for (const change of links) {
    if (!change.before) continue;
    const linkGraph = await graphForLinkOwner(change.owner ?? graph.owner);
    const restoredEdge: LinkData = {
      ...bareEdge(change.edge),
      ...(change.beforeProperties ? { properties: change.beforeProperties } : {}),
    };
    const explicitScopes =
      change.fromScope !== undefined || change.toScope !== undefined
        ? [{ fromScope: change.fromScope, toScope: change.toScope }]
        : undefined;
    await linkGraph.linkBatch([restoredEdge], false, true, explicitScopes);
  }
}
