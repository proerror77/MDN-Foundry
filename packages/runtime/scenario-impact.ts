import { z } from 'zod';
import { canonical, Conflict, digest, NotFound } from '../core/identity.js';
import { processLogTarget } from '../ontology/process-definition.js';
import type { DerivedExpression, ObjectData, ObjectRef } from '../ontology/schema.js';
import { Access, PermissionDenied } from './access.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './metadata.js';
import { Objects } from './objects.js';
import { SHARED_PUBLIC_SCOPE, isSharedScopeOwner, parseOrgScopeOwner } from './organizations.js';
import { lockEdits } from './scenario-store.js';
import type { Scenarios } from './scenarios.js';

export const analyzeScenarioImpactSchema = z.strictObject({
  scenarioId: z.uuid(),
  revision: z.number().int().positive().optional(),
  maxAffectedObjects: z.number().int().min(1).max(500).default(200),
  includeUnchangedDerived: z.boolean().default(false),
});

export type AnalyzeScenarioImpactInput = z.output<typeof analyzeScenarioImpactSchema>;

export interface ScenarioDerivedPropertyDiff {
  property: string;
  before: unknown;
  after: unknown;
  delta: number | null;
  percentChange: number | null;
}

export interface ScenarioObjectDerivedImpact {
  ref: ObjectRef;
  title: string | null;
  directlyEdited: boolean;
  properties: ScenarioDerivedPropertyDiff[];
}

export interface ScenarioMachineryTransition {
  ref: ObjectRef;
  processLogType: string;
  stateProperty: string;
  beforeState: string | null;
  afterState: string | null;
  terminalAfter: boolean;
}

export interface ScenarioImpactSummary {
  affectedObjectCount: number;
  rippleObjectCount: number;
  derivedPropertyChangeCount: number;
  machineryTransitionCount: number;
  truncated: boolean;
  derivedImpacts: ScenarioObjectDerivedImpact[];
  machineryTransitions: ScenarioMachineryTransition[];
}

interface ConcreteLinkHop {
  sourceType: string;
  linkType: string;
  forward: boolean;
  targetType: string;
}

interface ReverseDerivedPath {
  ownerType: string;
  hops: ConcreteLinkHop[];
}

function collectLinkedPaths(expr: DerivedExpression, out: { link: string; as?: string }[][]): void {
  if (expr.op === 'linked') {
    out.push(expr.path);
  } else if (expr.op === 'coalesce') {
    collectLinkedPaths(expr.value, out);
    collectLinkedPaths(expr.fallback, out);
  } else if (expr.op === 'case') {
    for (const branch of expr.branches) {
      collectLinkedPaths(branch.when, out);
      collectLinkedPaths(branch.then, out);
    }
    collectLinkedPaths(expr.else, out);
  } else if ('left' in expr) {
    collectLinkedPaths(expr.left, out);
    collectLinkedPaths(expr.right, out);
  }
}

function buildReverseDerivedPaths(model: PublishedOntology): {
  typesWithDerived: Set<string>;
  derivedPropsByType: Map<string, string[]>;
  reversePaths: ReverseDerivedPath[];
} {
  const typesWithDerived = new Set<string>();
  const derivedPropsByType = new Map<string, string[]>();
  const reversePaths: ReverseDerivedPath[] = [];
  const seenPathKeys = new Set<string>();

  for (const [typeName, objDef] of model.objects.entries()) {
    const derivedProps = Object.entries(objDef.properties)
      .filter(([, prop]) => prop.derived !== undefined)
      .map(([name]) => name)
      .sort();
    if (!derivedProps.length) continue;
    typesWithDerived.add(typeName);
    derivedPropsByType.set(typeName, derivedProps);

    for (const propName of derivedProps) {
      const expr = objDef.properties[propName]!.derived!;
      const rawPaths: { link: string; as?: string }[][] = [];
      collectLinkedPaths(expr, rawPaths);
      for (const path of rawPaths) {
        const hops: ConcreteLinkHop[] = [];
        let curType = typeName;
        let valid = true;
        for (const step of path) {
          try {
            const nav = model.navigation(curType, step.link, step.as);
            hops.push({
              sourceType: curType,
              linkType: nav.link,
              forward: nav.forward,
              targetType: nav.target,
            });
            curType = nav.target;
          } catch {
            valid = false;
            break;
          }
        }
        if (!valid || !hops.length) continue;
        const dedupKey = JSON.stringify([typeName, hops]);
        if (seenPathKeys.has(dedupKey)) continue;
        seenPathKeys.add(dedupKey);
        reversePaths.push({ ownerType: typeName, hops });
      }
    }
  }

  return { typesWithDerived, derivedPropsByType, reversePaths };
}

function scenarioReadScopes(access: Access, scenarioOwner: string): readonly string[] {
  if (parseOrgScopeOwner(scenarioOwner)) {
    return [scenarioOwner, SHARED_PUBLIC_SCOPE].filter(scope => access.canReadScope(scope));
  }
  if (scenarioOwner === SHARED_PUBLIC_SCOPE) {
    return access.canReadScope(SHARED_PUBLIC_SCOPE) ? [SHARED_PUBLIC_SCOPE] : [];
  }
  if (scenarioOwner !== access.actorOwner) {
    return access.readableScopes.filter(isSharedScopeOwner);
  }
  return access.readableScopes;
}

async function walkReverseHopIds(
  db: Database,
  model: PublishedOntology,
  scenarioOwner: string,
  scenarioId: string,
  readScopes: readonly string[],
  hop: ConcreteLinkHop,
  targetIds: readonly string[],
  limit: number,
  client: Sql,
): Promise<string[]> {
  if (!targetIds.length || !readScopes.length) return [];
  const s = db.schema;
  // In `links` / `scenario_links`:
  // - If `hop.forward === true`: sourceType is `(from_type, from_id)` and targetType is `(to_type, to_id)`.
  // - If `hop.forward === false`: sourceType is `(to_type, to_id)` and targetType is `(from_type, from_id)`.
  const srcTypeCol = hop.forward ? 'from_type' : 'to_type';
  const srcIdCol = hop.forward ? 'from_id' : 'to_id';
  const tgtTypeCol = hop.forward ? 'to_type' : 'from_type';
  const tgtIdCol = hop.forward ? 'to_id' : 'from_id';

  const { rows } = await db.query<{ id: string }>(
    `SELECT DISTINCT src_id AS id FROM (
       SELECT l.${srcIdCol} AS src_id
         FROM ${s}.links l
        WHERE l.projection = $1
          AND l.owner = ANY($2::text[])
          AND l.type = $3
          AND l.${srcTypeCol} = $4
          AND l.${tgtTypeCol} = $5
          AND l.${tgtIdCol} = ANY($6::text[])
       UNION
       SELECT sl.${srcIdCol} AS src_id
         FROM ${s}.scenario_links sl
        WHERE sl.owner = $7
          AND sl.scenario_id = $8
          AND NOT sl.removed
          AND sl.type = $3
          AND sl.${srcTypeCol} = $4
          AND sl.${tgtTypeCol} = $5
          AND sl.${tgtIdCol} = ANY($6::text[])
     ) edges
     ORDER BY src_id ASC
     LIMIT $9`,
    [
      model.projection,
      readScopes,
      hop.linkType,
      hop.sourceType,
      hop.targetType,
      targetIds,
      scenarioOwner,
      scenarioId,
      limit,
    ],
    client,
  );
  return rows.map(r => r.id);
}

function computeNumericDelta(before: unknown, after: unknown): { delta: number | null; percentChange: number | null } {
  if (typeof before !== 'number' || !Number.isFinite(before) || typeof after !== 'number' || !Number.isFinite(after)) {
    return { delta: null, percentChange: null };
  }
  const raw = after - before;
  const delta = Number.isInteger(before) && Number.isInteger(after) ? raw : Number(raw.toPrecision(12));
  const percentChange = before !== 0 ? Number(((raw / Math.abs(before)) * 100).toFixed(4)) : null;
  return { delta, percentChange };
}

export async function computeScenarioImpactInTx(
  db: Database,
  access: Access,
  model: PublishedOntology,
  view: PublishedOntology,
  diff: Awaited<ReturnType<Scenarios['inspect']>>,
  options: { maxAffectedObjects?: number; includeUnchangedDerived?: boolean },
  client: Sql,
): Promise<ScenarioImpactSummary> {
  const maxAffected = options.maxAffectedObjects ?? 200;
  const includeUnchanged = options.includeUnchangedDerived ?? false;

  // Resolve scenario owner for scenario_links lookup
  const scenarioRow = (
    await db.query<{ owner: string }>(
      `SELECT owner FROM ${db.schema}.scenarios WHERE id = $1 LIMIT 1`,
      [diff.id],
      client,
    )
  ).rows[0];
  const scenarioOwner = scenarioRow?.owner ?? access.principal.owner;
  const readScopes = scenarioReadScopes(access, scenarioOwner);

  const { typesWithDerived, derivedPropsByType, reversePaths } = buildReverseDerivedPaths(model);

  const directlyEditedKeys = new Set<string>();
  const mutatedIdsByType = new Map<string, Set<string>>();
  for (const obj of diff.objects) {
    directlyEditedKeys.add(canonical(obj.ref));
    let set = mutatedIdsByType.get(obj.ref.type);
    if (!set) {
      set = new Set();
      mutatedIdsByType.set(obj.ref.type, set);
    }
    set.add(obj.ref.id);
  }

  const changedLinksByType = new Map<string, typeof diff.links>();
  for (const lnk of diff.links) {
    const list = changedLinksByType.get(lnk.type) ?? [];
    list.push(lnk);
    changedLinksByType.set(lnk.type, list);
  }

  const candidateRefs = new Map<string, ObjectRef>();
  let truncated = false;
  const addCandidate = (ref: ObjectRef) => {
    if (!typesWithDerived.has(ref.type)) return;
    const key = canonical(ref);
    if (candidateRefs.has(key)) return;
    if (candidateRefs.size >= maxAffected) {
      truncated = true;
      return;
    }
    candidateRefs.set(key, ref);
  };

  // 1. Directly edited objects whose type defines derived properties
  for (const obj of diff.objects) {
    addCandidate(obj.ref);
  }

  // 2. Upstream objects whose derived properties depend via `linked` paths on mutated objects or mutated links
  //    (iterated to a fixed point up to max derived dependency depth 16 so derived-on-derived chains A -> B -> C propagate).
  for (let pass = 0; pass < 16 && !truncated; pass++) {
    let newlySeeded = false;
    for (const revPath of reversePaths) {
      if (truncated) break;
      const hopCount = revPath.hops.length;
      // Track discovered IDs at each hop boundary 0..hopCount (0 = ownerType, hopCount = final targetType)
      const frontierByLevel = new Map<number, Set<string>>();
      const ensureLevel = (lvl: number) => {
        let s = frontierByLevel.get(lvl);
        if (!s) {
          s = new Set();
          frontierByLevel.set(lvl, s);
        }
        return s;
      };

      for (let i = 0; i < hopCount; i++) {
        const hop = revPath.hops[i]!;
        const mutatedTargets = mutatedIdsByType.get(hop.targetType);
        if (mutatedTargets?.size) {
          const lvlSet = ensureLevel(i + 1);
          for (const id of mutatedTargets) lvlSet.add(id);
        }
        if (pass === 0) {
          const changedEdges = changedLinksByType.get(hop.linkType);
          if (changedEdges?.length) {
            const srcLvl = ensureLevel(i);
            for (const edge of changedEdges) {
              const srcEndpoint = hop.forward ? edge.from : edge.to;
              if (srcEndpoint.type === hop.sourceType) {
                srcLvl.add(srcEndpoint.id);
              }
            }
          }
        }
      }

      for (let lvl = hopCount; lvl >= 1; lvl--) {
        const currentIds = frontierByLevel.get(lvl);
        if (!currentIds?.size) continue;
        const hop = revPath.hops[lvl - 1]!;
        const parentIds = await walkReverseHopIds(
          db,
          model,
          scenarioOwner,
          diff.id,
          readScopes,
          hop,
          [...currentIds],
          maxAffected + 1,
          client,
        );
        if (parentIds.length > maxAffected) truncated = true;
        const parentSet = ensureLevel(lvl - 1);
        for (const pid of parentIds.slice(0, maxAffected)) {
          parentSet.add(pid);
        }
      }

      const rootIds = frontierByLevel.get(0);
      if (rootIds?.size) {
        let ownerMutated = mutatedIdsByType.get(revPath.ownerType);
        for (const id of [...rootIds].sort()) {
          addCandidate({ type: revPath.ownerType, id });
          if (!truncated && typesWithDerived.has(revPath.ownerType)) {
            if (!ownerMutated) {
              ownerMutated = new Set();
              mutatedIdsByType.set(revPath.ownerType, ownerMutated);
            }
            if (!ownerMutated.has(id)) {
              ownerMutated.add(id);
              newlySeeded = true;
            }
          }
        }
      }
    }
    if (!newlySeeded) break;
  }

  // 3. Evaluate live baseline vs scenario view for each candidate object under caller RLS/CBAC
  const liveGraph = new Objects(db, model, access, client).withAllowedScopes(readScopes);
  const scenarioGraph = new Objects(db, view, access, client);

  const safeRead = async (graph: Objects, ref: ObjectRef): Promise<ObjectData | null> => {
    try {
      return await graph.read(ref);
    } catch (error) {
      if (error instanceof NotFound || error instanceof PermissionDenied) return null;
      throw error;
    }
  };

  const sortedCandidates = [...candidateRefs.values()].sort((a, b) =>
    a.type === b.type ? (a.id < b.id ? -1 : a.id > b.id ? 1 : 0) : (a.type < b.type ? -1 : 1),
  );

  const derivedImpacts: ScenarioObjectDerivedImpact[] = [];
  let rippleObjectCount = 0;
  let derivedPropertyChangeCount = 0;

  for (const ref of sortedCandidates) {
    const derivedProps = derivedPropsByType.get(ref.type);
    if (!derivedProps?.length) continue;
    const liveObj = await safeRead(liveGraph, ref);
    const scenObj = await safeRead(scenarioGraph, ref);
    if (!liveObj && !scenObj) continue;

    const propDiffs: ScenarioDerivedPropertyDiff[] = [];
    for (const prop of derivedProps) {
      const before = liveObj ? (liveObj.properties[prop] ?? null) : null;
      const after = scenObj ? (scenObj.properties[prop] ?? null) : null;
      const changed = digest({ v: before }) !== digest({ v: after });
      if (!changed && !includeUnchanged) continue;
      if (changed) derivedPropertyChangeCount += 1;
      const { delta, percentChange } = computeNumericDelta(before, after);
      propDiffs.push({ property: prop, before, after, delta, percentChange });
    }

    if (propDiffs.length > 0) {
      const objDef = model.object(ref.type);
      const rawTitle = (scenObj ?? liveObj)?.properties[objDef.titleProperty];
      const title = typeof rawTitle === 'string' ? rawTitle : rawTitle != null ? String(rawTitle) : null;
      const directlyEdited = directlyEditedKeys.has(canonical(ref));
      if (!directlyEdited) rippleObjectCount += 1;
      derivedImpacts.push({
        ref,
        title,
        directlyEdited,
        properties: propDiffs,
      });
    }
  }

  // 4. Compute Machinery process state transitions on directly mutated business objects
  const machineryByBusinessType = new Map<
    string,
    { processLogType: string; stateProperty: string; terminalStates: Set<string> }[]
  >();
  for (const [logTypeName, logDef] of model.objects.entries()) {
    if (!logDef.machinery) continue;
    const target = processLogTarget(model, logTypeName);
    if (!target) continue;
    const terminalStates = new Set(
      logDef.machinery.states.filter(s => s.terminal).map(s => s.name),
    );
    const list = machineryByBusinessType.get(target.objectType) ?? [];
    list.push({ processLogType: logTypeName, stateProperty: target.property, terminalStates });
    machineryByBusinessType.set(target.objectType, list);
  }

  const machineryTransitions: ScenarioMachineryTransition[] = [];
  for (const objDiff of diff.objects) {
    const tracked = machineryByBusinessType.get(objDiff.ref.type);
    if (!tracked?.length) continue;
    for (const proc of tracked) {
      const rawBefore = objDiff.before?.[proc.stateProperty];
      const rawAfter = objDiff.after?.[proc.stateProperty];
      const beforeState = typeof rawBefore === 'string' ? rawBefore : null;
      const afterState = typeof rawAfter === 'string' ? rawAfter : null;
      if (beforeState === afterState) continue;
      machineryTransitions.push({
        ref: objDiff.ref,
        processLogType: proc.processLogType,
        stateProperty: proc.stateProperty,
        beforeState,
        afterState,
        terminalAfter: afterState !== null && proc.terminalStates.has(afterState),
      });
    }
  }

  return {
    affectedObjectCount: derivedImpacts.length,
    rippleObjectCount,
    derivedPropertyChangeCount,
    machineryTransitionCount: machineryTransitions.length,
    truncated,
    derivedImpacts,
    machineryTransitions,
  };
}

export async function analyzeScenarioImpact(
  db: Database,
  access: Access,
  model: PublishedOntology,
  scenarios: Scenarios,
  rawInput: unknown,
  existingClient?: Sql,
) {
  if (model.scenario) throw new Conflict('Select the current Ontology publication');
  const input = analyzeScenarioImpactSchema.parse(rawInput);

  const run = async (client: Sql) => {
    access.require(model.document.id, 'view_definition', model.document.id);
    await lockEdits(db, model, access.principal.owner, client);
    await access.refresh(client);
    const at = (await db.query<{ at: Date }>('SELECT clock_timestamp() AS at', [], client)).rows[0]!.at;
    const view = await scenarios.view(access, model, input.scenarioId, client);
    access.recordScenarioRead(view, input.scenarioId, model.release);
    const diff = await scenarios.inspect(access, model, input.scenarioId, client);
    if (input.revision !== undefined && diff.revision !== input.revision) {
      throw new Conflict('Scenario revision changed; reload the selection');
    }
    const summary = await computeScenarioImpactInTx(
      db,
      access,
      model,
      view,
      diff,
      {
        maxAffectedObjects: input.maxAffectedObjects,
        includeUnchangedDerived: input.includeUnchangedDerived,
      },
      client,
    );
    await access.refresh(client);
    return {
      release: model.release,
      scenarioId: diff.id,
      scenarioName: diff.name,
      revision: diff.revision,
      evaluatedAt: at.toISOString(),
      changes: {
        objectsCreated: diff.objects.filter(item => !item.before).length,
        objectsEdited: diff.objects.filter(item => item.before && item.after).length,
        objectsDeleted: diff.objects.filter(item => !item.after).length,
        linksAdded: diff.links.filter(item => !item.removed).length,
        linksRemoved: diff.links.filter(item => item.removed).length,
        conflicts: diff.conflicts,
      },
      ...summary,
    };
  };

  return existingClient
    ? run(existingClient)
    : db.withOwner(access.actorOwner, () => db.transaction(run));
}
