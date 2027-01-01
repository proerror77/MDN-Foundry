import { z } from 'zod';
import { Conflict, InvalidInput, LimitExceededError, NotFound, PermissionDenied } from '../core/identity.js';
import { processLogTarget, type ProcessLogTarget } from '../ontology/process-definition.js';
import { ontologyName } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './published-ontology.js';
import { Objects } from './objects.js';
import { processLogTables } from './process-logs.js';

const activityName = z.string().min(1).max(240);

export const ocpmLinkPathSchema = z.strictObject({
  fromType: ontologyName,
  link: ontologyName,
  toType: ontologyName,
  forward: z.boolean().default(true),
});
export type OcpmLinkPath = z.output<typeof ocpmLinkPathSchema>;

export const ocpmReferenceGatewaySchema = z.strictObject({
  activity: activityName,
  direction: z.enum(['split', 'join']),
  kind: z.enum(['AND', 'XOR']),
  branches: z.array(activityName).min(2).max(100),
});

export const ocpmReferenceModelSchema = z.strictObject({
  activities: z.array(activityName).min(1).max(500).optional(),
  startActivities: z.array(activityName).min(1).max(100).optional(),
  endActivities: z.array(activityName).min(1).max(100).optional(),
  transitions: z.array(z.strictObject({ from: activityName, to: activityName })).max(2000),
  gateways: z.array(ocpmReferenceGatewaySchema).max(200).optional(),
});
export type OcpmReferenceModel = z.output<typeof ocpmReferenceModelSchema>;

export const ocpmMineSchema = z.strictObject({
  objectTypes: z.array(ontologyName).min(1).max(16),
  linkPaths: z.array(ocpmLinkPathSchema).max(32).default([]),
  from: z.iso.datetime({ offset: true }),
  to: z.iso.datetime({ offset: true }),
  eventLimit: z.number().int().min(1).max(100_000).default(20_000),
  durationClock: z.enum(['recordedAt', 'observedAt']).default('recordedAt'),
  minSupport: z.number().int().min(1).max(10_000).default(1),
  parallelThreshold: z.number().min(0).max(1).default(0.1),
  caseLimit: z.number().int().min(1).max(200).default(50),
  reference: ocpmReferenceModelSchema.optional(),
});
export type OcpmMineInput = z.input<typeof ocpmMineSchema>;

export interface OcpmEvent {
  objectType: string;
  objectId: string;
  eventId: string;
  activity: string;
  fromState: string | null;
  toState: string;
  timestampMs: number;
  recordedAt: string;
  observedAt: string | null;
  sequence: number;
  action: string | null;
  source: string | null;
}

export interface OcpmDwellPercentiles {
  count: number;
  minMs: number;
  meanMs: number;
  p50Ms: number;
  p90Ms: number;
  p99Ms: number;
  maxMs: number;
  totalMs: number;
}

export interface OcpmTransition {
  from: string;
  to: string;
  fromObjectType: string;
  toObjectType: string;
  crossObject: boolean;
  count: number;
  cases: number;
  dwell: OcpmDwellPercentiles;
  relation: 'causal' | 'parallel' | 'self_loop' | 'short_loop';
}

export interface OcpmGateway {
  activity: string;
  objectType: string;
  direction: 'split' | 'join';
  kind: 'AND' | 'XOR';
  branches: string[];
  supportCases: number;
  coOccurrenceRate: number;
  confidence: number;
  parallelPairs: [string, string][];
  exclusivePairs: [string, string][];
}

export interface OcpmLoop {
  kind: 'self' | 'short_2';
  activities: string[];
  count: number;
  cases: number;
}

export interface OcpmBottleneck {
  from: string;
  to: string;
  fromObjectType: string;
  toObjectType: string;
  attributedObjectType: string;
  crossObject: boolean;
  count: number;
  cases: number;
  p50Ms: number;
  p90Ms: number;
  p99Ms: number;
  meanMs: number;
  totalMs: number;
  shareOfTotalDwell: number;
}

export interface OcpmObjectInteraction {
  fromObjectType: string;
  toObjectType: string;
  link: string;
  linkedPairs: number;
  handoffCount: number;
  cases: number;
  dwell: OcpmDwellPercentiles;
}

export interface OcpmConformanceReport {
  fitness: number;
  precision: number;
  totalCases: number;
  conformingCases: number;
  deviatingCases: number;
  tokens: {
    produced: number;
    consumed: number;
    missing: number;
    remaining: number;
  };
  unexpectedTransitions: { from: string; to: string; count: number }[];
  missingByActivity: Record<string, number>;
  deviatingCaseIds: string[];
}

export interface OcpmCorrelatedCaseSummary {
  caseId: string;
  objects: Record<string, string[]>;
  eventCount: number;
  activities: string[];
  startedAt: string;
  endedAt: string;
  durationMs: number;
}

export interface OcpmMineResult {
  ontology: string;
  release: string;
  window: { from: string; to: string };
  objectTypes: string[];
  processTypes: Record<string, string>;
  totalEvents: number;
  totalCases: number;
  activities: {
    name: string;
    objectType: string;
    state: string;
    count: number;
    cases: number;
  }[];
  startActivities: Record<string, number>;
  endActivities: Record<string, number>;
  transitions: OcpmTransition[];
  gateways: OcpmGateway[];
  loops: OcpmLoop[];
  interactions: OcpmObjectInteraction[];
  bottlenecks: OcpmBottleneck[];
  conformance: OcpmConformanceReport | null;
  cases: OcpmCorrelatedCaseSummary[];
}

const MAX_WINDOW_MS = 366 * 86_400_000;

interface RawLogRow {
  caseId: string;
  id: string;
  from: string | null;
  to: string | null;
  recordedAt: string;
  timestamp: string | null;
  sequence: number;
  action: string | null;
  source: string | null;
}

function edgeKey(a: string, b: string): string {
  return JSON.stringify([a, b]);
}

function nodeKey(type: string, id: string): string {
  return `${type}\0${id}`;
}

export function computePercentiles(samples: readonly number[]): OcpmDwellPercentiles {
  if (samples.length === 0) {
    return { count: 0, minMs: 0, meanMs: 0, p50Ms: 0, p90Ms: 0, p99Ms: 0, maxMs: 0, totalMs: 0 };
  }
  const sorted = [...samples].sort((a, b) => a - b);
  const totalMs = sorted.reduce((acc, v) => acc + v, 0);
  const at = (p: number): number => {
    if (sorted.length === 1) return sorted[0]!;
    const idx = p * (sorted.length - 1);
    const lo = Math.floor(idx);
    const hi = Math.ceil(idx);
    const frac = idx - lo;
    return Math.round(sorted[lo]! + (sorted[hi]! - sorted[lo]!) * frac);
  };
  return {
    count: sorted.length,
    minMs: Math.round(sorted[0]!),
    meanMs: Math.round(totalMs / sorted.length),
    p50Ms: at(0.5),
    p90Ms: at(0.9),
    p99Ms: at(0.99),
    maxMs: Math.round(sorted[sorted.length - 1]!),
    totalMs: Math.round(totalMs),
  };
}

class UnionFind {
  private readonly parent = new Map<string, string>();
  private readonly rank = new Map<string, number>();

  add(x: string): void {
    if (!this.parent.has(x)) {
      this.parent.set(x, x);
      this.rank.set(x, 0);
    }
  }

  find(x: string): string {
    this.add(x);
    let root = x;
    while (this.parent.get(root) !== root) {
      root = this.parent.get(root)!;
    }
    let cur = x;
    while (cur !== root) {
      const next = this.parent.get(cur)!;
      this.parent.set(cur, root);
      cur = next;
    }
    return root;
  }

  union(a: string, b: string): void {
    const ra = this.find(a);
    const rb = this.find(b);
    if (ra === rb) return;
    const rankA = this.rank.get(ra) ?? 0;
    const rankB = this.rank.get(rb) ?? 0;
    if (rankA < rankB) {
      this.parent.set(ra, rb);
    } else if (rankA > rankB) {
      this.parent.set(rb, ra);
    } else {
      this.parent.set(rb, ra);
      this.rank.set(ra, rankA + 1);
    }
  }
}

function resolveProcessTarget(model: PublishedOntology, name: string): ProcessLogTarget {
  const direct = processLogTarget(model, name);
  if (direct) return direct;
  const matches: ProcessLogTarget[] = [];
  for (const def of model.objects.values()) {
    const target = processLogTarget(model, def.apiName);
    if (target && target.objectType === name) {
      matches.push(target);
    }
  }
  if (matches.length === 1) return matches[0]!;
  if (matches.length > 1) {
    throw new InvalidInput(
      `ObjectType "${name}" has multiple ProcessLog types (${matches.map(m => m.type).join(', ')}); pass the concrete ProcessLog type name`,
    );
  }
  throw new Conflict(`ObjectType "${name}" does not have a published ProcessLog type`);
}

/**
 * Pure OCPM token-replay conformance checker computing van der Aalst fitness
 * (`0.5*(1 - m/c) + 0.5*(1 - r/p)`) and escaping-edges behavioral precision.
 */
export function evaluateTokenReplayConformance(
  cases: readonly { caseId: string; events: readonly { activity: string }[] }[],
  reference: OcpmReferenceModel,
): OcpmConformanceReport {
  const outgoing = new Map<string, Set<string>>();
  const incoming = new Map<string, Set<string>>();
  const allActivities = new Set<string>(reference.activities ?? []);

  for (const t of reference.transitions) {
    allActivities.add(t.from);
    allActivities.add(t.to);
    if (!outgoing.has(t.from)) outgoing.set(t.from, new Set());
    outgoing.get(t.from)!.add(t.to);
    if (!incoming.has(t.to)) incoming.set(t.to, new Set());
    incoming.get(t.to)!.add(t.from);
  }

  const startActivities = new Set<string>(
    reference.startActivities ?? [...allActivities].filter(a => !(incoming.get(a)?.size)),
  );
  const endActivities = new Set<string>(
    reference.endActivities ?? [...allActivities].filter(a => !(outgoing.get(a)?.size)),
  );

  // Gateway lookup: splits & joins declared on activities (default = XOR if multiple branches).
  const splitKinds = new Map<string, { kind: 'AND' | 'XOR'; branches: Set<string> }>();
  const joinKinds = new Map<string, { kind: 'AND' | 'XOR'; branches: Set<string> }>();
  for (const gw of reference.gateways ?? []) {
    if (gw.direction === 'split') {
      splitKinds.set(gw.activity, { kind: gw.kind, branches: new Set(gw.branches) });
    } else {
      joinKinds.set(gw.activity, { kind: gw.kind, branches: new Set(gw.branches) });
    }
  }

  // Construct place topology:
  // - START place feeds startActivities
  // - For each activity A with outgoing targets B1..Bk:
  //   - If A has an AND split over B1..Bk: separate place `p(A->Bi)` for each branch Bi
  //   - Otherwise (XOR / single): shared choice place `xor_out(A)` consumed by whichever Bi fires
  // - For each activity B with incoming sources A1..Am:
  //   - If B has an AND join over A1..Am: B requires a token from EVERY source place feeding B
  //   - Otherwise (XOR / single): B consumes ONE token from ANY marked source place feeding B
  const producedPlacesOf = (activity: string): string[] => {
    const targets = [...(outgoing.get(activity) ?? [])].sort();
    if (targets.length === 0) return endActivities.has(activity) ? ['__END__'] : [`sink:${activity}`];
    const split = splitKinds.get(activity);
    if (split && split.kind === 'AND') {
      return targets.map(t => `and:${activity}->${t}`);
    }
    return [`xor:${activity}`];
  };

  const candidateInputPlacesOf = (activity: string): { mode: 'AND' | 'XOR'; places: string[] } => {
    const places: string[] = [];
    if (startActivities.has(activity)) {
      places.push('__START__');
    }
    const sources = [...(incoming.get(activity) ?? [])].sort();
    for (const src of sources) {
      const srcSplit = splitKinds.get(src);
      if (srcSplit && srcSplit.kind === 'AND') {
        places.push(`and:${src}->${activity}`);
      } else {
        places.push(`xor:${src}`);
      }
    }
    const join = joinKinds.get(activity);
    if (join && join.kind === 'AND' && sources.length >= 2) {
      const requiredPlaces = sources.map(src => {
        const srcSplit = splitKinds.get(src);
        return srcSplit && srcSplit.kind === 'AND' ? `and:${src}->${activity}` : `xor:${src}`;
      });
      return { mode: 'AND', places: requiredPlaces };
    }
    return { mode: 'XOR', places };
  };

  const enabledActivitiesFor = (marking: Map<string, number>): Set<string> => {
    const enabled = new Set<string>();
    for (const act of allActivities) {
      const req = candidateInputPlacesOf(act);
      if (req.places.length === 0) continue;
      if (req.mode === 'AND') {
        if (req.places.every(p => (marking.get(p) ?? 0) > 0)) enabled.add(act);
      } else {
        if (req.places.some(p => (marking.get(p) ?? 0) > 0)) enabled.add(act);
      }
    }
    return enabled;
  };

  let totalProduced = 0;
  let totalConsumed = 0;
  let totalMissing = 0;
  let totalRemaining = 0;
  let conformingCases = 0;
  const deviatingCaseIds: string[] = [];
  const unexpectedCounts = new Map<string, { from: string; to: string; count: number }>();
  const missingByActivity: Record<string, number> = {};

  // Precision tracking (ETC escaping edges per visited marking state).
  const stateObserved = new Map<string, Set<string>>();
  const stateEnabled = new Map<string, Set<string>>();

  const markingSignature = (marking: Map<string, number>): string => {
    const active = [...marking.entries()]
      .filter(([, n]) => n > 0)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([p, n]) => `${p}:${n}`);
    return active.join('|');
  };

  for (const c of cases) {
    if (c.events.length === 0) continue;
    const marking = new Map<string, number>([['__START__', 1]]);
    totalProduced += 1;
    let caseMissing = 0;
    let prevAct: string | null = null;

    for (const ev of c.events) {
      const act = ev.activity;
      const sig = markingSignature(marking);
      const enabled = enabledActivitiesFor(marking);
      if (!stateEnabled.has(sig)) stateEnabled.set(sig, enabled);
      if (!stateObserved.has(sig)) stateObserved.set(sig, new Set());
      if (enabled.has(act)) stateObserved.get(sig)!.add(act);

      if (prevAct !== null) {
        const expectedNext = outgoing.get(prevAct);
        const isParallelAllowed = enabled.has(act);
        if (!expectedNext?.has(act) && !isParallelAllowed) {
          const k = edgeKey(prevAct, act);
          const cur = unexpectedCounts.get(k);
          if (cur) cur.count += 1;
          else unexpectedCounts.set(k, { from: prevAct, to: act, count: 1 });
        }
      }

      const req = candidateInputPlacesOf(act);
      if (!allActivities.has(act) || req.places.length === 0) {
        // Activity completely unknown to reference model: missing + consumed 1, no valid output tokens.
        totalMissing += 1;
        totalConsumed += 1;
        caseMissing += 1;
        missingByActivity[act] = (missingByActivity[act] ?? 0) + 1;
        prevAct = act;
        continue;
      }

      if (req.mode === 'AND') {
        for (const place of req.places) {
          const have = marking.get(place) ?? 0;
          if (have > 0) {
            marking.set(place, have - 1);
            totalConsumed += 1;
          } else {
            totalMissing += 1;
            totalConsumed += 1;
            caseMissing += 1;
            missingByActivity[act] = (missingByActivity[act] ?? 0) + 1;
          }
        }
      } else {
        const availablePlace = req.places.find(p => (marking.get(p) ?? 0) > 0);
        if (availablePlace) {
          marking.set(availablePlace, marking.get(availablePlace)! - 1);
          totalConsumed += 1;
        } else {
          totalMissing += 1;
          totalConsumed += 1;
          caseMissing += 1;
          missingByActivity[act] = (missingByActivity[act] ?? 0) + 1;
        }
      }

      const outPlaces = producedPlacesOf(act);
      for (const place of outPlaces) {
        marking.set(place, (marking.get(place) ?? 0) + 1);
        totalProduced += 1;
      }
      prevAct = act;
    }

    // Consume final end token — require the terminal activity to be an allowed end activity.
    const lastAct = c.events[c.events.length - 1]!.activity;
    let endPlace: string | undefined;
    if (endActivities.has(lastAct)) {
      if ((marking.get('__END__') ?? 0) > 0) {
        endPlace = '__END__';
      } else {
        endPlace = producedPlacesOf(lastAct).find(p => (marking.get(p) ?? 0) > 0);
      }
    }
    if (endPlace) {
      marking.set(endPlace, marking.get(endPlace)! - 1);
      totalConsumed += 1;
    } else {
      totalMissing += 1;
      totalConsumed += 1;
      caseMissing += 1;
    }

    let caseRemaining = 0;
    for (const count of marking.values()) {
      if (count > 0) caseRemaining += count;
    }
    totalRemaining += caseRemaining;
    if (caseMissing === 0 && caseRemaining === 0) {
      conformingCases += 1;
    } else if (deviatingCaseIds.length < 100) {
      deviatingCaseIds.push(c.caseId);
    }
  }

  const fitnessRaw = totalConsumed > 0 && totalProduced > 0
    ? 0.5 * (1 - totalMissing / totalConsumed) + 0.5 * (1 - totalRemaining / totalProduced)
    : 1;
  const fitness = Math.max(0, Math.min(1, Number(fitnessRaw.toFixed(6))));

  let totalEnabledCount = 0;
  let totalObservedCount = 0;
  for (const [sig, enabled] of stateEnabled.entries()) {
    if (enabled.size === 0) continue;
    const observed = stateObserved.get(sig) ?? new Set<string>();
    totalEnabledCount += enabled.size;
    totalObservedCount += observed.size;
  }
  const precisionRaw = totalEnabledCount > 0 ? totalObservedCount / totalEnabledCount : 1;
  const precision = Math.max(0, Math.min(1, Number(precisionRaw.toFixed(6))));

  const nonEmptyCases = cases.filter(c => c.events.length > 0).length;
  return {
    fitness,
    precision,
    totalCases: nonEmptyCases,
    conformingCases,
    deviatingCases: Math.max(0, nonEmptyCases - conformingCases),
    tokens: {
      produced: totalProduced,
      consumed: totalConsumed,
      missing: totalMissing,
      remaining: totalRemaining,
    },
    unexpectedTransitions: [...unexpectedCounts.values()].sort((a, b) => b.count - a.count || a.from.localeCompare(b.from)),
    missingByActivity,
    deviatingCaseIds,
  };
}

/**
 * Pure OCPM miner over correlated multi-object event cases (usable both from PG `mineOcpm` and unit tests).
 */
export function discoverOcpmFromCases(params: {
  ontology: string;
  release: string;
  from: string;
  to: string;
  objectTypes: string[];
  processTypes: Record<string, string>;
  cases: {
    caseId: string;
    objects: Record<string, string[]>;
    events: OcpmEvent[];
  }[];
  linkEdgesByCase?: Map<string, { fromType: string; toType: string; link: string; pairKey: string }[]>;
  minSupport: number;
  parallelThreshold: number;
  caseLimit: number;
  reference?: OcpmReferenceModel;
}): OcpmMineResult {
  const {
    ontology,
    release,
    from,
    to,
    objectTypes,
    processTypes,
    cases,
    linkEdgesByCase,
    minSupport,
    parallelThreshold,
    caseLimit,
    reference,
  } = params;

  const activityMeta = new Map<string, { objectType: string; state: string; count: number; cases: Set<string> }>();
  const startActivities: Record<string, number> = {};
  const endActivities: Record<string, number> = {};

  // Directly-follows & loop stats
  const dfMap = new Map<string, {
    from: string;
    to: string;
    fromObjectType: string;
    toObjectType: string;
    count: number;
    cases: Set<string>;
    dwellSamples: number[];
  }>();
  const selfLoops = new Map<string, { count: number; cases: Set<string> }>();
  const shortLoops = new Map<string, { a: string; b: string; count: number; cases: Set<string> }>();

  // Per-case sets for gateway co-occurrence analysis
  const caseActivitySets = new Map<string, Set<string>>();
  // Object interaction handoffs
  const interactionMap = new Map<string, {
    fromObjectType: string;
    toObjectType: string;
    link: string;
    linkedPairs: Set<string>;
    handoffCount: number;
    cases: Set<string>;
    dwellSamples: number[];
  }>();

  let totalEvents = 0;

  for (const c of cases) {
    if (c.events.length === 0) continue;
    totalEvents += c.events.length;
    const actSet = new Set<string>();
    caseActivitySets.set(c.caseId, actSet);

    const firstAct = c.events[0]!.activity;
    const lastAct = c.events[c.events.length - 1]!.activity;
    startActivities[firstAct] = (startActivities[firstAct] ?? 0) + 1;
    endActivities[lastAct] = (endActivities[lastAct] ?? 0) + 1;

    for (let i = 0; i < c.events.length; i++) {
      const ev = c.events[i]!;
      actSet.add(ev.activity);
      let meta = activityMeta.get(ev.activity);
      if (!meta) {
        meta = { objectType: ev.objectType, state: ev.toState, count: 0, cases: new Set() };
        activityMeta.set(ev.activity, meta);
      }
      meta.count += 1;
      meta.cases.add(c.caseId);

      if (i > 0) {
        const prev = c.events[i - 1]!;
        const dwellMs = Math.max(0, ev.timestampMs - prev.timestampMs);
        const k = edgeKey(prev.activity, ev.activity);
        let entry = dfMap.get(k);
        if (!entry) {
          entry = {
            from: prev.activity,
            to: ev.activity,
            fromObjectType: prev.objectType,
            toObjectType: ev.objectType,
            count: 0,
            cases: new Set(),
            dwellSamples: [],
          };
          dfMap.set(k, entry);
        }
        entry.count += 1;
        entry.cases.add(c.caseId);
        entry.dwellSamples.push(dwellMs);

        if (prev.activity === ev.activity) {
          let sl = selfLoops.get(ev.activity);
          if (!sl) {
            sl = { count: 0, cases: new Set() };
            selfLoops.set(ev.activity, sl);
          }
          sl.count += 1;
          sl.cases.add(c.caseId);
        }

        if (i >= 2) {
          const prev2 = c.events[i - 2]!;
          if (prev2.activity === ev.activity && prev.activity !== ev.activity) {
            const [la, lb] = prev2.activity < prev.activity
              ? [prev2.activity, prev.activity]
              : [prev.activity, prev2.activity];
            const lk = edgeKey(la, lb);
            let l2 = shortLoops.get(lk);
            if (!l2) {
              l2 = { a: la, b: lb, count: 0, cases: new Set() };
              shortLoops.set(lk, l2);
            }
            l2.count += 1;
            l2.cases.add(c.caseId);
          }
        }

        if (prev.objectType !== ev.objectType) {
          const caseLinks = linkEdgesByCase?.get(c.caseId) ?? [];
          const matchingLink = caseLinks.find(
            l => (l.fromType === prev.objectType && l.toType === ev.objectType)
              || (l.fromType === ev.objectType && l.toType === prev.objectType),
          );
          const linkName = matchingLink?.link ?? 'correlated';
          const ik = `${prev.objectType}->${ev.objectType}:${linkName}`;
          let inter = interactionMap.get(ik);
          if (!inter) {
            inter = {
              fromObjectType: prev.objectType,
              toObjectType: ev.objectType,
              link: linkName,
              linkedPairs: new Set(),
              handoffCount: 0,
              cases: new Set(),
              dwellSamples: [],
            };
            interactionMap.set(ik, inter);
          }
          inter.handoffCount += 1;
          inter.cases.add(c.caseId);
          inter.dwellSamples.push(dwellMs);
          if (matchingLink) inter.linkedPairs.add(matchingLink.pairKey);
        }
      }
    }

    for (const l of linkEdgesByCase?.get(c.caseId) ?? []) {
      const ik = `${l.fromType}->${l.toType}:${l.link}`;
      const existing = interactionMap.get(ik);
      if (existing) {
        existing.linkedPairs.add(l.pairKey);
      }
    }
  }

  // Alpha+ Footprint Analysis: distinguish parallel (a || b) from short loops (a -> b -> a) and causal (a -> b)
  const isParallel = (a: string, b: string): boolean => {
    if (a === b) return false;
    const ab = dfMap.get(edgeKey(a, b));
    const ba = dfMap.get(edgeKey(b, a));
    if (!ab || !ba) return false;
    if (ab.count < minSupport || ba.count < minSupport) return false;
    const [la, lb] = a < b ? [a, b] : [b, a];
    const sl = shortLoops.get(edgeKey(la, lb));
    const minDir = Math.min(ab.count, ba.count);
    const maxDir = Math.max(ab.count, ba.count);
    // If nearly all reversals are explicit a->b->a short loops, classify as short loop, NOT concurrency!
    if (sl && sl.count >= minDir) return false;
    return minDir / maxDir >= parallelThreshold;
  };

  const isShortLoopPair = (a: string, b: string): boolean => {
    if (a === b) return false;
    const [la, lb] = a < b ? [a, b] : [b, a];
    const sl = shortLoops.get(edgeKey(la, lb));
    return Boolean(sl && sl.count >= minSupport);
  };

  const transitions: OcpmTransition[] = [];
  for (const entry of dfMap.values()) {
    if (entry.cases.size < minSupport && entry.count < minSupport) continue;
    const relation: OcpmTransition['relation'] = entry.from === entry.to
      ? 'self_loop'
      : isParallel(entry.from, entry.to)
        ? 'parallel'
        : isShortLoopPair(entry.from, entry.to)
          ? 'short_loop'
          : 'causal';
    transitions.push({
      from: entry.from,
      to: entry.to,
      fromObjectType: entry.fromObjectType,
      toObjectType: entry.toObjectType,
      crossObject: entry.fromObjectType !== entry.toObjectType,
      count: entry.count,
      cases: entry.cases.size,
      dwell: computePercentiles(entry.dwellSamples),
      relation,
    });
  }
  transitions.sort((a, b) => b.count - a.count || a.from.localeCompare(b.from) || a.to.localeCompare(b.to));

  // Build outgoing & incoming causal adjacency (excluding self-loops & bidirectional parallel sibling edges)
  const outBranches = new Map<string, Set<string>>();
  const inBranches = new Map<string, Set<string>>();
  for (const tr of transitions) {
    if (tr.from === tr.to || tr.relation === 'parallel') continue;
    if (!outBranches.has(tr.from)) outBranches.set(tr.from, new Set());
    outBranches.get(tr.from)!.add(tr.to);
    if (!inBranches.has(tr.to)) inBranches.set(tr.to, new Set());
    inBranches.get(tr.to)!.add(tr.from);
  }

  // Gateway Discovery (AND vs XOR splits & joins)
  const gateways: OcpmGateway[] = [];
  const classifyGateway = (
    activity: string,
    direction: 'split' | 'join',
    branchList: string[],
  ): OcpmGateway | null => {
    const branches = [...branchList].sort();
    if (branches.length < 2) return null;
    const hostMeta = activityMeta.get(activity);
    if (!hostMeta) return null;

    // Cases where `activity` and at least one branch occurred
    const relevantCases: string[] = [];
    for (const caseId of hostMeta.cases) {
      const set = caseActivitySets.get(caseId);
      if (set && branches.some(b => set.has(b))) {
        relevantCases.push(caseId);
      }
    }
    if (relevantCases.length < minSupport) return null;

    const parallelPairs: [string, string][] = [];
    const exclusivePairs: [string, string][] = [];
    let multiBranchCases = 0;
    for (const caseId of relevantCases) {
      const set = caseActivitySets.get(caseId)!;
      const presentCount = branches.reduce((acc, b) => acc + (set.has(b) ? 1 : 0), 0);
      if (presentCount >= 2) multiBranchCases += 1;
    }
    const coOccurrenceRate = relevantCases.length > 0 ? multiBranchCases / relevantCases.length : 0;

    for (let i = 0; i < branches.length; i++) {
      for (let j = i + 1; j < branches.length; j++) {
        const bi = branches[i]!;
        const bj = branches[j]!;
        let both = 0;
        let either = 0;
        for (const caseId of relevantCases) {
          const set = caseActivitySets.get(caseId)!;
          const hasI = set.has(bi);
          const hasJ = set.has(bj);
          if (hasI || hasJ) either += 1;
          if (hasI && hasJ) both += 1;
        }
        const pairCo = either > 0 ? both / either : 0;
        if (isParallel(bi, bj) || pairCo >= 0.5) {
          parallelPairs.push([bi, bj]);
        } else if (pairCo <= 0.15) {
          exclusivePairs.push([bi, bj]);
        }
      }
    }

    const totalPairs = (branches.length * (branches.length - 1)) / 2;
    const isAnd = parallelPairs.length > 0 && (coOccurrenceRate >= 0.5 || parallelPairs.length >= exclusivePairs.length);
    const kind: 'AND' | 'XOR' = isAnd ? 'AND' : 'XOR';
    const confidence = totalPairs > 0
      ? Number(((isAnd ? Math.max(coOccurrenceRate, parallelPairs.length / totalPairs) : Math.max(1 - coOccurrenceRate, exclusivePairs.length / totalPairs))).toFixed(4))
      : 1;

    return {
      activity,
      objectType: hostMeta.objectType,
      direction,
      kind,
      branches,
      supportCases: relevantCases.length,
      coOccurrenceRate: Number(coOccurrenceRate.toFixed(4)),
      confidence: Math.min(1, Math.max(0, confidence)),
      parallelPairs,
      exclusivePairs,
    };
  };

  for (const [act, targets] of outBranches.entries()) {
    const gw = classifyGateway(act, 'split', [...targets]);
    if (gw) gateways.push(gw);
  }
  for (const [act, sources] of inBranches.entries()) {
    const gw = classifyGateway(act, 'join', [...sources]);
    if (gw) gateways.push(gw);
  }
  gateways.sort((a, b) => a.activity.localeCompare(b.activity) || a.direction.localeCompare(b.direction));

  // Loops
  const loops: OcpmLoop[] = [];
  for (const [act, info] of selfLoops.entries()) {
    if (info.count >= minSupport) {
      loops.push({ kind: 'self', activities: [act], count: info.count, cases: info.cases.size });
    }
  }
  for (const info of shortLoops.values()) {
    if (info.count >= minSupport && !isParallel(info.a, info.b)) {
      loops.push({ kind: 'short_2', activities: [info.a, info.b], count: info.count, cases: info.cases.size });
    }
  }
  loops.sort((a, b) => b.count - a.count || a.activities.join(',').localeCompare(b.activities.join(',')));

  // Bottleneck attribution ranked by p90Ms & totalMs
  const totalDwellAcrossAll = transitions.reduce((acc, tr) => acc + tr.dwell.totalMs, 0);
  const bottlenecks: OcpmBottleneck[] = transitions
    .filter(tr => tr.dwell.count > 0 && tr.dwell.totalMs > 0)
    .map(tr => ({
      from: tr.from,
      to: tr.to,
      fromObjectType: tr.fromObjectType,
      toObjectType: tr.toObjectType,
      attributedObjectType: tr.fromObjectType,
      crossObject: tr.crossObject,
      count: tr.count,
      cases: tr.cases,
      p50Ms: tr.dwell.p50Ms,
      p90Ms: tr.dwell.p90Ms,
      p99Ms: tr.dwell.p99Ms,
      meanMs: tr.dwell.meanMs,
      totalMs: tr.dwell.totalMs,
      shareOfTotalDwell: totalDwellAcrossAll > 0 ? Number((tr.dwell.totalMs / totalDwellAcrossAll).toFixed(4)) : 0,
    }))
    .sort((a, b) => b.p90Ms - a.p90Ms || b.totalMs - a.totalMs || a.from.localeCompare(b.from))
    .slice(0, 50);

  const interactions: OcpmObjectInteraction[] = [...interactionMap.values()]
    .map(inter => ({
      fromObjectType: inter.fromObjectType,
      toObjectType: inter.toObjectType,
      link: inter.link,
      linkedPairs: inter.linkedPairs.size,
      handoffCount: inter.handoffCount,
      cases: inter.cases.size,
      dwell: computePercentiles(inter.dwellSamples),
    }))
    .sort((a, b) => b.handoffCount - a.handoffCount || a.fromObjectType.localeCompare(b.fromObjectType));

  const conformance = reference ? evaluateTokenReplayConformance(cases, reference) : null;

  const caseSummaries: OcpmCorrelatedCaseSummary[] = cases
    .filter(c => c.events.length > 0)
    .slice(0, caseLimit)
    .map(c => {
      const first = c.events[0]!;
      const last = c.events[c.events.length - 1]!;
      return {
        caseId: c.caseId,
        objects: c.objects,
        eventCount: c.events.length,
        activities: c.events.map(e => e.activity),
        startedAt: first.recordedAt,
        endedAt: last.recordedAt,
        durationMs: Math.max(0, last.timestampMs - first.timestampMs),
      };
    });

  const activities = [...activityMeta.entries()]
    .map(([name, info]) => ({
      name,
      objectType: info.objectType,
      state: info.state,
      count: info.count,
      cases: info.cases.size,
    }))
    .sort((a, b) => b.count - a.count || a.name.localeCompare(b.name));

  return {
    ontology,
    release,
    window: { from, to },
    objectTypes,
    processTypes,
    totalEvents,
    totalCases: cases.filter(c => c.events.length > 0).length,
    activities,
    startActivities,
    endActivities,
    transitions,
    gateways,
    loops,
    interactions,
    bottlenecks,
    conformance,
    cases: caseSummaries,
  };
}

/**
 * Multi-object Object-Centric Process Mining (OCPM) over PostgreSQL ProcessLogs and linked ObjectTypes.
 * Enforces strict `access.actorOwner` RLS, full CBAC / row / cell policies, and bounded `eventLimit`.
 */
export async function mineOcpm(
  db: Database,
  access: Access,
  model: PublishedOntology,
  raw: unknown,
): Promise<OcpmMineResult> {
  if (model.scenario) {
    throw new Conflict('OCPM mining operates on committed process history and is unavailable inside a Scenario');
  }
  const input = ocpmMineSchema.parse(raw);
  const fromMs = Date.parse(input.from);
  const toMs = Date.parse(input.to);
  if (!Number.isFinite(fromMs) || !Number.isFinite(toMs) || toMs <= fromMs || toMs - fromMs > MAX_WINDOW_MS) {
    throw new Conflict('Select a positive OCPM analysis window of at most 366 days');
  }

  // Resolve and deduplicate ProcessLog targets
  const targetsByObjectType = new Map<string, ProcessLogTarget>();
  for (const name of input.objectTypes) {
    const target = resolveProcessTarget(model, name);
    if (targetsByObjectType.has(target.objectType)) {
      throw new InvalidInput(`Duplicate ObjectType "${target.objectType}" in OCPM request`);
    }
    targetsByObjectType.set(target.objectType, target);
  }
  const resolvedObjectTypes = [...targetsByObjectType.keys()];
  const processTypes: Record<string, string> = {};
  for (const [objType, target] of targetsByObjectType.entries()) {
    processTypes[objType] = target.type;
  }

  // Validate linkPaths against the published Ontology
  const resolvedLinks: {
    fromType: string;
    toType: string;
    linkTypeName: string;
    navigationName: string;
    forward: boolean;
  }[] = [];
  for (const lp of input.linkPaths) {
    if (!targetsByObjectType.has(lp.fromType) || !targetsByObjectType.has(lp.toType)) {
      throw new InvalidInput(`Link path "${lp.fromType} -> ${lp.toType}" must reference included OCPM objectTypes`);
    }
    const directLink = model.links.get(lp.link);
    if (directLink) {
      const forwardMatches = lp.forward && directLink.from.type === lp.fromType && directLink.to.type === lp.toType;
      const reverseMatches = !lp.forward && directLink.to.type === lp.fromType && directLink.from.type === lp.toType;
      if (!forwardMatches && !reverseMatches) {
        throw new InvalidInput(`LinkType "${lp.link}" endpoints do not match (${lp.fromType} -> ${lp.toType}, forward=${lp.forward})`);
      }
      resolvedLinks.push({
        fromType: lp.fromType,
        toType: lp.toType,
        linkTypeName: directLink.apiName,
        navigationName: lp.forward ? directLink.from.name : directLink.to.name,
        forward: lp.forward,
      });
    } else {
      const nav = model.navigation(lp.fromType, lp.link);
      if (nav.target !== lp.toType) {
        throw new InvalidInput(`Link navigation "${lp.fromType}.${lp.link}" targets "${nav.target}", expected "${lp.toType}"`);
      }
      resolvedLinks.push({
        fromType: lp.fromType,
        toType: lp.toType,
        linkTypeName: nav.link,
        navigationName: lp.link,
        forward: nav.forward,
      });
    }
  }

  const rlsOpts = {
    memberAccess: Boolean(access.principal.memberAccess),
    ontology: model.document.id,
  };
  return db.withOwner(access.actorOwner, async () => {
    const report = await db.transaction(async client => {
      await db.query('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY', [], client);
      await db.setOwner(client, access.actorOwner, rlsOpts);
      await access.refresh(client);

    const head = await db.query(
      `SELECT 1 FROM ${db.schema}.ontology WHERE id=$1 AND release=$2`,
      [model.document.id, model.release],
      client,
    );
    if (!head.rowCount) {
      throw new Conflict('The process publication changed. Refresh and retry.');
    }

    if (model.document.classification) {
      access.requireDataClassification(model.document.classification);
    }

    // Authorize all ObjectTypes, ProcessLog types, properties, classifications, and LinkTypes up front
    for (const [objType, target] of targetsByObjectType.entries()) {
      access.read(model, target.type);
      access.read(model, objType);
      const logDef = model.object(target.type);
      const objDef = model.object(objType);
      if (logDef.classification) access.requireDataClassification(logDef.classification);
      if (objDef.classification) access.requireDataClassification(objDef.classification);
      if (!access.property(model, objType, target.property)) {
        throw new PermissionDenied(`Process state property "${objType}.${target.property}" is not readable`);
      }
      const propClass = objDef.properties[target.property]?.classification;
      if (propClass) access.requireDataClassification(propClass);
    }
    for (const rl of resolvedLinks) {
      access.definition(model, 'link', rl.linkTypeName);
      const linkClass = model.links.get(rl.linkTypeName)?.classification;
      if (linkClass) access.requireDataClassification(linkClass);
    }

    // Read events across all ProcessLog types enforcing a global `eventLimit`
    const eventsByNode = new Map<string, OcpmEvent[]>();
    let totalLoaded = 0;

    for (const [objType, target] of targetsByObjectType.entries()) {
      const remaining = input.eventLimit - totalLoaded;
      const values: unknown[] = [input.from, input.to, null];
      const base = { prefix: '', objects: `${db.schema}.objects`, links: `${db.schema}.links` };
      const view = processLogTables(db, model, access.principal.owner, values, base, [target.type], {
        before: '$2',
        ids: '$3',
      });
      const rowSql = access.rowSql(model, target.type, values, 'o.properties');
      const cell = (field: string) => access.cellSql(model, target.type, field, values, 'o.properties');
      const required = ['id', 'processId', 'oldState', 'newState', 'sequence', 'recordedAt'].map(cell).join(' AND ');
      const optional = (field: string) => `CASE WHEN ${cell(field)} THEN o.properties->>'${field}' END AS "${field}"`;
      const result = await db.query<RawLogRow>(
        `${view.prefix.trimEnd()}, window_events AS (
            SELECT * FROM process_log_rows WHERE recorded_at >= $1::timestamptz
          ), checked AS MATERIALIZED (
            SELECT o.*, (${rowSql} AND ${required}) AS readable,
              ${optional('timestamp')}, ${optional('action')}, ${optional('source')}
            FROM window_events o
          ), complete AS (
            SELECT process_id FROM checked GROUP BY process_id HAVING bool_and(COALESCE(readable, false))
          )
          SELECT o.process_id AS "caseId", o.id, o.properties->>'oldState' AS "from",
            o.properties->>'newState' AS "to", o.properties->>'recordedAt' AS "recordedAt",
            o.timestamp, o.sequence, o.action, o.source
          FROM checked o JOIN complete USING (process_id)
          ORDER BY o.process_id, o.sequence
          LIMIT ${remaining + 1}`,
        values,
        client,
      );
      if (totalLoaded + result.rows.length > input.eventLimit) {
        throw new LimitExceededError(
          'OCPM analysis exceeds the event limit. Narrow the date range or reduce objectTypes.',
          { details: { limit: input.eventLimit } },
        );
      }
      totalLoaded += result.rows.length;

      // Enforce parent ObjectType row policy, dynamic classificationProperty, and state property cell policy
      const candidateIds = [...new Set(result.rows.map(r => r.caseId))];
      const objDef = model.object(objType);
      const cellVis = access.cellVisibility(model, objType, target.property);
      const requiresParentSnapshotCheck =
        access.hasObjectPolicy(model, objType)
        || Boolean(objDef.classificationProperty)
        || !cellVis.visible
        || Boolean(cellVis.policy);
      const allowedParentIds = new Set<string>();
      const foundParentIds = new Set<string>();
      if (candidateIds.length > 0) {
        const snapshots = await db.query<{ id: string; properties: Record<string, unknown> }>(
          `SELECT id, properties FROM ${db.schema}.objects
           WHERE owner=$1 AND projection=$2 AND type=$3 AND id=ANY($4::text[])`,
          [access.principal.owner, model.projection, objType, candidateIds],
          client,
        );
        for (const { id, properties } of snapshots.rows) {
          foundParentIds.add(id);
          if (!access.rowAllowed(model, objType, properties)) continue;
          if (!access.cell(model, objType, target.property, properties)) continue;
          access.readRow(model, objType, properties, true);
          allowedParentIds.add(id);
        }
      }

      for (const row of result.rows) {
        if (!row.to) continue;
        if (foundParentIds.has(row.caseId)) {
          if (!allowedParentIds.has(row.caseId)) continue;
        } else if (requiresParentSnapshotCheck) {
          continue;
        }
        const clockStr = input.durationClock === 'observedAt' ? (row.timestamp ?? row.recordedAt) : row.recordedAt;
        const ts = Date.parse(clockStr);
        if (!Number.isFinite(ts)) continue;
        const key = nodeKey(objType, row.caseId);
        let list = eventsByNode.get(key);
        if (!list) {
          list = [];
          eventsByNode.set(key, list);
        }
        list.push({
          objectType: objType,
          objectId: row.caseId,
          eventId: row.id,
          activity: `${objType}:${row.to}`,
          fromState: row.from,
          toState: row.to,
          timestampMs: ts,
          recordedAt: row.recordedAt,
          observedAt: row.timestamp,
          sequence: Number(row.sequence),
          action: row.action,
          source: row.source,
        });
      }
    }

    // Correlate objects via authorized Links along `resolvedLinks` using Union-Find
    const uf = new UnionFind();
    const idsByType = new Map<string, Set<string>>();
    for (const key of eventsByNode.keys()) {
      uf.add(key);
      const sep = key.indexOf('\0');
      const t = key.slice(0, sep);
      const id = key.slice(sep + 1);
      if (!idsByType.has(t)) idsByType.set(t, new Set());
      idsByType.get(t)!.add(id);
    }

    const graph = new Objects(db, model, access, client);
    const observedLinkRecords: {
      fromKey: string;
      toKey: string;
      fromType: string;
      toType: string;
      link: string;
      pairKey: string;
    }[] = [];

    for (const rl of resolvedLinks) {
      const sourceIds = [...(idsByType.get(rl.fromType) ?? [])];
      if (sourceIds.length === 0) continue;
      for (const srcId of sourceIds) {
        let targets;
        try {
          targets = await graph.follow({ type: rl.fromType, id: srcId }, rl.navigationName);
        } catch (err) {
          if (err instanceof NotFound) continue;
          throw err;
        }
        const srcNode = nodeKey(rl.fromType, srcId);
        for (const targetObj of targets) {
          if (targetObj.ref.type !== rl.toType) continue;
          const tgtNode = nodeKey(rl.toType, targetObj.ref.id);
          if (!eventsByNode.has(tgtNode)) continue;
          uf.union(srcNode, tgtNode);
          observedLinkRecords.push({
            fromKey: srcNode,
            toKey: tgtNode,
            fromType: rl.fromType,
            toType: rl.toType,
            link: rl.linkTypeName,
            pairKey: `${srcNode}=>${tgtNode}:${rl.linkTypeName}`,
          });
        }
      }
    }

    // Group events and links by correlated connected component (= OCPM case)
    const componentNodes = new Map<string, string[]>();
    for (const key of eventsByNode.keys()) {
      const root = uf.find(key);
      if (!componentNodes.has(root)) componentNodes.set(root, []);
      componentNodes.get(root)!.push(key);
    }

    const linkEdgesByCase = new Map<string, { fromType: string; toType: string; link: string; pairKey: string }[]>();
    const correlatedCases: {
      caseId: string;
      objects: Record<string, string[]>;
      events: OcpmEvent[];
    }[] = [];

    const rootToCaseId = new Map<string, string>();
    const sortedRoots = [...componentNodes.keys()].sort();
    for (const root of sortedRoots) {
      const nodes = componentNodes.get(root)!.sort();
      const objects: Record<string, string[]> = {};
      const events: OcpmEvent[] = [];
      for (const n of nodes) {
        const sep = n.indexOf('\0');
        const t = n.slice(0, sep);
        const id = n.slice(sep + 1);
        if (!objects[t]) objects[t] = [];
        objects[t]!.push(id);
        events.push(...(eventsByNode.get(n) ?? []));
      }
      for (const arr of Object.values(objects)) arr.sort();
      events.sort((a, b) =>
        a.timestampMs - b.timestampMs
        || a.sequence - b.sequence
        || a.objectType.localeCompare(b.objectType)
        || a.objectId.localeCompare(b.objectId),
      );
      const primaryType = resolvedObjectTypes.find(t => objects[t]?.length) ?? Object.keys(objects).sort()[0]!;
      const caseId = `${primaryType}:${objects[primaryType]![0]!}`;
      rootToCaseId.set(root, caseId);
      correlatedCases.push({ caseId, objects, events });
    }

    for (const rec of observedLinkRecords) {
      const caseId = rootToCaseId.get(uf.find(rec.fromKey));
      if (!caseId) continue;
      if (!linkEdgesByCase.has(caseId)) linkEdgesByCase.set(caseId, []);
      linkEdgesByCase.get(caseId)!.push({
        fromType: rec.fromType,
        toType: rec.toType,
        link: rec.link,
        pairKey: rec.pairKey,
      });
    }

      return discoverOcpmFromCases({
        ontology: model.document.id,
        release: model.release,
        from: input.from,
        to: input.to,
        objectTypes: resolvedObjectTypes,
        processTypes,
        cases: correlatedCases,
        linkEdgesByCase,
        minSupport: input.minSupport,
        parallelThreshold: input.parallelThreshold,
        caseLimit: input.caseLimit,
        reference: input.reference,
      });
    });
    if (!(await access.canReturn(access.dataRequirements()))) {
      throw new PermissionDenied('OCPM process permissions changed');
    }
    return report;
  }, rlsOpts);
}
