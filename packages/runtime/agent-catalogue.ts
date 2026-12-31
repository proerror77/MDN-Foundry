import { z } from 'zod';
import { PermissionDenied } from '../core/identity.js';
type AgentProfile = NonNullable<OntologyDocument['agentProfiles']>[number];
import { isSandboxResource } from '../ontology/sandbox.js';
import type { Ontology } from '../ontology/model.js';
import { resourceGroups } from '../ontology/resource-mapping.js';
import type { OntologyDocument } from '../ontology/schema.js';
import type { Task } from './tasks.js';
import { Access } from './access.js';

export const ontologyPathInstruction =
  'Before acting, use the supplied Ontology to identify the target, applicable Interface properties and Link path, then select a listed Function or Action. Never guess a missing contract.';

export function checkAgentCapability(model: Ontology, sandbox: boolean, kind: 'action' | 'function', name: string) {
  if (!sandbox && isSandboxResource(model, kind, name)) throw new PermissionDenied('Capability requires a sandbox Agent');
}

type Candidate = { apiName: string; description?: string; displayName?: string };
const wordSegmenter = new Intl.Segmenter('zh', { granularity: 'word' });
const normalize = (text: string) => text.normalize('NFKC').toLowerCase();

const DOMAIN_CONCEPT_CLUSTERS: readonly (readonly string[])[] = [
  ['opportunity', 'opportunities', 'deal', 'deals', 'pipeline', 'crm', 'sales', 'stage', 'prospect', '商机', '线索', '销售', '漏斗', '成单', '客户转化'],
  ['organization', 'organizations', 'company', 'customer', 'client', 'account', 'vendor', 'partner', '客户', '企业', '公司', '组织', '甲方', '机构'],
  ['person', 'people', 'contact', 'stakeholder', 'member', 'relationship', 'identity', '联系人', '人员', '干系人', '关系', '人脉', '身份'],
  ['outreach', 'followup', 'follow', 'thread', 'silence', 'silent', 'reply', 'unanswered', 'touchpoint', '跟进', '外联', '沟通', '沉默', '未回复', '失联', '触达', '回访'],
  ['commitment', 'commitments', 'promise', 'obligation', 'sla', 'overdue', 'fulfill', 'attention', '承诺', '履约', '逾期', '兑现', '延期', '待兑现', '违约'],
  ['task', 'tasks', 'todo', 'workitem', 'backlog', 'stale', '待办', '任务', '工作项', '事项', '积压', '清单'],
  ['event', 'events', 'schedule', 'schedules', 'meeting', 'calendar', 'brief', 'briefing', 'conflict', 'flight', 'arrival', '会议', '日程', '日历', '简报', '会前', '冲突', '航班', '行程'],
  ['decision', 'decisions', 'approval', 'approve', 'review', 'proposal', 'scenario', 'whatif', 'impact', '决策', '审批', '评审', '提案', '推演', '沙盒', '影响'],
  ['deliverable', 'collateral', 'asset', 'material', 'milestone', 'acceptance', 'handover', '交付', '交付物', '物料', '资料', '里程碑', '验收'],
  ['project', 'projects', 'matter', 'matters', 'portfolio', 'initiative', '项目', '课题', '事务', '专项', '组合'],
  ['subscription', 'subscriptions', 'billing', 'payment', 'renewal', 'cancel', 'fee', 'budget', '订阅', '账单', '续费', '扣款', '支付', '会员', '费用', '取消订阅'],
  ['evidence', 'citation', 'lineage', 'provenance', 'retract', 'audit', '证据', '溯源', '血缘', '审计', '引用'],
  ['growth', 'hypothesis', 'seo', 'geo', 'dispatch', 'distribution', 'webpage', 'recrawl', '增长', '假设', '分发', '投放', '收录', '网页'],
  ['media', 'watch', 'movie', 'book', 'show', 'episode', '影视', '书影音', '追剧', '阅读', '观看', '片单'],
  ['risk', 'alert', 'hygiene', 'health', 'compliance', 'anomaly', '风险', '预警', '告警', '合规', '体检', '异常'],
];

const TERM_TO_CONCEPT_IDS = (() => {
  const map = new Map<string, number[]>();
  DOMAIN_CONCEPT_CLUSTERS.forEach((cluster, clusterId) => {
    for (const raw of cluster) {
      const term = normalize(raw);
      const list = map.get(term) ?? [];
      if (!list.includes(clusterId)) list.push(clusterId);
      map.set(term, list);
    }
  });
  return map;
})();

function splitIdentifierTokens(raw: string): string[] {
  const expanded = raw
    .replace(/([a-z0-9])([A-Z])/g, '$1 $2')
    .replace(/([A-Z]+)([A-Z][a-z])/g, '$1 $2')
    .replace(/[_\-./:]+/g, ' ');
  return normalize(expanded)
    .split(/\s+/)
    .filter(token => token.length >= 2);
}

function tokenizeText(raw: string, minLatinLength = 2): string[] {
  const norm = normalize(raw);
  if (!norm) return [];
  const out = new Set<string>();
  for (const token of splitIdentifierTokens(raw)) {
    if (/\p{Script=Han}/u.test(token) || token.length >= minLatinLength) out.add(token);
  }
  for (const { segment, isWordLike } of wordSegmenter.segment(norm)) {
    if (!isWordLike) continue;
    const isHan = /\p{Script=Han}/u.test(segment);
    if (isHan ? segment.length >= 1 : segment.length >= minLatinLength) {
      out.add(segment);
      if (isHan && segment.length > 2) {
        for (let i = 0; i <= segment.length - 2; i++) out.add(segment.slice(i, i + 2));
      }
    }
  }
  return [...out];
}

function extractConceptIds(text: string, tokens: readonly string[]): Set<number> {
  const matched = new Set<number>();
  for (const token of tokens) {
    const direct = TERM_TO_CONCEPT_IDS.get(token);
    if (direct) direct.forEach(id => matched.add(id));
    if (token.length >= 4 && !/\p{Script=Han}/u.test(token)) {
      const stem = token.replace(/(?:ing|ed|es|s|tion|ment)$/u, '');
      if (stem.length >= 3) TERM_TO_CONCEPT_IDS.get(stem)?.forEach(id => matched.add(id));
    }
  }
  const norm = normalize(text);
  for (const [term, ids] of TERM_TO_CONCEPT_IDS) {
    if (term.length >= 2 && /\p{Script=Han}/u.test(term) && norm.includes(term)) {
      ids.forEach(id => matched.add(id));
    }
  }
  return matched;
}

function extractCharNgrams(raw: string): Map<string, number> {
  const norm = normalize(raw).replace(/\s+/g, ' ').trim();
  const counts = new Map<string, number>();
  const add = (gram: string) => counts.set(gram, (counts.get(gram) ?? 0) + 1);
  for (const part of norm.split(/[^a-z0-9\p{Script=Han}]+/u).filter(Boolean)) {
    if (/\p{Script=Han}/u.test(part)) {
      if (part.length === 1) add(part);
      for (let i = 0; i <= part.length - 2; i++) add(part.slice(i, i + 2));
    } else if (part.length >= 3) {
      const padded = `^${part}$`;
      for (let i = 0; i <= padded.length - 3; i++) add(padded.slice(i, i + 3));
    }
  }
  return counts;
}

function sparseCosine(left: ReadonlyMap<string, number>, right: ReadonlyMap<string, number>): number {
  if (!left.size || !right.size) return 0;
  let dot = 0, leftNorm = 0, rightNorm = 0;
  for (const v of left.values()) leftNorm += v * v;
  for (const v of right.values()) rightNorm += v * v;
  const [small, large] = left.size <= right.size ? [left, right] : [right, left];
  for (const [k, v] of small) {
    const other = large.get(k);
    if (other !== undefined) dot += v * other;
  }
  return dot === 0 ? 0 : dot / (Math.sqrt(leftNorm) * Math.sqrt(rightNorm));
}

export function denseCosineSimilarity(left: readonly number[], right: readonly number[]): number {
  const len = Math.min(left.length, right.length);
  if (len === 0) return 0;
  let dot = 0, leftNorm = 0, rightNorm = 0;
  for (let i = 0; i < len; i++) {
    const a = left[i]!, b = right[i]!;
    dot += a * b;
    leftNorm += a * a;
    rightNorm += b * b;
  }
  const denom = Math.sqrt(leftNorm) * Math.sqrt(rightNorm);
  return denom === 0 ? 0 : dot / denom;
}

function extractStructuralText(definition: Record<string, unknown>): string {
  const parts: string[] = [];
  if (definition.properties && typeof definition.properties === 'object') {
    if (Array.isArray(definition.properties)) {
      for (const prop of definition.properties) {
        if (prop && typeof prop === 'object') {
          const p = prop as { apiName?: string; name?: string; displayName?: string; description?: string };
          parts.push(p.apiName ?? p.name ?? '', p.displayName ?? '', p.description ?? '');
        }
      }
    } else {
      for (const [propName, propVal] of Object.entries(definition.properties as Record<string, unknown>)) {
        parts.push(propName);
        if (propVal && typeof propVal === 'object') {
          const p = propVal as { displayName?: string; description?: string };
          parts.push(p.displayName ?? '', p.description ?? '');
        }
      }
    }
  }
  if (definition.interfaces && typeof definition.interfaces === 'object' && !Array.isArray(definition.interfaces)) {
    parts.push(...Object.keys(definition.interfaces as Record<string, unknown>));
  }
  if (definition.objectParameters && typeof definition.objectParameters === 'object') {
    for (const [k, v] of Object.entries(definition.objectParameters as Record<string, unknown>)) {
      parts.push(k, typeof v === 'string' ? v : '');
    }
  }
  if (definition.parameters && typeof definition.parameters === 'object') {
    const params = definition.parameters as { properties?: Record<string, { description?: string }> };
    if (params.properties && typeof params.properties === 'object') {
      for (const [k, v] of Object.entries(params.properties)) {
        parts.push(k, v?.description ?? '');
      }
    }
  }
  if (definition.result && typeof definition.result === 'object') {
    const res = definition.result as { type?: string };
    if (typeof res.type === 'string') parts.push(res.type);
  }
  for (const endKey of ['from', 'to'] as const) {
    const end = definition[endKey];
    if (end && typeof end === 'object') {
      const e = end as { type?: string; name?: string };
      parts.push(e.type ?? '', e.name ?? '');
    }
  }
  if (definition.actions && typeof definition.actions === 'object' && !Array.isArray(definition.actions)) {
    parts.push(...Object.keys(definition.actions as Record<string, unknown>));
  }
  return parts.filter(Boolean).join(' ');
}

export interface HybridDiscoveryOptions {
  /** Precomputed embedding vector for the search query. */
  queryEmbedding?: readonly number[];
  /** Resource apiName (or `${kind}:${apiName}`) -> embedding vector map. */
  resourceEmbeddings?: ReadonlyMap<string, readonly number[]>;
  /** Maximum items to return (defaults to 16). */
  limit?: number;
}

export interface HybridAsyncDiscoveryOptions {
  index?: SchemaSemanticIndex;
  embedQuery?: (query: string) => Promise<readonly number[]> | readonly number[];
  limit?: number;
}

export class SchemaSemanticIndex {
  private constructor(readonly embeddings: ReadonlyMap<string, readonly number[]>) {}

  static async build(
    document: OntologyDocument,
    embed: (texts: readonly string[]) => Promise<readonly (readonly number[])[]> | readonly (readonly number[])[],
  ): Promise<SchemaSemanticIndex> {
    const entries = Object.entries(resourceGroups).flatMap(([kind, field]) =>
      (document[field] ?? []).map(definition => {
        const record = definition as unknown as Record<string, unknown>;
        const text = [
          kind,
          definition.apiName,
          splitIdentifierTokens(definition.apiName).join(' '),
          'displayName' in definition && typeof definition.displayName === 'string' ? definition.displayName : '',
          'description' in definition && typeof definition.description === 'string' ? definition.description : '',
          extractStructuralText(record),
        ].filter(Boolean).join(' — ');
        return { key: `${kind}:${definition.apiName}`, apiName: definition.apiName, text };
      }));
    if (!entries.length) return new SchemaSemanticIndex(new Map());
    const vectors = await embed(entries.map(e => e.text));
    const map = new Map<string, readonly number[]>();
    entries.forEach((entry, idx) => {
      const vec = vectors[idx];
      if (vec?.length) {
        map.set(entry.key, vec);
        if (!map.has(entry.apiName)) map.set(entry.apiName, vec);
      }
    });
    return new SchemaSemanticIndex(map);
  }
}

interface IndexedCandidate<T extends Candidate> {
  item: T;
  kind?: string;
  normName: string;
  nameTokens: Set<string>;
  displayText: string;
  descriptionText: string;
  structuralText: string;
  allTokens: Set<string>;
  concepts: Set<number>;
  ngrams: Map<string, number>;
}

function indexCandidate<T extends Candidate>(item: T, kind?: string): IndexedCandidate<T> {
  const normName = normalize(item.apiName);
  const nameTokenList = splitIdentifierTokens(item.apiName);
  const displayText = normalize(item.displayName ?? '');
  const descriptionText = normalize(item.description ?? '');
  const structuralText = normalize(extractStructuralText(item as unknown as Record<string, unknown>));
  const combined = `${item.apiName} ${nameTokenList.join(' ')} ${item.displayName ?? ''} ${item.description ?? ''} ${structuralText}`;
  const allTokens = new Set(tokenizeText(combined, 2));
  return {
    item,
    kind,
    normName,
    nameTokens: new Set(nameTokenList),
    displayText,
    descriptionText,
    structuralText,
    allTokens,
    concepts: extractConceptIds(combined, [...allTokens]),
    ngrams: extractCharNgrams(`${nameTokenList.join(' ')} ${item.displayName ?? ''} ${item.description ?? ''} ${structuralText}`),
  };
}

function hybridRankCandidates<T extends Candidate>(
  candidates: readonly { item: T; kind?: string }[],
  rawQuery: string,
  options?: HybridDiscoveryOptions,
): { item: T; kind?: string; score: number }[] {
  const message = normalize(rawQuery).trim();
  if (!message || !candidates.length) return [];

  const indexed = candidates.map(({ item, kind }) => indexCandidate(item, kind));
  const queryTokens = tokenizeText(rawQuery, 2);
  const queryConcepts = extractConceptIds(rawQuery, queryTokens);
  const queryNgrams = extractCharNgrams(rawQuery);

  // Compute inverse document frequency over the active Ontology resource pool.
  const totalDocs = indexed.length;
  const docFreq = new Map<string, number>();
  for (const token of queryTokens) {
    let df = 0;
    for (const doc of indexed) {
      if (doc.allTokens.has(token) || doc.normName.includes(token)) df += 1;
    }
    docFreq.set(token, df);
  }
  const idf = (token: string) => {
    const df = docFreq.get(token) ?? 0;
    return Math.log(1 + (totalDocs - df + 0.5) / (df + 0.5));
  };

  const exactMatches = new Set<number>();
  const lexicalScores = new Float64Array(indexed.length);
  const semanticScores = new Float64Array(indexed.length);
  const vectorScores = new Float64Array(indexed.length);
  let hasVectorSignal = false;

  const queryVec = options?.queryEmbedding;
  const embMap = options?.resourceEmbeddings;

  indexed.forEach((doc, idx) => {
    if (doc.normName.length >= 2 && message.includes(doc.normName)) {
      exactMatches.add(idx);
    }

    let lex = 0;
    for (const token of queryTokens) {
      const weight = idf(token);
      if (doc.nameTokens.has(token)) lex += 4.0 * weight;
      else if (token.length >= 3 && doc.normName.includes(token)) lex += 2.6 * weight;
      if (doc.displayText && doc.displayText.includes(token)) lex += 3.0 * weight;
      if (doc.structuralText && doc.structuralText.includes(token)) lex += 1.6 * weight;
      if (doc.descriptionText && doc.descriptionText.includes(token)) lex += 1.2 * weight;
    }
    lexicalScores[idx] = lex;

    let conceptOverlap = 0;
    if (queryConcepts.size && doc.concepts.size) {
      for (const cid of queryConcepts) {
        if (doc.concepts.has(cid)) conceptOverlap += 1;
      }
    }
    const conceptRatio = queryConcepts.size ? conceptOverlap / queryConcepts.size : 0;
    const ngramSim = sparseCosine(queryNgrams, doc.ngrams);
    // Require meaningful subword/concept affinity so unrelated noise queries return empty.
    const sem = conceptOverlap > 0
      ? conceptRatio * 0.75 + ngramSim * 0.25
      : (ngramSim >= 0.22 ? ngramSim * 0.6 : 0);
    semanticScores[idx] = sem;

    if (queryVec?.length && embMap) {
      const docVec = (doc.kind ? embMap.get(`${doc.kind}:${doc.item.apiName}`) : undefined) ?? embMap.get(doc.item.apiName);
      if (docVec?.length) {
        const sim = denseCosineSimilarity(queryVec, docVec);
        if (sim > 0.15) {
          vectorScores[idx] = sim;
          hasVectorSignal = true;
        }
      }
    }
  });

  // Reciprocal Rank Fusion (RRF, k = 60) across active retrieval channels.
  const RRF_K = 60;
  const rrfScores = new Float64Array(indexed.length);
  const addChannelRrf = (scores: Float64Array, weight: number, minThreshold = 0) => {
    const order = [...scores.keys()]
      .filter(i => scores[i]! > minThreshold)
      .sort((a, b) => scores[b]! - scores[a]!);
    order.forEach((docIdx, rankPos) => {
      rrfScores[docIdx] = (rrfScores[docIdx] ?? 0) + weight / (RRF_K + rankPos + 1);
    });
  };

  addChannelRrf(lexicalScores, 1.35, 0);
  addChannelRrf(semanticScores, 1.0, 0.12);
  if (hasVectorSignal) {
    addChannelRrf(vectorScores, 1.25, 0.2);
  }

  return indexed
    .map((doc, idx) => {
      const exactBoost = exactMatches.has(idx) ? 1_000_000 + doc.normName.length : 0;
      const tieBreaker = lexicalScores[idx]! * 1e-4 + semanticScores[idx]! * 1e-4 + vectorScores[idx]! * 1e-4;
      return {
        item: doc.item,
        kind: doc.kind,
        score: exactBoost + (rrfScores[idx]! > 0 ? rrfScores[idx]! + tieBreaker : 0),
      };
    })
    .filter(({ score }) => score > 0)
    .sort((left, right) => right.score - left.score);
}

function namedScope(model: Ontology, names: Iterable<string>, expandInterfaces = true): (kind: string, name: string) => boolean {
  const selected = new Set(names);
  const includeTarget = (target: string) => selected.add(target);
  if (expandInterfaces) for (const name of [...selected]) {
    const iface = model.interfaces.get(name);
    if (!iface) continue;
    for (const object of model.objects.values()) {
      const mapping = object.interfaces[name];
      if (!mapping) continue;
      selected.add(object.apiName);
      for (const action of Object.values(mapping.actions)) selected.add(action.action);
    }
  }
  for (const name of [...selected]) {
    const action = model.actions.get(name), source = model.sources.get(name), link = model.links.get(name);
    if (action) {
      if (action.function) selected.add(action.function);
      for (const effect of action.effects ?? []) {
        if ('webhook' in effect && effect.webhook.function) selected.add(effect.webhook.function);
      }
      Object.values(action.objectParameters).forEach(includeTarget);
      Object.values(action.objectListParameters ?? {}).forEach(includeTarget);
      if (action.result) selected.add(action.result.type);
    }
    if (source) {
      selected.add(source.objectType);
      selected.add(source.function);
    }
    if (link) {
      selected.add(link.from.type);
      selected.add(link.to.type);
    }
  }
  // Add the interfaces of the selected types without expanding back out to unrelated implementers.
  for (const type of model.objects.values())
    if (selected.has(type.apiName)) Object.keys(type.interfaces).forEach(includeTarget);
  for (const link of model.links.values())
    if (selected.has(link.from.type) && selected.has(link.to.type)) selected.add(link.apiName);
  return (_kind, name) => selected.has(name);
}

const profileNames = (profile: AgentProfile) => [
  ...(profile.objects ?? []), ...(profile.interfaces ?? []), ...(profile.actions ?? []),
  ...(profile.functions ?? []), ...(profile.sources ?? []), ...(profile.links ?? []),
];

export function taskCatalogueScope(
  model: Ontology,
  access: Pick<Access, 'canDefine'>,
  input: Task['input'],
  additional: { profiles: readonly string[]; resources: readonly string[] } = { profiles: [], resources: [] },
  legacyProfiles: readonly AgentProfile[] = [],
  hybridOptions?: HybridDiscoveryOptions,
) {
  // Releases 30 and 31 predate profile metadata. Keep their common routes discoverable.
  const profiles = model.resolvedDocument.agentProfiles ??
    (model.document.id === 'Eigos' && ['30', '31'].includes(model.document.version) ? legacyProfiles : []);
  const message = normalize(input.message);
  const matched = profiles.filter(profile =>
    access.canDefine(model, 'agentProfile', profile.apiName) &&
    (profile.terms.some(term => message.includes(normalize(term))) ||
      profile.apiName === 'RideQuote' && Boolean(input.route) ||
      additional.profiles.includes(profile.apiName)));
  if (matched.length) {
    // An explicit empty Action list is a read-only choice. A broader matching term
    // or an Interface implementation cannot grant write tools to that task.
    const readers = matched.filter(profile => profile.actions?.length === 0);
    const selected = readers.length ? readers : matched;
    const actions = selected.every(profile => profile.actions !== undefined)
      ? new Set(selected.flatMap(profile => profile.actions!)) : undefined;
    const include = namedScope(model, [...selected.flatMap(profileNames), ...additional.resources],
      selected.some(profile => !profile.objects?.length));
    return {
      profiles: selected, readOnly: readers.length > 0,
      include: (kind: string, name: string) => kind === 'action' && actions ? actions.has(name) : include(kind, name),
    };
  }
  const pool: { item: Candidate; kind: string }[] = [
    ...[...model.interfaces.values()].map(item => ({ item: item as Candidate, kind: 'interfaceType' })),
    ...[...model.objects.values()].map(item => ({ item: item as Candidate, kind: 'objectType' })),
    ...[...model.functions.values()].filter(fn => !fn.edits).map(item => ({ item: item as Candidate, kind: 'functionType' })),
    ...[...model.actions.values()].map(item => ({ item: item as Candidate, kind: 'actionType' })),
  ];
  const limit = hybridOptions?.limit ?? 16;
  const ranked = hybridRankCandidates(pool, input.message, hybridOptions);
  const candidates = ranked.slice(0, limit).map(({ item }) => item.apiName);
  return { profiles: matched, readOnly: false, include: namedScope(model, [...candidates, ...additional.resources]) };
}

export const discoveryOptions = z.strictObject({
  query: z.string().trim().min(1).max(200).optional(),
  names: z.array(z.string().trim().min(1).max(160)).min(1).max(16).optional(),
});

export function discoverOntology(
  model: Ontology,
  document: OntologyDocument,
  { query, names }: z.infer<typeof discoveryOptions>,
  hybridOptions?: HybridDiscoveryOptions,
) {
  const resources = Object.entries(resourceGroups).flatMap(([kind, field]) =>
    (document[field] ?? []).map(definition => ({
      kind, apiName: definition.apiName, definition,
    })));
  const publication = { ontology: document.id, version: document.version, definition: model.digest };
  if (names) {
    const selected = new Set(names);
    Access.observeDiscovery(model, document, selected);
    return { ...publication, resources: resources.filter(({ apiName }) => selected.has(apiName)) };
  }
  const limit = hybridOptions?.limit ?? 16;
  const ranked = hybridRankCandidates(
    resources.map(({ kind, definition }) => ({ kind, item: definition as Candidate })),
    query ?? '',
    hybridOptions,
  );
  return {
    ...publication,
    resources: ranked
      .slice(0, limit)
      .map(({ kind, item }) => ({
        kind: kind ?? 'objectType',
        apiName: item.apiName,
        description: 'description' in item ? item.description?.slice(0, 220) : undefined,
      })),
  };
}

export async function discoverOntologyHybrid(
  model: Ontology,
  document: OntologyDocument,
  options: z.infer<typeof discoveryOptions>,
  hybrid?: HybridAsyncDiscoveryOptions,
) {
  if (options.names || !options.query || !hybrid?.index || !hybrid?.embedQuery) {
    return discoverOntology(model, document, options, {
      resourceEmbeddings: hybrid?.index?.embeddings,
      limit: hybrid?.limit,
    });
  }
  const queryEmbedding = await hybrid.embedQuery(options.query);
  return discoverOntology(model, document, options, {
    queryEmbedding,
    resourceEmbeddings: hybrid.index.embeddings,
    limit: hybrid.limit,
  });
}

/** The API names an identity can see, grouped by resource kind, for a client that then searches or names them. */
export function ontologyIndex(model: Ontology, document: OntologyDocument) {
  const catalogue = Object.fromEntries(Object.entries(resourceGroups)
    .map(([kind, field]) => [kind, (document[field] ?? []).map(definition => definition.apiName)] as const)
    .filter(([, names]) => names.length));
  return {
    ontology: document.id, version: document.version, definition: model.digest, catalogue,
    next: 'Pass query to search names and descriptions, or names (up to 16) to read exact contracts.',
  };
}

// access.describe returns an isolated definition snapshot. Both prompt summaries and
// exact discovery must intersect its metadata with the same concrete field grants.
function filterAgentProperties(model: Ontology, access: Access, document: OntologyDocument, limit = Infinity) {
  const visibleByType = new Map<string, Set<string>>();
  const mapped = new Map<string, Set<string>>();
  const truncated = new Set<string>();
  for (const type of document.objectTypes) {
    // Describing a field is not a row read and must not create trial read receipts.
    const fields = access.canRead(model, type.apiName) ? Object.keys(type.properties).filter(key => {
      const cell = access.cellVisibility(model, type.apiName, key);
      return cell.visible && !cell.policy;
    }) : [];
    if (fields.length > limit) truncated.add(type.apiName);
    const visible = new Set(fields.slice(0, limit));
    visibleByType.set(type.apiName, visible);
    type.properties = Object.fromEntries(Object.entries(type.properties).filter(([key]) => visible.has(key)));
    for (const [name, mapping] of Object.entries(type.interfaces)) {
      const names = mapped.get(name) ?? new Set<string>();
      mapping.properties = Object.fromEntries(Object.entries(mapping.properties)
        .filter(([, field]) => visible.has(field)));
      for (const field of Object.keys(mapping.properties)) names.add(field);
      mapped.set(name, names);
    }
    // Exact contracts can also reference restricted fields outside the property map.
    for (const key of ['primaryKey', 'titleProperty', 'classificationProperty'] as const) {
      const field = type[key];
      if (field && !visible.has(field)) Reflect.deleteProperty(type, key);
    }
    if (type.uniqueKeys) type.uniqueKeys = type.uniqueKeys.filter(key =>
      (Array.isArray(key) ? key : key.fields).every(field => visible.has(field)));
    if (visible.size < Object.keys(model.objects.get(type.apiName)!.properties).length) delete type.machinery;
  }
  for (const source of document.dataSources) {
    const visible = visibleByType.get(source.objectType);
    source.properties = Object.fromEntries(Object.entries(source.properties).filter(([name]) => visible?.has(name)));
  }
  for (const iface of document.interfaceTypes) {
    const names = mapped.get(iface.apiName);
    iface.properties = Object.fromEntries(Object.entries(iface.properties).filter(([name]) => names?.has(name)));
    iface.optionalProperties = iface.optionalProperties.filter(name => names?.has(name));
  }
  return truncated;
}

function actionContract(action: OntologyDocument['actionTypes'][number]) {
  const { apiName, description, parameters, objectParameters, objectListParameters, submissionCriteria, result } = action;
  return { apiName, description, parameters, objectParameters, objectListParameters, submissionCriteria, result };
}

export function catalogue(model: Ontology, access: Access, sandbox: boolean,
  include = (_kind: string, _name: string) => true, compact = false) {
  const document = access.describe(model, true, (kind, name) =>
    include(kind, name) && (sandbox || !isSandboxResource(model, kind, name)));
  const truncated = compact ? undefined : filterAgentProperties(model, access, document, 64);
  const objects = document.objectTypes.map(({ apiName, description, interfaces, properties }) =>
    compact ? { apiName, description } : { apiName, description: description.slice(0, 220),
      interfaces, properties: Object.keys(properties), ...(truncated?.has(apiName) ? { moreProperties: true } : {}) });
  const summary = ({ apiName, description }: Candidate) => ({ apiName, description: description?.slice(0, 220) });
  const result = {
    definition: model.digest,
    interfaces: compact ? document.interfaceTypes.map(summary) :
      document.interfaceTypes.map(({ apiName, description, properties, actions, links }) => ({
        ...summary({ apiName, description }), properties: Object.keys(properties), actions, links,
      })),
    links: compact ? document.linkTypes.map(summary) : document.linkTypes.map(({ apiName, description, from, to }) =>
      ({ ...summary({ apiName, description }), from, to })),
    objects,
    functions: compact ? document.functionTypes.filter(fn => !fn.edits).map(summary) :
      document.functionTypes.filter(fn => !fn.edits).map(({ apiName, description, parameters }) => ({ apiName, description, parameters })),
    actions: compact ? document.actionTypes.map(summary) : document.actionTypes.map(actionContract),
    dataSources: compact ? document.dataSources.map(summary) :
      document.dataSources.map(({ apiName, objectType, function: fn }) => ({ apiName, objectType, function: fn })),
  };
  if (!compact) Access.observeDiscovery(model, {
    actionTypes: result.actions, interfaceTypes: result.interfaces, functionTypes: result.functions,
  });
  return result;
}

export function describeAgentResources(model: Ontology, access: Access, sandbox: boolean, names: string[],
  include = (_kind: string, _name: string) => true) {
  const selected = new Set(names), supporting = namedScope(model, names);
  const document = access.describe(model, true, (kind, name) =>
    include(kind, name) && supporting(kind, name) && (sandbox || !isSandboxResource(model, kind, name)));
  filterAgentProperties(model, access, document);
  // Exact contracts expose field schemas, never implementation expressions or hidden sibling fields.
  for (const type of [...document.objectTypes, ...document.interfaceTypes, ...document.linkTypes]) {
    if (!type.properties) continue;
    for (const property of Object.values(type.properties)) {
      delete property.derived;
      const currency = property.format?.currencyProperty;
      if (currency && !Object.hasOwn(type.properties, currency)) delete property.format;
    }
  }
  document.actionTypes = document.actionTypes.map(actionContract);
  Access.observeDiscovery(model, document, selected);
  return Object.values(resourceGroups).flatMap(field => {
    const definitions: Candidate[] = document[field] ?? [];
    return definitions.filter(item => selected.has(item.apiName));
  });
}

/** Only the scenario target, declared dependencies and its immediate navigation are useful to a proposal. */
export function buildCognitivePromptCatalogue(
  model: Ontology, access: Access, sandbox: boolean,
  scope: { actions: readonly string[]; functions: readonly string[]; object: { type: string } },
) {
  const objects = new Set([scope.object.type]);
  const functions = new Set(scope.functions);
  const add = (name: string) => objects.add(name);
  for (const action of scope.actions) {
    const definition = model.actions.get(action);
    if (definition?.function) functions.add(definition.function);
    Object.values(definition?.objectParameters ?? {}).forEach(add);
    Object.values(definition?.objectListParameters ?? {}).forEach(add);
    if (definition?.result) add(definition.result.type);
  }
  for (const fn of functions) {
    const deps = model.functions.get(fn)?.dependencies;
    deps?.objectTypes?.forEach(add);
    deps?.interfaceTypes?.forEach(add);
    for (const name of deps?.linkTypes ?? []) {
      const link = model.links.get(name);
      if (link) { add(link.from.type); add(link.to.type); }
    }
  }
  const links = new Set<string>();
  const neighbors = new Set<string>();
  for (const link of model.links.values()) {
    const { from, to, apiName } = link;
    if (objects.has(from.type) && objects.has(to.type)) links.add(apiName);
    else if (links.size < 16 && (from.type === scope.object.type || to.type === scope.object.type)
      && access.canDefine(model, 'link', apiName) && access.canSeeModelData(link.classification)) {
      const other = from.type === scope.object.type ? to.type : from.type;
      if (access.canRead(model, other)) { neighbors.add(other); links.add(apiName); }
    }
  }
  for (const type of [...objects, ...neighbors])
    Object.keys(model.objects.get(type)?.interfaces ?? {}).forEach(add);
  const scoped = catalogue(model, access, sandbox, (kind, name) => {
    switch (kind) {
      case 'object': return objects.has(name) || neighbors.has(name);
      case 'interface': return objects.has(name);
      case 'link': return links.has(name);
      case 'action': return scope.actions.includes(name);
      case 'function': return functions.has(name);
      default: return false;
    }
  });
  // Backing functions allow the action to be described, but are not independent tools.
  return { ...scoped, functions: scoped.functions.filter(fn => scope.functions.includes(fn.apiName)) };
}
