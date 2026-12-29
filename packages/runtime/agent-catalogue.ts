import { z } from 'zod';
import { PermissionDenied } from '../core/identity.js';
type AgentProfile = NonNullable<OntologyDocument['agentProfiles']>[number];
import { isSandboxResource } from '../ontology/sandbox.js';
import type { Ontology } from '../ontology/model.js';
import { resourceGroups } from '../ontology/resource-mapping.js';
import type { OntologyDocument } from '../ontology/schema.js';
import type { Task } from './tasks.js';
import type { Access } from './access.js';

export const ontologyPathInstruction =
  'Before acting, use the supplied Ontology to identify the target, applicable Interface properties and Link path, then select a listed Function or Action. Never guess a missing contract.';

export function checkAgentCapability(model: Ontology, sandbox: boolean, kind: 'action' | 'function', name: string) {
  if (!sandbox && isSandboxResource(model, kind, name)) throw new PermissionDenied('Capability requires a sandbox Agent');
}

type Candidate = { apiName: string; description?: string; displayName?: string };
const wordSegmenter = new Intl.Segmenter('zh', { granularity: 'word' });
const normalize = (text: string) => text.normalize('NFKC').toLowerCase();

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

export function taskCatalogueScope(model: Ontology, access: Pick<Access, 'canDefine'>, input: Task['input'],
  additional: { profiles: readonly string[]; resources: readonly string[] } = { profiles: [], resources: [] },
  legacyProfiles: readonly AgentProfile[] = []) {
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
  const terms = new Set([...wordSegmenter.segment(message)]
    .filter(({ segment, isWordLike }) => isWordLike && segment.length >= (/\p{Script=Han}/u.test(segment) ? 2 : 3))
    .map(({ segment }) => segment));
  const eligible = [...model.objects.values(), ...model.functions.values(), ...model.actions.values()]
    .filter(item => !('edits' in item && item.edits))
    .map(item => ({ item, rank: rank(item, message, terms) }))
    .sort((left, right) => right.rank - left.rank);
  const candidates = eligible.slice(0, 16).map(({ item }) => item.apiName);
  return { profiles: matched, readOnly: false, include: namedScope(model, [...candidates, ...additional.resources]) };
}

function rank(item: Candidate, message: string, terms: ReadonlySet<string>) {
  const name = normalize(item.apiName);
  if (message.includes(name)) return Number.MAX_SAFE_INTEGER;
  const description = normalize(`${item.displayName ?? ''} ${item.description ?? ''}`);
  let score = 0;
  for (const term of terms) score += name.includes(term) ? 2 : Number(description.includes(term));
  return score;
}

export const discoveryOptions = z.strictObject({
  query: z.string().trim().min(1).max(200).optional(),
  names: z.array(z.string().trim().min(1).max(160)).min(1).max(16).optional(),
});

export function discoverOntology(model: Ontology, document: OntologyDocument,
  { query, names }: z.infer<typeof discoveryOptions>) {
  const resources = Object.entries(resourceGroups).flatMap(([kind, field]) =>
    (document[field] ?? []).map(definition => ({
      kind, apiName: definition.apiName, definition,
    })));
  const publication = { ontology: document.id, version: document.version, definition: model.digest };
  if (names) {
    const selected = new Set(names);
    return { ...publication, resources: resources.filter(({ apiName }) => selected.has(apiName)) };
  }
  const message = normalize(query ?? '');
  const terms = new Set([...wordSegmenter.segment(message)]
    .filter(({ isWordLike }) => isWordLike)
    .map(({ segment }) => segment));
  return {
    ...publication,
    resources: resources.map(({ kind, apiName, definition }) => ({
      kind, apiName,
      description: 'description' in definition ? definition.description?.slice(0, 220) : undefined,
      score: rank(definition, message, terms),
    })).filter(({ score }) => score > 0)
      .sort((left, right) => right.score - left.score)
      .slice(0, 16)
      .map(({ kind, apiName, description }) => ({ kind, apiName, description })),
  };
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
  return {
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
}

export function describeAgentResources(model: Ontology, access: Access, sandbox: boolean, names: string[],
  include = (_kind: string, _name: string) => true) {
  const selected = new Set(names), supporting = namedScope(model, names);
  const document = access.describe(model, true, (kind, name) =>
    include(kind, name) && supporting(kind, name) && (sandbox || !isSandboxResource(model, kind, name)));
  filterAgentProperties(model, access, document);
  return Object.values(resourceGroups).flatMap(field => {
    const definitions: Candidate[] = field === 'actionTypes' ? document.actionTypes.map(actionContract) : document[field] ?? [];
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
