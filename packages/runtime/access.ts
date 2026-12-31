import { isScenarioReviewAction } from '../ontology/scenario-definition.js';
import { accountActionsGroup, accountGroup } from './accounts.js';
import { AsyncLocalStorage } from 'node:async_hooks';
import { z } from 'zod';
import { jcsCanonicalJson, jcsDigest } from '../core/canonical-json.js';
import { digest, LimitExceededError, PermissionDenied, type Principal } from '../core/identity.js';
import { recordOperationEvent } from '../core/operation-timing.js';
import { betaQueries } from '../ontology/beta-queries.js';
import { allowsClassification, classificationSchema, combineClassification, internalClassification, intersectClearances, marksClassification, sensitivityRank, type Classification } from '../ontology/classification.js';
import { decisionOutcomeObservationInterfaceName, decisionRecordInterfaceName } from '../ontology/decision-definition.js';
import { discoveryClassification, type DiscoveryDefinitions } from '../ontology/discovery-classification.js';
import { documentChunkType, documentType } from '../ontology/documents.js';
import type { Ontology } from '../ontology/model.js';
import { ontologySchema, type OntologyDocument } from '../ontology/schema.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { requestClassification } from '../ontology/request-classification.js';
import { isSandboxResource } from '../ontology/sandbox.js';
import { ModelEgressDenied } from './model-egress.js';
import { Database, type Sql } from './database.js';
import { resolveRuntimeId } from './runtime-id.js';
import {
  DEFAULT_MEMBER_COLLAB_ORG_PREFIXES,
  ORG_SCOPE_PREFIX,
  SHARED_PUBLIC_SCOPE,
  isMemberCollaborationOrganizationId,
  isPrivateOwner,
  isSharedScopeOwner,
  memberCollaborationOrgPrefixes,
  orgScopeOwner,
  organizationIdSchema,
  parseOrgScopeOwner,
  registerMemberCollaborationOrgPrefix,
  roleAllowsWrite,
  unregisterMemberCollaborationOrgPrefix,
  type OrganizationRole,
} from './organizations.js';
import { getSecurityCacheGeneration, markingsOf, permits, policySql, type ObjectPolicy, type SecurityContext } from './security.js';

export const permissionSchema = z.enum(['view_definition', 'edit_definition', 'manage_definition', 'view_objects', 'view_property', 'apply_action', 'execute_function', 'read_source', 'ingest_source', 'ingest_listener', 'dispatch_source', 'migrate_objects']);
export type Permission = z.infer<typeof permissionSchema>;
export const grantSchema = z.strictObject({ resource: z.string().min(1).max(300), permission: permissionSchema });
export type Grant = z.infer<typeof grantSchema>;
export interface RowRequirement { projection: string; type: string; id: string; fields: string[]; scenario?: string; classificationProperty?: string; sharedProperties?: Record<string, string[]> }
export interface CapturedObjectRead {
  ontology: string;
  type: string;
  id: string;
  properties: Record<string, unknown>;
  fields: string[];
  classification?: Classification;
  markings: string[];
}
export interface PolicyRuleSummary {
  hasPolicy: boolean;
  usesSubject: boolean;
  usesMember: boolean;
  usesMarkings: boolean;
  hasUnknownRule: boolean;
  policyDigest?: string;
}
export interface CapturedSetQuery {
  ontology: string;
  type: string;
  fields: string[];
  rowPolicy: PolicyRuleSummary;
  propertyPolicies: Record<string, PolicyRuleSummary>;
}
export function mergePolicyRuleSummary(
  a?: Partial<PolicyRuleSummary>,
  b?: Partial<PolicyRuleSummary>,
): PolicyRuleSummary {
  let policyDigest: string | undefined;
  if (a?.policyDigest && b?.policyDigest) {
    policyDigest = a.policyDigest === b.policyDigest ? a.policyDigest : 'conflict';
  } else {
    policyDigest = a?.policyDigest ?? b?.policyDigest;
  }
  return {
    hasPolicy: Boolean(a?.hasPolicy || b?.hasPolicy),
    usesSubject: Boolean(a?.usesSubject || b?.usesSubject),
    usesMember: Boolean(a?.usesMember || b?.usesMember),
    usesMarkings: Boolean(a?.usesMarkings || b?.usesMarkings),
    hasUnknownRule: Boolean(a?.hasUnknownRule || b?.hasUnknownRule),
    ...(policyDigest !== undefined ? { policyDigest } : {}),
  };
}
function summarizePolicyExpression(expression: ObjectPolicy['read'], usesMarkings = false): PolicyRuleSummary {
  const all = Array.isArray(expression?.all) ? expression.all : [];
  const any = Array.isArray(expression?.any) ? expression.any : [];
  const conditions = [...all, ...any];
  let usesSubject = false;
  let usesMember = false;
  let hasUnknownRule = false;
  for (const cond of conditions) {
    if (cond.op === 'subject') usesSubject = true;
    else if (cond.op === 'member') usesMember = true;
    else if (cond.op !== 'equals') hasUnknownRule = true;
  }
  return {
    hasPolicy: conditions.length > 0 || usesMarkings,
    usesSubject,
    usesMember,
    usesMarkings,
    hasUnknownRule,
  };
}
type ScenarioRequirement = { id: string; release: string; merged?: true };
export type SavedGrant = Grant & { ontology: string; concreteProperty?: string };
export type Requirement = SavedGrant & { classification?: Classification; security?: string; clientClearance?: Classification; row?: RowRequirement; scenario?: ScenarioRequirement };
// Restore only the grant. Row, policy and clearance evidence is checked separately at the point of use.
export function savedGrant({ ontology, permission, resource, concreteProperty }: Requirement): SavedGrant {
  return { ontology, permission, resource, ...(concreteProperty !== undefined && { concreteProperty }) };
}
export type ScopedPrincipal = Principal & { readonly actorOwner?: string };
export class TaskResult {
  constructor(readonly value: unknown, readonly permissions: Requirement[]) {}
}
export const resource = (ontology: string, kind: string, name: string) => `${ontology}/${kind}/${name}`;
export { PermissionDenied } from '../core/identity.js';
export {
  DEFAULT_MEMBER_COLLAB_ORG_PREFIXES,
  isMemberCollaborationOrganizationId,
  memberCollaborationOrgPrefixes,
  registerMemberCollaborationOrgPrefix,
  unregisterMemberCollaborationOrgPrefix,
};

function normalizeExpression(expression: ObjectPolicy['read']): ObjectPolicy['read'] {
  if (!expression) return undefined;
  if (Array.isArray(expression.all) && Array.isArray(expression.any)) return expression;
  return {
    all: Array.isArray(expression.all) ? expression.all : [],
    any: Array.isArray(expression.any) ? expression.any : [],
  };
}

function canonicalPolicyExpression(expression: ObjectPolicy['read']): { all: unknown[]; any: unknown[] } | null {
  const normalized = normalizeExpression(expression);
  if (!normalized) return null;
  const sortConditions = (items: unknown[]) =>
    [...items].sort((left, right) => {
      const a = jcsCanonicalJson(left);
      const b = jcsCanonicalJson(right);
      return a < b ? -1 : a > b ? 1 : 0;
    });
  const all = Array.isArray(normalized.all) ? sortConditions(normalized.all) : [];
  const any = Array.isArray(normalized.any) ? sortConditions(normalized.any) : [];
  if (!all.length && !any.length) return null;
  return { all, any };
}

const businessOntology = 'Eigos';
const accountSearchActions = new Map<string, string>(betaQueries.actions);
const accountGrantKeys = new Set([
  'view_definition:Eigos',
  ...betaQueries.sources.map(name => `read_source:Eigos/source/${name}`),
  ...betaQueries.objects.map(name => `view_objects:Eigos/object/${name}`),
  ...[...betaQueries.functions,
    ...accountSearchActions.values()].map(name => `execute_function:Eigos/function/${name}`),
  ...[...accountSearchActions.keys()].map(name => `apply_action:Eigos/action/${name}`),
]);

const grantKey = (grant: Grant) => `${grant.permission}:${grant.resource}`;
const accountActionPermissions = new Set<Permission>(['view_objects', 'apply_action', 'execute_function', 'read_source']);

const MAX_ACCESS_CACHE_ENTRIES = 256;
const MAX_CAPTURED_OBJECT_READS = 2_000;
const MAX_CAPTURED_SET_QUERIES = 500;

interface AccessSnapshot {
  clientClearance?: Classification;
  service?: Access;
  registeredClient: boolean;
  epoch: string;
  grants: Set<string>;
  properties: Set<string>;
  policies: Map<string, ObjectPolicy>;
  security: SecurityContext;
  securityDigests: Map<string, string>;
  organizations: ReadonlyMap<string, OrganizationRole>;
  canWriteSharedCatalog: boolean;
  sharedCatalogWriteOntologies: ReadonlySet<string>;
}

interface AccessSnapshotCache {
  generation: number;
  entries: Map<string, AccessSnapshot>;
  hits: number;
  misses: number;
}

const accessCaches = new WeakMap<Database, AccessSnapshotCache>();

function getAccessCache(db: Database): AccessSnapshotCache {
  const generation = getSecurityCacheGeneration(db);
  let cache = accessCaches.get(db);
  if (!cache) {
    cache = { generation, entries: new Map(), hits: 0, misses: 0 };
    accessCaches.set(db, cache);
  } else if (cache.generation !== generation) {
    cache.entries.clear();
    cache.generation = generation;
  }
  return cache;
}

function storeAccessSnapshot(cache: AccessSnapshotCache, key: string, snapshot: AccessSnapshot): void {
  cache.entries.delete(key);
  cache.entries.set(key, snapshot);
  while (cache.entries.size > MAX_ACCESS_CACHE_ENTRIES) {
    const oldest = cache.entries.keys().next().value;
    if (oldest === undefined) break;
    cache.entries.delete(oldest);
  }
}

function touchAccessSnapshot(cache: AccessSnapshotCache, key: string, snapshot: AccessSnapshot): void {
  cache.entries.delete(key);
  cache.entries.set(key, snapshot);
}

/** Which rows of a type a principal may read; see `Access.rowRule`. */
export type RowRule =
  | { kind: 'deny' }
  | { kind: 'unsupported' }
  | { kind: 'rows'; policy?: ObjectPolicy['read']; markingsProperty?: string; classificationProperty?: string; tracked: boolean; markings: string[]; subject: string; groups: string[];
      clearance?: { rank: number; compartments: string[]; availableMarks: string[]; classificationProperty?: string } };

interface EgressScope {
  classification: Classification;
  requirements: Map<string, Requirement>;
  clearance?: Classification;
}

interface RequestReads {
  clientId?: string;
  capLoaded: boolean;
  cap?: Classification;
  observed?: Classification;
  measurable: boolean;
}

// Node 22 propagates each enabled storage instance to every async resource.
// Keep one registration. Keys identify Access instances without retaining them.
const egressScopes = new AsyncLocalStorage<{
  instances?: ReadonlyMap<symbol, EgressScope>;
  request?: RequestReads;
}>();

/** Resource grants and object/property visibility, independent of OAuth transport scopes. */
export class Access {
  private policies = new Map<string, ObjectPolicy>();
  private security: SecurityContext = { subject: '', groups: [], markings: [] };
  private securityDigests = new Map<string, string>();
  private orgMemberships: ReadonlyMap<string, OrganizationRole> = new Map();
  private canWriteCatalog = false;
  private sharedCatalogWriteOntologies: ReadonlySet<string> = new Set();
  private ontologyScope?: Set<string>;
  private readMarkings = new Set<string>();
  private grants = new Set<string>();
  private properties = new Set<string>();
  private required = new Map<string, Requirement>();
  private data = new Map<string, Requirement>();
  private readonly rowFields = new WeakMap<RowRequirement, Set<string>>();
  private capturedObjectReads?: Map<string, CapturedObjectRead>;
  private capturedReadByRef?: WeakMap<Record<string, unknown>, { ontology: string; type: string; id: string; entry: CapturedObjectRead }>;
  private capturedSetQueries?: Map<string, CapturedSetQuery>;
  private capturedProvenanceOverflow?: { message: string; limit: number };
  private observedClassification: Classification | undefined;
  private lastTxRefresh?: { txId: number; cacheKey: string; generation: number; securityVersion: number };
  private readonly egressKey = Symbol();
  private clientClearance?: Classification;
  // An immutable second view with no client binding. Both principals must allow
  // each requirement, even when they satisfy it with grants at different levels.
  private service?: Access;
  private registeredClient = false;
  get serviceOwner(): string | undefined { return this.service?.actorOwner; }
  requirePersonalDecision() {
    if (this.registeredClient) throw new PermissionDenied('Clients registered for delegated calls cannot make this decision');
  }
  readonly actorOwner: string;
  private readonly identity: ScopedPrincipal;
  private delegatedPrincipal?: ScopedPrincipal;
  // Workers restore the actor and client ID, including from the older array-and-columns format.
  // The current registration supplies the same delegation boundary as a signed request.
  get principal(): ScopedPrincipal {
    if (!this.service || this.identity.onBehalfOf) return this.identity;
    return this.delegatedPrincipal ??= Object.freeze({ ...this.identity, onBehalfOf: true as const });
  }
  get taskClient(): string | null { return this.service ? this.identity.clientId! : null; }
  static async taskClient(db: Database, principal: Principal, client?: Sql): Promise<string | null> {
    if (!principal.clientId && !principal.onBehalfOf) return null;
    return (await Access.load(db, principal, client)).taskClient;
  }
  private constructor(private readonly db: Database, principal: ScopedPrincipal, private readonly inheritedClearance?: Classification, ontologies?: readonly string[]) {
    const incomingActor = principal.actorOwner;
    if (isSharedScopeOwner(principal.owner) || principal.owner.startsWith('shared:')) {
      if (!incomingActor || !isPrivateOwner(incomingActor)) {
        throw new PermissionDenied('Shared scope execution requires a verified member actor identity');
      }
      this.actorOwner = incomingActor;
    } else {
      if (incomingActor && incomingActor !== principal.owner) {
        throw new PermissionDenied('Private principal cannot impersonate another actor');
      }
      this.actorOwner = principal.owner;
    }
    this.identity = Object.freeze({
      owner: principal.owner,
      scopes: Object.freeze([...principal.scopes]),
      clientId: principal.clientId,
      ...(principal.onBehalfOf && { onBehalfOf: true as const }),
      ...(principal.issuedAt !== undefined ? { issuedAt: principal.issuedAt } : {}),
      ...(principal.memberAudience ? { memberAudience: principal.memberAudience } : {}),
      memberAccess: principal.memberAccess,
      ...(this.actorOwner !== principal.owner ? { actorOwner: this.actorOwner } : {}),
    });
    if (ontologies?.length) this.ontologyScope = new Set(ontologies);
  }
  get organizations(): ReadonlyMap<string, OrganizationRole> {
    return this.orgMemberships;
  }
  get securityGroups(): readonly string[] {
    return this.security.groups;
  }
  get securityMarkings(): readonly string[] {
    return this.security.markings;
  }
  get capturingObjectReads(): boolean {
    return Boolean(this.capturedObjectReads);
  }
  organizationRole(organizationId: string): OrganizationRole | undefined {
    return this.orgMemberships.get(organizationId);
  }
  get readableScopes(): readonly string[] {
    if (this.principal.owner === SHARED_PUBLIC_SCOPE) {
      return [SHARED_PUBLIC_SCOPE];
    }
    const scopedOrg = parseOrgScopeOwner(this.principal.owner);
    if (scopedOrg) {
      if (!this.orgMemberships.has(scopedOrg)) return [SHARED_PUBLIC_SCOPE];
      return [this.principal.owner, SHARED_PUBLIC_SCOPE];
    }
    return [
      this.actorOwner,
      ...[...this.orgMemberships.keys()].map(orgScopeOwner),
      SHARED_PUBLIC_SCOPE,
    ];
  }
  canWriteSharedCatalogFor(ontology?: string): boolean {
    if (this.principal.memberAccess) return false;
    if (ontology !== undefined) return this.sharedCatalogWriteOntologies.has(ontology);
    if (this.ontologyScope?.size === 1) {
      const only = [...this.ontologyScope][0]!;
      return this.sharedCatalogWriteOntologies.has(only);
    }
    return this.canWriteCatalog;
  }
  get writableScopes(): readonly string[] {
    const sharedWritable = this.canWriteSharedCatalogFor();
    if (this.principal.owner === SHARED_PUBLIC_SCOPE) {
      return sharedWritable ? [SHARED_PUBLIC_SCOPE] : [];
    }
    const scopedOrg = parseOrgScopeOwner(this.principal.owner);
    if (scopedOrg) {
      const writable: string[] = [];
      if (roleAllowsWrite(this.orgMemberships.get(scopedOrg))) writable.push(this.principal.owner);
      if (sharedWritable) writable.push(SHARED_PUBLIC_SCOPE);
      return writable;
    }
    return [
      this.actorOwner,
      ...[...this.orgMemberships.entries()]
        .filter(([, role]) => roleAllowsWrite(role))
        .map(([id]) => orgScopeOwner(id)),
      ...(sharedWritable ? [SHARED_PUBLIC_SCOPE] : []),
    ];
  }
  canReadScope(scopeOwner: string): boolean {
    return this.readableScopes.includes(scopeOwner);
  }
  canWriteScope(scopeOwner: string, ontology?: string): boolean {
    if (scopeOwner === SHARED_PUBLIC_SCOPE && ontology !== undefined) {
      return this.canWriteSharedCatalogFor(ontology);
    }
    return this.writableScopes.includes(scopeOwner);
  }
  requireReadScope(scopeOwner: string): void {
    if (!this.canReadScope(scopeOwner)) {
      throw new PermissionDenied(`Read access denied for scope ${scopeOwner}`);
    }
  }
  requireWriteScope(scopeOwner: string, ontology?: string): void {
    if (!this.canWriteScope(scopeOwner, ontology)) {
      throw new PermissionDenied(`Write access denied for scope ${scopeOwner}`);
    }
  }
  readScopesForType(model: Ontology, type: string): readonly string[] {
    const typeScope = model.objects.get(type)?.scope;
    const all = this.readableScopes;
    if (typeScope === 'owner') return all.filter(scope => !isSharedScopeOwner(scope));
    if (typeScope === 'shared') return all.filter(scope => scope === SHARED_PUBLIC_SCOPE);
    if (typeScope === 'organization') return all.filter(scope => scope.startsWith(ORG_SCOPE_PREFIX));
    return all;
  }
  resolveWriteScope(model: Ontology, type: string, explicitScope?: string): string {
    const typeScope = model.object(type).scope;
    let target: string;
    if (explicitScope !== undefined) {
      if (explicitScope !== SHARED_PUBLIC_SCOPE && !parseOrgScopeOwner(explicitScope) && explicitScope !== this.actorOwner) {
        throw new PermissionDenied(`Invalid write scope ${explicitScope}`);
      }
      if (typeScope === 'owner' && isSharedScopeOwner(explicitScope)) {
        throw new PermissionDenied(`${type} only permits owner-isolated storage`);
      }
      if (typeScope === 'organization' && !parseOrgScopeOwner(explicitScope)) {
        throw new PermissionDenied(`${type} requires an organization scope`);
      }
      if (typeScope === 'shared' && explicitScope !== SHARED_PUBLIC_SCOPE) {
        throw new PermissionDenied(`${type} requires the shared:public catalog scope`);
      }
      target = explicitScope;
    } else if (typeScope === 'shared') {
      target = SHARED_PUBLIC_SCOPE;
    } else if (typeScope === 'organization') {
      if (parseOrgScopeOwner(this.principal.owner)) {
        target = this.principal.owner;
      } else {
        const writableOrgs = [...this.orgMemberships.entries()].filter(([, role]) => roleAllowsWrite(role));
        if (writableOrgs.length === 1) {
          target = orgScopeOwner(writableOrgs[0]![0]);
        } else if (writableOrgs.length === 0) {
          throw new PermissionDenied(`Writing ${type} requires editor or admin role in an organization`);
        } else {
          throw new PermissionDenied(`Multiple writable organizations available for ${type}; specify an explicit organization scope`);
        }
      }
    } else if (typeScope === 'owner') {
      if (isSharedScopeOwner(this.principal.owner)) {
        throw new PermissionDenied(`${type} only permits owner-isolated storage`);
      }
      target = this.principal.owner;
    } else {
      target = this.principal.owner;
    }
    this.requireWriteScope(target, model.document.id);
    return target;
  }
  /** Returns a scoped Access view bound to an Organization (`org:<organizationId>`) while retaining the verified member's clearances and markings. */
  forOrganization(organizationId: string): Access {
    const id = organizationIdSchema.parse(organizationId);
    if (!this.orgMemberships.has(id)) {
      throw new PermissionDenied(`Principal is not an active member of organization ${id}`);
    }
    const scoped = new Access(
      this.db,
      { ...this.principal, owner: orgScopeOwner(id), actorOwner: this.actorOwner },
      this.modelLimit(),
      this.ontologyScope ? [...this.ontologyScope] : undefined,
    );
    scoped.clientClearance = this.clientClearance;
    scoped.service = this.service;
    scoped.registeredClient = this.registeredClient;
    scoped.grants = this.grants;
    scoped.properties = this.properties;
    scoped.policies = this.policies;
    scoped.security = this.security;
    scoped.securityDigests = new Map(this.securityDigests);
    scoped.orgMemberships = this.orgMemberships;
    scoped.canWriteCatalog = this.canWriteCatalog;
    scoped.sharedCatalogWriteOntologies = this.sharedCatalogWriteOntologies;
    return scoped;
  }
  /** Returns a scoped Access view bound to the shared read-only / operator-writable `shared:public` catalog. */
  forSharedCatalog(): Access {
    const scoped = new Access(
      this.db,
      { ...this.principal, owner: SHARED_PUBLIC_SCOPE, actorOwner: this.actorOwner },
      this.modelLimit(),
      this.ontologyScope ? [...this.ontologyScope] : undefined,
    );
    scoped.clientClearance = this.clientClearance;
    scoped.service = this.service;
    scoped.registeredClient = this.registeredClient;
    scoped.grants = this.grants;
    scoped.properties = this.properties;
    scoped.policies = this.policies;
    scoped.security = this.security;
    scoped.securityDigests = new Map(this.securityDigests);
    scoped.orgMemberships = this.orgMemberships;
    scoped.canWriteCatalog = this.canWriteCatalog;
    scoped.sharedCatalogWriteOntologies = this.sharedCatalogWriteOntologies;
    return scoped;
  }
  /** Forks this Access bound to its verified `actorOwner` while preserving `memberAccess`, `memberAudience`, and `modelClearance`. */
  async asActor(client?: Sql): Promise<Access> {
    const actorPrincipal = { ...this.principal, owner: this.actorOwner };
    const child = new Access(this.db, actorPrincipal, this.modelLimit(), this.ontologyScope ? [...this.ontologyScope] : undefined);
    await child.refresh(client);
    return child;
  }
  private securityDigestFor(ontology: string): string {
    let cached = this.securityDigests.get(ontology);
    if (!cached) {
      const prefix = ontology + '/';
      // This policy digest is persisted and must also be understood by the previous engine.
      cached = digest({ policies: [...this.policies].filter(([key]) => key.startsWith(prefix)).sort(), security: this.security });
      this.securityDigests.set(ontology, cached);
    }
    return cached;
  }
  private egressScope() { return egressScopes.getStore()?.instances?.get(this.egressKey); }
  /** Metadata added to a gateway response must not alter Foundry's own model admission. */
  observeRequestClassification(label?: Classification) {
    const request = egressScopes.getStore()?.request;
    if (request && label) request.observed = combineClassification(request.observed, label);
  }
  observeClassification(label?: Classification) {
    if (!label) return;
    this.observeRequestClassification(label);
    this.observedClassification = combineClassification(this.observedClassification, label);
    const scope = this.egressScope();
    if (scope) scope.classification = combineClassification(scope.classification, label);
  }
  async measureEgress<T>(operation: () => Promise<T>, requested?: Classification) {
    // Uncapped clients retain independent nested model measurements.
    const current = this.modelLimit();
    const clearance = this.clientClearance ? intersectClearances(current, requested) : requested ?? current;
    const scope = { classification: internalClassification, requirements: new Map<string, Requirement>(), clearance };
    // Shadow only this Access. Other active instances still record their own reads.
    const scopes = new Map(egressScopes.getStore()?.instances);
    scopes.set(this.egressKey, scope);
    const result = await egressScopes.run({ ...egressScopes.getStore(), instances: scopes }, operation);
    const requirements = [...scope.requirements.values()];
    // Late work can still hold the async context. Detach its row accumulators.
    scope.requirements.clear();
    return { result, classification: scope.classification, requirements };
  }
  private modelLimit() {
    return this.egressScope()?.clearance ?? this.inheritedClearance;
  }
  private modelClearance() {
    return intersectClearances(this.clientClearance, this.modelLimit());
  }
  async fork(client?: Sql) {
    const child = new Access(this.db, this.principal, this.modelLimit(), this.ontologyScope ? [...this.ontologyScope] : undefined);
    if (this.capturedObjectReads) {
      child.capturedObjectReads = new Map();
      child.capturedReadByRef = new WeakMap();
      child.capturedSetQueries = new Map();
    }
    await child.refresh(client);
    return child;
  }
  /** Enables opt-in capture of all object rows, visible fields, and set queries read through this Access (and its forks). */
  enableObjectReadCapture(): void {
    if (!this.capturedObjectReads) {
      this.capturedObjectReads = new Map();
      this.capturedReadByRef = new WeakMap();
      this.capturedSetQueries = new Map();
    }
  }
  /** Returns a snapshot of all object rows and visible fields captured while object read capture is enabled. */
  capturedObjectReadsSnapshot(): CapturedObjectRead[] {
    return this.capturedObjectReads ? structuredClone([...this.capturedObjectReads.values()]) : [];
  }
  /** Returns a snapshot of all set queries captured while object read capture is enabled. */
  capturedSetQueriesSnapshot(): CapturedSetQuery[] {
    return this.capturedSetQueries ? structuredClone([...this.capturedSetQueries.values()]) : [];
  }
  /** Throws fail-closed if provenance capture ever overflowed, even if an intermediate caller caught the error. */
  assertProvenanceComplete(): void {
    if (this.capturedProvenanceOverflow) {
      throw new LimitExceededError(this.capturedProvenanceOverflow.message, {
        details: { limit: this.capturedProvenanceOverflow.limit, provenanceCapture: true },
      });
    }
  }
  private failProvenanceOverflow(message: string, limit: number): never {
    this.capturedProvenanceOverflow ??= { message, limit };
    throw new LimitExceededError(message, { details: { limit, provenanceCapture: true } });
  }
  /** Records a set query (never point reads) for a concrete type and explicitly referenced local properties. */
  recordSetQuery(model: Ontology, type: string, fields: Iterable<string> = []): void {
    if (!this.capturedSetQueries) return;
    const def = model.objects.get(type);
    if (!def) return;
    const key = `${model.document.id}\0${type}`;
    let entry = this.capturedSetQueries.get(key);
    const rowPolicy = this.rowPolicySummary(model, type);
    if (!entry) {
      if (this.capturedSetQueries.size >= MAX_CAPTURED_SET_QUERIES) {
        this.failProvenanceOverflow(
          `Captured set query provenance exceeds limit (${MAX_CAPTURED_SET_QUERIES})`,
          MAX_CAPTURED_SET_QUERIES,
        );
      }
      entry = {
        ontology: model.document.id,
        type,
        fields: [],
        rowPolicy,
        propertyPolicies: {},
      };
      this.capturedSetQueries.set(key, entry);
    } else {
      entry.rowPolicy = mergePolicyRuleSummary(entry.rowPolicy, rowPolicy);
    }
    for (const field of fields) {
      if (!Object.hasOwn(def.properties, field)) continue;
      if (!entry.fields.includes(field)) {
        entry.fields.push(field);
      }
      const propPolicy = this.propertyPolicySummary(model, type, field);
      entry.propertyPolicies[field] = mergePolicyRuleSummary(entry.propertyPolicies[field], propPolicy);
    }
    entry.fields.sort();
  }
  private recordCapturedRead(model: Ontology, type: string, properties: Record<string, unknown>, field?: string): void {
    if (!this.capturedObjectReads) return;
    const def = model.objects.get(type);
    if (!def) return;
    const rawId = properties[def.primaryKey];
    const id = typeof rawId === 'number' && Number.isSafeInteger(rawId)
      ? String(rawId)
      : (typeof rawId === 'string' ? rawId : undefined);
    if (id === undefined) return;
    const cached = this.capturedReadByRef?.get(properties);
    let entry: CapturedObjectRead | undefined;
    if (cached && cached.ontology === model.document.id && cached.type === type && cached.id === id) {
      entry = cached.entry;
    } else {
      const key = `${model.document.id}\0${type}\0${id}\0${digest(properties)}`;
      entry = this.capturedObjectReads.get(key);
      if (!entry) {
        if (this.capturedObjectReads.size >= MAX_CAPTURED_OBJECT_READS) {
          this.failProvenanceOverflow(
            `Captured object read provenance exceeds limit (${MAX_CAPTURED_OBJECT_READS})`,
            MAX_CAPTURED_OBJECT_READS,
          );
        }
        const clsKey = def.classificationProperty;
        const dynamic = clsKey && properties[clsKey] !== undefined && properties[clsKey] !== null
          ? classificationSchema.safeParse(properties[clsKey])
          : undefined;
        const rowMarkings = [...new Set(markingsOf(this.policies.get(model.document.id + '/' + type), properties))].sort();
        const rowCls = combineClassification(
          model.document.classification,
          def.classification,
          dynamic?.success ? dynamic.data : undefined,
          rowMarkings.length ? marksClassification(rowMarkings) : undefined,
        );
        entry = {
          ontology: model.document.id,
          type,
          id,
          properties: structuredClone(properties),
          fields: [],
          classification: rowCls,
          markings: rowMarkings,
        };
        this.capturedObjectReads.set(key, entry);
      }
      this.capturedReadByRef?.set(properties, { ontology: model.document.id, type, id, entry });
    }
    if (field && Object.hasOwn(def.properties, field) && !entry.fields.includes(field)) {
      entry.fields.push(field);
      entry.fields.sort();
    }
  }
  hasClearanceLimit(): boolean {
    return Boolean(this.modelClearance());
  }
  /** Editing and export require an intact document. Omitting a field could delete it on the next save. */
  requireDefinitionDocument(document: OntologyDocument) {
    if (!this.hasClearanceLimit()) return;
    const labels: (Classification | undefined)[] = [document.classification];
    for (const type of [...document.objectTypes, ...document.interfaceTypes, ...document.linkTypes]) {
      labels.push(type.classification);
      for (const property of Object.values(type.properties ?? {})) labels.push(property.classification);
    }
    for (const item of [...document.actionTypes, ...document.functionTypes, ...document.dataSources,
      ...(document.sharedProperties ?? []), ...(document.valueTypes ?? []), ...(document.structTypes ?? [])]) {
      labels.push(item.classification);
    }
    this.useModelData(combineClassification(...labels));
    for (const dependency of document.imports ?? []) this.requireDefinitionDocument(ontologySchema.parse(dependency.document));
  }
  hasClassificationCompartments(label?: Classification): boolean {
    return !label || label.compartments.every(tag => this.security.markings.includes(tag));
  }
  canSeeModelData(label?: Classification): boolean {
    if (!label) return true;
    if (!this.hasClassificationCompartments(label)) return false;
    const clearance = this.modelClearance();
    return !clearance || allowsClassification(clearance, label);
  }
  useModelData(label?: Classification) {
    if (!label) return;
    if (!this.hasClassificationCompartments(label)) {
      throw new PermissionDenied('Required data classification markings are unavailable');
    }
    if (this.clientClearance && !allowsClassification(this.clientClearance, label)) {
      throw new PermissionDenied('Client clearance does not permit this data');
    }
    const clearance = this.modelLimit();
    if (clearance && !allowsClassification(clearance, label)) throw new ModelEgressDenied();
    this.observeClassification(label);
  }
  requireDataClassification(label: Classification) {
    this.useModelData(label);
  }
  /**
   * SQL predicate matching `requireDataClassification(label)` so unauthorized rows are excluded
   * inside PostgreSQL before pagination, keyset cursors, or row caps are evaluated.
   */
  dataClassificationSql(values: unknown[], column = 'classification'): string {
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const compartments = `COALESCE(NULLIF(${column}->'compartments', 'null'::jsonb), '[]'::jsonb)`;
    const clauses: string[] = [
      `(jsonb_typeof(${compartments}) = 'array' AND ${compartments} <@ ${bind(JSON.stringify(this.security.markings))}::jsonb)`,
    ];
    const clearance = this.modelClearance();
    if (clearance) {
      const rank = sensitivityRank[clearance.sensitivity];
      const available = Object.entries(sensitivityRank).flatMap(([label, level]) => level <= rank ? [label] : []);
      clauses.push(
        `(COALESCE(${column}->>'sensitivity', 'INTERNAL') = ANY(${bind(available)}::text[])`
        + ` AND ${compartments} <@ ${bind(JSON.stringify(clearance.compartments))}::jsonb)`,
      );
    }
    return '(' + clauses.join(' AND ') + ')';
  }
  private recordData(key: string, requirement: Requirement) {
    this.recordDependency(this.data, key, requirement);
    const scope = this.egressScope();
    if (scope) this.recordDependency(scope.requirements, key, requirement);
  }
  // Live row keys bind ontology, projection, scenario, type and id. Merge
  // sibling reads separately in each scope to exclude pre-egress fields.
  private recordDependency(target: Map<string, Requirement>, key: string, requirement: Requirement) {
    const incoming = requirement.row;
    if (!incoming || !key.startsWith('row:')) {
      target.set(key, requirement);
      return;
    }
    const row = target.get(key)?.row;
    if (!row) {
      // A direct observation is fresh and adopted requirements are already
      // cloned. Egress snapshots must not share the mutable accumulator.
      target.set(key, target === this.data ? requirement : structuredClone(requirement));
      return;
    }
    if (incoming.fields.length) {
      let fields = this.rowFields.get(row);
      if (!fields) {
        fields = new Set(row.fields);
        this.rowFields.set(row, fields);
      }
      for (const field of incoming.fields) {
        if (!fields.has(field)) {
          fields.add(field);
          row.fields.push(field);
        }
      }
    }
    if (incoming.sharedProperties) {
      const shared = row.sharedProperties ??= {};
      for (const [field, chain] of Object.entries(incoming.sharedProperties)) {
        const previous = Object.hasOwn(shared, field) ? shared[field]! : [];
        shared[field] = [...new Set([...previous, ...chain])];
      }
    }
    if (incoming.classificationProperty) row.classificationProperty ??= incoming.classificationProperty;
  }
  async canDisclose(requirements: Requirement[]) {
    return this.canReturn(await this.requirementsAfterMerges(requirements));
  }
  needsEgressRead(model: Ontology, type: string) {
    const definition = model.object(type);
    return Boolean(model.document.classification || definition.classification || definition.classificationProperty
      || Object.values(definition.properties).some(field => field.classification) || this.policies.has(model.document.id + '/' + type) || this.hasInheritedSharedPropertyPolicy(model, type) || !this.canRead(model, type)
      || processLogTarget(model, type) || type === documentChunkType);
  }
  private rowClassification(model: Ontology, type: string, properties: Record<string, unknown>) {
    const definition = model.object(type), key = definition.classificationProperty;
    const dynamic = key && properties[key] !== undefined && properties[key] !== null
      ? classificationSchema.parse(properties[key])
      : undefined;
    const markings = markingsOf(this.policies.get(model.document.id + '/' + type), properties);
    return combineClassification(model.document.classification, definition.classification, dynamic, marksClassification(markings));
  }
  observeRowClassification(model: Ontology, type: string, properties: Record<string, unknown>) {
    this.observeClassification(this.rowClassification(model, type, properties));
  }
  private rowModelSql(model: Ontology, type: string, values: unknown[], column: string, markingsProperty?: string) {
    const definition = model.object(type);
    const staticLabel = combineClassification(model.document.classification, definition.classification);
    if (!this.canSeeModelData(staticLabel)) return 'FALSE';
    const clearance = this.modelClearance();
    const bind = (value: unknown) => { values.push(value); return '$' + values.length; };
    const clauses: string[] = [];
    if (definition.classificationProperty) {
      const raw = `${column}->${bind(definition.classificationProperty)}::text`;
      const label = `NULLIF(${raw}, 'null'::jsonb)`;
      const comps = `COALESCE(NULLIF(${label}->'compartments', 'null'::jsonb), '[]'::jsonb)`;
      const inner: string[] = [
        `jsonb_typeof(${label})='object'`,
        `jsonb_typeof(${comps})='array'`,
        `${comps}<@${bind(JSON.stringify(this.security.markings))}::jsonb`,
      ];
      if (clearance) {
        const rank = sensitivityRank[clearance.sensitivity];
        const available = Object.entries(sensitivityRank).flatMap(([name, level]) => level <= rank ? [name] : []);
        inner.push(
          `(${label}->>'sensitivity')=ANY(${bind(available)}::text[])`,
          `${comps}<@${bind(JSON.stringify(clearance.compartments))}::jsonb`,
        );
      }
      clauses.push(`(${label} IS NULL OR (${inner.join(' AND ')}))`);
    }
    if (clearance && markingsProperty) {
      const rank = sensitivityRank[clearance.sensitivity];
      const available = Object.entries(sensitivityRank).flatMap(([name, level]) => level <= rank ? [name] : []);
      const markings = `${column}->${bind(markingsProperty)}::text`;
      const normalized = `COALESCE(NULLIF(${markings},'null'::jsonb),'[]'::jsonb)`;
      const availableMarks = [...available, ...clearance.compartments.filter(name => !Object.hasOwn(sensitivityRank, name))];
      clauses.push(`(jsonb_typeof(${normalized})='array' AND ${normalized}<@${bind(JSON.stringify(availableMarks))}::jsonb)`);
    }
    return clauses.join(' AND ') || 'TRUE';
  }
  get runtimeId() { return this.db.runtimeId; }
  runtimeIdForOntology(ontologyId?: string) { return resolveRuntimeId(this.db, ontologyId); }
  static async load(db: Database, principal: Principal, client?: Sql, ontologies?: readonly string[]) {
    if (!principal.owner) throw new PermissionDenied('Authenticated owner is required');
    const access = new Access(db, principal as ScopedPrincipal, undefined, ontologies);
    await access.refresh(client, ontologies);
    const request = egressScopes.getStore()?.request;
    if (request && !request.capLoaded && principal.clientId === request.clientId) {
      // A fresh Access has no nested model scope. Use the initiating client's snapshot.
      request.cap = access.modelClearance();
      request.capLoaded = true;
    }
    return access;
  }

  /** Accumulate all reads in a call, including failed operations and independent Access instances. */
  static measureRequest<T>(db: Database, principal: Principal, operation: () => Promise<T>, finish: (label?: Classification) => void) {
    const request: RequestReads = { clientId: principal.clientId, capLoaded: !principal.clientId, measurable: true };
    return egressScopes.run({ ...egressScopes.getStore(), request }, async () => {
      try {
        return await operation();
      } finally {
        // Validation can fail before the first read. Never replace the original error.
        if (!request.capLoaded) {
          try { await Access.load(db, principal); }
          catch { request.measurable = false; }
        }
        finish(requestClassification(request.observed ? [request.observed] : [], request.cap, request.measurable));
      }
    });
  }

  /** Exclude comparison reads from the response label. Forks still inherit active model limits. */
  static withoutRequestMeasurement<T>(operation: () => T): T {
    const scopes = egressScopes.getStore();
    return scopes?.request ? egressScopes.run({ instances: scopes.instances }, operation) : operation();
  }

  /** References in the returned projection change only the gateway label. */
  static observeDiscovery(model: Ontology, definitions: DiscoveryDefinitions, names?: ReadonlySet<string>) {
    const request = egressScopes.getStore()?.request;
    if (!request?.measurable) return;
    try {
      request.observed = combineClassification(request.observed, discoveryClassification(model, definitions, names));
    } catch {
      request.measurable = false;
    }
  }

  static unmeasuredRead() {
    const request = egressScopes.getStore()?.request;
    if (request) request.measurable = false;
  }
  /** Cache hit/miss statistics for this Database instance's epoch-versioned permission snapshot cache. */
  static cacheStats(db: Database) {
    const cache = getAccessCache(db);
    return { hits: cache.hits, misses: cache.misses, size: cache.entries.size };
  }
  /** A shared transaction can load one current permission snapshot per identical principal.
   * Recorded dependencies and model clearance remain on each request's Access instance. */
  static async refreshGroup(requests: readonly Access[], client: Sql) {
    const unique = [...new Set(requests)];
    if (!unique.length) return;
    const db = unique[0]!.db;
    for (const access of unique) {
      if (access.db !== db) throw new Error('Cannot share permission snapshots across databases');
    }
    const cache = getAccessCache(db);
    let batchEpoch: string | undefined;
    const snapshots = new Map<string, Access>();
    for (const access of unique) {
      const cacheKey = access.snapshotCacheKey(undefined);
      const previous = snapshots.get(cacheKey);
      if (!previous) {
        if (cache.entries.has(cacheKey)) {
          if (batchEpoch === undefined) {
            const row = (await db.query<{ epoch: string }>(`SELECT epoch::text AS epoch FROM ${db.schema}.security_epoch WHERE singleton=true`, [], client)).rows[0];
            batchEpoch = row?.epoch;
          }
          const cached = cache.entries.get(cacheKey);
          if (cached && batchEpoch !== undefined && cached.epoch === batchEpoch) {
            cache.hits++;
            recordOperationEvent('access_cache_hit', {}, { log: false });
            touchAccessSnapshot(cache, cacheKey, cached);
            access.applySnapshot(cached);
            access.recordTxRefresh(client, cacheKey, cache.generation);
            access.checkRequired();
            snapshots.set(cacheKey, access);
            continue;
          }
        }
        await access.refreshInternal(client, undefined, batchEpoch);
        snapshots.set(cacheKey, access);
        continue;
      }
      access.clientClearance = previous.clientClearance;
      access.service = previous.service;
      access.registeredClient = previous.registeredClient;
      access.grants = previous.grants;
      access.properties = previous.properties;
      access.policies = previous.policies;
      access.security = previous.security;
      access.securityDigests = new Map(previous.securityDigests);
      access.orgMemberships = previous.orgMemberships;
      access.canWriteCatalog = previous.canWriteCatalog;
      access.sharedCatalogWriteOntologies = previous.sharedCatalogWriteOntologies;
      access.recordTxRefresh(client, cacheKey, cache.generation);
      access.checkRequired();
    }
  }
  private checkRequired() {
    if (this.identity.onBehalfOf && !this.service) throw new PermissionDenied('Delegated client is unavailable');
    const scopedOrg = parseOrgScopeOwner(this.principal.owner);
    if (scopedOrg && !this.orgMemberships.has(scopedOrg)) {
      throw new PermissionDenied(`Principal is no longer an active member of organization ${scopedOrg}`);
    }
    for (const requirement of this.required.values()) if (!this.allows(requirement)) throw new PermissionDenied('Permission changed during execution');
  }
  private applySnapshot(snapshot: AccessSnapshot) {
    this.clientClearance = snapshot.clientClearance;
    this.service = snapshot.service;
    this.registeredClient = snapshot.registeredClient;
    this.grants = snapshot.grants;
    this.properties = snapshot.properties;
    this.policies = snapshot.policies;
    this.security = snapshot.security;
    this.securityDigests = new Map(snapshot.securityDigests);
    this.orgMemberships = snapshot.organizations;
    this.canWriteCatalog = snapshot.canWriteSharedCatalog;
    this.sharedCatalogWriteOntologies = snapshot.sharedCatalogWriteOntologies;
  }
  private resolveScope(ontologies?: readonly string[]) {
    if (this.ontologyScope && ontologies?.length) {
      for (const ont of ontologies) this.ontologyScope.add(ont);
    }
    const requiredOntologies = [...new Set([...this.required.values(), ...this.data.values()].map(r => r.ontology))];
    const explicitScope = this.principal.memberAccess
      ? [...new Set([businessOntology, ...(ontologies ?? []), ...(this.ontologyScope ?? []), ...requiredOntologies])]
      : (ontologies?.length || this.ontologyScope?.size)
        ? [...new Set([...(ontologies ?? []), ...(this.ontologyScope ?? []), ...requiredOntologies])]
        : undefined;
    return { requiredOntologies, explicitScope };
  }
  private resolveCacheKey(ontologies?: readonly string[]) {
    const { requiredOntologies, explicitScope } = this.resolveScope(ontologies);
    const identity = JSON.stringify([this.actorOwner, this.principal.clientId ?? null]);
    const scopeKey = explicitScope
      ? 'e:' + JSON.stringify([...explicitScope].sort())
      : 'i:' + JSON.stringify([...requiredOntologies].sort());
    if (this.principal.memberAccess) {
      const collabPrefixes = memberCollaborationOrgPrefixes();
      const collabKey = [...collabPrefixes].sort().join(',');
      return {
        requiredOntologies,
        explicitScope,
        collabPrefixes,
        cacheKey: `m:${identity}:${scopeKey}:c:${collabKey}`,
      };
    }
    return {
      requiredOntologies,
      explicitScope,
      collabPrefixes: undefined,
      cacheKey: `u:${identity}:${scopeKey}`,
    };
  }
  private snapshotCacheKey(ontologies?: readonly string[]) {
    return this.resolveCacheKey(ontologies).cacheKey;
  }
  async refresh(client?: Sql, ontologies?: readonly string[]) {
    return this.refreshInternal(client, ontologies);
  }
  /** Refreshes against a security_epoch just observed in an immediately preceding SQL statement (0 extra RTT on cache hit). */
  async refreshAtEpoch(knownEpoch: string | undefined, client?: Sql, ontologies?: readonly string[]) {
    return this.refreshInternal(client, ontologies, knownEpoch);
  }
  private async refreshInternal(client?: Sql, ontologies?: readonly string[], knownEpoch?: string) {
    const { requiredOntologies, explicitScope, collabPrefixes, cacheKey } = this.resolveCacheKey(ontologies);
    const cache = getAccessCache(this.db);
    const txSnapshot = this.db.transactionSecuritySnapshot(client);
    if (txSnapshot?.repeatableRead && this.lastTxRefresh
        && this.lastTxRefresh.txId === txSnapshot.id
        && this.lastTxRefresh.cacheKey === cacheKey
        && this.lastTxRefresh.generation === cache.generation
        && this.lastTxRefresh.securityVersion === txSnapshot.securityVersion) {
      this.checkRequired();
      return;
    }
    const cached = cache.entries.get(cacheKey);
    if (cached) {
      const currentEpoch = knownEpoch ?? (await this.db.query<{ epoch: string }>(
        `SELECT epoch::text AS epoch FROM ${this.db.schema}.security_epoch WHERE singleton=true`,
        [],
        client,
      )).rows[0]?.epoch;
      if (currentEpoch !== undefined && currentEpoch === cached.epoch) {
        cache.hits++;
        recordOperationEvent('access_cache_hit', {}, { log: false });
        touchAccessSnapshot(cache, cacheKey, cached);
        this.applySnapshot(cached);
        this.recordTxRefresh(client, cacheKey, cache.generation);
        this.checkRequired();
        return;
      }
      // If we are outside an uncommitted transaction, drop stale entries with old epochs.
      if (!client || client === this.db.pool) {
        if (currentEpoch !== undefined) {
          for (const [key, entry] of cache.entries) {
            if (entry.epoch !== currentEpoch) cache.entries.delete(key);
          }
        } else {
          cache.entries.delete(cacheKey);
        }
      }
    }
    cache.misses++;
    recordOperationEvent('access_cache_miss', {}, { log: false });
    const isMemberAccess = Boolean(this.principal.memberAccess);
    const activeAccountSql = `EXISTS (SELECT 1 FROM ${this.db.schema}.accounts WHERE owner=$1 AND status='active' AND approved_at IS NOT NULL AND revoked_at IS NULL)`;
    const grantSubject = isMemberAccess
      ? `subject IN ($2,$3,$4) AND ${activeAccountSql}`
      : `(subject=$1 OR subject IN (SELECT 'group:'||name FROM ${this.db.schema}.security_memberships WHERE subject=$1 AND kind='group'))`;
    const defaultGroup = 'group:' + accountGroup;
    const subjects: unknown[] = isMemberAccess
      ? [this.actorOwner, defaultGroup, 'group:' + accountActionsGroup, 'account-actions:' + this.actorOwner] : [this.actorOwner];
    // Consumer account tokens (memberAccess) must never inherit operator markings or security groups.
    const membershipsSubquery = isMemberAccess
      ? `'[]'::jsonb AS memberships`
      : `(SELECT coalesce(jsonb_agg(jsonb_build_object('kind',kind,'name',name)),'[]') FROM ${this.db.schema}.security_memberships WHERE subject=$1) AS memberships`;
    // Consumer account tokens retain active memberships ONLY for allowlisted member collaboration
    // organizations while the consumer account itself is active, approved, and unrevoked.
    const orgSubquery = isMemberAccess
      ? `CASE WHEN ${activeAccountSql} THEN ${this.db.schema}.active_organizations_for($1) ELSE '[]'::jsonb END AS organizations`
      : `${this.db.schema}.active_organizations_for($1) AS organizations`;
    subjects.push(this.principal.clientId ?? null);
    const clearanceQuery = `(SELECT clearance::text FROM ${this.db.schema}.client_clearances WHERE client_id=$${subjects.length}) AS client_clearance,
      (SELECT service_owner FROM ${this.db.schema}.on_behalf_of_clients
         WHERE client_id=$${subjects.length}) AS service_owner`;
    let queryText: string;
    if (explicitScope) {
      subjects.push(explicitScope);
      const scopeParam = '$' + subjects.length;
      queryText = `SELECT
        (SELECT epoch::text FROM ${this.db.schema}.security_epoch WHERE singleton=true) AS security_epoch,
        (pg_current_xact_id_if_assigned() IS NULL) AS cacheable,
        (SELECT coalesce(jsonb_agg(jsonb_build_object('resource',resource,'permission',permission,'subject',subject)),'[]')
          FROM ${this.db.schema}.resource_grants WHERE ${grantSubject}) AS grants,
        (SELECT coalesce(jsonb_agg(ontology||'/property/'||type||'/'||property),'[]') FROM ${this.db.schema}.property_security WHERE ontology=ANY(${scopeParam}::text[])) AS properties,
        (SELECT coalesce(jsonb_agg(jsonb_build_object('ontology',ontology,'type',type,'policy',policy)),'[]') FROM ${this.db.schema}.object_policies WHERE ontology=ANY(${scopeParam}::text[])) AS policies,
        ${membershipsSubquery},
        (SELECT coalesce(jsonb_agg(jsonb_build_object('ontology',ontology,'resource',resource,'project',project)),'[]') FROM ${this.db.schema}.ontology_resource_projects WHERE ontology=ANY(${scopeParam}::text[])) AS projects,
        ${orgSubquery}, ${clearanceQuery}`;
    } else {
      subjects.push(requiredOntologies);
      const reqParam = '$' + subjects.length;
      queryText = `WITH subject_grants AS (
          SELECT resource,permission,subject FROM ${this.db.schema}.resource_grants WHERE ${grantSubject}
        ), relevant_ontologies AS (
          SELECT DISTINCT split_part(resource,'/',1) AS ontology FROM subject_grants
          UNION SELECT unnest(${reqParam}::text[]) AS ontology
        )
        SELECT
          (SELECT epoch::text FROM ${this.db.schema}.security_epoch WHERE singleton=true) AS security_epoch,
          (pg_current_xact_id_if_assigned() IS NULL) AS cacheable,
          (SELECT coalesce(jsonb_agg(jsonb_build_object('resource',resource,'permission',permission,'subject',subject)),'[]') FROM subject_grants) AS grants,
          (SELECT coalesce(jsonb_agg(ontology||'/property/'||type||'/'||property),'[]') FROM ${this.db.schema}.property_security WHERE ontology IN (SELECT ontology FROM relevant_ontologies)) AS properties,
          (SELECT coalesce(jsonb_agg(jsonb_build_object('ontology',ontology,'type',type,'policy',policy)),'[]') FROM ${this.db.schema}.object_policies WHERE ontology IN (SELECT ontology FROM relevant_ontologies)) AS policies,
          ${membershipsSubquery},
          (SELECT coalesce(jsonb_agg(jsonb_build_object('ontology',ontology,'resource',resource,'project',project)),'[]') FROM ${this.db.schema}.ontology_resource_projects WHERE ontology IN (SELECT ontology FROM relevant_ontologies)) AS projects,
          ${orgSubquery}, ${clearanceQuery}`;
    }
    const result = await this.db.query(queryText, subjects, client);
    const row = result.rows[0]!;
    // Never remove the service bound just because its last signing key was retired.
    const service = row.service_owner && row.service_owner !== this.actorOwner && !isMemberAccess
      ? await Access.load(this.db, { owner: row.service_owner, scopes: [] }, client, explicitScope)
      : undefined;
    const grants = row.grants as (Grant & { subject: string })[];
    const grantSet = new Set(grants.filter(grant => !isMemberAccess || (grant.subject === defaultGroup
      ? accountGrantKeys.has(grantKey(grant))
      : grant.resource.startsWith(businessOntology + '/') && accountActionPermissions.has(grant.permission))).map(grantKey));
    for (const assignment of row.projects as {ontology:string;resource:string;project:string}[]) {
      for (const permission of ['view_definition','edit_definition','manage_definition']) {
        if(grantSet.has(`${permission}:${assignment.ontology}/project/${assignment.project}`)) grantSet.add(`${permission}:${assignment.resource}`);
      }
    }
    const propertySet = new Set(row.properties as string[]);
    const policyMap = new Map<string, ObjectPolicy>(row.policies.map((p: {ontology:string;type:string;policy:ObjectPolicy}) => [p.ontology+'/'+p.type,p.policy]));
    const memberships = isMemberAccess ? [] : (row.memberships as {kind:string;name:string}[]);
    const groups = Object.freeze(memberships.filter(m=>m.kind==='group').map(m=>m.name).sort()) as string[];
    const markings = Object.freeze(memberships.filter(m=>m.kind==='marking' && (!service || service.securityMarkings.includes(m.name))).map(m=>m.name).sort()) as string[];
    const security: SecurityContext = Object.freeze({ subject: this.actorOwner, groups, markings });
    const rawOrganizations = (row.organizations ?? []) as { id: string; role: OrganizationRole }[];
    const orgEntries = (isMemberAccess
      ? rawOrganizations.filter(entry => isMemberCollaborationOrganizationId(entry.id, collabPrefixes))
      : rawOrganizations
    ).map(entry => [entry.id, entry.role] as const);
    const orgMap = new Map<string, OrganizationRole>(orgEntries);
    if (service) {
      const roles: OrganizationRole[] = ['viewer', 'editor', 'admin'];
      for (const [id, role] of orgMap) {
        const other = service.organizationRole(id);
        if (!other) orgMap.delete(id);
        else if (roles.indexOf(other) < roles.indexOf(role)) orgMap.set(id, other);
      }
    }
    const sharedCatalogWriteOntologies = new Set<string>();
    if (!isMemberAccess) {
      for (const key of grantSet) {
        const colon = key.indexOf(':');
        if (colon <= 0) continue;
        const perm = key.slice(0, colon);
        if (perm === 'edit_definition' || perm === 'manage_definition' || perm === 'ingest_source') {
          const ont = key.slice(colon + 1).split('/')[0];
          if (ont && (!service || service.canWriteSharedCatalogFor(ont))) sharedCatalogWriteOntologies.add(ont);
        }
      }
    }
    const canWriteSharedCatalog = sharedCatalogWriteOntologies.size > 0;
    const snapshot: AccessSnapshot = {
      epoch: String(row.security_epoch ?? ''),
      service,
      registeredClient: Boolean(row.service_owner),
      clientClearance: row.client_clearance === null ? undefined : combineClassification(classificationSchema.parse(JSON.parse(row.client_clearance))),
      grants: grantSet,
      properties: propertySet,
      policies: policyMap,
      security,
      securityDigests: new Map(),
      organizations: orgMap,
      canWriteSharedCatalog,
      sharedCatalogWriteOntologies,
    };
    if (row.cacheable === true && snapshot.epoch) {
      storeAccessSnapshot(cache, cacheKey, snapshot);
    }
    this.applySnapshot(snapshot);
    this.recordTxRefresh(client, cacheKey, cache.generation);
    this.checkRequired();
  }
  private recordTxRefresh(client: Sql | undefined, cacheKey: string, generation: number) {
    const txSnapshot = this.db.transactionSecuritySnapshot(client);
    this.lastTxRefresh = txSnapshot?.repeatableRead
      ? { txId: txSnapshot.id, cacheKey, generation, securityVersion: txSnapshot.securityVersion }
      : undefined;
  }
  allows({ permission, resource: target, ontology, security, clientClearance, concreteProperty }: Requirement): boolean {
    if (security && security !== this.securityDigestFor(ontology)) return false;
    if (this.service && !this.service.allows({ permission, resource: target, ontology, concreteProperty })) return false;
    // A saved object read without a cap may contain data at any level. A new or
    // narrower cap cannot safely reuse those observations, even on the same owner.
    if (security && this.clientClearance && (!clientClearance || !allowsClassification(this.clientClearance, clientClearance))) return false;
    if (permission === 'view_property') {
      const sharedPrefix = `${ontology}/sharedProperty/`;
      const isSharedProp = target.startsWith(sharedPrefix);
      const spSecKey = isSharedProp ? `${ontology}/property/sharedProperty/${target.slice(sharedPrefix.length)}` : undefined;
      if (!this.properties.has(target) && (!spSecKey || !this.properties.has(spSecKey))) {
        return true;
      }
      if (isSharedProp) {
        return this.grants.has(`view_property:${target}`) || this.grants.has(`view_property:${spSecKey}`)
          || Boolean(concreteProperty && this.grants.has(`view_property:${concreteProperty}`));
      }
    }
    const permissions: Permission[] = permission === 'view_definition' ? ['view_definition', 'edit_definition', 'manage_definition']
      : permission === 'edit_definition' ? ['edit_definition', 'manage_definition'] : [permission];
    return permissions.some(p => this.grants.has(`${p}:${target}`) || permission.endsWith('_definition') && this.grants.has(`${p}:${ontology}`));
  }
  require(ontology: string, permission: Permission, target: string, data = false) {
    this.checkGrant({ ontology, permission, resource: target }, data);
  }
  requireSaved(requirement: Requirement, data = false) {
    this.checkGrant(savedGrant(requirement), data);
  }
  private checkGrant(grant: SavedGrant, data: boolean) {
    if (!this.allows(grant)) throw new PermissionDenied(`Permission required: ${grant.permission}`);
    this.recordGrant(grant, data);
  }
  private recordGrant(grant: SavedGrant, data: boolean) {
    const key = grantKey(grant) + (grant.concreteProperty === undefined ? '' : ':' + grant.concreteProperty);
    this.required.set(key, grant);
    if (data) this.recordData(key, grant);
  }
  private isIntrinsicProcessLink(model: Ontology, linkName: string): boolean {
    const link = model.links.get(linkName);
    if (!link) return false;
    return processLogTarget(model, link.from.type)?.link === linkName;
  }
  definition(model: Ontology, kind: string, name: string, data = false) {
    if (
      kind === 'link' &&
      !this.allows({ ontology: model.document.id, permission: 'view_definition', resource: resource(model.document.id, 'link', name) }) &&
      this.isIntrinsicProcessLink(model, name)
    ) {
      const link = model.links.get(name)!;
      this.require(model.document.id, 'view_definition', resource(model.document.id, 'object', link.from.type), data);
      this.require(model.document.id, 'view_definition', resource(model.document.id, 'object', link.to.type), data);
      return;
    }
    this.require(model.document.id, 'view_definition', resource(model.document.id, kind, name), data);
  }
  /**
   * Everything this principal's object and property visibility depends on besides the objects themselves: resource
   * grants, property security, object policies, security memberships, readable scopes and client cap.
   * Unlike the saved policy digest, cache keys and query snapshots must distinguish different caps.
   */
  get visibilityDigest(): string {
    return digest({
      grants: [...this.grants].sort(),
      ...(this.service && { service: this.service.visibilityDigest }),
      properties: [...this.properties].sort(),
      policies: [...this.policies].sort(),
      security: this.security,
      scopes: this.readableScopes,
      ...(this.clientClearance && { clearance: this.clientClearance }),
    });
  }
  canDefine(model: Ontology, kind: string, name: string): boolean {
    if (this.allows({ ontology: model.document.id, permission: 'view_definition', resource: resource(model.document.id, kind, name) })) {
      return true;
    }
    if (kind === 'link' && this.isIntrinsicProcessLink(model, name)) {
      const link = model.links.get(name)!;
      return this.canDefine(model, 'object', link.from.type) && this.canDefine(model, 'object', link.to.type);
    }
    return false;
  }
  private available(model: Ontology, kind: string, name: string) {
    return this.db.sandboxEnabled || !isSandboxResource(model, kind, name);
  }
  private requireAvailable(model: Ontology, kind: string, name: string) {
    if (!this.available(model, kind, name)) throw new PermissionDenied('Capability requires explicit sandbox development mode');
  }
  canRead(model: Ontology, type: string) {
    return this.available(model, 'object', type) && this.canDefine(model, 'object', type)
      && this.allows({ ontology: model.document.id, permission: 'view_objects', resource: resource(model.document.id, 'object', type) });
  }
  /**
   * The rows of the type this principal may read, as rules another query engine can evaluate: `rowSql` in structured
   * form, with the same type-level effects. Document chunks and process logs filter rows through other objects, so
   * `rowRule` leaves them to the caller unless `ownRowRule` is combined with a parent-object filter.
   */
  ownRowRule(model: Ontology, type: string): RowRule {
    this.trackSecurity(model, type);
    const definition = model.object(type);
    const staticLabel = combineClassification(model.document.classification, definition.classification);
    if (!this.canSeeModelData(staticLabel)) return { kind: 'deny' };
    this.observeClassification(staticLabel);
    const key = model.document.id + '/' + type, policy = this.policies.get(key);
    const rule: Extract<RowRule, { kind: 'rows' }> = {
      kind: 'rows',
      policy: normalizeExpression(policy?.read),
      markingsProperty: policy?.markingsProperty,
      ...(definition.classificationProperty ? { classificationProperty: definition.classificationProperty } : {}),
      tracked: this.policies.has(key) || Boolean(definition.classificationProperty) || this.hasInheritedSharedPropertyPolicy(model, type),
      markings: [...this.security.markings],
      subject: this.security.subject,
      groups: [...this.security.groups],
    };
    const clearance = this.modelClearance();
    if (clearance) {
      if (!allowsClassification(clearance, staticLabel)) return { kind: 'deny' };
      const rank = sensitivityRank[clearance.sensitivity];
      const available = Object.entries(sensitivityRank).flatMap(([label, level]) => level <= rank ? [label] : []);
      rule.clearance = { rank, compartments: [...clearance.compartments], classificationProperty: definition.classificationProperty,
        availableMarks: [...available, ...clearance.compartments.filter(name => !Object.hasOwn(sensitivityRank, name))] };
    }
    return rule;
  }
  rowRule(model: Ontology, type: string): RowRule {
    if (type === documentChunkType || processLogTarget(model, type)) {
      this.trackSecurity(model, type);
      const staticLabel = combineClassification(model.document.classification, model.object(type).classification);
      if (!this.canSeeModelData(staticLabel)) return { kind: 'deny' };
      this.observeClassification(staticLabel);
      return { kind: 'unsupported' };
    }
    return this.ownRowRule(model, type);
  }
  private sharedPropertyNames(model: Ontology, type: string, field: string): string[] {
    const names: string[] = [];
    const seen = new Set<string>();
    const withProvenance = model as Ontology & { sharedPropertyOf?: (objectType: string, prop: string) => string | undefined };
    let current = withProvenance.sharedPropertyOf?.(type, field) ?? model.objects.get(type)?.properties[field]?.sharedProperty;
    while (current && !seen.has(current)) {
      seen.add(current);
      names.push(current);
      current = model.document.sharedProperties?.find(sp => sp.apiName === current)?.sharedProperty;
    }
    return names;
  }
  private propertyPolicy(ontology: string, type: string, field: string): ObjectPolicy['read'] {
    const properties = this.policies.get(ontology + '/' + type)?.properties;
    if (!properties || typeof properties !== 'object' || !Object.hasOwn(properties, field)) return undefined;
    return normalizeExpression(properties[field]);
  }
  private hasInheritedSharedPropertyPolicy(model: Ontology, type: string): boolean {
    const sharedPolicies = this.policies.get(model.document.id + '/sharedProperty')?.properties;
    if (!sharedPolicies || typeof sharedPolicies !== 'object') return false;
    const def = model.objects.get(type);
    if (!def) return false;
    for (const field of Object.keys(def.properties)) {
      for (const sp of this.sharedPropertyNames(model, type, field)) {
        if (Object.hasOwn(sharedPolicies, sp)) return true;
      }
    }
    return false;
  }
  private propertyPoliciesFor(model: Ontology, type: string, field: string): NonNullable<ObjectPolicy['read']>[] {
    const result: NonNullable<ObjectPolicy['read']>[] = [];
    const concrete = this.propertyPolicy(model.document.id, type, field);
    if (concrete) result.push(concrete);
    for (const sp of this.sharedPropertyNames(model, type, field)) {
      const inherited = this.propertyPolicy(model.document.id, 'sharedProperty', sp);
      if (inherited) result.push(inherited);
    }
    return result;
  }
  private mergePropertyPolicies(
    model: Ontology,
    type: string,
    field: string,
  ): { representable: true; policy?: ObjectPolicy['read'] } | { representable: false } {
    const policies = this.propertyPoliciesFor(model, type, field);
    if (!policies.length) return { representable: true, policy: undefined };
    if (policies.length === 1) return { representable: true, policy: policies[0] };
    const all: NonNullable<ObjectPolicy['read']>['all'] = [];
    const multiAny: NonNullable<ObjectPolicy['read']>['any'][] = [];
    for (const expr of policies) {
      if (expr.all?.length) all.push(...expr.all);
      if (expr.any?.length === 1) all.push(expr.any[0]!);
      else if (expr.any && expr.any.length > 1) multiAny.push(expr.any);
    }
    if (multiAny.length <= 1) {
      return { representable: true, policy: { all, any: multiAny[0] ?? [] } };
    }
    return { representable: false };
  }
  private rowPolicyDigestPayload(model: Ontology, type: string): Record<string, unknown> {
    const policy = this.policies.get(model.document.id + '/' + type);
    const def = model.objects.get(type);
    const payload: Record<string, unknown> = {
      kind: 'row',
      read: canonicalPolicyExpression(policy?.read),
      markingsProperty: policy?.markingsProperty ?? null,
      classificationProperty: def?.classificationProperty ?? null,
    };
    if (type === documentChunkType && model.objects.has(documentType)) {
      payload.documentRow = this.rowPolicyDigestPayload(model, documentType);
      payload.documentExtractedText = this.propertyPolicyDigestPayload(model, documentType, 'extractedText');
    }
    const log = processLogTarget(model, type);
    if (log && model.objects.has(log.objectType)) {
      payload.processRow = this.rowPolicyDigestPayload(model, log.objectType);
      payload.processProperty = this.propertyPolicyDigestPayload(model, log.objectType, log.property);
    }
    return payload;
  }
  private propertyPolicyDigestPayload(model: Ontology, type: string, field: string): Record<string, unknown> {
    const policies = this.propertyPoliciesFor(model, type, field)
      .map(expr => canonicalPolicyExpression(expr))
      .filter((expr): expr is { all: unknown[]; any: unknown[] } => expr !== null);
    if (policies.length <= 1) {
      return {
        kind: 'property',
        policy: policies[0] ?? null,
      };
    }
    return {
      kind: 'property',
      policies: [...policies].sort((left, right) => {
        const a = jcsCanonicalJson(left);
        const b = jcsCanonicalJson(right);
        return a < b ? -1 : a > b ? 1 : 0;
      }),
    };
  }
  rowPolicySummary(model: Ontology, type: string): PolicyRuleSummary {
    const policy = this.policies.get(model.document.id + '/' + type);
    const usesMarkings = Boolean(policy?.markingsProperty) || Boolean(model.objects.get(type)?.classificationProperty);
    let summary = summarizePolicyExpression(policy?.read, usesMarkings);
    if (type === documentChunkType && model.objects.has(documentType)) {
      summary = mergePolicyRuleSummary(summary, this.rowPolicySummary(model, documentType));
      summary = mergePolicyRuleSummary(summary, this.propertyPolicySummary(model, documentType, 'extractedText'));
    }
    const log = processLogTarget(model, type);
    if (log && model.objects.has(log.objectType)) {
      summary = mergePolicyRuleSummary(summary, this.rowPolicySummary(model, log.objectType));
      summary = mergePolicyRuleSummary(summary, this.propertyPolicySummary(model, log.objectType, log.property));
    }
    return {
      ...summary,
      policyDigest: jcsDigest(this.rowPolicyDigestPayload(model, type)),
    };
  }
  propertyPolicySummary(model: Ontology, type: string, field: string): PolicyRuleSummary {
    const policies = this.propertyPoliciesFor(model, type, field);
    let summary = summarizePolicyExpression(undefined, false);
    for (const expr of policies) {
      summary = mergePolicyRuleSummary(summary, summarizePolicyExpression(expr, false));
    }
    return {
      ...summary,
      policyDigest: jcsDigest(this.propertyPolicyDigestPayload(model, type, field)),
    };
  }
  private sharedPropertyGrantAllowed(ontology: string, concreteTarget: string, sp: string, record: boolean): boolean {
    // A shared grant or an explicit override can satisfy this requirement for
    // each actor independently. Preserve both targets for deferred rechecks.
    const requirement: Requirement = {
      ontology, permission: 'view_property', resource: resource(ontology, 'sharedProperty', sp), concreteProperty: concreteTarget,
    };
    if (!this.allows(requirement)) return false;
    if (record && !this.service) {
      // Preserve the previous engine's receipt format for ordinary callers.
      const shared = { ontology, permission: 'view_property' as const, resource: requirement.resource };
      this.require(ontology, 'view_property', this.allows(shared) ? shared.resource : concreteTarget, true);
    } else if (record) {
      this.recordGrant(requirement, true);
    }
    return true;
  }
  private sharedPropertyAllowed(model: Ontology, type: string, field: string, record: boolean): boolean {
    const ontology = model.document.id;
    const concreteTarget = resource(ontology, 'property', `${type}/${field}`);
    for (const sp of this.sharedPropertyNames(model, type, field)) {
      if (!this.sharedPropertyGrantAllowed(ontology, concreteTarget, sp, record)) return false;
    }
    return true;
  }
  /** A cell's visibility as `cellRule` decides it, without recording the check. */
  cellVisibility(model: Ontology, type: string, field: string): { visible: false } | { visible: true; policy?: ObjectPolicy['read'] } {
    const classification = model.object(type).properties[field]?.classification;
    const target = resource(model.document.id, 'property', `${type}/${field}`);
    if (!this.canSeeModelData(classification) || !this.allows({ ontology: model.document.id, permission: 'view_property', resource: target })
        || !this.sharedPropertyAllowed(model, type, field, false)) return { visible: false };
    const merged = this.mergePropertyPolicies(model, type, field);
    if (!merged.representable) return { visible: false };
    return { visible: true, policy: merged.policy };
  }
  /** A cell's visibility for this principal as `cellSql` evaluates it, with the same effects. */
  cellRule(model: Ontology, type: string, field: string): { visible: false } | { visible: true; policy?: ObjectPolicy['read'] } {
    const classification = model.object(type).properties[field]?.classification;
    if (!this.canSeeModelData(classification) || !this.property(model, type, field)) return { visible: false };
    const merged = this.mergePropertyPolicies(model, type, field);
    if (!merged.representable) return { visible: false };
    this.observeClassification(classification);
    return { visible: true, policy: merged.policy };
  }
  /** Records the row dependencies the reference records for every row of a policy-bound type it reads. */
  trackRows(model: Ontology, type: string, ids: readonly string[], force = false, field?: string) {
    const key = model.object(type).primaryKey;
    for (const id of ids) this.trackRow(model, type, { [key]: id }, field, force);
  }
  /** Records the markings of rows read elsewhere, as reading each row does. */
  observeReadMarkings(markings: readonly string[]) { for (const marking of markings) this.readMarkings.add(marking); }
  /** Whether a property's cells are subject to property security, so its visibility can differ per object. */
  hasPropertySecurity(model: Ontology, type: string, property: string) {
    if (this.properties.has(`${model.document.id}/property/${type}/${property}`)) return true;
    if (this.propertyPoliciesFor(model, type, property).length > 0) return true;
    return this.sharedPropertyNames(model, type, property).some(sp => this.properties.has(`${model.document.id}/property/sharedProperty/${sp}`));
  }
  hasObjectPolicy(model: Ontology, type: string) {
    return type === documentChunkType
      || Boolean(model.object(type).classificationProperty)
      || this.policies.has(model.document.id + '/' + type)
      || this.hasInheritedSharedPropertyPolicy(model, type);
  }
  workbenchRole(ontology: string): 'admin' | 'editor' | 'member' {
    if (this.allows({ontology, resource:ontology, permission:'manage_definition'})) return 'admin';
    if (this.allows({ontology, resource:ontology, permission:'edit_definition'}) ||
        [...this.grants].some(grant => (grant.startsWith('edit_definition:'+ontology+'/project/') ||
          grant.startsWith('manage_definition:'+ontology+'/project/')) &&
          this.allows({ ontology, permission: 'edit_definition', resource: grant.slice(grant.indexOf(':') + 1) }))) return 'editor';
    return 'member';
  }
  read(model: Ontology, type: string) {
    this.requireAvailable(model, 'object', type);
    this.definition(model, 'object', type);
    this.require(model.document.id, 'view_objects', resource(model.document.id, 'object', type), true);
  }
  /** Authorizes type-level metadata reads (schema views, lineage, unbound lookups) with policy context evidence. */
  readMetadata(model: Ontology, type: string) {
    this.read(model, type);
    this.useModelData(combineClassification(model.document.classification, model.objects.get(type)?.classification));
    this.trackSecurity(model, type);
  }
  property(model: Ontology, type: string, property: string): boolean {
    const target = resource(model.document.id, 'property', `${type}/${property}`);
    if (!this.allows({ ontology: model.document.id, permission: 'view_property', resource: target })) return false;
    if (!this.sharedPropertyAllowed(model, type, property, true)) return false;
    this.require(model.document.id, 'view_property', target, true); return true;
  }
  private mergeCapturedProvenance(other: Access, throwOnOverflow: boolean): void {
    for (const [key, value] of other.data) this.recordData(key, structuredClone(value));
    for (const [key, value] of other.required) this.required.set(key, structuredClone(value));
    for (const marking of other.readMarkings) this.readMarkings.add(marking);
    this.observeClassification(other.observedClassification);
    if (other.capturedProvenanceOverflow && !this.capturedProvenanceOverflow) {
      this.capturedProvenanceOverflow = { ...other.capturedProvenanceOverflow };
    }
    let overflowToThrow: { message: string; limit: number } | undefined;
    if (this.capturedObjectReads && other.capturedObjectReads) {
      for (const [key, entry] of other.capturedObjectReads) {
        const existing = this.capturedObjectReads.get(key);
        if (!existing) {
          if (this.capturedObjectReads.size >= MAX_CAPTURED_OBJECT_READS) {
            const overflow = {
              message: `Captured object read provenance exceeds limit (${MAX_CAPTURED_OBJECT_READS})`,
              limit: MAX_CAPTURED_OBJECT_READS,
            };
            this.capturedProvenanceOverflow ??= overflow;
            overflowToThrow ??= overflow;
            break;
          }
          this.capturedObjectReads.set(key, structuredClone(entry));
        } else {
          for (const field of entry.fields) {
            if (!existing.fields.includes(field)) existing.fields.push(field);
          }
          existing.fields.sort();
          for (const marking of entry.markings) {
            if (!existing.markings.includes(marking)) existing.markings.push(marking);
          }
          existing.markings.sort();
          if (entry.classification) {
            existing.classification = combineClassification(existing.classification, entry.classification);
          }
        }
      }
    }
    if (this.capturedSetQueries && other.capturedSetQueries) {
      for (const [key, entry] of other.capturedSetQueries) {
        const existing = this.capturedSetQueries.get(key);
        if (!existing) {
          if (this.capturedSetQueries.size >= MAX_CAPTURED_SET_QUERIES) {
            const overflow = {
              message: `Captured set query provenance exceeds limit (${MAX_CAPTURED_SET_QUERIES})`,
              limit: MAX_CAPTURED_SET_QUERIES,
            };
            this.capturedProvenanceOverflow ??= overflow;
            overflowToThrow ??= overflow;
            break;
          }
          this.capturedSetQueries.set(key, structuredClone(entry));
        } else {
          existing.rowPolicy = mergePolicyRuleSummary(existing.rowPolicy, entry.rowPolicy);
          for (const field of entry.fields) {
            if (!existing.fields.includes(field)) existing.fields.push(field);
          }
          existing.fields.sort();
          for (const [field, propPolicy] of Object.entries(entry.propertyPolicies)) {
            existing.propertyPolicies[field] = mergePolicyRuleSummary(existing.propertyPolicies[field], propPolicy);
          }
        }
      }
    }
    if (throwOnOverflow) {
      if (overflowToThrow) {
        this.failProvenanceOverflow(overflowToThrow.message, overflowToThrow.limit);
      }
      if (this.capturedProvenanceOverflow) {
        this.assertProvenanceComplete();
      }
    }
  }
  adoptReads(other: Access) {
    if (other.actorOwner !== this.actorOwner || (other.principal.owner !== this.principal.owner && !this.canReadScope(other.principal.owner)))
      throw new PermissionDenied('Read context owner differs');
    this.mergeCapturedProvenance(other, true);
  }
  /**
   * Safe `finally`-path propagation of captured provenance, requirements, markings, and overflow flags
   * from a forked `Access` without throwing and masking an in-flight error.
   */
  adoptCapturedProvenance(other: Access): void {
    if (!this.capturingObjectReads) return;
    if (other.actorOwner !== this.actorOwner || (other.principal.owner !== this.principal.owner && !this.canReadScope(other.principal.owner))) {
      return;
    }
    this.mergeCapturedProvenance(other, false);
  }
  readMarkingsSnapshot(): string[] {
    return [...this.readMarkings].sort();
  }
  /** Restore the security context of persisted inputs without recomputing their frozen values. */
  async restoreReads(requirements: Requirement[], markings: string[], client?: Sql): Promise<void> {
    if (!(await this.canReturn(requirements, client))) {
      throw new PermissionDenied('Frozen input permissions changed');
    }
    if (markings.some(marking => !this.security.markings.includes(marking))) {
      throw new PermissionDenied('Frozen input markings are unavailable');
    }
    for (const requirement of requirements) {
      const key = 'restored:' + digest(requirement);
      const copy = structuredClone(requirement);
      this.recordData(key, copy);
      this.required.set(key, copy);
    }
    for (const marking of markings) this.readMarkings.add(marking);
    if (markings.length) this.observeClassification(marksClassification(markings));
  }
  private trackSecurity(model: Ontology, type: string) {
    const r: Requirement = {
      ontology: model.document.id, permission: 'view_objects', resource: resource(model.document.id, 'object', type),
      security: this.securityDigestFor(model.document.id),
      ...(this.clientClearance && { clientClearance: this.clientClearance }),
    };
    this.required.set('security:'+r.resource,r); this.recordData('security:'+r.resource,r);
  }
  private trackRow(model: Ontology, type: string, properties: Record<string, unknown>, field?: string, force = false) {
    // Virtual, immutable log rows inherit a recorded dependency on their business object.
    if (processLogTarget(model,type)) return;
    const publication = model as Ontology & { projection?: string; scenario?: string };
    const clsProp = model.object(type).classificationProperty;
    const hasSharedPolicy = this.hasInheritedSharedPropertyPolicy(model, type);
    const fieldSharedProps = field ? this.sharedPropertyNames(model, type, field) : [];
    const hasFieldSharedSec = fieldSharedProps.some(sp =>
      this.properties.has(resource(model.document.id, 'property', `sharedProperty/${sp}`)),
    );
    if (!force && !this.policies.has(model.document.id+'/'+type) && !hasSharedPolicy && !hasFieldSharedSec && !clsProp && !publication.scenario && type!=='OntologyScenario') return;
    const rawId = properties[model.object(type).primaryKey];
    const id = typeof rawId === 'number' && Number.isSafeInteger(rawId) ? String(rawId) : rawId;
    if (!publication.projection || typeof id !== 'string') throw new PermissionDenied('A published object identity is required for policy evaluation');
    const key = 'row:' + digest([model.document.id, publication.projection, publication.scenario, type, id]);
    const row: RowRequirement = {
      projection: publication.projection,
      type,
      id,
      fields: field ? [field] : [],
      ...(publication.scenario ? { scenario: publication.scenario } : {}),
      ...(clsProp ? { classificationProperty: clsProp } : {}),
      ...(field && fieldSharedProps.length ? { sharedProperties: { [field]: fieldSharedProps } } : {}),
    };
    const requirement: Requirement = { ontology: model.document.id, permission: 'view_objects', resource: resource(model.document.id, 'object', type), row };
    this.recordData(key, requirement);
  }
  private async rowsAllowed(requirements: Requirement[], client?: Sql): Promise<boolean> {
    const dependencies = requirements.filter((requirement): requirement is Requirement & { row: RowRequirement } => Boolean(requirement.row));
    if (!dependencies.length) return true;
    const scopes = this.readableScopes;
    const rows = await this.db.query(`
      WITH RECURSIVE active_lineage AS (
        SELECT current.id AS ontology, r.digest, r.prepared_from, r.projection
          FROM ${this.db.schema}.ontology current
          JOIN ${this.db.schema}.releases r ON r.digest = current.release
        UNION ALL
        SELECT al.ontology, prev.digest, prev.prepared_from, prev.projection
          FROM active_lineage al
          JOIN ${this.db.schema}.releases prev
            ON prev.digest = al.prepared_from
           AND prev.state = 'retired'
           AND prev.projection = al.projection
           AND prev.body->>'id' = al.ontology
      )
      SELECT input.ordinal,
      CASE
        WHEN input.type='OntologyScenario' THEN jsonb_build_object('id',meta.id::text,'name',meta.name,'owner',meta.owner,'state',meta.state,'release',meta.release,'revision',meta.revision,'expiresAt',to_char(meta.expires_at AT TIME ZONE 'UTC','YYYY-MM-DD"T"HH24:MI:SS.MS"Z"'),'kind',meta.kind,'description',meta.description)
        WHEN delta.found IS TRUE THEN delta.properties
        ELSE object.properties
      END AS properties,
      CASE
        WHEN input.type='OntologyScenario' THEN meta.id IS NOT NULL AND meta.kind='persisted'
          AND (
            meta.release=active.release
            OR ((meta.workflow_run_id IS NOT NULL OR jsonb_array_length(meta.reviewers) > 0)
                AND EXISTS (SELECT 1 FROM active_lineage al WHERE al.ontology = input.ontology AND al.digest = meta.release))
          )
          AND meta.expires_at>now() AND (meta.owner=$1 OR meta.owner=ANY($2::text[]) OR ((meta.readers ? $1 OR meta.reviewers ? $1) AND (meta.owner NOT LIKE 'org:%' OR meta.owner=ANY($2::text[]))))
        ELSE input.scenario IS NULL OR (scenario.id IS NOT NULL AND scenario.state='open'
          AND (
            scenario.release=active.release
            OR (scenario.kind='persisted'
                AND (scenario.workflow_run_id IS NOT NULL OR jsonb_array_length(scenario.reviewers) > 0)
                AND EXISTS (SELECT 1 FROM active_lineage al WHERE al.ontology = input.ontology AND al.digest = scenario.release))
          )
          AND scenario.expires_at>now() AND (scenario.session_id IS NULL OR (session.id IS NOT NULL AND session.closed_at IS NULL AND session.expires_at>now())))
      END AS current
      FROM jsonb_to_recordset($3::jsonb) AS input(ordinal integer,ontology text,projection text,type text,id text,scenario uuid)
      LEFT JOIN ${this.db.schema}.ontology active ON active.id=input.ontology
      LEFT JOIN ${this.db.schema}.releases current_release ON current_release.digest=active.release
      LEFT JOIN ${this.db.schema}.scenarios scenario ON scenario.id=input.scenario AND (scenario.owner=$1 OR scenario.owner=ANY($2::text[]) OR ((scenario.readers ? $1 OR scenario.reviewers ? $1) AND (scenario.owner NOT LIKE 'org:%' OR scenario.owner=ANY($2::text[]))))
      LEFT JOIN ${this.db.schema}.scenario_sessions session ON session.id=scenario.session_id
      LEFT JOIN ${this.db.schema}.scenarios meta ON input.type='OntologyScenario' AND meta.id::text=input.id
      LEFT JOIN LATERAL (
        SELECT o.properties FROM ${this.db.schema}.objects o
        WHERE o.projection=CASE WHEN input.scenario IS NULL THEN current_release.projection ELSE input.projection END
          AND o.owner=ANY($2::text[]) AND o.type=input.type AND o.id=input.id
        ORDER BY array_position($2::text[], o.owner)
        LIMIT 1
      ) object ON true
      LEFT JOIN LATERAL (
        SELECT d.properties, true AS found FROM ${this.db.schema}.scenario_objects d
        WHERE input.scenario IS NOT NULL AND d.scenario_id=input.scenario
          AND (d.owner=scenario.owner OR d.owner=ANY($2::text[]))
          AND d.type=input.type AND d.id=input.id
        ORDER BY CASE WHEN d.owner=scenario.owner THEN 0 ELSE array_position($2::text[], d.owner) END
        LIMIT 1
      ) delta ON true`,
      [this.actorOwner, scopes, JSON.stringify(dependencies.map((requirement, ordinal) => ({ ordinal, ontology:requirement.ontology, ...requirement.row })))], client);
    return rows.rows.length === dependencies.length && rows.rows.every(row => {
      const requirement = dependencies[Number(row.ordinal)]!;
      if (!row.current || !row.properties) return false;
      const policy = this.policies.get(requirement.ontology + '/' + requirement.row.type);
      if (!permits(policy?.read, row.properties, this.security)) return false;
      if (!markingsOf(policy, row.properties).every(marking => this.security.markings.includes(marking))) return false;
      const clsProp = requirement.row.classificationProperty;
      if (clsProp && row.properties[clsProp] !== undefined && row.properties[clsProp] !== null) {
        const parsedCls = classificationSchema.safeParse(row.properties[clsProp]);
        if (!parsedCls.success || !this.canSeeModelData(parsedCls.data)) return false;
      }
      return requirement.row.fields.every(field => {
        const target = resource(requirement.ontology, 'property', requirement.row.type + '/' + field);
        if (!this.allows({ ontology: requirement.ontology, permission: 'view_property', resource: target })) return false;
        if (!permits(this.propertyPolicy(requirement.ontology, requirement.row.type, field), row.properties, this.security)) return false;
        const sharedProps = requirement.row.sharedProperties?.[field] ?? [];
        for (const sp of sharedProps) {
          if (!this.sharedPropertyGrantAllowed(requirement.ontology, target, sp, false)) return false;
          if (!permits(this.propertyPolicy(requirement.ontology, 'sharedProperty', sp), row.properties, this.security)) return false;
        }
        return true;
      });
    });
  }
  rowAllowed(model: Ontology, type: string, properties: Record<string,unknown>): boolean {
    this.trackSecurity(model,type);
    const policy = this.policies.get(model.document.id+'/'+type);
    return this.canSeeModelData(this.rowClassification(model, type, properties))
      && permits(policy?.read,properties,this.security) && markingsOf(policy,properties).every(m=>this.security.markings.includes(m));
  }
  readRow(model: Ontology, type: string, properties: Record<string,unknown>, track = false) {
    this.read(model,type);
    if (!this.rowAllowed(model,type,properties)) throw new PermissionDenied('Object policy denied access');
    this.observeRowClassification(model, type, properties);
    this.trackRow(model, type, properties, undefined, track);
    for (const marking of markingsOf(this.policies.get(model.document.id+'/'+type),properties)) this.readMarkings.add(marking);
    this.recordCapturedRead(model, type, properties);
  }
  sourceRow(model: Ontology, type: string, properties: Record<string,unknown>) {
    this.read(model,type);
    if (!this.rowAllowed(model,type,properties)) throw new PermissionDenied('Source object policy denied access');
    this.trackRow(model,type,properties);
    this.recordCapturedRead(model, type, properties);
  }
  private visibleCell(model: Ontology, type: string, field: string, properties: Record<string,unknown>) {
    const classification = model.object(type).properties[field]?.classification;
    const allowed = this.canSeeModelData(classification) && this.property(model,type,field)
      && this.propertyPoliciesFor(model, type, field).every(expr => permits(expr, properties, this.security));
    if (allowed) this.observeClassification(classification);
    return allowed;
  }
  /** Checks property permission, classification, and per-row property policy on a snapshot without registering a live-row dependency. */
  snapshotCellAllowed(model: Ontology, type: string, field: string, properties: Record<string,unknown>): boolean {
    const allowed = this.visibleCell(model, type, field, properties);
    if (allowed) this.recordCapturedRead(model, type, properties, field);
    return allowed;
  }
  cell(model: Ontology, type: string, field: string, properties: Record<string,unknown>) {
    const allowed = this.visibleCell(model,type,field,properties);
    if (allowed) {
      this.trackRow(model,type,properties,field);
      this.recordCapturedRead(model, type, properties, field);
    }
    return allowed;
  }
  /** A locked historical draft snapshot has current policy dependencies, not a fictitious live row. */
  maskHistoricalSnapshot(model: Ontology, type: string, properties: Record<string,unknown>) {
    this.read(model,type);
    if (!this.rowAllowed(model,type,properties)) return null;
    this.observeRowClassification(model,type,properties);
    for (const marking of markingsOf(this.policies.get(model.document.id+'/'+type),properties)) this.readMarkings.add(marking);
    this.recordCapturedRead(model, type, properties);
    return Object.fromEntries(Object.entries(properties).filter(([field])=>model.object(type).properties[field])
      .map(([field,value])=>{
        const ok = this.visibleCell(model,type,field,properties);
        if (ok) this.recordCapturedRead(model, type, properties, field);
        return [field, ok ? value : null];
      }));
  }
  rowSql(model: Ontology, type: string, values: unknown[], column = 'properties') {
    this.trackSecurity(model,type);
    const staticLabel = combineClassification(model.document.classification, model.object(type).classification);
    if (!this.canSeeModelData(staticLabel)) return 'FALSE';
    this.observeClassification(staticLabel);
    const policy = this.policies.get(model.document.id+'/'+type);
    const clauses = [policySql(policy?.read,values,this.security,column), this.rowModelSql(model, type, values, column, policy?.markingsProperty)];
    if (policy?.markingsProperty) {
      values.push(policy.markingsProperty); const field = `${column}->$${values.length}::text`;
      const normalized = `COALESCE(NULLIF(${field},'null'::jsonb),'[]'::jsonb)`;
      values.push(JSON.stringify(this.security.markings));
      clauses.push(`(jsonb_typeof(${normalized})='array' AND ${normalized} <@ $${values.length}::jsonb)`);
    }
    if (type === documentChunkType) {
      if (!this.canRead(model, documentType)) return 'FALSE';
      this.read(model, documentType);
      const publication = model as Ontology & { projection: string; scenario?: string };
      values.push(this.readScopesForType(model, documentType), publication.projection, documentType);
      const [owners, projection, parentType] = [values.length - 2, values.length - 1, values.length];
      const policy = this.rowSql(model, documentType, values, 'version.properties');
      const readable = this.cellSql(model, documentType, 'extractedText', values, 'version.properties');
      clauses.push(`EXISTS(SELECT 1 FROM ${publication.scenario ? 'view_objects' : this.db.schema + '.objects'} version
        WHERE version.owner=ANY($${owners}::text[]) AND version.projection=$${projection} AND version.type=$${parentType}
          AND version.id=${column}->>'documentId' AND ${policy} AND ${readable})`);
    }
    const log = processLogTarget(model,type);
    if (log) {
      if (!this.canRead(model,log.objectType)) return 'FALSE';
      this.read(model,log.objectType);
      const publication = model as Ontology & { projection: string; scenario?: string };
      const bind = (value: unknown) => { values.push(value); return '$'+values.length; };
      const parentType=bind(log.objectType), owners=bind(this.readScopesForType(model, log.objectType)), projection=bind(publication.projection);
      const allowed = (snapshot: string) => `(${this.rowSql(model,log.objectType,values,snapshot)} AND ${this.cellSql(model,log.objectType,log.property,values,snapshot)})`;
      clauses.push(`EXISTS(SELECT 1 FROM ${publication.scenario?'view_objects':this.db.schema+'.objects'} process
        JOIN ${this.db.schema}.edit_history history ON history.owner=process.owner AND history.type=process.type AND history.id=process.id
        WHERE process.owner=ANY(${owners}::text[]) AND process.projection=${projection} AND process.type=${parentType}
          AND process.id=${column}->>'processId' AND history.sequence::text=${column}->>'sequence'
          AND history.release=${column}->>'release' AND ${allowed('process.properties')}
          AND (history.before_values IS NULL OR ${allowed('history.before_values')})
          AND (history.after_values IS NULL OR ${allowed('history.after_values')}))`);
    }
    return '('+clauses.join(' AND ')+')';
  }
  cellSql(model: Ontology, type: string, field: string, values: unknown[], column = 'properties') {
    const classification = model.object(type).properties[field]?.classification;
    if (!this.canSeeModelData(classification) || !this.property(model,type,field)) return 'FALSE';
    this.observeClassification(classification);
    const policies = this.propertyPoliciesFor(model, type, field);
    if (!policies.length) return '(TRUE)';
    return '(' + policies.map(expr => '(' + policySql(expr, values, this.security, column) + ')').join(' AND ') + ')';
  }
  writeRow(model: Ontology, type: string, properties: Record<string,unknown>) {
    this.readRow(model,type,properties);
    const markings = markingsOf(this.policies.get(model.document.id+'/'+type),properties);
    if ([...this.readMarkings].some(marking=>!markings.includes(marking))) throw new PermissionDenied('Output must retain input security markings');
  }
  action(model: Ontology, name: string) {
    this.requireAvailable(model, 'action', name);
    const action = model.actions.get(name);
    // Applications may expose the same review rule under a different Action name.
    if (action?.rules?.some(rule => rule.op === 'reviewScenario' && (rule.review.kind !== 'submit' || rule.review.authorizeMerge)) ||
        this.service && /^(?:[Aa]pprove|[Rr]eject|[Pp]ublish)(?:[A-Z_]|$)/.test(name)) this.requirePersonalDecision();
    this.useModelData(combineClassification(model.document.classification, action?.classification));
    if (!this.principal.memberAccess && action && isScenarioReviewAction(action)) {
      this.require(model.document.id, 'view_definition', model.document.id);
      return;
    }
    this.requireWriteScope(this.principal.owner, model.document.id);
    this.definition(model, 'action', name);
    this.require(model.document.id, 'apply_action', resource(model.document.id, 'action', name), this.principal.memberAccess);
    if (this.principal.memberAccess && accountSearchActions.has(name) && (action?.function !== accountSearchActions.get(name) ||
        action?.rules?.length || action?.effects?.length)) throw new PermissionDenied('The shared Beta query Action changed its contract');
  }
  rebindCollaborativeRequirements(requirements: Requirement[]): Requirement[] {
    return requirements.map(requirement =>
      requirement.security ? { ...requirement, security: this.securityDigestFor(requirement.ontology) } : requirement,
    );
  }
  function(model: Ontology, name: string) {
    this.requireAvailable(model, 'function', name);
    const ontology = model.document.id;
    const target = resource(ontology, 'function', name);
    const classification = combineClassification(model.document.classification, model.functions.get(name)?.classification);
    this.useModelData(classification);
    this.definition(model, 'function', name);
    this.require(ontology, 'execute_function', target);
    // Even a constant result depends on the function label. Older readers still
    // understand the execute_function grant and ignore the additive field.
    if (classification.sensitivity !== 'PUBLIC' || classification.compartments.length) {
      this.recordData('function:' + target + ':' + digest(classification), {
        ontology, resource: target, permission: 'execute_function', classification,
      });
    }
  }
  source(model: Ontology, name: string) { this.require(model.document.id, 'read_source', resource(model.document.id, 'source', name), true); }
  dispatchSource(model: Ontology, name: string) { this.require(model.document.id, 'dispatch_source', resource(model.document.id, 'source', name), true); }
  exportedClassification() { return combineClassification(internalClassification, this.observedClassification); }
  recordScenarioRead(model: Ontology, id: string, release: string) {
    const ontology = model.document.id;
    this.require(ontology, 'view_definition', ontology);
    this.recordData('scenario:' + digest([ontology, id, release]), {
      ontology, resource: ontology, permission: 'view_definition', scenario: { id, release },
    });
  }
  dataRequirements(): Requirement[] { return structuredClone([...this.data.values()]); }
  requirements(): Requirement[] { return structuredClone([...new Map([...this.required.values(), ...this.data.values()].map(item => [digest(item), item])).values()]); }
  /** Return a copy of the dependencies, preserving deleted inputs and all permission evidence. */
  private async requirementsAfterMerges(requirements: Requirement[], client?: Sql): Promise<Requirement[]> {
    const mergedViews = await this.scenarioViews(requirements, client, true);
    if (mergedViews.rows.length) requirements = [...requirements];
    for (const { ordinal } of mergedViews.rows) {
      const requirement = requirements[ordinal]!;
      requirements[ordinal] = { ...requirement, scenario: { ...requirement.scenario!, merged: true } };
    }
    const pending=requirements.flatMap((requirement,ordinal)=>requirement.row?.scenario?[{ordinal,ontology:requirement.ontology,...requirement.row}]:[]);
    if(!pending.length)return requirements;
    const merged=await this.db.query(`SELECT DISTINCT ON (input.ordinal) input.ordinal,live.projection
      FROM jsonb_to_recordset($3::jsonb) AS input(ordinal integer,ontology text,projection text,type text,id text,scenario uuid)
      JOIN ${this.db.schema}.scenarios scenario ON scenario.id=input.scenario AND (scenario.owner=$1 OR scenario.owner=ANY($2::text[]) OR ((scenario.readers ? $1 OR scenario.reviewers ? $1) AND (scenario.owner NOT LIKE 'org:%' OR scenario.owner=ANY($2::text[])))) AND scenario.state='merged'
      JOIN ${this.db.schema}.releases original ON original.digest=scenario.release AND original.projection=input.projection AND original.body->>'id'=input.ontology
      JOIN ${this.db.schema}.ontology active ON active.id=input.ontology
      JOIN ${this.db.schema}.releases live ON live.digest=active.release
      JOIN ${this.db.schema}.objects object ON object.projection=live.projection AND object.owner=ANY($2::text[]) AND object.type=input.type AND object.id=input.id
      LEFT JOIN ${this.db.schema}.scenario_objects delta ON delta.scenario_id=scenario.id AND delta.owner=ANY($2::text[]) AND (delta.owner=scenario.owner OR delta.owner=object.owner) AND delta.type=input.type AND delta.id=input.id
      WHERE input.type<>'OntologyScenario' AND (delta.id IS NULL OR delta.properties IS NOT NULL)
      ORDER BY input.ordinal, array_position($2::text[], object.owner)`,[this.actorOwner,this.readableScopes,JSON.stringify(pending)],client);
    for(const item of merged.rows){
      const requirement=requirements[Number(item.ordinal)]!;
      const {scenario:_scenario,...row}=requirement.row!;
      requirement.row={...row,projection:String(item.projection)};
    }
    return requirements;
  }
  /** Use after Action commit for final task results. Failed merges leave the original dependency intact. */
  finalDataRequirements(client?: Sql): Promise<Requirement[]> {
    return this.requirementsAfterMerges(this.dataRequirements(),client);
  }
  /** Queue effects with the same transaction that commits the scenario, so rollback also removes this copy. */
  finalRequirements(client?: Sql): Promise<Requirement[]> {
    return this.requirementsAfterMerges(this.requirements(),client);
  }
  /** Verify grant, row-policy and scenario requirements against the currently loaded snapshot after an immediate refresh. */
  async checkReturnRequirements(requirements: Requirement[], client?: Sql): Promise<boolean> {
    const evidencedResources = new Set(requirements.filter(requirement => requirement.security === this.securityDigestFor(requirement.ontology)).map(requirement => requirement.resource));
    const grantsAllowed = requirements.every(requirement => {
      if (!this.allows(requirement) || !this.canSeeModelData(requirement.classification)) return false;
      if (requirement.permission !== 'view_objects') return true;
      if (!this.allows({ ...requirement, permission: 'view_definition' })) return false;
      const prefix = requirement.ontology + '/object/';
      const type = requirement.resource.startsWith(prefix) ? requirement.resource.slice(prefix.length) : '';
      if (!this.policies.has(requirement.ontology + '/' + type) && !this.policies.has(requirement.ontology + '/sharedProperty')) return true;
      // Older cached results have no policy evidence. Require a recorded policy context before reusing them.
      return evidencedResources.has(requirement.resource);
    });
    if (!grantsAllowed || !await this.rowsAllowed(requirements, client)) return false;
    const views = await this.scenarioViews(requirements, client);
    return views.rows.length === views.expected;
  }
  async canReturn(requirements: Requirement[], client?: Sql): Promise<boolean> {
    const ontologies = [...new Set(requirements.map(requirement => requirement.ontology))];
    try { await this.refresh(client, ontologies.length ? ontologies : undefined); }
    catch (error) { if (error instanceof PermissionDenied) return false; throw error; }
    return this.checkReturnRequirements(requirements, client);
  }
  private async scenarioViews(requirements: Requirement[], client?: Sql, checkMerged = false) {
    const views = requirements.flatMap((requirement, ordinal) => requirement.scenario
      ? [{ ordinal, ontology: requirement.ontology, ...requirement.scenario, state: checkMerged || requirement.scenario.merged ? 'merged' : 'open' }]
      : []);
    if (!views.length) return { expected: 0, rows: [] };
    const available = await this.db.query<{ ordinal: number }>(`
      WITH RECURSIVE active_lineage AS (
        SELECT current.id AS ontology, r.digest, r.prepared_from, r.projection
          FROM ${this.db.schema}.ontology current
          JOIN ${this.db.schema}.releases r ON r.digest = current.release
        UNION ALL
        SELECT al.ontology, prev.digest, prev.prepared_from, prev.projection
          FROM active_lineage al
          JOIN ${this.db.schema}.releases prev
            ON prev.digest = al.prepared_from
           AND prev.state = 'retired'
           AND prev.projection = al.projection
           AND prev.body->>'id' = al.ontology
      )
      SELECT input.ordinal FROM jsonb_to_recordset($3::jsonb) AS input(ordinal integer, id uuid, release text, ontology text, state text)
      JOIN ${this.db.schema}.ontology current ON current.id=input.ontology
      JOIN ${this.db.schema}.scenarios scenario ON scenario.id=input.id AND (scenario.owner=$1 OR scenario.owner=ANY($2::text[]) OR ((scenario.readers ? $1 OR scenario.reviewers ? $1) AND (scenario.owner NOT LIKE 'org:%' OR scenario.owner=ANY($2::text[]))))
      LEFT JOIN ${this.db.schema}.scenario_sessions session ON session.id=scenario.session_id AND session.owner=scenario.owner
      WHERE (
        (scenario.release = input.release AND current.release = input.release)
        OR (
          scenario.kind = 'persisted'
          AND (scenario.workflow_run_id IS NOT NULL OR jsonb_array_length(scenario.reviewers) > 0)
          AND (scenario.release = input.release OR current.release = input.release)
          AND EXISTS (SELECT 1 FROM active_lineage al WHERE al.ontology = input.ontology AND al.digest = scenario.release)
          AND EXISTS (SELECT 1 FROM active_lineage al WHERE al.ontology = input.ontology AND al.digest = input.release)
        )
      )
      AND scenario.state=input.state AND (input.state='merged' OR (scenario.expires_at>now()
        AND (scenario.session_id IS NULL OR (session.closed_at IS NULL AND session.expires_at>now()))))`,
      [this.actorOwner, this.readableScopes, JSON.stringify(views)], client);
    return { expected: views.length, rows: available.rows };
  }
  describe(model: Ontology, executable = false, include = (_kind: string, _name: string) => true) {
    const document = structuredClone(model.resolvedDocument);
    const definitionAdministration = !executable && this.allows({
      ontology: model.document.id, resource: model.document.id, permission: 'edit_definition',
    });
    const visibleInCatalogue = (kind: string, name: string) =>
      definitionAdministration || this.available(model, kind, name);
    const limited = Boolean(this.modelClearance());
    const enforceCbac = !definitionAdministration || limited;
    // Full definition administration bypasses property projection.
    if (!enforceCbac) Access.unmeasuredRead();
    const modelVisible = (item: { classification?: Classification }) => {
      if (!enforceCbac) return true;
      if (!this.canSeeModelData(item.classification)) return false;
      if (limited) this.observeClassification(item.classification);
      else this.observeRequestClassification(item.classification);
      return true;
    };
    // The ID, version and definition digest survive even an empty catalogue.
    this.observeRequestClassification(model.document.classification);
    const ontologyVisible = modelVisible({ classification: model.document.classification });
    document.objectTypes = ontologyVisible ? document.objectTypes.filter(type => include('object', type.apiName) && visibleInCatalogue('object', type.apiName) &&
      this.canDefine(model, 'object', type.apiName) && (!this.principal.memberAccess || !executable || this.canRead(model, type.apiName)) && modelVisible(type)) : [];
    document.interfaceTypes = ontologyVisible ? document.interfaceTypes.filter(type => include('interface', type.apiName) && this.canDefine(model, 'interface', type.apiName) && modelVisible(type)) : [];
    if (enforceCbac) {
      for (const type of [...document.objectTypes, ...document.interfaceTypes])
        type.properties = Object.fromEntries(Object.entries(type.properties).filter(([, property]) => modelVisible(property)));
    }
    let objects = new Set(document.objectTypes.map(type => type.apiName));
    const interfaces = new Set(document.interfaceTypes.map(type => type.apiName));
    document.linkTypes = ontologyVisible ? document.linkTypes.filter(link => include('link', link.apiName) && this.canDefine(model, 'link', link.apiName) && objects.has(link.from.type) && objects.has(link.to.type) && modelVisible(link)) : [];
    if (enforceCbac) {
      for (const link of document.linkTypes) {
        if (link.properties) {
          link.properties = Object.fromEntries(Object.entries(link.properties).filter(([, property]) => modelVisible(property)));
        }
      }
    }
    // Filter out ProcessLog objectTypes whose tracked business object, state property, or `process` link was filtered out.
    const preliminaryObjects = new Map(document.objectTypes.map(type => [type.apiName, type]));
    const preliminaryLinks = new Set(document.linkTypes.map(link => link.apiName));
    document.objectTypes = document.objectTypes.filter(type => {
      const logTarget = processLogTarget(model, type.apiName);
      if (!logTarget) return true;
      return Boolean(
        preliminaryObjects.get(logTarget.objectType)?.properties[logTarget.property] &&
        preliminaryLinks.has(logTarget.link),
      );
    });
    objects = new Set(document.objectTypes.map(type => type.apiName));
    document.linkTypes = document.linkTypes.filter(link => objects.has(link.from.type) && objects.has(link.to.type));
    document.functionTypes = ontologyVisible ? document.functionTypes.filter(fn => include('function', fn.apiName) && visibleInCatalogue('function', fn.apiName) && this.canDefine(model, 'function', fn.apiName) && (!executable || this.allows({ ontology: model.document.id, permission: 'execute_function', resource: resource(model.document.id, 'function', fn.apiName) })) && modelVisible(fn)) : [];
    const functions = new Set(document.functionTypes.map(fn => fn.apiName));
    const webhookVisible = (action: typeof document.actionTypes[number]) => (action.effects ?? []).every(effect => {
      if (!('webhook' in effect)) return true;
      const { source, function: formatter } = effect.webhook;
      return (!formatter || functions.has(formatter)) && (!executable || ('scenario' in model && Boolean(model.scenario)) || this.allows({
        ontology: model.document.id, permission: 'dispatch_source', resource: resource(model.document.id, 'source', source),
      }));
    });
    document.actionTypes = ontologyVisible ? document.actionTypes.filter(action => include('action', action.apiName) && visibleInCatalogue('action', action.apiName) && this.canDefine(model, 'action', action.apiName) && (!executable || !this.principal.memberAccess && isScenarioReviewAction(action) || this.allows({ ontology: model.document.id, permission: 'apply_action', resource: resource(model.document.id, 'action', action.apiName) })) && (!action.function || functions.has(action.function)) && Object.values(action.objectParameters).every(type => objects.has(type) || interfaces.has(type)) && Object.values(action.objectListParameters ?? {}).every(type => objects.has(type) || interfaces.has(type)) && webhookVisible(action) && modelVisible(action)) : [];
    const actions = new Set(document.actionTypes.map(action => action.apiName));
    document.dataSources = ontologyVisible ? document.dataSources.filter(source => include('datasource', source.apiName) && this.canDefine(model, 'datasource', source.apiName) && objects.has(source.objectType) && functions.has(source.function) && modelVisible(source)) : [];
    if (enforceCbac) {
      const visibleObjects = new Map(document.objectTypes.map(type => [type.apiName, type]));
      for (const source of document.dataSources) {
        const fields = visibleObjects.get(source.objectType)!.properties;
        source.properties = Object.fromEntries(Object.entries(source.properties).filter(([name]) => Object.hasOwn(fields, name)));
      }
    }
    const visibleProcessObjects = new Map(document.objectTypes.map(type => [type.apiName, type]));
    const visibleLinks = new Set(document.linkTypes.map(link => link.apiName));
    const survivingProcesses = new Set<string>();
    for (const type of document.objectTypes) {
      if (!type.machinery) continue;
      const process = processLogTarget(model, type.apiName)!;
      if (!this.canRead(model, process.type) || !this.canRead(model, process.objectType)
          || !visibleProcessObjects.get(process.objectType)?.properties[process.property]
          || !this.property(model, process.objectType, process.property)
          || !visibleLinks.has(process.link)) {
        delete type.machinery;
      } else {
        survivingProcesses.add(type.apiName);
      }
    }
    for (const type of document.objectTypes) {
      if (type.machinery) {
        const process = processLogTarget(model, type.apiName)!;
        const targetProps = visibleProcessObjects.get(process.objectType)?.properties ?? {};
        const dedupedTransitions: typeof type.machinery.transitions = [];
        const seenTransitionKeys = new Set<string>();
        for (const edge of type.machinery.transitions) {
          if (edge.action && !actions.has(edge.action)) {
            delete edge.action;
            delete edge.execution;
          }
          if (edge.from === edge.to && !edge.action) continue;
          const transitionKey = JSON.stringify([edge.from, edge.to, edge.action ?? null]);
          if (seenTransitionKeys.has(transitionKey)) continue;
          seenTransitionKeys.add(transitionKey);
          if (edge.execution) {
            if (!edge.action) {
              delete edge.execution;
            } else {
              const hiddenParam = Object.values(edge.execution.parameters ?? {}).some(
                prop => !Object.hasOwn(targetProps, prop) || !this.property(model, process.objectType, prop),
              );
              if (hiddenParam) {
                delete edge.execution;
              } else if (edge.execution.requires) {
                edge.execution.requires = edge.execution.requires.filter(condition => {
                  if (!objects.has(condition.process) || !survivingProcesses.has(condition.process)) return false;
                  if (!condition.link) return true;
                  const nav = model.navigation(process.objectType, condition.link);
                  return visibleLinks.has(nav.link) && objects.has(nav.target) && this.canRead(model, nav.target);
                });
                if (!edge.execution.requires.length) delete edge.execution.requires;
              }
            }
          }
          dedupedTransitions.push(edge);
        }
        type.machinery.transitions = dedupedTransitions;
        if (type.machinery.parallel) {
          type.machinery.parallel = type.machinery.parallel.filter(
            other => objects.has(other) && survivingProcesses.has(other),
          );
          if (!type.machinery.parallel.length) delete type.machinery.parallel;
        }
        type.machinery.subprocesses = type.machinery.subprocesses?.filter(child => {
          const target = model.navigation(process.objectType, child.link);
          return objects.has(child.process) && survivingProcesses.has(child.process) && this.canRead(model, child.process)
            && this.canRead(model, target.target) && visibleLinks.has(target.link);
        });
        if (type.machinery.metrics) {
          for (const key of ['node', 'edge'] as const) {
            const metric = type.machinery.metrics[key];
            if (metric && metric.aggregation.op !== 'count') {
              const prop = metric.aggregation.property;
              if (!Object.hasOwn(targetProps, prop) || !this.property(model, process.objectType, prop)) {
                delete type.machinery.metrics[key];
              }
            }
          }
          if (!type.machinery.metrics.node && !type.machinery.metrics.edge) delete type.machinery.metrics;
        }
      }
      type.interfaces = Object.fromEntries(Object.entries(type.interfaces).filter(([name]) => interfaces.has(name)));
      for (const mapping of Object.values(type.interfaces)) mapping.actions = Object.fromEntries(Object.entries(mapping.actions).filter(([, action]) => actions.has(action.action)));
      if (enforceCbac) {
        for (const [name, mapping] of Object.entries(type.interfaces)) {
          const iface = document.interfaceTypes.find(item => item.apiName === name)!;
          mapping.properties = Object.fromEntries(Object.entries(mapping.properties)
            .filter(([property, mapped]) => Object.hasOwn(iface.properties, property) && Object.hasOwn(type.properties, mapped)));
          const links = new Set(document.linkTypes.flatMap(link => [
            ...(link.from.type === type.apiName ? [link.from.name] : []),
            ...(link.to.type === type.apiName ? [link.to.name] : []),
          ]));
          mapping.links = Object.fromEntries(Object.entries(mapping.links).filter(([, mapped]) => links.has(mapped)));
        }
      }
    }
    for (const type of document.interfaceTypes) {
      if (enforceCbac) type.optionalProperties = type.optionalProperties.filter(name => Object.hasOwn(type.properties, name));
      type.links = Object.fromEntries(Object.entries(type.links).filter(([, link]) => objects.has(link.target) || interfaces.has(link.target)));
      type.actions = Object.fromEntries(Object.entries(type.actions).filter(([name]) => document.objectTypes.some(object => object.interfaces[type.apiName]?.actions[name])));
    }
    document.sharedProperties=ontologyVisible ? document.sharedProperties?.filter(item => include('sharedProperty', item.apiName) && this.canDefine(model, 'sharedProperty', item.apiName) && modelVisible(item)) : [];
    document.valueTypes=ontologyVisible ? document.valueTypes?.filter(item => include('valueType', item.apiName+'@'+item.version) && this.canDefine(model, 'valueType', item.apiName+'@'+item.version) && modelVisible(item)) : [];
    document.structTypes=ontologyVisible ? document.structTypes?.filter(item => include('struct', item.apiName) && this.canDefine(model, 'struct', item.apiName) && modelVisible(item)) : [];
    document.typeGroups=document.typeGroups?.filter(item => include('group', item.apiName) && this.canDefine(model, 'group', item.apiName)).map(item=>({...item,objectTypes:item.objectTypes.filter(type=>objects.has(type))}));
    const sources = new Set(document.dataSources.map(source => source.apiName));
    if (document.decisionPolicies) {
      document.decisionPolicies = document.decisionPolicies.filter(policy => {
        if (!include('decisionPolicy', policy.apiName) || !this.canDefine(model, 'decisionPolicy', policy.apiName)) return false;
        if (!definitionAdministration && policy.sandboxOnly && !this.db.sandboxEnabled) return false;
        if (!objects.has(policy.decisionType) || !objects.has(policy.observationType)) return false;
        if (executable && (!this.canRead(model, policy.decisionType) || !this.canRead(model, policy.observationType))) return false;
        if (!interfaces.has(decisionRecordInterfaceName) || !interfaces.has(decisionOutcomeObservationInterfaceName)) return false;
        if (!visibleProcessObjects.get(policy.decisionType)?.interfaces[decisionRecordInterfaceName]) return false;
        if (!visibleProcessObjects.get(policy.observationType)?.interfaces[decisionOutcomeObservationInterfaceName]) return false;
        const obsNav = model.navigation(policy.decisionType, policy.observationLink);
        if (!visibleLinks.has(obsNav.link)) return false;
        if (policy.adoptedFromLink) {
          const adoptedNav = model.navigation(policy.decisionType, policy.adoptedFromLink);
          if (!visibleLinks.has(adoptedNav.link)) return false;
        }
        if (!functions.has(policy.matchFunction)) return false;
        if (policy.evaluateOutcomeFunction && !functions.has(policy.evaluateOutcomeFunction)) return false;
        if (policy.observationSource && !sources.has(policy.observationSource)) return false;
        if (policy.autoObserve && (!objects.has(policy.autoObserve.process) || !survivingProcesses.has(policy.autoObserve.process))) return false;
        return true;
      });
    }
    document.agentProfiles = document.agentProfiles?.filter(profile =>
      include('agentProfile', profile.apiName) && this.canDefine(model, 'agentProfile', profile.apiName))
      .map(profile => ({
        ...profile,
        objects: profile.objects?.filter(name => objects.has(name)),
        interfaces: profile.interfaces?.filter(name => interfaces.has(name)),
        links: profile.links?.filter(name => visibleLinks.has(name)),
        actions: profile.actions?.filter(name => actions.has(name)),
        functions: profile.functions?.filter(name => functions.has(name)),
        sources: profile.sources?.filter(name => sources.has(name)),
        instructions: profile.instructions?.filter(hint =>
          (!hint.action || actions.has(hint.action)) && (!hint.function || functions.has(hint.function))),
      }));
    delete document.imports;
    return document;
  }
}

/** Administrative configuration, run using the existing database administration role. */
export async function setGrants(db: Database, subject: string, grants: Grant[], client?: Sql) {
  z.string().min(1).max(200).parse(subject); grants = z.array(grantSchema).parse(grants);
  const write = async (client: Sql) => {
    await db.query(`DELETE FROM ${db.schema}.resource_grants WHERE subject=$1`, [subject], client);
    await db.query(`INSERT INTO ${db.schema}.resource_grants(subject,resource,permission) SELECT $1,resource,permission FROM jsonb_to_recordset($2::jsonb) AS g(resource text,permission text) ON CONFLICT DO NOTHING`, [subject, JSON.stringify(grants)], client);
  };
  if (client) await write(client); else await db.transaction(write);
}

export function businessGrants(model: Ontology, sandboxEnabled = false): Grant[] {
  const available = (kind: string) => (item: { apiName: string }) => sandboxEnabled || !isSandboxResource(model, kind, item.apiName);
  const functions = model.resolvedDocument.functionTypes.filter(available('function'));
  return [{ resource: model.document.id, permission: 'view_definition' },
    ...model.resolvedDocument.objectTypes.filter(available('object')).map(type => ({ resource: resource(model.document.id, 'object', type.apiName), permission: 'view_objects' as const })),
    ...functions.map(fn => ({ resource: resource(model.document.id, 'function', fn.apiName), permission: 'execute_function' as const })),
    ...model.resolvedDocument.actionTypes.filter(available('action')).map(action => ({ resource: resource(model.document.id, 'action', action.apiName), permission: 'apply_action' as const })),
    ...[...new Set(functions.flatMap(fn => fn.source ? [fn.source] : []))].map(name => ({ resource: resource(model.document.id, 'source', name), permission: 'read_source' as const })),
  ];
}
/** Replace legacy group grants with the fixed subset supported by this release. */
export async function syncAccountGrants(db: Database, model: Ontology, client?: Sql): Promise<void> {
  if (model.document.id !== businessOntology) throw new Error('Expected the published business Ontology');
  await setGrants(db, 'group:' + accountGroup, businessGrants(model).filter(grant => accountGrantKeys.has(grantKey(grant))), client);
}

export async function syncAccountGrantsAfterActivation(db: Database, activated: Ontology): Promise<void> {
  if (activated.document.id === businessOntology) await syncAccountGrants(db, activated);
}
