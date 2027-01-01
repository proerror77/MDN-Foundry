import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied } from '../../core/identity.js';
import { combineClassification, type Classification } from '../../ontology/classification.js';
import { documentChunkType, documentType } from '../../ontology/documents.js';
import type { Ontology } from '../../ontology/model.js';
import { geopointFormat, type Crs, type GeoPolygonInput } from '../../ontology/geospatial.js';
import { processLogTarget } from '../../ontology/process-definition.js';
import { valueKinds } from '../../ontology/property-path.js';
import {
  isDerivedFilterPredicate,
  type DerivedExpression,
  type DerivedFilterPredicate,
  type ObjectRef,
} from '../../ontology/schema.js';
import type { Access, RowRule } from '../access.js';
import type { aggregateSetSchema, setExpressionSchema } from '../object-sets.js';
import type { Objects } from '../objects.js';
import { queryFields, querySchema } from '../query-contract.js';
import { predicateFields, type Predicate } from '../query-filter.js';
import { scenarioMetadataType } from '../../ontology/scenario-definition.js';
import { isSharedScopeOwner, ORG_SCOPE_PREFIX, SHARED_PUBLIC_SCOPE } from '../organizations.js';
import type { ObjectPolicy } from '../security.js';
import { isNumeric, supportsStoredPredicate } from '../stored-query.js';

/**
 * Semantic planning for the Ontology query kernel (route C).
 *
 * The planner compiles an Object Set expression into a kernel plan only when every part has a proven equivalent, and
 * otherwise returns `undefined` so the caller uses the reference implementation. Row security comes from the reference
 * rules themselves (`Access.rowRule`, `Access.cellRule`): object policies, markings and a model clearance become row
 * predicates on every table the plan reads, and property security masks the cells predicates and aggregations see.
 * Access checks the reference would make are made here first; a check that would fail also yields `undefined`, so the
 * reference reports its own error.
 *
 * The kernel reports every row the reference reads, so the client records the same row classifications, markings and
 * row dependencies:
 * - the members of every node, and every readable row of a type whose filter reads derived values;
 * - each traversal step's targets;
 * - the objects the derived properties of those rows reach.
 * Type-level checks are made while planning, also for inputs that turn out to be empty, where the reference may skip
 * them; the kernel path then records at least what the reference records.
 */

export type KernelKind = 'string' | 'integer' | 'number' | 'boolean' | 'strings' | 'geopoint';
type Scalar = string | number | boolean | null;
export type KernelPredicate =
  | { op: 'all' | 'any'; predicates: KernelPredicate[] }
  | { op: 'not'; predicate: KernelPredicate }
  | { op: 'const'; value: boolean }
  | { op: 'eq' | 'ne'; column: string; value: Scalar }
  | { op: 'gt' | 'gte' | 'lt' | 'lte'; column: string; value: number | string }
  | { op: 'in'; column: string; values: Scalar[] }
  | { op: 'contains'; column: string; value: string }
  /** Every element of a string list is one of `values`; a missing list is empty. */
  | { op: 'subset'; column: string; values: string[] }
  /** A string list holds at least one of `values`. */
  | { op: 'hasAny'; column: string; values: string[] }
  /** Pure-Rust spatial engine predicates in DataFusion kernel (Protocol >= 4). */
  | { op: 'withinBBox'; column: string; crs: Crs; minLat: number; minLng: number; maxLat: number; maxLng: number }
  | { op: 'withinDistanceMeters'; column: string; crs: Crs; lat: number; lng: number; meters: number }
  | { op: 'withinPolygon'; column: string; crs: Crs; polygon: GeoPolygonInput }
  /** Pure-Rust full-text predicates in DataFusion kernel (Protocol >= 4). */
  | { op: 'fullText'; column: string; value: string; match?: 'all' | 'any' }
  | { op: 'phrase'; column: string; value: string }
  | { op: 'prefix'; column: string; value: string };
/** `candidates`: the filter reads derived values, so the reference reads every candidate before it filters. */
export type KernelMove = { source: string; link: string; forward: boolean; target: string; filter?: KernelPredicate; candidates?: true };
export type KernelSet =
  | { op: 'empty' }
  | { op: 'scan'; type: string; filter?: KernelPredicate; candidates?: true }
  /** `enrich: false` for the source of a relationship query, which the reference reads without derived values. */
  | { op: 'refs'; refs: ObjectRef[]; enrich?: false }
  | { op: 'union' | 'intersect'; sets: KernelSet[] }
  | { op: 'except'; left: KernelSet; right: KernelSet }
  | { op: 'traverse'; set: KernelSet; steps: KernelMove[][] }
  | { op: 'boundedTraverse'; set: KernelSet; steps: KernelMove[][]; limit: number };
/** One step of a derived relationship path; a link whose label the principal may not see reaches nothing. */
export type KernelStep = { link: string; forward: boolean; target: string; visible?: false };
/** A derived value as the kernel computes it; see `kernel/src/derived.rs`. */
export type KernelDerived =
  | { op: 'literal'; value: number }
  | { op: 'scalarLiteral'; kind?: Exclude<KernelKind, 'strings' | 'geopoint'>; value: string | boolean | null }
  | { op: 'field'; column: string; hidden?: boolean; policy?: KernelPredicate }
  | { op: 'derived'; column: string }
  | { op: 'arith'; kind: 'add' | 'subtract' | 'multiply' | 'divide'; left: KernelDerived; right: KernelDerived }
  | { op: 'coalesce'; kind: Exclude<KernelKind, 'strings' | 'geopoint'>; value: KernelDerived; fallback: KernelDerived }
  | { op: 'compare'; comparator: 'eq' | 'ne' | 'gt' | 'gte' | 'lt' | 'lte'; numeric: boolean; left: KernelDerived; right: KernelDerived }
  | { op: 'case'; kind: Exclude<KernelKind, 'strings' | 'geopoint'>; branches: { when: KernelDerived; then: KernelDerived }[]; elseExpr: KernelDerived }
  | { op: 'linked'; steps: KernelStep[]; aggregate: string; value?: KernelDerived; filter?: KernelPredicate };
const bounds = ['minimum', 'maximum', 'exclusiveMinimum', 'exclusiveMaximum'] as const;
/** A derived column with the numeric bounds of its property schema, which the reference validates each value against. */
export type KernelDerivedSpec = { column: string; kind: Exclude<KernelKind, 'strings'>; expr: KernelDerived; hidden?: true; policy?: KernelPredicate }
  & Partial<Record<typeof bounds[number], number>>;
/** A visible stored property carrying a classification label, with an optional row-dependent cell policy. */
export type KernelClassifiedField = { name: string; policy?: KernelPredicate };
/** Parent-object visibility semi-join for linked-security types (`BusinessDocumentChunk`, `ProcessLog`). */
export type KernelParentFilter = { keyColumn: string; parentType: string; parentPredicate?: KernelPredicate };
/** How the kernel reports each type the plan reads: the rows to record for policy-bound types, markings and classified fields read. */
export type KernelMember = { type: string; track: boolean; markings?: string; classifiedFields?: KernelClassifiedField[] };
export type KernelPlan = {
  set: KernelSet; types: Set<string>;
  /** The row predicate the kernel applies to every read of each type. */
  rows: Record<string, KernelPredicate>;
  members: Map<string, KernelMember>;
  /** The derived columns each type's reads carry. */
  derived: Record<string, KernelDerivedSpec[]>;
  /** Parent-object semi-join filters for `BusinessDocumentChunk` and `ProcessLog`. */
  parentFilters: Record<string, KernelParentFilter>;
  /** Client-side metadata mapping each parent-filtered child type to its parent type and checked cell field. */
  parentFields: Map<string, { parentType: string; field: string }>;
  /**
   * The derived properties of each type whose rows the reference reads with their derived values. The reference checks
   * their visibility for each such row it reads, so the client records the checks where the kernel read such rows.
   */
  enriched: Map<string, string[]>;
  /** Per-type scope overrides when an ObjectType declares `scope` (`'owner'`, `'organization'`, or `'shared'`). */
  typeScopes?: Record<string, string[]>;
};
export type PlanOptions = { protocol?: number; hydrateClassified?: boolean | Set<string>; skipEnrich?: boolean;
  boundCandidates?: boolean; baseScopes?: readonly string[] };
/** The planning state of each plan, which an aggregation over the plan extends. */
const scopes = new WeakMap<KernelPlan, Scope>();

type SetExpression = z.output<typeof setExpressionSchema>;
type AggregateInput = z.output<typeof aggregateSetSchema>;
type Expression = NonNullable<ObjectPolicy['read']>;

/** The kernel column kind of a stored property, or undefined when its values are not one kernel kind. */
export function columnKind(model: Ontology, type: string, property: string): KernelKind | undefined {
  const definition = model.object(type).properties[property];
  if (!definition || definition.derived) return undefined;
  if (definition.schema.format === geopointFormat) return 'geopoint';
  const kinds = new Set(valueKinds(definition.schema).filter(kind => kind !== 'null'));
  if (!kinds.size) return undefined;
  if ([...kinds].every(kind => kind === 'string')) return 'string';
  if ([...kinds].every(kind => kind === 'boolean')) return 'boolean';
  if ([...kinds].every(kind => kind === 'integer')) return 'integer';
  if ([...kinds].every(kind => kind === 'integer' || kind === 'number')) return 'number';
  const items = (definition.schema as { items?: Record<string, unknown> }).items;
  if ([...kinds].every(kind => kind === 'array') && items && valueKinds(items).filter(kind => kind !== 'null').every(kind => kind === 'string'))
    return 'strings';
  return undefined;
}

/** The columns the kernel loads for a type. */
export function loadedColumns(model: Ontology, type: string) {
  return Object.keys(model.object(type).properties).flatMap(name => {
    const kind = columnKind(model, type, name);
    return kind ? [{ name, kind }] : [];
  });
}

/** Whether a literal can equal a stored value of the kind; null matches a missing or null value of any kind. */
const matchesKind = (kind: KernelKind, value: Scalar) => value === null || (kind === 'string' ? typeof value === 'string'
  : kind === 'boolean' ? typeof value === 'boolean' : kind === 'strings' || kind === 'geopoint' ? false : typeof value === 'number' && Number.isFinite(value));
const constant = (value: boolean): KernelPredicate => ({ op: 'const', value });
const conjunction = (parts: KernelPredicate[]): KernelPredicate | undefined =>
  parts.length === 0 ? undefined : parts.length === 1 ? parts[0] : { op: 'all', predicates: parts };

/**
 * The local field behind a view's field on a concrete type: the field itself on its own type, the property an Interface
 * maps it to, or undefined where the type does not map it, so the field reads as null.
 */
const localField = (model: Ontology, type: string, view: string, field: string) => view === type ? field : model.propertyName(type, view, field);
/** Whether the reference can show an object of `type` in `view`. */
export const showsType = (model: Ontology, view: string, type: string) => type === view || model.interfaces.has(view) && model.implements(type, view);
/** Errors the reference reports itself; the planner then leaves the set to it. */
const referenceError = (error: unknown) => error instanceof PermissionDenied || error instanceof NotFound || error instanceof InvalidInput || error instanceof Conflict;

function canSeeClassification(access: Access, label?: Classification): boolean {
  if (!label) return true;
  if (label.compartments.some(tag => !access.securityMarkings.includes(tag))) return false;
  return access.canSeeModelData(label);
}

/** Effective readable scopes for one concrete ObjectType; mirrors `Objects.scopesForType`. */
function scopesForType(model: Ontology, baseScopes: readonly string[], type: string): string[] {
  const objectScope = model.objects.get(type)?.scope;
  if (objectScope === 'owner') return baseScopes.filter(scope => !isSharedScopeOwner(scope));
  if (objectScope === 'organization') return baseScopes.filter(scope => scope.startsWith(ORG_SCOPE_PREFIX));
  if (objectScope === 'shared') return baseScopes.filter(scope => scope === SHARED_PUBLIC_SCOPE);
  return [...baseScopes];
}

/** The compiled access of each type the plan reads, made once per type in the planner's order of reads. */
class Scope {
  readonly rows: Record<string, KernelPredicate> = {};
  readonly members = new Map<string, KernelMember>();
  readonly derived: Record<string, KernelDerivedSpec[]> = {};
  readonly parentFilters: Record<string, KernelParentFilter> = {};
  readonly parentFields = new Map<string, { parentType: string; field: string }>();
  readonly typeScopes: Record<string, string[]> = {};
  private readonly compiling = new Set<string>();
  readonly enriched = new Map<string, string[]>();
  private readonly rules = new Map<string, RowRule>();
  readonly protocol: number;
  readonly boundCandidates: boolean;
  private readonly hydrateClassified: boolean | Set<string>;
  private readonly skipEnrich: boolean;
  private readonly baseScopes: readonly string[];
  constructor(readonly model: Ontology, readonly access: Access, private readonly completePageType?: string, options?: PlanOptions) {
    this.protocol = options?.protocol ?? 2;
    this.boundCandidates = options?.boundCandidates ?? false;
    this.hydrateClassified = options?.hydrateClassified ?? true;
    this.skipEnrich = options?.skipEnrich ?? false;
    this.baseScopes = options?.baseScopes ?? access.readableScopes;
  }
  registerTypeScopes(type: string) {
    if (this.typeScopes[type] !== undefined) return;
    if (!this.model.objects.get(type)?.scope) return;
    this.typeScopes[type] = scopesForType(this.model, this.baseScopes, type);
  }
  /** When an endpoint type can reside in multiple organization scopes, let PostgreSQL enforce stored link `from_scope`/`to_scope`. */
  hasAmbiguousLinkEndpoint(type: string): boolean {
    const objectScope = this.model.objects.get(type)?.scope;
    if (objectScope === 'owner' || objectScope === 'shared') return false;
    return this.baseScopes.filter(scope => scope.startsWith(ORG_SCOPE_PREFIX)).length > 1;
  }
  private shouldHydrateClassified(type: string) {
    return this.protocol >= 3 && (this.hydrateClassified === true || this.hydrateClassified instanceof Set && this.hydrateClassified.has(type));
  }
  private isCellVisible(type: string, field: string, record = false): { visible: false } | { visible: true; policy?: ObjectPolicy['read'] } {
    const label = this.model.object(type).properties[field]?.classification;
    if (!canSeeClassification(this.access, label)) return { visible: false };
    return record ? this.access.cellRule(this.model, type, field) : this.access.cellVisibility(this.model, type, field);
  }
  private classifiedFieldsFor(type: string, rule: Extract<RowRule, { kind: 'rows' }>): KernelClassifiedField[] | undefined {
    const fields: KernelClassifiedField[] = [];
    for (const [name, property] of Object.entries(this.model.object(type).properties)) {
      if (property.derived || !property.classification) continue;
      const cell = this.isCellVisible(type, name, false);
      if (!cell.visible) continue;
      if (cell.policy) {
        const policy = this.expression(type, cell.policy, rule);
        if (!policy) return undefined;
        fields.push({ name, policy });
      } else {
        fields.push({ name });
      }
    }
    return fields;
  }
  /** The row rule of a type, or undefined when only the reference can evaluate it or it has no kernel equivalent. */
  rule(type: string, hydratedProperties = false): RowRule | undefined {
    const { model, access } = this;
    if (!model.objects.has(type) || type === scenarioMetadataType) return undefined;
    const log = processLogTarget(model, type);
    if (this.protocol < 3) {
      if (log) return undefined;
      // When a plan observes rows without hydrating all of them, the kernel cannot tell which property labels to record.
      // A single relationship hydrates its source and every returned target through the authorized runtime reads.
      if (!hydratedProperties && type !== this.completePageType && Object.values(model.object(type).properties).some(property => property.classification))
        return undefined;
    }
    let rule = this.rules.get(type);
    if (!rule) {
      const combinedTypeLabel = combineClassification(model.document.classification, model.object(type).classification);
      if (!canSeeClassification(access, combinedTypeLabel)) {
        const deny: RowRule = { kind: 'deny' };
        this.rules.set(type, deny);
        return deny;
      }
      if (this.protocol >= 3 && type === documentChunkType) {
        const own = access.ownRowRule(model, type);
        if (own.kind === 'deny') { this.rules.set(type, own); return own; }
        if (own.kind !== 'rows') { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        const predicate = this.rowPredicate(type, own);
        if (predicate === undefined) { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        if (predicate) this.rows[type] = predicate;
        if (!access.canRead(model, documentType)) { this.rules.set(type, { kind: 'deny' }); return { kind: 'deny' }; }
        access.read(model, documentType);
        const docRule = this.rule(documentType, true);
        if (!docRule) { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        if (docRule.kind === 'deny') { this.rules.set(type, { kind: 'deny' }); return { kind: 'deny' }; }
        const extracted = this.cell(documentType, 'extractedText', true);
        if (!extracted) { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        if (extracted.hidden) { this.rules.set(type, { kind: 'deny' }); return { kind: 'deny' }; }
        this.describe(documentType, docRule, false);
        this.parentFilters[type] = { keyColumn: 'documentId', parentType: documentType, ...(extracted.policy ? { parentPredicate: extracted.policy } : {}) };
        this.parentFields.set(type, { parentType: documentType, field: 'extractedText' });
        rule = own;
        this.rules.set(type, rule);
      } else if (this.protocol >= 3 && log) {
        const own = access.ownRowRule(model, type);
        if (own.kind === 'deny') { this.rules.set(type, own); return own; }
        if (own.kind !== 'rows') { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        const predicate = this.rowPredicate(type, own);
        if (predicate === undefined) { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        if (predicate) this.rows[type] = predicate;
        if (!access.canRead(model, log.objectType)) { this.rules.set(type, { kind: 'deny' }); return { kind: 'deny' }; }
        access.read(model, log.objectType);
        const parentRule = this.rule(log.objectType, true);
        if (!parentRule) { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        if (parentRule.kind === 'deny') { this.rules.set(type, { kind: 'deny' }); return { kind: 'deny' }; }
        // Historical before/after snapshots need dynamic evaluation when the parent carries an object policy or dynamic row classification.
        if (parentRule.kind !== 'rows' || parentRule.tracked || parentRule.policy || parentRule.markingsProperty
          || model.object(log.objectType).classificationProperty) {
          this.rules.set(type, { kind: 'unsupported' });
          return undefined;
        }
        const parentCell = this.cell(log.objectType, log.property, true);
        if (!parentCell) { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        if (parentCell.hidden) { this.rules.set(type, { kind: 'deny' }); return { kind: 'deny' }; }
        if (parentCell.policy) { this.rules.set(type, { kind: 'unsupported' }); return undefined; }
        this.describe(log.objectType, parentRule, false);
        this.parentFilters[type] = { keyColumn: 'processId', parentType: log.objectType };
        this.parentFields.set(type, { parentType: log.objectType, field: log.property });
        rule = own;
        this.rules.set(type, rule);
      } else {
        rule = access.rowRule(model, type);
        this.rules.set(type, rule);
        if (rule.kind === 'rows') {
          const predicate = this.rowPredicate(type, rule);
          if (predicate === undefined) return undefined;
          if (predicate) this.rows[type] = predicate;
        }
      }
    }
    if (rule.kind === 'unsupported' || rule.kind === 'rows' && !this.compiled(type, rule)) return undefined;
    if (rule.kind === 'rows' && !hydratedProperties && this.shouldHydrateClassified(type) && !this.classifiedFieldsFor(type, rule)) return undefined;
    return rule;
  }
  private compiled(type: string, rule: Extract<RowRule, { kind: 'rows' }>) {
    return !(rule.markingsProperty && columnKind(this.model, type, rule.markingsProperty) !== 'strings')
      && !(rule.policy && this.expression(type, rule.policy, rule) === undefined);
  }
  /**
   * Whether the type's rows are readable at all; a denied type contributes no rows, as `FALSE` does in the reference.
   * Like the reference's selection, it requires `view_objects` on the type before applying the row rule.
   */
  readable(type: string, hydratedProperties = false) {
    const rule = this.rule(type, hydratedProperties);
    if (!rule) return undefined;
    this.access.read(this.model, type);
    this.describe(type, rule);
    return rule.kind !== 'deny';
  }
  /** Tells the kernel how to report the rows it reads of a type; a type the principal may not read has none. */
  describe(type: string, rule?: RowRule, includeClassified = true) {
    this.registerTypeScopes(type);
    // In a Scenario the reference records a row dependency for every row it reads, except immutable ProcessLog views.
    const scenario = Boolean((this.model as { scenario?: string }).scenario);
    const classifiedFields = includeClassified && this.shouldHydrateClassified(type) && rule?.kind === 'rows'
      ? this.classifiedFieldsFor(type, rule) : undefined;
    const existing = this.members.get(type);
    if (!existing) {
      const track = !processLogTarget(this.model, type) && (rule?.kind === 'rows' && rule.tracked || scenario && rule?.kind !== 'deny');
      this.members.set(type, { type, track, markings: rule?.kind === 'rows' ? rule.markingsProperty : undefined,
        ...(classifiedFields?.length ? { classifiedFields } : {}) });
    } else if (includeClassified && classifiedFields?.length && !existing.classifiedFields) {
      existing.classifiedFields = classifiedFields;
    }
  }
  /**
   * Registers every derived property of a type whose rows the reference reads with their derived values, or returns
   * false when one has no kernel equivalent.
   */
  enrich(type: string): boolean {
    if (this.skipEnrich) return true;
    if (this.enriched.has(type)) return true;
    const names: string[] = [];
    this.enriched.set(type, names);
    for (const [name, property] of Object.entries(this.model.object(type).properties)) {
      if (!property.derived) continue;
      const cell = this.isCellVisible(type, name, false);
      if (this.protocol < 3 && (!cell.visible || cell.policy)) return false;
      if (!this.derivedColumn(type, name)) return false;
      names.push(name);
    }
    return true;
  }
  /** `null` when every row is readable, a predicate when some are, undefined when there is no kernel equivalent. */
  private rowPredicate(type: string, rule: Extract<RowRule, { kind: 'rows' }>): KernelPredicate | null | undefined {
    const parts: KernelPredicate[] = [];
    if (rule.policy) {
      const policy = this.expression(type, rule.policy, rule);
      if (!policy) return undefined;
      parts.push(policy);
    }
    if (rule.markingsProperty) {
      if (columnKind(this.model, type, rule.markingsProperty) !== 'strings') return undefined;
      parts.push({ op: 'subset', column: rule.markingsProperty, values: rule.markings });
    }
    const classificationProperty =
      (rule as { classificationProperty?: string }).classificationProperty
      ?? rule.clearance?.classificationProperty
      ?? this.model.object(type).classificationProperty;
    if (classificationProperty) {
      parts.push({ op: 'subset', column: '$compartments', values: rule.markings });
    }
    if (rule.clearance) {
      if (rule.clearance.classificationProperty)
        parts.push({ op: 'any', predicates: [{ op: 'eq', column: '$rank', value: null },
          { op: 'all', predicates: [{ op: 'lte', column: '$rank', value: rule.clearance.rank }, { op: 'subset', column: '$compartments', values: rule.clearance.compartments }] }] });
      if (rule.markingsProperty) parts.push({ op: 'subset', column: rule.markingsProperty, values: rule.clearance.availableMarks });
    }
    return conjunction(parts) ?? null;
  }
  /** An object policy expression (`all` conditions, then at least one `any` condition) as a predicate. */
  expression(type: string, expression: Expression, rule: Extract<RowRule, { kind: 'rows' }>): KernelPredicate | undefined {
    const condition = (item: Expression['all'][number]): KernelPredicate | undefined => {
      const kind = columnKind(this.model, type, item.property);
      if (!kind) return undefined;
      const column = item.property;
      if (item.op === 'equals') return matchesKind(kind, item.value) ? { op: 'eq', column, value: item.value } : constant(false);
      if (item.op === 'subject') return kind === 'string' ? { op: 'eq', column, value: rule.subject } : constant(false);
      if (kind === 'string') return rule.groups.length ? { op: 'in', column, values: rule.groups } : constant(false);
      if (kind === 'strings') return { op: 'hasAny', column, values: rule.groups };
      return constant(false);
    };
    const all = expression.all.map(condition), any = expression.any.map(condition);
    if (![...all, ...any].every(Boolean)) return undefined;
    const parts = all as KernelPredicate[];
    if (any.length) parts.push({ op: 'any', predicates: any as KernelPredicate[] });
    return conjunction(parts) ?? constant(true);
  }
  /** A field's kernel kind: a stored column, or a derived column the planner can compute; undefined otherwise. */
  kind(type: string, field: string): KernelKind | undefined {
    if (field.includes('.')) return undefined;
    const definition = this.model.object(type).properties[field];
    if (!definition) return undefined;
    if (!definition.derived) return columnKind(this.model, type, field);
    return this.derivedColumn(type, field);
  }
  /**
   * Registers the derived column `field` of `type` and returns its kind. The reference validates each derived value
   * against the property schema, so a schema with constraints beyond its type, or an integer property whose expression
   * can produce a fraction, stays on the reference path.
   */
  private derivedColumn(type: string, field: string): KernelKind | undefined {
    const known = this.derived[type]?.find(spec => spec.column === field);
    if (known) return known.kind;
    const key = type + '.' + field;
    if (this.compiling.has(key)) return undefined;
    const definition = this.model.object(type).properties[field]!;
    const schema = definition.schema as Record<string, unknown>;
    const kinds = valueKinds(schema).filter(kind => kind !== 'null');
    const kind = kinds.length === 1 && ['string', 'integer', 'boolean'].includes(kinds[0]!) ? kinds[0] as 'string' | 'integer' | 'boolean'
      : kinds.every(kind => kind === 'integer' || kind === 'number') && kinds.length ? 'number' : undefined;
    if (!kind) return undefined;
    const cell = this.isCellVisible(type, field, false);
    if (!cell.visible) {
      if (this.protocol < 3) return undefined;
      (this.derived[type] ??= []).push({ column: field, kind, hidden: true, expr: { op: 'literal', value: 0 } });
      return kind;
    }
    let policy: KernelPredicate | undefined;
    if (cell.policy) {
      if (this.protocol < 3) return undefined;
      const rule = this.rules.get(type);
      if (!rule || rule.kind !== 'rows') return undefined;
      policy = this.expression(type, cell.policy, rule);
      if (!policy) return undefined;
    }
    if (Object.keys(schema).some(name => !['type', 'description', 'title', ...bounds].includes(name))) return undefined;
    const limits = bounds.filter(name => schema[name] !== undefined);
    if (limits.length && (kind !== 'integer' && kind !== 'number' || limits.some(name => typeof schema[name] !== 'number' || !Number.isFinite(schema[name]))))
      return undefined;
    this.compiling.add(key);
    try {
      const expr = this.derivedExpression(type, definition.derived!);
      if (!expr || kind === 'integer' && !this.integral(type, expr)) return undefined;
      (this.derived[type] ??= []).push({ column: field, kind, expr, ...(policy ? { policy } : {}), ...Object.fromEntries(limits.map(name => [name, schema[name]])) });
      return kind;
    } finally { this.compiling.delete(key); }
  }
  /** Whether a derived value is always an integer (or null). */
  private integral(type: string, expr: KernelDerived): boolean {
    switch (expr.op) {
      case 'literal': return Number.isInteger(expr.value);
      case 'scalarLiteral': return expr.value === null;
      case 'field': return expr.hidden || columnKind(this.model, type, expr.column) === 'integer';
      case 'derived': {
        const spec = this.derived[type]?.find(item => item.column === expr.column);
        return Boolean(spec?.hidden || spec?.kind === 'integer');
      }
      case 'arith': return expr.kind !== 'divide' && this.integral(type, expr.left) && this.integral(type, expr.right);
      case 'coalesce': return this.integral(type, expr.value) && this.integral(type, expr.fallback);
      case 'compare': return false;
      case 'case': return expr.branches.every(b => this.integral(type, b.then)) && this.integral(type, expr.elseExpr);
      case 'linked': {
        if (expr.aggregate === 'count' || !expr.value) return true;
        if (expr.aggregate === 'avg') return false;
        return this.integral(expr.steps.at(-1)!.target, expr.value);
      }
    }
  }
  private containsLinked(expr: KernelDerived): boolean {
    switch (expr.op) {
      case 'linked': return true;
      case 'arith':
      case 'compare': return this.containsLinked(expr.left) || this.containsLinked(expr.right);
      case 'coalesce': return this.containsLinked(expr.value) || this.containsLinked(expr.fallback);
      case 'case': return expr.branches.some(b => this.containsLinked(b.when) || this.containsLinked(b.then)) || this.containsLinked(expr.elseExpr);
      case 'derived': {
        // Check transitively on already-compiled derived columns of any type
        for (const list of Object.values(this.derived)) {
          for (const spec of list) if (spec.column === expr.column && this.containsLinked(spec.expr)) return true;
        }
        return false;
      }
      default: return false;
    }
  }
  private exprScalarKind(type: string, expr: KernelDerived): Exclude<KernelKind, 'strings' | 'geopoint'> | 'null' | undefined {
    switch (expr.op) {
      case 'literal': return Number.isInteger(expr.value) ? 'integer' : 'number';
      case 'scalarLiteral':
        if (expr.value === null) return expr.kind ?? 'null';
        return typeof expr.value === 'string' ? 'string' : 'boolean';
      case 'field': {
        const k = columnKind(this.model, type, expr.column);
        return k && k !== 'strings' && k !== 'geopoint' ? k : undefined;
      }
      case 'derived': {
        const k = this.derived[type]?.find(s => s.column === expr.column)?.kind;
        return k && k !== 'geopoint' ? k : undefined;
      }
      case 'arith': return this.integral(type, expr) ? 'integer' : 'number';
      case 'coalesce': return expr.kind;
      case 'compare': return 'boolean';
      case 'case': return expr.kind;
      case 'linked': {
        if (expr.aggregate === 'count') return 'integer';
        if (!expr.value) return 'number';
        const target = expr.steps.at(-1)?.target;
        if (!target) return undefined;
        if (expr.aggregate === 'select') return this.exprScalarKind(target, expr.value);
        if (expr.aggregate === 'avg') return 'number';
        return this.integral(target, expr.value) ? 'integer' : 'number';
      }
    }
  }
  private unifyKinds(
    kinds: (Exclude<KernelKind, 'strings' | 'geopoint'> | 'null' | undefined)[],
  ): Exclude<KernelKind, 'strings' | 'geopoint'> | undefined {
    if (kinds.some(k => k === undefined)) return undefined;
    const concrete = kinds.filter((k): k is Exclude<KernelKind, 'strings' | 'geopoint'> => k !== undefined && k !== 'null');
    if (!concrete.length) return undefined;
    if (concrete.every(k => k === 'integer')) return 'integer';
    if (concrete.every(k => k === 'integer' || k === 'number')) return 'number';
    if (concrete.every(k => k === 'string')) return 'string';
    if (concrete.every(k => k === 'boolean')) return 'boolean';
    return undefined;
  }
  /** A derived expression over `type` as the kernel computes it, mirroring the reference evaluator. */
  private derivedExpression(type: string, expression: DerivedExpression): KernelDerived | undefined {
    if (expression.op === 'literal') {
      if (typeof expression.value === 'number') return { op: 'literal', value: expression.value };
      if (typeof expression.value === 'string') return { op: 'scalarLiteral', kind: 'string', value: expression.value };
      if (typeof expression.value === 'boolean') return { op: 'scalarLiteral', kind: 'boolean', value: expression.value };
      return { op: 'scalarLiteral', value: null };
    }
    if (expression.op === 'property') return this.derivedValue(type, expression.property, false);
    if (expression.op === 'timeseries') return undefined;
    if (expression.op === 'linked') {
      let current = type, visible = true;
      const steps: KernelStep[] = [];
      for (const step of expression.path) {
        if (!this.model.objects.has(current)) return undefined;
        const navigation = this.model.navigation(current, step.link, step.as);
        if (!this.model.objects.has(navigation.target)) return undefined;
        if (visible) {
          // As the reference's relationship reads: the Interface, the target type, the link and its label, then the target rows.
          if (step.as) this.access.definition(this.model, 'interface', step.as);
          this.access.read(this.model, navigation.target);
          this.access.definition(this.model, 'link', navigation.link);
          const label = this.model.links.get(navigation.link)?.classification;
          visible = canSeeClassification(this.access, combineClassification(this.model.document.classification, label));
          if (visible) {
            this.access.observeClassification(label);
            const readable = this.access.canRead(this.model, navigation.target) ? this.readable(navigation.target) : false;
            if (readable === undefined) return undefined;
            if (!readable) { this.describe(navigation.target); this.rows[navigation.target] = constant(false); }
          }
        }
        steps.push({ link: navigation.link, forward: navigation.forward, target: navigation.target, ...(visible ? {} : { visible: false as const }) });
        current = navigation.target;
      }
      let linkedFilter: KernelPredicate | undefined;
      if (expression.where && visible) {
        const compileLinkedPred = (pred: DerivedFilterPredicate): KernelPredicate | undefined => {
          if (pred.op === 'all') {
            const kids: KernelPredicate[] = [];
            for (const c of pred.predicates) {
              const compiled = compileLinkedPred(c);
              if (!compiled) return undefined;
              kids.push(compiled);
            }
            return conjunction(kids);
          }
          if (pred.op === 'any') {
            const kids: KernelPredicate[] = [];
            for (const c of pred.predicates) {
              const compiled = compileLinkedPred(c);
              if (!compiled) return undefined;
              kids.push(compiled);
            }
            return { op: 'any', predicates: kids };
          }
          if (pred.op === 'not') {
            const inner = compileLinkedPred(pred.predicate);
            return inner ? { op: 'not', predicate: inner } : undefined;
          }
          const wField = pred.field;
          if (wField.includes('.')) return undefined;
          const wDef = this.model.object(current).properties[wField];
          if (!wDef || wDef.derived || wDef.classification) return undefined;
          const wKind = columnKind(this.model, current, wField);
          if (!wKind || wKind === 'strings' || wKind === 'geopoint') return undefined;
          const cell = this.cell(current, wField, false);
          if (!cell) return undefined;
          if (pred.op === 'eq' || pred.op === 'ne') {
            if (!matchesKind(wKind, pred.value)) return undefined;
            if (cell.hidden) {
              return constant(pred.op === 'eq' ? pred.value === null : pred.value !== null);
            }
            if (cell.policy) {
              if (pred.op === 'eq') {
                return pred.value === null
                  ? { op: 'any', predicates: [{ op: 'not', predicate: cell.policy }, { op: 'eq', column: wField, value: null }] }
                  : { op: 'all', predicates: [cell.policy, { op: 'eq', column: wField, value: pred.value }] };
              }
              return pred.value === null
                ? { op: 'all', predicates: [cell.policy, { op: 'ne', column: wField, value: null }] }
                : { op: 'any', predicates: [{ op: 'not', predicate: cell.policy }, { op: 'ne', column: wField, value: pred.value }] };
            }
            return { op: pred.op, column: wField, value: pred.value };
          }
          if (pred.op === 'in') {
            if (pred.values.some(v => !matchesKind(wKind, v))) return undefined;
            const hasNull = pred.values.some(v => v === null);
            if (cell.hidden) return constant(hasNull);
            if (cell.policy) {
              return hasNull
                ? { op: 'any', predicates: [{ op: 'not', predicate: cell.policy }, { op: 'in', column: wField, values: pred.values }] }
                : { op: 'all', predicates: [cell.policy, { op: 'in', column: wField, values: pred.values }] };
            }
            return { op: 'in', column: wField, values: pred.values };
          }
          if (!matchesKind(wKind, pred.value)) return undefined;
          if (cell.hidden) return constant(false);
          const leaf: KernelPredicate = { op: pred.op, column: wField, value: pred.value };
          return cell.policy ? { op: 'all', predicates: [cell.policy, leaf] } : leaf;
        };

        if (isDerivedFilterPredicate(expression.where)) {
          linkedFilter = compileLinkedPred(expression.where);
          if (!linkedFilter) return undefined;
        } else if (Object.keys(expression.where).length > 0) {
          const parts: KernelPredicate[] = [];
          for (const [wField, wVal] of Object.entries(expression.where)) {
            const compiled = compileLinkedPred({ op: 'eq', field: wField, value: wVal });
            if (!compiled) return undefined;
            parts.push(compiled);
          }
          linkedFilter = conjunction(parts);
        }
      }
      if (expression.aggregate === 'count') {
        return { op: 'linked', steps, aggregate: 'count', ...(linkedFilter ? { filter: linkedFilter } : {}) };
      }
      if (!expression.property) return undefined;
      // A path the principal cannot follow reaches nothing, so the reference never reads the value.
      if (!visible) return { op: 'linked', steps, aggregate: expression.aggregate };
      const value = this.derivedValue(current, expression.property, expression.aggregate !== 'select');
      return value && { op: 'linked', steps, aggregate: expression.aggregate, value, ...(linkedFilter ? { filter: linkedFilter } : {}) };
    }
    if (expression.op === 'coalesce') {
      const val = this.derivedExpression(type, expression.value);
      const fb = this.derivedExpression(type, expression.fallback);
      if (!val || !fb || this.containsLinked(fb)) return undefined;
      const unified = this.unifyKinds([this.exprScalarKind(type, val), this.exprScalarKind(type, fb)]);
      if (!unified) return undefined;
      const bindNull = (e: KernelDerived): KernelDerived =>
        e.op === 'scalarLiteral' && e.value === null ? { ...e, kind: unified } : e;
      return { op: 'coalesce', kind: unified, value: bindNull(val), fallback: bindNull(fb) };
    }
    if (expression.op === 'compare') {
      const left = this.derivedExpression(type, expression.left);
      const right = this.derivedExpression(type, expression.right);
      if (!left || !right) return undefined;
      const lk = this.exprScalarKind(type, left);
      const rk = this.exprScalarKind(type, right);
      const unified = this.unifyKinds([lk, rk]);
      if (!unified) return undefined;
      if (expression.comparator !== 'eq' && expression.comparator !== 'ne' && unified === 'boolean') return undefined;
      const isNum = unified === 'integer' || unified === 'number';
      const bindNull = (e: KernelDerived): KernelDerived =>
        e.op === 'scalarLiteral' && e.value === null ? { ...e, kind: unified } : e;
      return { op: 'compare', comparator: expression.comparator, numeric: isNum, left: bindNull(left), right: bindNull(right) };
    }
    if (expression.op === 'case') {
      const compiledBranches: { when: KernelDerived; then: KernelDerived }[] = [];
      const branchKinds: (Exclude<KernelKind, 'strings' | 'geopoint'> | 'null' | undefined)[] = [];
      for (let i = 0; i < expression.branches.length; i++) {
        const b = expression.branches[i]!;
        const w = this.derivedExpression(type, b.when);
        const t = this.derivedExpression(type, b.then);
        if (!w || !t) return undefined;
        // Avoid short-circuit read-provenance divergence on delayed linked branches
        if ((i > 0 && this.containsLinked(w)) || this.containsLinked(t)) return undefined;
        const wk = this.exprScalarKind(type, w);
        if (wk !== 'boolean' && wk !== 'null') return undefined;
        compiledBranches.push({ when: w, then: t });
        branchKinds.push(this.exprScalarKind(type, t));
      }
      const elseCompiled = this.derivedExpression(type, expression.else);
      if (!elseCompiled || this.containsLinked(elseCompiled)) return undefined;
      branchKinds.push(this.exprScalarKind(type, elseCompiled));
      const unified = this.unifyKinds(branchKinds);
      if (!unified) return undefined;
      const bindNull = (e: KernelDerived): KernelDerived =>
        e.op === 'scalarLiteral' && e.value === null ? { ...e, kind: unified } : e;
      return {
        op: 'case',
        kind: unified,
        branches: compiledBranches.map(b => ({
          when: b.when.op === 'scalarLiteral' && b.when.value === null ? { ...b.when, kind: 'boolean' } : b.when,
          then: bindNull(b.then),
        })),
        elseExpr: bindNull(elseCompiled),
      };
    }
    const left = this.derivedExpression(type, expression.left), right = this.derivedExpression(type, expression.right);
    if (!left || !right || !this.numeric(type, left) || !this.numeric(type, right)) return undefined;
    return { op: 'arith', kind: expression.op, left, right };
  }
  private numeric(type: string, expr: KernelDerived): boolean {
    const k = this.exprScalarKind(type, expr);
    return k === 'integer' || k === 'number';
  }
  /**
   * A property read inside a derived expression: a stored field through its cell mask, or another derived column. The
   * reference checks these cells only on the rows it evaluates, so planning checks them without recording the checks.
   */
  private derivedValue(type: string, path: string, numeric: boolean): KernelDerived | undefined {
    if (path.includes('.')) return undefined;
    const definition = this.model.object(type).properties[path];
    if (!definition) return undefined;
    if (definition.derived) {
      // The reference applies the derived property's own visibility.
      const cell = this.isCellVisible(type, path, false);
      if (this.protocol < 3 && (!cell.visible || cell.policy)) return undefined;
      if (this.protocol >= 3 && cell.visible && cell.policy && definition.classification && !this.enriched.has(type)) return undefined;
      const kind = this.derivedColumn(type, path);
      if (!kind || numeric && kind !== 'integer' && kind !== 'number') return undefined;
      return { op: 'derived', column: path };
    }
    const kind = columnKind(this.model, type, path);
    if (!kind || kind === 'strings' || numeric && kind !== 'integer' && kind !== 'number') return undefined;
    const cell = this.cell(type, path, false);
    if (!cell) return undefined;
    if (cell.hidden) return { op: 'field', column: path, hidden: true };
    return cell.policy ? { op: 'field', column: path, policy: cell.policy } : { op: 'field', column: path };
  }
  /**
   * A field as predicates and aggregations see it: hidden fields read as null for every row, and a cell policy shows the
   * value only on rows it permits. Undefined when the field has no kernel column. `record` records the check as the
   * reference's storage filters do.
   */
  cell(type: string, field: string, record = true): { hidden: true } | { hidden: false; policy?: KernelPredicate } | undefined {
    const kind = this.kind(type, field);
    if (!kind || kind === 'strings') return undefined;
    const cell = this.isCellVisible(type, field, record);
    if (!cell.visible) return { hidden: true };
    if (!cell.policy) return { hidden: false };
    const rule = this.rules.get(type);
    if (!rule || rule.kind !== 'rows') return undefined;
    const policy = this.expression(type, cell.policy, rule);
    return policy && { hidden: false, policy };
  }
}

/** An atom's value on a row where its field is null. */
function onNull(atom: KernelPredicate): boolean {
  switch (atom.op) {
    case 'eq': return atom.value === null;
    case 'ne': return atom.value !== null;
    case 'in': return atom.values.includes(null);
    default: return false;
  }
}

/** Whether a view's field is visible under the Interface's property classification, optionally recording its observation. */
function viewFieldVisible(scope: Scope, view: string, field: string, record: boolean): boolean {
  const label = scope.model.interfaces.get(view)?.properties[field]?.classification;
  if (!canSeeClassification(scope.access, label)) return false;
  if (record) scope.access.observeClassification(label);
  return true;
}

/**
 * Two-valued translation of an Ontology predicate over one concrete type, or undefined when it has no equivalent. Its
 * fields are those of `view`, the type itself or an Interface it implements.
 */
function compilePredicate(scope: Scope, type: string, predicate: Predicate, view = type, record = true): KernelPredicate | undefined {
  const all = (items: Predicate[]) => {
    const compiled = items.map(item => compilePredicate(scope, type, item, view, record));
    return compiled.every(Boolean) ? compiled as KernelPredicate[] : undefined;
  };
  switch (predicate.op) {
    case 'all': case 'any': { const predicates = all(predicate.predicates); return predicates && { op: predicate.op, predicates }; }
    case 'not': { const inner = compilePredicate(scope, type, predicate.predicate, view, record); return inner && { op: 'not', predicate: inner }; }
    case 'text': case 'regex': return undefined;
    default: break;
  }
  const nullMatch = () => constant(predicate.op === 'eq' ? predicate.value === null : predicate.op === 'ne' ? predicate.value !== null
    : predicate.op === 'in' && predicate.values.includes(null));
  if (!viewFieldVisible(scope, view, predicate.property, record)) return nullMatch();
  const column = localField(scope.model, type, view, predicate.property);
  // A field the type does not map reads as null on every row.
  if (column === undefined) return nullMatch();
  const cell = scope.cell(type, column, record);
  if (!cell) return undefined;
  const kind = scope.kind(type, column)!;
  let atom: KernelPredicate;
  const pred = predicate as
    | typeof predicate
    | { op: 'fullText'; property: string; value: unknown; match?: 'all' | 'any' }
    | { op: 'phrase' | 'prefix'; property: string; value: unknown };
  switch (pred.op) {
    case 'eq': case 'ne':
      // A value of another kind never equals a stored value: eq is false and ne true on every row, nulls included.
      atom = matchesKind(kind, pred.value) ? { op: pred.op, column, value: pred.value } : constant(pred.op === 'ne');
      break;
    case 'gt': case 'gte': case 'lt': case 'lte':
      // Numeric bounds compare integer/number columns; string bounds in U+0001..U+D7FF have identical UTF-8 byte order
      // and UTF-16 code-unit order against all Unicode strings (unlocking ISO-8601 timestamps and BMP ranges in DataFusion).
      if (typeof pred.value === 'number') {
        atom = kind === 'integer' || kind === 'number' ? { op: pred.op, column, value: pred.value } : constant(false);
      } else if (typeof pred.value === 'string' && /^[\u0001-\uD7FF]*$/u.test(pred.value)) {
        atom = kind === 'string' ? { op: pred.op, column, value: pred.value } : constant(false);
      } else {
        return undefined;
      }
      break;
    case 'in':
      atom = { op: 'in', column, values: pred.values.filter(value => matchesKind(kind, value)) };
      break;
    case 'contains':
      if (kind !== 'string' || typeof pred.value !== 'string') return undefined;
      atom = { op: 'contains', column, value: pred.value };
      break;
    case 'withinBBox':
      if (scope.protocol < 4 || kind !== 'geopoint') return undefined;
      atom = { op: 'withinBBox', column, crs: pred.crs, minLat: pred.minLat, minLng: pred.minLng, maxLat: pred.maxLat, maxLng: pred.maxLng };
      break;
    case 'withinDistanceMeters':
      if (scope.protocol < 4 || kind !== 'geopoint') return undefined;
      atom = { op: 'withinDistanceMeters', column, crs: pred.crs, lat: pred.lat, lng: pred.lng, meters: pred.meters };
      break;
    case 'withinPolygon':
      if (scope.protocol < 4 || kind !== 'geopoint') return undefined;
      atom = { op: 'withinPolygon', column, crs: pred.crs, polygon: pred.polygon };
      break;
    case 'fullText':
      if (scope.protocol < 4 || kind !== 'string' || typeof pred.value !== 'string') return undefined;
      if (pred.match !== undefined && pred.match !== 'all' && pred.match !== 'any') return undefined;
      atom = pred.match ? { op: 'fullText', column, value: pred.value, match: pred.match } : { op: 'fullText', column, value: pred.value };
      break;
    case 'phrase':
      if (scope.protocol < 4 || kind !== 'string' || typeof pred.value !== 'string') return undefined;
      atom = { op: 'phrase', column, value: pred.value };
      break;
    case 'prefix':
      if (scope.protocol < 4 || kind !== 'string' || typeof pred.value !== 'string') return undefined;
      atom = { op: 'prefix', column, value: pred.value };
      break;
    default:
      return undefined;
  }
  if (atom.op === 'const') return atom;
  if (cell.hidden) return constant(onNull(atom));
  if (!cell.policy) return atom;
  return { op: 'any', predicates: [{ op: 'all', predicates: [cell.policy, atom] },
    { op: 'all', predicates: [{ op: 'not', predicate: cell.policy }, constant(onNull(atom))] }] };
}

type Query = z.output<typeof querySchema>;

/**
 * The checks the reference makes on a set's query before it reads it: the definition and label of its type or
 * Interface, and its fields. Also whether the reference reads every candidate: a filter it cannot run in storage, or
 * one that reads a derived property of any implementing type, or a ProcessLog view, is applied after it reads them.
 */
function prepareQuery(scope: Scope, input: Extract<SetExpression, { op: 'query' }>['query']) {
  const { model, access } = scope;
  const q = querySchema.parse({ ...input, limit: 100, cursor: undefined });
  const view = q.type, contract = model.interfaces.get(view);
  if (q.intervalOverlap || q.asOf || !contract && !model.objects.has(view)) return undefined;
  access.definition(model, contract ? 'interface' : 'object', view);
  if (contract) {
    // Protocol < 3 leaves Interfaces with labelled properties to the reference.
    if (scope.protocol < 3 && Object.values(contract.properties).some(property => property.classification)) return undefined;
    if (!canSeeClassification(access, combineClassification(model.document.classification, contract.classification)))
      return { q, view, types: [] as string[], candidates: false };
    access.observeClassification(contract.classification);
  }
  for (const field of queryFields(q)) model.propertyPath(view, field);
  const types = model.concreteTypes(view);
  const fields = [...Object.keys(q.where ?? {}), ...predicateFields(q.filter as Predicate | undefined)].map(field => field.split('.')[0]!);
  const candidates = !supportsStoredPredicate(q.filter as Predicate | undefined)
    || types.some(type => (Boolean(processLogTarget(model, type)) && Boolean(q.filter || q.orderBy?.length)) || fields.some(field => {
      const local = localField(model, type, view, field);
      return local !== undefined && Boolean(model.object(type).properties[local]?.derived);
    }));
  return { q, view, types, candidates };
}

/** The query's `where` and filter over one concrete type: null for none, undefined when it has no kernel equivalent. */
function compileFilter(scope: Scope, q: Query, view: string, type: string, record = true): KernelPredicate | null | undefined {
  const parts: KernelPredicate[] = [];
  for (const [field, value] of Object.entries(q.where ?? {})) {
    const compiled = compilePredicate(scope, type, { op: 'eq', property: field, value } as Predicate, view, record);
    if (!compiled) return undefined;
    parts.push(compiled);
  }
  if (q.filter) {
    const compiled = compilePredicate(scope, type, q.filter as Predicate, view, record);
    if (!compiled) return undefined;
    parts.push(compiled);
  }
  return conjunction(parts) ?? null;
}

/**
 * Whether `ObjectSets` can run this set through its PostgreSQL stored pushdowns (`readStoredSet` / `aggregateStored`),
 * which do not mask intermediate or unreferenced properties. Mirrors `ObjectSets.storedPlan` and `Objects.storedSetSelection`.
 */
export function storedPushdown(model: Ontology, access: Access, set: SetExpression,
  agg?: Pick<AggregateInput, 'view' | 'groupBy' | 'metrics'>,
  baseScopes: readonly string[] = access.readableScopes): { targetType: string; readStored: boolean; aggregateStored: boolean } | undefined {
  let node = set;
  let path: Extract<SetExpression, { op: 'traverse' }>['path'] = [];
  for (let depth = 0; depth <= 16; depth++) {
    if (node.op === 'query') break;
    if (node.op === 'traverse') {
      if (node.frontierLimit !== undefined || node.path.length + path.length > 8) return undefined;
      path = [...node.path, ...path];
      node = node.set;
    } else return undefined;
  }
  if (node.op !== 'query') return undefined;
  try {
    const args = querySchema.parse({ ...node.query, limit: 100, cursor: undefined });
    const start = args.type;
    const eligible = (type: string) => model.objects.has(type) && access.canRead(model, type)
      && type !== scenarioMetadataType && !processLogTarget(model, type) && !access.hasObjectPolicy(model, type);
    if (args.orderBy || !eligible(start) || !scopesForType(model, baseScopes, start).length
      || !supportsStoredPredicate(args.filter)) return undefined;
    if (args.from) {
      const nav = model.navigation(args.from.object.type, args.from.link, args.from.as);
      if (!canSeeClassification(access, combineClassification(model.document.classification, model.links.get(nav.link)?.classification)) || nav.target !== start) return undefined;
    }
    let targetType = start;
    for (const step of path) {
      const nav = model.navigation(targetType, step.link, step.as);
      if (!eligible(nav.target) || !scopesForType(model, baseScopes, nav.target).length
        || !access.canDefine(model, 'link', nav.link)
        || !canSeeClassification(access, combineClassification(model.document.classification, model.links.get(nav.link)?.classification))
        || step.as && !access.canDefine(model, 'interface', step.as)) return undefined;
      targetType = nav.target;
    }
    const mayUseStored = (view: string, types: string[], fields: string[]) =>
      types.every(type => type !== scenarioMetadataType && !processLogTarget(model, type) && fields.every(field => {
        const [root, ...nested] = field.split('.');
        if (nested.some(part => /^0[0-9]+$|^[0-9]{10,}$/.test(part))) return false;
        const local = model.propertyName(type, view, root!);
        return !local || !model.object(type).properties[local]?.derived;
      }));
    if (!mayUseStored(start, [start], queryFields(args))) return undefined;
    for (const field of queryFields(args)) model.propertyPath(start, field);
    const readStored = path.length > 0 && !Object.values(model.object(targetType).properties).some(property => property.derived);
    let aggregateStored = false;
    if (agg) {
      const outputView = agg.view ?? targetType;
      const metricEntries = Object.entries(agg.metrics);
      const groupFields = [...agg.groupBy, ...metricEntries.flatMap(([, metric]) => metric.property ? [metric.property] : [])];
      if (model.implements(targetType, outputView) && mayUseStored(outputView, [targetType], groupFields)) {
        for (const field of groupFields) model.propertyPath(outputView, field);
        aggregateStored = !metricEntries.some(([, metric]) => metric.op !== 'count' && !isNumeric(model.propertyPath(outputView, metric.property)));
      }
    }
    return { targetType, readStored, aggregateStored };
  } catch { return undefined; }
}

/**
 * Compiles an Object Set expression for the kernel. `graph` reads the source object of a relationship query, as the
 * reference does before it reads the relationship.
 */
export async function compileSet(model: Ontology, access: Access, graph: Objects, expression: SetExpression, completePageType?: string, options?: PlanOptions): Promise<KernelPlan | undefined> {
  const scope = new Scope(model, access, completePageType, { baseScopes: graph.effectiveReadScopes, ...options });
  try {
    const compiled = await compile(scope, graph, expression, 0);
    if (!compiled) return undefined;
    const plan: KernelPlan = { ...compiled, rows: scope.rows, members: scope.members, derived: scope.derived,
      parentFilters: scope.parentFilters, parentFields: scope.parentFields, enriched: scope.enriched,
      ...(Object.keys(scope.typeScopes).length ? { typeScopes: scope.typeScopes } : {}) };
    scopes.set(plan, scope);
    return plan;
  } catch (error) {
    // The reference path reports its own permission, existence and definition errors.
    if (referenceError(error)) return undefined;
    throw error;
  }
}

/**
 * The targets of one object's relationship, as `Objects.follow` reads them, or undefined. The reference checks the view's
 * Interface and the navigation, reads the source object with its derived values through `graph`, then checks the
 * target type, the Link and its label; a Link label beyond the clearance has no targets. The kernel computes only the
 * targets, under the target type's row rule.
 */
export async function compileFollow(model: Ontology, access: Access, graph: Objects, ref: ObjectRef, link: string, view: string, protocol = 2): Promise<KernelPlan | undefined> {
  const scope = new Scope(model, access, undefined, { protocol, hydrateClassified: true, baseScopes: graph.effectiveReadScopes });
  try {
    if (view !== ref.type) access.definition(model, 'interface', view);
    const navigation = model.navigation(ref.type, link, view);
    if (scope.hasAmbiguousLinkEndpoint(ref.type) || scope.hasAmbiguousLinkEndpoint(navigation.target)) return undefined;
    if (scope.readable(ref.type, true) === undefined) return undefined;
    await graph.read(ref);
    access.read(model, navigation.target);
    access.definition(model, 'link', navigation.link);
    const label = model.links.get(navigation.link)?.classification;
    let compiled: Compiled = empty();
    if (canSeeClassification(access, combineClassification(model.document.classification, label))) {
      access.observeClassification(label);
      const target = navigation.target;
      const readable = scope.readable(target, true);
      if (readable === undefined) return undefined;
      if (readable) {
        if (!scope.enrich(target)) return undefined;
        compiled = { set: { op: 'traverse', set: { op: 'refs', refs: [ref], enrich: false },
          steps: [[{ source: ref.type, link: navigation.link, forward: navigation.forward, target }]] }, types: new Set([target]) };
      }
    }
    const plan: KernelPlan = { ...compiled, rows: scope.rows, members: scope.members, derived: scope.derived,
      parentFilters: scope.parentFilters, parentFields: scope.parentFields, enriched: scope.enriched,
      ...(Object.keys(scope.typeScopes).length ? { typeScopes: scope.typeScopes } : {}) };
    scopes.set(plan, scope);
    return plan;
  } catch (error) {
    if (referenceError(error)) return undefined;
    throw error;
  }
}

type Compiled = { set: KernelSet; types: Set<string> };
const empty = (): Compiled => ({ set: { op: 'empty' }, types: new Set() });

async function compile(scope: Scope, graph: Objects, node: SetExpression, depth: number): Promise<Compiled | undefined> {
  const { model, access } = scope;
  if (depth > 16) return undefined;
  switch (node.op) {
    case 'query': {
      const prepared = prepareQuery(scope, node.query);
      if (!prepared) return undefined;
      const { q, view, types, candidates } = prepared;
      // The kernel checks candidate scans per concrete type. The reference uses a single candidate limit across an Interface.
      if (scope.boundCandidates && candidates && !q.from && types.filter(type => access.canRead(model, type)).length > 1) return undefined;
      const flag = candidates ? { candidates: true as const } : {};
      if (!q.from) {
        // One scan per implementing type the principal may read, each with the view's fields read through its own.
        const scans: KernelSet[] = [], members = new Set<string>();
        for (const type of types) {
          if (!access.canRead(model, type)) continue;
          const readable = scope.readable(type);
          if (readable === undefined) return undefined;
          if (!readable) continue;
          const filter = compileFilter(scope, q, view, type, !candidates);
          if (filter === undefined || !scope.enrich(type)) return undefined;
          scans.push({ op: 'scan', type, ...(filter ? { filter } : {}), ...flag });
          members.add(type);
        }
        return { set: scans.length === 1 ? scans[0]! : scans.length ? { op: 'union', sets: scans } : { op: 'empty' }, types: members };
      }
      if (!types.length) return empty();
      const navigation = model.navigation(q.from.object.type, q.from.link, q.from.as);
      if (scope.hasAmbiguousLinkEndpoint(q.from.object.type) || scope.hasAmbiguousLinkEndpoint(navigation.target)) return undefined;
      if (q.from.as) access.definition(model, 'interface', q.from.as);
      const source = scope.readable(q.from.object.type);
      if (source === undefined) return undefined;
      // The reference reads the source object, without its derived values, before it reads the relationship.
      await graph.readStored(q.from.object);
      access.read(model, navigation.target);
      access.definition(model, 'link', navigation.link);
      const label = model.links.get(navigation.link)?.classification;
      if (!canSeeClassification(access, combineClassification(model.document.classification, label))) return empty();
      access.observeClassification(label);
      const target = navigation.target;
      if (!types.includes(target) || !access.canRead(model, target)) return empty();
      const readable = scope.readable(target);
      if (readable === undefined) return undefined;
      if (!readable) return empty();
      const filter = compileFilter(scope, q, view, target, !candidates);
      if (filter === undefined || !scope.enrich(target)) return undefined;
      return {
        set: { op: 'traverse', set: { op: 'refs', refs: [q.from.object], enrich: false },
          steps: [[{ source: q.from.object.type, link: navigation.link, forward: navigation.forward, target, ...(filter ? { filter } : {}), ...flag }]] },
        types: new Set([target]),
      };
    }
    case 'refs': {
      const refs: ObjectRef[] = [];
      for (const ref of node.objects) {
        if (!model.objects.has(ref.type)) continue;
        // An unreadable type is skipped, as the reference skips each reference it may not read.
        if (!access.canRead(model, ref.type)) continue;
        const readable = scope.readable(ref.type);
        if (readable === undefined) return undefined;
        if (!readable) continue;
        if (!scope.enrich(ref.type)) return undefined;
        refs.push(ref);
      }
      return { set: { op: 'refs', refs }, types: new Set(refs.map(ref => ref.type)) };
    }
    case 'union': case 'intersection': {
      const children: Compiled[] = [];
      for (const child of node.sets) {
        const compiled = await compile(scope, graph, child, depth + 1);
        if (!compiled) return undefined;
        children.push(compiled);
      }
      const types = node.op === 'union' ? new Set(children.flatMap(child => [...child.types]))
        : new Set([...children[0]!.types].filter(type => children.every(child => child.types.has(type))));
      return { set: { op: node.op === 'union' ? 'union' : 'intersect', sets: children.map(child => child.set) }, types };
    }
    case 'difference': {
      const left = await compile(scope, graph, node.left, depth + 1), right = await compile(scope, graph, node.right, depth + 1);
      if (!left || !right) return undefined;
      return { set: { op: 'except', left: left.set, right: right.set }, types: left.types };
    }
    case 'traverse': {
      const start = await compile(scope, graph, node.set, depth + 1);
      if (!start) return undefined;
      const rootInterfaceHint =
        node.set.op === 'query' && model.interfaces.has(node.set.query.type)
          ? node.set.query.type
          : undefined;
      let types = start.types;
      const steps: KernelMove[][] = [];
      for (let stepIdx = 0; stepIdx < node.path.length; stepIdx++) {
        const step = node.path[stepIdx]!;
        const moves: KernelMove[] = [], next = new Set<string>();
        for (const source of types) {
          let effectiveAs = step.as;
          if (!effectiveAs && stepIdx === 0 && rootInterfaceHint && model.implements(source, rootInterfaceHint)) {
            if (model.interfaces.get(rootInterfaceHint)?.links[step.link]) effectiveAs = rootInterfaceHint;
          }
          // A source type that does not implement the step's Interface fails in the reference, as it does here.
          const navigation = model.navigation(source, step.link, effectiveAs);
          if (scope.hasAmbiguousLinkEndpoint(source) || scope.hasAmbiguousLinkEndpoint(navigation.target)) return undefined;
          if (effectiveAs) access.definition(model, 'interface', effectiveAs);
          access.read(model, source);
          access.read(model, navigation.target);
          access.definition(model, 'link', navigation.link);
          const label = model.links.get(navigation.link)?.classification;
          if (!canSeeClassification(access, combineClassification(model.document.classification, label))) continue;
          access.observeClassification(label);
          const readable = scope.readable(navigation.target);
          if (readable === undefined) return undefined;
          if (!readable) continue;
          if (!scope.enrich(navigation.target)) return undefined;
          moves.push({ source, link: navigation.link, forward: navigation.forward, target: navigation.target });
          next.add(navigation.target);
        }
        steps.push(moves);
        types = next;
      }
      return { set: node.frontierLimit === undefined ? { op: 'traverse', set: start.set, steps }
        : { op: 'boundedTraverse', set: start.set, steps, limit: node.frontierLimit }, types };
    }
    case 'saved':
    case 'machinery':
    default:
      // Includes `op === 'sharedProperty'`, which falls back cleanly to `ObjectSets` reference evaluation.
      return undefined;
  }
}

/**
 * One member type of an aggregation: each field the aggregation reads, from the type's own column through its mask, or
 * null where the type does not map it.
 */
export type KernelAggregatePart = { type: string; fields: { name: string; column?: string; hidden?: true; policy?: KernelPredicate }[] };
type FieldKind = Exclude<KernelKind, 'strings'>;
const mergeKinds = (known: FieldKind | undefined, kind: FieldKind): FieldKind | undefined =>
  !known || known === kind ? kind : [known, kind].every(item => item === 'integer' || item === 'number') ? 'number' : undefined;

/**
 * Aggregation over a set's members, in `view` or in their own types, or undefined. Each member type contributes its
 * fields read through the view: an Interface maps them to the type's own properties, which may be stored or derived.
 */
export function compileAggregate(model: Ontology, access: Access, plan: KernelPlan, input: Pick<AggregateInput, 'view' | 'groupBy' | 'metrics'>,
  options?: { recordFields?: boolean }) {
  const scope = scopes.get(plan);
  if (!scope || scope.model !== model || scope.access !== access || !plan.types.size) return undefined;
  const recordFields = options?.recordFields ?? true;
  try {
    const fields = [...new Set([...input.groupBy, ...Object.values(input.metrics).flatMap(metric => metric.property ? [metric.property] : [])])];
    const view = input.view, contract = view ? model.interfaces.get(view) : undefined;
    if (scope.protocol < 3 && contract && Object.values(contract.properties).some(property => property.classification)) return undefined;
    // As the reference: a view's fields are its own; without one, each member type must have every field.
    for (const type of view ? [view] : plan.types) for (const field of fields) model.propertyPath(type, field);
    const kinds: Record<string, FieldKind> = {};
    const parts: KernelAggregatePart[] = [];
    for (const type of plan.types) {
      if (view && !showsType(model, view, type) || !scope.readable(type)) return undefined;
      const partFields: KernelAggregatePart['fields'] = [];
      for (const field of fields) {
        if (field.includes('.')) return undefined;
        if (view && !viewFieldVisible(scope, view, field, recordFields)) { partFields.push({ name: field }); continue; }
        const column = view ? localField(model, type, view, field) : field;
        if (column === undefined) { partFields.push({ name: field }); continue; }
        const cell = scope.cell(type, column, recordFields), kind = scope.kind(type, column);
        if (!cell || !kind || kind === 'strings') return undefined;
        const merged = mergeKinds(kinds[field], kind);
        if (!merged) return undefined;
        kinds[field] = merged;
        partFields.push({ name: field, column, ...(cell.hidden ? { hidden: true as const } : cell.policy ? { policy: cell.policy } : {}) });
      }
      parts.push({ type, fields: partFields });
    }
    // A field no member type maps is null on every member.
    for (const field of fields) kinds[field] ??= 'number';
    for (const metric of Object.values(input.metrics))
      if (metric.op !== 'count' && kinds[metric.property!] !== 'integer' && kinds[metric.property!] !== 'number') return undefined;
    return {
      kind: 'aggregate' as const, parts, kinds, groupBy: input.groupBy,
      metrics: Object.entries(input.metrics).map(([name, metric]) => ({ name, op: metric.op, column: metric.property })),
    };
  } catch (error) {
    if (referenceError(error)) return undefined;
    throw error;
  }
}

/**
 * One page of a query's members in the order the reference gives a query it evaluates completely, or undefined. Each
 * member type contributes the order fields read through the query's type: an Interface maps them to the type's own
 * properties, stored or derived, which are null where the type maps none or property security hides them. Nested
 * fields, lists and fields whose kinds differ across member types, other than integers with numbers, stay on the
 * reference, which compares them itself. Ordering reads nothing beyond the members, so it records nothing either.
 */
export function compileQueryOrder(model: Ontology, access: Access, plan: KernelPlan, query: Pick<Query, 'type' | 'orderBy'>, offset: number, limit: number, recordSortFields = false) {
  const scope = scopes.get(plan);
  if (!scope || scope.model !== model || scope.access !== access) return undefined;
  try {
    const view = query.type, order = query.orderBy ?? [];
    const fields = [...new Set(order.map(item => item.property))];
    const kinds: Record<string, FieldKind> = {};
    const parts: KernelAggregatePart[] = [];
    for (const type of plan.types) {
      if (!showsType(model, view, type) || !scope.readable(type)) return undefined;
      const partFields: KernelAggregatePart['fields'] = [];
      for (const field of fields) {
        if (field.includes('.')) return undefined;
        if (!viewFieldVisible(scope, view, field, recordSortFields)) { partFields.push({ name: field }); continue; }
        const column = localField(model, type, view, field);
        if (column === undefined) { partFields.push({ name: field }); continue; }
        const cell = scope.cell(type, column, recordSortFields), kind = scope.kind(type, column);
        if (!cell || !kind || kind === 'strings') return undefined;
        const merged = mergeKinds(kinds[field], kind);
        if (!merged) return undefined;
        kinds[field] = merged;
        partFields.push({ name: field, column, ...(cell.hidden ? { hidden: true as const } : cell.policy ? { policy: cell.policy } : {}) });
      }
      parts.push({ type, fields: partFields });
    }
    for (const field of fields) kinds[field] ??= 'number';
    return { kind: 'query' as const, offset, limit, parts, kinds, order: order.map(item => ({ name: item.property, desc: item.direction === 'desc' })) };
  } catch (error) {
    if (referenceError(error)) return undefined;
    throw error;
  }
}
