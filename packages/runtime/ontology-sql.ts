import { z } from 'zod';
import { Conflict, InvalidInput, ServiceUnavailable } from '../core/identity.js';
import { combineClassification, type Classification } from '../ontology/classification.js';
import { documentChunkType, documentType } from '../ontology/documents.js';
import { parseOntologySql, type Ontology, type SqlParamValue } from '../ontology/model.js';
import { processLogTarget } from '../ontology/process-definition.js';
import { valueKinds } from '../ontology/property-path.js';
import type { Access, RowRule } from './access.js';
import type { Database } from './database.js';
import { KernelFailed, observeReads, versionOf, type KernelClient } from './kernel/client.js';
import {
  columnKind,
  type KernelDerived,
  type KernelDerivedSpec,
  type KernelClassifiedField,
  type KernelKind,
  type KernelMember,
  type KernelParentFilter,
  type KernelPredicate,
} from './kernel/plan.js';
import { defaultKernelUse, type KernelSource } from './kernel/routing.js';
import type { PublishedOntology } from './metadata.js';
import type { Objects } from './objects.js';
import { isSharedScopeOwner, ORG_SCOPE_PREFIX, SHARED_PUBLIC_SCOPE } from './organizations.js';
import { scenarioMetadataType } from './scenario-metadata.js';
import type { ObjectPolicy } from './security.js';

export const ontologySqlParamSchema = z.union([z.string(), z.number().finite(), z.boolean(), z.null()]);

export const ontologySqlRequestSchema = z.strictObject({
  query: z.string().min(1).max(65_536),
  parameters: z.record(z.string().min(1).max(128), ontologySqlParamSchema).optional(),
  scenarioId: z.string().min(1).max(160).optional(),
  maxRows: z.number().int().min(1).max(10_000).optional(),
  timeoutMs: z.number().int().min(100).max(30_000).optional(),
  explain: z.boolean().optional(),
});

export type OntologySqlRequest = z.infer<typeof ontologySqlRequestSchema>;

export interface OntologySqlReadEvidence {
  ontology: string;
  release: string;
  objectTypes: string[];
  interfaces: string[];
  linkTypes: string[];
  scenarioId: string | null;
}

export interface OntologySqlResponse {
  columns: { name: string; dataType: string }[];
  rows: Record<string, unknown>[];
  rowCount: number;
  truncated: boolean;
  executionMs: number;
  explainPlan?: string;
  readEvidence: OntologySqlReadEvidence;
}

interface SqlColumnSpec {
  name: string;
  kind: KernelKind;
  source?: string;
  hidden?: boolean;
  policy?: KernelPredicate;
}

interface SqlObjectTypeSpec {
  name: string;
  columns: SqlColumnSpec[];
  denied?: boolean;
}

interface SqlInterfaceImplSpec {
  objectType: string;
  columns: SqlColumnSpec[];
  denied?: boolean;
}

interface SqlInterfaceSpec {
  name: string;
  columns: { name: string; kind: KernelKind }[];
  implementations: SqlInterfaceImplSpec[];
}

interface SqlLinkTypeSpec {
  name: string;
  denied?: boolean;
  fromType: string;
  toType: string;
  fromDenied?: boolean;
  toDenied?: boolean;
}

type PolicyExpr = NonNullable<ObjectPolicy['read']>;

const constant = (value: boolean): KernelPredicate => ({ op: 'const', value });
const conjunction = (parts: KernelPredicate[]): KernelPredicate | undefined =>
  parts.length === 0 ? undefined : parts.length === 1 ? parts[0] : { op: 'all', predicates: parts };

function canSeeClassification(access: Access, label?: Classification): boolean {
  if (!label) return true;
  if (label.compartments.some(tag => !access.securityMarkings.includes(tag))) return false;
  return access.canSeeModelData(label);
}

const matchesKind = (kind: KernelKind, value: SqlParamValue) =>
  value === null
    || (kind === 'string'
      ? typeof value === 'string'
      : kind === 'boolean'
        ? typeof value === 'boolean'
        : kind === 'strings' || kind === 'geopoint'
          ? false
          : typeof value === 'number' && Number.isFinite(value));

function mergeSqlKinds(left: KernelKind | undefined, right: KernelKind): KernelKind {
  if (!left || left === right) return right;
  if ((left === 'integer' && right === 'number') || (left === 'number' && right === 'integer')) return 'number';
  return 'string';
}

function schemaKernelKind(schema: Record<string, unknown>): KernelKind | undefined {
  const kinds = new Set(valueKinds(schema).filter(k => k !== 'null'));
  if (!kinds.size) return undefined;
  if ([...kinds].every(k => k === 'string')) return 'string';
  if ([...kinds].every(k => k === 'boolean')) return 'boolean';
  if ([...kinds].every(k => k === 'integer')) return 'integer';
  if ([...kinds].every(k => k === 'integer' || k === 'number')) return 'number';
  const items = (schema as { items?: Record<string, unknown> }).items;
  if ([...kinds].every(k => k === 'array') && items && valueKinds(items).filter(k => k !== 'null').every(k => k === 'string')) {
    return 'strings';
  }
  return undefined;
}

class SqlSecurityCompiler {
  readonly rows: Record<string, KernelPredicate> = {};
  readonly members = new Map<string, KernelMember>();
  readonly derived: Record<string, KernelDerivedSpec[]> = {};
  readonly parentFilters: Record<string, KernelParentFilter> = {};
  readonly parentFields = new Map<string, { parentType: string; field: string }>();
  readonly enriched = new Map<string, string[]>();
  readonly typeScopes: Record<string, string[]> = {};
  private readonly rules = new Map<string, RowRule>();

  constructor(
    readonly model: PublishedOntology,
    readonly access: Access,
    readonly baseScopes: readonly string[],
  ) {}

  registerTypeScopes(type: string) {
    const objectScope = this.model.objects.get(type)?.scope;
    if (!objectScope) return;
    if (objectScope === 'owner') {
      const filtered = this.baseScopes.filter(s => !isSharedScopeOwner(s));
      this.typeScopes[type] = filtered;
    } else if (objectScope === 'organization') {
      this.typeScopes[type] = this.baseScopes.filter(s => s.startsWith(ORG_SCOPE_PREFIX));
    } else if (objectScope === 'shared') {
      this.typeScopes[type] = this.baseScopes.filter(s => s === SHARED_PUBLIC_SCOPE);
    }
  }

  isCellVisible(type: string, propName: string): { visible: false } | { visible: true; policy?: PolicyExpr } {
    const prop = this.model.object(type).properties[propName];
    if (!canSeeClassification(this.access, prop?.classification)) return { visible: false };
    return this.access.cellVisibility(this.model, type, propName);
  }

  private classifiedFieldsFor(type: string, rule: Extract<RowRule, { kind: 'rows' }>): KernelClassifiedField[] {
    const fields: KernelClassifiedField[] = [];
    for (const [name, property] of Object.entries(this.model.object(type).properties)) {
      if (property.derived || !property.classification) continue;
      const cell = this.isCellVisible(type, name);
      if (!cell.visible) continue;
      if (cell.policy) {
        const policy = this.compilePolicyExpr(type, cell.policy, rule);
        if (!policy) throw new Conflict(`Cell policy on classified field ${type}.${name} is not supported in Ontology SQL`);
        fields.push({ name, policy });
      } else {
        fields.push({ name });
      }
    }
    return fields;
  }

  describe(type: string, rule: RowRule) {
    if (this.members.has(type)) return;
    const scenario = Boolean(this.model.scenario);
    const classifiedFields = rule.kind === 'rows' ? this.classifiedFieldsFor(type, rule) : undefined;
    const track = !processLogTarget(this.model, type) && (rule.kind === 'rows' && rule.tracked || scenario && rule.kind !== 'deny');
    this.members.set(type, {
      type,
      track,
      markings: rule.kind === 'rows' ? rule.markingsProperty : undefined,
      ...(classifiedFields?.length ? { classifiedFields } : {}),
    });
  }

  compilePolicyExpr(type: string, expression: PolicyExpr, rule: Extract<RowRule, { kind: 'rows' }>): KernelPredicate | undefined {
    const condition = (item: PolicyExpr['all'][number]): KernelPredicate | undefined => {
      const kind = columnKind(this.model, type, item.property);
      if (!kind) return undefined;
      const column = item.property;
      if (item.op === 'equals') return matchesKind(kind, item.value) ? { op: 'eq', column, value: item.value } : constant(false);
      if (item.op === 'subject') return kind === 'string' ? { op: 'eq', column, value: rule.subject } : constant(false);
      if (kind === 'string') return rule.groups.length ? { op: 'in', column, values: rule.groups } : constant(false);
      if (kind === 'strings') return { op: 'hasAny', column, values: rule.groups };
      return constant(false);
    };
    const all = expression.all.map(condition);
    const any = expression.any.map(condition);
    if (![...all, ...any].every(Boolean)) return undefined;
    const parts = all as KernelPredicate[];
    if (any.length) parts.push({ op: 'any', predicates: any as KernelPredicate[] });
    return conjunction(parts) ?? constant(true);
  }

  private rowPredicate(type: string, rule: Extract<RowRule, { kind: 'rows' }>): KernelPredicate | null | undefined {
    const parts: KernelPredicate[] = [];
    if (rule.policy) {
      const policy = this.compilePolicyExpr(type, rule.policy, rule);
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
      if (rule.clearance.classificationProperty) {
        parts.push({
          op: 'any',
          predicates: [
            { op: 'eq', column: '$rank', value: null },
            {
              op: 'all',
              predicates: [
                { op: 'lte', column: '$rank', value: rule.clearance.rank },
                { op: 'subset', column: '$compartments', values: rule.clearance.compartments },
              ],
            },
          ],
        });
      }
      if (rule.markingsProperty) {
        parts.push({ op: 'subset', column: rule.markingsProperty, values: rule.clearance.availableMarks });
      }
    }
    return conjunction(parts) ?? null;
  }

  compileRule(type: string): RowRule {
    const existing = this.rules.get(type);
    if (existing) return existing;
    if (!this.model.objects.has(type) || type === scenarioMetadataType) {
      throw new Conflict(`ObjectType ${type} cannot be queried via Ontology SQL`);
    }
    this.registerTypeScopes(type);

    const combinedTypeLabel = combineClassification(
      this.model.document.classification,
      this.model.object(type).classification,
    );
    if (!canSeeClassification(this.access, combinedTypeLabel)) {
      const deny: RowRule = { kind: 'deny' };
      this.rules.set(type, deny);
      this.describe(type, deny);
      return deny;
    }

    const log = processLogTarget(this.model, type);
    if (type === documentChunkType) {
      const own = this.access.ownRowRule(this.model, type);
      if (own.kind === 'deny') { this.rules.set(type, own); this.describe(type, own); return own; }
      if (own.kind !== 'rows') throw new Conflict(`Row policy for ${type} is not supported in Ontology SQL`);
      const pred = this.rowPredicate(type, own);
      if (pred === undefined) throw new Conflict(`Row policy for ${type} is not supported in Ontology SQL`);
      if (pred) this.rows[type] = pred;
      if (!this.access.canRead(this.model, documentType)) {
        const deny: RowRule = { kind: 'deny' };
        this.rules.set(type, deny);
        this.describe(type, deny);
        return deny;
      }
      this.access.read(this.model, documentType);
      const docRule = this.compileRule(documentType);
      if (docRule.kind === 'deny') { this.rules.set(type, docRule); this.describe(type, docRule); return docRule; }
      const extracted = this.isCellVisible(documentType, 'extractedText');
      if (!extracted.visible) {
        const deny: RowRule = { kind: 'deny' };
        this.rules.set(type, deny);
        this.describe(type, deny);
        return deny;
      }
      const parentPred = extracted.policy && docRule.kind === 'rows'
        ? this.compilePolicyExpr(documentType, extracted.policy, docRule)
        : undefined;
      if (extracted.policy && !parentPred) throw new Conflict(`Cell policy for ${documentType}.extractedText is not supported in Ontology SQL`);
      this.access.observeClassification(combinedTypeLabel);
      this.parentFilters[type] = { keyColumn: 'documentId', parentType: documentType, ...(parentPred ? { parentPredicate: parentPred } : {}) };
      this.parentFields.set(type, { parentType: documentType, field: 'extractedText' });
      this.rules.set(type, own);
      this.describe(type, own);
      return own;
    }

    if (log) {
      const own = this.access.ownRowRule(this.model, type);
      if (own.kind === 'deny') { this.rules.set(type, own); this.describe(type, own); return own; }
      if (own.kind !== 'rows') throw new Conflict(`Row policy for ${type} is not supported in Ontology SQL`);
      const pred = this.rowPredicate(type, own);
      if (pred === undefined) throw new Conflict(`Row policy for ${type} is not supported in Ontology SQL`);
      if (pred) this.rows[type] = pred;
      if (!this.access.canRead(this.model, log.objectType)) {
        const deny: RowRule = { kind: 'deny' };
        this.rules.set(type, deny);
        this.describe(type, deny);
        return deny;
      }
      this.access.read(this.model, log.objectType);
      const parentRule = this.compileRule(log.objectType);
      if (parentRule.kind === 'deny') { this.rules.set(type, parentRule); this.describe(type, parentRule); return parentRule; }
      // Historical before/after snapshots need dynamic evaluation when parent has policy, markings, or dynamic row classification.
      if (
        parentRule.kind !== 'rows'
        || parentRule.tracked
        || parentRule.policy
        || parentRule.markingsProperty
        || this.model.object(log.objectType).classificationProperty
      ) {
        throw new Conflict(`ProcessLog ${type} requires dynamic parent visibility checks unsupported in Ontology SQL`);
      }
      const parentCell = this.isCellVisible(log.objectType, log.property);
      if (!parentCell.visible) {
        const deny: RowRule = { kind: 'deny' };
        this.rules.set(type, deny);
        this.describe(type, deny);
        return deny;
      }
      if (parentCell.policy) {
        throw new Conflict(`ProcessLog ${type} parent property ${log.objectType}.${log.property} has a conditional cell policy unsupported in Ontology SQL`);
      }
      this.access.observeClassification(combinedTypeLabel);
      this.parentFilters[type] = { keyColumn: 'processId', parentType: log.objectType };
      this.parentFields.set(type, { parentType: log.objectType, field: log.property });
      this.rules.set(type, own);
      this.describe(type, own);
      return own;
    }

    const rule = this.access.rowRule(this.model, type);
    this.rules.set(type, rule);
    if (rule.kind === 'unsupported') {
      throw new Conflict(`Row security rule for ${type} is not supported in Ontology SQL`);
    }
    if (rule.kind === 'rows') {
      this.access.observeClassification(combinedTypeLabel);
      const pred = this.rowPredicate(type, rule);
      if (pred === undefined) throw new Conflict(`Row security predicate for ${type} is not supported in Ontology SQL`);
      if (pred) this.rows[type] = pred;
    }
    this.describe(type, rule);
    return rule;
  }

  buildColumns(type: string, rule: RowRule): SqlColumnSpec[] {
    const def = this.model.object(type);
    const columns: SqlColumnSpec[] = [];
    const denied = rule.kind === 'deny';
    for (const [propName, prop] of Object.entries(def.properties)) {
      if (prop.derived) {
        // Include derived scalar columns if compilable
        const kind = schemaKernelKind(prop.schema);
        if (!kind || kind === 'strings') continue;
        if (denied) {
          if (this.canCompileDerived(type, propName, rule)) {
            columns.push({ name: propName, kind, hidden: true });
          }
          continue;
        }
        const cell = this.isCellVisible(type, propName);
        if (!cell.visible) {
          if (this.canCompileDerived(type, propName, rule)) {
            columns.push({ name: propName, kind, hidden: true });
          }
          continue;
        }
        const spec = this.compileSimpleDerived(type, propName, kind, rule);
        if (!spec) continue;
        this.access.property(this.model, type, propName);
        if (prop.classification) this.access.observeClassification(prop.classification);
        const policy = cell.policy && rule.kind === 'rows'
          ? this.compilePolicyExpr(type, cell.policy, rule)
          : undefined;
        if (cell.policy && !policy) throw new Conflict(`Cell policy on ${type}.${propName} is not supported in Ontology SQL`);
        columns.push({ name: propName, kind, ...(policy ? { policy } : {}) });
        continue;
      }
      const kind = columnKind(this.model, type, propName);
      if (!kind) continue;
      if (denied) {
        columns.push({ name: propName, kind, hidden: true });
        continue;
      }
      const cell = this.isCellVisible(type, propName);
      if (!cell.visible) {
        columns.push({ name: propName, kind, hidden: true });
      } else {
        this.access.property(this.model, type, propName);
        if (prop.classification) this.access.observeClassification(prop.classification);
        const policy = cell.policy && rule.kind === 'rows'
          ? this.compilePolicyExpr(type, cell.policy, rule)
          : undefined;
        if (cell.policy && !policy) throw new Conflict(`Cell policy on ${type}.${propName} is not supported in Ontology SQL`);
        columns.push({ name: propName, kind, ...(policy ? { policy } : {}) });
      }
    }
    return columns;
  }

  private canCompileDerivedExpr(
    type: string,
    expr: NonNullable<Ontology['objects'] extends ReadonlyMap<string, infer T> ? T extends { properties: Record<string, { derived?: infer D }> } ? D : never : never>,
    rule: RowRule,
  ): boolean {
    if (expr.op === 'literal') return true;
    if (expr.op === 'property') {
      const p = this.model.object(type).properties[expr.property];
      if (!p || p.derived) return false;
      const cell = this.isCellVisible(type, expr.property);
      if (!cell.visible) return true;
      if (cell.policy && rule.kind === 'rows' && !this.compilePolicyExpr(type, cell.policy, rule)) return false;
      return true;
    }
    if (
      expr.op === 'add' ||
      expr.op === 'subtract' ||
      expr.op === 'multiply' ||
      expr.op === 'divide' ||
      expr.op === 'compare'
    ) {
      return this.canCompileDerivedExpr(type, expr.left, rule) && this.canCompileDerivedExpr(type, expr.right, rule);
    }
    if (expr.op === 'coalesce') {
      return this.canCompileDerivedExpr(type, expr.value, rule) && this.canCompileDerivedExpr(type, expr.fallback, rule);
    }
    if (expr.op === 'case') {
      return (
        expr.branches.every(b => this.canCompileDerivedExpr(type, b.when, rule) && this.canCompileDerivedExpr(type, b.then, rule)) &&
        this.canCompileDerivedExpr(type, expr.else, rule)
      );
    }
    return false;
  }

  private canCompileDerived(type: string, propName: string, rule: RowRule): boolean {
    const expr = this.model.object(type).properties[propName]?.derived;
    return Boolean(expr && this.canCompileDerivedExpr(type, expr, rule));
  }

  compileSimpleDerived(
    type: string,
    propName: string,
    kind: Exclude<KernelKind, 'strings'>,
    rule: RowRule,
  ): KernelDerivedSpec | undefined {
    const existing = this.derived[type]?.find(d => d.column === propName);
    if (existing) return existing;
    const expr = this.model.object(type).properties[propName]?.derived;
    if (!expr || !this.canCompileDerivedExpr(type, expr, rule)) return undefined;
    const compiled = this.compileDerivedExpr(type, expr, rule);
    if (!compiled) return undefined;
    const spec: KernelDerivedSpec = { column: propName, kind, expr: compiled };
    (this.derived[type] ??= []).push(spec);
    return spec;
  }

  private exprScalarKind(
    type: string,
    expr: KernelDerived,
  ): Exclude<KernelKind, 'strings' | 'geopoint'> | 'null' | undefined {
    switch (expr.op) {
      case 'literal':
        return Number.isInteger(expr.value) ? 'integer' : 'number';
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
      case 'arith':
        return 'number';
      case 'coalesce':
        return expr.kind;
      case 'compare':
        return 'boolean';
      case 'case':
        return expr.kind;
      case 'linked':
        return undefined;
    }
  }

  private unifyScalarKinds(
    kinds: (Exclude<KernelKind, 'strings' | 'geopoint'> | 'null' | undefined)[],
  ): Exclude<KernelKind, 'strings' | 'geopoint'> | undefined {
    if (kinds.some(k => k === undefined)) return undefined;
    const concrete = kinds.filter(
      (k): k is Exclude<KernelKind, 'strings' | 'geopoint'> => k !== undefined && k !== 'null',
    );
    if (!concrete.length) return undefined;
    if (concrete.every(k => k === 'integer')) return 'integer';
    if (concrete.every(k => k === 'integer' || k === 'number')) return 'number';
    if (concrete.every(k => k === 'string')) return 'string';
    if (concrete.every(k => k === 'boolean')) return 'boolean';
    return undefined;
  }

  private compileDerivedExpr(
    type: string,
    expr: NonNullable<Ontology['objects'] extends ReadonlyMap<string, infer T> ? T extends { properties: Record<string, { derived?: infer D }> } ? D : never : never>,
    rule: RowRule,
  ): KernelDerived | undefined {
    if (expr.op === 'literal') {
      if (typeof expr.value === 'number') return { op: 'literal', value: expr.value };
      if (typeof expr.value === 'string') return { op: 'scalarLiteral', kind: 'string', value: expr.value };
      if (typeof expr.value === 'boolean') return { op: 'scalarLiteral', kind: 'boolean', value: expr.value };
      return { op: 'scalarLiteral', value: null };
    }
    if (expr.op === 'property') {
      const p = this.model.object(type).properties[expr.property];
      if (!p || p.derived) return undefined;
      const cell = this.isCellVisible(type, expr.property);
      if (!cell.visible) return { op: 'field', column: expr.property, hidden: true };
      const policy = cell.policy && rule.kind === 'rows' ? this.compilePolicyExpr(type, cell.policy, rule) : undefined;
      if (cell.policy && !policy) return undefined;
      this.access.property(this.model, type, expr.property);
      if (p.classification) this.access.observeClassification(p.classification);
      return { op: 'field', column: expr.property, ...(policy ? { policy } : {}) };
    }
    if (expr.op === 'add' || expr.op === 'subtract' || expr.op === 'multiply' || expr.op === 'divide') {
      const left = this.compileDerivedExpr(type, expr.left, rule);
      const right = this.compileDerivedExpr(type, expr.right, rule);
      if (!left || !right) return undefined;
      return { op: 'arith', kind: expr.op, left, right };
    }
    if (expr.op === 'compare') {
      const left = this.compileDerivedExpr(type, expr.left, rule);
      const right = this.compileDerivedExpr(type, expr.right, rule);
      if (!left || !right) return undefined;
      const unified = this.unifyScalarKinds([this.exprScalarKind(type, left), this.exprScalarKind(type, right)]);
      if (!unified) return undefined;
      if (expr.comparator !== 'eq' && expr.comparator !== 'ne' && unified === 'boolean') return undefined;
      const bindNull = (e: KernelDerived): KernelDerived =>
        e.op === 'scalarLiteral' && e.value === null ? { ...e, kind: unified } : e;
      return {
        op: 'compare',
        comparator: expr.comparator,
        numeric: unified === 'integer' || unified === 'number',
        left: bindNull(left),
        right: bindNull(right),
      };
    }
    if (expr.op === 'coalesce') {
      const value = this.compileDerivedExpr(type, expr.value, rule);
      const fallback = this.compileDerivedExpr(type, expr.fallback, rule);
      if (!value || !fallback) return undefined;
      const unified = this.unifyScalarKinds([this.exprScalarKind(type, value), this.exprScalarKind(type, fallback)]);
      if (!unified) return undefined;
      const bindNull = (e: KernelDerived): KernelDerived =>
        e.op === 'scalarLiteral' && e.value === null ? { ...e, kind: unified } : e;
      return { op: 'coalesce', kind: unified, value: bindNull(value), fallback: bindNull(fallback) };
    }
    if (expr.op === 'case') {
      const branches: { when: KernelDerived; then: KernelDerived }[] = [];
      const branchKinds: (Exclude<KernelKind, 'strings' | 'geopoint'> | 'null' | undefined)[] = [];
      for (const b of expr.branches) {
        const when = this.compileDerivedExpr(type, b.when, rule);
        const then = this.compileDerivedExpr(type, b.then, rule);
        if (!when || !then || this.exprScalarKind(type, when) !== 'boolean') return undefined;
        branches.push({ when, then });
        branchKinds.push(this.exprScalarKind(type, then));
      }
      const elseExpr = this.compileDerivedExpr(type, expr.else, rule);
      if (!elseExpr) return undefined;
      branchKinds.push(this.exprScalarKind(type, elseExpr));
      const unified = this.unifyScalarKinds(branchKinds);
      if (!unified) return undefined;
      const bindNull = (e: KernelDerived): KernelDerived =>
        e.op === 'scalarLiteral' && e.value === null ? { ...e, kind: unified } : e;
      return {
        op: 'case',
        kind: unified,
        branches: branches.map(b => ({ when: b.when, then: bindNull(b.then) })),
        elseExpr: bindNull(elseExpr),
      };
    }
    return undefined;
  }
}

export interface ExecuteOntologySqlOptions {
  db: Database;
  model: PublishedOntology;
  access: Access;
  graph: Objects;
  query: string;
  parameters?: Record<string, SqlParamValue>;
  maxRows?: number;
  timeoutMs?: number;
  explain?: boolean;
  /** Optional KernelClient override (used by tests or custom harnesses). */
  kernel?: KernelClient;
  /** Optional KernelSource registry override. */
  kernels?: KernelSource;
}

/**
 * Compiles governance, security masks, Scenario overlays, and commit watermarks for an Ontology SQL query
 * and executes it on the isolated native DataFusion Query Kernel. Fails closed (503) if the Kernel is unavailable.
 */
export async function executeOntologySql(options: ExecuteOntologySqlOptions): Promise<OntologySqlResponse> {
  const { db, model, access, graph } = options;

  // 1. Parse, validate read-only SQL, normalize backticks & DECLARE/@param -> $param
  const parsed = parseOntologySql(options.query, model);

  // Read evidence names the ontology and every requested relation, even when
  // rows are denied. Plans and errors can mention them before any row is read.
  access.observeClassification(model.document.classification);
  for (const type of parsed.objectTypes) access.observeClassification(model.object(type).classification);
  for (const name of parsed.interfaces) access.observeClassification(model.interfaces.get(name)?.classification);
  for (const name of parsed.linkTypes) access.observeClassification(model.links.get(name)?.classification);

  // 2. Merge DECLARE defaults with caller parameters and verify all referenced parameters are bound
  const mergedParams: Record<string, SqlParamValue> = { ...parsed.declaredDefaults };
  if (options.parameters) {
    for (const [key, value] of Object.entries(options.parameters)) {
      const cleanKey = key.startsWith('$') || key.startsWith('@') ? key.slice(1) : key;
      mergedParams[cleanKey] = ontologySqlParamSchema.parse(value);
    }
  }
  for (const paramName of parsed.parameterNames) {
    if (!Object.hasOwn(mergedParams, paramName)) {
      throw new InvalidInput(`Missing required SQL parameter: $${paramName}`);
    }
  }

  // 3. Enforce read scope authorization on every effective scope
  for (const scope of graph.effectiveReadScopes) {
    access.requireReadScope(scope);
  }

  // 4. Obtain native DataFusion Query Kernel (fail-closed; no JS fallback)
  let kernel = options.kernel;
  const registry = !kernel ? (options.kernels ?? defaultKernelUse().registry) : undefined;
  if (!kernel && registry) {
    kernel = await registry.kernelFor(db, model, true);
  }
  if (!kernel || !(await kernel.supportsSql())) {
    throw new ServiceUnavailable('Ontology SQL requires the native DataFusion Query Kernel');
  }

  // 5. Compile ObjectType, Interface, and LinkType security specs (pre-query masking!)
  const compiler = new SqlSecurityCompiler(model, access, graph.effectiveReadScopes);
  const objectSpecs: SqlObjectTypeSpec[] = [];
  const interfaceSpecs: SqlInterfaceSpec[] = [];
  const linkSpecs: SqlLinkTypeSpec[] = [];

  for (const type of parsed.objectTypes) {
    access.read(model, type);
    const rule = compiler.compileRule(type);
    const columns = compiler.buildColumns(type, rule);
    objectSpecs.push({
      name: type,
      columns,
      ...(rule.kind === 'deny' ? { denied: true } : {}),
    });
  }

  for (const ifaceName of parsed.interfaces) {
    access.definition(model, 'interface', ifaceName);
    const contract = model.interfaces.get(ifaceName)!;
    const ifaceLabel = combineClassification(model.document.classification, contract.classification);
    const ifaceVisible = canSeeClassification(access, ifaceLabel);

    const colKinds = new Map<string, KernelKind>();
    for (const [propName, propDef] of Object.entries(contract.properties)) {
      const k = schemaKernelKind(propDef.schema);
      if (k) colKinds.set(propName, k);
    }

    const implementations: SqlInterfaceImplSpec[] = [];
    for (const objType of model.concreteTypes(ifaceName)) {
      if (!ifaceVisible || !access.canRead(model, objType)) {
        implementations.push({ objectType: objType, columns: [], denied: true });
        continue;
      }
      access.read(model, objType);
      const rule = compiler.compileRule(objType);
      if (rule.kind === 'deny') {
        implementations.push({ objectType: objType, columns: [], denied: true });
        continue;
      }
      const implCols: SqlColumnSpec[] = [];
      for (const [propName, ifaceProp] of Object.entries(contract.properties)) {
        const ifaceKind = colKinds.get(propName);
        if (!ifaceKind) continue;
        const ifacePropVisible = canSeeClassification(access, ifaceProp.classification);
        if (!ifacePropVisible) {
          implCols.push({ name: propName, kind: ifaceKind, hidden: true });
          continue;
        }
        const local = model.propertyName(objType, ifaceName, propName);
        if (!local) {
          implCols.push({ name: propName, kind: ifaceKind, hidden: true });
          continue;
        }
        const localDef = model.object(objType).properties[local];
        const localKind = localDef?.derived ? schemaKernelKind(localDef.schema) : columnKind(model, objType, local);
        if (!localKind) {
          implCols.push({ name: propName, kind: ifaceKind, hidden: true });
          continue;
        }
        const cell = compiler.isCellVisible(objType, local);
        if (!cell.visible) {
          colKinds.set(propName, mergeSqlKinds(ifaceKind, localKind));
          implCols.push({ name: propName, kind: localKind, source: local, hidden: true });
          continue;
        }
        if (localDef?.derived) {
          if (localKind === 'strings') {
            implCols.push({ name: propName, kind: ifaceKind, hidden: true });
            continue;
          }
          const compiled = compiler.compileSimpleDerived(objType, local, localKind, rule);
          if (!compiled) {
            implCols.push({ name: propName, kind: ifaceKind, hidden: true });
            continue;
          }
        }
        colKinds.set(propName, mergeSqlKinds(ifaceKind, localKind));
        if (ifaceProp.classification) {
          access.observeClassification(ifaceProp.classification);
        }
        access.property(model, objType, local);
        if (localDef?.classification) access.observeClassification(localDef.classification);
        const policy = cell.policy && rule.kind === 'rows'
          ? compiler.compilePolicyExpr(objType, cell.policy, rule)
          : undefined;
        if (cell.policy && !policy) throw new Conflict(`Cell policy on ${objType}.${local} is not supported in Ontology SQL`);
        implCols.push({ name: propName, kind: localKind, source: local, ...(policy ? { policy } : {}) });
      }
      implementations.push({ objectType: objType, columns: implCols });
    }

    const sharedCols = [...colKinds.entries()].map(([name, kind]) => ({ name, kind }));
    interfaceSpecs.push({ name: ifaceName, columns: sharedCols, implementations });
  }

  for (const linkName of parsed.linkTypes) {
    access.definition(model, 'link', linkName);
    const link = model.links.get(linkName)!;
    access.read(model, link.from.type);
    access.read(model, link.to.type);
    const linkLabel = combineClassification(model.document.classification, link.classification);
    const visible = canSeeClassification(access, linkLabel);
    const fromRule = compiler.compileRule(link.from.type);
    const toRule = compiler.compileRule(link.to.type);
    linkSpecs.push({
      name: linkName,
      fromType: link.from.type,
      toType: link.to.type,
      ...(!visible ? { denied: true } : {}),
      ...(fromRule.kind === 'deny' ? { fromDenied: true } : {}),
      ...(toRule.kind === 'deny' ? { toDenied: true } : {}),
    });
  }

  // 6. Sync commit watermarks (via versionOf -> db.getCommitWatermarks -> syncCommitListener) & Scenario overlay metadata
  const version = await versionOf(kernel, model, access, graph);
  if (!version) {
    throw new Conflict('Scenario or publication version is unavailable for Ontology SQL');
  }

  // 7. Dispatch to native DataFusion Kernel POST /sql/query
  const payload: Record<string, unknown> = {
    owner: access.actorOwner,
    sql: parsed.sql,
    parameters: mergedParams,
    objectTypes: objectSpecs,
    interfaces: interfaceSpecs,
    linkTypes: linkSpecs,
    members: [...compiler.members.values()],
    rows: compiler.rows,
    derived: compiler.derived,
    ...(Object.keys(compiler.parentFilters).length ? { parentFilters: compiler.parentFilters } : {}),
    ...(Object.keys(compiler.typeScopes).length ? { typeScopes: compiler.typeScopes } : {}),
    ...version,
    ...(options.maxRows !== undefined ? { maxRows: options.maxRows } : {}),
    ...(options.timeoutMs !== undefined ? { timeoutMs: options.timeoutMs } : {}),
    ...(options.explain ? { explain: true } : {}),
  };

  // NULL masks the value, but column names also occur in plans and in the
  // kernel's valid-field suggestions. Only measure names exposed by this result.
  const observeColumnNames = (text: string) => {
    const names = new Set(text.match(/[A-Za-z0-9_]+/g));
    for (const spec of objectSpecs) {
      const type = model.object(spec.name);
      for (const column of spec.columns) {
        if (column.hidden && names.has(column.name)) {
          access.observeClassification(combineClassification(model.document.classification, type.classification,
            type.properties[column.name]?.classification));
        }
      }
    }
    for (const spec of interfaceSpecs) {
      const contract = model.interfaces.get(spec.name)!;
      for (const column of spec.columns) {
        if (names.has(column.name)) {
          access.observeClassification(combineClassification(model.document.classification, contract.classification,
            contract.properties[column.name]?.classification));
        }
      }
      for (const impl of spec.implementations) {
        const type = model.object(impl.objectType);
        for (const column of impl.columns) {
          if (column.hidden && column.source && names.has(column.source)) {
            access.observeClassification(combineClassification(model.document.classification, type.classification,
              type.properties[column.source]?.classification));
          }
        }
      }
    }
  };

  let response;
  try {
    response = await kernel.sqlQuery(payload);
    observeColumnNames([...response.columns.map(column => column.name), response.explainPlan].join(' '));
  } catch (error) {
    if (error instanceof Error) observeColumnNames(error.message);
    if (error instanceof KernelFailed) {
      if (error.lost) registry?.lost?.(db, model);
      throw new ServiceUnavailable(error.message);
    }
    throw error;
  }

  // 8. Propagate dynamic row classifications, read markings, and row dependencies before returning results
  if (response.reads?.length) {
    const ok = observeReads(access, model, {
      members: compiler.members,
      derived: compiler.derived,
      parentFields: compiler.parentFields,
      enriched: compiler.enriched,
    }, response.reads);
    if (!ok) {
      throw new Conflict('Ontology SQL query exceeded tracked row-policy evaluation limit');
    }
  }

  return {
    columns: response.columns,
    rows: response.rows,
    rowCount: response.rowCount,
    truncated: response.truncated,
    executionMs: response.executionMs,
    ...(response.explainPlan !== undefined ? { explainPlan: response.explainPlan } : {}),
    readEvidence: {
      ontology: model.document.id,
      release: model.release,
      objectTypes: parsed.objectTypes,
      interfaces: parsed.interfaces,
      linkTypes: parsed.linkTypes,
      scenarioId: model.scenario ?? null,
    },
  };
}
