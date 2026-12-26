import { foundryEnv } from '../core/env-compat.js';
import type { ProbedColumnType, ProbedSchema } from './data-connections.js';
import {
  executeParquetBatchSql,
  hasNativeParquetBatch,
  type DataFusionBatchInputTable,
} from './parquet-input.js';
import type { DagEdge, DagNode, PipelineStep, RowPredicate } from './pipelines.js';

const DEFAULT_DATAFUSION_MIN_ROWS = 5_000;

export type PipelineExecutionEngine = 'auto' | 'datafusion' | 'in_memory';

export function dataFusionMinRowsThreshold(env: NodeJS.ProcessEnv = process.env): number {
  const raw = foundryEnv('PIPELINE_DATAFUSION_MIN_ROWS', env);
  if (raw) {
    const parsed = Number(raw);
    if (Number.isFinite(parsed) && parsed >= 1) {
      return Math.floor(parsed);
    }
  }
  return DEFAULT_DATAFUSION_MIN_ROWS;
}

export interface DataFusionPushdownInput {
  alias: string;
  snapshotId: string;
  storageUri: string;
  storageFormat: 'parquet' | 'ndjson';
  hasRowLocator?: boolean;
  schema: ProbedSchema;
  rowCount: number;
}

function quoteIdent(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

function sqlLiteral(val: string | number | boolean | null): string {
  if (val === null) return 'NULL';
  if (typeof val === 'boolean') return val ? 'TRUE' : 'FALSE';
  if (typeof val === 'number') {
    if (!Number.isFinite(val)) throw new Error('Non-finite SQL literal');
    return String(val);
  }
  return `'${val.replaceAll("'", "''")}'`;
}

function isTopLevelField(field: string): boolean {
  return !field.includes('.') && /^[A-Za-z_][A-Za-z0-9_]*$/.test(field);
}

function scalarMatchesColumnType(colType: ProbedColumnType | undefined, val: string | number | boolean): boolean {
  if (colType === 'string') return typeof val === 'string';
  if (colType === 'integer' || colType === 'number') return typeof val === 'number';
  if (colType === 'boolean') return typeof val === 'boolean';
  return false;
}

function compilePredicate(
  pred: RowPredicate,
  knownCols: ReadonlySet<string>,
  colTypes: ReadonlyMap<string, ProbedColumnType>,
): string | null {
  if (!isTopLevelField(pred.field) || !knownCols.has(pred.field)) return null;
  const col = quoteIdent(pred.field);
  const colType = colTypes.get(pred.field);
  switch (pred.op) {
    case 'not_null':
      return `${col} IS NOT NULL AND CAST(${col} AS VARCHAR) <> ''`;
    case 'is_null':
      return `(${col} IS NULL OR CAST(${col} AS VARCHAR) = '')`;
    case 'eq':
      if (pred.value === null) return `${col} IS NULL`;
      if (!scalarMatchesColumnType(colType, pred.value)) return null;
      return `${col} = ${sqlLiteral(pred.value)}`;
    case 'neq':
      if (pred.value === null) return `${col} IS NOT NULL`;
      if (!scalarMatchesColumnType(colType, pred.value)) return null;
      return `(${col} IS NULL OR ${col} <> ${sqlLiteral(pred.value)})`;
    case 'gt':
    case 'gte':
    case 'lt':
    case 'lte': {
      // JS `compareValues` uses numeric-aware string ordering on string fields; only push down true numeric comparisons.
      if ((colType !== 'integer' && colType !== 'number') || typeof pred.value !== 'number') return null;
      const opSql = pred.op === 'gt' ? '>' : pred.op === 'gte' ? '>=' : pred.op === 'lt' ? '<' : '<=';
      return `${col} ${opSql} ${sqlLiteral(pred.value)}`;
    }
    case 'in': {
      const nonNull = pred.values.filter((v): v is string | number | boolean => v !== null);
      if (nonNull.some(v => !scalarMatchesColumnType(colType, v))) return null;
      const hasNull = nonNull.length !== pred.values.length;
      const parts: string[] = [];
      if (nonNull.length) {
        parts.push(`${col} IN (${nonNull.map(sqlLiteral).join(', ')})`);
      }
      if (hasNull) {
        parts.push(`${col} IS NULL`);
      }
      return parts.length ? `(${parts.join(' OR ')})` : 'FALSE';
    }
    case 'regex':
      if (colType !== 'string') return null;
      return `${col} IS NOT NULL AND regexp_like(${col}, ${sqlLiteral(pred.pattern)})`;
    default:
      return null;
  }
}

export interface CompiledDataFusionPipelinePlan {
  inputs: DataFusionBatchInputTable[];
  sql: string;
  /** True when the compiled plan alters row cardinality via aggregate/join/union without per-input dropped-row accounting. */
  isSetReducingOrExpanding: boolean;
}

interface RelationState {
  relation: string;
  cols: string[];
  colTypes: ReadonlyMap<string, ProbedColumnType>;
  hasUnaccountedDrops: boolean;
  isSetReducingOrExpanding: boolean;
}

function inferredDefaultType(val: string | number | boolean | null): ProbedColumnType | 'null' {
  if (val === null) return 'null';
  if (typeof val === 'boolean') return 'boolean';
  if (typeof val === 'number') return Number.isInteger(val) ? 'integer' : 'number';
  return 'string';
}

function compileTypedDefaultExpr(
  expr: string,
  colType: ProbedColumnType | undefined,
  defaultValue: string | number | boolean | null,
  explicitCast?: 'string' | 'number' | 'integer' | 'boolean',
): { sql: string; type: ProbedColumnType } | null {
  const defKind = inferredDefaultType(defaultValue);
  const lit = sqlLiteral(defaultValue);

  if (expr === 'NULL') {
    if (explicitCast === 'string') return { sql: `CAST(${lit} AS VARCHAR)`, type: 'string' };
    if (explicitCast === 'integer') {
      if (defKind !== 'integer' && defKind !== 'null') return null;
      return { sql: `CAST(${lit} AS BIGINT)`, type: 'integer' };
    }
    if (explicitCast === 'number') {
      if (defKind !== 'number' && defKind !== 'integer' && defKind !== 'null') return null;
      return { sql: `CAST(${lit} AS DOUBLE)`, type: 'number' };
    }
    if (explicitCast === 'boolean') {
      if (defKind !== 'boolean' && defKind !== 'null') return null;
      return { sql: `CAST(${lit} AS BOOLEAN)`, type: 'boolean' };
    }
    if (defKind === 'string') return { sql: `CAST(${lit} AS VARCHAR)`, type: 'string' };
    if (defKind === 'integer') return { sql: `CAST(${lit} AS BIGINT)`, type: 'integer' };
    if (defKind === 'number') return { sql: `CAST(${lit} AS DOUBLE)`, type: 'number' };
    if (defKind === 'boolean') return { sql: `CAST(${lit} AS BOOLEAN)`, type: 'boolean' };
    return { sql: 'NULL', type: 'unknown' };
  }

  if (colType === 'string') {
    if (!explicitCast || explicitCast === 'string') {
      if (defKind !== 'string' && defKind !== 'null') return null;
      return { sql: `COALESCE(NULLIF(${expr}, ''), CAST(${lit} AS VARCHAR))`, type: 'string' };
    }
    // Decline string -> numeric/boolean SQL CAST pushdown so invalid inputs preserve row-level quarantine semantics.
    return null;
  }

  if (colType === 'integer') {
    if (!explicitCast || explicitCast === 'integer') {
      if (defKind === 'integer' || defKind === 'null') {
        return { sql: `COALESCE(${expr}, CAST(${lit} AS BIGINT))`, type: 'integer' };
      }
      if (!explicitCast && defKind === 'number') {
        return { sql: `COALESCE(CAST(${expr} AS DOUBLE), CAST(${lit} AS DOUBLE))`, type: 'number' };
      }
      return null;
    }
    if (explicitCast === 'number' && (defKind === 'number' || defKind === 'integer' || defKind === 'null')) {
      return { sql: `COALESCE(CAST(${expr} AS DOUBLE), CAST(${lit} AS DOUBLE))`, type: 'number' };
    }
    if (explicitCast === 'string') {
      return { sql: `COALESCE(CAST(${expr} AS VARCHAR), CAST(${lit} AS VARCHAR))`, type: 'string' };
    }
    return null;
  }

  if (colType === 'number') {
    if ((!explicitCast || explicitCast === 'number') && (defKind === 'number' || defKind === 'integer' || defKind === 'null')) {
      return { sql: `COALESCE(CAST(${expr} AS DOUBLE), CAST(${lit} AS DOUBLE))`, type: 'number' };
    }
    if (explicitCast === 'string') {
      return { sql: `COALESCE(CAST(${expr} AS VARCHAR), CAST(${lit} AS VARCHAR))`, type: 'string' };
    }
    return null;
  }

  if (colType === 'boolean') {
    if ((!explicitCast || explicitCast === 'boolean') && (defKind === 'boolean' || defKind === 'null')) {
      return { sql: `COALESCE(${expr}, CAST(${lit} AS BOOLEAN))`, type: 'boolean' };
    }
    if (explicitCast === 'string') {
      return { sql: `COALESCE(CAST(${expr} AS VARCHAR), CAST(${lit} AS VARCHAR))`, type: 'string' };
    }
    return null;
  }

  return null;
}

function compileSingleRelationStep(
  step: PipelineStep,
  upstream: RelationState,
  nextCteName: (suffix?: string) => string,
  resolveRightRelation: (rightAlias: string) => { relation: string; cols: string[]; colTypes: ReadonlyMap<string, ProbedColumnType> } | null,
): { ctes: string[]; state: RelationState } | null {
  const currentRelation = upstream.relation;
  const currentCols = upstream.cols;
  const knownSet = new Set(currentCols);

  if (step.kind === 'filter') {
    const cond = compilePredicate(step.predicate, knownSet, upstream.colTypes);
    if (!cond) return null;
    const cteName = nextCteName();
    const proj = ['"__row_locator"', '"__row_ordinal"', ...currentCols.map(quoteIdent)].join(', ');
    return {
      ctes: [`${quoteIdent(cteName)} AS (SELECT ${proj} FROM ${quoteIdent(currentRelation)} WHERE ${cond})`],
      state: {
        relation: cteName,
        cols: [...currentCols],
        colTypes: new Map(upstream.colTypes),
        hasUnaccountedDrops: true,
        isSetReducingOrExpanding: upstream.isSetReducingOrExpanding,
      },
    };
  }

  if (step.kind === 'normalize') {
    let workingCols = [...currentCols];
    const exprByCol = new Map<string, string>(workingCols.map(c => [c, quoteIdent(c)]));
    const typeByCol = new Map<string, ProbedColumnType>(upstream.colTypes);
    for (const rule of step.rules) {
      if (!isTopLevelField(rule.field) || !exprByCol.has(rule.field)) return null;
      const target = rule.targetField ?? rule.field;
      if (!isTopLevelField(target)) return null;
      if (rule.unicodeNfc || rule.mapValues || rule.parseNumber || rule.parseBoolean) return null;
      let expr = exprByCol.get(rule.field)!;
      let colType: ProbedColumnType = typeByCol.get(rule.field) ?? 'unknown';
      if (rule.trim || rule.lowercase || rule.uppercase) {
        if (colType === 'unknown') return null;
        if (colType === 'string') {
          if (rule.trim) expr = `TRIM(${expr})`;
          if (rule.lowercase) expr = `LOWER(${expr})`;
          if (rule.uppercase) expr = `UPPER(${expr})`;
        }
      }
      if (rule.defaultValue !== undefined) {
        const withDef = compileTypedDefaultExpr(expr, colType, rule.defaultValue);
        if (!withDef) return null;
        expr = withDef.sql;
        colType = withDef.type;
      }
      if (!workingCols.includes(target)) workingCols = [...workingCols, target];
      exprByCol.set(target, expr);
      typeByCol.set(target, colType);
    }
    const cteName = nextCteName();
    const proj = ['"__row_locator"', '"__row_ordinal"', ...workingCols.map(c => `${exprByCol.get(c)!} AS ${quoteIdent(c)}`)];
    return {
      ctes: [`${quoteIdent(cteName)} AS (SELECT ${proj.join(', ')} FROM ${quoteIdent(currentRelation)})`],
      state: {
        relation: cteName,
        cols: workingCols,
        colTypes: typeByCol,
        hasUnaccountedDrops: upstream.hasUnaccountedDrops,
        isSetReducingOrExpanding: upstream.isSetReducingOrExpanding,
      },
    };
  }

  if (step.kind === 'map_fields') {
    const nextCols: string[] = [];
    const nextTypes = new Map<string, ProbedColumnType>();
    const exprs: string[] = ['"__row_locator"', '"__row_ordinal"'];
    if (!step.dropUnmapped) {
      const overwritten = new Set(step.mappings.map(m => m.targetField));
      for (const col of currentCols) {
        if (!overwritten.has(col)) {
          nextCols.push(col);
          nextTypes.set(col, upstream.colTypes.get(col) ?? 'unknown');
          exprs.push(quoteIdent(col));
        }
      }
    }
    for (const m of step.mappings) {
      if (!isTopLevelField(m.targetField)) return null;
      if (m.unicodeNfc || m.omitEmpty || m.cast === 'json') return null;
      if (m.sourceField !== undefined && (!isTopLevelField(m.sourceField) || !knownSet.has(m.sourceField))) {
        return null;
      }
      let expr = m.sourceField !== undefined ? quoteIdent(m.sourceField) : 'NULL';
      let colType: ProbedColumnType = m.sourceField !== undefined ? (upstream.colTypes.get(m.sourceField) ?? 'unknown') : 'unknown';
      if (m.trim || m.lowercase || m.uppercase) {
        if (expr !== 'NULL') {
          if (colType === 'unknown') return null;
          if (colType === 'string') {
            if (m.trim) expr = `TRIM(${expr})`;
            if (m.lowercase) expr = `LOWER(${expr})`;
            if (m.uppercase) expr = `UPPER(${expr})`;
          }
        }
      }
      if (m.defaultValue !== undefined) {
        const withDef = compileTypedDefaultExpr(expr, colType, m.defaultValue, m.cast);
        if (!withDef) return null;
        expr = withDef.sql;
        colType = withDef.type;
      } else {
        if (expr !== 'NULL' && colType === 'string') {
          expr = `NULLIF(${expr}, '')`;
        }
        if (m.cast === 'string') {
          expr = `CAST(${expr} AS VARCHAR)`;
          colType = 'string';
        } else if (m.cast === 'integer') {
          if (expr !== 'NULL' && colType !== 'integer') return null;
          expr = `CAST(${expr} AS BIGINT)`;
          colType = 'integer';
        } else if (m.cast === 'number') {
          if (expr !== 'NULL' && colType !== 'integer' && colType !== 'number') return null;
          expr = `CAST(${expr} AS DOUBLE)`;
          colType = 'number';
        } else if (m.cast === 'boolean') {
          if (expr !== 'NULL' && colType !== 'boolean') return null;
          expr = `CAST(${expr} AS BOOLEAN)`;
          colType = 'boolean';
        }
      }
      nextCols.push(m.targetField);
      nextTypes.set(m.targetField, colType);
      exprs.push(`${expr} AS ${quoteIdent(m.targetField)}`);
    }
    const cteName = nextCteName();
    return {
      ctes: [`${quoteIdent(cteName)} AS (SELECT ${exprs.join(', ')} FROM ${quoteIdent(currentRelation)})`],
      state: {
        relation: cteName,
        cols: nextCols,
        colTypes: nextTypes,
        hasUnaccountedDrops: upstream.hasUnaccountedDrops,
        isSetReducingOrExpanding: upstream.isSetReducingOrExpanding,
      },
    };
  }

  if (step.kind === 'join') {
    if (!step.rightInput) return null;
    if (step.maxOutputRows !== undefined) return null;
    if (step.onMissing && step.onMissing !== 'keep') return null;
    const rightRel = resolveRightRelation(step.rightInput);
    if (!rightRel) return null;
    return compileBinaryJoin(step, upstream, rightRel, nextCteName);
  }

  if (step.kind === 'deduplicate') {
    if (step.onDuplicate !== 'drop') return null;
    if (step.keys.some(k => !isTopLevelField(k) || !knownSet.has(k))) return null;
    if (step.orderBy) {
      if (!isTopLevelField(step.orderBy.field) || !knownSet.has(step.orderBy.field)) return null;
      const ordType = upstream.colTypes.get(step.orderBy.field);
      if (ordType !== 'integer' && ordType !== 'number' && ordType !== 'boolean') return null;
    }
    const partCols = step.keys.map(quoteIdent).join(', ');
    const ordClause = step.orderBy
      ? `ORDER BY ${quoteIdent(step.orderBy.field)} ${step.orderBy.direction.toUpperCase()} ${step.orderBy.direction === 'desc' ? 'NULLS LAST' : 'NULLS FIRST'}, "__row_ordinal" ASC`
      : `ORDER BY "__row_ordinal" ASC`;
    const rankedName = nextCteName('_rk');
    const cteName = nextCteName();
    const baseProj = ['"__row_locator"', '"__row_ordinal"', ...currentCols.map(quoteIdent)].join(', ');
    const notBlankCond = step.keys
      .map(k => `${quoteIdent(k)} IS NOT NULL AND CAST(${quoteIdent(k)} AS VARCHAR) <> ''`)
      .join(' AND ');
    return {
      ctes: [
        `${quoteIdent(rankedName)} AS (SELECT ${baseProj}, CASE WHEN ${notBlankCond} THEN ROW_NUMBER() OVER (PARTITION BY ${partCols} ${ordClause}) ELSE 1 END AS "__dedup_rn" FROM ${quoteIdent(currentRelation)})`,
        `${quoteIdent(cteName)} AS (SELECT ${baseProj} FROM ${quoteIdent(rankedName)} WHERE "__dedup_rn" = 1)`,
      ],
      state: {
        relation: cteName,
        cols: [...currentCols],
        colTypes: new Map(upstream.colTypes),
        hasUnaccountedDrops: true,
        isSetReducingOrExpanding: true,
      },
    };
  }

  if (step.kind === 'aggregate') {
    if (step.groupBy.some(g => !isTopLevelField(g) || !knownSet.has(g))) return null;
    const nextCols: string[] = [...step.groupBy];
    const nextTypes = new Map<string, ProbedColumnType>();
    for (const g of step.groupBy) {
      nextTypes.set(g, upstream.colTypes.get(g) ?? 'unknown');
    }
    const exprs: string[] = [
      `MIN("__row_locator") AS "__row_locator"`,
      `MIN("__row_ordinal") AS "__row_ordinal"`,
      ...step.groupBy.map(quoteIdent),
    ];
    for (const m of step.metrics) {
      if (!isTopLevelField(m.as) || m.op === 'collect_list') return null;
      if (m.op !== 'count' && (!m.field || !isTopLevelField(m.field) || !knownSet.has(m.field))) return null;
      if (m.op === 'count' && m.field && (!isTopLevelField(m.field) || !knownSet.has(m.field))) return null;
      let aggExpr: string;
      let metricType: ProbedColumnType;
      if (m.op === 'count') {
        aggExpr = m.field ? `COUNT(${quoteIdent(m.field)})` : 'COUNT(*)';
        metricType = 'integer';
      } else if (m.op === 'sum') {
        const fieldType = upstream.colTypes.get(m.field!);
        if (fieldType !== 'integer' && fieldType !== 'number') return null;
        aggExpr = `SUM(CAST(${quoteIdent(m.field!)} AS DOUBLE))`;
        metricType = 'number';
      } else if (m.op === 'avg') {
        const fieldType = upstream.colTypes.get(m.field!);
        if (fieldType !== 'integer' && fieldType !== 'number') return null;
        aggExpr = `AVG(CAST(${quoteIdent(m.field!)} AS DOUBLE))`;
        metricType = 'number';
      } else if (m.op === 'min') {
        const fieldType = upstream.colTypes.get(m.field!);
        if (fieldType !== 'integer' && fieldType !== 'number' && fieldType !== 'boolean') return null;
        aggExpr = `MIN(${quoteIdent(m.field!)})`;
        metricType = fieldType;
      } else {
        const fieldType = upstream.colTypes.get(m.field!);
        if (fieldType !== 'integer' && fieldType !== 'number' && fieldType !== 'boolean') return null;
        aggExpr = `MAX(${quoteIdent(m.field!)})`;
        metricType = fieldType;
      }
      nextCols.push(m.as);
      nextTypes.set(m.as, metricType);
      exprs.push(`${aggExpr} AS ${quoteIdent(m.as)}`);
    }
    const groupClause = step.groupBy.length ? ` GROUP BY ${step.groupBy.map(quoteIdent).join(', ')}` : '';
    const havingClause = step.groupBy.length === 0 ? ' HAVING COUNT(*) > 0' : '';
    const orderClause = step.groupBy.length
      ? ` ORDER BY ${step.groupBy.map(g => `${quoteIdent(g)} ASC NULLS FIRST`).join(', ')}`
      : '';
    const cteName = nextCteName();
    return {
      ctes: [
        `${quoteIdent(cteName)} AS (SELECT ${exprs.join(', ')} FROM ${quoteIdent(currentRelation)}${groupClause}${havingClause}${orderClause})`,
      ],
      state: {
        relation: cteName,
        cols: nextCols,
        colTypes: nextTypes,
        // Aggregation redefines the row cardinality as grouped records (matching JS aggregate outcome accounting).
        hasUnaccountedDrops: false,
        isSetReducingOrExpanding: true,
      },
    };
  }

  if (step.kind === 'window') {
    if (!isTopLevelField(step.as) || nextColCollision(currentCols, step.as)) return null;
    if (step.partitionBy.some(p => !isTopLevelField(p) || !knownSet.has(p))) return null;
    if (
      step.orderBy.some(o => {
        if (!isTopLevelField(o.field) || !knownSet.has(o.field)) return true;
        const ordType = upstream.colTypes.get(o.field);
        return ordType !== 'integer' && ordType !== 'number' && ordType !== 'boolean';
      })
    ) {
      return null;
    }
    if ((step.op === 'lag' || step.op === 'lead' || step.op === 'running_sum') && (!step.field || !knownSet.has(step.field))) {
      return null;
    }
    const partClause = step.partitionBy.length
      ? `PARTITION BY ${step.partitionBy.map(quoteIdent).join(', ')} `
      : '';
    const peerOrdTerms = step.orderBy.map(
      o => `${quoteIdent(o.field)} ${o.direction.toUpperCase()} ${o.direction === 'desc' ? 'NULLS LAST' : 'NULLS FIRST'}`,
    );
    const rankOrdClause = peerOrdTerms.length ? `ORDER BY ${peerOrdTerms.join(', ')}` : `ORDER BY "__row_ordinal" ASC`;
    const deterministicOrdClause = `ORDER BY ${[...peerOrdTerms, '"__row_ordinal" ASC'].join(', ')}`;
    let winExpr: string;
    let winType: ProbedColumnType;
    if (step.op === 'row_number') {
      winExpr = `ROW_NUMBER() OVER (${partClause}${deterministicOrdClause})`;
      winType = 'integer';
    } else if (step.op === 'rank') {
      winExpr = peerOrdTerms.length
        ? `RANK() OVER (${partClause}${rankOrdClause})`
        : 'CAST(1 AS BIGINT)';
      winType = 'integer';
    } else if (step.op === 'lag' || step.op === 'lead') {
      const srcType = upstream.colTypes.get(step.field!) ?? 'unknown';
      if (srcType === 'unknown') return null;
      if (step.defaultValue !== undefined) {
        const defKind = inferredDefaultType(step.defaultValue);
        if (defKind !== 'null' && defKind !== srcType && !(srcType === 'number' && defKind === 'integer')) {
          return null;
        }
      }
      const fn = step.op.toUpperCase();
      const defArg = step.defaultValue !== undefined ? `, ${sqlLiteral(step.defaultValue)}` : '';
      winExpr = `${fn}(${quoteIdent(step.field!)}, ${step.offset}${defArg}) OVER (${partClause}${deterministicOrdClause})`;
      winType = srcType;
    } else {
      const srcType = upstream.colTypes.get(step.field!);
      if (srcType !== 'integer' && srcType !== 'number') return null;
      winExpr = `SUM(CAST(${quoteIdent(step.field!)} AS DOUBLE)) OVER (${partClause}${deterministicOrdClause} ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)`;
      winType = 'number';
    }
    const baseProj = ['"__row_locator"', '"__row_ordinal"', ...currentCols.map(quoteIdent)].join(', ');
    const cteName = nextCteName();
    const nextTypes = new Map(upstream.colTypes);
    nextTypes.set(step.as, winType);
    return {
      ctes: [
        `${quoteIdent(cteName)} AS (SELECT ${baseProj}, ${winExpr} AS ${quoteIdent(step.as)} FROM ${quoteIdent(currentRelation)})`,
      ],
      state: {
        relation: cteName,
        cols: [...currentCols, step.as],
        colTypes: nextTypes,
        hasUnaccountedDrops: upstream.hasUnaccountedDrops,
        isSetReducingOrExpanding: upstream.isSetReducingOrExpanding,
      },
    };
  }

  if (step.kind === 'union') {
    if (!step.rightInput) return null;
    const rightRel = resolveRightRelation(step.rightInput);
    if (!rightRel) return null;
    return compileMultiUnion(step.alignSchema ?? 'union', [upstream, { ...rightRel, hasUnaccountedDrops: false, isSetReducingOrExpanding: false }], nextCteName);
  }

  return null;
}

function compileBinaryJoin(
  step: Extract<PipelineStep, { kind: 'join' }>,
  left: RelationState,
  right: { relation: string; cols: string[]; colTypes: ReadonlyMap<string, ProbedColumnType>; hasUnaccountedDrops?: boolean },
  nextCteName: (suffix?: string) => string,
): { ctes: string[]; state: RelationState } | null {
  if (step.maxOutputRows !== undefined) return null;
  if (step.onMissing && step.onMissing !== 'keep') return null;
  const knownSet = new Set(left.cols);
  if (!isTopLevelField(step.leftKey) || !isTopLevelField(step.rightKey) || !knownSet.has(step.leftKey)) {
    return null;
  }
  const rightCols = right.cols;
  if (rightCols.some(c => !isTopLevelField(c)) || !rightCols.includes(step.rightKey)) return null;
  const leftKeyType = left.colTypes.get(step.leftKey);
  const rightKeyType = right.colTypes.get(step.rightKey);
  const compatibleJoinKeyTypes =
    leftKeyType !== undefined &&
    leftKeyType !== 'unknown' &&
    rightKeyType !== undefined &&
    rightKeyType !== 'unknown' &&
    (leftKeyType === rightKeyType ||
      ((leftKeyType === 'integer' || leftKeyType === 'number') &&
        (rightKeyType === 'integer' || rightKeyType === 'number')));
  if (!compatibleJoinKeyTypes) return null;

  const how = (step.how ?? step.joinType ?? 'left').toUpperCase();
  const joinKeyword =
    how === 'INNER' ? 'INNER JOIN' : how === 'RIGHT' ? 'RIGHT JOIN' : how === 'FULL' ? 'FULL OUTER JOIN' : 'LEFT JOIN';

  const nextCols = [...left.cols];
  const nextTypes = new Map<string, ProbedColumnType>(left.colTypes);
  const exprs: string[] = [
    `COALESCE(l."__row_locator", r."__row_locator") AS "__row_locator"`,
    `COALESCE(l."__row_ordinal", r."__row_ordinal") AS "__row_ordinal"`,
  ];
  for (const c of left.cols) {
    exprs.push(`l.${quoteIdent(c)} AS ${quoteIdent(c)}`);
  }
  if (step.selectRight && Object.keys(step.selectRight).length > 0) {
    for (const [rField, alias] of Object.entries(step.selectRight)) {
      if (!rightCols.includes(rField) || !isTopLevelField(alias) || nextCols.includes(alias)) return null;
      nextCols.push(alias);
      nextTypes.set(alias, right.colTypes.get(rField) ?? 'unknown');
      exprs.push(`r.${quoteIdent(rField)} AS ${quoteIdent(alias)}`);
    }
  } else {
    for (const rc of rightCols) {
      let outName: string;
      if (step.rightPrefix) {
        outName = `${step.rightPrefix}${rc}`;
      } else if (rc === step.rightKey && rc === step.leftKey) {
        // Note: on RIGHT / FULL joins unmatched right rows populate leftKey from rightKey in JS;
        // if rightKey === leftKey and how is RIGHT or FULL without selectRight, fallback to JS to preserve exact unmatched key promotion.
        if (how === 'RIGHT' || how === 'FULL') return null;
        continue;
      } else if (knownSet.has(rc)) {
        outName = `right_${rc}`;
      } else {
        outName = rc;
      }
      if (!isTopLevelField(outName) || nextCols.includes(outName)) return null;
      nextCols.push(outName);
      nextTypes.set(outName, right.colTypes.get(rc) ?? 'unknown');
      exprs.push(`r.${quoteIdent(rc)} AS ${quoteIdent(outName)}`);
    }
  }
  const cteName = nextCteName();
  const dropsLeft = how === 'INNER' || how === 'RIGHT';
  return {
    ctes: [
      `${quoteIdent(cteName)} AS (SELECT ${exprs.join(', ')} FROM ${quoteIdent(left.relation)} l ${joinKeyword} ${quoteIdent(right.relation)} r ON l.${quoteIdent(step.leftKey)} = r.${quoteIdent(step.rightKey)})`,
    ],
    state: {
      relation: cteName,
      cols: nextCols,
      colTypes: nextTypes,
      hasUnaccountedDrops: Boolean(left.hasUnaccountedDrops || right.hasUnaccountedDrops || dropsLeft),
      isSetReducingOrExpanding: true,
    },
  };
}

function compileMultiUnion(
  alignSchema: 'union' | 'strict',
  branches: readonly RelationState[],
  nextCteName: (suffix?: string) => string,
): { ctes: string[]; state: RelationState } | null {
  if (branches.length < 1) return null;
  if (branches.some(b => b.cols.some(c => !isTopLevelField(c)))) return null;
  if (alignSchema === 'strict' && branches.length > 1) {
    const firstSorted = JSON.stringify([...branches[0]!.cols].sort());
    for (let i = 1; i < branches.length; i++) {
      if (JSON.stringify([...branches[i]!.cols].sort()) !== firstSorted) {
        // Fall back to JS evaluator so it throws the exact `InvalidInput` strict union schema mismatch message
        return null;
      }
    }
  }
  const unionCols: string[] = [];
  const nextTypes = new Map<string, ProbedColumnType>();
  const seen = new Set<string>();
  for (const b of branches) {
    for (const c of b.cols) {
      const bType = b.colTypes.get(c) ?? 'unknown';
      if (bType === 'unknown') return null;
      if (!seen.has(c)) {
        seen.add(c);
        unionCols.push(c);
        nextTypes.set(c, bType);
      } else {
        const prev = nextTypes.get(c) ?? 'unknown';
        if (prev !== bType) {
          if ((prev === 'integer' && bType === 'number') || (prev === 'number' && bType === 'integer')) {
            nextTypes.set(c, 'number');
          } else {
            return null;
          }
        }
      }
    }
  }
  const selects = branches.map((b, branchIdx) => {
    const colSet = new Set(b.cols);
    const proj = [
      '"__row_locator"',
      `(${branchIdx} * 1000000000000 + "__row_ordinal") AS "__row_ordinal"`,
      ...unionCols.map(c => (colSet.has(c) ? quoteIdent(c) : `NULL AS ${quoteIdent(c)}`)),
    ].join(', ');
    return `SELECT ${proj} FROM ${quoteIdent(b.relation)}`;
  });
  const cteName = nextCteName();
  return {
    ctes: [`${quoteIdent(cteName)} AS (${selects.join(' UNION ALL ')})`],
    state: {
      relation: cteName,
      cols: unionCols,
      colTypes: nextTypes,
      hasUnaccountedDrops: branches.some(b => b.hasUnaccountedDrops),
      isSetReducingOrExpanding: true,
    },
  };
}

/**
 * Attempts to compile a linear pipeline's declarative transform steps (`filter`, `normalize`,
 * `map_fields`, `join`, `deduplicate` with `drop`, `aggregate`, `window`, `union`) into an out-of-core
 * Apache DataFusion 56 SQL CTE pipeline over Parquet / NDJSON files.
 */
export function tryCompilePipelineToDataFusionSql(params: {
  primaryAlias: string;
  steps: readonly PipelineStep[];
  inputsByAlias: ReadonlyMap<string, DataFusionPushdownInput>;
  preserveOutcomeConservation?: boolean;
}): CompiledDataFusionPipelinePlan | null {
  const primary = params.inputsByAlias.get(params.primaryAlias);
  if (!primary) return null;

  const registeredTables = new Map<string, DataFusionBatchInputTable>();
  const isPushableScalarType = (t: string): boolean =>
    t === 'string' || t === 'integer' || t === 'number' || t === 'boolean';
  const registerInput = (inp: DataFusionPushdownInput): { relation: string; cols: string[]; colTypes: ReadonlyMap<string, ProbedColumnType> } | null => {
    const cols = inp.schema.columns.map(c => c.name);
    if (cols.some(c => !isTopLevelField(c))) return null;
    if (inp.schema.columns.some(c => !isPushableScalarType(c.type))) return null;
    const colTypes = new Map<string, ProbedColumnType>(inp.schema.columns.map(c => [c.name, c.type as ProbedColumnType]));
    const tableName = `in_${inp.alias}`;
    if (!registeredTables.has(inp.alias)) {
      registeredTables.set(inp.alias, {
        tableName,
        format: inp.storageFormat,
        path: inp.storageUri,
        columns: inp.schema.columns.map(c => ({ name: c.name, type: c.type as ProbedColumnType })),
        hasRowLocator: inp.hasRowLocator,
      });
    }
    return { relation: tableName, cols, colTypes };
  };

  const primaryRel = registerInput(primary);
  if (!primaryRel) return null;

  let currentState: RelationState = {
    relation: primaryRel.relation,
    cols: primaryRel.cols,
    colTypes: primaryRel.colTypes,
    hasUnaccountedDrops: false,
    isSetReducingOrExpanding: false,
  };
  const ctes: string[] = [];
  let cteIdx = 0;
  const nextCteName = (suffix = '') => `step_${++cteIdx}${suffix}`;

  for (const step of params.steps) {
    const compiled = compileSingleRelationStep(
      step,
      currentState,
      nextCteName,
      alias => {
        const inp = params.inputsByAlias.get(alias);
        return inp ? registerInput(inp) : null;
      },
    );
    if (!compiled) return null;
    ctes.push(...compiled.ctes);
    currentState = compiled.state;
  }

  if (ctes.length === 0) return null;
  if (params.preserveOutcomeConservation && currentState.hasUnaccountedDrops) {
    return null;
  }

  const finalProj = ['"__row_locator"', ...currentState.cols.map(quoteIdent)].join(', ');
  const sql = `WITH ${ctes.join(', ')} SELECT ${finalProj} FROM ${quoteIdent(currentState.relation)}`;
  return {
    inputs: [...registeredTables.values()],
    sql,
    isSetReducingOrExpanding: currentState.isSetReducingOrExpanding,
  };
}

export interface CompiledDagSinkQuery {
  sinkNodeId: string;
  sinkKind: 'dataset_output' | 'ontology_output' | 'implicit_ontology';
  primaryInputSnapshotId: string;
  inputs: DataFusionBatchInputTable[];
  sql: string;
  columns: string[];
}

export interface CompiledDataFusionDagPlan {
  sinks: CompiledDagSinkQuery[];
  totalInputRows: number;
}

/**
 * Compiles a multi-node Pipeline DAG (`input` [both `connection` and `dataset` Parquet inputs] ->
 * `filter` / `normalize` / `map_fields` / `join` / `deduplicate(drop)` / `aggregate` / `window` / `union` ->
 * `dataset_output` / `ontology_output`) into out-of-core Apache DataFusion 56 SQL queries.
 */
export function tryCompileDagToDataFusionSql(params: {
  topoOrder: readonly DagNode[];
  incoming: ReadonlyMap<string, readonly DagEdge[]>;
  outgoing: ReadonlyMap<string, readonly DagEdge[]>;
  inputsByAlias: ReadonlyMap<string, DataFusionPushdownInput>;
  targetDatasource: string;
  preserveOutcomeConservation?: boolean;
}): CompiledDataFusionDagPlan | null {
  const registeredTables = new Map<string, DataFusionBatchInputTable>();
  const isPushableScalarType = (t: string): boolean =>
    t === 'string' || t === 'integer' || t === 'number' || t === 'boolean';
  const registerInput = (inp: DataFusionPushdownInput): { relation: string; cols: string[]; colTypes: ReadonlyMap<string, ProbedColumnType> } | null => {
    const cols = inp.schema.columns.map(c => c.name);
    if (cols.length === 0 || cols.some(c => !isTopLevelField(c))) return null;
    if (inp.schema.columns.some(c => !isPushableScalarType(c.type))) return null;
    const colTypes = new Map<string, ProbedColumnType>(inp.schema.columns.map(c => [c.name, c.type as ProbedColumnType]));
    const tableName = `in_${inp.alias}`;
    if (!registeredTables.has(inp.alias)) {
      registeredTables.set(inp.alias, {
        tableName,
        format: inp.storageFormat,
        path: inp.storageUri,
        columns: inp.schema.columns.map(c => ({ name: c.name, type: c.type as ProbedColumnType })),
        hasRowLocator: inp.hasRowLocator,
      });
    }
    return { relation: tableName, cols, colTypes };
  };

  interface DagNodeCompileState extends RelationState {
    primaryInputSnapshotId: string;
  }

  const stateByNodeId = new Map<string, DagNodeCompileState>();
  const ctes: string[] = [];
  let cteIdx = 0;
  const nextCteName = (suffix = '') => `dag_${++cteIdx}${suffix}`;

  let totalInputRows = 0;
  let transformCount = 0;
  const sinkSpecs: {
    sinkNodeId: string;
    sinkKind: 'dataset_output' | 'ontology_output' | 'implicit_ontology';
    state: DagNodeCompileState;
  }[] = [];

  const hasExplicitOutputs = params.topoOrder.some(
    n => n.kind === 'dataset_output' || n.kind === 'ontology_output',
  );

  for (const node of params.topoOrder) {
    const inEdges = params.incoming.get(node.id) ?? [];

    if (node.kind === 'input') {
      const inp = params.inputsByAlias.get(node.inputAlias);
      if (!inp) return null;
      const reg = registerInput(inp);
      if (!reg) return null;
      totalInputRows += inp.rowCount;
      stateByNodeId.set(node.id, {
        relation: reg.relation,
        cols: reg.cols,
        colTypes: reg.colTypes,
        hasUnaccountedDrops: false,
        isSetReducingOrExpanding: false,
        primaryInputSnapshotId: inp.snapshotId,
      });
      continue;
    }

    if (node.kind === 'dataset_output') {
      const up = stateByNodeId.get(inEdges[0]!.from);
      if (!up) return null;
      sinkSpecs.push({ sinkNodeId: node.id, sinkKind: 'dataset_output', state: up });
      // Intermediate dataset_output resets unaccounted drops for downstream consumers
      stateByNodeId.set(node.id, {
        ...up,
        hasUnaccountedDrops: false,
      });
      continue;
    }

    if (node.kind === 'ontology_output') {
      const up = stateByNodeId.get(inEdges[0]!.from);
      if (!up) return null;
      if (params.preserveOutcomeConservation && up.hasUnaccountedDrops) {
        return null;
      }
      sinkSpecs.push({ sinkNodeId: node.id, sinkKind: 'ontology_output', state: up });
      stateByNodeId.set(node.id, up);
      continue;
    }

    if (node.kind === 'join') {
      let leftState: DagNodeCompileState | undefined;
      let rightState: { relation: string; cols: string[]; colTypes: ReadonlyMap<string, ProbedColumnType>; hasUnaccountedDrops?: boolean } | undefined;
      if (inEdges.length === 2) {
        const leftEdge =
          inEdges.find(e => e.port === 'left') ??
          (node.leftInput ? inEdges.find(e => e.from === node.leftInput) : undefined) ??
          (node.rightInput ? inEdges.find(e => e.from !== node.rightInput) : undefined) ??
          inEdges[0]!;
        const rightEdge = inEdges.find(e => e !== leftEdge)!;
        leftState = stateByNodeId.get(leftEdge.from);
        rightState = stateByNodeId.get(rightEdge.from);
      } else if (inEdges.length === 1 && node.rightInput) {
        leftState = stateByNodeId.get(inEdges[0]!.from);
        const inp = params.inputsByAlias.get(node.rightInput);
        if (inp) {
          const reg = registerInput(inp);
          if (reg) rightState = reg;
        }
      }
      if (!leftState || !rightState) return null;
      const compiled = compileBinaryJoin(node, leftState, rightState, nextCteName);
      if (!compiled) return null;
      transformCount++;
      ctes.push(...compiled.ctes);
      stateByNodeId.set(node.id, {
        ...compiled.state,
        primaryInputSnapshotId: leftState.primaryInputSnapshotId,
      });
      continue;
    }

    if (node.kind === 'union') {
      const orderedIds = node.inputs ?? inEdges.map(e => e.from);
      const branches: RelationState[] = [];
      let primaryId = '';
      for (const id of orderedIds) {
        const st = stateByNodeId.get(id);
        if (!st) return null;
        if (!primaryId) primaryId = st.primaryInputSnapshotId;
        branches.push(st);
      }
      if (node.rightInput) {
        const inp = params.inputsByAlias.get(node.rightInput);
        if (!inp) return null;
        const reg = registerInput(inp);
        if (!reg) return null;
        if (!primaryId) primaryId = inp.snapshotId;
        branches.push({
          relation: reg.relation,
          cols: reg.cols,
          colTypes: reg.colTypes,
          hasUnaccountedDrops: false,
          isSetReducingOrExpanding: false,
        });
      }
      const compiled = compileMultiUnion(node.alignSchema ?? 'union', branches, nextCteName);
      if (!compiled) return null;
      transformCount++;
      ctes.push(...compiled.ctes);
      stateByNodeId.set(node.id, {
        ...compiled.state,
        primaryInputSnapshotId: primaryId,
      });
      continue;
    }

    // Unary transform node (`filter`, `normalize`, `map_fields`, `deduplicate`, `aggregate`, `window`)
    if (inEdges.length !== 1) return null;
    const up = stateByNodeId.get(inEdges[0]!.from);
    if (!up) return null;
    const compiled = compileSingleRelationStep(node as PipelineStep, up, nextCteName, () => null);
    if (!compiled) return null;
    transformCount++;
    ctes.push(...compiled.ctes);
    stateByNodeId.set(node.id, {
      ...compiled.state,
      primaryInputSnapshotId: up.primaryInputSnapshotId,
    });
  }

  if (!hasExplicitOutputs && params.targetDatasource) {
    const terminal = params.topoOrder.find(n => (params.outgoing.get(n.id)?.length ?? 0) === 0);
    if (!terminal) return null;
    const st = stateByNodeId.get(terminal.id);
    if (!st) return null;
    if (params.preserveOutcomeConservation && st.hasUnaccountedDrops) {
      return null;
    }
    sinkSpecs.push({ sinkNodeId: terminal.id, sinkKind: 'implicit_ontology', state: st });
  }

  if (transformCount === 0 || sinkSpecs.length === 0 || ctes.length === 0) {
    return null;
  }

  const allInputs = [...registeredTables.values()];
  const sinks: CompiledDagSinkQuery[] = sinkSpecs.map(s => {
    const proj = ['"__row_locator"', ...s.state.cols.map(quoteIdent)].join(', ');
    return {
      sinkNodeId: s.sinkNodeId,
      sinkKind: s.sinkKind,
      primaryInputSnapshotId: s.state.primaryInputSnapshotId,
      inputs: allInputs,
      sql: `WITH ${ctes.join(', ')} SELECT ${proj} FROM ${quoteIdent(s.state.relation)}`,
      columns: [...s.state.cols],
    };
  });

  return { sinks, totalInputRows };
}

function nextColCollision(cols: readonly string[], candidate: string): boolean {
  return cols.includes(candidate);
}

export async function tryExecuteCompiledDataFusionPlan(
  plan: { inputs: readonly DataFusionBatchInputTable[]; sql: string },
  options: { memoryLimitBytes?: number; maxOutputRows?: number; timeoutMs?: number; signal?: AbortSignal } = {},
): Promise<{ rowLocator: string; data: Record<string, unknown> }[]> {
  const res = await executeParquetBatchSql({
    inputs: plan.inputs,
    sql: plan.sql,
    memoryLimitBytes: options.memoryLimitBytes,
    maxOutputRows: options.maxOutputRows,
    timeoutMs: options.timeoutMs,
    signal: options.signal,
  });
  return res.rows;
}

export function shouldUseDataFusionPushdown(
  engine: PipelineExecutionEngine | undefined,
  totalInputRows: number,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  if (engine === 'in_memory') return false;
  if (!hasNativeParquetBatch(env)) return false;
  if (engine === 'datafusion') return true;
  return totalInputRows >= dataFusionMinRowsThreshold(env);
}
