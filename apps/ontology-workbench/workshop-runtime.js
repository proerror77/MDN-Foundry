// Pure ES module Reactive Workshop Variable Engine for MDN Foundry Ontology Workbench.
// Declarative AST execution with zero DOM dependencies — runs identically in Node and browser.

const SLUG_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const VAR_NAME_RE = /^[a-zA-Z][a-zA-Z0-9_]{0,63}$/;
const SEMVER_RE = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[A-Za-z0-9.-]+)?$/;
const ISO_DATE_RE = /^\d{4}-\d{2}-\d{2}(?:T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})?)?$/;

const FORBIDDEN_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

export const VARIABLE_KINDS = Object.freeze([
  'objectSet',
  'objectRef',
  'string',
  'number',
  'boolean',
  'filter',
  'derived',
]);

export const WIDGET_KINDS = Object.freeze([
  'filter-bar',
  'table',
  'metric-card',
  'chart',
  'object-view',
  'action-button',
]);

export const DERIVED_OPS = Object.freeze([
  'field',
  'concat',
  'count',
  'sum',
  'avg',
  'min',
  'max',
  'filterEquals',
  'coalesce',
  'not',
]);

export const CHART_TYPES = Object.freeze(['bar', 'line', 'scatter']);
export const AGG_OPS = Object.freeze(['count', 'sum', 'avg', 'min', 'max']);
export const METRIC_FORMATS = Object.freeze(['number', 'currency', 'percent', 'text']);

const VARIABLE_KIND_SET = new Set(VARIABLE_KINDS);
const WIDGET_KIND_SET = new Set(WIDGET_KINDS);
const DERIVED_OP_SET = new Set(DERIVED_OPS);
const CHART_TYPE_SET = new Set(CHART_TYPES);
const AGG_OP_SET = new Set(AGG_OPS);
const METRIC_FORMAT_SET = new Set(METRIC_FORMATS);

function isPlainObject(value) {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false;
  const proto = Object.getPrototypeOf(value);
  return proto === Object.prototype || proto === null;
}

function isScalar(value) {
  return (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && Number.isFinite(value))
  );
}

function isPositiveInt(value, min = 1, max = Number.MAX_SAFE_INTEGER) {
  return typeof value === 'number' && Number.isInteger(value) && value >= min && value <= max;
}

function hasForbiddenSegment(path) {
  if (typeof path !== 'string' || !path) return true;
  return path.split('.').some((seg) => !seg || FORBIDDEN_KEYS.has(seg));
}

function cloneValue(value) {
  if (value === null || value === undefined || typeof value !== 'object') return value;
  if (typeof structuredClone === 'function') {
    try {
      return structuredClone(value);
    } catch {
      // Fallback for non-structured-cloneable values
    }
  }
  return Array.isArray(value) ? value.map(cloneValue) : { ...value };
}

function toFiniteNumber(value) {
  if (typeof value === 'number') return Number.isFinite(value) ? value : null;
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (!trimmed) return null;
    const parsed = Number(trimmed);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

function extractItems(source) {
  if (Array.isArray(source)) return source;
  if (source && typeof source === 'object' && Array.isArray(source.items)) return source.items;
  return null;
}

/**
 * Prototype-pollution-safe property reader supporting both Ontology object envelopes
 * ({ ref: { type, id }, revision, properties: { ... } }) and plain row objects.
 */
export function safeReadProp(target, prop) {
  if (!target || typeof target !== 'object') return undefined;
  if (typeof prop !== 'string' || !prop) return undefined;
  if (hasForbiddenSegment(prop)) return undefined;

  if (!prop.includes('.')) {
    if (prop === 'ref' && Object.hasOwn(target, 'ref')) return target.ref;
    if (prop === 'revision' && Object.hasOwn(target, 'revision')) return target.revision;
    if (target.properties && typeof target.properties === 'object' && Object.hasOwn(target.properties, prop)) {
      return target.properties[prop];
    }
    if (Object.hasOwn(target, prop)) return target[prop];
    if (
      target.ref &&
      typeof target.ref === 'object' &&
      (prop === 'id' || prop === 'type') &&
      Object.hasOwn(target.ref, prop)
    ) {
      return target.ref[prop];
    }
    return undefined;
  }

  const segments = prop.split('.');
  let current = target;
  for (let i = 0; i < segments.length; i++) {
    const seg = segments[i];
    if (!current || typeof current !== 'object' || FORBIDDEN_KEYS.has(seg)) return undefined;
    if (Object.hasOwn(current, seg)) {
      current = current[seg];
    } else if (
      i === 0 &&
      current.properties &&
      typeof current.properties === 'object' &&
      Object.hasOwn(current.properties, seg)
    ) {
      current = current.properties[seg];
    } else {
      return undefined;
    }
  }
  return current;
}

function extractVariableDeps(variable) {
  const deps = [];
  const seen = new Set();
  const push = (name) => {
    if (typeof name === 'string' && name.length > 0 && !seen.has(name)) {
      seen.add(name);
      deps.push(name);
    }
  };
  if (typeof variable.filterVar === 'string' && variable.filterVar) push(variable.filterVar);
  if (Array.isArray(variable.dependsOn)) {
    for (const dep of variable.dependsOn) push(dep);
  }
  if (variable.expression && typeof variable.expression === 'object') {
    if (typeof variable.expression.source === 'string' && variable.expression.source) {
      push(variable.expression.source);
    }
    if (Array.isArray(variable.expression.args)) {
      for (const arg of variable.expression.args) push(arg);
    }
  }
  return deps;
}

/**
 * Computes deterministic topological evaluation order for ReactiveVariables across
 * filterVar, dependsOn, expression.source, and expression.args.
 * Throws an Error mentioning "cycle" on circular dependencies or unknown variable references.
 */
export function topologicalVariableOrder(variables) {
  if (!Array.isArray(variables)) {
    throw new Error('WorkshopApp variables must be an array');
  }
  const byName = new Map();
  for (const variable of variables) {
    if (!isPlainObject(variable)) {
      throw new Error('Each ReactiveVariable must be an object');
    }
    if (typeof variable.name !== 'string' || !VAR_NAME_RE.test(variable.name) || FORBIDDEN_KEYS.has(variable.name)) {
      throw new Error(`Invalid variable name "${String(variable.name ?? '')}"`);
    }
    if (byName.has(variable.name)) {
      throw new Error(`Duplicate variable name "${variable.name}"`);
    }
    byName.set(variable.name, variable);
  }

  const depsOf = new Map();
  const dependentsOf = new Map();
  const inDegree = new Map();
  for (const name of byName.keys()) {
    depsOf.set(name, []);
    dependentsOf.set(name, []);
    inDegree.set(name, 0);
  }

  for (const variable of variables) {
    const deps = extractVariableDeps(variable);
    for (const dep of deps) {
      if (!byName.has(dep)) {
        throw new Error(`Variable "${variable.name}" references unknown variable "${dep}"`);
      }
      if (dep === variable.name) {
        throw new Error(`Circular variable dependency cycle detected: ${variable.name} -> ${variable.name}`);
      }
      depsOf.get(variable.name).push(dep);
      dependentsOf.get(dep).push(variable.name);
      inDegree.set(variable.name, inDegree.get(variable.name) + 1);
    }
  }

  // Kahn's algorithm preserving declaration order tie-breaking
  const queue = [];
  for (const variable of variables) {
    if (inDegree.get(variable.name) === 0) queue.push(variable.name);
  }

  const order = [];
  while (queue.length > 0) {
    const current = queue.shift();
    order.push(current);
    for (const dependent of dependentsOf.get(current)) {
      const nextDeg = inDegree.get(dependent) - 1;
      inDegree.set(dependent, nextDeg);
      if (nextDeg === 0) queue.push(dependent);
    }
  }

  if (order.length < variables.length) {
    // Trace an explicit cycle path for clear diagnostics
    const color = new Map(); // 0=unvisited, 1=visiting, 2=done
    const stack = [];
    const remaining = new Set(variables.map((v) => v.name).filter((n) => !order.includes(n)));

    const findCycle = (node) => {
      color.set(node, 1);
      stack.push(node);
      for (const dep of depsOf.get(node)) {
        if (!remaining.has(dep)) continue;
        const c = color.get(dep) ?? 0;
        if (c === 1) {
          const idx = stack.indexOf(dep);
          return [...stack.slice(idx), dep].reverse();
        }
        if (c === 0) {
          const found = findCycle(dep);
          if (found) return found;
        }
      }
      stack.pop();
      color.set(node, 2);
      return null;
    };

    let cyclePath = null;
    for (const node of remaining) {
      if ((color.get(node) ?? 0) === 0) {
        cyclePath = findCycle(node);
        if (cyclePath) break;
      }
    }
    const detail = cyclePath ? cyclePath.join(' -> ') : [...remaining].join(', ');
    throw new Error(`Circular variable dependency cycle detected: ${detail}`);
  }

  return order;
}

/**
 * Validates a WorkshopApp against the locked schema, variable references,
 * widget bindings/outputs, and topological acyclicity.
 * Throws an Error on any validation or cycle violation.
 */
export function validateWorkshopApp(app) {
  if (!isPlainObject(app)) {
    throw new Error('WorkshopApp must be a plain object');
  }
  if (typeof app.id !== 'string' || !SLUG_RE.test(app.id)) {
    throw new Error(`WorkshopApp id "${String(app.id ?? '')}" must match /^[a-z0-9][a-z0-9_-]{0,63}$/`);
  }
  if (typeof app.title !== 'string' || app.title.trim().length < 1 || app.title.length > 120) {
    throw new Error('WorkshopApp title must be a non-empty string (1..120 chars)');
  }
  const version = app.version ?? '1.0.0';
  if (typeof version !== 'string' || !SEMVER_RE.test(version)) {
    throw new Error(`WorkshopApp version "${String(version)}" must be valid semver`);
  }
  if (app.description !== undefined && (typeof app.description !== 'string' || app.description.length > 1000)) {
    throw new Error('WorkshopApp description must be a string <= 1000 chars');
  }
  if (app.layout !== undefined) {
    if (!isPlainObject(app.layout)) {
      throw new Error('WorkshopApp layout must be an object');
    }
    if (app.layout.columns !== undefined && !isPositiveInt(app.layout.columns, 1, 12)) {
      throw new Error('WorkshopApp layout.columns must be an integer between 1 and 12');
    }
    if (app.layout.gap !== undefined && !isPositiveInt(app.layout.gap, 0, 64)) {
      throw new Error('WorkshopApp layout.gap must be an integer between 0 and 64');
    }
  }

  if (!Array.isArray(app.variables) || app.variables.length > 64) {
    throw new Error('WorkshopApp variables must be an array of at most 64 items');
  }
  if (!Array.isArray(app.widgets) || app.widgets.length > 64) {
    throw new Error('WorkshopApp widgets must be an array of at most 64 items');
  }

  const varByName = new Map();
  for (const variable of app.variables) {
    if (!isPlainObject(variable)) {
      throw new Error('Each ReactiveVariable must be a plain object');
    }
    if (typeof variable.name !== 'string' || !VAR_NAME_RE.test(variable.name) || FORBIDDEN_KEYS.has(variable.name)) {
      throw new Error(`Invalid variable name "${String(variable.name ?? '')}"`);
    }
    if (varByName.has(variable.name)) {
      throw new Error(`Duplicate variable name "${variable.name}"`);
    }
    if (typeof variable.kind !== 'string' || !VARIABLE_KIND_SET.has(variable.kind)) {
      throw new Error(`Variable "${variable.name}" has unsupported kind "${String(variable.kind ?? '')}"`);
    }
    if (variable.label !== undefined && (typeof variable.label !== 'string' || variable.label.length > 120)) {
      throw new Error(`Variable "${variable.name}" label must be a string <= 120 chars`);
    }
    if (variable.kind === 'objectSet') {
      if (typeof variable.objectType !== 'string' || !variable.objectType.trim()) {
        throw new Error(`objectSet variable "${variable.name}" requires a non-empty objectType`);
      }
      if (variable.limit !== undefined && !isPositiveInt(variable.limit, 1, 500)) {
        throw new Error(`objectSet variable "${variable.name}" limit must be an integer 1..500`);
      }
      if (variable.where !== undefined) {
        if (!isPlainObject(variable.where)) {
          throw new Error(`objectSet variable "${variable.name}" where must be a plain object`);
        }
        for (const [k, v] of Object.entries(variable.where)) {
          if (hasForbiddenSegment(k)) {
            throw new Error(`objectSet variable "${variable.name}" where contains forbidden property "${k}"`);
          }
          if (!isScalar(v)) {
            throw new Error(`objectSet variable "${variable.name}" where.${k} must be a scalar value`);
          }
        }
      }
      if (variable.orderBy !== undefined) {
        if (!isPlainObject(variable.orderBy) || typeof variable.orderBy.property !== 'string' || hasForbiddenSegment(variable.orderBy.property)) {
          throw new Error(`objectSet variable "${variable.name}" orderBy.property is invalid`);
        }
        if (variable.orderBy.direction !== undefined && variable.orderBy.direction !== 'asc' && variable.orderBy.direction !== 'desc') {
          throw new Error(`objectSet variable "${variable.name}" orderBy.direction must be "asc" or "desc"`);
        }
      }
    }
    if (variable.kind === 'derived') {
      if (!isPlainObject(variable.expression)) {
        throw new Error(`derived variable "${variable.name}" requires an expression object`);
      }
      if (typeof variable.expression.op !== 'string' || !DERIVED_OP_SET.has(variable.expression.op)) {
        throw new Error(`derived variable "${variable.name}" has unsupported expression op "${String(variable.expression.op ?? '')}"`);
      }
      if (variable.expression.property !== undefined) {
        if (typeof variable.expression.property !== 'string' || hasForbiddenSegment(variable.expression.property)) {
          throw new Error(`derived variable "${variable.name}" expression.property is invalid or forbidden`);
        }
      }
      if (variable.dependsOn !== undefined && (!Array.isArray(variable.dependsOn) || variable.dependsOn.some((d) => typeof d !== 'string'))) {
        throw new Error(`derived variable "${variable.name}" dependsOn must be an array of variable names`);
      }
      if (variable.expression.args !== undefined && (!Array.isArray(variable.expression.args) || variable.expression.args.some((a) => typeof a !== 'string'))) {
        throw new Error(`derived variable "${variable.name}" expression.args must be an array of variable names`);
      }
    }
    varByName.set(variable.name, variable);
  }

  // Validate filterVar kinds before topological sort
  for (const variable of app.variables) {
    if (variable.filterVar !== undefined) {
      if (typeof variable.filterVar !== 'string' || !varByName.has(variable.filterVar)) {
        throw new Error(`Variable "${variable.name}" filterVar references unknown variable "${String(variable.filterVar)}"`);
      }
      const target = varByName.get(variable.filterVar);
      if (target.kind !== 'filter' && target.kind !== 'derived') {
        throw new Error(`Variable "${variable.name}" filterVar "${variable.filterVar}" must reference a filter or derived variable`);
      }
    }
  }

  // Strict topological sort + cycle detection
  const order = topologicalVariableOrder(app.variables);

  // Validate widgets
  const widgetIds = new Set();
  for (const widget of app.widgets) {
    if (!isPlainObject(widget)) {
      throw new Error('Each WorkshopWidget must be a plain object');
    }
    if (typeof widget.id !== 'string' || !SLUG_RE.test(widget.id)) {
      throw new Error(`Widget id "${String(widget.id ?? '')}" must match /^[a-z0-9][a-z0-9_-]{0,63}$/`);
    }
    if (widgetIds.has(widget.id)) {
      throw new Error(`Duplicate widget id "${widget.id}"`);
    }
    widgetIds.add(widget.id);

    if (typeof widget.title !== 'string' || widget.title.trim().length < 1 || widget.title.length > 120) {
      throw new Error(`Widget "${widget.id}" title must be a non-empty string (1..120 chars)`);
    }
    if (typeof widget.kind !== 'string' || !WIDGET_KIND_SET.has(widget.kind)) {
      throw new Error(`Widget "${widget.id}" has unsupported kind "${String(widget.kind ?? '')}"`);
    }
    if (widget.columns !== undefined) {
      if (!Array.isArray(widget.columns) || widget.columns.some((c) => typeof c !== 'string' || hasForbiddenSegment(c))) {
        throw new Error(`Widget "${widget.id}" columns must be an array of safe property names`);
      }
    }
    const bindings = widget.bindings ?? {};
    if (!isPlainObject(bindings)) {
      throw new Error(`Widget "${widget.id}" bindings must be a plain object`);
    }
    for (const [slot, varName] of Object.entries(bindings)) {
      if (FORBIDDEN_KEYS.has(slot)) {
        throw new Error(`Widget "${widget.id}" bindings contains forbidden key "${slot}"`);
      }
      if (typeof varName !== 'string' || !varByName.has(varName)) {
        throw new Error(`Widget "${widget.id}" binding "${slot}" references unknown variable "${String(varName)}"`);
      }
    }
    if (widget.outputs !== undefined) {
      if (!isPlainObject(widget.outputs)) {
        throw new Error(`Widget "${widget.id}" outputs must be a plain object`);
      }
      for (const [slot, varName] of Object.entries(widget.outputs)) {
        if (FORBIDDEN_KEYS.has(slot)) {
          throw new Error(`Widget "${widget.id}" outputs contains forbidden key "${slot}"`);
        }
        if (typeof varName !== 'string' || !varByName.has(varName)) {
          throw new Error(`Widget "${widget.id}" output "${slot}" references unknown variable "${String(varName)}"`);
        }
        if (varByName.get(varName).kind === 'derived') {
          throw new Error(`Widget "${widget.id}" output "${slot}" cannot write to derived variable "${varName}"`);
        }
      }
    }
    if (widget.config !== undefined) {
      if (!isPlainObject(widget.config)) {
        throw new Error(`Widget "${widget.id}" config must be a plain object`);
      }
      const cfg = widget.config;
      if (cfg.chartType !== undefined && !CHART_TYPE_SET.has(cfg.chartType)) {
        throw new Error(`Widget "${widget.id}" config.chartType "${String(cfg.chartType)}" is invalid`);
      }
      if (cfg.aggOp !== undefined && !AGG_OP_SET.has(cfg.aggOp)) {
        throw new Error(`Widget "${widget.id}" config.aggOp "${String(cfg.aggOp)}" is invalid`);
      }
      if (cfg.xField !== undefined && (typeof cfg.xField !== 'string' || hasForbiddenSegment(cfg.xField))) {
        throw new Error(`Widget "${widget.id}" config.xField is invalid`);
      }
      if (cfg.yField !== undefined && (typeof cfg.yField !== 'string' || hasForbiddenSegment(cfg.yField))) {
        throw new Error(`Widget "${widget.id}" config.yField is invalid`);
      }
      if (cfg.filterFields !== undefined) {
        if (!Array.isArray(cfg.filterFields) || cfg.filterFields.some((f) => typeof f !== 'string' || hasForbiddenSegment(f))) {
          throw new Error(`Widget "${widget.id}" config.filterFields must be an array of safe property names`);
        }
      }
      if (cfg.format !== undefined && !METRIC_FORMAT_SET.has(cfg.format)) {
        throw new Error(`Widget "${widget.id}" config.format "${String(cfg.format)}" is invalid`);
      }
      if (cfg.pageSize !== undefined && !isPositiveInt(cfg.pageSize, 1, 200)) {
        throw new Error(`Widget "${widget.id}" config.pageSize must be an integer 1..200`);
      }
      if (cfg.refreshVars !== undefined) {
        if (!Array.isArray(cfg.refreshVars)) {
          throw new Error(`Widget "${widget.id}" config.refreshVars must be an array`);
        }
        for (const rv of cfg.refreshVars) {
          if (typeof rv !== 'string' || !varByName.has(rv)) {
            throw new Error(`Widget "${widget.id}" config.refreshVars references unknown variable "${String(rv)}"`);
          }
        }
      }
      if (cfg.actionParamBindings !== undefined) {
        if (!isPlainObject(cfg.actionParamBindings)) {
          throw new Error(`Widget "${widget.id}" config.actionParamBindings must be a plain object`);
        }
        for (const [param, spec] of Object.entries(cfg.actionParamBindings)) {
          if (FORBIDDEN_KEYS.has(param)) {
            throw new Error(`Widget "${widget.id}" config.actionParamBindings contains forbidden key "${param}"`);
          }
          if (typeof spec === 'string' && spec.includes('.')) {
            const dotIdx = spec.indexOf('.');
            const root = spec.slice(0, dotIdx);
            const path = spec.slice(dotIdx + 1);
            if (varByName.has(root) && hasForbiddenSegment(path)) {
              throw new Error(`Widget "${widget.id}" actionParamBindings.${param} contains forbidden path segment`);
            }
          }
        }
      }
    }
    if (widget.layout !== undefined) {
      if (!isPlainObject(widget.layout)) {
        throw new Error(`Widget "${widget.id}" layout must be a plain object`);
      }
      const layoutBounds = { col: [1, 12], row: [1, 128], colSpan: [1, 12], rowSpan: [1, 12] };
      for (const key of Object.keys(widget.layout)) {
        if (!Object.hasOwn(layoutBounds, key)) {
          throw new Error(`Widget "${widget.id}" layout contains unsupported key "${key}"`);
        }
      }
      for (const [dim, [min, max]] of Object.entries(layoutBounds)) {
        if (widget.layout[dim] !== undefined && !isPositiveInt(widget.layout[dim], min, max)) {
          throw new Error(`Widget "${widget.id}" layout.${dim} must be an integer between ${min} and ${max}`);
        }
      }
    }
  }

  const gridColumns = app.layout?.columns ?? 12;
  const normalizedVariables = app.variables.map((v) => {
    const copy = cloneValue(v);
    if (typeof copy.label === 'string' && !copy.label.trim()) delete copy.label;
    if (copy.kind !== 'objectSet' && typeof copy.objectType === 'string' && !copy.objectType.trim()) {
      delete copy.objectType;
    }
    if (copy.expression && typeof copy.expression === 'object') {
      if (typeof copy.expression.source === 'string' && !copy.expression.source.trim()) {
        delete copy.expression.source;
      }
    }
    return copy;
  });

  const normalizedWidgets = packWidgetLayouts(
    app.widgets.map((w) => {
      const copy = cloneValue(w);
      copy.bindings = cloneValue(w.bindings ?? {});
      if (typeof copy.objectType === 'string' && !copy.objectType.trim()) delete copy.objectType;
      if (typeof copy.action === 'string' && !copy.action.trim()) delete copy.action;
      if (copy.config && isPlainObject(copy.config) && isPlainObject(copy.config.actionParamBindings)) {
        const cleanedBindings = {};
        for (const [param, spec] of Object.entries(copy.config.actionParamBindings)) {
          if (typeof spec === 'string' && !spec.trim()) continue;
          cleanedBindings[param] = spec;
        }
        copy.config.actionParamBindings = cleanedBindings;
      }
      return copy;
    }),
    gridColumns,
  );

  const normalizedApp = {
    id: app.id,
    title: app.title,
    version,
    ...(app.description !== undefined ? { description: app.description } : {}),
    variables: normalizedVariables,
    widgets: normalizedWidgets,
    layout: {
      columns: gridColumns,
      gap: app.layout?.gap ?? 16,
    },
  };

  return {
    valid: true,
    ok: true,
    order,
    app: normalizedApp,
  };
}

/**
 * Packs/normalizes every widget layout into complete server-compatible
 * `{ col: 1..12, row: 1..128, colSpan: 1..12, rowSpan: 1..12 }` coordinates.
 */
export function packWidgetLayouts(widgets, gridColumns = 12) {
  const cols = isPositiveInt(gridColumns, 1, 12) ? gridColumns : 12;
  let curRow = 1;
  let curCol = 1;
  let rowMaxSpan = 1;

  return widgets.map((w) => {
    const copy = cloneValue(w);
    if (copy.layout === undefined) return copy;

    const rawSpan = isPositiveInt(copy.layout.colSpan, 1, 12) ? copy.layout.colSpan : cols;
    const colSpan = Math.min(cols, Math.max(1, rawSpan));
    const rowSpan = isPositiveInt(copy.layout.rowSpan, 1, 12) ? copy.layout.rowSpan : 1;

    let col;
    let row;
    if (isPositiveInt(copy.layout.col, 1, 12) && isPositiveInt(copy.layout.row, 1, 128)) {
      col = Math.min(copy.layout.col, Math.max(1, cols - colSpan + 1));
      row = copy.layout.row;
      if (row > curRow || (row === curRow && col + colSpan > curCol)) {
        curRow = row;
        curCol = col + colSpan;
        rowMaxSpan = Math.max(rowMaxSpan, rowSpan);
        if (curCol > cols) {
          curRow = Math.min(128, curRow + rowMaxSpan);
          curCol = 1;
          rowMaxSpan = 1;
        }
      }
    } else {
      if (curCol + colSpan - 1 > cols) {
        curRow = Math.min(128, curRow + rowMaxSpan);
        curCol = 1;
        rowMaxSpan = 1;
      }
      col = curCol;
      row = curRow;
      rowMaxSpan = Math.max(rowMaxSpan, rowSpan);
      curCol += colSpan;
      if (curCol > cols) {
        curRow = Math.min(128, curRow + rowMaxSpan);
        curCol = 1;
        rowMaxSpan = 1;
      }
    }

    copy.layout = { col, row, colSpan, rowSpan };
    return copy;
  });
}

/**
 * Declarative evaluator for all 10 ReactiveVariable derived ops:
 * field, concat, count, sum, avg, min, max, filterEquals, coalesce, not.
 */
export function evaluateDerivedExpression(expression, getValue) {
  if (!isPlainObject(expression) || typeof expression.op !== 'string' || !DERIVED_OP_SET.has(expression.op)) {
    throw new Error(`Unsupported derived expression op "${String(expression?.op ?? '')}"`);
  }
  const readVar = (name) => {
    if (typeof name !== 'string' || !name || FORBIDDEN_KEYS.has(name)) return undefined;
    return typeof getValue === 'function' ? getValue(name) : undefined;
  };
  const primarySource = () => {
    if (typeof expression.source === 'string' && expression.source) return readVar(expression.source);
    if (Array.isArray(expression.args) && expression.args.length > 0) return readVar(expression.args[0]);
    return undefined;
  };

  switch (expression.op) {
    case 'field': {
      if (typeof expression.property !== 'string' || hasForbiddenSegment(expression.property)) {
        return undefined;
      }
      const src = primarySource();
      if (src === null || src === undefined) {
        return expression.value !== undefined ? expression.value : undefined;
      }
      const val = safeReadProp(src, expression.property);
      return val === undefined && expression.value !== undefined ? expression.value : val;
    }

    case 'concat': {
      const parts = [];
      if (typeof expression.source === 'string' && expression.source) {
        parts.push(readVar(expression.source));
      }
      if (Array.isArray(expression.args)) {
        for (const arg of expression.args) parts.push(readVar(arg));
      }
      const strParts = parts.map((p) => (p === null || p === undefined ? '' : String(p)));
      if (strParts.length === 0) {
        return expression.value === null || expression.value === undefined ? '' : String(expression.value);
      }
      if (strParts.length === 1 && expression.value !== undefined && expression.value !== null) {
        return strParts[0] + String(expression.value);
      }
      const sep = typeof expression.value === 'string' ? expression.value : '';
      return strParts.join(sep);
    }

    case 'count': {
      const items = extractItems(primarySource());
      if (!items) return 0;
      if (typeof expression.property === 'string' && expression.property) {
        if (hasForbiddenSegment(expression.property)) return 0;
        let total = 0;
        for (const item of items) {
          const v = safeReadProp(item, expression.property);
          if (expression.value !== undefined) {
            if (v === expression.value) total++;
          } else if (v !== null && v !== undefined) {
            total++;
          }
        }
        return total;
      }
      return items.length;
    }

    case 'sum':
    case 'avg':
    case 'min':
    case 'max': {
      let rawItems = extractItems(primarySource());
      if (!rawItems && Array.isArray(expression.args) && expression.args.length > 0) {
        rawItems = expression.args.map((arg) => readVar(arg));
      }
      if (!rawItems) {
        return expression.op === 'sum' ? 0 : null;
      }
      const hasProp = typeof expression.property === 'string' && expression.property.length > 0;
      if (hasProp && hasForbiddenSegment(expression.property)) {
        return expression.op === 'sum' ? 0 : null;
      }
      const numbers = [];
      for (const item of rawItems) {
        const raw = hasProp ? safeReadProp(item, expression.property) : item;
        const num = toFiniteNumber(raw);
        if (num !== null) numbers.push(num);
      }
      if (numbers.length === 0) {
        return expression.op === 'sum' ? 0 : null;
      }
      if (expression.op === 'sum') {
        let total = 0;
        for (const n of numbers) total += n;
        return total;
      }
      if (expression.op === 'avg') {
        let total = 0;
        for (const n of numbers) total += n;
        return total / numbers.length;
      }
      if (expression.op === 'min') {
        let best = numbers[0];
        for (let i = 1; i < numbers.length; i++) {
          if (numbers[i] < best) best = numbers[i];
        }
        return best;
      }
      // max
      let best = numbers[0];
      for (let i = 1; i < numbers.length; i++) {
        if (numbers[i] > best) best = numbers[i];
      }
      return best;
    }

    case 'filterEquals': {
      const prop = expression.property;
      if (typeof prop !== 'string' || hasForbiddenSegment(prop)) {
        return [];
      }
      const src = typeof expression.source === 'string' && expression.source ? readVar(expression.source) : undefined;
      const items = extractItems(src);
      if (items) {
        if (Array.isArray(expression.args) && expression.args.length > 0) {
          const target = readVar(expression.args[0]);
          if (target === undefined || target === null || target === '') return [...items];
          return items.filter((item) => safeReadProp(item, prop) === target);
        }
        if (expression.value !== undefined) {
          return items.filter((item) => safeReadProp(item, prop) === expression.value);
        }
        return [...items];
      }
      // If source was provided alongside a comparison value/args, source was an unpopulated collection.
      if (
        typeof expression.source === 'string' &&
        expression.source &&
        (expression.value !== undefined || (Array.isArray(expression.args) && expression.args.length > 0))
      ) {
        return [];
      }
      // Scalar -> filter map form: { [property]: value }
      const filterVal = typeof expression.source === 'string' && expression.source ? src : expression.value;
      if (filterVal === null || filterVal === undefined || filterVal === '') return {};
      return { [prop]: filterVal };
    }

    case 'coalesce': {
      const candidates = [];
      if (typeof expression.source === 'string' && expression.source) {
        candidates.push(readVar(expression.source));
      }
      if (Array.isArray(expression.args)) {
        for (const arg of expression.args) candidates.push(readVar(arg));
      }
      for (const val of candidates) {
        if (val !== null && val !== undefined) return val;
      }
      return expression.value !== undefined ? expression.value : null;
    }

    case 'not': {
      const src =
        typeof expression.source === 'string' && expression.source
          ? readVar(expression.source)
          : Array.isArray(expression.args) && expression.args.length > 0
            ? readVar(expression.args[0])
            : expression.value;
      return !Boolean(src);
    }

    default:
      throw new Error(`Unsupported derived expression op "${expression.op}"`);
  }
}

/**
 * Builds an ontology query payload from an objectSet ReactiveVariable and current store values.
 */
export function buildQueryFromVariable(variable, getValue) {
  const where = {};
  if (isPlainObject(variable.where)) {
    for (const [key, val] of Object.entries(variable.where)) {
      if (!hasForbiddenSegment(key) && isScalar(val)) {
        where[key] = val;
      }
    }
  }
  if (typeof variable.filterVar === 'string' && variable.filterVar && typeof getValue === 'function') {
    const dynamicFilter = getValue(variable.filterVar);
    if (isPlainObject(dynamicFilter)) {
      for (const [key, val] of Object.entries(dynamicFilter)) {
        if (hasForbiddenSegment(key)) continue;
        if (val === undefined || val === null || val === '') continue;
        if (isScalar(val)) where[key] = val;
      }
    }
  }
  const query = {
    type: variable.objectType,
    where,
    limit: variable.limit ?? 100,
  };
  if (variable.orderBy && typeof variable.orderBy.property === 'string' && !hasForbiddenSegment(variable.orderBy.property)) {
    query.orderBy = [
      {
        property: variable.orderBy.property,
        direction: variable.orderBy.direction === 'desc' ? 'desc' : 'asc',
      },
    ];
  }
  return query;
}

/**
 * Resolves action parameter bindings for an action-button widget from reactive variables and overrides.
 */
export function resolveActionParamBindings(widget, getValue, varByName, overrides = {}) {
  const params = {};
  const bindings = widget?.config?.actionParamBindings;
  if (isPlainObject(bindings)) {
    for (const [paramName, spec] of Object.entries(bindings)) {
      if (FORBIDDEN_KEYS.has(paramName)) continue;
      if (typeof spec === 'string') {
        if (varByName.has(spec)) {
          const val = getValue(spec);
          const varDef = varByName.get(spec);
          if (
            varDef?.kind === 'objectRef' &&
            val &&
            typeof val === 'object' &&
            val.ref &&
            typeof val.ref.type === 'string' &&
            typeof val.ref.id === 'string'
          ) {
            params[paramName] = { type: val.ref.type, id: val.ref.id };
          } else {
            params[paramName] = cloneValue(val);
          }
        } else if (spec.includes('.')) {
          const dotIdx = spec.indexOf('.');
          const root = spec.slice(0, dotIdx);
          const path = spec.slice(dotIdx + 1);
          if (varByName.has(root)) {
            params[paramName] = cloneValue(safeReadProp(getValue(root), path));
          } else {
            params[paramName] = spec;
          }
        } else {
          params[paramName] = spec;
        }
      } else if (isPlainObject(spec)) {
        if (Object.hasOwn(spec, 'literal')) {
          params[paramName] = cloneValue(spec.literal);
        } else if (typeof spec.var === 'string' && varByName.has(spec.var)) {
          const base = getValue(spec.var);
          params[paramName] = typeof spec.field === 'string' && spec.field
            ? cloneValue(safeReadProp(base, spec.field))
            : cloneValue(base);
        }
      } else {
        params[paramName] = cloneValue(spec);
      }
    }
  }
  if (isPlainObject(overrides)) {
    for (const [key, val] of Object.entries(overrides)) {
      if (!FORBIDDEN_KEYS.has(key)) params[key] = cloneValue(val);
    }
  }
  return params;
}

/**
 * Creates a reactive variable store with topological dependency propagation,
 * race-safe monotonic generation tokens for async objectSet queries, and action execution.
 */
export function createReactiveStore(rawApp, options = {}) {
  const { app, order } = validateWorkshopApp(rawApp);
  const { queryObjects, applyAction } = options;

  const varByName = new Map(app.variables.map((v) => [v.name, v]));
  const widgetById = new Map(app.widgets.map((w) => [w.id, w]));
  const orderIndex = new Map(order.map((name, idx) => [name, idx]));

  const directDependents = new Map(order.map((name) => [name, []]));
  for (const variable of app.variables) {
    for (const dep of extractVariableDeps(variable)) {
      directDependents.get(dep)?.push(variable.name);
    }
  }

  const values = new Map();
  const generations = new Map();
  const loadingVars = new Set();
  const errorVars = new Map();
  const varListeners = new Map();
  const allListeners = new Set();
  const statusListeners = new Set();

  const nextGeneration = (varName) => {
    const next = (generations.get(varName) ?? 0) + 1;
    generations.set(varName, next);
    return next;
  };

  const get = (varName) => values.get(varName);

  const snapshot = () => {
    const out = {};
    for (const variable of app.variables) {
      out[variable.name] = values.get(variable.name);
    }
    return out;
  };

  const notifyStatus = () => {
    for (const listener of statusListeners) {
      try {
        listener({
          loading: new Set(loadingVars),
          errors: new Map(errorVars),
        });
      } catch {
        // Isolate subscriber errors
      }
    }
  };

  const notifyChanged = (changedNames) => {
    if (!changedNames.length) return;
    const snap = snapshot();
    for (const name of changedNames) {
      const listeners = varListeners.get(name);
      if (!listeners) continue;
      const val = values.get(name);
      for (const listener of [...listeners]) {
        try {
          listener(val, name, snap);
        } catch {
          // Isolate subscriber errors
        }
      }
    }
    for (const listener of [...allListeners]) {
      try {
        listener(snap, [...changedNames]);
      } catch {
        // Isolate subscriber errors
      }
    }
  };

  // Initialize non-derived defaults first, then evaluate derived in topological order
  for (const name of order) {
    const v = varByName.get(name);
    if (v.kind === 'derived') continue;
    if (v.kind === 'objectSet') {
      values.set(name, Array.isArray(v.defaultValue) ? cloneValue(v.defaultValue) : []);
    } else if (v.kind === 'filter') {
      values.set(name, isPlainObject(v.defaultValue) ? cloneValue(v.defaultValue) : {});
    } else if (v.kind === 'boolean') {
      values.set(name, v.defaultValue !== undefined ? Boolean(v.defaultValue) : false);
    } else if (v.kind === 'objectRef' || v.kind === 'string' || v.kind === 'number') {
      values.set(name, v.defaultValue !== undefined ? cloneValue(v.defaultValue) : null);
    } else {
      values.set(name, v.defaultValue !== undefined ? cloneValue(v.defaultValue) : null);
    }
  }
  for (const name of order) {
    const v = varByName.get(name);
    if (v.kind === 'derived') {
      values.set(name, evaluateDerivedExpression(v.expression, get));
    }
  }

  function collectDownstream(seedNames) {
    const visited = new Set();
    const stack = [...seedNames];
    while (stack.length > 0) {
      const current = stack.pop();
      for (const dep of directDependents.get(current) ?? []) {
        if (!visited.has(dep)) {
          visited.add(dep);
          stack.push(dep);
        }
      }
    }
    return [...visited].sort((a, b) => (orderIndex.get(a) ?? 0) - (orderIndex.get(b) ?? 0));
  }

  function recomputeSyncDerived(seedNames) {
    const downstream = collectDownstream(seedNames);
    const updatedDerived = [];
    const triggeredObjectSets = [];

    for (const name of downstream) {
      const v = varByName.get(name);
      if (v.kind === 'derived') {
        const nextVal = evaluateDerivedExpression(v.expression, get);
        values.set(name, nextVal);
        updatedDerived.push(name);
      } else if (v.kind === 'objectSet') {
        triggeredObjectSets.push(name);
      }
    }
    return { updatedDerived, triggeredObjectSets };
  }

  async function runObjectSetQuery(varName) {
    const variable = varByName.get(varName);
    if (!variable || variable.kind !== 'objectSet') return;
    if (typeof queryObjects !== 'function') {
      // No query driver attached; recompute downstream derived against current array
      const { updatedDerived } = recomputeSyncDerived([varName]);
      notifyChanged(updatedDerived);
      return;
    }

    const gen = nextGeneration(varName);
    loadingVars.add(varName);
    errorVars.delete(varName);
    notifyStatus();

    const query = buildQueryFromVariable(variable, get);
    let rawResult;
    try {
      rawResult = await queryObjects(query, variable);
    } catch (error) {
      // Ignore stale failures if a newer generation superseded this request
      if (generations.get(varName) !== gen) return;
      loadingVars.delete(varName);
      errorVars.set(varName, error instanceof Error ? error.message : String(error));
      notifyStatus();
      return;
    }

    // Drop stale response if superseded by a newer generation token
    if (generations.get(varName) !== gen) return;

    const items = extractItems(rawResult) ?? [];
    loadingVars.delete(varName);
    errorVars.delete(varName);
    values.set(varName, items);

    const { updatedDerived, triggeredObjectSets } = recomputeSyncDerived([varName]);
    notifyStatus();
    notifyChanged([varName, ...updatedDerived]);

    if (triggeredObjectSets.length > 0) {
      await Promise.all(triggeredObjectSets.map((nextOs) => runObjectSetQuery(nextOs)));
    }
  }

  async function set(varName, value) {
    if (!varByName.has(varName)) {
      throw new Error(`Unknown workshop variable "${String(varName)}"`);
    }
    const variable = varByName.get(varName);
    if (variable.kind === 'derived') {
      throw new Error(`Cannot directly set derived variable "${varName}"`);
    }
    if (variable.kind === 'objectSet') {
      // Bump generation so any in-flight query cannot overwrite manually set rows
      nextGeneration(varName);
      loadingVars.delete(varName);
      errorVars.delete(varName);
    }

    const nextVal = variable.kind === 'objectSet'
      ? (extractItems(value) ?? [])
      : variable.kind === 'filter'
        ? (isPlainObject(value) ? cloneValue(value) : {})
        : cloneValue(value);

    values.set(varName, nextVal);

    // Synchronously recompute downstream derived variables before awaiting any async queries
    const { updatedDerived, triggeredObjectSets } = recomputeSyncDerived([varName]);
    notifyChanged([varName, ...updatedDerived]);

    if (triggeredObjectSets.length > 0) {
      await Promise.all(triggeredObjectSets.map((osName) => runObjectSetQuery(osName)));
    }
    return snapshot();
  }

  async function refresh(varNames) {
    let targets;
    if (varNames === undefined || varNames === null) {
      targets = order.filter((name) => varByName.get(name)?.kind === 'objectSet');
    } else {
      const list = Array.isArray(varNames) ? varNames : [varNames];
      targets = list
        .filter((name) => {
          if (!varByName.has(name)) {
            throw new Error(`Cannot refresh unknown variable "${String(name)}"`);
          }
          return varByName.get(name).kind === 'objectSet';
        })
        .sort((a, b) => (orderIndex.get(a) ?? 0) - (orderIndex.get(b) ?? 0));
    }

    if (targets.length === 0) {
      const changed = [];
      for (const name of order) {
        const v = varByName.get(name);
        if (v.kind === 'derived') {
          values.set(name, evaluateDerivedExpression(v.expression, get));
          changed.push(name);
        }
      }
      notifyChanged(changed);
      return snapshot();
    }

    // Execute objectSets respecting topological layering (root objectSets first)
    const targetSet = new Set(targets);
    const completed = new Set();
    const remaining = [...targets];

    while (remaining.length > 0) {
      const ready = [];
      for (const name of remaining) {
        const deps = extractVariableDeps(varByName.get(name));
        const blocked = deps.some((dep) => targetSet.has(dep) && !completed.has(dep));
        if (!blocked) ready.push(name);
      }
      const wave = ready.length > 0 ? ready : [remaining[0]];
      await Promise.all(wave.map((name) => runObjectSetQuery(name)));
      for (const name of wave) {
        completed.add(name);
        const idx = remaining.indexOf(name);
        if (idx >= 0) remaining.splice(idx, 1);
      }
    }

    return snapshot();
  }

  function subscribe(varName, listener) {
    if (!varByName.has(varName)) {
      throw new Error(`Cannot subscribe to unknown variable "${String(varName)}"`);
    }
    if (typeof listener !== 'function') {
      throw new Error('subscribe listener must be a function');
    }
    let setForVar = varListeners.get(varName);
    if (!setForVar) {
      setForVar = new Set();
      varListeners.set(varName, setForVar);
    }
    setForVar.add(listener);
    return () => {
      setForVar.delete(listener);
    };
  }

  function subscribeAll(listener) {
    if (typeof listener !== 'function') {
      throw new Error('subscribeAll listener must be a function');
    }
    allListeners.add(listener);
    return () => {
      allListeners.delete(listener);
    };
  }

  function subscribeStatus(listener) {
    if (typeof listener !== 'function') {
      throw new Error('subscribeStatus listener must be a function');
    }
    statusListeners.add(listener);
    return () => {
      statusListeners.delete(listener);
    };
  }

  async function executeAction(widgetOrId, overrides = {}) {
    const widget = typeof widgetOrId === 'string' ? widgetById.get(widgetOrId) : widgetOrId;
    if (!widget || typeof widget !== 'object') {
      throw new Error(`Unknown action widget "${String(widgetOrId ?? '')}"`);
    }
    if (typeof widget.action !== 'string' || !widget.action.trim()) {
      throw new Error(`Widget "${widget.id ?? 'unknown'}" does not configure an Ontology Action`);
    }
    if (typeof applyAction !== 'function') {
      throw new Error('applyAction handler is not configured on this reactive store');
    }
    const input = resolveActionParamBindings(widget, get, varByName, overrides);
    const result = await applyAction(widget.action, input, widget);
    const refreshVars = Array.isArray(widget.config?.refreshVars) ? widget.config.refreshVars : [];
    if (refreshVars.length > 0) {
      await refresh(refreshVars);
    }
    return {
      action: widget.action,
      input,
      result,
    };
  }

  return {
    get,
    set,
    snapshot,
    subscribe,
    subscribeAll,
    subscribeStatus,
    refresh,
    executeAction,
    getLoading: (varName) => loadingVars.has(varName),
    getError: (varName) => errorVars.get(varName) ?? null,
    getOrder: () => [...order],
    getApp: () => app,
  };
}

/**
 * Pure deterministic chart aggregation & series builder for bar, line, and scatter charts.
 */
export function buildChartSeries(rawObjects, config = {}) {
  const objects = extractItems(rawObjects) ?? [];
  const chartType = CHART_TYPE_SET.has(config?.chartType) ? config.chartType : 'bar';
  const xField = typeof config?.xField === 'string' && !hasForbiddenSegment(config.xField) ? config.xField : '';
  const yField = typeof config?.yField === 'string' && !hasForbiddenSegment(config.yField) ? config.yField : '';
  const aggOp = AGG_OP_SET.has(config?.aggOp)
    ? config.aggOp
    : (yField ? 'sum' : 'count');

  if (!objects.length || !xField) {
    return {
      chartType,
      xField,
      yField,
      aggOp,
      points: [],
      minX: 0,
      maxX: 0,
      minY: 0,
      maxY: 0,
    };
  }

  if (chartType === 'scatter') {
    const rawPoints = [];
    let allNumericX = true;
    for (const obj of objects) {
      const rawX = safeReadProp(obj, xField);
      const rawY = yField ? safeReadProp(obj, yField) : 1;
      const yNum = toFiniteNumber(rawY);
      if (yNum === null) continue;
      const xNum = toFiniteNumber(rawX);
      if (xNum === null) allNumericX = false;
      rawPoints.push({ obj, rawX, xNum, yNum });
    }

    const categoryIndex = new Map();
    const points = rawPoints.map((entry) => {
      const label = entry.rawX === null || entry.rawX === undefined ? '(空)' : String(entry.rawX);
      let xVal;
      if (allNumericX) {
        xVal = entry.xNum;
      } else {
        if (!categoryIndex.has(label)) categoryIndex.set(label, categoryIndex.size);
        xVal = categoryIndex.get(label);
      }
      return {
        label,
        x: xVal,
        rawX: entry.rawX,
        y: entry.yNum,
        count: 1,
        object: entry.obj,
        objects: [entry.obj],
      };
    });

    if (!points.length) {
      return { chartType, xField, yField, aggOp, points: [], minX: 0, maxX: 0, minY: 0, maxY: 0 };
    }
    let minX = points[0].x;
    let maxX = points[0].x;
    let minY = points[0].y;
    let maxY = points[0].y;
    for (const pt of points) {
      if (pt.x < minX) minX = pt.x;
      if (pt.x > maxX) maxX = pt.x;
      if (pt.y < minY) minY = pt.y;
      if (pt.y > maxY) maxY = pt.y;
    }
    return { chartType, xField, yField, aggOp, points, minX, maxX, minY, maxY };
  }

  // Grouped aggregation for bar & line charts
  const groups = new Map();
  for (const obj of objects) {
    const rawX = safeReadProp(obj, xField);
    const label = rawX === null || rawX === undefined || rawX === '' ? '(空)' : String(rawX);
    let bucket = groups.get(label);
    if (!bucket) {
      bucket = { label, rawX, objects: [] };
      groups.set(label, bucket);
    }
    bucket.objects.push(obj);
  }

  let buckets = [...groups.values()];

  // For line charts, sort ascending if all keys are finite numbers or ISO dates
  if (chartType === 'line' && buckets.length > 1) {
    const allNum = buckets.every((b) => toFiniteNumber(b.rawX) !== null);
    if (allNum) {
      buckets.sort((a, b) => toFiniteNumber(a.rawX) - toFiniteNumber(b.rawX));
    } else {
      const allDates = buckets.every((b) => typeof b.rawX === 'string' && ISO_DATE_RE.test(b.rawX.trim()) && !Number.isNaN(Date.parse(b.rawX)));
      if (allDates) {
        buckets.sort((a, b) => Date.parse(a.rawX) - Date.parse(b.rawX));
      }
    }
  }

  const points = buckets.map((bucket, idx) => {
    let y = 0;
    if (aggOp === 'count') {
      y = bucket.objects.length;
    } else {
      const nums = [];
      for (const obj of bucket.objects) {
        const num = toFiniteNumber(yField ? safeReadProp(obj, yField) : undefined);
        if (num !== null) nums.push(num);
      }
      if (nums.length > 0) {
        if (aggOp === 'sum') {
          y = nums.reduce((acc, n) => acc + n, 0);
        } else if (aggOp === 'avg') {
          y = nums.reduce((acc, n) => acc + n, 0) / nums.length;
        } else if (aggOp === 'min') {
          y = nums.reduce((acc, n) => (n < acc ? n : acc), nums[0]);
        } else if (aggOp === 'max') {
          y = nums.reduce((acc, n) => (n > acc ? n : acc), nums[0]);
        }
      }
    }
    return {
      label: bucket.label,
      x: bucket.rawX,
      index: idx,
      y,
      count: bucket.objects.length,
      objects: bucket.objects,
    };
  });

  if (!points.length) {
    return { chartType, xField, yField, aggOp, points: [], minX: 0, maxX: 0, minY: 0, maxY: 0 };
  }
  let minY = chartType === 'bar' ? 0 : points[0].y;
  let maxY = points[0].y;
  for (const pt of points) {
    if (pt.y < minY) minY = pt.y;
    if (pt.y > maxY) maxY = pt.y;
  }
  if (chartType === 'bar' && maxY < 0) maxY = 0;

  return {
    chartType,
    xField,
    yField,
    aggOp,
    points,
    minX: 0,
    maxX: Math.max(0, points.length - 1),
    minY,
    maxY,
  };
}
