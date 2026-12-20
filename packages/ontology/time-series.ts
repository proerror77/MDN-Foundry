import { z } from 'zod';

export const timeSeriesFormat = 'eigos-timeseries';
export const timeSeriesRefFormat = 'eigos-timeseries-ref';
export const maxTimeSeriesPoints = 10_000;
export const timeSeriesRefSchema = z.strictObject({
  sync: z.string().min(1).max(80),
  seriesId: z.string().min(1).max(200),
  valueKind: z.enum(['numeric', 'string']).default('numeric'),
  unit: z.string().min(1).max(40).optional(),
});
export type TimeSeriesRef = z.infer<typeof timeSeriesRefSchema>;
export const timeSeriesRefJsonSchema = {
  type: 'object',
  format: timeSeriesRefFormat,
  properties: {
    sync: { type: 'string', minLength: 1, maxLength: 80 },
    seriesId: { type: 'string', minLength: 1, maxLength: 200 },
    valueKind: { type: 'string', enum: ['numeric', 'string'] },
    unit: { type: 'string', minLength: 1, maxLength: 40 },
  },
  required: ['sync', 'seriesId'],
  additionalProperties: false,
};
export const timeSeriesJsonSchema = {
  type: 'array', format: timeSeriesFormat, maxItems: maxTimeSeriesPoints,
  items: {
    type: 'object', properties: { t: { type: 'string', format: 'date-time' }, v: { type: 'number' } },
    required: ['t', 'v'], additionalProperties: false,
  },
};
export const timeSeriesSchema = z.array(z.strictObject({ t: z.iso.datetime({ offset: true }), v: z.number() }))
  .max(maxTimeSeriesPoints).superRefine((points, context) => {
    let previous = Number.NEGATIVE_INFINITY;
    for (const [index, point] of points.entries()) {
      const time = Date.parse(point.t);
      if (!Number.isFinite(time) || time <= previous) {
        context.addIssue({ code: 'custom', path: [index, 't'], message: 'Time series timestamps must increase' });
        return;
      }
      previous = time;
    }
  });
export type TimeSeries = z.infer<typeof timeSeriesSchema>;
export type TimeSeriesAggregate = 'sum' | 'avg' | 'min' | 'max';
type Field = { path: (string | '*')[]; kind: 'inline' | 'ref' };
type SeriesIssue = { path: (string | number)[]; message: string };

const isPlainSchema = (value: unknown): value is Record<string, unknown> =>
  value !== null && typeof value === 'object' && !Array.isArray(value);

const isCompatibleType = (type: unknown, expected: 'array' | 'object'): boolean =>
  type === expected
  || (Array.isArray(type) && type.includes(expected) && type.every(item => item === expected || item === 'null'));

const allowsArrayType = (type: unknown): boolean =>
  type === undefined || type === 'array' || (Array.isArray(type) && type.includes('array'));

const seriesFieldSchemas = new WeakMap<Field[], Record<string, unknown>>();
const seriesBranchValidators = new WeakMap<Record<string, unknown>, z.ZodType>();

function branchValidator(schema: Record<string, unknown>): z.ZodType {
  let cached = seriesBranchValidators.get(schema);
  if (!cached) {
    cached = z.fromJSONSchema(schema);
    seriesBranchValidators.set(schema, cached);
  }
  return cached;
}

/** Resolve the time series markers used for stored properties and structured model arguments or results. */
export function timeSeriesFields(schema: unknown, path: Field['path'] = []): Field[] {
  if (!isPlainSchema(schema)) return [];
  const collected: Field[] = [];
  const seen = new Set<string>();
  const add = (field: Field) => {
    const key = JSON.stringify([field.path, field.kind]);
    if (!seen.has(key)) {
      seen.add(key);
      collected.push(field);
    }
  };
  const walk = (node: unknown, currentPath: Field['path']) => {
    if (!isPlainSchema(node)) return;
    const {
      type,
      format,
      properties,
      patternProperties,
      additionalProperties,
      items,
      prefixItems,
      allOf,
      anyOf,
      oneOf,
    } = node;
    if (format === timeSeriesFormat) {
      if (!isCompatibleType(type, 'array')) throw new Error('Time series format requires array type');
      add({ path: currentPath, kind: 'inline' });
    } else if (format === timeSeriesRefFormat) {
      if (!isCompatibleType(type, 'object')) throw new Error('Time series ref format requires object type');
      add({ path: currentPath, kind: 'ref' });
    }
    if (isPlainSchema(properties)) {
      for (const [key, child] of Object.entries(properties)) walk(child, [...currentPath, key]);
    }
    if (isPlainSchema(patternProperties)) {
      for (const child of Object.values(patternProperties)) walk(child, [...currentPath, '*']);
    }
    if (isPlainSchema(additionalProperties)) {
      walk(additionalProperties, [...currentPath, '*']);
    }
    if (allowsArrayType(type)) {
      if (Array.isArray(prefixItems)) {
        prefixItems.forEach((child, index) => walk(child, [...currentPath, String(index)]));
      }
      if (isPlainSchema(items)) walk(items, [...currentPath, '*']);
    }
    for (const branches of [allOf, anyOf, oneOf]) {
      if (Array.isArray(branches)) {
        for (const branch of branches) walk(branch, currentPath);
      }
    }
  };
  walk(schema, path);
  if (collected.length) seriesFieldSchemas.set(collected, schema);
  return collected;
}

function validateSeriesNode(node: unknown, value: unknown, path: (string | number)[]): SeriesIssue[] {
  if (value === undefined || value === null || !isPlainSchema(node)) return [];
  const issues: SeriesIssue[] = [];
  const {
    format,
    properties,
    patternProperties,
    additionalProperties,
    items,
    prefixItems,
    allOf,
    anyOf,
    oneOf,
  } = node;
  if (format === timeSeriesFormat || format === timeSeriesRefFormat) {
    const parsed = format === timeSeriesRefFormat ? timeSeriesRefSchema.safeParse(value) : timeSeriesSchema.safeParse(value);
    if (!parsed.success) {
      for (const issue of parsed.error.issues) {
        issues.push({
          path: [...path, ...issue.path.map(segment => typeof segment === 'symbol' ? String(segment) : segment)],
          message: issue.message,
        });
      }
    }
  }
  if (typeof value === 'object' && !Array.isArray(value)) {
    const record = value as Record<string, unknown>;
    const declared = isPlainSchema(properties) ? properties : undefined;
    const patterns: [RegExp, unknown][] = [];
    if (isPlainSchema(patternProperties)) {
      for (const [pattern, child] of Object.entries(patternProperties)) {
        try { patterns.push([new RegExp(pattern), child]); } catch { /* ignore invalid regex */ }
      }
    }
    if (declared) {
      for (const [key, child] of Object.entries(declared)) {
        if (Object.hasOwn(record, key)) issues.push(...validateSeriesNode(child, record[key], [...path, key]));
      }
    }
    if (patterns.length) {
      for (const [key, childVal] of Object.entries(record)) {
        for (const [re, childSchema] of patterns) {
          if (re.test(key)) issues.push(...validateSeriesNode(childSchema, childVal, [...path, key]));
        }
      }
    }
    if (isPlainSchema(additionalProperties)) {
      for (const [key, childVal] of Object.entries(record)) {
        if (declared && Object.hasOwn(declared, key)) continue;
        if (patterns.some(([re]) => re.test(key))) continue;
        issues.push(...validateSeriesNode(additionalProperties, childVal, [...path, key]));
      }
    }
  }
  if (Array.isArray(value)) {
    const prefix = Array.isArray(prefixItems) ? prefixItems : [];
    for (let index = 0; index < value.length; index++) {
      if (index < prefix.length) {
        issues.push(...validateSeriesNode(prefix[index], value[index], [...path, index]));
      } else if (isPlainSchema(items)) {
        issues.push(...validateSeriesNode(items, value[index], [...path, index]));
      }
    }
  }
  if (Array.isArray(allOf)) {
    for (const branch of allOf) issues.push(...validateSeriesNode(branch, value, path));
  }
  const evaluateBranch = (branch: unknown): { ok: boolean; structural: boolean; issues: SeriesIssue[] } => {
    if (branch === false) return { ok: false, structural: false, issues: [] };
    if (branch === true || !isPlainSchema(branch)) return { ok: true, structural: true, issues: [] };
    if (!branchValidator(branch).safeParse(value).success) return { ok: false, structural: false, issues: [] };
    const branchIssues = validateSeriesNode(branch, value, path);
    return { ok: branchIssues.length === 0, structural: true, issues: branchIssues };
  };
  if (Array.isArray(anyOf)) {
    const results = anyOf.map(evaluateBranch);
    if (!results.some(result => result.ok)) {
      const semantic = results.filter(result => result.structural).flatMap(result => result.issues);
      if (semantic.length) issues.push(...semantic);
      else issues.push({ path, message: 'Value does not satisfy any time series schema branch' });
    }
  }
  if (Array.isArray(oneOf)) {
    const results = oneOf.map(evaluateBranch);
    const passed = results.filter(result => result.ok).length;
    if (passed === 0) {
      const semantic = results.filter(result => result.structural).flatMap(result => result.issues);
      if (semantic.length) issues.push(...semantic);
      else issues.push({ path, message: 'Value does not satisfy any time series oneOf schema branch' });
    } else if (passed > 1) {
      issues.push({ path, message: 'Value matches more than one time series oneOf schema branch' });
    }
  }
  return issues;
}

export function validateTimeSeriesFields(fields: Field[], data: unknown, context: z.RefinementCtx) {
  const rootSchema = seriesFieldSchemas.get(fields);
  if (rootSchema) {
    const seen = new Set<string>();
    for (const issue of validateSeriesNode(rootSchema, data, [])) {
      const key = JSON.stringify([issue.path, issue.message]);
      if (seen.has(key)) continue;
      seen.add(key);
      context.addIssue({ code: 'custom', message: issue.message, path: issue.path });
    }
    return;
  }
  function validate(value: unknown, selectors: Field['path'], kind: Field['kind'], path: (string | number)[]) {
    if (value === undefined || value === null) return;
    const [key, ...rest] = selectors;
    if (key === undefined) {
      const parsed = kind === 'ref' ? timeSeriesRefSchema.safeParse(value) : timeSeriesSchema.safeParse(value);
      if (!parsed.success) for (const issue of parsed.error.issues)
        context.addIssue({ code: 'custom', message: issue.message, path: [...path, ...issue.path] });
    } else if (key === '*') {
      if (Array.isArray(value)) value.forEach((item, index) => validate(item, rest, kind, [...path, index]));
      else if (typeof value === 'object') {
        for (const [childKey, childVal] of Object.entries(value as Record<string, unknown>)) {
          validate(childVal, rest, kind, [...path, childKey]);
        }
      }
    } else if (typeof value === 'object') validate((value as Record<string, unknown>)[key], rest, kind, [...path, key]);
  }
  for (const field of fields) validate(data, field.path, field.kind, []);
}

/** Compute successive windows in a linear scan. Each output is timestamped at the last point of the window. */
export function timeSeriesWindows(points: TimeSeries, options: { size: number; step: number }, aggregate: TimeSeriesAggregate): TimeSeries {
  const { size, step } = options;
  const result: TimeSeries = [];
  const extrema = aggregate === 'min' || aggregate === 'max';
  const queue: number[] = [];
  let head = 0, sum = 0;
  for (const [index, point] of points.entries()) {
    if (extrema) {
      while (head < queue.length && queue[head]! <= index - size) head++;
      while (queue.length > head) {
        const previous = points[queue.at(-1)!]!.v;
        if (aggregate === 'min' ? previous < point.v : previous > point.v) break;
        queue.pop();
      }
      queue.push(index);
    } else {
      sum += point.v;
      if (index >= size) sum -= points[index - size]!.v;
    }
    const first = index - size + 1;
    if (first < 0 || first % step) continue;
    const value = extrema ? points[queue[head]!]!.v : aggregate === 'avg' ? sum / size : sum;
    if (!Number.isFinite(value)) throw new Error('Time series window exceeds numeric precision');
    result.push({ t: point.t, v: value });
  }
  return result;
}
