import { Worker } from 'node:worker_threads';
import { z } from 'zod';
import { canonical, Conflict } from '../core/identity.js';
import {
  crsSchema,
  geoshapePolygonInputSchema,
  pointMatchesBBox,
  pointMatchesDistance,
  pointMatchesPolygon,
  type Crs,
  type GeoPolygonInput,
} from '../ontology/geospatial.js';
import type { ObjectData } from '../ontology/schema.js';
import { propertyPathSchema } from '../ontology/property-path.js';
export { propertyPathSchema } from '../ontology/property-path.js';

const scalar = z.union([z.string(), z.number().finite(), z.boolean(), z.null()]);

/** Shared Wave 2 full-text tokenizer: NFKC -> lowercase -> contiguous Unicode alphanumeric runs. */
export function tokenizeFullText(text: string): string[] {
  const normalized = text.normalize('NFKC').toLowerCase();
  const matches = normalized.match(/[\p{L}\p{N}]+/gu);
  return matches ?? [];
}

export function matchesFullTextQuery(text: string, query: string, match: 'all' | 'any' = 'all'): boolean {
  const qTokens = tokenizeFullText(query);
  if (!qTokens.length) return false;
  const docTokens = new Set(tokenizeFullText(text));
  if (!docTokens.size) return false;
  return match === 'any'
    ? qTokens.some(token => docTokens.has(token))
    : qTokens.every(token => docTokens.has(token));
}

export function matchesPhraseQuery(text: string, query: string): boolean {
  const qTokens = tokenizeFullText(query);
  if (!qTokens.length) return false;
  const docTokens = tokenizeFullText(text);
  if (docTokens.length < qTokens.length) return false;
  outer: for (let i = 0; i <= docTokens.length - qTokens.length; i++) {
    for (let j = 0; j < qTokens.length; j++) {
      if (docTokens[i + j] !== qTokens[j]) continue outer;
    }
    return true;
  }
  return false;
}

export function matchesPrefixQuery(text: string, query: string): boolean {
  const qTokens = tokenizeFullText(query);
  if (!qTokens.length) return false;
  const docTokens = tokenizeFullText(text);
  if (!docTokens.length) return false;
  return qTokens.every(q => docTokens.some(d => d.startsWith(q)));
}

export type Predicate =
  | { op: 'all'; predicates: Predicate[] }
  | { op: 'any'; predicates: Predicate[] }
  | { op: 'not'; predicate: Predicate }
  | {
      op: 'eq' | 'ne' | 'gt' | 'gte' | 'lt' | 'lte' | 'contains' | 'text' | 'regex';
      property: string;
      value: string | number | boolean | null;
    }
  | { op: 'fullText'; property: string; value: string; match?: 'all' | 'any' }
  | { op: 'phrase' | 'prefix'; property: string; value: string }
  | { op: 'in'; property: string; values: (string | number | boolean | null)[] }
  | {
      op: 'withinBBox';
      property: string;
      crs: Crs;
      minLat: number;
      minLng: number;
      maxLat: number;
      maxLng: number;
    }
  | {
      op: 'withinDistanceMeters';
      property: string;
      crs: Crs;
      lat: number;
      lng: number;
      meters: number;
    }
  | {
      op: 'withinPolygon';
      property: string;
      crs: Crs;
      polygon: GeoPolygonInput;
    };
const recursivePredicate: z.ZodType<Predicate> = z.lazy(() =>
  z.discriminatedUnion('op', [
    z.strictObject({ op: z.enum(['all', 'any']), predicates: z.array(recursivePredicate).min(1).max(30) }),
    z.strictObject({ op: z.literal('not'), predicate: recursivePredicate }),
    z.strictObject({ op: z.enum(['eq', 'ne', 'contains']), property: propertyPathSchema, value: scalar }),
    z.strictObject({
      op: z.enum(['gt', 'gte', 'lt', 'lte']),
      property: propertyPathSchema,
      value: z.union([z.string(), z.number().finite()]),
    }),
    z.strictObject({
      op: z.literal('text'),
      property: propertyPathSchema,
      value: z.string().min(1).max(32000),
    }),
    z.strictObject({
      op: z.literal('fullText'),
      property: propertyPathSchema,
      value: z.string().min(1).max(32000),
      match: z.enum(['all', 'any']).optional(),
    }),
    z.strictObject({
      op: z.literal('phrase'),
      property: propertyPathSchema,
      value: z.string().min(1).max(32000),
    }),
    z.strictObject({
      op: z.literal('prefix'),
      property: propertyPathSchema,
      value: z.string().min(1).max(1024),
    }),
    z.strictObject({ op: z.literal('regex'), property: propertyPathSchema, value: z.string().max(256) }),
    z.strictObject({ op: z.literal('in'), property: propertyPathSchema, values: z.array(scalar).max(100) }),
    z.strictObject({
      op: z.literal('withinBBox'),
      property: propertyPathSchema,
      crs: crsSchema,
      minLat: z.number().finite().min(-90).max(90),
      minLng: z.number().finite().min(-180).max(180),
      maxLat: z.number().finite().min(-90).max(90),
      maxLng: z.number().finite().min(-180).max(180),
    }),
    z.strictObject({
      op: z.literal('withinDistanceMeters'),
      property: propertyPathSchema,
      crs: crsSchema,
      lat: z.number().finite().min(-90).max(90),
      lng: z.number().finite().min(-180).max(180),
      meters: z.number().finite().min(0).max(25_000_000),
    }),
    z.strictObject({
      op: z.literal('withinPolygon'),
      property: propertyPathSchema,
      crs: crsSchema,
      polygon: geoshapePolygonInputSchema,
    }),
  ]),
);
export const predicateSchema = z
  .unknown()
  .refine((input) => {
    const pending = [{ input, depth: 0 }];
    let nodes = 0;
    while (pending.length) {
      const current = pending.pop()!;
      if (++nodes > 10000 || current.depth > 40) return false;
      if (Array.isArray(current.input))
        pending.push(...current.input.map((input) => ({ input, depth: current.depth + 1 })));
      else if (current.input && typeof current.input === 'object')
        pending.push(...Object.values(current.input).map((input) => ({ input, depth: current.depth + 1 })));
    }
    return true;
  }, 'Filter is too large or deeply nested')
  .pipe(recursivePredicate);
export const orderSchema = z
  .array(z.strictObject({ property: propertyPathSchema, direction: z.enum(['asc', 'desc']).default('asc') }))
  .min(1)
  .max(5);
export function predicateFields(predicate?: Predicate): string[] {
  if (!predicate) return [];
  const fields = new Set<string>(),
    pending = [{ predicate, depth: 0 }];
  let nodes = 0;
  while (pending.length) {
    const current = pending.pop()!;
    if (++nodes > 100 || current.depth > 12) throw new Conflict('Filter exceeds its expression limit');
    const value = current.predicate;
    if (value.op === 'all' || value.op === 'any')
      pending.push(...value.predicates.map((predicate) => ({ predicate, depth: current.depth + 1 })));
    else if (value.op === 'not') pending.push({ predicate: value.predicate, depth: current.depth + 1 });
    else fields.add(value.property);
  }
  return [...fields];
}
export function nestedValue(properties: Record<string, unknown>, path: string): unknown {
  let value: unknown = properties;
  for (const key of path.split('.')) {
    if (value === null || typeof value !== 'object' || !Object.hasOwn(value, key)) return null;
    value = Reflect.get(value, key);
  }
  return value ?? null;
}
const regexKey = (pattern: string, value: string) => canonical([pattern, value]);

const MAX_WARM_REGEX_WORKERS = 4;
const REGEX_DEADLINE_MS = 1000;
const REGEX_WORKER_SCRIPT = `
const { parentPort } = require('node:worker_threads');
const compiled = new Map();
parentPort.on('message', ({ id, items }) => {
  try {
    const matches = new Array(items.length);
    for (let i = 0; i < items.length; i++) {
      const { pattern, text } = items[i];
      let re = compiled.get(pattern);
      if (!re) {
        re = new RegExp(pattern, 'u');
        if (compiled.size >= 256) {
          const oldest = compiled.keys().next().value;
          if (oldest !== undefined) compiled.delete(oldest);
        }
        compiled.set(pattern, re);
      }
      matches[i] = re.test(text);
    }
    parentPort.postMessage({ id, matches });
  } catch {
    parentPort.postMessage({ id, error: 'Invalid regular expression' });
  }
});
parentPort.postMessage({ ready: true });
`;

const idleRegexWorkers: Worker[] = [];
let nextRegexRequestId = 0;
let regexWorkersSpawned = 0;

/** Diagnostic counters for the warm regex worker pool. */
export function regexWorkerPoolStats() {
  return { spawned: regexWorkersSpawned, idle: idleRegexWorkers.length };
}

async function acquireRegexWorker(): Promise<Worker> {
  while (idleRegexWorkers.length > 0) {
    const worker = idleRegexWorkers.pop()!;
    worker.removeAllListeners('error');
    worker.removeAllListeners('exit');
    worker.ref();
    return worker;
  }
  regexWorkersSpawned++;
  const worker = new Worker(REGEX_WORKER_SCRIPT, { eval: true, execArgv: [] });
  await new Promise<void>((resolve, reject) => {
    const onMsg = (msg: { ready?: boolean }) => {
      if (!msg?.ready) return;
      cleanup();
      resolve();
    };
    const onErr = (err: Error) => {
      cleanup();
      reject(err);
    };
    const onExit = (code: number) => {
      cleanup();
      reject(new Error(`Regex worker exited during startup with code ${code}`));
    };
    const cleanup = () => {
      worker.off('message', onMsg);
      worker.off('error', onErr);
      worker.off('exit', onExit);
    };
    worker.on('message', onMsg);
    worker.on('error', onErr);
    worker.on('exit', onExit);
  });
  return worker;
}

function releaseRegexWorker(worker: Worker): void {
  if (idleRegexWorkers.length >= MAX_WARM_REGEX_WORKERS) {
    void worker.terminate();
    return;
  }
  const evict = () => {
    const idx = idleRegexWorkers.indexOf(worker);
    if (idx >= 0) idleRegexWorkers.splice(idx, 1);
  };
  worker.once('error', evict);
  worker.once('exit', evict);
  worker.unref();
  idleRegexWorkers.push(worker);
}

/** Terminates any idle warm regex workers (used by tests or shutdown hooks). */
export async function closeRegexWorkerPool(): Promise<void> {
  const workers = idleRegexWorkers.splice(0);
  await Promise.allSettled(workers.map(w => w.terminate()));
}

/** User regexes execute in a warm worker pool with a strict 1,000ms deadline so pathological patterns cannot block the server. */
export async function regexMatches(
  predicate: Predicate | undefined,
  objects: ObjectData[],
): Promise<Map<string, boolean>> {
  if (!predicate) return new Map();
  predicateFields(predicate);
  const predicates: Predicate[] = [predicate],
    expressions: { property: string; value: string }[] = [];
  while (predicates.length) {
    const item = predicates.pop()!;
    if (item.op === 'all' || item.op === 'any') predicates.push(...item.predicates);
    else if (item.op === 'not') predicates.push(item.predicate);
    else if (item.op === 'regex') {
      if (typeof item.value !== 'string' || item.value.length > 256)
        throw new Conflict('Regex patterns must be strings of at most 256 characters');
      try {
        new RegExp(item.value, 'u');
      } catch {
        throw new Conflict('Invalid regular expression');
      }
      expressions.push({ property: item.property, value: item.value });
    }
  }
  if (!expressions.length) return new Map();
  const cases = new Map<string, { pattern: string; text: string }>();
  for (const expression of expressions)
    for (const object of objects) {
      const value = nestedValue(object.properties, expression.property);
      if (typeof value !== 'string') continue;
      if (value.length > 65536) throw new Conflict('Regex input exceeds 65536 characters');
      cases.set(regexKey(expression.value, value), { pattern: expression.value, text: value });
      if (cases.size > 50000) throw new Conflict('Regex evaluation exceeds 50000 distinct comparisons');
    }
  if (cases.size === 0) return new Map();

  const reqId = ++nextRegexRequestId;
  const worker = await acquireRegexWorker();
  let healthy = false;
  try {
    const matches = await new Promise<boolean[]>((resolve, reject) => {
      let settled = false;
      const cleanupListeners = () => {
        clearTimeout(timer);
        worker.off('message', onMessage);
        worker.off('error', onError);
        worker.off('exit', onExit);
      };
      const timer = setTimeout(() => {
        if (settled) return;
        settled = true;
        cleanupListeners();
        reject(new Conflict('Regex evaluation exceeded its one-second deadline'));
      }, REGEX_DEADLINE_MS);
      const onError = (error: Error) => {
        if (settled) return;
        settled = true;
        cleanupListeners();
        reject(error);
      };
      const onExit = (code: number) => {
        if (settled) return;
        settled = true;
        cleanupListeners();
        reject(new Error(`Regex worker exited unexpectedly with code ${code}`));
      };
      const onMessage = (message: { id?: number; matches?: boolean[]; error?: string }) => {
        if (settled || message.id !== reqId) return;
        settled = true;
        healthy = true;
        cleanupListeners();
        if (message.error) reject(new Conflict(message.error));
        else resolve(message.matches!);
      };
      worker.on('error', onError);
      worker.on('exit', onExit);
      worker.on('message', onMessage);
      worker.postMessage({ id: reqId, items: [...cases.values()] });
    });
    return new Map([...cases.keys()].map((key, index) => [key, matches[index]!]));
  } finally {
    if (healthy) {
      releaseRegexWorker(worker);
    } else {
      await worker.terminate();
    }
  }
}
export function matchesPredicate(
  predicate: Predicate,
  properties: Record<string, unknown>,
  regex: Map<string, boolean>,
): boolean {
  if (predicate.op === 'all')
    return predicate.predicates.every((item) => matchesPredicate(item, properties, regex));
  if (predicate.op === 'any')
    return predicate.predicates.some((item) => matchesPredicate(item, properties, regex));
  if (predicate.op === 'not') return !matchesPredicate(predicate.predicate, properties, regex);
  const value = nestedValue(properties, predicate.property);
  if (predicate.op === 'withinBBox') return pointMatchesBBox(value, predicate, predicate.property);
  if (predicate.op === 'withinDistanceMeters') return pointMatchesDistance(value, predicate, predicate.property);
  if (predicate.op === 'withinPolygon') return pointMatchesPolygon(value, predicate, predicate.property);
  if (predicate.op === 'in')
    return predicate.values.some((candidate) => canonical(value) === canonical(candidate));
  const expected = predicate.value;
  if (predicate.op === 'eq') return canonical(value) === canonical(expected);
  if (predicate.op === 'ne') return canonical(value) !== canonical(expected);
  if (predicate.op === 'contains')
    return typeof value === 'string' && typeof expected === 'string'
      ? value.includes(expected)
      : Array.isArray(value) && value.some((item) => canonical(item) === canonical(expected));
  if (predicate.op === 'text')
    return (
      typeof value === 'string' &&
      typeof expected === 'string' &&
      expected.trim().length > 0 &&
      expected
        .normalize('NFKC')
        .toLowerCase()
        .split(/\s+/)
        .filter(Boolean)
        .every((term) => value.normalize('NFKC').toLowerCase().includes(term))
    );
  if (predicate.op === 'fullText')
    return typeof value === 'string' && typeof expected === 'string' && matchesFullTextQuery(value, expected, predicate.match ?? 'all');
  if (predicate.op === 'phrase')
    return typeof value === 'string' && typeof expected === 'string' && matchesPhraseQuery(value, expected);
  if (predicate.op === 'prefix')
    return typeof value === 'string' && typeof expected === 'string' && matchesPrefixQuery(value, expected);
  if (predicate.op === 'regex')
    return (
      typeof value === 'string' &&
      typeof expected === 'string' &&
      regex.get(regexKey(expected, value)) === true
    );
  if (
    value === null ||
    expected === null ||
    typeof value !== typeof expected ||
    !['number', 'string'].includes(typeof value)
  )
    return false;
  const compared = compareValues(value, expected);
  if (predicate.op === 'gt') return compared > 0;
  if (predicate.op === 'gte') return compared >= 0;
  if (predicate.op === 'lt') return compared < 0;
  return compared <= 0;
}
export function compareValues(left: unknown, right: unknown): number {
  if (left === null || left === undefined) return right === null || right === undefined ? 0 : 1;
  if (right === null || right === undefined) return -1;
  if (typeof left !== typeof right || !['string', 'number', 'boolean'].includes(typeof left))
    throw new Conflict('Ordering requires comparable scalar properties');
  return left < right ? -1 : left > right ? 1 : 0;
}
