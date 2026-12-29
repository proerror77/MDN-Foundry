import { spawn, type ChildProcess } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { createInterface } from 'node:readline';
import { canonical, Conflict, digest, InvalidInput, NotFound, PermissionDenied, ServiceUnavailable } from '../../core/identity.js';
import { foundryEnv } from '../../core/env-compat.js';
import { combineClassification, marksClassification, sensitivityRank, type Classification } from '../../ontology/classification.js';
import { documentChunkType } from '../../ontology/documents.js';
import { validator } from '../../ontology/model.js';
import { processLogTarget } from '../../ontology/process-definition.js';
import type { ObjectData, ObjectRef } from '../../ontology/schema.js';
import type { Access } from '../access.js';
import { latestCommit } from '../change-feed.js';
import { commitWatermarksSql } from '../commit-watermarks.js';
import type { Database } from '../database.js';
import type { PublishedOntology } from '../metadata.js';
import { projectView } from '../object-view.js';
import type { Objects } from '../objects.js';
import type { z } from 'zod';
import { compareValues, nestedValue } from '../query-filter.js';
import type { querySchema } from '../objects.js';
import { scenarioMetadataType } from '../scenario-metadata.js';
import {
  compileAggregate, compileFollow, compileQueryOrder, compileSet, loadedColumns, showsType, storedPushdown,
  type KernelDerived, type KernelPlan, type KernelPredicate,
} from './plan.js';

type ParentRead = { type: string; count: number; rank?: number | null; compartments?: string[]; ids?: string[]; overLimit?: true; markings?: string[] };
/** What the kernel read of one type: the rows the reference reads to evaluate the same set. */
type Reads = { type: string; count: number; rank?: number | null; compartments?: string[]; ids?: string[]; overLimit?: true; markings?: string[];
  /** Stored classified properties present and visible on at least one read row. */
  classifiedFields?: string[];
  /** Some rows read are rows the reference reads with their derived values. */
  enriched?: true;
  /** Policy-guarded derived properties permitted on at least one enriched row. */
  enrichedDerived?: string[];
  /** Linked parent rows read via `parentFilters` (`BusinessDocumentChunk` -> `BusinessDocument`, `ProcessLog` -> parent). */
  parentRead?: ParentRead }[];
/** `commit` is the owner's last commit the answer reflects; `commits` maps each queried scope to its applied commit. */
/** `membership` digests the members, so a cursor can tell whether they changed between pages. */
type HydratedKernelRow = { type: string; id: string; revision: number; properties: Record<string, unknown>; derived?: Record<string, unknown> };
type PageResponse = { total: number; refs: ObjectRef[]; hydrated?: HydratedKernelRow[]; types: string[]; membership: string; reads: Reads; commit: number; commits?: Record<string, number>; elapsedMs: number };
type SetBounds = 'complete' | 'storedPage' | 'storedAggregate';
const completeSetLimit = 10_000;
const aggregateGroupLimit = 10_000;
type AggregateResponse = { count: number; items: { group: Record<string, unknown>; metrics: Record<string, number | null> }[]; reads: Reads; commit: number; commits?: Record<string, number>; elapsedMs: number };
/** `membership` digests the members and the values they are ordered by. */
type QueryResponse = { total: number; refs: ObjectRef[]; hydrated?: HydratedKernelRow[]; membership: string; reads: Reads; commit: number; commits?: Record<string, number>; elapsedMs: number };
export type KernelSqlColumn = { name: string; dataType: string };
export type KernelSqlResponse = {
  columns: KernelSqlColumn[];
  rows: Record<string, unknown>[];
  rowCount: number;
  truncated: boolean;
  executionMs: number;
  explainPlan?: string;
  reads?: Reads;
  commit: number;
  commits?: Record<string, number>;
};
/**
 * The version a query needs: the projection it was compiled for, and each readable scope's latest commit when it started,
 * which the kernel applies before it answers, waiting at most `waitMs`.
 */
export type KernelVersion = {
  projection: string;
  minCommit: number;
  minCommits?: Record<string, number>;
  scopes?: string[];
  waitMs?: number;
  /** In a Scenario: its id, its owner scope, its revision when the query started, and whether each link's source and target end are single-valued. */
  scenario?: { id: string; owner?: string; revision: number; single: Record<string, [boolean, boolean]> };
};

/**
 * Records what the reference records for every row it reads, or returns false so the reference evaluates the set:
 * - each row's label combines the document, its type, its row classification and its markings, and observing the
 *   combination is the same as observing each;
 * - a policy-bound type records a row dependency for every row; past the limit the kernel reports, the reference
 *   decides whether its complete evaluation can hold them;
 * - the markings of rows read are read markings;
 * - reading a row with its derived values checks the visibility of each derived property.
 */
export function observeReads(access: Access, model: PublishedOntology, plan: Pick<KernelPlan, 'members' | 'derived' | 'parentFields' | 'enriched'>, reads: Reads) {
  if (reads.some(read => read.count && plan.members.get(read.type)?.track && (read.overLimit || !read.ids))) return false;
  if (reads.some(read => read.parentRead?.count && (read.parentRead.overLimit || !read.parentRead.ids))) return false;
  const labels = Object.entries(sensitivityRank) as [Classification['sensitivity'], number][];
  const rowLabel = (rank?: number | null, compartments?: string[]) => {
    const sensitivity = rank === null || rank === undefined ? undefined : labels.find(([, value]) => value === rank)?.[0];
    return sensitivity || compartments?.length ? { sensitivity: sensitivity ?? 'PUBLIC', compartments: compartments ?? [] } : undefined;
  };
  for (const read of reads) {
    if (!read.count) continue;
    if (plan.members.get(read.type)?.track) access.trackRows(model, read.type, read.ids!);
    if (read.markings?.length) access.observeReadMarkings(read.markings);
    access.observeClassification(combineClassification(model.document.classification, model.object(read.type).classification,
      rowLabel(read.rank, read.compartments), read.markings?.length ? marksClassification(read.markings) : undefined));
    for (const field of read.classifiedFields ?? []) {
      access.property(model, read.type, field);
      access.observeClassification(model.object(read.type).properties[field]?.classification);
    }
    if (read.parentRead?.count) {
      const pr = read.parentRead;
      access.trackRows(model, pr.type, pr.ids!, true);
      const pf = plan.parentFields.get(read.type);
      if (pf) access.trackRows(model, pf.parentType, pr.ids!, false, pf.field);
      if (pr.markings?.length) access.observeReadMarkings(pr.markings);
      access.observeClassification(combineClassification(model.document.classification, model.object(pr.type).classification,
        rowLabel(pr.rank, pr.compartments), pr.markings?.length ? marksClassification(pr.markings) : undefined));
    }
    if (read.enriched) {
      const specs = plan.derived[read.type] ?? [];
      for (const name of plan.enriched.get(read.type) ?? []) {
        const spec = specs.find(item => item.column === name);
        if (spec?.hidden) continue;
        if (spec?.policy) {
          access.property(model, read.type, name);
          if (read.enrichedDerived?.includes(name)) access.observeClassification(model.object(read.type).properties[name]?.classification);
        } else {
          access.cellRule(model, read.type, name);
        }
      }
    }
  }
  return true;
}

/**
 * The kernel could not answer: it could not be reached, holds no projection, or failed on the query. The reference
 * answers instead. `lost` means the kernel can answer nothing until it loads the projection again.
 */
export class KernelFailed extends Error {
  constructor(message: string, readonly lost: boolean) { super(message); this.name = 'KernelFailed'; }
}

/**
 * Every kernel process this process started that still runs. They are stopped when this process exits, whoever started
 * them: a kernel holds this process's output stream, so one left running would also keep a reader of it waiting.
 */
const running = new Set<ChildProcess>();
let stopAtExit = false;

/** A running query kernel on the loopback interface. */
export class KernelClient {
  private constructor(readonly url: string, private readonly child?: ChildProcess, readonly authToken?: string) {}
  /** Starts the kernel binary on a free loopback port, with extra environment settings and loopback bearer auth. */
  static async start(binary: string, env: Record<string, string> = {}): Promise<KernelClient> {
    const authToken = foundryEnv('KERNEL_AUTH_TOKEN', env) ?? foundryEnv('KERNEL_AUTH_TOKEN') ?? randomBytes(32).toString('hex');
    const childEnv: NodeJS.ProcessEnv = { ...process.env, ...env };
    delete childEnv.MDN_FOUNDRY_KERNEL_PORT;
    delete childEnv.MDN_FOUNDRY_KERNEL_AUTH_TOKEN;
    childEnv.FOUNDRY_KERNEL_PORT = '0';
    childEnv.EIGOS_KERNEL_PORT = '0';
    childEnv.FOUNDRY_KERNEL_AUTH_TOKEN = authToken;
    childEnv.EIGOS_KERNEL_AUTH_TOKEN = authToken;
    const child = spawn(binary, [], {
      env: childEnv,
      stdio: ['ignore', 'pipe', 'inherit'],
    });
    running.add(child);
    child.once('exit', () => running.delete(child));
    if (!stopAtExit) {
      stopAtExit = true;
      process.once('exit', () => { for (const kernel of running) if (kernel.exitCode === null) kernel.kill('SIGTERM'); });
    }
    const lines = createInterface({ input: child.stdout! });
    let port: number;
    try {
      port = await new Promise<number>((resolve, reject) => {
        child.once('error', reject);
        child.once('exit', (code, signal) => reject(new Error(`Kernel exited with ${code ?? signal}`)));
        lines.once('line', line => {
          try {
            const parsed = JSON.parse(line) as { port?: unknown };
            if (typeof parsed?.port !== 'number' || !Number.isInteger(parsed.port) || parsed.port <= 0) {
              throw new Error('Invalid kernel startup payload');
            }
            resolve(parsed.port);
          } catch (error) {
            reject(error instanceof Error ? error : new Error(String(error)));
          }
        });
      });
    } finally {
      lines.close();
    }
    // The kernel answers over HTTP, so neither its process nor its output keeps this process running.
    child.unref();
    (child.stdout as unknown as { unref?: () => void }).unref?.();
    return new KernelClient(`http://127.0.0.1:${port}`, child, authToken);
  }
  /** A client for a kernel service already running at `url`. */
  static connect(url: string, authToken = foundryEnv('KERNEL_AUTH_TOKEN')) {
    return new KernelClient(url.replace(/\/$/, ''), undefined, authToken);
  }
  private protocol?: Promise<number>;
  private hydrateCapable?: Promise<boolean>;
  private sqlCapable?: Promise<boolean>;
  private vectorCapable?: Promise<boolean>;
  private authHeaders(): Record<string, string> {
    return this.authToken ? { authorization: `Bearer ${this.authToken}` } : {};
  }
  /**
   * Whether the kernel answers protocol `level`: 2 adds query pages and Scenario overlays. A kernel that predates them
   * would ignore a Scenario and answer from the live data, so a Scenario goes to the reference instead. A restarted
   * kernel is reached through a new client, which asks again.
   */
  async supports(level: number) {
    this.protocol ??= this.health().then(health => health.protocol ?? 1, () => 0);
    return await this.protocol >= level;
  }
  /** Whether `/query` supports inline hydrated object payloads from the immutable Arrow `Snapshot`. */
  async supportsHydrate() {
    this.hydrateCapable ??= this.health().then(health => Boolean(health.hydrate), () => false);
    return await this.hydrateCapable;
  }
  /** Whether `/sql/query` is supported by this DataFusion Query Kernel. */
  async supportsSql() {
    this.sqlCapable ??= this.health().then(health => Boolean(health.sql), () => false);
    return await this.sqlCapable;
  }
  /** Whether `/vector/search` in-memory SIMD vector acceleration is supported by this kernel. */
  async supportsVector() {
    this.vectorCapable ??= this.health().then(health => Boolean(health.vector), () => false);
    return await this.vectorCapable;
  }
  /** The kernel process ID, when this client started it. */
  get pid() { return this.child?.pid; }
  /** Asks the kernel process this client started to stop, without waiting for it. */
  kill() { if (this.child && this.child.exitCode === null) this.child.kill('SIGTERM'); }
  async stop() {
    if (!this.child || this.child.exitCode !== null) return;
    // Held until the kernel exits, so this process does not end first.
    const child = this.child;
    child.ref();
    const exited = new Promise(resolve => child.once('exit', resolve));
    child.kill('SIGTERM');
    const killTimer = setTimeout(() => {
      if (child.exitCode === null) child.kill('SIGKILL');
    }, 3000);
    killTimer.unref();
    try {
      await exited;
    } finally {
      clearTimeout(killTimer);
    }
  }
  /**
   * Undefined when the kernel leaves the query to the reference: the reference's evaluation fails, or the kernel cannot
   * read the request (422); or the kernel cannot answer from the version the query needs (409). Throws `KernelFailed`
   * when the kernel cannot be reached or fails.
   */
  private async post<T>(path: string, body: unknown): Promise<T | undefined> {
    let status: number, text: string;
    try {
      const response = await fetch(this.url + path, {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...this.authHeaders() },
        body: JSON.stringify(body),
      });
      status = response.status;
      text = await response.text();
    } catch (error) {
      throw new KernelFailed(`Kernel ${path} unreachable: ${error instanceof Error ? error.message : String(error)}`, true);
    }
    if (status === 422 || status === 409) return undefined;
    let value: (T & { error?: string }) | undefined;
    try { value = JSON.parse(text) as T & { error?: string }; } catch { value = undefined; }
    // 503: the kernel holds no projection, after it restarted.
    if (status < 200 || status > 299 || value === undefined) throw new KernelFailed(`Kernel ${path} failed with ${status}: ${value?.error ?? text.slice(0, 300)}`, status === 503);
    return value;
  }
  /**
   * Loads the projection of `model` from the database the kernel can reach at `database`, or restores the kernel's last
   * checkpoint of it when that belongs to the database; `restored` says which.
   */
  async load(db: Database, model: PublishedOntology, database: string) {
    const v3 = await this.supports(3);
    const v4 = await this.supports(4);
    const processLogs = v3 ? [...model.objects.keys()].flatMap(name => {
      const target = processLogTarget(model, name);
      return target ? [{ name, objectType: target.objectType, property: target.property, link: target.link, release: model.release }] : [];
    }) : [];
    const loaded = await this.post<{ objects: number; edges: number; bytes: number; owners?: number; restored: boolean; elapsedMs: number }>('/load', {
      database, schema: db.schema.replaceAll('"', ''), projection: model.projection,
      release: model.release,
      definitionDigest: model.digest,
      types: [...model.objects.keys()].map(name => {
        const object = model.object(name);
        const classifiedFields = v3 ? Object.entries(object.properties).filter(([, p]) => !p.derived && Boolean(p.classification)).map(([k]) => k).sort() : [];
        const columns = loadedColumns(model, name).filter(c => v4 || c.kind !== 'geopoint');
        return { name, columns, classification: object.classificationProperty, ...(classifiedFields.length ? { classifiedFields } : {}) };
      }),
      links: [...model.links.keys()], ranks: sensitivityRank,
      ...(processLogs.length ? { processLogs } : {}),
    });
    if (!loaded) throw new Error('Kernel load failed');
    return loaded;
  }
  private planBody(owner: string, plan: KernelPlan, output: unknown, version?: KernelVersion, hydrate?: boolean, setBounds?: SetBounds) {
    const parentFilters = Object.keys(plan.parentFilters).length ? { parentFilters: plan.parentFilters } : {};
    const typeScopes = plan.typeScopes && Object.keys(plan.typeScopes).length ? { typeScopes: plan.typeScopes } : {};
    return {
      owner,
      set: plan.set,
      rows: plan.rows,
      derived: plan.derived,
      members: [...plan.members.values()],
      ...parentFilters,
      ...typeScopes,
      output,
      ...version,
      ...(hydrate ? { hydrate: true } : {}),
      ...(setBounds ? { setBounds } : {}),
    };
  }
  page(owner: string, plan: KernelPlan, offset: number, limit: number, version?: KernelVersion, hydrate = false, setBounds?: SetBounds) {
    return this.post<PageResponse>('/query', this.planBody(owner, plan, { kind: 'page', offset, limit }, version, hydrate, setBounds));
  }
  aggregate(owner: string, plan: KernelPlan, output: NonNullable<ReturnType<typeof compileAggregate>>, version?: KernelVersion, setBounds?: SetBounds) {
    return this.post<AggregateResponse>('/query', this.planBody(owner, plan, output, version, false, setBounds));
  }
  query(owner: string, plan: KernelPlan, output: NonNullable<ReturnType<typeof compileQueryOrder>>, version?: KernelVersion, hydrate = false) {
    return this.post<QueryResponse>('/query', this.planBody(owner, plan, output, version, hydrate));
  }
  async queryTimeSeries(request: Record<string, unknown>) {
    if (!await this.supports(4)) return undefined;
    return this.post<{
      points?: { ts: string; value?: number | null; valueStr?: string | null; lat?: number | null; lng?: number | null; altitude?: number | null; speed?: number | null; crs?: 'WGS84' | 'GCJ-02' | null; observedAt?: string }[];
      buckets?: { bucketStart: string; bucketEnd: string; value: number | null; count: number; interpolated?: boolean }[];
    }>('/timeseries/query', request);
  }
  async sqlQuery(request: Record<string, unknown>): Promise<KernelSqlResponse> {
    let status: number;
    let text: string;
    try {
      const response = await fetch(this.url + '/sql/query', {
        method: 'POST',
        headers: { 'content-type': 'application/json', ...this.authHeaders() },
        body: JSON.stringify(request),
      });
      status = response.status;
      text = await response.text();
    } catch (error) {
      throw new KernelFailed(`Kernel /sql/query unreachable: ${error instanceof Error ? error.message : String(error)}`, true);
    }
    let value: (KernelSqlResponse & { error?: string }) | undefined;
    try { value = JSON.parse(text) as KernelSqlResponse & { error?: string }; } catch { value = undefined; }
    const message = value?.error ?? text.slice(0, 300);
    if (status === 400) throw new InvalidInput(message);
    if (status === 409) throw new Conflict(message);
    if (status === 504) throw new ServiceUnavailable(message);
    if (status === 507) throw new Conflict(message);
    if (status < 200 || status > 299 || value === undefined) {
      throw new KernelFailed(`Kernel /sql/query failed with ${status}: ${message}`, status === 503);
    }
    return value;
  }
  async vectorSearch(request: {
    ontology: string;
    release: string;
    name: string;
    binding: string;
    dimensions: number;
    scopes: string[];
    query: number[];
    limit: number;
    scenario?: boolean;
    candidates: { owner: string; type: string; id: string; revision: number; textDigest: string }[];
  }) {
    if (!await this.supportsVector()) return undefined;
    return this.post<{
      items: { owner: string; type: string; id: string; score: number }[];
      vectorCacheHit: boolean;
      candidateCount: number;
      matchedCount: number;
      elapsedMs: number;
    }>('/vector/search', request);
  }
  async health() {
    const response = await fetch(this.url + '/health', { headers: this.authHeaders() });
    if (!response.ok) throw new KernelFailed(`Kernel /health failed with ${response.status}`, response.status === 503);
    return await response.json() as {
      status?: string; loaded: boolean; protocol?: number; hydrate?: boolean; sql?: boolean;
      vector?: boolean; vectorIndexes?: number; vectorBytes?: number;
      loads?: number; projection?: string;
      release?: string | null; definitionDigest?: string | null;
      objects?: number; edges?: number; changed?: number;
      owners?: number; evictedOwners?: number; evictions?: number; lazyTiering?: boolean;
      bytes?: number; overlayBytes?: number; maxBytes?: number | null; overBudget?: boolean;
      queries?: number; fallbacks?: number; stale?: number; overlays?: number; poolIdle?: number;
    };
  }
  /** The last commit the kernel has applied for each owner. */
  async positions() {
    const response = await fetch(this.url + '/positions', { headers: this.authHeaders() });
    if (!response.ok) throw new KernelFailed(`Kernel /positions failed with ${response.status}`, response.status === 503);
    return await response.json() as Record<string, number>;
  }
  /** Writes a checkpoint of the kernel's current version to its data directory. */
  async checkpoint() {
    const written = await this.post<{ checkpoint: string; elapsedMs: number }>('/checkpoint', {});
    if (!written) throw new Error('Kernel checkpoint failed');
    return written;
  }
}

function canSeeClassification(access: Access, label?: Classification): boolean {
  if (!label) return true;
  if (label.compartments.some(tag => !access.securityMarkings.includes(tag))) return false;
  return access.canSeeModelData(label);
}

/**
 * The checks the reference makes on a view before it evaluates a set: true when the principal may see the view, false
 * when the view's label is beyond the clearance (the reference then shows nothing), and undefined when the reference
 * reports an error or the kernel path does not cover the view: an Interface with labelled properties, whose labels the
 * reference observes on each object it projects.
 */
function viewShown(access: Access, model: PublishedOntology, view: string, protocol = 2) {
  const contract = model.interfaces.get(view);
  try { access.definition(model, contract ? 'interface' : 'object', view); }
  catch (error) {
    if (error instanceof PermissionDenied || error instanceof NotFound || error instanceof InvalidInput) return undefined;
    throw error;
  }
  if (protocol < 3 && contract && Object.values(contract.properties).some(property => property.classification)) return undefined;
  const label = (contract ?? model.objects.get(view))?.classification;
  if (!canSeeClassification(access, combineClassification(model.document.classification, label))) return false;
  access.observeClassification(label);
  return true;
}

/** Observes the labels of an Interface's visible properties as `projectView` does when at least one object is projected. */
function observeInterfaceView(access: Access, model: PublishedOntology, view: string | undefined) {
  const contract = view ? model.interfaces.get(view) : undefined;
  if (!contract) return;
  for (const property of Object.values(contract.properties)) {
    if (canSeeClassification(access, property.classification)) access.observeClassification(property.classification);
  }
}

/**
 * Evaluates one page of an Object Set with the kernel and reads the page's objects through `graph`, shown in `view`.
 * Undefined means the set has no kernel plan, or the reference's evaluation would fail, so the caller evaluates it with
 * the reference.
 */
export async function evaluateWithKernel(kernel: KernelClient, model: PublishedOntology, access: Access, graph: Objects,
  input: { set: Parameters<typeof compileSet>[3]; view?: string; offset?: number; limit: number }) {
  const protocol = await kernel.supports(4) ? 4 : await kernel.supports(3) ? 3 : 2;
  const shown = input.view ? viewShown(access, model, input.view, protocol) : true;
  if (shown === undefined) return undefined;
  if (!shown) return { items: [] as ObjectData[], total: 0, elapsedMs: 0 };
  const version = await versionOf(kernel, model, access, graph);
  if (!version) return undefined;
  const pushdown = protocol >= 3 ? storedPushdown(model, access, input.set, undefined, graph.effectiveReadScopes) : undefined;
  const hydrateClassified = pushdown?.readStored ? new Set([pushdown.targetType]) : true;
  const plan = await compileSet(model, access, graph, input.set, undefined, {
    protocol,
    hydrateClassified,
    boundCandidates: !pushdown?.readStored,
    baseScopes: graph.effectiveReadScopes,
  });
  if (!plan) return undefined;
  const actor = access.actorOwner;
  const inlineHydrate = await kernel.supportsHydrate();
  const response = await kernel.page(actor, plan, input.offset ?? 0, input.limit, version, inlineHydrate,
    pushdown?.readStored ? 'storedPage' : 'complete');
  // The reference reports the existing public error, including when an older kernel cannot read setBounds.
  if (!response || response.total > completeSetLimit || !observeReads(access, model, plan, response.reads)) return undefined;
  // The reference shows every member in the view, and fails for a member of a type the view cannot show.
  if (input.view && response.types.some(type => !showsType(model, input.view!, type))) return undefined;
  if (protocol >= 3 && response.total > 0) observeInterfaceView(access, model, input.view);
  let objects = response.hydrated ? hydrateFromKernel(model, access, graph, plan, response.hydrated) : undefined;
  if (!objects) {
    objects = await hydrate(graph, response.refs);
    // A member deleted or hidden since the kernel answered, or a Scenario edited since, leaves the page to the reference.
    if (!objects || ((response.refs.length > 0 || version.scenario) && !await unchangedSince(graph, model, actor, version, response.commit, response.commits))) return undefined;
  }
  const items = objects.map(object => projectView(access, model, object, input.view));
  return { items, total: response.total, membership: response.membership, commit: response.commit, elapsedMs: response.elapsedMs };
}

function evalLocalKernelDerived(
  plan: KernelPlan,
  type: string,
  expr: KernelDerived,
  rowProps: Record<string, unknown>,
  rowDerived: Record<string, unknown> | undefined,
): { ok: true; value: unknown } | { ok: false } {
  switch (expr.op) {
    case 'literal':
      return { ok: true, value: expr.value };
    case 'scalarLiteral':
      return { ok: true, value: expr.value };
    case 'field':
      if (expr.hidden || expr.policy) return { ok: false };
      return { ok: true, value: rowProps[expr.column] ?? null };
    case 'derived': {
      const spec = plan.derived[type]?.find(item => item.column === expr.column);
      if (!spec || spec.hidden || spec.policy) return { ok: false };
      if (rowDerived && Object.hasOwn(rowDerived, expr.column)) {
        return { ok: true, value: rowDerived[expr.column] ?? null };
      }
      return evalLocalKernelDerived(plan, type, spec.expr, rowProps, rowDerived);
    }
    case 'arith': {
      const l = evalLocalKernelDerived(plan, type, expr.left, rowProps, rowDerived);
      const r = evalLocalKernelDerived(plan, type, expr.right, rowProps, rowDerived);
      if (!l.ok || !r.ok) return { ok: false };
      if (l.value === null || r.value === null) return { ok: true, value: null };
      if (typeof l.value !== 'number' || typeof r.value !== 'number') return { ok: false };
      if (expr.kind === 'add') return { ok: true, value: l.value + r.value };
      if (expr.kind === 'subtract') return { ok: true, value: l.value - r.value };
      if (expr.kind === 'multiply') return { ok: true, value: l.value * r.value };
      if (r.value === 0) return { ok: false };
      return { ok: true, value: l.value / r.value };
    }
    case 'compare': {
      const l = evalLocalKernelDerived(plan, type, expr.left, rowProps, rowDerived);
      const r = evalLocalKernelDerived(plan, type, expr.right, rowProps, rowDerived);
      if (!l.ok || !r.ok) return { ok: false };
      const lv = l.value ?? null;
      const rv = r.value ?? null;
      if (expr.comparator === 'eq') return { ok: true, value: canonical(lv) === canonical(rv) };
      if (expr.comparator === 'ne') return { ok: true, value: canonical(lv) !== canonical(rv) };
      if (lv === null || rv === null || typeof lv !== typeof rv) return { ok: true, value: null };
      const cmp = compareValues(lv as string | number, rv as string | number);
      if (expr.comparator === 'gt') return { ok: true, value: cmp > 0 };
      if (expr.comparator === 'gte') return { ok: true, value: cmp >= 0 };
      if (expr.comparator === 'lt') return { ok: true, value: cmp < 0 };
      return { ok: true, value: cmp <= 0 };
    }
    case 'coalesce': {
      const v = evalLocalKernelDerived(plan, type, expr.value, rowProps, rowDerived);
      if (!v.ok) return { ok: false };
      if (v.value !== null && v.value !== undefined) return { ok: true, value: v.value };
      return evalLocalKernelDerived(plan, type, expr.fallback, rowProps, rowDerived);
    }
    case 'case': {
      for (const b of expr.branches) {
        const w = evalLocalKernelDerived(plan, type, b.when, rowProps, rowDerived);
        if (!w.ok) return { ok: false };
        if (w.value === true) return evalLocalKernelDerived(plan, type, b.then, rowProps, rowDerived);
      }
      return evalLocalKernelDerived(plan, type, expr.elseExpr, rowProps, rowDerived);
    }
    case 'linked':
      return { ok: false };
  }
}

function exprHasLocalOnlyShortCircuit(
  model: PublishedOntology,
  access: Access,
  plan: KernelPlan,
  type: string,
  expr: KernelDerived,
  seen = new Set<string>(),
): boolean {
  switch (expr.op) {
    case 'literal':
    case 'scalarLiteral':
      return true;
    case 'field':
      return !expr.hidden && !expr.policy;
    case 'derived': {
      const key = `${type}.${expr.column}`;
      if (seen.has(key)) return true;
      seen.add(key);
      const spec = plan.derived[type]?.find(item => item.column === expr.column);
      if (!spec || spec.hidden || spec.policy) return false;
      // The enclosing case/coalesce result says nothing about this alias's own value.
      return !needsLinkedReadback(model, access, plan, type, spec.expr, 'unknown');
    }
    case 'arith':
    case 'compare':
      return (
        exprHasLocalOnlyShortCircuit(model, access, plan, type, expr.left, seen) &&
        exprHasLocalOnlyShortCircuit(model, access, plan, type, expr.right, seen)
      );
    case 'coalesce':
      return (
        exprHasLocalOnlyShortCircuit(model, access, plan, type, expr.value, seen) &&
        exprHasLocalOnlyShortCircuit(model, access, plan, type, expr.fallback, seen)
      );
    case 'case':
      return (
        expr.branches.every(
          b =>
            exprHasLocalOnlyShortCircuit(model, access, plan, type, b.when, seen) &&
            exprHasLocalOnlyShortCircuit(model, access, plan, type, b.then, seen),
        ) && exprHasLocalOnlyShortCircuit(model, access, plan, type, expr.elseExpr, seen)
      );
    case 'linked':
      return false;
  }
}

function recordDerivedExprFields(
  access: Access,
  model: PublishedOntology,
  plan: KernelPlan,
  type: string,
  expr: KernelDerived,
  rowProps?: Record<string, unknown>,
  rowDerived?: Record<string, unknown>,
  seen = new Set<string>(),
) {
  switch (expr.op) {
    case 'literal':
    case 'scalarLiteral':
      return;
    case 'field':
      access.property(model, type, expr.column);
      return;
    case 'derived': {
      const key = `${type}.${expr.column}`;
      if (seen.has(key)) return;
      seen.add(key);
      const spec = plan.derived[type]?.find(item => item.column === expr.column);
      if (spec && !spec.hidden) recordDerivedExprFields(access, model, plan, type, spec.expr, rowProps, rowDerived, seen);
      return;
    }
    case 'arith':
    case 'compare':
      recordDerivedExprFields(access, model, plan, type, expr.left, rowProps, rowDerived, seen);
      recordDerivedExprFields(access, model, plan, type, expr.right, rowProps, rowDerived, seen);
      return;
    case 'coalesce': {
      recordDerivedExprFields(access, model, plan, type, expr.value, rowProps, rowDerived, seen);
      if (rowProps) {
        const v = evalLocalKernelDerived(plan, type, expr.value, rowProps, rowDerived);
        if (v.ok && v.value !== null && v.value !== undefined) return;
      }
      recordDerivedExprFields(access, model, plan, type, expr.fallback, rowProps, rowDerived, seen);
      return;
    }
    case 'case': {
      if (rowProps) {
        for (const b of expr.branches) {
          recordDerivedExprFields(access, model, plan, type, b.when, rowProps, rowDerived, seen);
          const w = evalLocalKernelDerived(plan, type, b.when, rowProps, rowDerived);
          if (w.ok && w.value === true) {
            recordDerivedExprFields(access, model, plan, type, b.then, rowProps, rowDerived, seen);
            return;
          }
        }
        recordDerivedExprFields(access, model, plan, type, expr.elseExpr, rowProps, rowDerived, seen);
        return;
      }
      for (const b of expr.branches) {
        recordDerivedExprFields(access, model, plan, type, b.when, rowProps, rowDerived, seen);
        recordDerivedExprFields(access, model, plan, type, b.then, rowProps, rowDerived, seen);
      }
      recordDerivedExprFields(access, model, plan, type, expr.elseExpr, rowProps, rowDerived, seen);
      return;
    }
    case 'linked': {
      if (expr.steps.some(step => step.visible === false)) return;
      const target = expr.steps.at(-1)?.target;
      if (target && expr.filter) {
        const recordPred = (pred: KernelPredicate): void => {
          if (pred.op === 'all' || pred.op === 'any') {
            for (const c of pred.predicates) recordPred(c);
          } else if (pred.op === 'not') {
            recordPred(pred.predicate);
          } else if ('column' in pred && typeof pred.column === 'string' && !pred.column.startsWith('$')) {
            access.property(model, target, pred.column);
          }
        };
        recordPred(expr.filter);
      }
      if (target && expr.value) recordDerivedExprFields(access, model, plan, target, expr.value, undefined, undefined, seen);
      return;
    }
  }
}

function predicateNeedsLinkedReadback(
  model: PublishedOntology,
  access: Access,
  target: string,
  pred: KernelPredicate,
): boolean {
  if (pred.op === 'all') {
    return pred.predicates.some(c => predicateNeedsLinkedReadback(model, access, target, c));
  }
  // A match need not have read every alternative, and negation can match an absent field.
  if (pred.op === 'any' || pred.op === 'not') return true;
  if ('column' in pred && typeof pred.column === 'string' && !pred.column.startsWith('$')) {
    const def = model.object(target).properties[pred.column];
    if (def?.classification) return true;
    if (!def?.required && (
      (pred.op === 'eq' && pred.value === null) ||
      (pred.op === 'ne' && pred.value !== null) ||
      (pred.op === 'in' && pred.values.includes(null))
    )) return true;
    const vis = access.cellVisibility(model, target, pred.column);
    return !vis.visible || Boolean(vis.policy);
  }
  return false;
}

function needsLinkedReadback(
  model: PublishedOntology,
  access: Access,
  plan: KernelPlan,
  type: string,
  expr: KernelDerived,
  evidence: 'unknown' | 'present' | 'positive',
  crossedLink = false,
  seen = new Set<string>(),
): boolean {
  switch (expr.op) {
    case 'literal':
    case 'scalarLiteral':
      return false;
    case 'field':
      return crossedLink && (Boolean(expr.policy) || Boolean(model.object(type).properties[expr.column]?.classification));
    case 'derived': {
      const key = `${type}.${expr.column}:${crossedLink ? 1 : 0}:${evidence}`;
      if (seen.has(key)) return false;
      seen.add(key);
      const spec = plan.derived[type]?.find(item => item.column === expr.column);
      return Boolean(spec && ((crossedLink && Boolean(spec.policy)) || needsLinkedReadback(model, access, plan, type, spec.expr, evidence, crossedLink, seen)));
    }
    case 'arith':
    case 'compare': {
      // Equality also returns a Boolean for null operands. Arithmetic and ordered
      // comparisons propagate null, but a positive result never proves a positive child count.
      const equality = expr.op === 'compare' && (expr.comparator === 'eq' || expr.comparator === 'ne');
      const operand = equality || evidence === 'unknown' ? 'unknown' : 'present';
      return (
        needsLinkedReadback(model, access, plan, type, expr.left, operand, crossedLink, seen) ||
        needsLinkedReadback(model, access, plan, type, expr.right, operand, crossedLink, seen)
      );
    }
    case 'coalesce':
      if (!crossedLink && exprHasLocalOnlyShortCircuit(model, access, plan, type, expr)) return false;
      return (
        needsLinkedReadback(model, access, plan, type, expr.value, 'unknown', crossedLink, seen) ||
        needsLinkedReadback(model, access, plan, type, expr.fallback, 'unknown', crossedLink, seen)
      );
    case 'case':
      if (!crossedLink && exprHasLocalOnlyShortCircuit(model, access, plan, type, expr)) return false;
      return (
        expr.branches.some(
          b =>
            needsLinkedReadback(model, access, plan, type, b.when, 'unknown', crossedLink, seen) ||
            needsLinkedReadback(model, access, plan, type, b.then, 'unknown', crossedLink, seen),
        ) || needsLinkedReadback(model, access, plan, type, expr.elseExpr, 'unknown', crossedLink, seen)
      );
    case 'linked': {
      const target = expr.steps.at(-1)?.target;
      if (!target) return false;
      if (expr.filter) {
        const matched = expr.aggregate === 'count' ? evidence === 'positive' : evidence !== 'unknown';
        if (!matched || predicateNeedsLinkedReadback(model, access, target, expr.filter)) return true;
      }
      if (!expr.value) return false;
      // NULL can mean an empty frontier or a target with an absent/null/masked value.
      // Reference readback is required on NULL so dataRequirements() records only fields actually present on linked targets.
      return evidence === 'unknown' || needsLinkedReadback(model, access, plan, target, expr.value, 'present', true, seen);
    }
  }
}

/**
 * Hydrates objects directly from the Kernel's immutable Arrow `Snapshot` response, applying identical schema parsing,
 * row/marking/clearance checks, property/cell masking, and derived property validation without any PostgreSQL round-trip.
 */
function hydrateFromKernel(
  model: PublishedOntology,
  access: Access,
  graph: Objects,
  plan: KernelPlan,
  rows: readonly HydratedKernelRow[],
): ObjectData[] | undefined {
  if (!rows.length) return [];
  if (graph.db.objectScoped(graph.client)) return undefined;
  for (const r of rows) {
    if (r.type === documentChunkType || r.type === scenarioMetadataType || Boolean(processLogTarget(model, r.type))) {
      return undefined;
    }
    for (const spec of plan.derived[r.type] ?? []) {
      const val = r.derived?.[spec.column];
      const evidence = val == null ? 'unknown' : typeof val === 'number' && val > 0 ? 'positive' : 'present';
      if (!spec.hidden && needsLinkedReadback(model, access, plan, r.type, spec.expr, evidence)) return undefined;
    }
  }
  const out: ObjectData[] = [];
  for (const raw of rows) {
    const ref: ObjectRef = { type: raw.type, id: raw.id };
    const parsed = model.parseObject(ref, raw.properties);
    const masked = graph.maskSnapshot(ref, parsed);
    if (!masked) return undefined;
    const definitions = model.object(ref.type).properties;
    for (const [name, definition] of Object.entries(definitions)) {
      if (!definition.derived) continue;
      const allowed = access.cell(model, ref.type, name, parsed);
      if (allowed) {
        const spec = plan.derived[ref.type]?.find(item => item.column === name);
        if (spec && !spec.hidden) recordDerivedExprFields(access, model, plan, ref.type, spec.expr, parsed, raw.derived);
      }
      const rawVal = allowed && raw.derived && Object.hasOwn(raw.derived, name) ? raw.derived[name] ?? null : null;
      masked[name] = rawVal === null ? null : validator(definition.schema).parse(rawVal);
    }
    out.push({ ref, revision: Number(raw.revision), properties: masked });
  }
  return out;
}

/** Reads a page's objects as `read` does, together and in page order: undefined when one of them is gone or no longer visible. */
async function hydrate(graph: Objects, refs: readonly ObjectRef[]): Promise<ObjectData[] | undefined> {
  if (!refs.length) return [];
  const found = new Map((await graph.readBatch(refs)).map(object => [digest(object.ref), object]));
  const objects = refs.map(ref => found.get(digest({ type: ref.type, id: ref.id })));
  return objects.every(Boolean) ? objects as ObjectData[] : undefined;
}

const singleLinksCache = new WeakMap<PublishedOntology, Record<string, [boolean, boolean]>>();
function singleLinksOf(model: PublishedOntology) {
  let single = singleLinksCache.get(model);
  if (!single) {
    single = Object.fromEntries([...model.links].map(([name, link]) => [name, [link.from.cardinality === 'one', link.to.cardinality === 'one'] as [boolean, boolean]]));
    singleLinksCache.set(model, single);
  }
  return single;
}

/**
 * The version a query needs, read before it starts: every commit across readable scopes visible then, and in a Scenario
 * its owner, revision and validity in one SQL round-trip. Undefined for a Scenario that is unavailable, closed, expired
 * or of another publication.
 */
export async function versionOf(kernel: KernelClient, model: PublishedOntology, access: Access, graph: Objects): Promise<KernelVersion | undefined> {
  if (model.scenario && !await kernel.supports(2)) return undefined;
  const actor = access.actorOwner;
  const scopes = [...graph.effectiveReadScopes];
  if (!model.scenario) {
    if (graph.client === graph.db.pool) {
      const minCommits = await graph.db.getCommitWatermarks(scopes);
      if (scopes.length === 1 && scopes[0] === actor) {
        return { projection: model.projection, minCommit: minCommits[actor] ?? 0, scopes };
      }
      return { projection: model.projection, minCommit: minCommits[actor] ?? 0, minCommits, scopes };
    }
    if (scopes.length === 1 && scopes[0] === actor) {
      const minCommit = Number(await latestCommit(graph.db, actor, graph.client));
      return { projection: model.projection, minCommit, scopes };
    }
    const { rows } = await graph.db.query<{ owner: string; commit: string }>(
      `SELECT owner, c::text AS commit FROM (${commitWatermarksSql(graph.db.schema)}) mc`,
      [scopes],
      graph.client,
    );
    const minCommits: Record<string, number> = {};
    for (const r of rows) minCommits[r.owner] = Number(r.commit);
    return { projection: model.projection, minCommit: minCommits[actor] ?? 0, minCommits, scopes };
  }
  const { rows: [row] } = await graph.db.query<{
    commits: Record<string, number>;
    scenario_owner: string | null;
    revision: string | null;
    release: string | null;
    state: string | null;
    current: boolean | null;
  }>(
    `SELECT
       coalesce((SELECT jsonb_object_agg(owner, c)
                   FROM (${commitWatermarksSql(graph.db.schema)}) mc), '{}'::jsonb) AS commits,
       s.owner AS scenario_owner,
       s.revision::text AS revision,
       s.release AS release,
       s.state AS state,
       (s.expires_at > now() AND (s.session_id IS NULL OR (session.closed_at IS NULL AND session.expires_at > now()))) AS current
     FROM (SELECT 1) AS one
     LEFT JOIN ${graph.db.schema}.scenarios s
       ON s.id = $2
      AND (s.owner = $3 OR s.owner = ANY($1::text[]))
     LEFT JOIN ${graph.db.schema}.scenario_sessions session ON session.id = s.session_id`,
    [scopes, model.scenario, actor],
    graph.client,
  );
  if (!row || !row.scenario_owner || row.revision === null || row.release !== model.release || row.state !== 'open' || !row.current) return undefined;
  const minCommits: Record<string, number> = {};
  for (const [k, v] of Object.entries(row.commits ?? {})) minCommits[k] = Number(v);
  return {
    projection: model.projection,
    minCommit: minCommits[actor] ?? 0,
    minCommits,
    scopes,
    scenario: { id: model.scenario, owner: row.scenario_owner, revision: Number(row.revision), single: singleLinksOf(model) },
  };
}

async function scenarioRevision(graph: Objects, model: PublishedOntology, scenarioOwner: string) {
  const row = (await graph.db.query<{ revision: string }>(
    `SELECT revision::text AS revision FROM ${graph.db.schema}.scenarios WHERE id=$1 AND owner=$2`,
    [model.scenario, scenarioOwner],
    graph.client,
  )).rows[0];
  return row ? Number(row.revision) : undefined;
}

/** Whether the version a page's objects were read at is the one the kernel answered: no commit across scopes, and no Scenario edit, since. */
async function unchangedSince(
  graph: Objects,
  model: PublishedOntology,
  actor: string,
  version: KernelVersion,
  commit?: number,
  commits?: Record<string, number>,
) {
  const scopes = version.scopes ?? [actor];
  const scenarioOwner = version.scenario?.owner ?? actor;
  const commitsMatch = (current: Record<string, number>) => {
    if (commits) {
      return scopes.every(scope => (current[scope] ?? 0) === (commits[scope] ?? 0));
    }
    return (current[actor] ?? 0) === commit;
  };
  if (commit !== undefined && version.scenario) {
    const { rows: [row] } = await graph.db.query<{ commits: Record<string, number>; revision: string | null }>(
      `SELECT
         coalesce((SELECT jsonb_object_agg(owner, c)
                     FROM (${commitWatermarksSql(graph.db.schema)}) mc), '{}'::jsonb) AS commits,
         (SELECT revision::text FROM ${graph.db.schema}.scenarios WHERE id=$2 AND owner=$3) AS revision`,
      [scopes, model.scenario, scenarioOwner],
      graph.client,
    );
    if (!row || row.revision === null || Number(row.revision) !== version.scenario.revision) return false;
    const normalized: Record<string, number> = {};
    for (const [k, v] of Object.entries(row.commits ?? {})) normalized[k] = Number(v);
    return commitsMatch(normalized);
  }
  if (commit !== undefined) {
    if (scopes.length === 1 && scopes[0] === actor && !commits) {
      return Number(await latestCommit(graph.db, actor, graph.client)) === commit;
    }
    const { rows } = await graph.db.query<{ owner: string; commit: string }>(
      `SELECT owner, c::text AS commit FROM (${commitWatermarksSql(graph.db.schema)}) mc`,
      [scopes],
      graph.client,
    );
    const normalized: Record<string, number> = {};
    for (const r of rows) normalized[r.owner] = Number(r.commit);
    return commitsMatch(normalized);
  }
  return !version.scenario || await scenarioRevision(graph, model, scenarioOwner) === version.scenario.revision;
}

/** Aggregates an Object Set with the kernel. Undefined means the reference aggregates it, as for `evaluateWithKernel`. */
export async function aggregateWithKernel(kernel: KernelClient, model: PublishedOntology, access: Access, graph: Objects,
  input: { set: Parameters<typeof compileSet>[3] } & Parameters<typeof compileAggregate>[3]) {
  const protocol = await kernel.supports(4) ? 4 : await kernel.supports(3) ? 3 : 2;
  const shown = input.view ? viewShown(access, model, input.view, protocol) : true;
  if (shown === undefined) return undefined;
  if (!shown) {
    // The reference aggregates no members, after it checks the fields against the view.
    try { for (const field of [...input.groupBy, ...Object.values(input.metrics).flatMap(metric => metric.property ? [metric.property] : [])]) model.propertyPath(input.view!, field); }
    catch (error) { if (error instanceof InvalidInput) return undefined; throw error; }
    return { count: 0, elapsedMs: 0, items: input.groupBy.length ? [] : [{ group: {},
      metrics: Object.fromEntries(Object.entries(input.metrics).map(([name, metric]) => [name, metric.op === 'count' ? 0 : null])) }] };
  }
  const version = await versionOf(kernel, model, access, graph);
  if (!version) return undefined;
  const pushdown = protocol >= 3 ? storedPushdown(model, access, input.set, input, graph.effectiveReadScopes) : undefined;
  const aggregateStored = Boolean(pushdown?.aggregateStored);
  const plan = await compileSet(model, access, graph, input.set, undefined, {
    protocol,
    hydrateClassified: !aggregateStored,
    skipEnrich: aggregateStored,
    boundCandidates: !aggregateStored,
    baseScopes: graph.effectiveReadScopes,
  });
  const output = plan && compileAggregate(model, access, plan, input, { recordFields: protocol < 3 || aggregateStored });
  if (!plan || !output) return undefined;
  const actor = access.actorOwner;
  const response = await kernel.aggregate(actor, plan, output, version, aggregateStored ? 'storedAggregate' : 'complete');
  if (!response || response.items.length > aggregateGroupLimit || !aggregateStored && response.count > completeSetLimit
    || !observeReads(access, model, plan, response.reads)) return undefined;
  if (protocol >= 3 && !aggregateStored && response.count > 0) {
    observeInterfaceView(access, model, input.view);
    const readTypes = new Set(response.reads.filter(r => r.count > 0).map(r => r.type));
    for (const part of output.parts) {
      if (!readTypes.has(part.type)) continue;
      for (const field of part.fields) if (field.column && !field.hidden) access.property(model, part.type, field.column);
    }
  }
  for (const item of response.items)
    for (const value of Object.values(item.metrics))
      if (typeof value === 'number' && !Number.isFinite(value)) throw new Conflict('Numeric aggregation overflow');
  return { count: response.count, items: response.items, commit: response.commit, elapsedMs: response.elapsedMs };
}

/**
 * One page of a query with the kernel, as `Objects.query` gives a query the reference evaluates completely: the members
 * in the reference's order, read through `graph`, each projected into the query's type and its selected fields.
 * Undefined leaves the query to the reference: it has no kernel plan; the reference's evaluation would fail; a member
 * is gone or hidden; or a scope committed after the kernel answered, so the objects read could be newer than the
 * order.
 */
export async function queryWithKernel(kernel: KernelClient, model: PublishedOntology, access: Access, graph: Objects,
  input: { query: z.output<typeof querySchema>; offset: number }) {
  const { query } = input;
  const { limit, cursor: _cursor, select, ...members } = query;
  try { for (const field of select ?? []) model.propertyPath(query.type, field); }
  catch (error) { if (error instanceof InvalidInput || error instanceof NotFound) return undefined; throw error; }
  const protocol = await kernel.supports(4) ? 4 : await kernel.supports(3) ? 3 : 2;
  const version = await versionOf(kernel, model, access, graph);
  if (!version) return undefined;
  // On protocol < 3, a classified field may be observed only via hydrating the complete first page.
  const properties = model.objects.get(query.type)?.properties;
  const keys = [...Object.keys(query.where ?? {}), ...(query.orderBy ?? []).map(order => order.property)];
  const completePage = protocol < 3 && Boolean(properties && query.orderBy?.length && input.offset === 0 && !query.from && !query.filter && !query.intervalOverlap && !select
    && Object.values(properties).some(property => property.classification) && !Object.values(properties).some(property => property.derived)
    && keys.every(key => !key.includes('.') && properties[key] && !properties[key].classification));
  const plan = await compileSet(model, access, graph, { op: 'query', query: members }, completePage ? query.type : undefined, {
    protocol,
    hydrateClassified: true,
    baseScopes: graph.effectiveReadScopes,
  });
  const output = plan && compileQueryOrder(model, access, plan, query, input.offset, limit, graph.recordsStoredOrderFields(query));
  if (!plan || !output) return undefined;
  const actor = access.actorOwner;
  const inlineHydrate = await kernel.supportsHydrate();
  const response = await kernel.query(actor, plan, output, version, inlineHydrate);
  if (completePage && response && response.total !== response.refs.length) return undefined;
  if (!response || !observeReads(access, model, plan, response.reads)) return undefined;
  const contract = model.interfaces.get(query.type);
  if (protocol >= 3 && contract) {
    for (const read of response.reads) {
      if (!read.count || !showsType(model, query.type, read.type)) continue;
      for (const field of Object.keys(contract.properties)) {
        if (!model.propertyName(read.type, query.type, field)) continue;
        const label = contract.properties[field]?.classification;
        if (canSeeClassification(access, label)) access.observeClassification(label);
      }
    }
  }
  let objects = response.hydrated ? hydrateFromKernel(model, access, graph, plan, response.hydrated) : undefined;
  if (!objects) {
    objects = await hydrate(graph, response.refs);
    if (!objects || ((response.refs.length > 0 || version.scenario) && !await unchangedSince(graph, model, actor, version, response.commit, response.commits))) return undefined;
  }
  const definitions = contract?.properties ?? model.object(query.type).properties;
  const items = objects.map(object => {
    // As the reference projects each match: every field of the query's type, null where the type maps none.
    const projected = { ...object, properties: Object.fromEntries(Object.keys(definitions).map(field => {
      const local = model.propertyName(object.ref.type, query.type, field);
      const label = contract?.properties[field]?.classification;
      const visible = Boolean(local) && canSeeClassification(access, label);
      if (visible) access.observeClassification(label);
      return [field, visible ? object.properties[local!] ?? null : null];
    })) };
    return select ? { ...projected, properties: Object.fromEntries(select.map(field => [field, nestedValue(projected.properties, field)])) } : projected;
  });
  return { items, total: response.total, membership: response.membership, commit: response.commit, elapsedMs: response.elapsedMs };
}

/**
 * One object's relationship with the kernel, as `Objects.follow` reads it: the targets in id order, byte by byte, read
 * through `graph`. Undefined leaves it to the reference: there is no kernel plan, the reference's evaluation would fail,
 * there are more targets than `maximum` (the reference reports that), a target is gone or hidden, or a scope committed
 * or the Scenario changed while the targets were read.
 */
export async function followWithKernel(kernel: KernelClient, model: PublishedOntology, access: Access, graph: Objects,
  input: { ref: ObjectRef; link: string; view: string; maximum: number }) {
  const protocol = await kernel.supports(4) ? 4 : await kernel.supports(3) ? 3 : 2;
  const version = await versionOf(kernel, model, access, graph);
  if (!version) return undefined;
  const plan = await compileFollow(model, access, graph, input.ref, input.link, input.view, protocol);
  if (!plan) return undefined;
  // One source and a single-valued link already bound the frontier by construction.
  const many = model.navigation(input.ref.type,input.link,input.view).cardinality === 'many';
  const bounded = many && plan.set.op === 'traverse'
    ? { ...plan, set: { ...plan.set, op: 'boundedTraverse' as const, limit: input.maximum } } : plan;
  const actor = access.actorOwner;
  const inlineHydrate = await kernel.supportsHydrate();
  const response = await kernel.page(actor, bounded, 0, input.maximum + 1, version, inlineHydrate);
  if (!response || !observeReads(access, model, plan, response.reads) || response.total > input.maximum) return undefined;
  const refs = [...response.refs].sort((left, right) => Buffer.compare(Buffer.from(left.id), Buffer.from(right.id)));
  const sortedHydrated = response.hydrated
    ? [...response.hydrated].sort((left, right) => Buffer.compare(Buffer.from(left.id), Buffer.from(right.id)))
    : undefined;
  let objects = sortedHydrated ? hydrateFromKernel(model, access, graph, plan, sortedHydrated) : undefined;
  if (!objects) {
    objects = await hydrate(graph, refs);
    if (!objects || ((refs.length > 0 || version.scenario) && !await unchangedSince(graph, model, actor, version, response.commit, response.commits))) return undefined;
  }
  return objects;
}
