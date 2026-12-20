/**
 * Lightweight zero-dependency metrics registry (Prometheus 0.0.4 text exposition format)
 * and extensible OpenTelemetry-style SpanRecorder hooks with strict cardinality bounds.
 */

export const PROMETHEUS_CONTENT_TYPE = 'text/plain; version=0.0.4; charset=utf-8';

export type MetricLabelValue = string | number | boolean | undefined;
export type MetricLabels = Readonly<Record<string, MetricLabelValue>>;

const METRIC_NAME_RE = /^[a-zA-Z_:][a-zA-Z0-9_:]*$/;
const LABEL_NAME_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;
const OVERFLOW_LABEL = '__overflow__';
const MAX_LABEL_VALUE_LENGTH = 128;
const DEFAULT_MAX_SERIES = 512;

export const DEFAULT_DURATION_BUCKETS_MS: readonly number[] = Object.freeze([
  1, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000,
]);

function validateMetricName(name: string) {
  if (!METRIC_NAME_RE.test(name)) throw new Error(`Invalid Prometheus metric name: ${name}`);
}

function validateLabelNames(names: readonly string[], forbidLe = false): readonly string[] {
  const seen = new Set<string>();
  const out: string[] = [];
  for (const name of names) {
    if (!LABEL_NAME_RE.test(name) || name.startsWith('__'))
      throw new Error(`Invalid Prometheus label name: ${name}`);
    if (forbidLe && name === 'le')
      throw new Error('Histogram labelNames cannot include reserved label "le"');
    if (seen.has(name)) throw new Error(`Duplicate Prometheus label name: ${name}`);
    seen.add(name);
    out.push(name);
  }
  return Object.freeze(out);
}

function sanitizeLabelValue(value: MetricLabelValue): string {
  if (value === undefined) return '';
  return String(value)
    .replace(/[\u0000-\u001f\u007f]+/g, ' ')
    .slice(0, MAX_LABEL_VALUE_LENGTH);
}

function escapeHelp(help: string): string {
  return help.replace(/\\/g, '\\\\').replace(/\n/g, '\\n');
}

function escapeLabelValue(value: string): string {
  return value.replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

function formatNumber(value: number): string {
  if (Number.isNaN(value)) return 'NaN';
  if (value === Infinity) return '+Inf';
  if (value === -Infinity) return '-Inf';
  return Object.is(value, -0) ? '0' : String(value);
}

function formatLabels(names: readonly string[], values: readonly string[], extra?: [string, string]): string {
  if (!names.length && !extra) return '';
  const parts: string[] = [];
  for (let i = 0; i < names.length; i++) {
    parts.push(`${names[i]}="${escapeLabelValue(values[i] ?? '')}"`);
  }
  if (extra) parts.push(`${extra[0]}="${escapeLabelValue(extra[1])}"`);
  return `{${parts.join(',')}}`;
}

export interface MetricOptions {
  name: string;
  help: string;
  labelNames?: readonly string[];
  maxSeries?: number;
}

export interface HistogramOptions extends MetricOptions {
  buckets?: readonly number[];
}

abstract class BaseMetric<Entry> {
  readonly name: string;
  readonly help: string;
  readonly labelNames: readonly string[];
  readonly maxSeries: number;
  protected readonly series = new Map<string, { values: readonly string[]; entry: Entry }>();
  protected overflows = 0;

  constructor(readonly type: 'counter' | 'gauge' | 'histogram', options: MetricOptions, forbidLe = false) {
    validateMetricName(options.name);
    this.name = options.name;
    this.help = options.help;
    this.labelNames = validateLabelNames(options.labelNames ?? [], forbidLe);
    this.maxSeries = Math.max(1, Math.floor(options.maxSeries ?? DEFAULT_MAX_SERIES));
  }

  get seriesCount(): number {
    return this.series.size;
  }

  get overflowCount(): number {
    return this.overflows;
  }

  protected resolve(labels?: MetricLabels): { key: string; values: readonly string[] } {
    if (!this.labelNames.length) return { key: '', values: [] };
    const values = this.labelNames.map(name => sanitizeLabelValue(labels?.[name]));
    const key = JSON.stringify(values);
    if (this.series.has(key) || this.series.size < this.maxSeries) return { key, values };
    this.overflows++;
    const overflowValues = this.labelNames.map(() => OVERFLOW_LABEL);
    return { key: JSON.stringify(overflowValues), values: overflowValues };
  }

  protected lookupKey(labels?: MetricLabels): string {
    if (!this.labelNames.length) return '';
    return JSON.stringify(this.labelNames.map(name => sanitizeLabelValue(labels?.[name])));
  }

  reset(): void {
    this.series.clear();
    this.overflows = 0;
  }

  abstract renderLines(): string[];
}

export class Counter extends BaseMetric<number> {
  constructor(options: MetricOptions) {
    super('counter', options);
  }

  inc(labels?: MetricLabels, amount = 1): void {
    if (Number.isNaN(amount)) return;
    if (amount < 0) throw new Error(`Counter ${this.name} cannot be decreased by ${amount}`);
    const { key, values } = this.resolve(labels);
    const existing = this.series.get(key);
    if (existing) existing.entry += amount;
    else this.series.set(key, { values, entry: amount });
  }

  get(labels?: MetricLabels): number {
    return this.series.get(this.lookupKey(labels))?.entry ?? 0;
  }

  renderLines(): string[] {
    const lines = [`# HELP ${this.name} ${escapeHelp(this.help)}`, `# TYPE ${this.name} counter`];
    if (!this.series.size && !this.labelNames.length) {
      lines.push(`${this.name} 0`);
      return lines;
    }
    const keys = [...this.series.keys()].sort();
    for (const key of keys) {
      const item = this.series.get(key)!;
      lines.push(`${this.name}${formatLabels(this.labelNames, item.values)} ${formatNumber(item.entry)}`);
    }
    return lines;
  }
}

export class Gauge extends BaseMetric<number> {
  constructor(options: MetricOptions) {
    super('gauge', options);
  }

  set(value: number, labels?: MetricLabels): void {
    if (Number.isNaN(value)) return;
    const { key, values } = this.resolve(labels);
    const existing = this.series.get(key);
    if (existing) existing.entry = value;
    else this.series.set(key, { values, entry: value });
  }

  inc(labels?: MetricLabels, amount = 1): void {
    if (Number.isNaN(amount)) return;
    const { key, values } = this.resolve(labels);
    const existing = this.series.get(key);
    if (existing) existing.entry += amount;
    else this.series.set(key, { values, entry: amount });
  }

  dec(labels?: MetricLabels, amount = 1): void {
    this.inc(labels, -amount);
  }

  get(labels?: MetricLabels): number {
    return this.series.get(this.lookupKey(labels))?.entry ?? 0;
  }

  delete(labels?: MetricLabels): boolean {
    return this.series.delete(this.lookupKey(labels));
  }

  renderLines(): string[] {
    const lines = [`# HELP ${this.name} ${escapeHelp(this.help)}`, `# TYPE ${this.name} gauge`];
    if (!this.series.size && !this.labelNames.length) {
      lines.push(`${this.name} 0`);
      return lines;
    }
    const keys = [...this.series.keys()].sort();
    for (const key of keys) {
      const item = this.series.get(key)!;
      lines.push(`${this.name}${formatLabels(this.labelNames, item.values)} ${formatNumber(item.entry)}`);
    }
    return lines;
  }
}

interface HistogramSample {
  count: number;
  sum: number;
  /** Per-bucket non-cumulative hit counts aligned with `buckets`. */
  bucketCounts: number[];
}

export interface HistogramSnapshot {
  count: number;
  sum: number;
  buckets: ReadonlyMap<number, number>;
}

export class Histogram extends BaseMetric<HistogramSample> {
  readonly buckets: readonly number[];

  constructor(options: HistogramOptions) {
    super('histogram', options, true);
    const raw = options.buckets ?? DEFAULT_DURATION_BUCKETS_MS;
    const sorted = [...new Set(raw.filter(b => Number.isFinite(b)))].sort((a, b) => a - b);
    if (!sorted.length) throw new Error(`Histogram ${this.name} requires at least one finite bucket`);
    this.buckets = Object.freeze(sorted);
  }

  observe(value: number, labels?: MetricLabels): void {
    if (!Number.isFinite(value)) return;
    const { key, values } = this.resolve(labels);
    let item = this.series.get(key);
    if (!item) {
      item = { values, entry: { count: 0, sum: 0, bucketCounts: new Array<number>(this.buckets.length).fill(0) } };
      this.series.set(key, item);
    }
    item.entry.count += 1;
    item.entry.sum += value;
    for (let i = 0; i < this.buckets.length; i++) {
      if (value <= this.buckets[i]!) {
        item.entry.bucketCounts[i]! += 1;
        break;
      }
    }
  }

  get(labels?: MetricLabels): HistogramSnapshot | undefined {
    const item = this.series.get(this.lookupKey(labels));
    if (!item) return undefined;
    const cumulative = new Map<number, number>();
    let running = 0;
    for (let i = 0; i < this.buckets.length; i++) {
      running += item.entry.bucketCounts[i]!;
      cumulative.set(this.buckets[i]!, running);
    }
    return { count: item.entry.count, sum: item.entry.sum, buckets: cumulative };
  }

  renderLines(): string[] {
    const lines = [`# HELP ${this.name} ${escapeHelp(this.help)}`, `# TYPE ${this.name} histogram`];
    const keys = [...this.series.keys()].sort();
    for (const key of keys) {
      const { values, entry } = this.series.get(key)!;
      let cumulative = 0;
      for (let i = 0; i < this.buckets.length; i++) {
        cumulative += entry.bucketCounts[i]!;
        lines.push(`${this.name}_bucket${formatLabels(this.labelNames, values, ['le', formatNumber(this.buckets[i]!)])} ${cumulative}`);
      }
      lines.push(`${this.name}_bucket${formatLabels(this.labelNames, values, ['le', '+Inf'])} ${entry.count}`);
      lines.push(`${this.name}_sum${formatLabels(this.labelNames, values)} ${formatNumber(entry.sum)}`);
      lines.push(`${this.name}_count${formatLabels(this.labelNames, values)} ${entry.count}`);
    }
    return lines;
  }
}

export interface MetricsRegistryOptions {
  defaultMaxSeries?: number;
}

type AnyMetric = Counter | Gauge | Histogram;

export class MetricsRegistry {
  private readonly registered = new Map<string, AnyMetric>();
  private readonly defaultMaxSeries: number;

  constructor(options: MetricsRegistryOptions = {}) {
    this.defaultMaxSeries = Math.max(1, Math.floor(options.defaultMaxSeries ?? DEFAULT_MAX_SERIES));
  }

  counter(options: MetricOptions): Counter {
    return this.register('counter', options, () => new Counter({ maxSeries: this.defaultMaxSeries, ...options }));
  }

  gauge(options: MetricOptions): Gauge {
    return this.register('gauge', options, () => new Gauge({ maxSeries: this.defaultMaxSeries, ...options }));
  }

  histogram(options: HistogramOptions): Histogram {
    return this.register('histogram', options, () => new Histogram({ maxSeries: this.defaultMaxSeries, ...options }));
  }

  private register<T extends AnyMetric>(type: T['type'], options: MetricOptions, create: () => T): T {
    const existing = this.registered.get(options.name);
    if (existing) {
      if (existing.type !== type) {
        throw new Error(`Metric ${options.name} already registered with type ${existing.type}`);
      }
      return existing as T;
    }
    const metric = create();
    this.registered.set(options.name, metric);
    return metric;
  }

  get(name: string): AnyMetric | undefined {
    return this.registered.get(name);
  }

  names(): string[] {
    return [...this.registered.keys()];
  }

  reset(): void {
    for (const metric of this.registered.values()) metric.reset();
  }

  renderPrometheus(): string {
    const sections: string[] = [];
    for (const name of [...this.registered.keys()].sort()) {
      sections.push(this.registered.get(name)!.renderLines().join('\n'));
    }
    return sections.length ? sections.join('\n') + '\n' : '';
  }
}

export interface MetricsTextResponse {
  status: number;
  contentType: string;
  headers: Record<string, string>;
  body: string;
}

export function metricsTextResponse(registry: MetricsRegistry = metrics): MetricsTextResponse {
  return {
    status: 200,
    contentType: PROMETHEUS_CONTENT_TYPE,
    headers: {
      'content-type': PROMETHEUS_CONTENT_TYPE,
      'cache-control': 'no-store',
    },
    body: registry.renderPrometheus(),
  };
}

export interface MetricsHttpResponse {
  status?: (code: number) => MetricsHttpResponse;
  set?: (headers: Record<string, string>) => MetricsHttpResponse;
  setHeader?: (name: string, value: string) => unknown;
  writeHead?: (code: number, headers?: Record<string, string>) => unknown;
  send?: (body: string) => unknown;
  end?: (body?: string) => unknown;
}

/** Express and Node HTTP compatible `/metrics` route handler factory. */
export function createMetricsHandler(registry: MetricsRegistry = metrics) {
  return (_req: unknown, res: MetricsHttpResponse): void => {
    const payload = metricsTextResponse(registry);
    if (typeof res.status === 'function' && typeof res.set === 'function' && typeof res.send === 'function') {
      res.status(payload.status);
      res.set(payload.headers);
      res.send(payload.body);
      return;
    }
    if (typeof res.writeHead === 'function') {
      res.writeHead(payload.status, payload.headers);
    } else if (typeof res.setHeader === 'function') {
      for (const [key, value] of Object.entries(payload.headers)) res.setHeader(key, value);
    }
    if (typeof res.end === 'function') res.end(payload.body);
  };
}

// --- OpenTelemetry-compatible SpanRecorder hook interface ---

export type SpanKind = 'internal' | 'client' | 'server';
export type SpanStatus = 'unset' | 'ok' | 'error';
export type SpanAttributeValue = string | number | boolean;
export type SpanAttributes = Readonly<Record<string, SpanAttributeValue | undefined>>;

export interface SpanEvent {
  name: string;
  timestampMs: number;
  attributes?: Record<string, SpanAttributeValue>;
}

export interface RecordedSpan {
  name: string;
  kind: SpanKind;
  startedAtMs: number;
  endedAtMs: number;
  durationMs: number;
  status: SpanStatus;
  statusMessage?: string;
  attributes: Record<string, SpanAttributeValue>;
  events: SpanEvent[];
}

export interface StartSpanOptions {
  kind?: SpanKind;
  attributes?: SpanAttributes;
  startTimeMs?: number;
}

export interface SpanHandle {
  setAttribute(key: string, value: SpanAttributeValue | undefined): void;
  setAttributes(attributes: SpanAttributes): void;
  addEvent(name: string, attributes?: SpanAttributes, timestampMs?: number): void;
  setStatus(status: SpanStatus, message?: string): void;
  recordException(error: unknown): void;
  end(endTimeMs?: number): void;
}

export interface SpanRecorder {
  startSpan(name: string, options?: StartSpanOptions): SpanHandle;
}

const noopSpanHandle: SpanHandle = Object.freeze({
  setAttribute() {},
  setAttributes() {},
  addEvent() {},
  setStatus() {},
  recordException() {},
  end() {},
});

const spanRecorders = new Set<SpanRecorder>();

/** Registers an external or in-process OTel-style SpanRecorder; returns a dispose callback. */
export function registerSpanRecorder(recorder: SpanRecorder): () => void {
  spanRecorders.add(recorder);
  return () => { spanRecorders.delete(recorder); };
}

function safeCall(fn: () => void) {
  try { fn(); } catch { /* telemetry hooks must never disrupt runtime execution */ }
}

export function startSpan(name: string, options?: StartSpanOptions): SpanHandle {
  if (!spanRecorders.size) return noopSpanHandle;
  const handles: SpanHandle[] = [];
  for (const recorder of spanRecorders) {
    safeCall(() => { handles.push(recorder.startSpan(name, options)); });
  }
  if (!handles.length) return noopSpanHandle;
  if (handles.length === 1) {
    const single = handles[0]!;
    return {
      setAttribute: (k, v) => safeCall(() => single.setAttribute(k, v)),
      setAttributes: a => safeCall(() => single.setAttributes(a)),
      addEvent: (n, a, t) => safeCall(() => single.addEvent(n, a, t)),
      setStatus: (s, m) => safeCall(() => single.setStatus(s, m)),
      recordException: e => safeCall(() => single.recordException(e)),
      end: t => safeCall(() => single.end(t)),
    };
  }
  return {
    setAttribute: (k, v) => { for (const h of handles) safeCall(() => h.setAttribute(k, v)); },
    setAttributes: a => { for (const h of handles) safeCall(() => h.setAttributes(a)); },
    addEvent: (n, a, t) => { for (const h of handles) safeCall(() => h.addEvent(n, a, t)); },
    setStatus: (s, m) => { for (const h of handles) safeCall(() => h.setStatus(s, m)); },
    recordException: e => { for (const h of handles) safeCall(() => h.recordException(e)); },
    end: t => { for (const h of handles) safeCall(() => h.end(t)); },
  };
}

export async function withSpan<T>(name: string, options: StartSpanOptions, run: (span: SpanHandle) => Promise<T>): Promise<T> {
  const span = startSpan(name, options);
  try {
    const result = await run(span);
    span.setStatus('ok');
    return result;
  } catch (error) {
    span.recordException(error);
    span.setStatus('error', error instanceof Error ? error.message : String(error));
    throw error;
  } finally {
    span.end();
  }
}

export class InMemorySpanRecorder implements SpanRecorder {
  readonly spans: RecordedSpan[] = [];

  constructor(private readonly maxSpans = 1000) {}

  clear(): void {
    this.spans.length = 0;
  }

  startSpan(name: string, options: StartSpanOptions = {}): SpanHandle {
    const startedAtMs = options.startTimeMs ?? Date.now();
    const startPerf = performance.now();
    const attributes: Record<string, SpanAttributeValue> = {};
    const events: SpanEvent[] = [];
    let status: SpanStatus = 'unset';
    let statusMessage: string | undefined;
    let ended = false;

    const assign = (attrs?: SpanAttributes) => {
      if (!attrs) return;
      for (const [k, v] of Object.entries(attrs)) {
        if (v !== undefined) attributes[k] = v;
      }
    };
    assign(options.attributes);

    return {
      setAttribute: (key, value) => { if (!ended && value !== undefined) attributes[key] = value; },
      setAttributes: attrs => { if (!ended) assign(attrs); },
      addEvent: (eventName, attrs, timestampMs = Date.now()) => {
        if (ended) return;
        const clean: Record<string, SpanAttributeValue> = {};
        if (attrs) {
          for (const [k, v] of Object.entries(attrs)) {
            if (v !== undefined) clean[k] = v;
          }
        }
        events.push({ name: eventName, timestampMs, ...(Object.keys(clean).length ? { attributes: clean } : {}) });
      },
      setStatus: (nextStatus, message) => {
        if (ended) return;
        status = nextStatus;
        statusMessage = message;
      },
      recordException: error => {
        if (ended) return;
        const message = error instanceof Error ? error.message : String(error);
        const type = error instanceof Error ? error.name : typeof error;
        events.push({
          name: 'exception',
          timestampMs: Date.now(),
          attributes: { 'exception.type': type, 'exception.message': message.slice(0, 240) },
        });
      },
      end: endTimeMs => {
        if (ended) return;
        ended = true;
        const durationMs = endTimeMs !== undefined ? Math.max(0, endTimeMs - startedAtMs) : Math.max(0, performance.now() - startPerf);
        const endedAtMs = endTimeMs ?? startedAtMs + durationMs;
        if (this.spans.length >= this.maxSpans) this.spans.shift();
        this.spans.push({
          name,
          kind: options.kind ?? 'internal',
          startedAtMs,
          endedAtMs,
          durationMs,
          status,
          ...(statusMessage !== undefined ? { statusMessage } : {}),
          attributes,
          events,
        });
      },
    };
  }
}

// --- Default EIGOS runtime metrics (strictly low-cardinality labels) ---

export interface ProviderMetrics {
  providerCircuitState: Gauge;
  providerOwnerCircuitsOpen: Gauge;
  providerCircuitTransitionsTotal: Counter;
  providerResilienceRejectionsTotal: Counter;
  providerInflight: Gauge;
  providerCallsTotal: Counter;
  providerCallDurationMs: Histogram;
}

export function bindProviderMetrics(registry: MetricsRegistry): ProviderMetrics {
  return {
    providerCircuitState: registry.gauge({
      name: 'eigos_provider_circuit_state',
      help: 'Provider circuit breaker state (0=closed, 1=half_open, 2=open)',
      labelNames: ['provider', 'scope'],
      maxSeries: 256,
    }),
    providerOwnerCircuitsOpen: registry.gauge({
      name: 'eigos_provider_owner_circuits_open',
      help: 'Number of owner-isolated circuits currently open for a provider',
      labelNames: ['provider'],
      maxSeries: 256,
    }),
    providerCircuitTransitionsTotal: registry.counter({
      name: 'eigos_provider_circuit_transitions_total',
      help: 'Total provider circuit breaker state transitions',
      labelNames: ['provider', 'scope', 'from', 'to'],
      maxSeries: 512,
    }),
    providerResilienceRejectionsTotal: registry.counter({
      name: 'eigos_provider_resilience_rejections_total',
      help: 'Total provider calls rejected by bulkhead concurrency or circuit breaker',
      labelNames: ['provider', 'scope', 'reason'],
      maxSeries: 256,
    }),
    providerInflight: registry.gauge({
      name: 'eigos_provider_inflight',
      help: 'Current in-flight outbound calls per provider',
      labelNames: ['provider'],
      maxSeries: 256,
    }),
    providerCallsTotal: registry.counter({
      name: 'eigos_provider_calls_total',
      help: 'Total governed provider calls by outcome and execution mode',
      labelNames: ['provider', 'mode', 'outcome'],
      maxSeries: 512,
    }),
    providerCallDurationMs: registry.histogram({
      name: 'eigos_provider_call_duration_ms',
      help: 'Duration of governed provider calls in milliseconds',
      labelNames: ['provider', 'mode', 'outcome'],
      maxSeries: 512,
    }),
  };
}

export const metrics = new MetricsRegistry();

export const runtimeMetrics = {
  operationDurationMs: metrics.histogram({
    name: 'eigos_operation_duration_ms',
    help: 'Duration of timed runtime operations in milliseconds',
    labelNames: ['stage', 'operation', 'outcome'],
    maxSeries: 256,
  }),
  operationsTotal: metrics.counter({
    name: 'eigos_operations_total',
    help: 'Total timed runtime operations',
    labelNames: ['stage', 'operation', 'outcome'],
    maxSeries: 256,
  }),
  operationErrorsTotal: metrics.counter({
    name: 'eigos_operation_errors_total',
    help: 'Total timed runtime operations that threw an error',
    labelNames: ['stage', 'operation'],
    maxSeries: 256,
  }),
  operationDbStatementsTotal: metrics.counter({
    name: 'eigos_operation_db_statements_total',
    help: 'Total PostgreSQL statements executed inside timed runtime operations',
    labelNames: ['stage'],
    maxSeries: 32,
  }),
  operationDbDurationMs: metrics.histogram({
    name: 'eigos_operation_db_duration_ms',
    help: 'Database round-trip duration inside timed runtime operations in milliseconds',
    labelNames: ['stage'],
    maxSeries: 32,
  }),
  operationDbLockTimeoutsTotal: metrics.counter({
    name: 'eigos_operation_db_lock_timeouts_total',
    help: 'Database lock timeouts observed inside timed runtime operations',
    labelNames: ['stage'],
    maxSeries: 32,
  }),
  hotEditBatchesTotal: metrics.counter({
    name: 'eigos_hot_edit_batches_total',
    help: 'Total coalesced hot-edit commit batches',
  }),
  hotEditBatchSize: metrics.histogram({
    name: 'eigos_hot_edit_batch_size',
    help: 'Number of requests merged into each hot-edit batch',
    buckets: [1, 2, 4, 8, 16, 32, 64],
  }),
  commitFallbacksTotal: metrics.counter({
    name: 'eigos_commit_fallbacks_total',
    help: 'Total object-scoped commits that fell back to the exclusive edit lock',
    labelNames: ['operation', 'reason'],
    maxSeries: 128,
  }),
  objectLockWaitsTotal: metrics.counter({
    name: 'eigos_object_lock_waits_total',
    help: 'Total reported object advisory lock wait events',
    labelNames: ['mode'],
    maxSeries: 16,
  }),
  objectLockWaitMs: metrics.histogram({
    name: 'eigos_object_lock_wait_ms',
    help: 'Reported object advisory lock wait duration in milliseconds',
    labelNames: ['mode'],
    maxSeries: 16,
  }),
  runtimeEventsTotal: metrics.counter({
    name: 'eigos_runtime_events_total',
    help: 'Total structured runtime operation events recorded',
    labelNames: ['event'],
    maxSeries: 128,
  }),
  accessCacheTotal: metrics.counter({
    name: 'eigos_access_cache_total',
    help: 'Total permission snapshot cache lookups by result',
    labelNames: ['result'],
    maxSeries: 8,
  }),
  readReplicaFallbacksTotal: metrics.counter({
    name: 'eigos_read_replica_fallbacks_total',
    help: 'Total read-replica queries that fell back to the primary database',
    labelNames: ['reason'],
    maxSeries: 16,
  }),
  kernelRouteDurationMs: metrics.histogram({
    name: 'eigos_kernel_route_duration_ms',
    help: 'Top-level runtime read duration through return or error, including reference fallback, in milliseconds',
    labelNames: ['operation', 'route', 'outcome'],
    maxSeries: 96,
  }),
  kernelShadowTotal: metrics.counter({
    name: 'eigos_kernel_shadow_total',
    help: 'Completed kernel shadow comparisons by terminal outcome, separate from request counts',
    labelNames: ['operation', 'outcome'],
    maxSeries: 32,
  }),
  kernelFallbacksTotal: metrics.counter({
    name: 'eigos_kernel_fallbacks_total',
    help: 'Total query kernel evaluations that fell back to the reference engine',
    labelNames: ['reason'],
    maxSeries: 16,
  }),
  ...bindProviderMetrics(metrics),
};
