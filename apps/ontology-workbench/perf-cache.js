// Release-keyed Stale-While-Revalidate (SWR) client cache, in-flight deduplicator,
// AbortController coordinator, and 60fps virtual table helper for MDN Foundry Workbench.
// Zero external dependencies, zero SVG, pure safe DOM node APIs only.

const VOLATILE_KEYS = new Set(['requestId']);

/**
 * Deterministic canonical JSON serializer for cache keys.
 * Sorts object keys recursively and strips volatile per-attempt keys.
 */
export function canonicalize(value) {
  if (value === null || value === undefined) return 'null';
  const t = typeof value;
  if (t === 'number') return Number.isFinite(value) ? String(value) : 'null';
  if (t === 'boolean') return value ? 'true' : 'false';
  if (t === 'string') return JSON.stringify(value);
  if (Array.isArray(value)) {
    return '[' + value.map((item) => canonicalize(item)).join(',') + ']';
  }
  if (t === 'object') {
    const keys = Object.keys(value)
      .filter((k) => !VOLATILE_KEYS.has(k) && value[k] !== undefined)
      .sort();
    return (
      '{' +
      keys.map((k) => JSON.stringify(k) + ':' + canonicalize(value[k])).join(',') +
      '}'
    );
  }
  return 'null';
}

/**
 * Build a strict release-keyed cache key tuple:
 * (ontology, organization, scenarioId, releaseDigest, endpoint, canonicalKey)
 */
export function buildCacheKey({
  ontology = '',
  organization = '',
  scenarioId = '',
  releaseDigest = '',
  endpoint = '',
  payload = undefined,
}) {
  const canonicalKey = payload === undefined ? '' : canonicalize(payload);
  return [
    String(ontology || ''),
    String(organization || ''),
    String(scenarioId || ''),
    String(releaseDigest || ''),
    String(endpoint || ''),
    canonicalKey,
  ].join('\u001f');
}

// Read-only endpoints safe for release-keyed SWR caching.
const CACHEABLE_SERVICE_BUCKETS = new Map([
  ['raw_definition', { bucket: 'model', ttlMs: 30_000, staleTtlMs: 300_000 }],
  ['object_view', { bucket: 'objects', ttlMs: 30_000, staleTtlMs: 180_000 }],
  ['follow_links', { bucket: 'objects', ttlMs: 15_000, staleTtlMs: 90_000 }],
  ['installed_solution_views', { bucket: 'views', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['machinery_processes', { bucket: 'machinery', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['machinery_reviews', { bucket: 'machinery', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['tasks', { bucket: 'processes', ttlMs: 15_000, staleTtlMs: 90_000 }],
  ['workflow_runs', { bucket: 'processes', ttlMs: 15_000, staleTtlMs: 90_000 }],
  ['pending_scenario_reviews', { bucket: 'processes', ttlMs: 15_000, staleTtlMs: 90_000 }],
  ['list_pipelines', { bucket: 'pipelines', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_data_connections', { bucket: 'pipelines', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_input_snapshots', { bucket: 'pipelines', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_pipeline_builds', { bucket: 'pipelines', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_pipeline_sync_schedules', { bucket: 'pipelines', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['published_workflows', { bucket: 'published', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['workflows', { bucket: 'rules', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['rules', { bucket: 'rules', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['observation_interests', { bucket: 'rules', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['get_bundle_policy', { bucket: 'governance', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_candidate_bundles', { bucket: 'governance', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_solution_installations', { bucket: 'governance', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_resources', { bucket: 'governance', ttlMs: 15_000, staleTtlMs: 120_000 }],
  ['list_organizations', { bucket: 'orgs', ttlMs: 30_000, staleTtlMs: 180_000 }],
]);

// Service names that are read-only even when not SWR-cached (so they never trigger mutation invalidations).
const READ_ONLY_UNCACHED_SERVICES = new Set([
  'workbench_access',
  'get_object_sync_status',
  'read_object',
  'aggregate_set',
  'evaluate_set',
  'semantic_search',
  'list_sets',
  'get_set',
  'list_branches',
  'get_branch',
  'list_quarantined_rows',
  'preview_pipeline',
  'preview_input_snapshot',
  'probe_data_connection',
  'trace_property_lineage',
  'trace_object_lineage',
  'get_pipeline',
  'get_pipeline_build',
  'list_action_log',
  'edit_history',
  'execution_trace',
  'materialized_links',
  'read_time_series',
  'machinery_analysis',
  'machinery_next_actions',
  'process_status',
  'process_notifications',
  'list_scenarios',
  'inspect_scenario',
  'compare_scenarios',
  'scenario_trial_options',
  'evaluation_suites',
  'list_compute_endpoints',
  'list_organization_members',
  'get_organization',
  'get_candidate_bundle',
  'diff_candidate_bundles',
  'evaluate_bundle_gate',
  'list_solution_install_jobs',
  'list_applied_components',
  'get_solution_installation',
  'analyze_change_impact',
  'resource_lineage',
]);

/**
 * Classify a workbench HTTP request for SWR caching and automatic invalidation.
 */
export function classifyEndpoint(path, input) {
  const cleanPath = String(path || '').split('?')[0];
  const isPost = input !== undefined;

  if (!isPost && cleanPath === '/ontology') {
    return { cacheable: true, bucket: 'model', ttlMs: 30_000, staleTtlMs: 300_000, invalidates: null };
  }
  if (!isPost && cleanPath === '/workbench/aifde/modes') {
    return { cacheable: true, bucket: 'aifde', ttlMs: 30_000, staleTtlMs: 180_000, invalidates: null };
  }
  if (!isPost && cleanPath === '/workbench/aifde/proposals') {
    return { cacheable: true, bucket: 'aifde', ttlMs: 15_000, staleTtlMs: 90_000, invalidates: null };
  }
  if (isPost && cleanPath === '/ontology/query') {
    return { cacheable: true, bucket: 'query', ttlMs: 15_000, staleTtlMs: 90_000, invalidates: null };
  }
  if (isPost && cleanPath === '/ontology/actions') {
    return {
      cacheable: false,
      bucket: null,
      invalidates: ['query', 'objects', 'views', 'processes', 'machinery'],
    };
  }
  if (cleanPath.startsWith('/ontology/services/')) {
    const svc = cleanPath.slice('/ontology/services/'.length);
    const cached = CACHEABLE_SERVICE_BUCKETS.get(svc);
    if (cached) {
      return { cacheable: true, ...cached, invalidates: null };
    }
    if (READ_ONLY_UNCACHED_SERVICES.has(svc)) {
      return { cacheable: false, bucket: null, invalidates: null };
    }
    // Mutating service call — compute minimal targeted invalidation buckets (or '*' for structural changes).
    if (svc.includes('pipeline') || svc.includes('connection') || svc.includes('snapshot') || svc.includes('quarantined') || svc === 'retry_index') {
      return { cacheable: false, bucket: null, invalidates: ['pipelines', 'query', 'views'] };
    }
    if (svc === 'save_object_view') {
      return { cacheable: false, bucket: null, invalidates: ['objects', 'views'] };
    }
    if (svc.includes('workflow') || svc.includes('rule') || svc.includes('observation')) {
      return { cacheable: false, bucket: null, invalidates: ['rules', 'published', 'processes', 'machinery'] };
    }
    if (svc.includes('machinery') || svc.includes('scenario')) {
      return { cacheable: false, bucket: null, invalidates: ['machinery', 'processes', 'query'] };
    }
    if (svc.includes('organization')) {
      return { cacheable: false, bucket: null, invalidates: ['orgs'] };
    }
    // Structural mutations (branch merge, bundle install, package import, etc.) invalidate everything.
    return { cacheable: false, bucket: null, invalidates: ['*'] };
  }
  if (isPost && cleanPath.startsWith('/workbench/aifde/')) {
    if (cleanPath.includes('/apply') || cleanPath.includes('/propose') || cleanPath.includes('/review') || cleanPath.includes('/approve') || cleanPath.includes('/reject')) {
      return { cacheable: false, bucket: null, invalidates: ['aifde', 'model', 'pipelines', 'views', 'query', 'governance'] };
    }
    return { cacheable: false, bucket: null, invalidates: ['aifde'] };
  }

  return { cacheable: false, bucket: null, invalidates: null };
}

function clonePayload(value) {
  if (value === null || typeof value !== 'object') return value;
  try {
    return structuredClone(value);
  } catch {
    return value;
  }
}

function makeAbortError() {
  if (typeof DOMException !== 'undefined') {
    return new DOMException('The operation was aborted.', 'AbortError');
  }
  const err = new Error('The operation was aborted.');
  err.name = 'AbortError';
  return err;
}

function raceWithSignal(promise, signal, onCallerAbort) {
  if (!signal) return promise;
  if (signal.aborted) {
    onCallerAbort?.();
    return Promise.reject(makeAbortError());
  }
  return new Promise((resolve, reject) => {
    const onAbort = () => {
      onCallerAbort?.();
      reject(makeAbortError());
    };
    signal.addEventListener('abort', onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener('abort', onAbort);
        resolve(value);
      },
      (error) => {
        signal.removeEventListener('abort', onAbort);
        reject(error);
      },
    );
  });
}

/**
 * Create a release-keyed SWR cache with in-flight deduplication and AbortController support.
 */
export function createWorkbenchPerfCache(options = {}) {
  const maxEntries = Math.max(32, options.maxEntries ?? 300);
  const defaultTtlMs = options.defaultTtlMs ?? 15_000;
  const defaultStaleTtlMs = options.defaultStaleTtlMs ?? 120_000;
  const nowFn = options.now ?? (() => Date.now());

  // Map<key, { value, bucket, storedAt, ttlMs, staleTtlMs, epoch }>
  const store = new Map();
  // Map<key, { promise, controller, callers, isBackground, bucket, epoch }>
  const inFlight = new Map();
  let mutationEpoch = 0;

  const stats = {
    hits: 0,
    staleHits: 0,
    misses: 0,
    deduped: 0,
    invalidations: 0,
    prefetches: 0,
    revalidations: 0,
    aborts: 0,
  };

  function pruneIfNeeded() {
    while (store.size > maxEntries) {
      const oldestKey = store.keys().next().value;
      if (oldestKey === undefined) break;
      store.delete(oldestKey);
    }
  }

  function writeEntry(key, bucket, value, ttlMs, staleTtlMs, startedEpoch) {
    // Guard against stale response writing back after an invalidation happened mid-flight.
    if (startedEpoch !== mutationEpoch) return;
    store.delete(key); // refresh LRU position
    store.set(key, {
      value: clonePayload(value),
      bucket,
      storedAt: nowFn(),
      ttlMs: ttlMs ?? defaultTtlMs,
      staleTtlMs: staleTtlMs ?? defaultStaleTtlMs,
      epoch: startedEpoch,
    });
    pruneIfNeeded();
  }

  function readEntry(key) {
    const entry = store.get(key);
    if (!entry) return null;
    const ageMs = Math.max(0, nowFn() - entry.storedAt);
    if (ageMs > entry.staleTtlMs) {
      store.delete(key);
      return null;
    }
    return {
      entry,
      ageMs,
      stale: ageMs > entry.ttlMs,
    };
  }

  function startNetworkFetch(key, meta, fetcher, { background = false } = {}) {
    const existing = inFlight.get(key);
    if (existing) {
      stats.deduped++;
      return existing;
    }

    const controller = new AbortController();
    const startedEpoch = mutationEpoch;
    const record = {
      controller,
      callers: 0,
      isBackground: background,
      bucket: meta.bucket,
      epoch: startedEpoch,
      promise: null,
    };

    record.promise = Promise.resolve()
      .then(() => fetcher(controller.signal))
      .then((data) => {
        if (meta.cacheable) {
          writeEntry(key, meta.bucket, data, meta.ttlMs, meta.staleTtlMs, startedEpoch);
        }
        return data;
      })
      .finally(() => {
        if (inFlight.get(key) === record) {
          inFlight.delete(key);
        }
      });

    inFlight.set(key, record);
    return record;
  }

  function getSync(scope, path, input) {
    const meta = classifyEndpoint(path, input);
    if (!meta.cacheable) return { hit: false, stale: false, value: undefined, ageMs: 0 };
    const key = buildCacheKey({ ...scope, endpoint: path, payload: input });
    const found = readEntry(key);
    if (!found) return { hit: false, stale: false, value: undefined, ageMs: 0 };
    return {
      hit: true,
      stale: found.stale,
      value: clonePayload(found.entry.value),
      ageMs: found.ageMs,
    };
  }

  function fetchWithCache(scope, path, input, fetcher, callOptions = {}) {
    const t0 = typeof performance !== 'undefined' ? performance.now() : nowFn();
    const meta = classifyEndpoint(path, input);
    const bypass = Boolean(callOptions.bypassCache || callOptions.cache === false);
    const signal = callOptions.signal;

    // Non-cacheable request (either uncached read or mutating write).
    if (!meta.cacheable || bypass) {
      if (signal?.aborted) {
        stats.aborts++;
        return Promise.reject(makeAbortError());
      }
      return Promise.resolve()
        .then(() => fetcher(signal))
        .then((data) => {
          if (meta.invalidates) {
            invalidateBuckets(meta.invalidates);
          } else if (meta.cacheable && bypass) {
            const key = buildCacheKey({ ...scope, endpoint: path, payload: input });
            writeEntry(key, meta.bucket, data, meta.ttlMs, meta.staleTtlMs, mutationEpoch);
          }
          const elapsedMs = (typeof performance !== 'undefined' ? performance.now() : nowFn()) - t0;
          return { data: clonePayload(data), source: 'network', elapsedMs };
        })
        .catch((err) => {
          if (err?.name === 'AbortError') stats.aborts++;
          throw err;
        });
    }

    const key = buildCacheKey({ ...scope, endpoint: path, payload: input });
    const found = readEntry(key);

    if (found && !found.stale) {
      stats.hits++;
      const elapsedMs = (typeof performance !== 'undefined' ? performance.now() : nowFn()) - t0;
      return Promise.resolve({
        data: clonePayload(found.entry.value),
        source: 'fresh',
        elapsedMs,
      });
    }

    if (found && found.stale) {
      stats.hits++;
      stats.staleHits++;
      stats.revalidations++;
      // Serve immediately in 0ms while revalidating silently in the background.
      const bg = startNetworkFetch(key, meta, fetcher, { background: true });
      bg.promise.catch(() => {});
      const elapsedMs = (typeof performance !== 'undefined' ? performance.now() : nowFn()) - t0;
      return Promise.resolve({
        data: clonePayload(found.entry.value),
        source: 'stale',
        elapsedMs,
      });
    }

    stats.misses++;
    const alreadyInFlight = inFlight.has(key);
    const record = startNetworkFetch(key, meta, fetcher, { background: false });
    record.callers++;
    record.isBackground = false;

    const guarded = raceWithSignal(record.promise, signal, () => {
      stats.aborts++;
      record.callers = Math.max(0, record.callers - 1);
      if (record.callers === 0 && !record.isBackground) {
        record.controller.abort();
      }
    }).then((data) => {
      record.callers = Math.max(0, record.callers - 1);
      const elapsedMs = (typeof performance !== 'undefined' ? performance.now() : nowFn()) - t0;
      return {
        data: clonePayload(data),
        source: alreadyInFlight ? 'dedup' : 'network',
        elapsedMs,
      };
    });

    return guarded;
  }

  function prefetch(scope, path, input, fetcher) {
    const meta = classifyEndpoint(path, input);
    if (!meta.cacheable) return Promise.resolve(false);
    const key = buildCacheKey({ ...scope, endpoint: path, payload: input });
    const found = readEntry(key);
    if (found && !found.stale) return Promise.resolve(true);
    if (inFlight.has(key)) return Promise.resolve(true);
    stats.prefetches++;
    const record = startNetworkFetch(key, meta, fetcher, { background: true });
    return record.promise.then(
      () => true,
      () => false,
    );
  }

  function invalidateBuckets(buckets) {
    if (!buckets || !buckets.length) return 0;
    mutationEpoch++;
    let removed = 0;
    const all = buckets.includes('*');
    const targetSet = all ? null : new Set(buckets);
    for (const [key, entry] of store.entries()) {
      if (all || targetSet.has(entry.bucket)) {
        store.delete(key);
        removed++;
      }
    }
    for (const [key, record] of inFlight.entries()) {
      if (all || targetSet.has(record.bucket)) {
        if (record.isBackground) record.controller.abort();
        inFlight.delete(key);
      }
    }
    stats.invalidations++;
    return removed;
  }

  function invalidateForMutation(path, input) {
    const meta = classifyEndpoint(path, input);
    if (meta.invalidates) {
      return invalidateBuckets(meta.invalidates);
    }
    return 0;
  }

  function invalidateAll() {
    return invalidateBuckets(['*']);
  }

  function isWarm(scope, specs = []) {
    if (!specs.length) return false;
    return specs.every(({ path, input }) => getSync(scope, path, input).hit);
  }

  function getStats() {
    return {
      ...stats,
      size: store.size,
      inFlight: inFlight.size,
      epoch: mutationEpoch,
    };
  }

  return {
    getSync,
    fetchWithCache,
    prefetch,
    invalidateBuckets,
    invalidateForMutation,
    invalidateAll,
    isWarm,
    getStats,
  };
}

/**
 * 60fps Windowed Virtual Table renderer (pure DOM nodes, zero unsafe HTML string injection, zero SVG).
 * Automatically renders normally when items.length <= threshold (default 60),
 * and switches to viewport-windowed virtual rendering when items.length > threshold.
 */
export function createVirtualTable({
  element,
  headers,
  items,
  renderRowCells,
  onSelect,
  rowHeight = 40,
  overscan = 10,
  threshold = 60,
  maxHeight = 540,
  selectedIndex = -1,
  getRowKey = (_item, idx) => String(idx),
  selectedKey = null,
}) {
  const total = items.length;
  const virtualized = total > threshold;
  let currentSelectedIndex = selectedIndex;
  let currentSelectedKey = selectedKey;

  const colCount = Math.max(1, headers.length);
  const thead = element(
    'thead',
    {},
    element(
      'tr',
      {},
      headers.map((text) => element('th', {}, text)),
    ),
  );
  const tbody = element('tbody', {});
  const tableEl = element('table', { class: virtualized ? 'virtual-table' : '' }, thead, tbody);
  const scrollWrap = element(
    'div',
    {
      class: virtualized ? 'scroll virtual-table-scroll' : 'scroll',
      'data-virtualized': String(virtualized),
      'data-total-rows': String(total),
    },
    tableEl,
  );
  if (virtualized) {
    scrollWrap.style.maxHeight = `${maxHeight}px`;
  }

  function isRowSelected(item, index) {
    if (currentSelectedKey !== null && currentSelectedKey !== undefined) {
      return getRowKey(item, index) === currentSelectedKey;
    }
    return index === currentSelectedIndex;
  }

  function buildDataRow(item, index) {
    const selected = isRowSelected(item, index);
    const activate = onSelect
      ? () => {
          currentSelectedIndex = index;
          currentSelectedKey = getRowKey(item, index);
          updateSelectionClasses();
          return Promise.resolve(onSelect(index, item));
        }
      : undefined;
    const cells = renderRowCells(item, index);
    return element(
      'tr',
      {
        class: `${onSelect ? 'selectable' : ''}${selected ? ' selected' : ''}`.trim(),
        'data-row-index': String(index),
        'data-row-key': getRowKey(item, index),
        ...(onSelect ? { tabindex: '0', 'aria-selected': String(selected) } : {}),
        ...(activate
          ? {
              onclick: activate,
              onkeydown: (event) => {
                if (event.key === 'Enter' || event.key === ' ') {
                  event.preventDefault();
                  activate();
                }
              },
            }
          : {}),
      },
      cells.map((value) => element('td', {}, value ?? '—')),
    );
  }

  function updateSelectionClasses() {
    tbody.querySelectorAll('tr[data-row-index]').forEach((tr) => {
      const idx = Number(tr.dataset.rowIndex);
      const item = items[idx];
      const selected = item !== undefined && isRowSelected(item, idx);
      tr.classList.toggle('selected', selected);
      if (onSelect) tr.setAttribute('aria-selected', String(selected));
    });
  }

  let lastStart = -1;
  let lastEnd = -1;
  let rafPending = 0;

  function makeSpacerRow(heightPx, kind) {
    const td = element('td', { colspan: String(colCount), class: 'virtual-spacer-cell' });
    td.style.height = `${Math.max(0, Math.round(heightPx))}px`;
    td.style.padding = '0';
    td.style.border = '0';
    return element('tr', { class: `virtual-spacer virtual-spacer-${kind}`, 'aria-hidden': 'true' }, td);
  }

  function renderWindow(force = false) {
    if (!virtualized) {
      if (!force && lastStart === 0 && lastEnd === total) return;
      lastStart = 0;
      lastEnd = total;
      const frag = document.createDocumentFragment();
      for (let i = 0; i < total; i++) {
        frag.append(buildDataRow(items[i], i));
      }
      tbody.replaceChildren(frag);
      return;
    }

    const viewportH = scrollWrap.clientHeight || maxHeight;
    const scrollTop = scrollWrap.scrollTop || 0;
    const visibleCount = Math.max(1, Math.ceil(viewportH / rowHeight));
    const start = Math.max(0, Math.floor(scrollTop / rowHeight) - overscan);
    const end = Math.min(total, start + visibleCount + overscan * 2);

    if (!force && start === lastStart && end === lastEnd) return;
    lastStart = start;
    lastEnd = end;

    const frag = document.createDocumentFragment();
    const topPad = start * rowHeight;
    const bottomPad = Math.max(0, (total - end) * rowHeight);

    if (topPad > 0) frag.append(makeSpacerRow(topPad, 'top'));
    for (let i = start; i < end; i++) {
      frag.append(buildDataRow(items[i], i));
    }
    if (bottomPad > 0) frag.append(makeSpacerRow(bottomPad, 'bottom'));
    tbody.replaceChildren(frag);
    scrollWrap.dataset.renderedStart = String(start);
    scrollWrap.dataset.renderedEnd = String(end);
    scrollWrap.dataset.renderedRows = String(end - start);
  }

  if (virtualized) {
    scrollWrap.addEventListener(
      'scroll',
      () => {
        if (rafPending) return;
        rafPending = requestAnimationFrame(() => {
          rafPending = 0;
          renderWindow(false);
        });
      },
      { passive: true },
    );
  }

  renderWindow(true);

  scrollWrap._virtualTable = {
    isVirtualized: () => virtualized,
    getWindow: () => ({ start: lastStart, end: lastEnd, total }),
    setSelected: ({ index = -1, key = null } = {}) => {
      currentSelectedIndex = index;
      currentSelectedKey = key;
      updateSelectionClasses();
    },
    scrollToRow: (index) => {
      const clamped = Math.max(0, Math.min(total - 1, index));
      if (virtualized) {
        scrollWrap.scrollTop = clamped * rowHeight;
        renderWindow(true);
      } else {
        const row = tbody.querySelector(`tr[data-row-index="${clamped}"]`);
        row?.scrollIntoView?.({ block: 'nearest' });
      }
    },
    refresh: () => renderWindow(true),
  };

  return scrollWrap;
}
