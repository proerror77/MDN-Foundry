// A trusted renderer is registered by the host. Installed packages contain data bindings only.
// Reactive Workshop multi-widget host & zero-SVG HiDPI Canvas charts (safe DOM APIs only).

import { buildChartSeries, resolveActionParamBindings, safeReadProp } from './workshop-runtime.js';
import { extractObjectTitle, formatCellValue } from './format.js';

export function widgetRows(view, objects) {
  return objects.filter(({ref}) => ref?.type === view.objectType).map(({ref, revision, properties}) => ({
    ref: { type: ref.type, id: ref.id }, revision,
    fields: Object.fromEntries(Object.entries(view.widget.bindings)
      .filter(([,name]) => view.columns.includes(name) && Object.hasOwn(properties, name))
      .map(([key,name]) => [key, structuredClone(properties[name])])),
  }));
}

export function mountWorkshopWidget(results, registry, view, inspect) {
  const host = document.createElement('section');
  host.className = 'workshop-widget';
  host.setAttribute('aria-label', view.title);
  results.before(host);
  const controller = new AbortController();
  let allowed = new Map();
  let renderer;
  const observer = new MutationObserver(() => {
    if (!host.isConnected) {
      observer.disconnect();
      controller.abort();
      allowed.clear();
    }
  });
  observer.observe(document.body, {subtree: true, childList: true});
  function unavailable() {
    controller.abort();
    observer.disconnect();
    host.textContent = '组件不可用，可继续使用对象列表。';
  }
  const mount = registry instanceof Map && registry.get(view.widget.name);
  try {
    if (!mount) unavailable();
    else renderer = mount(host, {
      signal: controller.signal,
      select(id) {
        if (host.isConnected && !controller.signal.aborted && allowed.has(id)) inspect(allowed.get(id));
      },
    });
  } catch { unavailable(); }
  return {
    update(objects) {
      if (controller.signal.aborted) return;
      allowed = new Map(objects.filter(o => o.ref.type === view.objectType).map(o => [o.ref.id, {...o.ref}]));
      try { renderer.update(widgetRows(view, objects)); } catch { unavailable(); }
    },
    select(ref) {
      if (!controller.signal.aborted) {
        try { renderer.select?.(ref.id); } catch { unavailable(); }
      }
    },
  };
}

// ============================================================================
// Reactive Workshop Multi-Widget Host & Zero-SVG HiDPI Canvas Charts
// ============================================================================

const CHART_PALETTE = [
  '#2563eb', // Blueprint cobalt
  '#0f766e', // Foundry teal
  '#4f46e5', // Indigo
  '#0891b2', // Cyan
  '#d97706', // Amber
  '#059669', // Emerald
  '#e11d48', // Rose
  '#475569', // Slate
];

const CHART_FONT = "-apple-system, BlinkMacSystemFont, 'Inter', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', sans-serif";
const CHART_MONO = "ui-monospace, 'SFMono-Regular', Menlo, Monaco, Consolas, monospace";

const DEFAULT_SPANS = {
  'filter-bar': 12,
  'metric-card': 3,
  table: 8,
  'object-view': 4,
  chart: 6,
  'action-button': 3,
};

function defaultElement(tag, attrs = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attrs)) {
    if (key.startsWith('on') && typeof value === 'function') {
      node.addEventListener(key.slice(2), value);
    } else if (key === 'class') {
      node.className = value;
    } else if (key === 'text') {
      node.textContent = String(value ?? '');
    } else if (value !== undefined && value !== false && value !== null) {
      node.setAttribute(key, value === true ? '' : String(value));
    }
  }
  for (const child of children.flat(Infinity)) {
    if (child !== undefined && child !== null && child !== false && child !== true) {
      node.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
  }
  return node;
}

function firstSlotValue(record, preferredKeys = []) {
  if (!record || typeof record !== 'object') return null;
  for (const key of preferredKeys) {
    if (typeof record[key] === 'string' && record[key]) return record[key];
  }
  for (const val of Object.values(record)) {
    if (typeof val === 'string' && val) return val;
  }
  return null;
}

function objectKey(obj) {
  if (!obj || typeof obj !== 'object') return null;
  if (obj.ref && typeof obj.ref.type === 'string' && typeof obj.ref.id === 'string') {
    return `${obj.ref.type}:${obj.ref.id}`;
  }
  if (typeof obj.type === 'string' && typeof obj.id === 'string') {
    return `${obj.type}:${obj.id}`;
  }
  if (obj.id !== undefined) return String(obj.id);
  return null;
}

function formatMetricValue(value, config = {}) {
  if (value === null || value === undefined || value === '') return '—';
  const format = config?.format || 'number';
  const unit = typeof config?.unit === 'string' ? config.unit.trim() : '';

  if (format === 'text') {
    return unit ? `${String(value)} ${unit}` : String(value);
  }
  const num = typeof value === 'number' ? value : Number(value);
  if (!Number.isFinite(num)) return String(value);

  if (format === 'currency') {
    if (/^[A-Za-z]{3}$/.test(unit)) {
      try {
        return new Intl.NumberFormat('zh-CN', {
          style: 'currency',
          currency: unit.toUpperCase(),
          maximumFractionDigits: 2,
        }).format(num);
      } catch {
        // Fall back to standard currency format below
      }
    }
    const formatted = new Intl.NumberFormat('zh-CN', {
      style: 'currency',
      currency: 'CNY',
      maximumFractionDigits: 2,
    }).format(num);
    return unit && !/^[A-Za-z]{3}$/.test(unit) ? `${formatted} ${unit}` : formatted;
  }

  if (format === 'percent') {
    return new Intl.NumberFormat('zh-CN', {
      style: 'percent',
      maximumFractionDigits: 2,
    }).format(num);
  }

  const formattedNum = Number.isInteger(num)
    ? num.toLocaleString('zh-CN')
    : num.toLocaleString('zh-CN', { maximumFractionDigits: 2 });
  return unit ? `${formattedNum} ${unit}` : formattedNum;
}

function formatCompactTick(num) {
  if (!Number.isFinite(num)) return '0';
  const abs = Math.abs(num);
  if (abs >= 1_000_000_000) return `${(num / 1_000_000_000).toFixed(1)}B`;
  if (abs >= 1_000_000) return `${(num / 1_000_000).toFixed(1)}M`;
  if (abs >= 10_000) return `${(num / 1_000).toFixed(1)}K`;
  if (Number.isInteger(num)) return String(num);
  return num.toFixed(1);
}

function truncateCanvasLabel(ctx2d, text, maxWidth) {
  const s = String(text ?? '');
  if (!s || maxWidth <= 10) return '';
  if (ctx2d.measureText(s).width <= maxWidth) return s;
  const ellipsis = '…';
  let lo = 0;
  let hi = s.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (ctx2d.measureText(s.slice(0, mid) + ellipsis).width <= maxWidth) lo = mid;
    else hi = mid - 1;
  }
  return s.slice(0, lo) + ellipsis;
}

function roundedTopRect(ctx2d, x, y, w, h, r) {
  const radius = Math.min(r, w / 2, Math.max(0, h));
  ctx2d.beginPath();
  ctx2d.moveTo(x, y + h);
  ctx2d.lineTo(x, y + radius);
  ctx2d.quadraticCurveTo(x, y, x + radius, y);
  ctx2d.lineTo(x + w - radius, y);
  ctx2d.quadraticCurveTo(x + w, y, x + w, y + radius);
  ctx2d.lineTo(x + w, y + h);
  ctx2d.closePath();
}

function findObjectTypeModel(model, objectType) {
  if (!model || !objectType) return null;
  const list = Array.isArray(model.objectTypes) ? model.objectTypes : [];
  return list.find((ot) => ot.apiName === objectType) ?? null;
}

function parseFilterInputValue(raw, propDef) {
  const trimmed = String(raw ?? '').trim();
  if (!trimmed) return undefined;
  const propType = propDef?.type;
  if (propType === 'boolean') {
    if (trimmed === 'true') return true;
    if (trimmed === 'false') return false;
    return undefined;
  }
  if (propType === 'integer' || propType === 'number' || propType === 'double' || propType === 'float' || propType === 'long') {
    const num = Number(trimmed);
    return Number.isFinite(num) ? num : trimmed;
  }
  return trimmed;
}

function applyWidgetGridLayout(section, widget, gridCols) {
  const span = Math.max(
    1,
    Math.min(gridCols, widget.layout?.colSpan ?? DEFAULT_SPANS[widget.kind] ?? 6),
  );
  if (widget.layout?.col) {
    const startCol = Math.max(1, Math.min(gridCols, widget.layout.col));
    section.style.gridColumn = `${startCol} / span ${Math.min(span, gridCols - startCol + 1)}`;
  } else {
    section.style.gridColumn = `span ${span}`;
  }
  if (widget.layout?.row) {
    const rowSpan = widget.layout.rowSpan ?? 1;
    section.style.gridRow = `${widget.layout.row} / span ${rowSpan}`;
  } else if (widget.layout?.rowSpan && widget.layout.rowSpan > 1) {
    section.style.gridRow = `span ${widget.layout.rowSpan}`;
  }
}

function renderFilterBarWidget(section, widget, store, varByName, ctx, cleanups) {
  const el = ctx.element ?? defaultElement;
  const outputVar = firstSlotValue(widget.outputs, ['filter', 'value']) ?? firstSlotValue(widget.bindings, ['filter']);
  const varDef = outputVar ? varByName.get(outputVar) : null;
  const otModel = findObjectTypeModel(ctx.model, widget.objectType || varDef?.objectType);
  const propMap = otModel?.properties ?? {};

  const configuredFields = Array.isArray(widget.config?.filterFields) && widget.config.filterFields.length
    ? widget.config.filterFields
    : Object.keys(propMap).slice(0, 4);

  const header = el(
    'div',
    { class: 'rw-widget-header' },
    el('h3', { class: 'rw-widget-title' }, widget.title),
    outputVar ? el('span', { class: 'rw-var-chip' }, `→ ${outputVar}`) : null,
  );
  const body = el('div', { class: 'rw-filter-bar' });
  section.replaceChildren(header, body);

  if (!outputVar) {
    body.replaceChildren(el('span', { class: 'subtle' }, '未绑定筛选输出变量（outputs.filter）。'));
    return;
  }

  const controls = new Map();
  let debounceTimer = 0;

  const readDraftFilter = () => {
    const next = {};
    for (const [fieldName, ctrl] of controls) {
      const parsed = parseFilterInputValue(ctrl.value, propMap[fieldName]);
      if (parsed !== undefined) next[fieldName] = parsed;
    }
    return next;
  };

  const commitFilter = () => {
    clearTimeout(debounceTimer);
    if (varDef?.kind === 'filter') {
      void store.set(outputVar, readDraftFilter());
    } else if (configuredFields.length > 0) {
      const firstCtrl = controls.get(configuredFields[0]);
      const parsed = firstCtrl ? parseFilterInputValue(firstCtrl.value, propMap[configuredFields[0]]) : null;
      void store.set(outputVar, parsed ?? null);
    }
  };

  const scheduleCommit = () => {
    clearTimeout(debounceTimer);
    debounceTimer = setTimeout(commitFilter, 150);
  };

  const currentVal = store.get(outputVar);
  const initialMap = varDef?.kind === 'filter' && currentVal && typeof currentVal === 'object' ? currentVal : {};

  const fieldNames = configuredFields.length ? configuredFields : Object.keys(initialMap);
  if (!fieldNames.length) {
    body.replaceChildren(el('span', { class: 'subtle' }, '请在组件配置中添加 filterFields。'));
    return;
  }

  for (const fieldName of fieldNames) {
    const propDef = propMap[fieldName];
    const initVal = varDef?.kind === 'filter' ? initialMap[fieldName] : currentVal;
    let inputNode;
    if (propDef?.type === 'boolean') {
      inputNode = el(
        'select',
        {
          class: 'rw-filter-input',
          'data-filter-field': fieldName,
          'aria-label': fieldName,
          onchange: commitFilter,
        },
        el('option', { value: '' }, '全部'),
        el('option', { value: 'true', selected: initVal === true }, '是'),
        el('option', { value: 'false', selected: initVal === false }, '否'),
      );
    } else if (Array.isArray(propDef?.enum) && propDef.enum.length > 0) {
      inputNode = el(
        'select',
        {
          class: 'rw-filter-input',
          'data-filter-field': fieldName,
          'aria-label': fieldName,
          onchange: commitFilter,
        },
        el('option', { value: '' }, '全部'),
        ...propDef.enum.map((opt) =>
          el('option', { value: String(opt), selected: String(initVal ?? '') === String(opt) }, String(opt)),
        ),
      );
    } else {
      inputNode = el('input', {
        type: 'search',
        class: 'rw-filter-input',
        'data-filter-field': fieldName,
        'aria-label': fieldName,
        placeholder: `按 ${fieldName} 精确筛选…`,
        value: initVal === undefined || initVal === null ? '' : String(initVal),
        oninput: scheduleCommit,
        onkeydown: (ev) => {
          if (ev.key === 'Enter') {
            ev.preventDefault();
            commitFilter();
          }
        },
      });
    }
    controls.set(fieldName, inputNode);
    body.append(
      el(
        'label',
        { class: 'rw-filter-field' },
        el('span', { class: 'rw-filter-label' }, fieldName),
        inputNode,
      ),
    );
  }

  const resetBtn = el(
    'button',
    {
      type: 'button',
      class: 'btn-compact rw-filter-reset',
      onclick: () => {
        for (const ctrl of controls.values()) ctrl.value = '';
        commitFilter();
      },
    },
    '重置',
  );
  body.append(resetBtn);

  const unsub = store.subscribe(outputVar, (nextVal) => {
    if (varDef?.kind === 'filter') {
      const map = nextVal && typeof nextVal === 'object' ? nextVal : {};
      for (const [fieldName, ctrl] of controls) {
        const expected = map[fieldName] === undefined || map[fieldName] === null ? '' : String(map[fieldName]);
        if (document.activeElement !== ctrl && ctrl.value !== expected) {
          ctrl.value = expected;
        }
      }
    } else if (configuredFields.length > 0) {
      const ctrl = controls.get(configuredFields[0]);
      const expected = nextVal === undefined || nextVal === null ? '' : String(nextVal);
      if (ctrl && document.activeElement !== ctrl && ctrl.value !== expected) {
        ctrl.value = expected;
      }
    }
  });
  cleanups.push(() => {
    clearTimeout(debounceTimer);
    unsub();
  });
}

function renderMetricCardWidget(section, widget, store, _varByName, ctx, cleanups) {
  const el = ctx.element ?? defaultElement;
  const valueVar = firstSlotValue(widget.bindings, ['value', 'metric', 'objects']);
  const labelText = widget.config?.label || widget.title;
  const valueEl = el('div', { class: 'rw-metric-value', 'data-testid': `rw-metric-value-${widget.id}` }, '—');
  const metaEl = el(
    'div',
    { class: 'rw-metric-meta' },
    valueVar ? el('span', { class: 'rw-var-chip' }, valueVar) : null,
    widget.config?.format ? el('span', { class: 'subtle' }, widget.config.format) : null,
  );

  section.replaceChildren(
    el(
      'div',
      { class: 'rw-metric-card' },
      el('div', { class: 'rw-metric-label' }, labelText),
      valueEl,
      metaEl,
    ),
  );

  const sync = () => {
    const raw = valueVar ? store.get(valueVar) : null;
    const displayVal = Array.isArray(raw) ? raw.length : raw;
    valueEl.textContent = formatMetricValue(displayVal, widget.config);
  };

  sync();
  if (valueVar) {
    cleanups.push(store.subscribe(valueVar, sync));
  }
}

function renderTableWidget(section, widget, store, _varByName, ctx, cleanups) {
  const el = ctx.element ?? defaultElement;
  const objectsVar = firstSlotValue(widget.bindings, ['objects', 'rows', 'items']);
  const selectedVar = firstSlotValue(widget.outputs, ['selected', 'object']);
  const pageSize = Math.max(1, Math.min(200, widget.config?.pageSize ?? 25));

  const countBadge = el('span', { class: 'badge' }, '0 条');
  const statusBadge = el('span', { class: 'rw-status-note' });
  const header = el(
    'div',
    { class: 'rw-widget-header' },
    el('div', { class: 'rw-widget-header-left' }, el('h3', { class: 'rw-widget-title' }, widget.title), countBadge),
    el('div', { class: 'rw-widget-header-right' }, statusBadge, objectsVar ? el('span', { class: 'rw-var-chip' }, objectsVar) : null),
  );
  const body = el('div', { class: 'rw-table-body' });
  section.replaceChildren(header, body);

  let currentPage = 0;

  const draw = () => {
    const raw = objectsVar ? store.get(objectsVar) : [];
    const items = Array.isArray(raw) ? raw : [];
    const loading = objectsVar ? store.getLoading(objectsVar) : false;
    const errText = objectsVar ? store.getError(objectsVar) : null;

    countBadge.textContent = `${items.length} 条`;
    statusBadge.textContent = loading ? '加载中…' : errText ? `查询失败：${errText}` : '';
    statusBadge.classList.toggle('is-error', Boolean(errText));

    if (!items.length) {
      body.replaceChildren(el('div', { class: 'rw-empty' }, loading ? '正在查询实时对象…' : '暂无匹配记录。'));
      return;
    }

    const totalPages = Math.max(1, Math.ceil(items.length / pageSize));
    if (currentPage >= totalPages) currentPage = totalPages - 1;
    const pageItems = items.slice(currentPage * pageSize, (currentPage + 1) * pageSize);

    const configuredCols = Array.isArray(widget.columns) && widget.columns.length ? widget.columns : null;
    const sample = pageItems[0];
    const inferredCols = configuredCols ?? Object.keys(sample?.properties ?? sample ?? {}).filter((k) => k !== 'ref' && k !== 'revision' && k !== 'properties').slice(0, 7);
    const selectedObj = selectedVar ? store.get(selectedVar) : null;
    const selectedKey = objectKey(selectedObj);

    const thead = el(
      'thead',
      {},
      el(
        'tr',
        {},
        el('th', {}, '对象'),
        ...inferredCols.map((col) => el('th', {}, col)),
      ),
    );

    const tbody = el(
      'tbody',
      {},
      pageItems.map((obj) => {
        const key = objectKey(obj);
        const isSelected = Boolean(selectedKey && key && key === selectedKey);
        const titleInfo = extractObjectTitle(obj);
        const idLabel = obj?.ref?.id ?? obj?.id ?? '—';
        const activate = () => {
          if (selectedVar) {
            void store.set(selectedVar, obj);
          }
          ctx.onSelectObject?.(obj);
        };
        return el(
          'tr',
          {
            class: `selectable${isSelected ? ' selected' : ''}`,
            tabindex: '0',
            'aria-selected': String(isSelected),
            'data-object-id': String(idLabel),
            onclick: activate,
            onkeydown: (ev) => {
              if (ev.key === 'Enter' || ev.key === ' ') {
                ev.preventDefault();
                activate();
              }
            },
          },
          el(
            'td',
            {},
            titleInfo && titleInfo.text !== String(idLabel)
              ? el('div', { class: 'obj-cell' }, el('span', { class: 'obj-title' }, titleInfo.text), el('span', { class: 'rw-id-sub' }, String(idLabel)))
              : el('span', { class: 'rw-id-sub' }, String(idLabel)),
          ),
          ...inferredCols.map((col) =>
            el('td', {}, formatCellValue(el, safeReadProp(obj, col), { key: col })),
          ),
        );
      }),
    );

    const pager = totalPages > 1
      ? el(
          'div',
          { class: 'rw-pager' },
          el(
            'button',
            {
              type: 'button',
              class: 'btn-compact',
              disabled: currentPage === 0,
              onclick: () => {
                currentPage = Math.max(0, currentPage - 1);
                draw();
              },
            },
            '上一页',
          ),
          el('span', { class: 'subtle' }, `第 ${currentPage + 1} / ${totalPages} 页`),
          el(
            'button',
            {
              type: 'button',
              class: 'btn-compact',
              disabled: currentPage >= totalPages - 1,
              onclick: () => {
                currentPage = Math.min(totalPages - 1, currentPage + 1);
                draw();
              },
            },
            '下一页',
          ),
        )
      : null;

    body.replaceChildren(
      el('div', { class: 'scroll rw-table-scroll' }, el('table', {}, thead, tbody)),
      pager,
    );
  };

  draw();
  if (objectsVar) {
    cleanups.push(store.subscribe(objectsVar, () => {
      currentPage = 0;
      draw();
    }));
  }
  if (selectedVar) {
    cleanups.push(store.subscribe(selectedVar, draw));
  }
  cleanups.push(store.subscribeStatus(draw));
}

function renderChartWidget(section, widget, store, varByName, ctx, cleanups) {
  const el = ctx.element ?? defaultElement;
  const objectsVar = firstSlotValue(widget.bindings, ['objects', 'rows', 'items']);
  const selectedVar = firstSlotValue(widget.outputs, ['selected', 'filter', 'value']);
  const chartType = widget.config?.chartType || 'bar';
  const xField = widget.config?.xField || '';
  const yField = widget.config?.yField || '';
  const aggOp = widget.config?.aggOp || (yField ? 'sum' : 'count');

  const metaLabel = `${chartType.toUpperCase()} · ${xField || '未配置 X'}${yField ? ` / ${aggOp}(${yField})` : ` / ${aggOp}`}`;
  const header = el(
    'div',
    { class: 'rw-widget-header' },
    el('h3', { class: 'rw-widget-title' }, widget.title),
    el('span', { class: 'rw-var-chip' }, metaLabel),
  );

  const canvas = el('canvas', {
    class: 'rw-chart-canvas',
    'data-testid': `rw-chart-canvas-${widget.id}`,
    'aria-label': `${widget.title} ${chartType} chart`,
    role: 'img',
  });
  const tooltip = el('div', { class: 'rw-chart-tooltip', hidden: true });
  const stage = el('div', { class: 'rw-chart-stage' }, canvas, tooltip);
  section.replaceChildren(header, stage);

  let hitTargets = [];
  let hoveredIdx = -1;
  let currentSeries = null;

  const isPointSelected = (pt) => {
    if (!selectedVar) return false;
    const selVal = store.get(selectedVar);
    if (selVal === null || selVal === undefined) return false;
    const targetVar = varByName.get(selectedVar);
    if (targetVar?.kind === 'objectRef') {
      const selKey = objectKey(selVal);
      return Boolean(selKey && pt.objects?.some((o) => objectKey(o) === selKey));
    }
    if (targetVar?.kind === 'filter' && typeof selVal === 'object' && xField) {
      return selVal[xField] !== undefined && String(selVal[xField]) === String(pt.x);
    }
    return String(selVal) === String(pt.x) || String(selVal) === String(pt.label);
  };

  const drawCanvas = () => {
    const rawObjects = objectsVar ? store.get(objectsVar) : [];
    const series = buildChartSeries(rawObjects, widget.config);
    currentSeries = series;
    hitTargets = [];

    const rect = stage.getBoundingClientRect();
    const width = Math.max(240, Math.floor(rect.width || 420));
    const height = Math.max(180, Math.floor(rect.height || 240));
    const dpr = typeof window !== 'undefined' ? Math.max(1, Math.min(3, window.devicePixelRatio || 1)) : 1;

    if (canvas.width !== Math.round(width * dpr) || canvas.height !== Math.round(height * dpr)) {
      canvas.width = Math.round(width * dpr);
      canvas.height = Math.round(height * dpr);
    }
    canvas.style.width = `${width}px`;
    canvas.style.height = `${height}px`;

    const ctx2d = canvas.getContext('2d');
    if (!ctx2d) return;

    ctx2d.save();
    ctx2d.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx2d.clearRect(0, 0, width, height);

    if (!series.points.length) {
      ctx2d.fillStyle = '#64748b';
      ctx2d.font = `13px ${CHART_FONT}`;
      ctx2d.textAlign = 'center';
      ctx2d.textBaseline = 'middle';
      ctx2d.fillText(
        xField ? '暂无图表数据' : '请在配置中指定 X 轴字段（xField）',
        width / 2,
        height / 2,
      );
      ctx2d.restore();
      return;
    }

    const pad = { top: 20, right: 20, bottom: 38, left: 52 };
    const plotW = Math.max(40, width - pad.left - pad.right);
    const plotH = Math.max(40, height - pad.top - pad.bottom);

    let yMin = series.minY;
    let yMax = series.maxY;
    if (series.chartType === 'bar') {
      yMin = Math.min(0, yMin);
      yMax = Math.max(0, yMax);
    }
    if (yMax === yMin) {
      yMax = yMin === 0 ? 1 : yMin * 1.2;
      if (yMin > 0 && series.chartType !== 'bar') yMin = yMin * 0.8;
    } else {
      const span = yMax - yMin;
      yMax += span * 0.08;
      if (yMin < 0 || series.chartType !== 'bar') yMin -= span * 0.05;
    }

    const yToPx = (val) => pad.top + plotH - ((val - yMin) / (yMax - yMin)) * plotH;

    // Horizontal gridlines & Y ticks
    const tickCount = 4;
    ctx2d.font = `11px ${CHART_MONO}`;
    ctx2d.textAlign = 'right';
    ctx2d.textBaseline = 'middle';
    for (let i = 0; i <= tickCount; i++) {
      const ratio = i / tickCount;
      const tickVal = yMin + (yMax - yMin) * ratio;
      const py = pad.top + plotH - ratio * plotH;
      ctx2d.strokeStyle = i === 0 ? '#cbd5e1' : '#eef2f6';
      ctx2d.lineWidth = 1;
      ctx2d.beginPath();
      ctx2d.moveTo(pad.left, Math.round(py) + 0.5);
      ctx2d.lineTo(pad.left + plotW, Math.round(py) + 0.5);
      ctx2d.stroke();

      ctx2d.fillStyle = '#64748b';
      ctx2d.fillText(formatCompactTick(tickVal), pad.left - 8, py);
    }

    // Left Y axis line
    ctx2d.strokeStyle = '#cbd5e1';
    ctx2d.lineWidth = 1;
    ctx2d.beginPath();
    ctx2d.moveTo(pad.left + 0.5, pad.top);
    ctx2d.lineTo(pad.left + 0.5, pad.top + plotH);
    ctx2d.stroke();

    const pts = series.points;

    if (series.chartType === 'bar') {
      const slotW = plotW / pts.length;
      const barW = Math.max(8, Math.min(54, slotW * 0.64));
      const baseY = yToPx(0);

      for (let i = 0; i < pts.length; i++) {
        const pt = pts[i];
        const cx = pad.left + slotW * i + slotW / 2;
        const bx = cx - barW / 2;
        const py = yToPx(pt.y);
        const topY = Math.min(py, baseY);
        const barH = Math.max(2, Math.abs(baseY - py));
        const selected = isPointSelected(pt);
        const hovered = i === hoveredIdx;

        ctx2d.fillStyle = selected
          ? '#1d4ed8'
          : hovered
            ? '#3b82f6'
            : CHART_PALETTE[i % CHART_PALETTE.length];
        roundedTopRect(ctx2d, bx, topY, barW, barH, 4);
        ctx2d.fill();

        if (selected || hovered) {
          ctx2d.strokeStyle = '#0f172a';
          ctx2d.lineWidth = selected ? 1.8 : 1;
          ctx2d.stroke();
        }

        // Value label above bar when spacious
        if (slotW >= 34) {
          ctx2d.fillStyle = '#334155';
          ctx2d.font = `600 11px ${CHART_MONO}`;
          ctx2d.textAlign = 'center';
          ctx2d.textBaseline = 'bottom';
          ctx2d.fillText(formatCompactTick(pt.y), cx, Math.max(pad.top + 10, topY - 4));
        }

        // X axis label
        ctx2d.fillStyle = selected ? '#1e40af' : '#475569';
        ctx2d.font = `${selected ? '600 ' : ''}11px ${CHART_FONT}`;
        ctx2d.textAlign = 'center';
        ctx2d.textBaseline = 'top';
        ctx2d.fillText(truncateCanvasLabel(ctx2d, pt.label, Math.max(28, slotW - 6)), cx, pad.top + plotH + 8);

        hitTargets.push({
          kind: 'rect',
          x: bx - 2,
          y: topY - 4,
          w: barW + 4,
          h: barH + 8,
          cx,
          cy: topY,
          index: i,
          point: pt,
        });
      }
    } else if (series.chartType === 'line') {
      const coords = pts.map((pt, i) => ({
        x: pts.length === 1 ? pad.left + plotW / 2 : pad.left + (plotW * i) / (pts.length - 1),
        y: yToPx(pt.y),
        pt,
        index: i,
      }));

      // Soft area fill under line
      if (coords.length > 1) {
        const grad = ctx2d.createLinearGradient(0, pad.top, 0, pad.top + plotH);
        grad.addColorStop(0, 'rgba(37, 99, 235, 0.16)');
        grad.addColorStop(1, 'rgba(37, 99, 235, 0.01)');
        ctx2d.beginPath();
        ctx2d.moveTo(coords[0].x, pad.top + plotH);
        for (const c of coords) ctx2d.lineTo(c.x, c.y);
        ctx2d.lineTo(coords[coords.length - 1].x, pad.top + plotH);
        ctx2d.closePath();
        ctx2d.fillStyle = grad;
        ctx2d.fill();

        // Polyline
        ctx2d.beginPath();
        ctx2d.moveTo(coords[0].x, coords[0].y);
        for (let i = 1; i < coords.length; i++) ctx2d.lineTo(coords[i].x, coords[i].y);
        ctx2d.strokeStyle = '#2563eb';
        ctx2d.lineWidth = 2.2;
        ctx2d.lineJoin = 'round';
        ctx2d.stroke();
      }

      const maxXLabels = Math.max(2, Math.floor(plotW / 68));
      const labelStep = Math.max(1, Math.ceil(coords.length / maxXLabels));

      for (const c of coords) {
        const selected = isPointSelected(c.pt);
        const hovered = c.index === hoveredIdx;
        const r = selected ? 6 : hovered ? 5.5 : 4;

        ctx2d.beginPath();
        ctx2d.arc(c.x, c.y, r, 0, Math.PI * 2);
        ctx2d.fillStyle = selected ? '#1e40af' : '#2563eb';
        ctx2d.fill();
        ctx2d.strokeStyle = '#ffffff';
        ctx2d.lineWidth = 1.8;
        ctx2d.stroke();

        if (c.index % labelStep === 0 || c.index === coords.length - 1) {
          ctx2d.fillStyle = '#475569';
          ctx2d.font = `11px ${CHART_FONT}`;
          ctx2d.textAlign = 'center';
          ctx2d.textBaseline = 'top';
          ctx2d.fillText(truncateCanvasLabel(ctx2d, c.pt.label, 68), c.x, pad.top + plotH + 8);
        }

        hitTargets.push({
          kind: 'circle',
          cx: c.x,
          cy: c.y,
          r: 12,
          index: c.index,
          point: c.pt,
        });
      }
    } else {
      // Scatter chart
      let xMin = series.minX;
      let xMax = series.maxX;
      if (xMax === xMin) {
        xMin -= 1;
        xMax += 1;
      } else {
        const xSpan = xMax - xMin;
        xMin -= xSpan * 0.06;
        xMax += xSpan * 0.06;
      }
      const xToPx = (val) => pad.left + ((val - xMin) / (xMax - xMin)) * plotW;

      // X ticks
      ctx2d.font = `11px ${CHART_MONO}`;
      ctx2d.fillStyle = '#64748b';
      ctx2d.textAlign = 'center';
      ctx2d.textBaseline = 'top';
      for (let i = 0; i <= 4; i++) {
        const xv = xMin + ((xMax - xMin) * i) / 4;
        const px = xToPx(xv);
        ctx2d.strokeStyle = '#f1f5f9';
        ctx2d.lineWidth = 1;
        ctx2d.beginPath();
        ctx2d.moveTo(Math.round(px) + 0.5, pad.top);
        ctx2d.lineTo(Math.round(px) + 0.5, pad.top + plotH);
        ctx2d.stroke();
        ctx2d.fillText(formatCompactTick(xv), px, pad.top + plotH + 8);
      }

      for (let i = 0; i < pts.length; i++) {
        const pt = pts[i];
        const px = xToPx(pt.x);
        const py = yToPx(pt.y);
        const selected = isPointSelected(pt);
        const hovered = i === hoveredIdx;
        const r = selected ? 7 : hovered ? 6.5 : 5;

        ctx2d.beginPath();
        ctx2d.arc(px, py, r, 0, Math.PI * 2);
        ctx2d.fillStyle = selected ? 'rgba(30, 64, 175, 0.92)' : 'rgba(37, 99, 235, 0.72)';
        ctx2d.fill();
        ctx2d.strokeStyle = selected ? '#0f172a' : '#1d4ed8';
        ctx2d.lineWidth = selected ? 2 : 1.2;
        ctx2d.stroke();

        hitTargets.push({
          kind: 'circle',
          cx: px,
          cy: py,
          r: 11,
          index: i,
          point: pt,
        });
      }
    }

    ctx2d.restore();
  };

  const hitTest = (localX, localY) => {
    for (let i = hitTargets.length - 1; i >= 0; i--) {
      const target = hitTargets[i];
      if (target.kind === 'rect') {
        if (localX >= target.x && localX <= target.x + target.w && localY >= target.y && localY <= target.y + target.h) {
          return target;
        }
      } else {
        const dx = localX - target.cx;
        const dy = localY - target.cy;
        if (dx * dx + dy * dy <= target.r * target.r) {
          return target;
        }
      }
    }
    return null;
  };

  canvas.addEventListener('mousemove', (ev) => {
    const rect = canvas.getBoundingClientRect();
    const lx = ev.clientX - rect.left;
    const ly = ev.clientY - rect.top;
    const hit = hitTest(lx, ly);
    const nextIdx = hit ? hit.index : -1;
    canvas.style.cursor = hit && selectedVar ? 'pointer' : 'default';
    if (nextIdx !== hoveredIdx) {
      hoveredIdx = nextIdx;
      drawCanvas();
    }
    if (hit) {
      const pt = hit.point;
      tooltip.hidden = false;
      tooltip.textContent = `${pt.label}: ${formatMetricValue(pt.y, widget.config)}${pt.count > 1 ? ` (${pt.count} 条)` : ''}`;
      tooltip.style.left = `${Math.min(rect.width - 140, Math.max(8, hit.cx + 8))}px`;
      tooltip.style.top = `${Math.max(8, hit.cy - 28)}px`;
    } else {
      tooltip.hidden = true;
    }
  });

  canvas.addEventListener('mouseleave', () => {
    tooltip.hidden = true;
    if (hoveredIdx !== -1) {
      hoveredIdx = -1;
      drawCanvas();
    }
  });

  canvas.addEventListener('click', (ev) => {
    if (!selectedVar || !currentSeries) return;
    const rect = canvas.getBoundingClientRect();
    const hit = hitTest(ev.clientX - rect.left, ev.clientY - rect.top);
    if (!hit) return;
    const pt = hit.point;
    const targetVar = varByName.get(selectedVar);
    if (targetVar?.kind === 'objectRef') {
      const picked = pt.object ?? pt.objects?.[0] ?? null;
      void store.set(selectedVar, picked);
      if (picked) ctx.onSelectObject?.(picked);
    } else if (targetVar?.kind === 'filter' && xField) {
      const cur = store.get(selectedVar);
      const next = cur && typeof cur === 'object' ? { ...cur } : {};
      if (next[xField] !== undefined && String(next[xField]) === String(pt.x)) {
        delete next[xField];
      } else {
        next[xField] = pt.x;
      }
      void store.set(selectedVar, next);
    } else {
      const cur = store.get(selectedVar);
      const nextVal = cur !== null && cur !== undefined && String(cur) === String(pt.x) ? null : (pt.x ?? pt.label);
      void store.set(selectedVar, nextVal);
    }
  });

  drawCanvas();
  if (objectsVar) cleanups.push(store.subscribe(objectsVar, drawCanvas));
  if (selectedVar) cleanups.push(store.subscribe(selectedVar, drawCanvas));

  if (typeof ResizeObserver === 'function') {
    const ro = new ResizeObserver(() => drawCanvas());
    ro.observe(stage);
    cleanups.push(() => ro.disconnect());
  }
}

function renderObjectViewWidget(section, widget, store, _varByName, ctx, cleanups) {
  const el = ctx.element ?? defaultElement;
  const objectVar = firstSlotValue(widget.bindings, ['object', 'selected', 'ref']);

  const header = el(
    'div',
    { class: 'rw-widget-header' },
    el('h3', { class: 'rw-widget-title' }, widget.title),
    objectVar ? el('span', { class: 'rw-var-chip' }, objectVar) : null,
  );
  const body = el('div', { class: 'rw-object-view-body' });
  section.replaceChildren(header, body);

  let loadGen = 0;

  const renderObject = (obj) => {
    if (!obj || typeof obj !== 'object') {
      body.replaceChildren(el('div', { class: 'rw-empty' }, '点击列表或图表中的记录以检视对象属性。'));
      return;
    }

    // If only an { type, id } ref is stored without properties and ctx.readObject is provided, fetch full object
    if (!obj.properties && typeof obj.type === 'string' && typeof obj.id === 'string' && typeof ctx.readObject === 'function') {
      const gen = ++loadGen;
      body.replaceChildren(el('div', { class: 'rw-empty' }, `正在加载 ${obj.type} · ${obj.id}…`));
      void ctx.readObject({ type: obj.type, id: obj.id }).then((loaded) => {
        if (gen !== loadGen || !body.isConnected) return;
        renderObject(loaded);
      }).catch((err) => {
        if (gen !== loadGen || !body.isConnected) return;
        body.replaceChildren(el('div', { class: 'rw-empty is-error' }, `加载对象失败：${err?.message || '未知错误'}`));
      });
      return;
    }

    const props = obj.properties && typeof obj.properties === 'object' ? obj.properties : obj;
    const cols = Array.isArray(widget.columns) && widget.columns.length
      ? widget.columns
      : Object.keys(props).filter((k) => k !== 'ref' && k !== 'revision' && k !== 'properties');
    const titleInfo = extractObjectTitle(obj);
    const refType = obj.ref?.type ?? obj.type ?? widget.objectType ?? '';
    const refId = obj.ref?.id ?? obj.id ?? '';

    const dl = el(
      'dl',
      { class: 'inspector-props rw-inspector-props' },
      cols.map((col) =>
        el(
          'div',
          { class: 'inspector-prop' },
          el('dt', {}, col),
          el('dd', {}, formatCellValue(el, safeReadProp(obj, col), { key: col })),
        ),
      ),
    );

    body.replaceChildren(
      el(
        'div',
        { class: 'rw-object-card' },
        el(
          'div',
          { class: 'rw-object-head' },
          el('strong', {}, titleInfo?.text || refId || '对象详情'),
          refType || refId ? el('span', { class: 'subtle' }, `${refType}${refType && refId ? ' · ' : ''}${refId}`) : null,
          obj.revision != null ? el('span', { class: 'badge' }, `修订 ${obj.revision}`) : null,
        ),
        cols.length ? dl : el('div', { class: 'rw-empty' }, '该对象没有可显示的属性。'),
      ),
    );
  };

  renderObject(objectVar ? store.get(objectVar) : null);
  if (objectVar) {
    cleanups.push(store.subscribe(objectVar, (val) => {
      loadGen++;
      renderObject(val);
    }));
  }
}

function renderActionButtonWidget(section, widget, store, varByName, ctx, cleanups) {
  const el = ctx.element ?? defaultElement;
  const label = widget.config?.label || widget.title || widget.action || '执行操作';
  const statusEl = el('div', { class: 'rw-action-status', role: 'status' });
  const paramPreview = el('div', { class: 'rw-action-params subtle' });

  const referencedVars = new Set();
  for (const vName of Object.values(widget.bindings ?? {})) {
    if (varByName.has(vName)) referencedVars.add(vName);
  }
  for (const spec of Object.values(widget.config?.actionParamBindings ?? {})) {
    if (typeof spec === 'string') {
      const root = spec.includes('.') ? spec.slice(0, spec.indexOf('.')) : spec;
      if (varByName.has(root)) referencedVars.add(root);
    } else if (spec && typeof spec === 'object' && typeof spec.var === 'string' && varByName.has(spec.var)) {
      referencedVars.add(spec.var);
    }
  }

  let running = false;

  const actionBtn = el(
    'button',
    {
      type: 'button',
      class: 'primary rw-action-btn',
      'data-testid': `rw-action-btn-${widget.id}`,
      onclick: async () => {
        if (running) return;
        if (ctx.readOnly) {
          ctx.notice?.('只读预览模式下不执行写操作。');
          return;
        }
        running = true;
        updateButtonState();
        statusEl.textContent = `正在执行 ${widget.action}…`;
        statusEl.classList.remove('is-error', 'is-success');
        try {
          await store.executeAction(widget);
          statusEl.textContent = `已执行 · ${widget.action}`;
          statusEl.classList.add('is-success');
        } catch (err) {
          const msg = err instanceof Error ? err.message : String(err);
          statusEl.textContent = `执行失败：${msg}`;
          statusEl.classList.add('is-error');
          ctx.notice?.(msg, true);
        } finally {
          running = false;
          updateButtonState();
        }
      },
    },
    label,
  );

  const updateButtonState = () => {
    const resolved = resolveActionParamBindings(widget, store.get, varByName);
    const missingRef = Object.entries(widget.config?.actionParamBindings ?? {}).some(([param, spec]) => {
      if (typeof spec === 'string' && varByName.get(spec)?.kind === 'objectRef') {
        return resolved[param] === null || resolved[param] === undefined;
      }
      return false;
    });
    actionBtn.disabled = running || Boolean(ctx.readOnly) || !widget.action || missingRef;
    actionBtn.textContent = running ? '执行中…' : label;

    const entries = Object.entries(resolved);
    if (missingRef) {
      paramPreview.textContent = '请先选中目标对象以启用此操作。';
    } else if (entries.length > 0) {
      const summary = entries
        .slice(0, 3)
        .map(([k, v]) => `${k}=${v && typeof v === 'object' && v.id ? v.id : String(v ?? '—')}`)
        .join(' · ');
      paramPreview.textContent = `${widget.action || '未配置 Action'}（${summary}）`;
    } else {
      paramPreview.textContent = widget.action ? `操作：${widget.action}` : '未配置 Ontology Action';
    }
  };

  section.replaceChildren(
    el(
      'div',
      { class: 'rw-action-card' },
      el('div', { class: 'rw-widget-header' }, el('h3', { class: 'rw-widget-title' }, widget.title)),
      paramPreview,
      el('div', { class: 'rw-action-controls' }, actionBtn),
      statusEl,
    ),
  );

  updateButtonState();
  for (const vName of referencedVars) {
    cleanups.push(store.subscribe(vName, updateButtonState));
  }
}

/**
 * Renders a full reactive WorkshopApp with all 6 widget kinds into container using
 * safe DOM construction and HiDPI Canvas charts.
 */
export function renderReactiveWorkshopApp(container, app, store, ctx = {}) {
  const el = ctx.element ?? defaultElement;
  const normalizedApp = store.getApp ? store.getApp() : app;
  const varByName = new Map((normalizedApp.variables ?? []).map((v) => [v.name, v]));
  const gridCols = normalizedApp.layout?.columns ?? 12;
  const gridGap = normalizedApp.layout?.gap ?? 16;

  const cleanups = [];
  let destroyed = false;

  const grid = el('div', {
    class: 'rw-grid',
    'data-testid': 'reactive-workshop-grid',
  });
  grid.style.gridTemplateColumns = `repeat(${gridCols}, minmax(0, 1fr))`;
  grid.style.gap = `${gridGap}px`;

  for (const widget of normalizedApp.widgets ?? []) {
    const section = el('section', {
      class: `rw-widget rw-widget-${widget.kind}`,
      'data-widget-id': widget.id,
      'data-widget-kind': widget.kind,
      'aria-label': widget.title,
    });
    applyWidgetGridLayout(section, widget, gridCols);

    switch (widget.kind) {
      case 'filter-bar':
        renderFilterBarWidget(section, widget, store, varByName, ctx, cleanups);
        break;
      case 'metric-card':
        renderMetricCardWidget(section, widget, store, varByName, ctx, cleanups);
        break;
      case 'table':
        renderTableWidget(section, widget, store, varByName, ctx, cleanups);
        break;
      case 'chart':
        renderChartWidget(section, widget, store, varByName, ctx, cleanups);
        break;
      case 'object-view':
        renderObjectViewWidget(section, widget, store, varByName, ctx, cleanups);
        break;
      case 'action-button':
        renderActionButtonWidget(section, widget, store, varByName, ctx, cleanups);
        break;
      default:
        section.replaceChildren(el('div', { class: 'rw-empty' }, `未知组件类型：${String(widget.kind)}`));
    }

    grid.append(section);
  }

  container.replaceChildren(grid);

  const destroy = () => {
    if (destroyed) return;
    destroyed = true;
    for (const fn of cleanups.splice(0)) {
      try {
        fn();
      } catch {
        // Ignore cleanup errors
      }
    }
  };

  if (typeof MutationObserver === 'function' && typeof document !== 'undefined' && document.body) {
    const observer = new MutationObserver(() => {
      if (!grid.isConnected) {
        observer.disconnect();
        destroy();
      }
    });
    observer.observe(document.body, { subtree: true, childList: true });
    cleanups.push(() => observer.disconnect());
  }

  if (ctx.autoRefresh !== false) {
    void store.refresh();
  }

  return {
    destroy,
    refresh: (varNames) => store.refresh(varNames),
    store,
  };
}
