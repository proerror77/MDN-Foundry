// Zero-SVG 60fps HiDPI HTML5 Canvas 2D interactive network graph engine.
// Designed for MDN Foundry Ontology Workbench (Operate Light aesthetic).
// Zero external dependencies, zero SVG, safe DOM node APIs only.

const PALETTE = [
  '#0f6258', // Foundry teal
  '#1d5fa7', // Cobalt
  '#4f46e5', // Indigo
  '#0e7490', // Cyan
  '#b45309', // Amber
  '#15803d', // Emerald
  '#be123c', // Rose
  '#475569', // Slate
];

const FONT_SANS = "-apple-system, BlinkMacSystemFont, 'Inter', 'PingFang SC', 'Hiragino Sans GB', 'Microsoft YaHei', sans-serif";
const FONT_MONO = "ui-monospace, 'SFMono-Regular', Menlo, Monaco, Consolas, monospace";

const MIN_ZOOM = 0.22;
const MAX_ZOOM = 2.8;
const CARD_MIN_W = 152;
const CARD_MAX_W = 282;
const CARD_MAX_W_METRIC = 304;
const CARD_H_FULL = 56;
const CARD_H_METRIC = 76;
const CARD_H_RICH = 72;
const CARD_H_COMPACT = 42;
const CARD_RADIUS = 8;

const TONE_STYLES = {
  neutral: { bg: '#f1f5f9', border: '#dde4ec', text: '#475569' },
  accent: { bg: '#e6f3f0', border: '#9fd0c8', text: '#0f6258' },
  info: { bg: '#e8f2fc', border: '#bad4f0', text: '#164b80' },
  success: { bg: '#e7f6ee', border: '#b3dfca', text: '#145c38' },
  warning: { bg: '#fef5e3', border: '#f0cf93', text: '#854a08' },
  danger: { bg: '#fdecec', border: '#f0baba', text: '#992424' },
};

function hashString(text) {
  let h = 2166136261;
  const s = String(text ?? '');
  for (let i = 0; i < s.length; i++) {
    h ^= s.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}

export function categoryColor(key) {
  return PALETTE[hashString(key || 'default') % PALETTE.length];
}

function clamp(v, min, max) {
  return v < min ? min : v > max ? max : v;
}

function lerp(a, b, t) {
  return a + (b - a) * t;
}

function roundedRectPath(ctx, x, y, w, h, r) {
  const rad = Math.min(r, w / 2, h / 2);
  ctx.beginPath();
  ctx.moveTo(x + rad, y);
  ctx.lineTo(x + w - rad, y);
  ctx.quadraticCurveTo(x + w, y, x + w, y + rad);
  ctx.lineTo(x + w, y + h - rad);
  ctx.quadraticCurveTo(x + w, y + h, x + w - rad, y + h);
  ctx.lineTo(x + rad, y + h);
  ctx.quadraticCurveTo(x, y + h, x, y + h - rad);
  ctx.lineTo(x, y + rad);
  ctx.quadraticCurveTo(x, y, x + rad, y);
  ctx.closePath();
}

function truncateText(ctx, text, maxWidth) {
  const s = String(text ?? '');
  if (!s || maxWidth <= 8) return '';
  if (ctx.measureText(s).width <= maxWidth) return s;
  const ellipsis = '…';
  const ellW = ctx.measureText(ellipsis).width;
  if (ellW >= maxWidth) return ellipsis;
  let lo = 0;
  let hi = s.length;
  while (lo < hi) {
    const mid = (lo + hi + 1) >> 1;
    if (ctx.measureText(s.slice(0, mid)).width + ellW <= maxWidth) lo = mid;
    else hi = mid - 1;
  }
  return s.slice(0, lo) + ellipsis;
}

// Compute intersection point of a ray starting at box center (cx, cy) toward (tx, ty)
// with the box boundary (halfW, halfH) expanded by pad.
function intersectBox(cx, cy, halfW, halfH, tx, ty, pad = 3) {
  const dx = tx - cx;
  const dy = ty - cy;
  if (Math.abs(dx) < 1e-4 && Math.abs(dy) < 1e-4) return { x: cx, y: cy };
  const hw = halfW + pad;
  const hh = halfH + pad;
  const sx = Math.abs(dx) > 1e-4 ? hw / Math.abs(dx) : Infinity;
  const sy = Math.abs(dy) > 1e-4 ? hh / Math.abs(dy) : Infinity;
  const t = Math.min(sx, sy);
  return { x: cx + dx * t, y: cy + dy * t };
}

function quadPoint(p0, c, p2, t) {
  const mt = 1 - t;
  return {
    x: mt * mt * p0.x + 2 * mt * t * c.x + t * t * p2.x,
    y: mt * mt * p0.y + 2 * mt * t * c.y + t * t * p2.y,
  };
}

function quadTangent(p0, c, p2, t) {
  const mt = 1 - t;
  return {
    x: 2 * mt * (c.x - p0.x) + 2 * t * (p2.x - c.x),
    y: 2 * mt * (c.y - p0.y) + 2 * t * (p2.y - c.y),
  };
}

function segmentIntersectsRect(ax, ay, bx, by, rx, ry, rw, rh) {
  const minX = rx - rw / 2;
  const maxX = rx + rw / 2;
  const minY = ry - rh / 2;
  const maxY = ry + rh / 2;
  let t0 = 0;
  let t1 = 1;
  const dx = bx - ax;
  const dy = by - ay;
  const checks = [
    [-dx, ax - minX],
    [dx, maxX - ax],
    [-dy, ay - minY],
    [dy, maxY - ay],
  ];
  for (const [p, q] of checks) {
    if (Math.abs(p) < 1e-6) {
      if (q < 0) return false;
    } else {
      const r = q / p;
      if (p < 0) {
        if (r > t1) return false;
        if (r > t0) t0 = r;
      } else {
        if (r < t0) return false;
        if (r < t1) t1 = r;
      }
    }
  }
  return t0 <= t1;
}

function distToSegmentSq(px, py, ax, ay, bx, by) {
  const dx = bx - ax;
  const dy = by - ay;
  const lenSq = dx * dx + dy * dy;
  if (lenSq < 1e-6) return (px - ax) ** 2 + (py - ay) ** 2;
  const t = clamp(((px - ax) * dx + (py - ay) * dy) / lenSq, 0, 1);
  const projX = ax + t * dx;
  const projY = ay + t * dy;
  return (px - projX) ** 2 + (py - projY) ** 2;
}

/**
 * O(1) world-space Spatial Hash Grid for instant hover/click hit-testing
 * and local neighbor queries on 1,000+ node graphs.
 */
export function createSpatialHashGrid(cellSize = 240) {
  const invCell = 1 / Math.max(16, cellSize);
  const cells = new Map();

  function cellKey(cx, cy) {
    // Pack signed integer grid coords into safe integer key (avoids string allocation per lookup).
    return (cx + 131072) * 262144 + (cy + 131072);
  }

  return {
    cellSize,
    clear() {
      cells.clear();
    },
    insert(item, minX, minY, maxX, maxY) {
      const cMinX = Math.floor(minX * invCell);
      const cMaxX = Math.floor(maxX * invCell);
      const cMinY = Math.floor(minY * invCell);
      const cMaxY = Math.floor(maxY * invCell);
      // Cap extreme spanning boxes so a degenerate huge edge doesn't blow up grid memory.
      const spanX = cMaxX - cMinX;
      const spanY = cMaxY - cMinY;
      if (spanX > 64 || spanY > 64) {
        const midX = Math.floor(((minX + maxX) * 0.5) * invCell);
        const midY = Math.floor(((minY + maxY) * 0.5) * invCell);
        const key = cellKey(midX, midY);
        let bucket = cells.get(key);
        if (!bucket) {
          bucket = [];
          cells.set(key, bucket);
        }
        bucket.push(item);
        return;
      }
      for (let cx = cMinX; cx <= cMaxX; cx++) {
        for (let cy = cMinY; cy <= cMaxY; cy++) {
          const key = cellKey(cx, cy);
          let bucket = cells.get(key);
          if (!bucket) {
            bucket = [];
            cells.set(key, bucket);
          }
          bucket.push(item);
        }
      }
    },
    queryPoint(wx, wy) {
      const cx = Math.floor(wx * invCell);
      const cy = Math.floor(wy * invCell);
      return cells.get(cellKey(cx, cy)) ?? null;
    },
    queryNeighborhood(wx, wy, radiusCells = 1) {
      const cx = Math.floor(wx * invCell);
      const cy = Math.floor(wy * invCell);
      const out = [];
      const seen = new Set();
      for (let dx = -radiusCells; dx <= radiusCells; dx++) {
        for (let dy = -radiusCells; dy <= radiusCells; dy++) {
          const bucket = cells.get(cellKey(cx + dx, cy + dy));
          if (!bucket) continue;
          for (let i = 0; i < bucket.length; i++) {
            const item = bucket[i];
            if (!seen.has(item)) {
              seen.add(item);
              out.push(item);
            }
          }
        }
      }
      return out;
    },
    cellCount() {
      return cells.size;
    },
  };
}

function dom(tag, attrs = {}, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs)) {
    if (k === 'class') el.className = v;
    else if (k.startsWith('on') && typeof v === 'function') el.addEventListener(k.slice(2), v);
    else if (v !== undefined && v !== false && v !== null) el.setAttribute(k, v === true ? '' : String(v));
  }
  for (const child of children.flat(Infinity)) {
    if (child !== undefined && child !== null && child !== false) {
      el.append(child instanceof Node ? child : document.createTextNode(String(child)));
    }
  }
  return el;
}

export function createGraphCanvas(container, options = {}) {
  const state = {
    nodes: [],
    nodeById: new Map(),
    edges: [],
    edgeById: new Map(),
    edgeGeoms: [],
    adjacency: new Map(),
    layout: options.layout || 'force',
    selectedNodeId: options.selectedNodeId ?? null,
    selectedEdgeId: options.selectedEdgeId ?? null,
    hoveredNodeId: null,
    hoveredEdgeId: null,
    searchMatches: null, // Set<string> | null
    showEdgeLabels: options.showEdgeLabels || 'auto',
    emptyText: options.emptyText || '暂无可展示的关系图谱数据。',
    // Camera in world coordinates: screenX = (worldX - cam.x) * cam.zoom + width / 2
    cam: { x: 0, y: 0, zoom: 1 },
    camTarget: null, // { x, y, zoom } for smooth fly-to
    // Physics & animation
    alpha: 0,
    layoutTargets: null, // Map<id, { x, y }> for smooth transitions into radial/hierarchical
    draggingNode: null,
    dragMoved: false,
    dragStartScreen: null,
    dragNodeOffset: null,
    panning: false,
    panStartScreen: null,
    panStartCam: null,
    lastClick: { id: null, time: 0 },
    hasUserMovedCamera: false,
    width: 600,
    height: 500,
    dpr: Math.min(window.devicePixelRatio || 1, 2.5),
    rafId: 0,
    destroyed: false,
    reducedMotion: window.matchMedia?.('(prefers-reduced-motion: reduce)').matches ?? false,
    geomsDirty: true,
    spatialDirty: true,
    lastFrameStats: {
      frameMs: 0,
      totalNodes: 0,
      drawnNodes: 0,
      culledNodes: 0,
      totalEdges: 0,
      drawnEdges: 0,
      culledEdges: 0,
      lodSimplified: false,
      spatialCells: 0,
    },
  };

  const nodeGrid = createSpatialHashGrid(240);
  const edgeGrid = createSpatialHashGrid(260);

  // Build pure HTML wrapper (ZERO SVG anywhere inside viewport!)
  const viewport = dom('div', { class: 'graph-viewport', 'data-graph-engine': 'canvas2d' });
  const canvas = dom('canvas', {
    class: 'graph-canvas',
    tabindex: '0',
    role: 'img',
    'aria-label': options.ariaLabel || '交互式本体关系网络图谱',
  });
  const srSummary = dom('div', { class: 'sr-only', 'aria-live': 'polite' });
  const emptyOverlay = dom('div', { class: 'graph-empty-overlay', hidden: true }, state.emptyText);
  const tooltip = dom('div', { class: 'graph-tooltip', hidden: true });

  const zoomReadout = dom('span', { class: 'graph-zoom-readout', 'aria-label': '当前缩放比例' }, '100%');
  const controls = dom(
    'div',
    { class: 'graph-controls', role: 'toolbar', 'aria-label': '图谱视图控制' },
    dom('button', { type: 'button', class: 'graph-ctrl-btn', title: '放大', 'aria-label': '放大', onclick: () => api.zoomBy(1.25) }, '+'),
    zoomReadout,
    dom('button', { type: 'button', class: 'graph-ctrl-btn', title: '缩小', 'aria-label': '缩小', onclick: () => api.zoomBy(0.8) }, '−'),
    dom('span', { class: 'graph-ctrl-sep', 'aria-hidden': 'true' }),
    dom('button', { type: 'button', class: 'graph-ctrl-btn text', title: '适应画布', onclick: () => api.fitToView(true) }, '适应画布'),
    dom('button', { type: 'button', class: 'graph-ctrl-btn text', title: '重新排布', onclick: () => api.relayout() }, '重新排布'),
  );

  viewport.append(canvas, srSummary, emptyOverlay, tooltip, controls);
  container.replaceChildren(viewport);

  const ctx = canvas.getContext('2d');

  // --- Coordinate transforms ---
  function screenToWorld(sx, sy) {
    return {
      x: (sx - state.width / 2) / state.cam.zoom + state.cam.x,
      y: (sy - state.height / 2) / state.cam.zoom + state.cam.y,
    };
  }

  function worldToScreen(wx, wy) {
    return {
      x: (wx - state.cam.x) * state.cam.zoom + state.width / 2,
      y: (wy - state.cam.y) * state.cam.zoom + state.height / 2,
    };
  }

  function updateZoomReadout() {
    zoomReadout.textContent = Math.round(state.cam.zoom * 100) + '%';
  }

  // --- Sizing & HiDPI ---
  function resize() {
    if (state.destroyed) return;
    const rect = viewport.getBoundingClientRect();
    const w = Math.max(240, Math.round(rect.width || container.clientWidth || 640));
    const h = Math.max(280, Math.round(rect.height || container.clientHeight || 520));
    const dpr = Math.min(window.devicePixelRatio || 1, 2.5);
    const sizeChanged = w !== state.width || h !== state.height;
    if (!sizeChanged && dpr === state.dpr && canvas.width === Math.round(w * dpr)) {
      return;
    }
    state.width = w;
    state.height = h;
    state.dpr = dpr;
    canvas.width = Math.round(w * dpr);
    canvas.height = Math.round(h * dpr);
    canvas.style.width = w + 'px';
    canvas.style.height = h + 'px';
    if (sizeChanged && state.nodes.length > 0 && !state.hasUserMovedCamera) {
      fitToView(false);
    } else {
      scheduleFrame();
    }
  }

  const resizeObserver = typeof ResizeObserver !== 'undefined' ? new ResizeObserver(resize) : null;
  if (resizeObserver) resizeObserver.observe(viewport);

  // --- Node geometry measurement ---
  function measureNode(node) {
    ctx.save();
    ctx.font = `600 13px ${FONT_SANS}`;
    const labelW = ctx.measureText(node.label || node.id).width;
    let subW = 0;
    if (node.sublabel) {
      ctx.font = `500 10.5px ${FONT_MONO}`;
      subW = ctx.measureText(node.sublabel).width;
    }
    let footerW = 0;
    if (node.footer) {
      ctx.font = `600 10.5px ${FONT_SANS}`;
      footerW = ctx.measureText(node.footer).width;
    }
    let badgeW = 0;
    if (node.badge) {
      ctx.font = `600 10px ${FONT_SANS}`;
      badgeW = ctx.measureText(node.badge).width + 14;
    }
    let metricW = 0;
    if (node.metric) {
      ctx.font = `600 10.5px ${FONT_SANS}`;
      metricW = ctx.measureText(node.metric).width + 18;
    }
    ctx.restore();
    if (node.compact) {
      const minW = node.minWidth ?? 78;
      const maxW = node.maxWidth ?? 140;
      node.w = clamp(Math.ceil(labelW + (badgeW ? badgeW + 8 : 0) + 24), minW, maxW);
      node.h = node.sublabel ? 44 : 36;
      node.badgeW = badgeW;
      return;
    }
    const maxW = node.maxWidth ?? (node.metric ? CARD_MAX_W_METRIC : CARD_MAX_W);
    const minW = node.minWidth ?? CARD_MIN_W;
    const contentW = Math.max(labelW + (badgeW ? badgeW + 10 : 0), subW, metricW, footerW) + 28;
    node.w = clamp(Math.ceil(contentW), minW, maxW);
    node.h = node.metric ? CARD_H_METRIC : node.footer ? CARD_H_RICH : node.sublabel ? CARD_H_FULL : CARD_H_COMPACT;
    node.badgeW = badgeW;
  }

  // --- Adjacency & parallel edge grouping ---
  function rebuildTopology() {
    state.adjacency.clear();
    for (const n of state.nodes) {
      state.adjacency.set(n.id, new Set());
      n.degree = 0;
    }
    const pairBuckets = new Map();
    const selfBuckets = new Map();
    for (const e of state.edges) {
      const src = state.nodeById.get(e.source);
      const tgt = state.nodeById.get(e.target);
      if (!src || !tgt) {
        e._valid = false;
        continue;
      }
      e._valid = true;
      src.degree++;
      if (e.source !== e.target) tgt.degree++;
      state.adjacency.get(e.source)?.add(e.target);
      state.adjacency.get(e.target)?.add(e.source);

      if (e.source === e.target) {
        const list = selfBuckets.get(e.source) ?? [];
        list.push(e);
        selfBuckets.set(e.source, list);
      } else {
        const a = e.source < e.target ? e.source : e.target;
        const b = e.source < e.target ? e.target : e.source;
        const key = a + '\0' + b;
        const list = pairBuckets.get(key) ?? [];
        list.push(e);
        pairBuckets.set(key, list);
      }
    }
    for (const list of pairBuckets.values()) {
      const count = list.length;
      list.forEach((e, idx) => {
        e._pairIndex = idx;
        e._pairCount = count;
        e._canonical = e.source < e.target ? 1 : -1;
      });
    }
    for (const list of selfBuckets.values()) {
      list.forEach((e, idx) => {
        e._loopIndex = idx;
        e._loopCount = list.length;
      });
    }
  }

  // --- Initial placement & layout algorithms ---
  function seedForcePositions(preserveExisting) {
    const count = state.nodes.length;
    if (!count) return;
    // Sort deterministically by root first, then highest degree, then id
    const ordered = [...state.nodes].sort((a, b) => {
      if (a.isRoot !== b.isRoot) return a.isRoot ? -1 : 1;
      if (b.degree !== a.degree) return b.degree - a.degree;
      return String(a.id).localeCompare(String(b.id));
    });
    const goldenAngle = Math.PI * (3 - Math.sqrt(5));
    const spread = Math.max(150, Math.sqrt(count) * (count > 120 ? 185 : 110));
    ordered.forEach((n, idx) => {
      if (preserveExisting && Number.isFinite(n.x) && Number.isFinite(n.y)) return;
      if (idx === 0) {
        n.x = 0;
        n.y = 0;
      } else {
        const r = Math.sqrt(idx / count) * spread + 90;
        const theta = idx * goldenAngle + (hashString(n.id) % 360) * 0.0005;
        n.x = Math.cos(theta) * r;
        n.y = Math.sin(theta) * r * 0.78;
      }
      n.vx = 0;
      n.vy = 0;
    });
  }

  function computeRadialTargets() {
    const targets = new Map();
    const count = state.nodes.length;
    if (!count) return targets;
    const root = state.nodes.find((n) => n.isRoot) ||
      [...state.nodes].sort((a, b) => b.degree - a.degree || a.id.localeCompare(b.id))[0];

    // BFS rings from root (disconnected nodes go to outer ring)
    const dist = new Map([[root.id, 0]]);
    const queue = [root.id];
    while (queue.length) {
      const cur = queue.shift();
      const d = dist.get(cur);
      const neighbors = [...(state.adjacency.get(cur) ?? [])].sort();
      for (const nb of neighbors) {
        if (!dist.has(nb)) {
          dist.set(nb, d + 1);
          queue.push(nb);
        }
      }
    }
    const maxConn = Math.max(0, ...dist.values());
    const rings = new Map();
    for (const n of state.nodes) {
      const layer = dist.has(n.id) ? dist.get(n.id) : maxConn + 1;
      const arr = rings.get(layer) ?? [];
      arr.push(n);
      rings.set(layer, arr);
    }

    const sortedLayers = [...rings.keys()].sort((a, b) => a - b);
    let prevRadius = 0;
    for (const layer of sortedLayers) {
      const ringNodes = rings.get(layer).sort((a, b) => {
        const cA = a.category || '';
        const cB = b.category || '';
        return cA.localeCompare(cB) || b.degree - a.degree || a.id.localeCompare(b.id);
      });
      if (layer === 0 && ringNodes.length === 1) {
        targets.set(ringNodes[0].id, { x: 0, y: 0 });
        prevRadius = 0;
        continue;
      }
      const neededCircumference = ringNodes.reduce((sum, n) => sum + Math.max(n.w, 180) + 46, 0);
      const radius = Math.max(prevRadius + 210, neededCircumference / (Math.PI * 2));
      prevRadius = radius;
      const step = (Math.PI * 2) / ringNodes.length;
      const offset = -Math.PI / 2 + (layer % 2 === 0 ? 0 : step * 0.5);
      ringNodes.forEach((n, i) => {
        const angle = offset + i * step;
        targets.set(n.id, {
          x: Math.cos(angle) * radius,
          y: Math.sin(angle) * radius * 0.85,
        });
      });
    }
    return targets;
  }

  function computeHierarchicalTargets() {
    const targets = new Map();
    const count = state.nodes.length;
    if (!count) return targets;

    if (options.hierarchicalDirection === 'lr') {
      const layers = new Map();
      const hasExplicitRanks = state.nodes.some((n) => Number.isFinite(n.rank));
      if (hasExplicitRanks) {
        for (const n of state.nodes) {
          const lvl = Number.isFinite(n.rank) ? n.rank : 0;
          const arr = layers.get(lvl) ?? [];
          arr.push(n);
          layers.set(lvl, arr);
        }
      } else {
        const out = new Map(state.nodes.map((n) => [n.id, []]));
        const indeg = new Map(state.nodes.map((n) => [n.id, 0]));
        for (const e of state.edges) {
          if (!e._valid || e.source === e.target) continue;
          out.get(e.source)?.push(e.target);
          indeg.set(e.target, (indeg.get(e.target) ?? 0) + 1);
        }
        const roots = state.nodes.filter((n) => n.isRoot || (indeg.get(n.id) ?? 0) === 0);
        const startNodes = roots.length ? roots : [state.nodes[0]];
        const dist = new Map(startNodes.map((n) => [n.id, 0]));
        const q = startNodes.map((n) => n.id);
        while (q.length) {
          const cur = q.shift();
          const d = dist.get(cur);
          for (const nb of out.get(cur) ?? []) {
            if (!dist.has(nb)) {
              dist.set(nb, d + 1);
              q.push(nb);
            }
          }
        }
        const maxD = Math.max(0, ...dist.values());
        for (const n of state.nodes) {
          const lvl = dist.has(n.id) ? dist.get(n.id) : maxD + 1;
          const arr = layers.get(lvl) ?? [];
          arr.push(n);
          layers.set(lvl, arr);
        }
      }

      const sortedCols = [...layers.keys()].sort((a, b) => a - b);
      const colGap = 152;
      const rowGap = 76;
      const colWidths = sortedCols.map((lvl) =>
        Math.max(...layers.get(lvl).map((n) => n.w), 88),
      );
      const totalW =
        colWidths.reduce((sum, w) => sum + w, 0) + Math.max(0, sortedCols.length - 1) * colGap;
      let cursorX = -totalW / 2;

      sortedCols.forEach((lvl, cIdx) => {
        const group = layers.get(lvl).sort((a, b) => {
          const oA = Number.isFinite(a.order) ? a.order : 0;
          const oB = Number.isFinite(b.order) ? b.order : 0;
          if (oA !== oB) return oA - oB;
          return b.degree - a.degree || String(a.id).localeCompare(String(b.id));
        });
        const colW = colWidths[cIdx];
        const colCenterX = cursorX + colW / 2;
        const totalH =
          group.reduce((sum, n) => sum + n.h, 0) + Math.max(0, group.length - 1) * rowGap;
        let cursorY = -totalH / 2;
        for (const n of group) {
          targets.set(n.id, { x: colCenterX, y: cursorY + n.h / 2 });
          cursorY += n.h + rowGap;
        }
        cursorX += colW + colGap;
      });
      return targets;
    }

    const hasExplicitRanks = state.nodes.some((n) => Number.isFinite(n.rank));
    if (options.hierarchicalDirection === 'tb' && hasExplicitRanks) {
      const layers = new Map();
      for (const n of state.nodes) {
        const lvl = Number.isFinite(n.rank) ? n.rank : 0;
        const arr = layers.get(lvl) ?? [];
        arr.push(n);
        layers.set(lvl, arr);
      }
      const sortedRows = [...layers.keys()].sort((a, b) => a - b);
      const rowGap = 58;
      const colGap = 56;
      const rowHeights = sortedRows.map((lvl) =>
        Math.max(...layers.get(lvl).map((n) => n.h), 36),
      );
      const totalH =
        rowHeights.reduce((sum, h) => sum + h, 0) + Math.max(0, sortedRows.length - 1) * rowGap;
      let cursorY = -totalH / 2;

      sortedRows.forEach((lvl, rIdx) => {
        const group = layers.get(lvl).sort((a, b) => {
          const oA = Number.isFinite(a.order) ? a.order : 0;
          const oB = Number.isFinite(b.order) ? b.order : 0;
          if (oA !== oB) return oA - oB;
          return b.degree - a.degree || String(a.id).localeCompare(String(b.id));
        });
        const rowH = rowHeights[rIdx];
        const rowCenterY = cursorY + rowH / 2;
        const totalW =
          group.reduce((sum, n) => sum + n.w, 0) + Math.max(0, group.length - 1) * colGap;
        let cursorX = -totalW / 2;
        for (const n of group) {
          targets.set(n.id, { x: cursorX + n.w / 2, y: rowCenterY });
          cursorX += n.w + colGap;
        }
        cursorY += rowH + rowGap;
      });
      return targets;
    }

    const root = state.nodes.find((n) => n.isRoot);
    const layers = new Map();

    if (root) {
      const dist = new Map([[root.id, 0]]);
      const q = [root.id];
      while (q.length) {
        const cur = q.shift();
        const d = dist.get(cur);
        for (const nb of [...(state.adjacency.get(cur) ?? [])].sort()) {
          if (!dist.has(nb)) {
            dist.set(nb, d + 1);
            q.push(nb);
          }
        }
      }
      const maxD = Math.max(0, ...dist.values());
      for (const n of state.nodes) {
        const lvl = dist.has(n.id) ? dist.get(n.id) : maxD + 1;
        const arr = layers.get(lvl) ?? [];
        arr.push(n);
        layers.set(lvl, arr);
      }
    } else {
      // Schema / undirected clustering by connectivity tier:
      // Tier 0: core hubs (top degree); Tier 1: connected domain types; Tier 2: leaves; Tier 3: isolated
      const degrees = state.nodes.map((n) => n.degree).sort((a, b) => b - a);
      const hubCutoff = Math.max(3, degrees[Math.min(Math.floor(count * 0.2), count - 1)] || 3);
      for (const n of state.nodes) {
        let lvl = 1;
        if (n.degree === 0) lvl = 3;
        else if (n.degree >= hubCutoff) lvl = 0;
        else if (n.degree === 1) lvl = 2;
        const arr = layers.get(lvl) ?? [];
        arr.push(n);
        layers.set(lvl, arr);
      }
    }

    const rowGap = 152;
    const colGap = 42;
    const maxPerRow = 6;
    const visualRows = [];

    for (const lvl of [...layers.keys()].sort((a, b) => a - b)) {
      const group = layers.get(lvl).sort((a, b) => {
        const cA = a.category || '';
        const cB = b.category || '';
        return cA.localeCompare(cB) || b.degree - a.degree || a.id.localeCompare(b.id);
      });
      for (let i = 0; i < group.length; i += maxPerRow) {
        visualRows.push(group.slice(i, i + maxPerRow));
      }
    }

    const totalH = (visualRows.length - 1) * rowGap;
    visualRows.forEach((row, rIdx) => {
      const y = rIdx * rowGap - totalH / 2;
      const totalW = row.reduce((sum, n) => sum + n.w, 0) + Math.max(0, row.length - 1) * colGap;
      let cursorX = -totalW / 2;
      for (const n of row) {
        targets.set(n.id, { x: cursorX + n.w / 2, y });
        cursorX += n.w + colGap;
      }
    });
    return targets;
  }

  function computeDagTargets() {
    const targets = new Map();
    const count = state.nodes.length;
    if (!count) return targets;

    // Assign column ranks: honor explicit numeric `node.layer`, otherwise compute longest-path topological rank
    const rankById = new Map();
    const incoming = new Map();
    const outgoing = new Map();
    for (const n of state.nodes) {
      incoming.set(n.id, []);
      outgoing.set(n.id, []);
      if (Number.isFinite(n.layer)) rankById.set(n.id, Math.max(0, Math.round(n.layer)));
    }
    for (const e of state.edges) {
      if (!e._valid || e.source === e.target) continue;
      outgoing.get(e.source)?.push(e.target);
      incoming.get(e.target)?.push(e.source);
    }
    if (rankById.size < count) {
      const inDeg = new Map();
      const q = [];
      for (const n of state.nodes) {
        const d = incoming.get(n.id).length;
        inDeg.set(n.id, d);
        if (d === 0) q.push(n.id);
      }
      while (q.length) {
        const cur = q.shift();
        const curRank = rankById.get(cur) ?? 0;
        rankById.set(cur, curRank);
        for (const nxt of outgoing.get(cur) ?? []) {
          if (!Number.isFinite(state.nodeById.get(nxt)?.layer)) {
            rankById.set(nxt, Math.max(rankById.get(nxt) ?? 0, curRank + 1));
          }
          const nextDeg = (inDeg.get(nxt) ?? 1) - 1;
          inDeg.set(nxt, nextDeg);
          if (nextDeg === 0) q.push(nxt);
        }
      }
      for (const n of state.nodes) {
        if (!rankById.has(n.id)) rankById.set(n.id, 0);
      }
    }

    const columns = new Map();
    for (const n of state.nodes) {
      const col = rankById.get(n.id) ?? 0;
      const arr = columns.get(col) ?? [];
      arr.push(n);
      columns.set(col, arr);
    }

    const colKeys = [...columns.keys()].sort((a, b) => a - b);
    const colGap = 56;
    const rowGap = 28;
    const maxColsPerTier = 4;
    const tierGap = 72;

    // Group columns into left-to-right tiers (max 4 columns per tier) so longer pipelines stay large & readable
    const tiers = [];
    for (let i = 0; i < colKeys.length; i += maxColsPerTier) {
      tiers.push(colKeys.slice(i, i + maxColsPerTier));
    }

    const tierMeta = tiers.map((tierCols) => {
      const widths = tierCols.map((k) => Math.max(...columns.get(k).map((n) => n.w)));
      const heights = tierCols.map((k) => {
        const grp = columns.get(k);
        return grp.reduce((s, n) => s + n.h, 0) + Math.max(0, grp.length - 1) * rowGap;
      });
      const totalW = widths.reduce((s, w) => s + w, 0) + Math.max(0, tierCols.length - 1) * colGap;
      const totalH = Math.max(76, ...heights);
      return { tierCols, widths, totalW, totalH };
    });

    const maxTierW = Math.max(...tierMeta.map((t) => t.totalW));
    const allTiersH = tierMeta.reduce((s, t) => s + t.totalH, 0) + Math.max(0, tierMeta.length - 1) * tierGap;

    let cursorY = -allTiersH / 2;
    for (const tier of tierMeta) {
      const tierCenterY = cursorY + tier.totalH / 2;
      // Align tiers cleanly to the same left edge so flow reads naturally like a book (left-to-right, top-to-bottom)
      let cursorX = -maxTierW / 2;
      tier.tierCols.forEach((k, cIdx) => {
        const group = columns.get(k).sort((a, b) => {
          const oA = Number.isFinite(a.order) ? a.order : 0;
          const oB = Number.isFinite(b.order) ? b.order : 0;
          return oA - oB || String(a.id).localeCompare(String(b.id));
        });
        const colW = tier.widths[cIdx];
        const cx = cursorX + colW / 2;
        const colH = group.reduce((s, n) => s + n.h, 0) + Math.max(0, group.length - 1) * rowGap;
        let itemY = tierCenterY - colH / 2;
        for (const n of group) {
          targets.set(n.id, { x: cx, y: itemY + n.h / 2 });
          itemY += n.h + rowGap;
        }
        cursorX += colW + colGap;
      });
      cursorY += tier.totalH + tierGap;
    }
    return targets;
  }

  // --- Damped Force-Directed physics tick ---
  function stepForcePhysics() {
    const nodes = state.nodes;
    const nLen = nodes.length;
    if (nLen <= 1) {
      state.alpha = 0;
      return false;
    }

    const alpha = state.alpha;
    const repulsion = 36000;
    const gravity = 0.016;
    const padX = 40;
    const padY = 32;

    // 1. Coulomb repulsion + bounding-box separation
    // For large graphs (> 120 nodes), accelerate pairwise repulsion using a local spatial hash grid -> O(N).
    if (nLen > 120) {
      const physGrid = createSpatialHashGrid(320);
      for (let i = 0; i < nLen; i++) {
        const n = nodes[i];
        physGrid.insert(i, n.x - n.w / 2, n.y - n.h / 2, n.x + n.w / 2, n.y + n.h / 2);
      }
      for (let i = 0; i < nLen; i++) {
        const a = nodes[i];
        const neighbors = physGrid.queryNeighborhood(a.x, a.y, 1);
        for (let k = 0; k < neighbors.length; k++) {
          const j = neighbors[k];
          if (j <= i) continue;
          const b = nodes[j];
          let dx = b.x - a.x;
          let dy = b.y - a.y;
          let distSq = dx * dx + dy * dy;
          if (distSq < 1) {
            const angle = ((i * 73 + j * 37) % 360) * (Math.PI / 180);
            dx = Math.cos(angle) * 2;
            dy = Math.sin(angle) * 2;
            distSq = 4;
          }
          if (distSq > 260000) continue;
          const dist = Math.sqrt(distSq);
          const f = (repulsion * alpha) / Math.max(distSq, 1200);
          const fx = (dx / dist) * f;
          const fy = (dy / dist) * f;
          if (!a.pinned && a !== state.draggingNode) {
            a.vx -= fx;
            a.vy -= fy;
          }
          if (!b.pinned && b !== state.draggingNode) {
            b.vx += fx;
            b.vy += fy;
          }
          const minX = (a.w + b.w) / 2 + padX;
          const minY = (a.h + b.h) / 2 + padY;
          const overlapX = minX - Math.abs(dx);
          const overlapY = minY - Math.abs(dy);
          if (overlapX > 0 && overlapY > 0) {
            const pushStrength = 0.42;
            if (overlapX < overlapY) {
              const sign = dx >= 0 ? 1 : -1;
              const shift = overlapX * pushStrength * sign;
              if (!a.pinned && a !== state.draggingNode) a.x -= shift * 0.5;
              if (!b.pinned && b !== state.draggingNode) b.x += shift * 0.5;
            } else {
              const sign = dy >= 0 ? 1 : -1;
              const shift = overlapY * pushStrength * sign;
              if (!a.pinned && a !== state.draggingNode) a.y -= shift * 0.5;
              if (!b.pinned && b !== state.draggingNode) b.y += shift * 0.5;
            }
          }
        }
      }
    } else {
      for (let i = 0; i < nLen; i++) {
        const a = nodes[i];
        for (let j = i + 1; j < nLen; j++) {
          const b = nodes[j];
          let dx = b.x - a.x;
          let dy = b.y - a.y;
          let distSq = dx * dx + dy * dy;
          if (distSq < 1) {
            const angle = ((i * 73 + j * 37) % 360) * (Math.PI / 180);
            dx = Math.cos(angle) * 2;
            dy = Math.sin(angle) * 2;
            distSq = 4;
          }
          const dist = Math.sqrt(distSq);
          const f = (repulsion * alpha) / Math.max(distSq, 1200);
          const fx = (dx / dist) * f;
          const fy = (dy / dist) * f;
          if (!a.pinned && a !== state.draggingNode) {
            a.vx -= fx;
            a.vy -= fy;
          }
          if (!b.pinned && b !== state.draggingNode) {
            b.vx += fx;
            b.vy += fy;
          }

          // Exact AABB collision push with generous card clearance
          const minX = (a.w + b.w) / 2 + padX;
          const minY = (a.h + b.h) / 2 + padY;
          const overlapX = minX - Math.abs(dx);
          const overlapY = minY - Math.abs(dy);
          if (overlapX > 0 && overlapY > 0) {
            const pushStrength = 0.42;
            if (overlapX < overlapY) {
              const sign = dx >= 0 ? 1 : -1;
              const shift = overlapX * pushStrength * sign;
              if (!a.pinned && a !== state.draggingNode) a.x -= shift * 0.5;
              if (!b.pinned && b !== state.draggingNode) b.x += shift * 0.5;
            } else {
              const sign = dy >= 0 ? 1 : -1;
              const shift = overlapY * pushStrength * sign;
              if (!a.pinned && a !== state.draggingNode) a.y -= shift * 0.5;
              if (!b.pinned && b !== state.draggingNode) b.y += shift * 0.5;
            }
          }
        }
      }
    }

    // 2. Hooke spring attraction along valid non-self edges
    const seenPairs = new Set();
    for (const e of state.edges) {
      if (!e._valid || e.source === e.target) continue;
      const pairKey = e.source < e.target ? e.source + '\0' + e.target : e.target + '\0' + e.source;
      if (seenPairs.has(pairKey)) continue;
      seenPairs.add(pairKey);

      const a = state.nodeById.get(e.source);
      const b = state.nodeById.get(e.target);
      const dx = b.x - a.x;
      const dy = b.y - a.y;
      const dist = Math.max(1, Math.hypot(dx, dy));
      const restLen = 275 + Math.min(4, (e._pairCount || 1) - 1) * 36;
      const k = 0.045 * alpha;
      const force = (dist - restLen) * k;
      const fx = (dx / dist) * force;
      const fy = (dy / dist) * force;
      if (!a.pinned && a !== state.draggingNode) {
        a.vx += fx;
        a.vy += fy;
      }
      if (!b.pinned && b !== state.draggingNode) {
        b.vx -= fx;
        b.vy -= fy;
      }
    }

    // 3. Center gravity & damped velocity integration
    let maxSpeed = 0;
    const damping = 0.80;
    const maxStep = 28;
    for (const n of nodes) {
      if (n.pinned || n === state.draggingNode) {
        n.vx = 0;
        n.vy = 0;
        continue;
      }
      n.vx -= n.x * gravity * alpha;
      n.vy -= n.y * gravity * alpha;
      n.vx *= damping;
      n.vy *= damping;
      const speed = Math.hypot(n.vx, n.vy);
      if (speed > maxStep) {
        n.vx = (n.vx / speed) * maxStep;
        n.vy = (n.vy / speed) * maxStep;
      }
      n.x += n.vx;
      n.y += n.vy;
      if (speed > maxSpeed) maxSpeed = speed;
    }

    state.geomsDirty = true;
    state.spatialDirty = true;
    state.alpha *= 0.965;
    if (state.alpha < 0.008 && maxSpeed < 0.16 && !state.draggingNode) {
      state.alpha = 0;
      if (!state.hasUserMovedCamera && state.nodes.length > 0 && state.nodes.length <= 16) {
        fitToView(true);
      }
      return false;
    }
    return true;
  }

  function stepLayoutTransition() {
    if (!state.layoutTargets) return false;
    let moving = false;
    const rate = state.reducedMotion ? 1 : 0.22;
    for (const n of state.nodes) {
      if (n === state.draggingNode) continue;
      const target = state.layoutTargets.get(n.id);
      if (!target) continue;
      const dx = target.x - n.x;
      const dy = target.y - n.y;
      if (Math.abs(dx) < 0.35 && Math.abs(dy) < 0.35) {
        n.x = target.x;
        n.y = target.y;
      } else {
        n.x += dx * rate;
        n.y += dy * rate;
        moving = true;
      }
    }
    state.geomsDirty = true;
    state.spatialDirty = true;
    if (!moving) state.layoutTargets = null;
    return moving;
  }

  function stepCameraTween() {
    if (!state.camTarget) return false;
    const rate = state.reducedMotion ? 1 : 0.2;
    const t = state.camTarget;
    const dx = t.x - state.cam.x;
    const dy = t.y - state.cam.y;
    const dz = t.zoom - state.cam.zoom;
    if (Math.abs(dx) < 0.4 && Math.abs(dy) < 0.4 && Math.abs(dz) < 0.002) {
      state.cam.x = t.x;
      state.cam.y = t.y;
      state.cam.zoom = t.zoom;
      state.camTarget = null;
      updateZoomReadout();
      return false;
    }
    state.cam.x += dx * rate;
    state.cam.y += dy * rate;
    state.cam.zoom += dz * rate;
    updateZoomReadout();
    return true;
  }

  // --- Spotlight opacity targets & smooth lerp ---
  function getFocusSet() {
    const focusNodeId = state.hoveredNodeId ?? state.selectedNodeId;
    const focusEdgeId = !state.hoveredNodeId ? (state.hoveredEdgeId ?? state.selectedEdgeId) : null;
    if (focusNodeId && state.nodeById.has(focusNodeId)) {
      const neighbors = state.adjacency.get(focusNodeId) ?? new Set();
      return { kind: 'node', nodeId: focusNodeId, neighbors };
    }
    if (focusEdgeId && state.edgeById.has(focusEdgeId)) {
      const edge = state.edgeById.get(focusEdgeId);
      return { kind: 'edge', edgeId: focusEdgeId, endpoints: new Set([edge.source, edge.target]) };
    }
    if (state.searchMatches && state.searchMatches.size > 0) {
      return { kind: 'search', matches: state.searchMatches };
    }
    return null;
  }

  function stepSpotlightAlphas(focus) {
    let changing = false;
    const rate = state.reducedMotion ? 1 : 0.24;
    // In DAG mode without search filter, keep entire pipeline flow crisp & legible instead of washing out non-neighbors.
    // On sparse object graphs (<= 12 nodes), use gentle spotlight dimming so non-adjacent nodes never fade into 18%-alpha ghosts.
    const dagSoftDim = state.layout === 'dag' && focus?.kind !== 'search';
    const sparseSoftDim = state.nodes.length <= 12 && focus?.kind !== 'search';
    const dimNodeAlpha = dagSoftDim ? 0.92 : sparseSoftDim ? 0.62 : 0.36;
    const dimEdgeAlpha = dagSoftDim ? 0.72 : sparseSoftDim ? 0.44 : 0.24;
    for (const n of state.nodes) {
      let target = 1;
      if (focus) {
        if (focus.kind === 'node') {
          target = n.id === focus.nodeId || focus.neighbors.has(n.id) ? 1 : dimNodeAlpha;
        } else if (focus.kind === 'edge') {
          target = focus.endpoints.has(n.id) ? 1 : dimNodeAlpha;
        } else if (focus.kind === 'search') {
          target = focus.matches.has(n.id) ? 1 : 0.22;
        }
      }
      if (n._opacity === undefined) n._opacity = target;
      const diff = target - n._opacity;
      if (Math.abs(diff) < 0.008) {
        n._opacity = target;
      } else {
        n._opacity += diff * rate;
        changing = true;
      }
    }
    for (const e of state.edges) {
      if (!e._valid) continue;
      let target = 1;
      if (focus) {
        if (focus.kind === 'node') {
          target = e.source === focus.nodeId || e.target === focus.nodeId ? 1 : dimEdgeAlpha;
        } else if (focus.kind === 'edge') {
          target = e.id === focus.edgeId ? 1 : dimEdgeAlpha;
        } else if (focus.kind === 'search') {
          target = focus.matches.has(e.source) || focus.matches.has(e.target) ? 0.9 : 0.16;
        }
      }
      if (e._opacity === undefined) e._opacity = target;
      const diff = target - e._opacity;
      if (Math.abs(diff) < 0.008) {
        e._opacity = target;
      } else {
        e._opacity += diff * rate;
        changing = true;
      }
    }
    return changing;
  }

  // --- Edge geometry computation (automatic parallel curving + self-loops + box clipping) ---
  function computeEdgeGeometries() {
    const geoms = [];
    for (const e of state.edges) {
      if (!e._valid) continue;
      const src = state.nodeById.get(e.source);
      const tgt = state.nodeById.get(e.target);

      if (e.source === e.target) {
        // Self-loop arcing gracefully off top-right corner of the card
        const loopIdx = e._loopIndex || 0;
        const spread = 44 + loopIdx * 28;
        const p0 = { x: src.x + src.w * 0.26, y: src.y - src.h / 2 - 2 };
        const p2 = { x: src.x + src.w / 2 + 2, y: src.y - src.h * 0.12 };
        const c = { x: src.x + src.w / 2 + spread * 1.15, y: src.y - src.h / 2 - spread * 1.15 };
        const mid = quadPoint(p0, c, p2, 0.5);
        const tan = quadTangent(p0, c, p2, 0.96);
        geoms.push({
          edge: e,
          isSelf: true,
          p0,
          c,
          p2,
          mid,
          arrowAngle: Math.atan2(tan.y, tan.x),
          pill: null,
        });
        continue;
      }

      const dx = tgt.x - src.x;
      const dy = tgt.y - src.y;
      const dist = Math.max(1, Math.hypot(dx, dy));

      // In left-to-right DAG mode, anchor forward edges cleanly from source right-port to target left-port,
      // and route tier-wrap edges cleanly through the horizontal gutter between tiers
      if (state.layout === 'dag') {
        if (dx > (src.w + tgt.w) * 0.25) {
          const pairCount = e._pairCount || 1;
          const pairIdx = e._pairIndex || 0;
          const offsetSlot = pairIdx - (pairCount - 1) / 2;
          const portShift = offsetSlot * 14;
          const p0 = { x: src.x + src.w / 2 + 2, y: src.y + portShift };
          const p2 = { x: tgt.x - tgt.w / 2 - 4, y: tgt.y + portShift };
          const bend = Math.abs(p2.y - p0.y) > 8 ? (p2.y > p0.y ? 22 : -22) : offsetSlot * 38;
          const c = {
            x: (p0.x + p2.x) / 2,
            y: (p0.y + p2.y) / 2 + bend * (Math.abs(p2.y - p0.y) > 8 ? 0.45 : 1),
          };
          const mid = quadPoint(p0, c, p2, 0.5);
          const tan = quadTangent(p0, c, p2, 0.96);
          geoms.push({
            edge: e,
            isSelf: false,
            p0,
            c,
            p2,
            mid,
            arrowAngle: Math.atan2(tan.y, tan.x),
            pill: null,
          });
          continue;
        }
        if (dy > 55 && dx <= 0) {
          const p0 = { x: src.x, y: src.y + src.h / 2 + 2 };
          const p2 = { x: tgt.x, y: tgt.y - tgt.h / 2 - 4 };
          const gutterY = (p0.y + p2.y) / 2;
          const waypoints = [
            p0,
            { x: p0.x, y: gutterY },
            { x: p2.x, y: gutterY },
            p2,
          ];
          geoms.push({
            edge: e,
            isSelf: false,
            waypoints,
            p0,
            c: { x: (p0.x + p2.x) / 2, y: gutterY },
            p2,
            mid: { x: (p0.x + p2.x) / 2, y: gutterY },
            arrowAngle: Math.PI / 2,
            pill: null,
          });
          continue;
        }
      }

      // Canonical normal vector so A->B and B->A fan out on OPPOSITE sides
      const canonDx = e._canonical * dx;
      const canonDy = e._canonical * dy;
      const nx = -canonDy / dist;
      const ny = canonDx / dist;

      const pairCount = e._pairCount || 1;
      const pairIdx = e._pairIndex || 0;
      const offsetSlot = pairIdx - (pairCount - 1) / 2;
      const isMostlyVertical = Math.abs(dy) > Math.abs(dx) * 1.15;
      const pairSpan = isMostlyVertical ? clamp(dist * 1.15, 148, 220) : clamp(dist * 0.28, 60, 96);
      let curveOffset = pairCount === 1 ? 0 : offsetSlot * pairSpan;

      if (pairCount === 1) {
        if (Number.isFinite(e.curveOffset)) {
          curveOffset = e.curveOffset;
        } else if (options.avoidNodeOverlap) {
          const isTB = options.hierarchicalDirection === 'tb';
          const isBackward = isTB
            ? src.y > tgt.y + 24
            : options.hierarchicalDirection === 'lr' && src.x > tgt.x + 24;
          if (isBackward) {
            // Quadratic Bezier midpoint reaches 0.5 * curveOffset from chord, so size by card extent
            const magnitude = isTB
              ? Math.max(src.w, tgt.w) + 120
              : clamp(dist * 0.34, 118, 210);
            if (isTB) {
              const sideSign = e.curveDirection === 'right' ? 1 : -1;
              const nxPos = nx >= 0 ? 1 : -1;
              curveOffset = sideSign * nxPos * magnitude;
            } else {
              const dirSign = e.curveDirection === 'up' ? -1 : 1;
              const nyDown = ny >= 0 ? 1 : -1;
              curveOffset = dirSign * nyDown * magnitude;
            }
          } else {
            let maxBlockerW = 0;
            let maxBlockerH = 0;
            for (const other of state.nodes) {
              if (other.id === src.id || other.id === tgt.id) continue;
              if (segmentIntersectsRect(src.x, src.y, tgt.x, tgt.y, other.x, other.y, other.w + 22, other.h + 22)) {
                maxBlockerW = Math.max(maxBlockerW, other.w);
                maxBlockerH = Math.max(maxBlockerH, other.h);
              }
            }
            if (maxBlockerW > 0) {
              if (isTB) {
                const magnitude = maxBlockerW + 148;
                const sideSign = e.curveDirection === 'left' ? -1 : 1;
                const nxPos = nx >= 0 ? 1 : -1;
                curveOffset = sideSign * nxPos * magnitude;
              } else {
                const magnitude = Math.max(maxBlockerH + 108, clamp(dist * 0.36, 136, 224));
                const dirSign = e.curveDirection === 'down' ? 1 : -1;
                const nyDown = ny >= 0 ? 1 : -1;
                curveOffset = dirSign * nyDown * magnitude;
              }
            }
          }
        }
      }

      const midBaseX = (src.x + tgt.x) / 2;
      const midBaseY = (src.y + tgt.y) / 2;
      const c = { x: midBaseX + nx * curveOffset, y: midBaseY + ny * curveOffset };

      // Clip endpoints cleanly to rounded card perimeters using control point tangent direction
      const p0 = intersectBox(src.x, src.y, src.w / 2, src.h / 2, c.x, c.y, 2);
      const p2 = intersectBox(tgt.x, tgt.y, tgt.w / 2, tgt.h / 2, c.x, c.y, 4);
      const labelT = pairCount >= 2 ? 0.5 + (pairIdx % 2 === 0 ? -0.06 : 0.06) : 0.5;
      const mid = quadPoint(p0, c, p2, labelT);
      const tan = quadTangent(p0, c, p2, 0.96);

      geoms.push({
        edge: e,
        isSelf: false,
        p0,
        c,
        p2,
        mid,
        arrowAngle: Math.atan2(tan.y, tan.x),
        pill: null,
      });
    }
    for (let i = 0; i < geoms.length; i++) {
      const g = geoms[i];
      let minX = Math.min(g.p0.x, g.c.x, g.p2.x);
      let maxX = Math.max(g.p0.x, g.c.x, g.p2.x);
      let minY = Math.min(g.p0.y, g.c.y, g.p2.y);
      let maxY = Math.max(g.p0.y, g.c.y, g.p2.y);
      if (g.waypoints) {
        for (let k = 0; k < g.waypoints.length; k++) {
          const wp = g.waypoints[k];
          if (wp.x < minX) minX = wp.x;
          if (wp.x > maxX) maxX = wp.x;
          if (wp.y < minY) minY = wp.y;
          if (wp.y > maxY) maxY = wp.y;
        }
      }
      g.aabb = { minX: minX - 16, minY: minY - 16, maxX: maxX + 16, maxY: maxY + 16 };
    }
    state.edgeGeoms = geoms;
    state.geomsDirty = false;
  }

  function rebuildSpatialIndex() {
    nodeGrid.clear();
    edgeGrid.clear();
    for (let i = 0; i < state.nodes.length; i++) {
      const n = state.nodes[i];
      n._order = i;
      const hw = n.w * 0.5;
      const hh = n.h * 0.5;
      nodeGrid.insert(n, n.x - hw, n.y - hh, n.x + hw, n.y + hh);
    }
    for (let i = 0; i < state.edgeGeoms.length; i++) {
      const g = state.edgeGeoms[i];
      const b = g.aabb;
      if (b) {
        edgeGrid.insert(g, b.minX, b.minY, b.maxX, b.maxY);
      }
    }
    state.spatialDirty = false;
  }

  function ensureSpatialReady() {
    if (state.geomsDirty) computeEdgeGeometries();
    if (state.spatialDirty) rebuildSpatialIndex();
  }

  // --- Rendering ---
  function drawBackground() {
    ctx.fillStyle = '#f8fafc';
    ctx.fillRect(0, 0, state.width, state.height);

    // Subtle crisp world-space dot grid (Palantir Operate canvas look)
    const zoom = state.cam.zoom;
    const baseStep = zoom < 0.35 ? 96 : zoom < 0.5 ? 48 : 24;
    const dotAlpha = clamp((zoom - 0.25) * 0.9, 0.18, 0.65);
    const tl = screenToWorld(0, 0);
    const br = screenToWorld(state.width, state.height);
    const startX = Math.floor(tl.x / baseStep) * baseStep;
    const startY = Math.floor(tl.y / baseStep) * baseStep;

    ctx.fillStyle = `rgba(148, 163, 184, ${dotAlpha.toFixed(2)})`;
    const dotR = zoom >= 0.9 ? 1.15 : 0.95;
    for (let wx = startX; wx <= br.x; wx += baseStep) {
      const sx = (wx - state.cam.x) * zoom + state.width / 2;
      for (let wy = startY; wy <= br.y; wy += baseStep) {
        const sy = (wy - state.cam.y) * zoom + state.height / 2;
        ctx.fillRect(sx - dotR * 0.5, sy - dotR * 0.5, dotR * 1.4, dotR * 1.4);
      }
    }
  }

  function shouldDrawEdgeLabel(edge, isFocused, zoom) {
    if (!edge.label && !edge.badge) return false;
    if (isFocused) return true;
    if (state.showEdgeLabels === 'always') return zoom >= 0.42;
    if (state.showEdgeLabels === 'focus') return false;
    // 'auto': show all labels on smaller graphs or when zoomed in close, otherwise spotlight reveals them
    const totalEdges = state.edgeGeoms.length;
    if (totalEdges <= 14 && zoom >= 0.62) return true;
    if (totalEdges <= 28 && zoom >= 0.92) return true;
    return zoom >= 1.25;
  }

  function drawEdge(geom, focus, zoom) {
    const e = geom.edge;
    const opacity = e._opacity ?? 1;
    const isSelected = e.id === state.selectedEdgeId;
    const isHovered = e.id === state.hoveredEdgeId;
    const isIncident =
      focus?.kind === 'node' && (e.source === focus.nodeId || e.target === focus.nodeId);
    const highlighted = isSelected || isHovered || isIncident;
    const baseStroke = e.strokeColor || e.accent || '#94a3b8';
    const hiStroke = e.highlightColor || '#0f6258';
    const incidentStroke = e.strokeColor || e.accent || '#187569';
    const baseWidth = Number.isFinite(e.width) ? e.width : e.accent ? 1.65 : 1.35;

    // LOD simplification when zoomed out below 0.35x: skip arrowheads, dashes, and pill labels for non-focused edges
    if (zoom < 0.35 && !highlighted) {
      geom.pill = null;
      ctx.globalAlpha = opacity * 0.72;
      ctx.beginPath();
      ctx.moveTo(geom.p0.x, geom.p0.y);
      ctx.quadraticCurveTo(geom.c.x, geom.c.y, geom.p2.x, geom.p2.y);
      ctx.strokeStyle = baseStroke;
      ctx.lineWidth = Math.max(1.2, baseWidth / 0.7);
      ctx.stroke();
      ctx.globalAlpha = 1;
      return;
    }

    const dashPattern = Array.isArray(e.dash) && e.dash.length ? e.dash : e.dashed ? [6, 4] : null;

    ctx.save();
    ctx.globalAlpha = opacity;

    // Curve or orthogonal gutter stroke
    ctx.beginPath();
    if (geom.waypoints && geom.waypoints.length >= 4) {
      const [w0, w1, w2, w3] = geom.waypoints;
      const r = 10;
      const dirX = w2.x >= w1.x ? 1 : -1;
      ctx.moveTo(w0.x, w0.y);
      ctx.lineTo(w1.x, w1.y - r);
      ctx.quadraticCurveTo(w1.x, w1.y, w1.x + dirX * r, w1.y);
      ctx.lineTo(w2.x - dirX * r, w2.y);
      ctx.quadraticCurveTo(w2.x, w2.y, w2.x, w2.y + r);
      ctx.lineTo(w3.x, w3.y);
    } else {
      ctx.moveTo(geom.p0.x, geom.p0.y);
      ctx.quadraticCurveTo(geom.c.x, geom.c.y, geom.p2.x, geom.p2.y);
    }
    if (dashPattern) {
      ctx.setLineDash(dashPattern);
    }
    ctx.strokeStyle = isSelected || isHovered ? hiStroke : isIncident ? incidentStroke : baseStroke;
    ctx.lineWidth =
      (isSelected || isHovered ? Math.max(2.4, baseWidth + 0.9) : isIncident ? Math.max(2.0, baseWidth + 0.45) : baseWidth) /
      Math.max(0.7, Math.min(1.2, zoom));
    ctx.lineCap = 'round';
    ctx.stroke();
    if (dashPattern) ctx.setLineDash([]);

    // Directional arrowhead
    if (e.directed !== false) {
      const headLen = highlighted ? 9.5 : Math.max(8, 7 + baseWidth * 0.5);
      const headHalfW = highlighted ? 4.3 : Math.max(3.6, 3 + baseWidth * 0.28);
      const ang = geom.arrowAngle;
      ctx.beginPath();
      ctx.moveTo(geom.p2.x, geom.p2.y);
      ctx.lineTo(
        geom.p2.x - headLen * Math.cos(ang) + headHalfW * Math.sin(ang),
        geom.p2.y - headLen * Math.sin(ang) - headHalfW * Math.cos(ang),
      );
      ctx.lineTo(
        geom.p2.x - headLen * Math.cos(ang) - headHalfW * Math.sin(ang),
        geom.p2.y - headLen * Math.sin(ang) + headHalfW * Math.cos(ang),
      );
      ctx.closePath();
      ctx.fillStyle = isSelected || isHovered ? hiStroke : isIncident ? incidentStroke : (e.arrowColor || e.strokeColor || e.accent || '#64748b');
      ctx.fill();
    }

    // Centered pill label
    geom.pill = null;
    if (shouldDrawEdgeLabel(e, highlighted, zoom)) {
      const labelText = e.label || '';
      const badgeText = e.badge || '';
      const fullText = badgeText ? (labelText ? `${labelText} · ${badgeText}` : badgeText) : labelText;
      if (fullText) {
        ctx.font = `${highlighted ? 600 : 500} 10.5px ${FONT_SANS}`;
        const display = truncateText(ctx, fullText, 168);
        const textW = ctx.measureText(display).width;
        const padX = 7;
        const pillW = textW + padX * 2;
        const pillH = 20;
        const px = geom.mid.x - pillW / 2;
        const py = geom.mid.y - pillH / 2;

        geom.pill = { x: px, y: py, w: pillW, h: pillH };

        roundedRectPath(ctx, px, py, pillW, pillH, 10);
        ctx.fillStyle = isSelected || isHovered
          ? (e.pillBg || '#e6f3f0')
          : (e.pillBg || 'rgba(255, 255, 255, 0.94)');
        ctx.fill();
        ctx.strokeStyle = isSelected || isHovered
          ? hiStroke
          : isIncident
            ? (e.pillBorder || '#9fd0c8')
            : (e.pillBorder || '#dce3ea');
        ctx.lineWidth = isSelected || isHovered ? 1.5 : 1;
        ctx.stroke();

        ctx.fillStyle = isSelected || isHovered
          ? (e.pillColor || '#0a4d45')
          : isIncident
            ? (e.pillColor || '#0f172a')
            : (e.pillColor || '#475569');
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText(display, geom.mid.x, geom.mid.y + 0.5);
      }
    }

    ctx.restore();
  }

  function drawNode(n, focus, zoom, lodSimplified = false) {
    const opacity = n._opacity ?? 1;
    const isSelected = n.id === state.selectedNodeId;
    const isHovered = n.id === state.hoveredNodeId;
    const isSearchMatch = Boolean(state.searchMatches?.has(n.id));
    const accent = n.accent || categoryColor(n.category || n.id);
    const x = n.x - n.w / 2;
    const y = n.y - n.h / 2;

    // LOD simplification when zoomed out below 0.35x: skip shadows, clip masks, and dense typography
    if (lodSimplified && !isSelected && !isHovered && !isSearchMatch) {
      ctx.globalAlpha = opacity;
      ctx.fillStyle = n.fill || (n.status === 'deprecated' ? '#f8fafc' : '#ffffff');
      ctx.fillRect(x, y, n.w, n.h);
      ctx.fillStyle = accent;
      ctx.fillRect(x, y, 6, n.h);
      ctx.strokeStyle = n.borderColor || (n.isRoot ? '#0f6258' : '#cbd5e1');
      ctx.lineWidth = 1.6;
      ctx.strokeRect(x, y, n.w, n.h);
      ctx.globalAlpha = 1;
      return;
    }

    ctx.save();
    ctx.globalAlpha = opacity;

    // Outer focus/selection/root halo
    if (isSelected || isSearchMatch || n.isRoot) {
      roundedRectPath(ctx, x - 4, y - 4, n.w + 8, n.h + 8, CARD_RADIUS + 3);
      ctx.fillStyle = isSelected
        ? 'rgba(15, 98, 88, 0.14)'
        : isSearchMatch
          ? 'rgba(29, 95, 167, 0.15)'
          : 'rgba(15, 98, 88, 0.10)';
      ctx.fill();
    }

    // Card elevation shadow & fill
    ctx.save();
    ctx.shadowColor = isSelected || isHovered ? 'rgba(15, 23, 42, 0.16)' : 'rgba(15, 23, 42, 0.08)';
    ctx.shadowBlur = isSelected || isHovered ? 16 : 9;
    ctx.shadowOffsetX = 0;
    ctx.shadowOffsetY = isSelected || isHovered ? 5 : 2;
    roundedRectPath(ctx, x, y, n.w, n.h, CARD_RADIUS);
    ctx.fillStyle = n.fill || (n.status === 'deprecated' ? '#f8fafc' : '#ffffff');
    ctx.fill();
    ctx.restore();

    // Clipped left accent bar hugging rounded corners
    ctx.save();
    roundedRectPath(ctx, x, y, n.w, n.h, CARD_RADIUS);
    ctx.clip();
    ctx.fillStyle = accent;
    ctx.fillRect(x, y, 4.5, n.h);
    if (isSelected) {
      ctx.fillStyle = 'rgba(15, 98, 88, 0.04)';
      ctx.fillRect(x + 4.5, y, n.w - 4.5, n.h);
    }
    ctx.restore();

    // Card border
    roundedRectPath(ctx, x, y, n.w, n.h, CARD_RADIUS);
    ctx.strokeStyle = isSelected
      ? (n.selectedBorderColor || '#0f6258')
      : isHovered
        ? (n.selectedBorderColor || '#0f6258')
        : isSearchMatch
          ? '#1d5fa7'
          : n.borderColor
            ? n.borderColor
            : n.isRoot
              ? '#0f6258'
              : '#d4dde7';
    ctx.lineWidth = isSelected || isHovered || isSearchMatch ? 1.8 : n.borderColor || n.isRoot ? 1.4 : 1;
    ctx.stroke();

    // Pin indicator dot (top-left inside accent area if pinned by drag)
    if (n.pinned) {
      ctx.beginPath();
      ctx.arc(x + n.w - 7, y + 7, 2.5, 0, Math.PI * 2);
      ctx.fillStyle = '#0f6258';
      ctx.fill();
    }

    // Zoom-adaptive LOD typography
    const showBadge = Boolean(n.badge) && zoom >= 0.4;
    const showSub = Boolean(n.sublabel) && zoom >= 0.42;
    const showMetric = Boolean(n.metric) && zoom >= 0.42;
    const showFooter = Boolean(n.footer) && zoom >= 0.42;
    const innerLeft = x + 13;
    const innerRight = x + n.w - 11;

    // Right compact badge pill
    let badgeReserved = 0;
    if (showBadge) {
      ctx.font = `600 10px ${FONT_SANS}`;
      const badgeText = truncateText(ctx, n.badge, 92);
      const bw = ctx.measureText(badgeText).width + 12;
      const bh = 18;
      const bx = innerRight - bw;
      const by = showSub || showMetric || showFooter ? y + 9 : y + (n.h - bh) / 2;
      const badgeStyle = TONE_STYLES[n.badgeTone] || (isSelected ? TONE_STYLES.accent : TONE_STYLES.neutral);
      roundedRectPath(ctx, bx, by, bw, bh, 9);
      ctx.fillStyle = n.badgeBg || badgeStyle.bg;
      ctx.fill();
      ctx.strokeStyle = n.badgeBorder || badgeStyle.border;
      ctx.lineWidth = 0.85;
      ctx.stroke();
      ctx.fillStyle = n.badgeColor || badgeStyle.text;
      ctx.textAlign = 'center';
      ctx.textBaseline = 'middle';
      ctx.fillText(badgeText, bx + bw / 2, by + bh / 2 + 0.5);
      badgeReserved = bw + 8;
    }

    // Primary label
    const maxLabelW = Math.max(24, innerRight - innerLeft - badgeReserved);
    const labelFontSize = zoom < 0.5 ? 14.5 : 13;
    ctx.font = `600 ${labelFontSize}px ${FONT_SANS}`;
    ctx.fillStyle = n.status === 'deprecated' ? '#64748b' : '#0f172a';
    ctx.textAlign = 'left';
    ctx.textBaseline = 'middle';
    const primaryY = showSub || showMetric || showFooter ? y + 19 : y + n.h / 2 + 0.5;
    ctx.fillText(truncateText(ctx, n.label || n.id, maxLabelW), innerLeft, primaryY);

    // Secondary muted monospace API name / subtitle
    if (showSub) {
      ctx.font = `500 10.5px ${FONT_MONO}`;
      ctx.fillStyle = '#64748b';
      const maxSubW = Math.max(24, innerRight - innerLeft);
      ctx.fillText(truncateText(ctx, n.sublabel, maxSubW), innerLeft, y + 38);
    }

    // Optional live telemetry / row-count metric strip at card bottom (used by Pipeline Builder DAG)
    if (showMetric) {
      const mStyle = TONE_STYLES[n.metricTone] || TONE_STYLES.accent;
      const my = y + n.h - 23;
      const mh = 17;
      const mw = Math.max(40, innerRight - innerLeft);
      roundedRectPath(ctx, innerLeft, my, mw, mh, 5);
      ctx.fillStyle = mStyle.bg;
      ctx.fill();
      ctx.strokeStyle = mStyle.border;
      ctx.lineWidth = 0.75;
      ctx.stroke();
      ctx.font = `600 10px ${FONT_SANS}`;
      ctx.fillStyle = mStyle.text;
      ctx.textAlign = 'left';
      ctx.textBaseline = 'middle';
      ctx.fillText(truncateText(ctx, n.metric, mw - 12), innerLeft + 6, my + mh / 2 + 0.5);
    }

    // Optional tertiary footer line (e.g. SLA breach / metric readout)
    if (showFooter) {
      ctx.font = `600 10.5px ${FONT_SANS}`;
      ctx.fillStyle = n.footerColor || '#0f6258';
      const maxFooterW = Math.max(24, innerRight - innerLeft);
      ctx.fillText(truncateText(ctx, n.footer, maxFooterW), innerLeft, y + 57);
    }

    // Experimental / deprecated small dot next to accent
    if (n.status === 'experimental' || n.status === 'deprecated') {
      ctx.beginPath();
      ctx.arc(x + n.w - 8, y + n.h - 8, 3, 0, Math.PI * 2);
      ctx.fillStyle = n.status === 'experimental' ? '#d97706' : '#94a3b8';
      ctx.fill();
    }

    ctx.restore();
  }

  function renderFrame() {
    state.rafId = 0;
    if (state.destroyed) return state.lastFrameStats;
    const frameStart = performance.now();

    const physicsActive = state.layout === 'force' && state.alpha > 0 ? stepForcePhysics() : false;
    const layoutActive = stepLayoutTransition();
    const camActive = stepCameraTween();
    const focus = getFocusSet();
    const alphaActive = stepSpotlightAlphas(focus);

    ensureSpatialReady();

    ctx.save();
    ctx.setTransform(state.dpr, 0, 0, state.dpr, 0, 0);
    drawBackground();

    const zoom = state.cam.zoom;
    const lodSimplified = zoom < 0.35;
    let drawnNodes = 0;
    let drawnEdges = 0;

    if (state.nodes.length > 0) {
      // Viewport frustum bounds in world coordinates (with generous card/curve margin)
      const halfW = state.width / (2 * zoom);
      const halfH = state.height / (2 * zoom);
      const margin = 120 / Math.max(0.25, zoom);
      const viewMinX = state.cam.x - halfW - margin;
      const viewMaxX = state.cam.x + halfW + margin;
      const viewMinY = state.cam.y - halfH - margin;
      const viewMaxY = state.cam.y + halfH + margin;

      ctx.save();
      ctx.translate(state.width / 2, state.height / 2);
      ctx.scale(zoom, zoom);
      ctx.translate(-state.cam.x, -state.cam.y);

      // Draw viewport-culled dim edges first, then highlighted edges on top
      const dimEdges = [];
      const hiEdges = [];
      for (let i = 0; i < state.edgeGeoms.length; i++) {
        const geom = state.edgeGeoms[i];
        const b = geom.aabb;
        if (b && (b.maxX < viewMinX || b.minX > viewMaxX || b.maxY < viewMinY || b.minY > viewMaxY)) {
          geom.pill = null;
          continue;
        }
        const e = geom.edge;
        const isHi =
          e.id === state.selectedEdgeId ||
          e.id === state.hoveredEdgeId ||
          (focus?.kind === 'node' && (e.source === focus.nodeId || e.target === focus.nodeId));
        if (isHi) hiEdges.push(geom);
        else dimEdges.push(geom);
      }
      drawnEdges = dimEdges.length + hiEdges.length;
      for (let i = 0; i < dimEdges.length; i++) drawEdge(dimEdges[i], focus, zoom);
      for (let i = 0; i < hiEdges.length; i++) drawEdge(hiEdges[i], focus, zoom);

      // Draw viewport-culled dim nodes first, then focused/hovered/selected nodes on top
      const dimNodes = [];
      const hiNodes = [];
      for (let i = 0; i < state.nodes.length; i++) {
        const n = state.nodes[i];
        const hw = n.w * 0.5;
        const hh = n.h * 0.5;
        if (n.x + hw < viewMinX || n.x - hw > viewMaxX || n.y + hh < viewMinY || n.y - hh > viewMaxY) {
          continue;
        }
        const isHi =
          n.id === state.selectedNodeId ||
          n.id === state.hoveredNodeId ||
          (focus?.kind === 'node' && (n.id === focus.nodeId || focus.neighbors.has(n.id)));
        if (isHi) hiNodes.push(n);
        else dimNodes.push(n);
      }
      drawnNodes = dimNodes.length + hiNodes.length;
      for (let i = 0; i < dimNodes.length; i++) drawNode(dimNodes[i], focus, zoom, lodSimplified);
      for (let i = 0; i < hiNodes.length; i++) drawNode(hiNodes[i], focus, zoom, lodSimplified);

      ctx.restore();
    }

    ctx.restore();

    const frameMs = performance.now() - frameStart;
    state.lastFrameStats = {
      frameMs,
      totalNodes: state.nodes.length,
      drawnNodes,
      culledNodes: state.nodes.length - drawnNodes,
      totalEdges: state.edgeGeoms.length,
      drawnEdges,
      culledEdges: state.edgeGeoms.length - drawnEdges,
      lodSimplified,
      spatialCells: nodeGrid.cellCount(),
    };

    if (physicsActive || layoutActive || camActive || alphaActive || state.draggingNode) {
      scheduleFrame();
    }
    return state.lastFrameStats;
  }

  function scheduleFrame() {
    if (state.destroyed || state.rafId) return;
    state.rafId = requestAnimationFrame(renderFrame);
  }

  // --- O(1) Spatial Hash Hit-Testing in world coordinates ---
  function hitTestNode(wx, wy) {
    ensureSpatialReady();
    // Check selected/hovered nodes first (they are drawn on top)
    for (const id of [state.hoveredNodeId, state.selectedNodeId]) {
      if (!id) continue;
      const n = state.nodeById.get(id);
      if (n && wx >= n.x - n.w / 2 && wx <= n.x + n.w / 2 && wy >= n.y - n.h / 2 && wy <= n.y + n.h / 2) {
        return n;
      }
    }
    const candidates = nodeGrid.queryPoint(wx, wy);
    if (!candidates || !candidates.length) return null;
    for (let i = candidates.length - 1; i >= 0; i--) {
      const n = candidates[i];
      if (wx >= n.x - n.w / 2 && wx <= n.x + n.w / 2 && wy >= n.y - n.h / 2 && wy <= n.y + n.h / 2) {
        return n;
      }
    }
    return null;
  }

  function hitTestEdge(wx, wy) {
    ensureSpatialReady();
    const candidates = edgeGrid.queryPoint(wx, wy);
    if (!candidates || !candidates.length) return null;
    const tol = Math.max(7, 9 / state.cam.zoom);
    const tolSq = tol * tol;
    let best = null;
    let bestDistSq = tolSq;

    for (let i = candidates.length - 1; i >= 0; i--) {
      const g = candidates[i];
      // 1. Direct hit on edge label pill if drawn
      if (g.pill) {
        const p = g.pill;
        if (wx >= p.x - 2 && wx <= p.x + p.w + 2 && wy >= p.y - 2 && wy <= p.y + p.h + 2) {
          return g.edge;
        }
      }
      const b = g.aabb;
      if (b && (wx < b.minX - tol || wx > b.maxX + tol || wy < b.minY - tol || wy > b.maxY + tol)) {
        continue;
      }
      // 2. Sample quadratic Bezier polyline (12 segments -> fast & exact)
      let prev = g.p0;
      for (let s = 1; s <= 12; s++) {
        const cur = quadPoint(g.p0, g.c, g.p2, s / 12);
        const dSq = distToSegmentSq(wx, wy, prev.x, prev.y, cur.x, cur.y);
        if (dSq < bestDistSq) {
          bestDistSq = dSq;
          best = g.edge;
        }
        prev = cur;
      }
    }
    return best;
  }

  // --- Hover tooltip (HTML overlay, safe DOM nodes) ---
  function updateTooltip(sx, sy, node, edge) {
    if (state.draggingNode || state.panning || (!node && !edge)) {
      tooltip.hidden = true;
      return;
    }
    const spec = node?.tooltip ?? edge?.tooltip;
    const title = spec?.title ?? node?.label ?? edge?.label ?? '';
    const subtitle = spec?.subtitle ?? node?.sublabel ?? edge?.sublabel ?? '';
    const lines = spec?.lines ?? [];
    if (!title && !subtitle && !lines.length) {
      tooltip.hidden = true;
      return;
    }
    tooltip.replaceChildren(
      ...[
        title && dom('div', { class: 'graph-tooltip-title' }, title),
        subtitle && dom('div', { class: 'graph-tooltip-sub' }, subtitle),
        ...lines.map((line) => dom('div', { class: 'graph-tooltip-line' }, line)),
      ].filter(Boolean),
    );
    tooltip.hidden = false;

    const tipW = tooltip.offsetWidth || 200;
    const tipH = tooltip.offsetHeight || 60;
    let left = sx + 14;
    let top = sy + 14;
    if (left + tipW > state.width - 10) left = Math.max(10, sx - tipW - 14);
    if (top + tipH > state.height - 10) top = Math.max(10, sy - tipH - 14);
    tooltip.style.left = left + 'px';
    tooltip.style.top = top + 'px';
  }

  // --- Pointer & Keyboard Interaction ---
  function getCanvasPoint(event) {
    const rect = canvas.getBoundingClientRect();
    return { x: event.clientX - rect.left, y: event.clientY - rect.top };
  }

  function onPointerDown(event) {
    if (event.button !== 0) return;
    canvas.focus({ preventScroll: true });
    const pt = getCanvasPoint(event);
    const world = screenToWorld(pt.x, pt.y);
    const node = hitTestNode(world.x, world.y);

    state.camTarget = null;
    if (node) {
      state.draggingNode = node;
      state.dragMoved = false;
      state.dragStartScreen = pt;
      state.dragNodeOffset = { x: world.x - node.x, y: world.y - node.y };
      canvas.setPointerCapture?.(event.pointerId);
      canvas.style.cursor = 'grabbing';
      tooltip.hidden = true;
    } else {
      state.panning = true;
      state.dragMoved = false;
      state.panStartScreen = pt;
      state.panStartCam = { x: state.cam.x, y: state.cam.y };
      canvas.setPointerCapture?.(event.pointerId);
      canvas.style.cursor = 'grabbing';
      tooltip.hidden = true;
    }
  }

  function onPointerMove(event) {
    const pt = getCanvasPoint(event);
    const world = screenToWorld(pt.x, pt.y);

    if (state.draggingNode) {
      const movedDist = Math.hypot(pt.x - state.dragStartScreen.x, pt.y - state.dragStartScreen.y);
      if (movedDist > 4) state.dragMoved = true;
      if (state.dragMoved) {
        state.draggingNode.x = world.x - state.dragNodeOffset.x;
        state.draggingNode.y = world.y - state.dragNodeOffset.y;
        state.draggingNode.vx = 0;
        state.draggingNode.vy = 0;
        state.draggingNode.pinned = true;
        state.layoutTargets = null;
        state.geomsDirty = true;
        state.spatialDirty = true;
        if (state.layout === 'force') state.alpha = Math.max(state.alpha, 0.28);
        scheduleFrame();
      }
      return;
    }

    if (state.panning) {
      const dx = pt.x - state.panStartScreen.x;
      const dy = pt.y - state.panStartScreen.y;
      if (Math.hypot(dx, dy) > 4) {
        state.dragMoved = true;
        state.hasUserMovedCamera = true;
      }
      state.cam.x = state.panStartCam.x - dx / state.cam.zoom;
      state.cam.y = state.panStartCam.y - dy / state.cam.zoom;
      scheduleFrame();
      return;
    }

    // Hover detection
    const node = hitTestNode(world.x, world.y);
    const edge = node ? null : hitTestEdge(world.x, world.y);
    const nextNodeId = node?.id ?? null;
    const nextEdgeId = edge?.id ?? null;

    if (nextNodeId !== state.hoveredNodeId || nextEdgeId !== state.hoveredEdgeId) {
      state.hoveredNodeId = nextNodeId;
      state.hoveredEdgeId = nextEdgeId;
      options.onHoverChange?.({ node, edge });
      scheduleFrame();
    }

    canvas.style.cursor = node || edge ? 'pointer' : 'grab';
    updateTooltip(pt.x, pt.y, node, edge);
  }

  function onPointerUp(event) {
    const pt = getCanvasPoint(event);
    const world = screenToWorld(pt.x, pt.y);

    if (state.draggingNode) {
      const node = state.draggingNode;
      const wasDrag = state.dragMoved;
      state.draggingNode = null;
      canvas.releasePointerCapture?.(event.pointerId);
      canvas.style.cursor = 'pointer';

      if (!wasDrag) {
        const now = performance.now();
        const isDouble = state.lastClick.id === node.id && now - state.lastClick.time < 340;
        state.lastClick = { id: node.id, time: now };

        state.selectedNodeId = node.id;
        state.selectedEdgeId = null;
        scheduleFrame();
        if (isDouble) {
          node.pinned = false;
          options.onDoubleClickNode?.(node);
        } else {
          options.onSelectNode?.(node);
        }
      }
      return;
    }

    if (state.panning) {
      const wasPan = state.dragMoved;
      state.panning = false;
      canvas.releasePointerCapture?.(event.pointerId);
      canvas.style.cursor = 'grab';

      if (!wasPan) {
        const edge = hitTestEdge(world.x, world.y);
        if (edge) {
          state.selectedEdgeId = edge.id;
          state.selectedNodeId = null;
          scheduleFrame();
          options.onSelectEdge?.(edge);
        } else if (state.selectedNodeId || state.selectedEdgeId) {
          state.selectedNodeId = null;
          state.selectedEdgeId = null;
          scheduleFrame();
          options.onSelectNode?.(null);
        }
      }
    }
  }

  function onPointerLeave() {
    if (!state.draggingNode && !state.panning) {
      if (state.hoveredNodeId || state.hoveredEdgeId) {
        state.hoveredNodeId = null;
        state.hoveredEdgeId = null;
        options.onHoverChange?.({ node: null, edge: null });
        scheduleFrame();
      }
      tooltip.hidden = true;
    }
  }

  function onWheel(event) {
    event.preventDefault();
    state.camTarget = null;
    state.hasUserMovedCamera = true;
    const pt = getCanvasPoint(event);
    const before = screenToWorld(pt.x, pt.y);
    const delta = -event.deltaY;
    const factor = Math.exp(clamp(delta, -120, 120) * 0.0022);
    const nextZoom = clamp(state.cam.zoom * factor, MIN_ZOOM, MAX_ZOOM);
    state.cam.zoom = nextZoom;
    // Keep cursor anchored on the same world coordinate
    state.cam.x = before.x - (pt.x - state.width / 2) / nextZoom;
    state.cam.y = before.y - (pt.y - state.height / 2) / nextZoom;
    updateZoomReadout();
    scheduleFrame();
  }

  function onKeyDown(event) {
    if (event.key === 'Escape') {
      if (state.selectedNodeId || state.selectedEdgeId || state.searchMatches) {
        state.selectedNodeId = null;
        state.selectedEdgeId = null;
        state.searchMatches = null;
        options.onSelectNode?.(null);
        scheduleFrame();
      }
    } else if (event.key === '+' || event.key === '=') {
      if (document.activeElement === canvas) {
        event.preventDefault();
        api.zoomBy(1.2);
      }
    } else if (event.key === '-' || event.key === '_') {
      if (document.activeElement === canvas) {
        event.preventDefault();
        api.zoomBy(0.82);
      }
    } else if (event.key === '0' && document.activeElement === canvas) {
      event.preventDefault();
      api.fitToView(true);
    }
  }

  canvas.addEventListener('pointerdown', onPointerDown);
  canvas.addEventListener('pointermove', onPointerMove);
  canvas.addEventListener('pointerup', onPointerUp);
  canvas.addEventListener('pointercancel', onPointerUp);
  canvas.addEventListener('pointerleave', onPointerLeave);
  canvas.addEventListener('wheel', onWheel, { passive: false });
  window.addEventListener('keydown', onKeyDown);

  // --- Camera helpers ---
  function computeBounds(useTargets = false) {
    if (!state.nodes.length) return null;
    let minX = Infinity;
    let maxX = -Infinity;
    let minY = Infinity;
    let maxY = -Infinity;
    for (const n of state.nodes) {
      const pos = useTargets && state.layoutTargets?.get(n.id) ? state.layoutTargets.get(n.id) : n;
      minX = Math.min(minX, pos.x - n.w / 2);
      maxX = Math.max(maxX, pos.x + n.w / 2);
      minY = Math.min(minY, pos.y - n.h / 2);
      maxY = Math.max(maxY, pos.y + n.h / 2);
    }
    return { minX, maxX, minY, maxY };
  }

  function fitToView(animate = true) {
    const b = computeBounds(true);
    if (!b) return;
    const padX = state.layout === 'dag' ? 36 : options.compactPadding ? 54 : 76;
    const padY = state.layout === 'dag' ? 32 : options.compactPadding ? 38 : 68;
    const bw = Math.max(160, b.maxX - b.minX);
    const bh = Math.max(120, b.maxY - b.minY);
    const availW = Math.max(160, state.width - padX * 2);
    const availH = Math.max(160, state.height - padY * 2);
    const zoom = clamp(Math.min(availW / bw, availH / bh), MIN_ZOOM, 1.15);
    const target = {
      x: (b.minX + b.maxX) / 2,
      y: (b.minY + b.maxY) / 2,
      zoom,
    };
    if (animate && !state.reducedMotion) {
      state.camTarget = target;
    } else {
      state.camTarget = null;
      state.cam = target;
      updateZoomReadout();
    }
    scheduleFrame();
  }

  function applyCurrentLayout(preservePositions = false) {
    for (const n of state.nodes) n.pinned = false;
    state.geomsDirty = true;
    state.spatialDirty = true;
    if (state.layout === 'force') {
      state.layoutTargets = null;
      seedForcePositions(preservePositions);
      state.alpha = 1;
      // Warm-start physics synchronously so first painted frame is immediately clean & non-overlapping
      const nLen = state.nodes.length;
      const warmTicks =
        nLen > 250 ? 8 : nLen > 120 ? 24 : preservePositions ? 25 : 95;
      for (let i = 0; i < warmTicks; i++) {
        if (!stepForcePhysics()) break;
      }
      // Leave slight energy for smooth settling polish (settle large graphs immediately for 60fps interaction)
      state.alpha = nLen > 250 ? 0 : Math.min(state.alpha, 0.25);
    } else if (state.layout === 'radial') {
      state.alpha = 0;
      const targets = computeRadialTargets();
      if (!preservePositions) {
        for (const n of state.nodes) {
          const t = targets.get(n.id);
          if (t) {
            n.x = t.x;
            n.y = t.y;
          }
        }
        state.layoutTargets = null;
      } else {
        state.layoutTargets = targets;
      }
    } else if (state.layout === 'hierarchical' || state.layout === 'dag') {
      state.alpha = 0;
      const targets = state.layout === 'dag' ? computeDagTargets() : computeHierarchicalTargets();
      if (!preservePositions) {
        for (const n of state.nodes) {
          const t = targets.get(n.id);
          if (t) {
            n.x = t.x;
            n.y = t.y;
          }
        }
        state.layoutTargets = null;
      } else {
        state.layoutTargets = targets;
      }
    }
  }

  function updateSrSummary() {
    viewport.dataset.nodeCount = String(state.nodes.length);
    viewport.dataset.edgeCount = String(state.edges.length);
    viewport.dataset.layout = state.layout;
    srSummary.textContent = `图谱包含 ${state.nodes.length} 个节点和 ${state.edges.length} 条关系，当前布局为 ${
      state.layout === 'force' ? '力导向' : state.layout === 'radial' ? '环形' : state.layout === 'dag' ? '左至右分层' : '分层'
    }。`;
  }

  const api = {
    setData(rawNodes = [], rawEdges = [], opts = {}) {
      const prevById = state.nodeById;
      const preservePositions = Boolean(opts.preservePositions);

      const nextNodes = rawNodes.map((raw) => {
        const prev = prevById.get(raw.id);
        const node = {
          ...raw,
          x: preservePositions && prev ? prev.x : NaN,
          y: preservePositions && prev ? prev.y : NaN,
          vx: preservePositions && prev ? prev.vx : 0,
          vy: preservePositions && prev ? prev.vy : 0,
          pinned: preservePositions && prev ? prev.pinned : false,
          _opacity: prev ? prev._opacity : 1,
          degree: 0,
        };
        measureNode(node);
        return node;
      });

      state.nodes = nextNodes;
      state.nodeById = new Map(nextNodes.map((n) => [n.id, n]));
      state.edges = rawEdges.map((raw, idx) => ({
        id: raw.id ?? `edge-${idx}`,
        ...raw,
        _opacity: state.edgeById.get(raw.id)?._opacity ?? 1,
      }));
      state.edgeById = new Map(state.edges.map((e) => [e.id, e]));

      if (state.selectedNodeId && !state.nodeById.has(state.selectedNodeId)) state.selectedNodeId = null;
      if (state.selectedEdgeId && !state.edgeById.has(state.selectedEdgeId)) state.selectedEdgeId = null;

      rebuildTopology();
      state.geomsDirty = true;
      state.spatialDirty = true;
      emptyOverlay.hidden = state.nodes.length > 0;
      resize();

      if (state.nodes.length > 0) {
        const hasNewNodes = !preservePositions || nextNodes.some((n) => !Number.isFinite(n.x));
        if (hasNewNodes) {
          applyCurrentLayout(preservePositions);
        }
        ensureSpatialReady();
        if (opts.fit !== false) {
          fitToView(Boolean(opts.animateFit));
        }
      }
      updateSrSummary();
      scheduleFrame();
    },

    setLayout(mode) {
      if (!['force', 'radial', 'hierarchical', 'dag'].includes(mode)) return;
      state.layout = mode;
      applyCurrentLayout(true);
      fitToView(true);
      updateSrSummary();
      scheduleFrame();
    },

    getLayout() {
      return state.layout;
    },

    setSelection({ nodeId = null, edgeId = null } = {}) {
      state.selectedNodeId = nodeId && state.nodeById.has(nodeId) ? nodeId : null;
      state.selectedEdgeId = !state.selectedNodeId && edgeId && state.edgeById.has(edgeId) ? edgeId : null;
      scheduleFrame();
    },

    setSearchMatches(matchIds) {
      state.searchMatches = matchIds && matchIds.size > 0 ? new Set(matchIds) : null;
      scheduleFrame();
    },

    focusNode(nodeId, opts = {}) {
      const node = state.nodeById.get(nodeId);
      if (!node) return false;
      const targetPos = state.layoutTargets?.get(nodeId) ?? node;
      if (opts.select) {
        state.selectedNodeId = nodeId;
        state.selectedEdgeId = null;
      }
      const nextZoom = clamp(opts.zoom ?? Math.max(state.cam.zoom, 1.05), MIN_ZOOM, MAX_ZOOM);
      if (state.reducedMotion) {
        state.camTarget = null;
        state.cam = { x: targetPos.x, y: targetPos.y, zoom: nextZoom };
        updateZoomReadout();
      } else {
        state.camTarget = { x: targetPos.x, y: targetPos.y, zoom: nextZoom };
      }
      scheduleFrame();
      return true;
    },

    focusEdge(edgeId, opts = {}) {
      const edge = state.edgeById.get(edgeId);
      if (!edge) return false;
      ensureSpatialReady();
      const geom = state.edgeGeoms.find((g) => g.edge.id === edgeId);
      if (!geom) return false;
      if (opts.select) {
        state.selectedEdgeId = edgeId;
        state.selectedNodeId = null;
      }
      const nextZoom = clamp(opts.zoom ?? Math.max(state.cam.zoom, 1.0), MIN_ZOOM, MAX_ZOOM);
      state.camTarget = { x: geom.mid.x, y: geom.mid.y, zoom: nextZoom };
      scheduleFrame();
      return true;
    },

    fitToView,

    relayout() {
      applyCurrentLayout(false);
      fitToView(true);
      scheduleFrame();
    },

    zoomBy(factor) {
      state.hasUserMovedCamera = true;
      const nextZoom = clamp(state.cam.zoom * factor, MIN_ZOOM, MAX_ZOOM);
      if (state.reducedMotion) {
        state.cam.zoom = nextZoom;
        updateZoomReadout();
      } else {
        state.camTarget = {
          x: state.camTarget ? state.camTarget.x : state.cam.x,
          y: state.camTarget ? state.camTarget.y : state.cam.y,
          zoom: nextZoom,
        };
      }
      scheduleFrame();
    },

    getStats() {
      return {
        nodeCount: state.nodes.length,
        edgeCount: state.edges.length,
        zoom: state.cam.zoom,
        layout: state.layout,
        settled: state.alpha === 0 && !state.layoutTargets && !state.camTarget,
        ...state.lastFrameStats,
      };
    },

    getPerfStats() {
      return { ...state.lastFrameStats };
    },

    hitTestWorld(wx, wy) {
      const node = hitTestNode(wx, wy);
      const edge = node ? null : hitTestEdge(wx, wy);
      return { node, edge };
    },

    renderNow() {
      return renderFrame();
    },

    getCamera() {
      return { x: state.cam.x, y: state.cam.y, zoom: state.cam.zoom };
    },

    setCamera({ x, y, zoom } = {}) {
      state.camTarget = null;
      state.hasUserMovedCamera = true;
      if (Number.isFinite(x)) state.cam.x = x;
      if (Number.isFinite(y)) state.cam.y = y;
      if (Number.isFinite(zoom)) state.cam.zoom = clamp(zoom, MIN_ZOOM, MAX_ZOOM);
      updateZoomReadout();
      scheduleFrame();
    },

    getNodeWorldPosition(nodeId) {
      const n = state.nodeById.get(nodeId);
      return n ? { x: n.x, y: n.y, w: n.w, h: n.h } : null;
    },

    getNodeScreenRect(nodeId) {
      const n = state.nodeById.get(nodeId);
      if (!n) return null;
      const center = worldToScreen(n.x, n.y);
      const w = n.w * state.cam.zoom;
      const h = n.h * state.cam.zoom;
      return { x: center.x - w / 2, y: center.y - h / 2, width: w, height: h, cx: center.x, cy: center.y };
    },

    getEdgeScreenPoint(edgeId) {
      ensureSpatialReady();
      const g = state.edgeGeoms.find((item) => item.edge.id === edgeId);
      if (!g) return null;
      return worldToScreen(g.mid.x, g.mid.y);
    },

    destroy() {
      state.destroyed = true;
      if (state.rafId) cancelAnimationFrame(state.rafId);
      resizeObserver?.disconnect();
      canvas.removeEventListener('pointerdown', onPointerDown);
      canvas.removeEventListener('pointermove', onPointerMove);
      canvas.removeEventListener('pointerup', onPointerUp);
      canvas.removeEventListener('pointercancel', onPointerUp);
      canvas.removeEventListener('pointerleave', onPointerLeave);
      canvas.removeEventListener('wheel', onWheel);
      window.removeEventListener('keydown', onKeyDown);
    },
  };

  resize();
  if (options.nodes || options.edges) {
    api.setData(options.nodes || [], options.edges || [], { fit: true });
  }
  return api;
}

export { createGraphCanvas as createCanvasGraph };
