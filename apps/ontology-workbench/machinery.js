import { createCanvasGraph } from './graph-canvas.js';
import { formatHumanTimestamp } from './format.js';
import { renderInterestList, showObjectInterests } from './observation-interests.js';

const duration = value => value == null ? '—' : new Intl.NumberFormat('zh-CN', {
  maximumFractionDigits: 1, style: 'unit', unit: value < 60000 ? 'second' : value < 3600000 ? 'minute' : 'hour',
}).format(value / (value < 60000 ? 1000 : value < 3600000 ? 60000 : 3600000));

function formatSlaSeconds(seconds) {
  if (seconds == null || !Number.isFinite(seconds)) return null;
  if (seconds >= 172800) {
    const days = seconds / 86400;
    return (Number.isInteger(days) ? days : Number(days.toFixed(1))) + 'd';
  }
  if (seconds >= 3600) {
    const hours = seconds / 3600;
    return (Number.isInteger(hours) ? hours : Number(hours.toFixed(1))) + 'h';
  }
  if (seconds >= 60) {
    const mins = seconds / 60;
    return (Number.isInteger(mins) ? mins : Number(mins.toFixed(1))) + 'm';
  }
  return seconds + 's';
}

const status = { conforming: '符合', deviation: '偏离', unknown: '证据不足' };
const localTime = iso => formatHumanTimestamp(iso);
const edgeText = edge => (edge.from ?? '开始') + ' → ' + (edge.to ?? '结束');
const edgeIdOf = edge => (edge.from ?? '__start__') + '->' + (edge.to ?? '__end__');

const views = [
  ['count', 'historical', '曾经计数'], ['count', 'current', '当前计数'],
  ['duration', 'historical', '历史停留'], ['duration', 'current', '当前停留'],
];

const availability = { ready: '可提交', needs_input: '需补参数', needs_check: '待检查', blocked: '条件阻塞' };

/** A node's or an edge's number in the selected view, or its count when no view is selected. */
const viewValue = (kind, value) => value == null ? '—' : kind === 'duration' ? duration(value) : String(value);
const metricValue = (metric, value) => {
  if (value == null) return '—';
  const formatted = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: metric.decimals ?? 2 }).format(value);
  if (!metric.unit) return formatted;
  if (metric.unit === '$' || metric.unit === '¥' || metric.unit === '€') return metric.unit + formatted;
  return formatted + ' ' + metric.unit;
};

function compactMetric(metric, value) {
  if (!metric || value == null) return null;
  const abs = Math.abs(value);
  let formatted;
  if (abs >= 1_000_000) formatted = Number((value / 1_000_000).toFixed(1)) + 'M';
  else if (abs >= 10_000) formatted = Number((value / 1_000).toFixed(abs >= 100_000 ? 0 : 1)) + 'k';
  else formatted = new Intl.NumberFormat('zh-CN', { maximumFractionDigits: metric.decimals ?? 2 }).format(value);
  if (!metric.unit) return formatted;
  if (metric.unit === '$' || metric.unit === '¥' || metric.unit === '€') return metric.unit + formatted;
  return formatted + ' ' + metric.unit;
}

function transitionKind(edge) {
  if (edge.expected === false) return 'deviation';
  if (edge.expected === true && !edge.count) return 'expectedOnly';
  if (edge.expected === true) return 'conforming';
  return 'unmodeled';
}

function transitionKindLabel(kind) {
  if (kind === 'conforming') return '符合预期';
  if (kind === 'deviation') return '偏离 / 未定义';
  if (kind === 'expectedOnly') return '未触发参考边';
  return '已观察转换';
}

function computeStateRanks(states, transitions) {
  const names = states.map(row => row.name);
  const nameSet = new Set(names);
  const terminalSet = new Set(states.filter(row => row.terminal).map(row => row.name));

  const primaryEdges = transitions.filter(edge => edge.expected === true);
  const rankingEdges = primaryEdges.length ? primaryEdges : transitions.filter(edge => edge.expected !== false);
  const fallbackEdges = transitions;

  const buildAdj = edgeList => {
    const out = new Map(names.map(name => [name, []]));
    const indeg = new Map(names.map(name => [name, 0]));
    const starts = new Set();
    for (const edge of edgeList) {
      if (edge.from === null && edge.to && nameSet.has(edge.to)) {
        starts.add(edge.to);
        continue;
      }
      if (edge.from && edge.to && edge.from !== edge.to && nameSet.has(edge.from) && nameSet.has(edge.to)) {
        if (!out.get(edge.from).includes(edge.to)) {
          out.get(edge.from).push(edge.to);
          indeg.set(edge.to, (indeg.get(edge.to) ?? 0) + 1);
        }
      }
    }
    return { out, indeg, starts };
  };

  const primary = buildAdj(rankingEdges);
  for (const name of names) {
    if ((primary.indeg.get(name) ?? 0) === 0 && !terminalSet.has(name)) primary.starts.add(name);
  }
  if (!primary.starts.size && names.length) primary.starts.add(names[0]);

  // Longest-path DAG ranking on primary expected flow (cycle-safe via bounded relaxation)
  const ranks = new Map();
  for (const s of primary.starts) ranks.set(s, 1);
  const maxPasses = Math.max(1, names.length);
  for (let pass = 0; pass < maxPasses; pass++) {
    let changed = false;
    for (const [from, targets] of primary.out) {
      const fromRank = ranks.get(from);
      if (fromRank === undefined) continue;
      for (const to of targets) {
        const nextRank = fromRank + 1;
        if (nextRank <= names.length && (ranks.get(to) ?? 0) < nextRank) {
          ranks.set(to, nextRank);
          changed = true;
        }
      }
    }
    if (!changed) break;
  }

  // Fallback BFS for any state only reachable via deviation/unmodeled edges
  const fallback = buildAdj(fallbackEdges);
  const q = [...ranks.keys()];
  while (q.length) {
    const cur = q.shift();
    const curRank = ranks.get(cur);
    for (const next of fallback.out.get(cur) ?? []) {
      if (!ranks.has(next)) {
        ranks.set(next, curRank + 1);
        q.push(next);
      }
    }
  }

  let maxNonTerminal = 1;
  for (const name of names) {
    if (!ranks.has(name)) ranks.set(name, maxNonTerminal + 1);
    if (!terminalSet.has(name)) maxNonTerminal = Math.max(maxNonTerminal, ranks.get(name));
  }
  for (const term of terminalSet) {
    ranks.set(term, Math.max(ranks.get(term) ?? 1, maxNonTerminal + 1));
  }
  return ranks;
}

function buildProcessGraphData(result, showUnusedRef) {
  const view = result.view;
  const metrics = result.metrics ?? {};
  const nodeView = new Map((view?.nodes ?? []).map(node => [node.state, node]));
  const edgeView = new Map((view?.edges ?? []).map(edge => [edgeText(edge), edge.value]));
  const nodeMetric = new Map((metrics.node?.values ?? []).map(row => [row.state, row]));
  const edgeMetric = new Map((metrics.edge?.values ?? []).map(row => [edgeText(row), row]));

  const visibleTransitions = result.transitions.filter(edge => {
    const kind = transitionKind(edge);
    if (kind === 'expectedOnly' && !showUnusedRef) return false;
    return true;
  });

  const ranks = computeStateRanks(result.states, result.transitions);
  const maxRank = Math.max(1, ...ranks.values());
  const hasStart = visibleTransitions.some(edge => edge.from === null);
  const hasEnd = visibleTransitions.some(edge => edge.to === null);

  const nodes = [];
  if (hasStart) {
    nodes.push({
      id: '__start__',
      label: '开始',
      rank: 0,
      order: 0,
      isRoot: true,
      compact: true,
      minWidth: 78,
      maxWidth: 96,
      accent: '#0f6258',
      fill: '#ecfdf5',
      borderColor: '#9fd0c8',
      data: { kind: 'sentinel', role: 'start' },
      tooltip: { title: '流程起点', lines: ['实例进入初始状态的入口节点'] },
    });
  }

  result.states.forEach((row, index) => {
    const shown = nodeView.get(row.name);
    const metric = nodeMetric.get(row.name);
    const tone = metric?.color ?? shown?.color;
    const hasBreach = row.breaches > 0;
    const sla = formatSlaSeconds(row.dwellSeconds);
    const metricCompact = metric && metric.value != null ? compactMetric(metrics.node, metric.value) : null;

    let accent = row.current > 0 ? '#2563eb' : '#64748b';
    let fill = '#ffffff';
    let borderColor = row.current > 0 ? '#bfdbfe' : '#cbd5e1';
    let selectedBorderColor = '#2563eb';
    let badgeBg = row.current > 0 ? '#eff6ff' : '#f1f5f9';
    let badgeBorder = row.current > 0 ? '#bfdbfe' : '#dde4ec';
    let badgeColor = row.current > 0 ? '#1e40af' : '#475569';
    let footerColor = '#2563eb';

    if (hasBreach || tone === 'red') {
      accent = '#dc2626';
      fill = '#fef2f2';
      borderColor = '#f87171';
      selectedBorderColor = '#b91c1c';
      badgeBg = '#fee2e2';
      badgeBorder = '#fca5a5';
      badgeColor = '#991b1b';
      footerColor = '#b91c1c';
    } else if (tone === 'amber') {
      accent = '#d97706';
      fill = '#fffbeb';
      borderColor = '#f59e0b';
      selectedBorderColor = '#b45309';
      badgeBg = '#fef3c7';
      badgeBorder = '#fcd34d';
      badgeColor = '#92400e';
      footerColor = '#b45309';
    } else if (row.terminal || tone === 'green') {
      accent = '#15803d';
      fill = '#f0fdf4';
      borderColor = '#86efac';
      selectedBorderColor = '#15803d';
      badgeBg = '#dcfce7';
      badgeBorder = '#86efac';
      badgeColor = '#166534';
      footerColor = '#166534';
    }

    const badge = row.terminal
      ? (row.current > 0 ? '终态 · ' + row.current : '终态')
      : '进行中 ' + row.current;

    const subParts = [
      '曾到 ' + row.ever,
      sla ? 'SLA ' + sla : null,
      view ? viewValue(view.kind, shown?.value) : (row.historical.p50Ms != null ? 'P50 ' + duration(row.historical.p50Ms) : null),
    ].filter(Boolean);

    const footerParts = [
      hasBreach ? 'SLA 超标 ' + row.breaches + ' 次' : null,
      metricCompact ? ((metrics.node.label ? metrics.node.label + ' ' : '') + metricCompact) : null,
      !hasBreach && !metricCompact && row.currentDuration.maxMs != null ? '当前最长 ' + duration(row.currentDuration.maxMs) : null,
    ].filter(Boolean);

    const tooltipLines = [
      '当前处于: ' + row.current + ' · 曾经到达: ' + row.ever + (row.terminal ? '（终态）' : ''),
      '历史 P50: ' + duration(row.historical.p50Ms) + ' · 历史 P95: ' + duration(row.historical.p95Ms),
      row.currentDuration.maxMs != null ? '当前最长停留: ' + duration(row.currentDuration.maxMs) : null,
      sla ? 'SLA 停留阈值: ' + sla + (hasBreach ? '（超标 ' + row.breaches + ' 次）' : '（未超标）') : null,
      metric && metric.value != null
        ? metrics.node.label + ': ' + metricValue(metrics.node, metric.value) + '（' + metric.cases + ' 个一致实例）'
        : null,
    ].filter(Boolean);

    nodes.push({
      id: row.name,
      label: row.name,
      sublabel: subParts.join(' · '),
      footer: footerParts.length ? footerParts.join(' · ') : undefined,
      footerColor,
      badge,
      badgeBg,
      badgeBorder,
      badgeColor,
      accent,
      fill,
      borderColor,
      selectedBorderColor,
      maxWidth: 268,
      minWidth: 172,
      rank: ranks.get(row.name) ?? 1,
      order: index,
      isRoot: !hasStart && (ranks.get(row.name) === 1),
      data: { kind: 'state', row, shown, metric },
      tooltip: {
        title: row.name,
        subtitle: row.terminal ? '终态状态' : hasBreach ? 'SLA 停留超标告警' : '流程状态',
        lines: tooltipLines,
      },
    });
  });

  if (hasEnd) {
    nodes.push({
      id: '__end__',
      label: '结束',
      rank: maxRank + 1,
      order: 0,
      compact: true,
      minWidth: 78,
      maxWidth: 96,
      accent: '#475569',
      fill: '#f1f5f9',
      borderColor: '#cbd5e1',
      data: { kind: 'sentinel', role: 'end' },
      tooltip: { title: '流程终点', lines: ['实例退出追踪或归档的终点节点'] },
    });
  }

  const edges = visibleTransitions.map(edge => {
    const kind = transitionKind(edge);
    const flow = view ? (edgeView.get(edgeText(edge)) ?? 0) : edge.count;
    const metric = edgeMetric.get(edgeText(edge));
    const metricCompact = metric && metric.value != null ? compactMetric(metrics.edge, metric.value) : null;
    const observedActionNames = Object.keys(edge.observedActions ?? {});
    const actionLabel = edge.action || observedActionNames[0] || '';
    const countText = kind === 'expectedOnly' ? '未触发' : edge.count + ' 次';

    let strokeColor = '#2563eb';
    let highlightColor = '#1d4ed8';
    let arrowColor = '#2563eb';
    let dash = null;
    let pillBg = 'rgba(239, 246, 255, 0.96)';
    let pillBorder = '#93c5fd';
    let pillColor = '#1e40af';

    if (kind === 'deviation') {
      strokeColor = '#dc2626';
      highlightColor = '#991b1b';
      arrowColor = '#dc2626';
      dash = [7, 4];
      pillBg = 'rgba(254, 242, 242, 0.96)';
      pillBorder = '#f87171';
      pillColor = '#991b1b';
    } else if (kind === 'expectedOnly') {
      strokeColor = '#94a3b8';
      highlightColor = '#475569';
      arrowColor = '#94a3b8';
      dash = [4, 4];
      pillBg = 'rgba(248, 250, 252, 0.94)';
      pillBorder = '#cbd5e1';
      pillColor = '#64748b';
    } else if (kind === 'unmodeled') {
      strokeColor = '#0e7490';
      highlightColor = '#155e75';
      arrowColor = '#0e7490';
      pillBg = 'rgba(240, 249, 255, 0.96)';
      pillBorder = '#bae6fd';
      pillColor = '#0c4a6e';
    }

    const width = kind === 'expectedOnly'
      ? 1.35
      : 1.7 + Math.min(4.6, Math.log2(1 + Math.max(0, flow)) * 1.15);

    const label = kind === 'deviation'
      ? (actionLabel ? '偏离 · ' + actionLabel : '偏离')
      : (actionLabel || (kind === 'expectedOnly' ? '参考路径' : ''));
    const badge = [countText, metricCompact].filter(Boolean).join(' · ');

    const tooltipLines = [
      '类型: ' + transitionKindLabel(kind),
      '转换次数: ' + edge.count + ' 次 · 涉及实例: ' + edge.cases + ' 个',
      edge.action ? '绑定操作 (Action): ' + edge.action : null,
      observedActionNames.length ? '实际观察操作: ' + observedActionNames.join('、') : null,
      view ? '视图计数: ' + viewValue('count', flow) + ' 个流程' : null,
      metric && metric.value != null ? metrics.edge.label + ': ' + metricValue(metrics.edge, metric.value) : null,
    ].filter(Boolean);

    return {
      id: edgeIdOf(edge),
      source: edge.from ?? '__start__',
      target: edge.to ?? '__end__',
      directed: true,
      label,
      badge,
      width,
      strokeColor,
      highlightColor,
      arrowColor,
      dash,
      pillBg,
      pillBorder,
      pillColor,
      curveDirection: kind === 'deviation' ? 'right' : 'left',
      data: { kind, edge, metric, flow },
      tooltip: {
        title: edgeText(edge),
        subtitle: transitionKindLabel(kind),
        lines: tooltipLines,
      },
    };
  });

  return { nodes, edges };
}

function processGraph({
  result,
  bindings,
  input,
  element,
  button,
  service,
  openActions,
  detail,
  selectState,
  selectEdge,
  onInspectState,
  onScrollToBreakdown,
  registerGraph,
}) {
  const states = result.states;
  if (!states.length) return null;

  const view = result.view;
  const metrics = result.metrics ?? {};
  const nodeView = new Map((view?.nodes ?? []).map(node => [node.state, node]));
  const nodeMetric = new Map((metrics.node?.values ?? []).map(row => [row.state, row]));
  const edgeMetric = new Map((metrics.edge?.values ?? []).map(row => [edgeText(row), row]));
  const stateByName = new Map(states.map(row => [row.name, row]));

  const observedEdges = result.transitions.filter(edge => edge.count > 0);
  const unusedRefEdges = result.transitions.filter(edge => transitionKind(edge) === 'expectedOnly');
  const deviationEdges = result.findings?.observedOnly ?? result.transitions.filter(edge => edge.expected === false);
  const totalBreaches = states.reduce((sum, row) => sum + (row.breaches || 0), 0);

  let showUnusedRef = observedEdges.length === 0 && unusedRefEdges.length > 0;
  let currentLayout = 'hierarchical';
  let inspectToken = 0;

  const canvasHost = element('div', { class: 'machinery-canvas-host' });
  const inspector = element('aside', {
    class: 'machinery-canvas-inspector surface',
    'aria-label': '流程图检视面板',
  });

  const graph = createCanvasGraph(canvasHost, {
    layout: currentLayout,
    hierarchicalDirection: 'tb',
    compactPadding: true,
    avoidNodeOverlap: true,
    showEdgeLabels: 'always',
    ariaLabel: '实际与预期流程图',
    emptyText: '当前窗口暂无可展示的流程状态。',
    onSelectNode(node) {
      if (!node || node.data?.kind !== 'state') {
        onInspectState(null);
        renderOverview();
        return;
      }
      renderStateInspector(node.id);
    },
    onSelectEdge(edge) {
      onInspectState(null);
      if (!edge || !edge.data?.edge) {
        renderOverview();
        return;
      }
      renderEdgeInspector(edge.data.edge);
    },
  });
  registerGraph(graph);

  function syncData(animateFit = false) {
    const { nodes, edges } = buildProcessGraphData(result, showUnusedRef);
    graph.setData(nodes, edges, { fit: true, animateFit });
  }

  function makePill(text, cls = '') {
    return element('span', { class: 'machinery-canvas-pill' + (cls ? ' ' + cls : '') }, text);
  }

  function renderOverview() {
    inspectToken++;
    const conf = result.conformance ?? { conforming: 0, deviation: 0, unknown: 0 };
    const bottleneckList = (result.findings?.bottlenecks ?? []).slice(0, 5);
    const deviationList = deviationEdges.slice(0, 5);

    inspector.replaceChildren(...[
      element('div', { class: 'machinery-canvas-inspector-head' },
        element('div', {},
          element('h4', {}, '流程运行概览'),
          element('small', {}, '点击画布上的状态节点或转换连线查看详情'),
        ),
      ),
      element('div', { class: 'machinery-canvas-kv-grid' },
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '符合预期'), element('strong', { class: 'tone-ok' }, String(conf.conforming))),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '偏离实例'), element('strong', { class: conf.deviation > 0 ? 'tone-danger' : '' }, String(conf.deviation))),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, 'SLA 超标'), element('strong', { class: totalBreaches > 0 ? 'tone-danger' : '' }, totalBreaches + ' 次')),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '未触发参考边'), element('strong', {}, String(unusedRefEdges.length))),
      ),
      bottleneckList.length > 0 && element('div', { class: 'machinery-canvas-group' },
        element('div', { class: 'machinery-canvas-group-title' }, '重点瓶颈与 SLA 状态'),
        element('div', { class: 'machinery-canvas-chip-list' },
          bottleneckList.map(row => button(
            row.state + ' · P95 ' + duration(row.completedP95Ms) + (row.breaches > 0 ? ' · 超SLA ' + row.breaches : ''),
            () => {
              graph.setSelection({ nodeId: row.state });
              renderStateInspector(row.state);
            },
            row.breaches > 0 ? 'danger' : undefined,
          )),
        ),
      ),
      deviationList.length > 0 && element('div', { class: 'machinery-canvas-group' },
        element('div', { class: 'machinery-canvas-group-title' }, '检测到的偏离转换'),
        element('div', { class: 'machinery-canvas-chip-list' },
          deviationList.map(edge => button(
            edgeText(edge) + ' · ' + edge.count + ' 次',
            () => {
              graph.setSelection({ edgeId: edgeIdOf(edge) });
              renderEdgeInspector(edge);
            },
            'danger',
          )),
        ),
      ),
      element('div', { class: 'machinery-canvas-group' },
        element('div', { class: 'machinery-canvas-group-title' }, '状态快速定位'),
        element('div', { class: 'machinery-canvas-chip-list' },
          states.map(row => button(
            row.name + ' (' + row.current + ')',
            () => {
              graph.setSelection({ nodeId: row.name });
              renderStateInspector(row.name);
            },
          )),
        ),
      ),
    ].filter(Boolean));
  }

  function renderStateInspector(stateName) {
    const token = ++inspectToken;
    const row = stateByName.get(stateName);
    if (!row) {
      renderOverview();
      return;
    }
    onInspectState(stateName);

    const shown = nodeView.get(stateName);
    const metric = nodeMetric.get(stateName);
    const sla = formatSlaSeconds(row.dwellSeconds);
    const incoming = result.transitions.filter(edge => edge.to === stateName);
    const outgoing = result.transitions.filter(edge => edge.from === stateName);
    const matchingCases = result.cases.filter(item => item.current === stateName);
    const visitedCases = matchingCases.length
      ? matchingCases
      : result.cases.filter(item => item.states.includes(stateName));
    const relatedRules = (bindings?.items ?? []).filter(
      rule => rule.process.to === stateName || rule.process.from === stateName,
    );
    const refOutgoing = (result.reference?.transitions ?? []).filter(edge => edge.from === stateName && edge.action);

    const nextActionsHost = element('div', { class: 'machinery-canvas-group' });
    const renderStaticModelActions = () => {
      if (!refOutgoing.length) {
        nextActionsHost.replaceChildren(
          element('div', { class: 'machinery-canvas-group-title' }, '可用下游操作 (Action)'),
          element('p', { class: 'subtle' }, '该状态暂无模型绑定的下游 Action。'),
        );
        return;
      }
      const sampleCase = matchingCases[0] ?? null;
      nextActionsHost.replaceChildren(
        element('div', { class: 'machinery-canvas-group-title' }, '可用下游操作 (Action)'),
        element('div', { class: 'machinery-canvas-list' },
          refOutgoing.map(edge => element('div', { class: 'machinery-canvas-list-item' },
            element('div', {},
              element('strong', {}, edge.action),
              element('small', {}, '目标状态: ' + (edge.to ?? '结束')),
            ),
            sampleCase && button('查看操作', () => openActions(sampleCase.object, [edge.action])),
          )),
        ),
      );
    };

    renderStaticModelActions();
    const hasExecutableTransitions = (result.reference?.transitions ?? []).some(edge => edge.execution);
    if (!input.externalSource && hasExecutableTransitions && matchingCases[0]) {
      const sampleCase = matchingCases[0];
      nextActionsHost.replaceChildren(
        element('div', { class: 'machinery-canvas-group-title' }, '下一步可执行操作 (machinery_next_actions)'),
        element('p', { class: 'subtle' }, '正在检查实例 ' + sampleCase.object.id + ' 的可用操作…'),
      );
      service('machinery_next_actions', { object: sampleCase.object, process: input.type })
        .then(next => {
          if (token !== inspectToken) return;
          if (!next?.items?.length) {
            renderStaticModelActions();
            return;
          }
          nextActionsHost.replaceChildren(
            element('div', { class: 'machinery-canvas-group-title' }, '下一步可执行操作 · ' + sampleCase.object.id),
            element('div', { class: 'machinery-canvas-list' },
              next.items.map(action => element('div', { class: 'machinery-canvas-list-item' },
                element('div', {},
                  element('strong', {}, action.action + ' → ' + action.to),
                  element('small', {},
                    (availability[action.status] ?? action.status)
                    + (action.missing?.length ? ' · 缺少: ' + action.missing.join('、') : ''),
                  ),
                ),
                ['ready', 'needs_input'].includes(action.status)
                  && button('查看操作', () => openActions(sampleCase.object, [action.action], action.input)),
              )),
            ),
          );
        })
        .catch(() => {
          if (token === inspectToken) renderStaticModelActions();
        });
    }

    const healthBadge = row.breaches > 0
      ? makePill('SLA 超标 ' + row.breaches + ' 次', 'danger')
      : row.terminal
        ? makePill('终态', 'ok')
        : makePill('进行中 ' + row.current, 'accent');

    const renderTransitionChips = (title, list) => element('div', { class: 'machinery-canvas-group' },
      element('div', { class: 'machinery-canvas-group-title' }, title + ' (' + list.length + ')'),
      list.length
        ? element('div', { class: 'machinery-canvas-chip-list' },
          list.map(edge => {
            const kind = transitionKind(edge);
            const actionName = edge.action || Object.keys(edge.observedActions ?? {})[0];
            const label = edgeText(edge)
              + (actionName ? ' · ' + actionName : '')
              + ' (' + (kind === 'expectedOnly' ? '未触发' : edge.count + '次') + ')';
            return button(label, () => {
              if (kind === 'expectedOnly' && !showUnusedRef) {
                showUnusedRef = true;
                unusedToggleBtn.setAttribute('aria-pressed', 'true');
                unusedToggleBtn.classList.add('active');
                syncData(false);
              }
              graph.setSelection({ edgeId: edgeIdOf(edge) });
              renderEdgeInspector(edge);
            }, kind === 'deviation' ? 'danger' : undefined);
          }),
        )
        : element('p', { class: 'subtle' }, '无'),
    );

    inspector.replaceChildren(...[
      element('div', { class: 'machinery-canvas-inspector-head' },
        element('div', {},
          element('h4', {}, row.name),
          element('small', {}, '状态节点详情'),
        ),
        healthBadge,
      ),
      element('div', { class: 'machinery-canvas-kv-grid' },
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '当前处于'), element('strong', {}, String(row.current))),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '曾经到达'), element('strong', {}, String(row.ever))),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '历史 P50'), element('strong', {}, duration(row.historical.p50Ms))),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '历史 P95'), element('strong', {}, duration(row.historical.p95Ms))),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '当前最长停留'), element('strong', {}, duration(row.currentDuration.maxMs))),
        element('div', { class: 'machinery-canvas-kv' },
          element('span', {}, 'SLA 阈值 / 超标'),
          element('strong', { class: row.breaches > 0 ? 'tone-danger' : '' }, (sla ?? '未配置') + (sla ? ' / ' + row.breaches + ' 次' : '')),
        ),
        metric && metric.value != null && element('div', { class: 'machinery-canvas-kv full' },
          element('span', {}, metrics.node.label + '（' + metric.cases + ' 个一致实例）'),
          element('strong', {}, metricValue(metrics.node, metric.value)),
        ),
        view && element('div', { class: 'machinery-canvas-kv full' },
          element('span', {}, '当前视图值'),
          element('strong', {}, viewValue(view.kind, shown?.value)),
        ),
      ),
      renderTransitionChips('入边转换', incoming),
      renderTransitionChips('出边转换', outgoing),
      nextActionsHost,
      relatedRules.length > 0 && element('div', { class: 'machinery-canvas-group' },
        element('div', { class: 'machinery-canvas-group-title' }, '已绑定状态规则 (' + relatedRules.length + ')'),
        element('div', { class: 'machinery-canvas-list' },
          relatedRules.map(rule => element('div', { class: 'machinery-canvas-list-item' },
            element('div', {},
              element('strong', {}, rule.name),
              element('small', {},
                (rule.process.dwellSeconds ? '停留 ' + formatSlaSeconds(rule.process.dwellSeconds) + ' 后' : '进入时')
                + ' · ' + (rule.enabled ? '已启用' : '已停用'),
              ),
            ),
          )),
        ),
      ),
      element('div', { class: 'machinery-canvas-group' },
        element('div', { class: 'machinery-canvas-group-title' },
          (matchingCases.length ? '当前停留实例' : '曾经过该状态的实例') + ' (' + visitedCases.length + ')',
        ),
        visitedCases.length
          ? element('div', { class: 'machinery-canvas-list' },
            visitedCases.slice(0, 6).map(item => element('div', { class: 'machinery-canvas-list-item' },
              element('div', {},
                element('strong', {}, item.object.id),
                element('small', {}, (status[item.conformance] ?? item.conformance) + ' · ' + item.transitions + ' 次转换'),
              ),
              button('查看时间线', () => detail(item)),
            )),
          )
          : element('p', { class: 'subtle' }, '当前页暂无匹配实例。'),
      ),
      element('div', { class: 'machinery-canvas-inspector-actions' },
        button('按该状态筛选分析', () => selectState(stateName), 'primary'),
        button('定位瓶颈与实例表', () => onScrollToBreakdown(stateName)),
        button('返回概览', () => {
          graph.setSelection({});
          onInspectState(null);
          renderOverview();
        }, 'ghost'),
      ),
    ].filter(Boolean));
  }

  function renderEdgeInspector(edge) {
    inspectToken++;
    const kind = transitionKind(edge);
    const metric = edgeMetric.get(edgeText(edge));
    const observedActions = Object.entries(edge.observedActions ?? {}).map(([k, v]) => k + ' (' + v + ')');
    const observedSources = Object.entries(edge.observedSources ?? {}).map(([k, v]) => k + ' (' + v + ')');
    const pillClass = kind === 'deviation' ? 'danger' : kind === 'conforming' ? 'ok' : '';

    inspector.replaceChildren(...[
      element('div', { class: 'machinery-canvas-inspector-head' },
        element('div', {},
          element('h4', {}, edgeText(edge)),
          element('small', {}, '状态转换详情'),
        ),
        makePill(transitionKindLabel(kind), pillClass),
      ),
      element('div', { class: 'machinery-canvas-kv-grid' },
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '观察次数'), element('strong', {}, edge.count + ' 次')),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '涉及流程实例'), element('strong', {}, edge.cases + ' 个')),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '作为末次转换'), element('strong', {}, (edge.last ?? 0) + ' 个')),
        element('div', { class: 'machinery-canvas-kv' }, element('span', {}, '模型绑定操作'), element('strong', {}, edge.action ?? '—')),
        metric && metric.value != null && element('div', { class: 'machinery-canvas-kv full' },
          element('span', {}, metrics.edge.label),
          element('strong', {}, metricValue(metrics.edge, metric.value)),
        ),
      ),
      element('div', { class: 'machinery-canvas-group' },
        element('div', { class: 'machinery-canvas-group-title' }, '实际观察操作 (Action)'),
        element('p', { class: 'subtle' }, observedActions.length ? observedActions.join('、') : '—'),
      ),
      element('div', { class: 'machinery-canvas-group' },
        element('div', { class: 'machinery-canvas-group-title' }, '观察来源 (Source)'),
        element('p', { class: 'subtle' }, observedSources.length ? observedSources.join('、') : '—'),
      ),
      element('div', { class: 'machinery-canvas-inspector-actions' },
        button('按该转换筛选分析', () => selectEdge(edge), 'primary'),
        edge.from && button('查看源状态', () => {
          graph.setSelection({ nodeId: edge.from });
          renderStateInspector(edge.from);
        }),
        edge.to && button('查看目标状态', () => {
          graph.setSelection({ nodeId: edge.to });
          renderStateInspector(edge.to);
        }),
        button('返回概览', () => {
          graph.setSelection({});
          renderOverview();
        }, 'ghost'),
      ),
    ].filter(Boolean));
  }

  // Toolbar: summary pills + unused reference edge toggle + layout segmented control
  const unusedLabel = unusedRefEdges.length > 0
    ? '显示未触发参考边 (' + unusedRefEdges.length + ')'
    : '显示未触发参考边';
  const unusedToggleBtn = element('button', {
    type: 'button',
    class: 'pill-toggle' + (showUnusedRef ? ' active' : ''),
    'aria-pressed': String(showUnusedRef),
    onclick: () => {
      showUnusedRef = !showUnusedRef;
      unusedToggleBtn.setAttribute('aria-pressed', String(showUnusedRef));
      unusedToggleBtn.classList.toggle('active', showUnusedRef);
      syncData(true);
    },
  }, unusedLabel);

  const layoutSpecs = [
    ['hierarchical', '分层'],
    ['force', '力导向'],
    ['radial', '环形'],
  ];
  const layoutButtons = layoutSpecs.map(([mode, label]) => {
    const btn = element('button', {
      type: 'button',
      class: 'seg-btn' + (mode === currentLayout ? ' active' : ''),
      'aria-pressed': String(mode === currentLayout),
      onclick: () => {
        currentLayout = mode;
        for (const [m, b] of layoutButtons) {
          const active = m === currentLayout;
          b.classList.toggle('active', active);
          b.setAttribute('aria-pressed', String(active));
        }
        graph.setLayout(mode);
      },
    }, label);
    return [mode, btn];
  });

  const toolbar = element('div', { class: 'machinery-canvas-toolbar' },
    element('div', { class: 'machinery-canvas-summary' },
      element('span', { class: 'graph-toolbar-title' }, '实际与预期流程图'),
      makePill(states.length + ' 个状态'),
      makePill(observedEdges.length + ' 条实际转换', 'accent'),
      deviationEdges.length > 0 && makePill(deviationEdges.length + ' 条偏离', 'danger'),
      totalBreaches > 0 && makePill('SLA 超标 ' + totalBreaches + ' 次', 'danger'),
    ),
    element('div', { class: 'machinery-canvas-actions' },
      unusedToggleBtn,
      element('div', { class: 'segmented-control', role: 'group', 'aria-label': '流程图布局切换' },
        ...layoutButtons.map(([, btn]) => btn),
      ),
    ),
  );

  const legend = element('div', { class: 'machinery-canvas-legend' },
    element('span', { class: 'machinery-canvas-legend-item' },
      element('span', { class: 'machinery-canvas-swatch line conforming', 'aria-hidden': 'true' }), '符合预期转换',
    ),
    element('span', { class: 'machinery-canvas-legend-item' },
      element('span', { class: 'machinery-canvas-swatch line deviation', 'aria-hidden': 'true' }), '偏离 / 未定义转换',
    ),
    element('span', { class: 'machinery-canvas-legend-item' },
      element('span', { class: 'machinery-canvas-swatch line expected-only', 'aria-hidden': 'true' }), '未触发参考边',
    ),
    element('span', { class: 'machinery-canvas-legend-item' },
      element('span', { class: 'machinery-canvas-swatch bar breach', 'aria-hidden': 'true' }), 'SLA 超标状态',
    ),
    element('span', { class: 'machinery-canvas-legend-item' },
      element('span', { class: 'machinery-canvas-swatch bar terminal', 'aria-hidden': 'true' }), '终态',
    ),
    element('span', { class: 'graph-hint-text' }, '点击节点或连线查看详情 · 滚轮缩放 · 拖拽平移'),
  );

  const surfaceWrap = element('div', { class: 'machinery-canvas-surface surface' },
    toolbar,
    canvasHost,
    legend,
  );

  const shell = element('div', { class: 'machinery-canvas-shell section' },
    element('div', { class: 'machinery-canvas-layout' }, surfaceWrap, inspector),
    element('div', { class: 'toolbar' }, states.map(row =>
      button(row.name + ' · ' + row.current, () => selectState(row.name)))),
  );

  syncData(false);
  renderOverview();

  return shell;
}

/** Select several states (now in or ever in) or transitions (ever through or last), as Machinery's outputs do. */
function selectionPanel(result, element, button, select, choose) {
  const box = () => element('input', { type: 'checkbox' });
  const stateBoxes = result.states.map(row => [row.name, box()]);
  const edgeBoxes = result.transitions.map(edge => [{ from: edge.from, to: edge.to }, box()]);
  const stateMode = select([['current', '当前处于'], ['ever', '曾经处于']], 'current');
  const edgeMode = select([['through', '经过'], ['last', '最后一次转换']], 'through');
  const picked = boxes => boxes.filter(([, input]) => input.checked).map(([value]) => value);
  return element('div', { class: 'section' },
    element('div', { class: 'toolbar' }, ...stateBoxes.map(([name, input]) => element('label', {}, input, ' ' + name)), stateMode,
      button('按所选状态筛选', () => { const states = picked(stateBoxes); if (states.length) choose({ states, current: stateMode.value === 'current' }); })),
    element('div', { class: 'toolbar' }, ...edgeBoxes.map(([edge, input]) => element('label', {}, input, ' ' + edgeText(edge))), edgeMode,
      button('按所选转换筛选', () => { const edges = picked(edgeBoxes); if (edges.length) choose({ edges, edgeMode: edgeMode.value }); })));
}

export async function renderMachinery(body, ui) {
  const { element, button, field, select, table, modal, jsonInput, service, proposalDialog, inspectTask, openActions, openEvaluation } = ui;

  let activeGraph = null;
  const setActiveGraph = graph => {
    if (activeGraph && activeGraph !== graph) activeGraph.destroy();
    activeGraph = graph;
  };

  async function open() {
    const [processes, reviews, sets] = await Promise.all([
      service('machinery_processes'), service('machinery_reviews'), service('list_sets'),
    ]);
    const interests = element('div', { class: 'section' });
    await renderInterestList(ui, interests);
    if (!processes.items.length) {
      setActiveGraph(null);
      body.replaceChildren(element('h3', {}, '我的后台跟进'), interests, element('p', {}, '当前身份没有可读的过程日志。'));
      return;
    }
    const type = select(processes.items.map(item => [item.type, item.name]),
      processes.items.find(item => item.type === ui.preferredProcess)?.type ?? processes.items[0].type);
    const set = select([['', '所有可读实例'], ...sets.items.map(item => [item.id, item.name])], '');
    const today = new Date();
    const day = date => new Date(date.getTime() - date.getTimezoneOffset() * 60000).toISOString().slice(0, 10);
    const from = element('input', { type: 'date', value: day(new Date(today.getTime() - 7 * 86400000)) });
    const to = element('input', { type: 'date', value: day(today) });
    const externalSource = element('input', { placeholder: '留空使用 本体提交历史' });
    const minCases = element('input', { type: 'number', min: 1, value: 1 });
    const coverage = element('input', { type: 'number', min: 1, max: 100, value: 100 });
    const clocks = [['recordedAt', '记录时间'], ['observedAt', '来源观察时间']];
    const durationClock = select(clocks, 'recordedAt');
    const includeIdle = element('input', { type: 'checkbox', checked: true });
    const progress = element('div', { 'aria-live': 'polite' });
    const output = element('div', { class: 'section' });
    let generation = 0;
    const dayStart = date => new Date(date.replaceAll('-', '/') + ' 00:00:00');
    const dateRange = () => {
      const start = dayStart(from.value), end = dayStart(to.value);
      end.setDate(end.getDate() + 1);
      return { from: start.toISOString(), to: end.toISOString() };
    };

    async function render(input = { type: type.value, ...dateRange(),
      ...(set.value ? { setId: set.value } : {}), ...(externalSource.value ? { externalSource: externalSource.value } : {}), includeIdle: includeIdle.checked, durationClock: durationClock.value,
      mining: { minCases: Number(minCases.value), coveragePercent: Number(coverage.value) } }, loaded) {
      const id = ++generation;
      progress.textContent = '正在读取过程日志…';
      try {
        const [result, bindings] = await Promise.all([
          loaded ?? service('machinery_analysis', input), service('machinery_rule_bindings', { type: input.type }),
        ]);
        const fixed = { ...input, to: result.to };
        if (id !== generation) return;
        function detail(item) {
          return (async () => {
            const data = await service('machinery_analysis', {
              type: input.type, from: input.from, to: result.to, object: item.object, durationClock: result.durationClock,
              ...(input.externalSource ? { externalSource: input.externalSource } : {}),
            });
            const entry = data.cases[0];
            if (!entry) throw new Error('当前查询范围内没有可读的完整记录。');
            const current = input.externalSource ? null :
              await service('process_status', { type: input.type, object: item.object });
            const timeline = entry.timeline;
            const rows = timeline.map(event => [
              localTime(event.recordedAt), edgeText(event), event.action ?? '—', event.source ?? '—',
              event.taskId ? button('原任务', async () => inspectTask(event.taskId)) : '—',
            ]);
            const childButtons = (data.reference?.subprocesses ?? []).map(child => button(
              processes.items.find(process => process.type === child.process)?.name ?? child.process,
              async () => {
                document.querySelector('#editor').close();
                await render({ type: child.process, from: fixed.from, to: fixed.to, durationClock: result.durationClock,
                  focus: { parent: item.object, type: input.type, link: child.link } });
              },
            ));
            const transitions = data.reference?.transitions ?? [];
            const next = current && transitions.some(edge => edge.execution)
              ? await service('machinery_next_actions', { object: item.object, process: input.type })
              : null;
            const actions = transitions.filter(edge => edge.from === entry.current && edge.action && !edge.execution)
              .map(edge => edge.action);
            const candidates = next?.items.length ? element('section', {}, element('h4', {}, '下一步操作'), table(
              ['动作', '目标状态', '可用性', '缺少参数', ''],
              next.items.map(action => [
                action.action, action.to, availability[action.status], action.missing.join('、') || '—',
                ['ready', 'needs_input'].includes(action.status) ? button('查看操作', () => {
                  document.querySelector('#editor').close();
                  openActions(item.object, [action.action], action.input);
                }) : '—',
              ]),
            )) : null;
            modal('流程记录', element('div', { class: 'section' },
              element('p', {}, entry.states.join(' → ')),
              element('div', { class: 'toolbar' }, childButtons,
                actions.length && button('业务操作', async () => {
                  document.querySelector('#editor').close();
                  openActions(item.object, actions);
                })),

              candidates,
              current && button('查看或登记跟进', () => showObjectInterests(ui,
                processes.items.find(process => process.type === input.type), item.object)),
              current?.schedules?.length > 0 && element('section', {}, element('h4', {}, '该对象的后台操作'),
                table(['Action', '执行状态', '下次检查', '截止时间'], current.schedules.map(schedule => [
                  schedule.action, schedule.status, schedule.nextCheckAt ? localTime(schedule.nextCheckAt) : '—',
                  localTime(schedule.deadline),
                ]))),
              table(['记录时间', '状态变化', 'Action', '来源', '证据'], rows),
            ));
          })();
        }

        const pathTable = table(['实际路径', '流程实例', '样本覆盖'],
          result.paths.map(path => [path.states.join(' → ') || '无状态', path.count, path.partial ? '窗口内片段' : '自首次记录起']),
          index => render({ ...fixed, offset: 0, filter: { path: result.paths[index].id } }));
        const transitions = table(['状态转换', '次数', '流程实例', '预期流程', '模型关联操作', '实际操作', '观察来源'],
          result.transitions.map(edge => [edgeText(edge), edge.count, edge.cases,
            edge.expected === true ? '已定义' : edge.expected === false ? '新发现' : '未配置参考模型',
            edge.action ?? '—', Object.keys(edge.observedActions).join('、') || '—', Object.keys(edge.observedSources).join('、') || '—']),
          index => {
            const { from, to } = result.transitions[index];
            return render({ ...fixed, offset: 0, filter: { edge: { from, to } } });
          });
        const dwell = table(['状态', '曾到达', '当前', '历史 P50', '历史 P95', '当前最长', '超过目标'],
          result.states.map(row => [row.name, row.ever, row.current, duration(row.historical.p50Ms),
            duration(row.historical.p95Ms), duration(row.currentDuration.maxMs), row.dwellSeconds ? row.breaches : '—']),
          index => render({ ...fixed, offset: 0, filter: { state: result.states[index].name } }));
        const distribution = element('details', { class: 'section' }, element('summary', {}, '停留时长分布'),
          result.states.map(row => element('section', {},
            element('h4', {}, row.name),
            table(['时间区间', '已结束', '仍停留'], row.historical.distribution.map((bucket, index) => [
              duration(bucket.fromMs) + ' – ' + (bucket.toMs == null ? '以上' : duration(bucket.toMs)),
              bucket.count, row.currentDuration.distribution[index].count,
            ]), index => {
              const bucket = row.historical.distribution[index];
              return render({ ...fixed, offset: 0, filter: { duration: {
                state: row.name, minMs: bucket.fromMs,
                ...(bucket.toMs == null ? {} : { maxExclusiveMs: bucket.toMs }),
              } } });
            }),
          )));
        const bottlenecksHeading = element('h3', {}, '瓶颈排名');
        const bottlenecks = table(['瓶颈状态', '累计停留', '历史 P95', '当前最长', '超过目标'],
          result.findings.bottlenecks.map(row => [row.state, duration(row.totalMs),
            duration(row.completedP95Ms), duration(row.currentMaxMs), row.breaches]),
          index => render({ ...fixed, offset: 0, filter: { state: result.findings.bottlenecks[index].state } }));
        const casesHeading = element('h3', {}, '流程实例');
        const cases = table(['流程实例', '窗口末状态', '一致性', '状态转换'],
          result.cases.map(item => [item.object.id, item.current, status[item.conformance], item.transitions]),
          index => detail(result.cases[index]));

        const highlightStateRows = stateName => {
          const mark = (tbl, matcher) => {
            const rows = tbl.querySelectorAll('tbody tr');
            rows.forEach((tr, idx) => {
              tr.classList.toggle('machinery-canvas-row-match', Boolean(stateName) && matcher(idx));
            });
          };
          mark(bottlenecks, idx => result.findings.bottlenecks[idx]?.state === stateName);
          mark(dwell, idx => result.states[idx]?.name === stateName);
          mark(cases, idx => {
            const item = result.cases[idx];
            return Boolean(item && (item.current === stateName || item.states.includes(stateName)));
          });
        };

        const scrollToBreakdown = stateName => {
          highlightStateRows(stateName);
          const firstMatch = bottlenecks.querySelector('tbody tr.machinery-canvas-row-match')
            ?? cases.querySelector('tbody tr.machinery-canvas-row-match')
            ?? bottlenecksHeading
            ?? casesHeading;
          firstMatch?.scrollIntoView({ behavior: 'smooth', block: 'center' });
        };

        const author = button('编辑流程模型', async () => {
          const prior = result.reference ?? { states: [], transitions: [] };
          const editor = jsonInput({
            ...prior,
            states: [...prior.states, ...result.mined.states.map(({ name }) => ({ name }))],
            transitions: [...prior.transitions, ...result.mined.transitions.map(({ from, to }) => ({ from, to }))],
          });
          const comparison = element('p', { 'aria-live': 'polite' });
          modal('流程模型', element('div', { class: 'section' },
            field('预期状态、转换与子流程', editor),
            comparison,
            element('div', { class: 'toolbar' },
              button('对比已发生的路径', async () => {
                const projected = await service('machinery_analysis', { ...fixed, candidate: JSON.parse(editor.value) });
                const { baseline, candidate } = projected.comparison;
                comparison.textContent = '符合参考模型的实例数 ' + baseline.conforming + ' → ' + candidate.conforming
                  + '，偏离实例数 ' + baseline.deviation + ' → ' + candidate.deviation;
              }),
              button('保存到定义分支', async () => {
                const draft = await service('machinery_propose_model', { type: input.type, release: result.release,
                  name: '流程模型 ' + input.type, model: JSON.parse(editor.value), analysis: fixed });
                document.querySelector('#editor').close();
                await proposalDialog(draft);
              }, 'primary'),
            ),
          ));
        });
        const processStates = processes.items.find(process => process.type === input.type)?.states ?? [];
        const configureRule = button('配置状态规则', async () => {
          const { items } = await service('workflows');
          const workflows = items.filter(item => !item.kind);
          const name = element('input', { value: '状态规则 ' + input.type });
          const trigger = select(processStates, result.findings.bottlenecks[0]?.state ?? processStates[0]);
          const dwellSeconds = element('input', { type: 'number', min: 1, placeholder: '进入状态后立即触发' });
          const actionNames = ui.actions.map(action => [action.apiName, action.displayName ?? action.apiName]);
          const workflow = select(workflows.map(item => [item.id, item.name]), workflows[0]?.id);
          const action = select(actionNames, actionNames[0]?.[0]);
          const parameters = jsonInput({});
          const setDefaults = () => {
            const selected = ui.actions.find(item => item.apiName === action.value);
            const process = processes.items.find(item => item.type === input.type);
            parameters.value = JSON.stringify(Object.fromEntries(Object.entries(selected?.objectParameters ?? {})
              .filter(([, target]) => target === process?.objectType).map(([key]) => [key, { object: true }])), null, 2);
          };
          action.onchange = setDefaults;
          setDefaults();
          const editor = element('div');
          const message = element('input', { placeholder: '可选，例如：路线停留超过一小时' });
          const mode = select([['notify', '通知我'], ...(actionNames.length ? [['action', 'Action']] : []),
            ...(workflows.length ? [['workflow', 'Workflow']] : [])], 'notify');
          const showEffect = () => editor.replaceChildren(...(mode.value === 'action'
            ? [field('触发操作', action), field('参数绑定', parameters, '用 {"object":true} 引用当前实例，或用 {"property":"属性名"}、{"literal":值} 提供参数。')]
            : mode.value === 'notify' ? [field('通知内容', message, '送到“我的流程通知”，你的 PA 也能读取。停留规则只在实例到期时仍处于该状态才通知。')]
            : [field('触发流程', workflow)]));
          mode.onchange = showEffect;
          showEffect();
          const enabled = element('input', { type: 'checkbox' });
          modal('状态触发规则', element('div', { class: 'section' },
            field('名称', name), field('进入状态', trigger), field('停留秒数', dwellSeconds),
            field('执行方式', mode), editor, field('启用规则', enabled),
            button('保存规则', async () => {
              await service('save_rule', { name: name.value, enabled: enabled.checked,
                ...(mode.value === 'action' ? { effect: { action: action.value, input: JSON.parse(parameters.value) } }
                  : mode.value === 'notify' ? { notify: message.value ? { message: message.value } : {} } : { workflow: workflow.value }),
                process: { type: input.type, to: trigger.value,
                  ...(dwellSeconds.value ? { dwellSeconds: Number(dwellSeconds.value) } : {}) } });
              document.querySelector('#editor').close();
              await render(input);
            }, 'primary'),
          ));
        });
        const rulePanel = element('div');
        function renderBindings(page) {
          const rows = page.items.map(rule => [
            rule.name, (rule.process.from === null ? '开始' : rule.process.from ?? '任意') + ' → ' + (rule.process.to ?? '任意'),
            rule.process.dwellSeconds ? rule.process.dwellSeconds + ' 秒后' : '进入时',
            rule.effect.action ?? ('Workflow ' + rule.effect.workflow),
            rule.enabled ? '已启用' : '已停用',
            rule.error || (rule.latestRun ? rule.latestRun.state + ' · ' + localTime(rule.latestRun.updatedAt) : '无可见运行'),
          ]);
          rulePanel.replaceChildren(
            rows.length ? table(['规则', '触发转换', '时机', '执行效果', '状态', '本修订最近运行'], rows) : element('p', {}, '当前页没有可见的状态规则。'),
            ...(page.cursor ? [button('下一页规则', async () => renderBindings(await service('machinery_rule_bindings', { type: input.type, cursor: page.cursor })))] : []),
          );
        }
        renderBindings(bindings);
        progress.textContent = result.casesTotal + ' 个流程实例 · 耗时按'
          + (result.durationClock === 'observedAt' ? '来源观察时间' : '记录时间');
        const setName = element('input', { placeholder: '待复用实例名称' });
        const setMode = select([['static', '保存当前实例（静态）'], ['dynamic', '每次读取重新分析（动态）']], 'static');
        const saved = element('div', { role: 'status' });
        const viewBar = element('div', { class: 'toolbar' }, ...views.map(([kind, scope, label]) =>
          button(label, () => render({ ...fixed, view: { kind, scope } }), input.view?.kind === kind && input.view?.scope === scope ? 'primary' : undefined)),
          input.view && button('不用视图', () => { const { view: _view, ...rest } = fixed; return render(rest); }));

        setActiveGraph(null);
        const graphSection = processGraph({
          result,
          bindings,
          input,
          element,
          button,
          service,
          openActions,
          detail,
          selectState: name => render({ ...fixed, offset: 0, filter: { state: name, current: true } }),
          selectEdge: edge => render({ ...fixed, offset: 0, filter: { edge: { from: edge.from, to: edge.to } } }),
          onInspectState: highlightStateRows,
          onScrollToBreakdown: scrollToBreakdown,
          registerGraph: setActiveGraph,
        });

        output.replaceChildren(
          result.casesTotal > 0 && element('div', { class: 'toolbar' }, setName, setMode, button('保存匹配实例为对象集', async () => {
            const savedSet = await service('save_machinery_cases', { analysis: fixed, name: setName.value, requestId: crypto.randomUUID(), mode: setMode.value });
            saved.replaceChildren(element('span', {}, '对象集 ' + savedSet.id + ' 已保存。'),
              button('用对象集试跑', () => openEvaluation(savedSet.id)));
          }), saved),
          element('div', { class: 'toolbar' },
            (input.filter || input.focus) && button('清除筛选', () => render()),
            ...Object.entries(result.conformance).map(([key, count]) =>
              button(status[key] + ' ' + count, () => render({ ...fixed, offset: 0, filter: { conformance: key } }))),
            author, processStates.length > 0 && configureRule,
          ),
          element('h3', {}, '流程图'), viewBar,
          graphSection,
          selectionPanel(result, element, button, select, filter => render({ ...fixed, offset: 0, filter })),
          element('h3', {}, '实际路径'), pathTable,
          bottlenecksHeading, bottlenecks,
          element('h3', {}, '状态停留'), dwell, distribution,
          element('h3', {}, '转换与预期流程'), transitions,
          element('h3', {}, '我的状态触发规则'), rulePanel,
          casesHeading, cases,
          element('div', { class: 'toolbar' },
            !!input.offset && button('上一页', () => render({ ...fixed, offset: Math.max(input.offset - 25, 0) })),
            result.nextOffset !== null && button('下一页', () => render({ ...fixed, offset: result.nextOffset })),
          ),
        );
      } catch (error) {
        if (id === generation) {
          setActiveGraph(null);
          progress.textContent = '';
          output.replaceChildren();
        }
        throw error;
      }
    }
    const reviewPanel = element('div', { class: 'section' });
    function showReviews() {
      reviewPanel.replaceChildren(element('h3', {}, '定期复盘'),
        element('div', { class: 'toolbar' }, button('配置复盘', () => editReview())),
        ...reviews.items.map(review => element('div', { class: 'toolbar' },
          element('span', {}, review.name + ' · 每 ' + review.periodDays + ' 天'),
          element('span', {}, review.enabled ? '已启用' : '已暂停'),
          review.status === 'stale' && element('span', {}, review.enabled ? '发布已更新，等待刷新分析' : '发布已更新，请立即复盘'),
          review.status === 'failed' && element('span', {}, '复盘失败，请检查权限和配置后重试'),
          review.status === 'pending' && element('span', {}, '尚未完成复盘'),
          review.checkpoint && review.status === 'ready' && button('查看上次复盘', async () => {
            const report = await service('machinery_review', { id: review.id });
            await render({ type: review.type, from: report.from, to: report.to, includeIdle: false,
              mining: { minCases: review.minCases }, durationClock: review.durationClock }, report);
          }),
          button('立即复盘', async () => {
            const report = await service('run_machinery_review', { id: review.id });
            review.checkpoint = { from: report.from, to: report.to };
            review.status = 'ready';
            review.error = null;
            showReviews();
            await render({ type: review.type, from: report.from, to: report.to, includeIdle: false,
              mining: { minCases: review.minCases }, durationClock: review.durationClock }, report);
          }),
          button('编辑', () => editReview(review)),
          review.error && element('span', {}, '上次复盘失败'),
        )));
    }

    function editReview(prior) {
      const name = element('input', { value: prior?.name ?? '每周流程复盘', maxlength: 200 });
      const process = select(processes.items.map(item => [item.type, item.name]), prior?.type ?? type.value);
      const days = element('input', { type: 'number', min: 1, max: 90, value: prior?.periodDays ?? 7 });
      const minimum = element('input', { type: 'number', min: 1, value: prior?.minCases ?? 2 });
      const clock = select(clocks, prior?.durationClock ?? 'recordedAt');
      const enabled = element('input', { type: 'checkbox', checked: prior?.enabled ?? false });
      modal('定期复盘', element('div', { class: 'section' }, field('名称', name), field('流程', process),
        field('间隔天数', days), field('耗时依据', clock), field('挖掘所需最少实例', minimum), field('启用定期复盘', enabled),
        button('保存', async () => {
          const result = await service('save_machinery_review', {
            ...(prior ? { id: prior.id, revision: prior.revision } : {}), name: name.value,
            type: process.value, periodDays: Number(days.value), minCases: Number(minimum.value),
            durationClock: clock.value, enabled: enabled.checked,
          });
          if (prior) reviews.items.splice(reviews.items.indexOf(prior), 1, result);
          else reviews.items.push(result);
          document.querySelector('#editor').close();
          showReviews();
        }, 'primary')));
    }
    showReviews();
    const liveProcess = select(processes.items.map(process => [process.type, process.name]), type.value);
    const originalId = element('input', { placeholder: '输入原对象 ID' });
    const inspectInterest = button('查看或登记跟进', async () => {
      const process = processes.items.find(item => item.type === liveProcess.value);
      const id = originalId.value.trim();
      if (!id) throw new Error('请输入原对象 ID。');
      await showObjectInterests(ui, process, { type: process.objectType, id });
    });
    const inbox = element('div', { class: 'section' });
    async function showNotifications(cursor) {
      const page = await service('process_notifications', { ...(cursor ? { cursor } : {}) });
      inbox.replaceChildren(page.items.length ? table(['时间', '对象', '进入状态', '内容', ''], page.items.map(item => [
        localTime(item.deliveredAt), item.object.type + ' ' + item.object.id,
        (item.process.from ? item.process.from + ' → ' : '') + item.process.to + (item.process.dwellSeconds ? '（停留 ' + duration(item.process.dwellSeconds * 1000) + '）' : ''),
        item.message ?? '—',
        item.readAt ? '已读' : button('标为已读', async () => { await service('read_process_notification', { id: item.id }); await showNotifications(cursor); }),
      ])) : element('p', {}, '还没有流程通知。'),
      page.cursor && button('更早的通知', () => showNotifications(page.cursor)));
    }
    await showNotifications();
    body.replaceChildren(element('h3', {}, '我的后台跟进'), interests, element('h3', {}, '我的流程通知'), inbox,
      element('div', { class: 'toolbar' }, field('原对象流程', liveProcess), field('原对象 ID', originalId), inspectInterest),
      element('div', { class: 'toolbar' },
        field('流程', type), field('对象集', set), field('外部历史来源', externalSource), field('起始日期', from), field('结束日期', to),
        field('挖掘所需最少实例', minCases), field('挖掘覆盖率（%）', coverage),
        field('耗时依据', durationClock), field('包含窗口内无转换的实例', includeIdle), button('分析流程', () => render(), 'primary')),
      reviewPanel, progress, output);
    await render();
  }
  await open();
}
