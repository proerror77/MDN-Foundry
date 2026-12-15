import { mountWorkshopWidget } from './widget-host.js';
import { syncStateLabel, syncTime } from './sync-status.js';
import { createVirtualTable } from './perf-cache.js';
import {
  extractObjectTitle,
  formatCellValue,
  renderObjectIdentity,
  renderSyncPill,
} from './format.js';

export function schemaHasProperty(schema, name) {
  if (!schema || typeof schema !== 'object') return false;
  if (schema.properties && typeof schema.properties === 'object' && Object.hasOwn(schema.properties, name)) {
    return true;
  }
  const variants = schema.oneOf ?? schema.anyOf;
  return Array.isArray(variants) && variants.some((choice) => schemaHasProperty(choice, name));
}

function resolveActionObjectInputs(action) {
  if (!action || typeof action !== 'object') return [];
  if (Array.isArray(action.objectInputs)) return action.objectInputs;
  if (Array.isArray(action.object_inputs)) return action.object_inputs;
  return [];
}

function resolveViewObjectType(view) {
  if (!view || typeof view !== 'object') return '';
  return view.objectType ?? view.object_type ?? '';
}

export function buildActionInitial(action, object) {
  if (!object?.ref || !action || typeof action !== 'object') return {};
  const objectInputs = resolveActionObjectInputs(action);
  const initial = Object.fromEntries(objectInputs.map((name) => [name, object.ref]));
  if (
    objectInputs.length > 0 &&
    object.revision != null &&
    schemaHasProperty(action.parameters, 'expectedRevision') &&
    !Object.hasOwn(initial, 'expectedRevision')
  ) {
    initial.expectedRevision = object.revision;
  }
  return initial;
}

export function classifySolutionViews(views = []) {
  const safeViews = Array.isArray(views) ? views.filter((v) => v && typeof v === 'object') : [];
  const metrics = [];
  const worklists = [];
  const standaloneActions = [];
  const details = [];
  const objectActions = [];

  for (const view of safeViews) {
    if (view.kind === 'metric') {
      metrics.push(view);
    } else if (view.kind === 'list' || view.kind === 'approval_queue') {
      worklists.push(view);
    } else if (view.kind === 'detail') {
      details.push(view);
    } else if (view.kind === 'action_form') {
      const inputs = resolveActionObjectInputs(view.action);
      if (inputs.length === 0) standaloneActions.push(view);
      else objectActions.push(view);
    } else {
      worklists.push(view);
    }
  }

  const primaryTabs = [...worklists, ...standaloneActions];
  return {
    metrics,
    worklists,
    standaloneActions,
    details,
    objectActions,
    primaryTabs: primaryTabs.length ? primaryTabs : [...safeViews],
  };
}

export function pickDefaultView(views = []) {
  const { worklists, primaryTabs } = classifySolutionViews(views);
  return worklists[0] ?? primaryTabs[0] ?? views[0] ?? null;
}

function whereMatches(a = {}, b = {}) {
  const entriesA = Object.entries(a ?? {});
  const entriesB = Object.entries(b ?? {});
  if (entriesA.length !== entriesB.length) return false;
  return entriesA.every(([k, v]) => Object.hasOwn(b ?? {}, k) && b[k] === v);
}

export function findTargetViewForMetric(metricView, views = []) {
  const { worklists } = classifySolutionViews(views);
  const metricOt = resolveViewObjectType(metricView);
  const sameType = worklists.filter((v) => resolveViewObjectType(v) === metricOt);
  if (!sameType.length) return null;
  const exactWhere = sameType.find((v) => whereMatches(v.where, metricView.where));
  return exactWhere ?? sameType[0];
}

function isWideValue(value, key = '') {
  if (value == null) return false;
  if (typeof value === 'object') return true;
  if (/summary|description|note|content|body|detail|reason|title/i.test(key)) return true;
  if (typeof value === 'string') {
    let units = 0;
    for (const ch of value) units += ch.charCodeAt(0) > 127 ? 2 : 1;
    return units > 28;
  }
  return false;
}

function summarizeSolution(views = []) {
  const { metrics, worklists, standaloneActions, objectActions } = classifySolutionViews(views);
  const lists = worklists.filter((v) => v.kind === 'list').length;
  const approvals = worklists.filter((v) => v.kind === 'approval_queue').length;
  const actions = standaloneActions.length + objectActions.length;
  return { metrics: metrics.length, lists, approvals, actions, worklists };
}

export function buildPreviewInstallation(previewSpec) {
  if (!previewSpec || typeof previewSpec !== 'object') return null;
  const previewActions = previewSpec.previewActions ?? previewSpec.preview_actions ?? {};
  const views = (Array.isArray(previewSpec.views) ? previewSpec.views : [])
    .filter((v) => v && typeof v === 'object')
    .map((v) => {
      const actionKey = typeof v.action === 'string' ? v.action : v.action?.name;
      const previewAct = actionKey ? previewActions[actionKey] : null;
      return {
        id: v.id,
        title: v.title,
        kind: v.kind,
        objectType: v.objectType ?? v.object_type ?? previewSpec.objectType ?? previewSpec.object_type ?? '',
        columns: Array.isArray(v.columns) ? v.columns : Array.isArray(previewSpec.columns) ? previewSpec.columns : [],
        where: v.where ?? {},
        action: previewAct
          ? {
              name: previewAct.name ?? actionKey,
              parameters: previewAct.parameters ?? { type: 'object', properties: {} },
              objectInputs: resolveActionObjectInputs(previewAct),
            }
          : actionKey
            ? {
                name: actionKey,
                parameters: v.action?.parameters ?? { type: 'object', properties: {} },
                objectInputs: resolveActionObjectInputs(v.action),
              }
            : undefined,
      };
    });
  return {
    id: `aifde-preview:${previewSpec.id || 'draft'}`,
    solution: previewSpec.id || 'workshop-preview',
    title: previewSpec.title || previewSpec.id || 'Workshop 视图预览',
    version: `${previewSpec.version || '1.0.0'}-preview`,
    views,
    filters: Array.isArray(previewSpec.filters) ? previewSpec.filters : [],
    isAiFdePreview: true,
  };
}

// Installed applications always operate on the selected live owner/organization.
export async function renderSolutionViews(container, ctx) {
  const {
    element,
    button,
    heading,
    surface,
    empty,
    notice,
    service,
    request,
    jsonSchemaForm,
    ontology,
    organization,
    installationId,
    previewSpec,
    onExitPreview,
    onSelectObject,
  } = ctx;

  const items = previewSpec ? [] : ((await service('installed_solution_views'))?.items ?? []);

  const home = () => {
    container.replaceChildren(
      heading('业务应用', '选择已安装的业务应用，查看实时指标、处理工作列表并执行受治理操作。'),
      items.length
        ? element(
            'div',
            { class: 'app-grid' },
            items.map((item) => {
              const itemViews = Array.isArray(item?.views) ? item.views : [];
              const stats = summarizeSolution(itemViews);
              const previewTitles = stats.worklists.slice(0, 3).map((v) => v.title);
              return element(
                'article',
                { class: 'app-card' },
                element(
                  'div',
                  { class: 'app-card-head' },
                  element('h2', { class: 'app-card-title' }, item.title || item.solution),
                  element('span', { class: 'badge' }, `v${item.version}`),
                ),
                item.description && element('p', { class: 'subtle' }, item.description),
                element(
                  'div',
                  { class: 'app-card-stats' },
                  stats.metrics > 0 && element('span', { class: 'app-stat-chip' }, `${stats.metrics} 指标`),
                  stats.lists > 0 && element('span', { class: 'app-stat-chip' }, `${stats.lists} 列表`),
                  stats.approvals > 0 && element('span', { class: 'app-stat-chip' }, `${stats.approvals} 审批队列`),
                  stats.actions > 0 && element('span', { class: 'app-stat-chip' }, `${stats.actions} 操作`),
                ),
                previewTitles.length > 0 &&
                  element('div', { class: 'app-card-views' }, `主要工作区：${previewTitles.join(' · ')}`),
                element(
                  'div',
                  { class: 'app-card-footer' },
                  element('span', { class: 'subtle' }, `共 ${itemViews.length} 个已授权视图`),
                  button('打开应用', () => open(item), 'primary'),
                ),
              );
            }),
          )
        : surface(empty('当前作用域没有可用的业务应用。')),
    );
  };

  const scope = { ontology, ...(organization ? { organization } : {}) };
  const liveQuery = (query, opts = {}) => request('/ontology/query', { ...scope, query }, opts);

  async function open(installation) {
    const readOnlyPreview = Boolean(installation.isAiFdePreview);
    const classified = classifySolutionViews(installation.views);
    const previewBanner = readOnlyPreview
      ? element(
          'div',
          {
            class: 'aifde-workshop-preview-banner',
            'data-testid': 'aifde-workshop-preview-banner',
            role: 'status',
          },
          element(
            'div',
            { class: 'aifde-workshop-preview-banner-left' },
            element('span', { class: 'aifde-workshop-preview-pill' }, 'AI FDE 只读预览 · 未安装'),
            element(
              'span',
              { class: 'aifde-workshop-preview-text' },
              '正在使用真实本体记录实时只读渲染此 Workshop 视图，未写入已安装业务应用（installed_solution_views 零变更）。',
            ),
          ),
          (() => {
            const exitBtn = button(
              '退出预览',
              () => {
                if (typeof onExitPreview === 'function') {
                  void onExitPreview();
                } else {
                  home();
                }
              },
              'aifde-btn-sm',
            );
            exitBtn.dataset.testid = 'aifde-workshop-exit-preview-btn';
            return exitBtn;
          })(),
        )
      : null;
    const kpiStrip = classified.metrics.length
      ? element('section', { class: 'kpi-strip', 'aria-label': '关键指标' })
      : null;
    const nav = element('div', { class: 'workshop-tabs' });
    const receipt = element('div', { class: 'workshop-receipt', role: 'status' });
    const content = element('div');

    const appSwitcherBar =
      !readOnlyPreview && items.length > 0
        ? element(
            'div',
            { class: 'app-switcher-bar', 'data-testid': 'workshop-app-switcher', role: 'navigation', 'aria-label': '已安装业务应用切换' },
            element(
              'div',
              { class: 'app-pills' },
              items.map((item) => {
                const count = Array.isArray(item?.views) ? item.views.length : 0;
                const isActive = item.id === installation.id;
                const pill = button(
                  '',
                  () => {
                    if (!isActive) return open(item);
                  },
                  `app-pill${isActive ? ' active' : ''}`,
                );
                pill.type = 'button';
                pill.setAttribute('aria-current', isActive ? 'page' : 'false');
                pill.replaceChildren(
                  element('span', {}, item.title || item.solution),
                  element('span', { class: 'app-pill-meta' }, `v${item.version} · ${count} 视图`),
                );
                return pill;
              }),
            ),
            element(
              'div',
              { class: 'app-switcher-right' },
              element(
                'span',
                { class: 'status-pill tone-success' },
                element('span', { class: 'status-dot', 'aria-hidden': 'true' }),
                'Workshop 实时应用',
              ),
              button('应用列表', home, 'btn-compact'),
            ),
          )
        : null;

    const appSummaryText = readOnlyPreview
      ? `只读预览 ${installation.version} · ${classified.worklists.length} 个工作列表 · ${classified.metrics.length} 项实时指标`
      : installation.description
        ? `${installation.description} · v${installation.version} · ${classified.worklists.length} 个工作列表 · ${classified.metrics.length} 项实时指标`
        : `版本 ${installation.version} · ${classified.worklists.length} 个工作列表 · ${classified.metrics.length} 项实时指标`;

    const appHeader = heading(
      installation.title || installation.solution,
      appSummaryText,
      readOnlyPreview ? null : (!appSwitcherBar ? button('应用列表', home) : null),
    );
    const appTitleNode = appHeader.querySelector('h1');
    if (appTitleNode && installation.version) {
      appTitleNode.append(element('span', { class: 'badge' }, `v${installation.version}`));
    }

    container.replaceChildren(
      ...[
        previewBanner,
        appSwitcherBar,
        appHeader,
        kpiStrip,
        nav,
        receipt,
        content,
      ].filter(Boolean),
    );

    const kpiValueNodes = new Map();
    const kpiButtons = new Map();
    let kpiGeneration = 0;

    async function refreshMetrics() {
      if (!kpiStrip || !kpiStrip.isConnected) return;
      const gen = ++kpiGeneration;
      await Promise.all(
        classified.metrics.map(async (metricView) => {
          try {
            const metric = await service('aggregate_set', {
              set: { op: 'query', query: { type: metricView.objectType, where: metricView.where ?? {} } },
              metrics: { total: { op: 'count' } },
            });
            if (!kpiStrip.isConnected || gen !== kpiGeneration) return;
            const node = kpiValueNodes.get(metricView.id);
            if (node) node.textContent = String(metric.count);
          } catch {
            if (!kpiStrip.isConnected || gen !== kpiGeneration) return;
            const node = kpiValueNodes.get(metricView.id);
            if (node) node.textContent = '—';
          }
        }),
      );
    }

    let activeViewId = null;

    if (kpiStrip) {
      const distinctTypes = new Set(classified.metrics.map((m) => m.objectType));
      for (const metricView of classified.metrics) {
        const valueEl = element('p', { class: 'kpi-value' }, '—');
        kpiValueNodes.set(metricView.id, valueEl);
        const card = button(
          '',
          async () => {
            const target = findTargetViewForMetric(metricView, installation.views);
            if (target) {
              if (activeViewId === target.id) {
                await refreshMetrics();
              } else {
                await show(target);
              }
            } else {
              await show(metricView);
            }
          },
          'kpi-card',
        );
        card.type = 'button';
        card.dataset.metricId = metricView.id;
        card.replaceChildren(
          element(
            'div',
            { class: 'kpi-head' },
            element('span', { class: 'kpi-label' }, metricView.title),
            distinctTypes.size > 1 && element('span', { class: 'kpi-meta' }, metricView.objectType),
          ),
          valueEl,
        );
        kpiButtons.set(metricView.id, card);
        kpiStrip.append(card);
      }
    }

    const matches = (object, view) =>
      object?.ref?.type === resolveViewObjectType(view) &&
      Object.entries(view?.where ?? {}).every(
        ([name, value]) => Boolean(object.properties) && Object.hasOwn(object.properties, name) && object.properties[name] === value,
      );

    function actionForm(view, object, target, refresh) {
      const rawAction = view?.action;
      const action =
        typeof rawAction === 'string' && rawAction.trim()
          ? { name: rawAction.trim(), parameters: { type: 'object', properties: {} }, objectInputs: [] }
          : rawAction && typeof rawAction === 'object'
            ? rawAction
            : null;
      if (!action || !action.name) {
        target.replaceChildren(surface(empty('该视图未配置可执行的操作定义。')));
        return;
      }
      const initial = buildActionInitial(action, object);
      let form;
      try {
        form = jsonSchemaForm(action.parameters ?? { type: 'object', properties: {} }, initial);
      } catch (err) {
        target.replaceChildren(surface(empty(`操作表单初始化失败：${err?.message || '参数 Schema 无效'}`)));
        return;
      }
      let requestId = crypto.randomUUID();
      let previousInput;
      const submit = button(
        readOnlyPreview ? '只读预览中已禁用提交' : '提交操作',
        async () => {
          if (readOnlyPreview) {
            notice?.('当前为 AI FDE 只读预览模式，请通过四眼提案审批落地后再执行操作。');
            return;
          }
          if (!target.isConnected) return;
          const input = form.read();
          const fingerprint = JSON.stringify(input) ?? '{}';
          if (previousInput !== undefined && previousInput !== fingerprint) requestId = crypto.randomUUID();
          previousInput = fingerprint;
          const result = await request('/ontology/actions', { ...scope, action: action.name, input, requestId });
          target.replaceChildren();
          receipt.replaceChildren(
            surface(
              element('p', {}, '操作已提交 · ' + action.name),
              element('small', {}, '回执 ' + requestId),
              result?.type && result?.id && element('p', {}, result.type + ' · ' + result.id),
            ),
          );
          if (receipt.isConnected) await refresh();
        },
        'primary',
      );
      if (readOnlyPreview) {
        submit.disabled = true;
      }
      const closeBtn = button('收起', () => target.replaceChildren(), 'ghost');
      closeBtn.type = 'button';
      target.replaceChildren(
        surface(
          element(
            'div',
            { class: 'action-drawer' },
            element('div', { class: 'action-drawer-head' }, element('h3', {}, view.title), closeBtn),
            form.node,
            element('div', { class: 'actions' }, submit),
          ),
        ),
      );
    }

    function updateActiveIndicators(view) {
      activeViewId = view.id;
      for (const item of nav.children) {
        item.setAttribute('aria-pressed', String(item.dataset.id === view.id));
      }
      for (const metricView of classified.metrics) {
        const card = kpiButtons.get(metricView.id);
        if (!card) continue;
        const isLinked =
          metricView.id === view.id ||
          (metricView.objectType === view.objectType && whereMatches(metricView.where, view.where));
        card.classList.toggle('active', isLinked);
      }
    }

    async function show(view) {
      updateActiveIndicators(view);
      const section = element('section', { class: 'section' });
      content.replaceChildren(section);

      const query = { type: view.objectType, where: view.where ?? {} };
      const countBadge = element('span', { class: 'badge', hidden: true });
      const searchInput = element('input', {
        type: 'search',
        class: 'workshop-search',
        placeholder: '筛选当前列表…',
        'aria-label': '筛选当前列表',
      });
      const freshness = element('span', { role: 'status', 'aria-live': 'polite', class: 'freshness-meta' });
      const refreshBtn = button('刷新数据', () => updateFreshness(true));
      const isSplitView = view.kind !== 'metric' && !(view.kind === 'action_form' && resolveActionObjectInputs(view.action).length === 0);

      const viewBar = element(
        'div',
        { class: 'workshop-view-bar' },
        element('div', { class: 'workshop-view-title' }, element('h2', {}, view.title), countBadge),
        element(
          'div',
          { class: 'workshop-view-controls' },
          isSplitView && searchInput,
          freshness,
          refreshBtn,
        ),
      );

      const results = element('div', { class: 'workshop-list-pane' });
      const detail = element('div');
      const actions = element('div');
      const inspectorPane = element('aside', { class: 'workshop-inspector', 'aria-label': '对象检视器' }, detail, actions);

      const activeFilterValues = new Map();
      const previewFilters =
        readOnlyPreview && Array.isArray(installation.filters) && installation.filters.length && isSplitView
          ? installation.filters
          : [];
      const filterChipsBar = previewFilters.length
        ? element('div', { class: 'aifde-workshop-filter-bar', 'data-testid': 'aifde-workshop-filters' })
        : null;

      if (isSplitView) {
        section.append(...[viewBar, filterChipsBar, element('div', { class: 'workshop-split' }, results, inspectorPane)].filter(Boolean));
      } else {
        section.append(viewBar, results, detail, actions);
      }

      let selection = 0;
      let selectedRefKey = null;
      let autoSelectAllowed = true;
      let currentItems = [];
      let rowElements = new Map();
      let activeVirtualTable = null;
      const widget = view.kind === 'widget' && !readOnlyPreview && view.widget
        ? mountWorkshopWidget(results, ctx.widgets, view, ref => inspect(ref).catch(error => notice(error.message, true)))
        : null;


      const installViews = Array.isArray(installation.views) ? installation.views : [];
      const relatedActionsCount = installViews.filter(
        (other) => other?.action && resolveViewObjectType(other) === resolveViewObjectType(view),
      ).length;

      function renderInspectorPrompt() {
        if (!isSplitView) {
          detail.replaceChildren();
          return;
        }
        detail.replaceChildren(
          surface(
            element(
              'div',
              { class: 'inspector-empty' },
              element('strong', {}, '对象检视面板'),
              element(
                'span',
                {},
                relatedActionsCount > 0
                  ? `点击左侧任意记录查看结构化属性，并可执行 ${relatedActionsCount} 项上下文操作。`
                  : '点击左侧任意记录以查看完整属性详情。',
              ),
            ),
          ),
        );
      }

      function highlightSelectedRow() {
        if (activeVirtualTable) {
          activeVirtualTable.setSelected({ key: selectedRefKey });
          return;
        }
        for (const [key, tr] of rowElements) {
          const selected = key === selectedRefKey;
          tr.classList.toggle('selected', selected);
          tr.setAttribute('aria-selected', String(selected));
        }
      }

      async function inspect(ref) {
        const generation = ++selection;
        widget?.select(ref);
        selectedRefKey = `${ref.type}:${ref.id}`;
        highlightSelectedRow();
        const object = await service('read_object', { object: ref });
        if (!detail.isConnected || generation !== selection) return;
        if (!matches(object, view)) {
          selectedRefKey = null;
          await refresh();
          return;
        }
        onSelectObject?.(object);
        const related = installViews.find((other) => other?.kind === 'detail' && matches(object, other));
        const display = ['widget', 'list', 'approval_queue'].includes(view.kind) ? (related ?? view) : view;
        const propColumns =
          Array.isArray(display.columns) && display.columns.length > 0
            ? display.columns
            : Object.keys(object.properties ?? {});
        const commands = installViews.filter(
          (other) =>
            other?.action &&
            matches(object, other) &&
            !(other.id === view.id && ['action_form', 'approval_queue'].includes(view.kind)),
        );
        const titleInfo = extractObjectTitle(object);

        detail.replaceChildren(
          surface(
            element(
              'div',
              { class: 'inspector-card' },
              element(
                'div',
                { class: 'inspector-header' },
                element('h3', {}, `${display.title} · ${object.ref.id}`),
                titleInfo &&
                  titleInfo.text !== object.ref.id &&
                  element('div', { class: 'inspector-subtitle' }, titleInfo.text),
                element(
                  'div',
                  { class: 'inspector-meta-row' },
                  object.revision != null &&
                    element('p', { class: 'inspector-rev' }, `${object.ref.type} · 修订 ${object.revision}`),
                ),
                commands.length > 0 &&
                  element(
                    'div',
                    { class: 'inspector-actions' },
                    commands.map((candidate, idx) => {
                      const actBtn = button(
                        readOnlyPreview ? `${candidate.title}（预览只读）` : candidate.title,
                        () => {
                          if (readOnlyPreview) {
                            notice?.('AI FDE 只读预览模式下不执行写操作，请审批落地后使用。');
                            return;
                          }
                          actionForm(candidate, object, actions, refresh);
                        },
                        idx === 0 ? 'primary' : '',
                      );
                      if (readOnlyPreview) {
                        actBtn.disabled = true;
                        actBtn.title = 'AI FDE 只读预览模式已禁用写操作';
                      }
                      return actBtn;
                    }),
                  ),
              ),
              element(
                'dl',
                { class: 'inspector-props' },
                propColumns.map((column) => {
                  const raw = object.properties?.[column];
                  return element(
                    'div',
                    { class: `inspector-prop${isWideValue(raw, column) ? ' wide' : ''}` },
                    element('dt', {}, column),
                    element('dd', {}, formatCellValue(element, raw, { key: column })),
                  );
                }),
              ),
            ),
          ),
        );

        actions.replaceChildren();
        if (view.action && (view.kind === 'action_form' || view.kind === 'approval_queue')) {
          actionForm(view, object, actions, refresh);
        }
      }

      function renderPreviewFilterChips() {
        if (!filterChipsBar) return;
        const nodes = [];
        for (const flt of previewFilters) {
          const vals = Array.isArray(flt.values) && flt.values.length
            ? flt.values
            : [...new Set(currentItems.map((obj) => obj.properties?.[flt.property]).filter((v) => v != null))].slice(0, 6);
          if (!vals.length) continue;
          const selected = activeFilterValues.get(flt.property);
          const group = element(
            'div',
            { class: 'aifde-workshop-filter-group' },
            element('span', { class: 'aifde-workshop-filter-label' }, `${flt.label || flt.property}：`),
            (() => {
              const allBtn = button(
                '全部',
                () => {
                  activeFilterValues.delete(flt.property);
                  renderPreviewFilterChips();
                  renderFilteredTable(currentCursor, pageToken);
                },
                `aifde-btn-sm${selected === undefined ? ' primary' : ''}`,
              );
              return allBtn;
            })(),
            ...vals.map((val) =>
              button(
                String(val),
                () => {
                  activeFilterValues.set(flt.property, val);
                  renderPreviewFilterChips();
                  renderFilteredTable(currentCursor, pageToken);
                },
                `aifde-btn-sm${selected === val ? ' primary' : ''}`,
              ),
            ),
          );
          nodes.push(group);
        }
        filterChipsBar.replaceChildren(...nodes);
      }

      function renderFilteredTable(cursor, pageToken) {
        const needle = searchInput.value.trim().toLowerCase();
        const visibleItems = currentItems.filter((obj) => {
          for (const [prop, expected] of activeFilterValues.entries()) {
            if (obj.properties?.[prop] !== expected) return false;
          }
          if (!needle) return true;
          if (String(obj?.ref?.id ?? '').toLowerCase().includes(needle)) return true;
          const titleInfo = extractObjectTitle(obj);
          if (titleInfo && titleInfo.text.toLowerCase().includes(needle)) return true;
          return (view.columns ?? []).some((col) => {
            const v = obj?.properties?.[col];
            return v != null && String(v).toLowerCase().includes(needle);
          });
        });

        widget?.update(visibleItems);
        rowElements = new Map();
        activeVirtualTable = null;

        if (!currentItems.length) {
          results.replaceChildren(surface(empty('没有符合条件的对象。')));
          return;
        }
        if (!visibleItems.length) {
          results.replaceChildren(surface(empty('当前筛选条件下没有匹配记录。')));
          return;
        }

        // Deduplicate a leading title/name column if it is already promoted into the primary 对象 cell.
        const sampleTitleKey = extractObjectTitle(visibleItems[0])?.key ?? null;
        const extraColumns = (view.columns ?? []).filter((col) => col !== sampleTitleKey);

        const pagination =
          cursor || pageToken
            ? element(
                'div',
                { class: 'workshop-pagination' },
                cursor && button('首页', () => refresh()),
                pageToken && button('下一页', () => refresh(pageToken)),
              )
            : null;

        if (visibleItems.length > 60) {
          const vScroll = createVirtualTable({
            element,
            headers: ['对象', ...extraColumns],
            items: visibleItems,
            selectedKey: selectedRefKey,
            getRowKey: (obj) => `${obj.ref.type}:${obj.ref.id}`,
            renderRowCells: (object) => [
              renderObjectIdentity(element, button, object, inspect, { preferredKey: sampleTitleKey }),
              ...extraColumns.map((column) =>
                formatCellValue(element, object.properties?.[column], { key: column }),
              ),
            ],
            onSelect: (_idx, object) =>
              inspect(object.ref).catch((error) => notice(error.message, true)),
          });
          activeVirtualTable = vScroll._virtualTable;
          results.replaceChildren(surface(vScroll, pagination));
          return;
        }

        const thead = element(
          'thead',
          {},
          element(
            'tr',
            {},
            element('th', {}, '对象'),
            extraColumns.map((col) => element('th', {}, col)),
          ),
        );
        const tbody = element(
          'tbody',
          {},
          visibleItems.map((object) => {
            const key = `${object.ref.type}:${object.ref.id}`;
            const selected = key === selectedRefKey;
            const activate = () => void inspect(object.ref).catch((error) => notice(error.message, true));
            const tr = element(
              'tr',
              {
                class: `selectable${selected ? ' selected' : ''}`,
                tabindex: '0',
                'aria-selected': String(selected),
                onclick: activate,
                onkeydown: (event) => {
                  if (event.key === 'Enter' || event.key === ' ') {
                    event.preventDefault();
                    activate();
                  }
                },
              },
              element('td', {}, renderObjectIdentity(element, button, object, inspect, { preferredKey: sampleTitleKey })),
              extraColumns.map((column) =>
                element('td', {}, formatCellValue(element, object.properties?.[column], { key: column })),
              ),
            );
            rowElements.set(key, tr);
            return tr;
          }),
        );

        results.replaceChildren(
          surface(element('div', { class: 'scroll' }, element('table', {}, thead, tbody)), pagination),
        );
      }

      let pageToken;
      let currentCursor;
      let dataGeneration = 0;
      let searchDebounceTimer = 0;

      searchInput.addEventListener('input', () => {
        clearTimeout(searchDebounceTimer);
        if (currentItems.length <= 60) {
          renderFilteredTable(currentCursor, pageToken);
        } else {
          searchDebounceTimer = setTimeout(() => {
            renderFilteredTable(currentCursor, pageToken);
          }, 100);
        }
      });

      async function refresh(cursor, keepForm = false, bypassCache = false) {
        if (!keepForm) {
          selection++;
          selectedRefKey = null;
        }
        if (!section.isConnected) return;
        const generation = ++dataGeneration;

        if (view.kind === 'metric') {
          const [metric] = await Promise.all([
            service('aggregate_set', { set: { op: 'query', query }, metrics: { total: { op: 'count' } } }),
            refreshMetrics(),
          ]);
          if (section.isConnected && generation === dataGeneration) {
            results.replaceChildren(
              surface(
                element(
                  'div',
                  { class: 'inspector-card' },
                  element('span', { class: 'subtle' }, view.title),
                  element('p', { class: 'kpi-value' }, String(metric.count)),
                ),
              ),
            );
          }
          return;
        }

        const [page] = await Promise.all([
          liveQuery({ ...query, limit: 50, ...(cursor ? { cursor } : {}) }, bypassCache ? { bypassCache: true } : {}),
          refreshMetrics(),
        ]);
        if (!section.isConnected || generation !== dataGeneration) return;

        currentCursor = cursor;
        pageToken = page.cursor;
        const previousItems = currentItems;
        currentItems = page.items ?? [];

        countBadge.hidden = false;
        countBadge.textContent = `${currentItems.length} 条记录${pageToken ? '+' : ''}`;

        renderPreviewFilterChips();
        renderFilteredTable(cursor, pageToken);

        if (widget && keepForm && selectedRefKey) {
          const current = currentItems.find(item => item.ref.type + ':' + item.ref.id === selectedRefKey);
          const prior = previousItems.find(item => item.ref.type + ':' + item.ref.id === selectedRefKey);
          if (!current || current.revision !== prior?.revision) {
            selection++;
            selectedRefKey = null;
            actions.replaceChildren();
            renderInspectorPrompt();
            if (current) await inspect(current.ref);
          }
        }
        if (!keepForm) {
          actions.replaceChildren();
          if (autoSelectAllowed && currentItems.length > 0 && isSplitView) {
            void inspect(currentItems[0].ref).catch((error) => notice(error.message, true));
          } else {
            renderInspectorPrompt();
          }
        }

        if (view.kind === 'action_form' && view.action && resolveActionObjectInputs(view.action).length === 0 && !actions.childElementCount) {
          actionForm(view, undefined, actions, refresh);
        }
      }

      let previousStatus;
      let lastDataRead = 0;
      const refreshInterval = widget ? (view.widget.refreshSeconds ?? 30) * 1000 : 30000;
      let pending = false;
      let queuedForce = false;
      let timer;

      async function updateFreshness(force = false) {
        if (!section.isConnected) return;
        if (readOnlyPreview) {
          freshness.replaceChildren(renderSyncPill(element, 'fresh', '只读预览 · 实时查询'));
          await refresh(undefined, false);
          return;
        }
        if (pending) {
          if (force) queuedForce = true;
          return;
        }
        pending = true;
        clearTimeout(timer);
        let status;
        let runForce = force;
        try {
          for (;;) {
            queuedForce = false;
            try {
              status = await service('get_object_sync_status', {
                installationId: installation.id,
                objectType: view.objectType,
              });
            } catch (error) {
              if (error.status === 403 || error.status === 404) {
                if (section.isConnected) {
                  container.replaceChildren(
                    heading('业务应用'),
                    surface(empty('此视图已不可用。')),
                    element('div', { class: 'actions' }, button('重新读取应用列表', () => renderSolutionViews(container, ctx))),
                  );
                }
                return;
              }
              status = { state: 'unavailable', capturedAt: null, visibleAsOf: null };
            }
            if (!section.isConnected) return;
            const fingerprint = JSON.stringify([status.state, status.capturedAt, status.visibleAsOf]);
            // A slower input can hold the displayed timestamps fixed while newer rows become visible.
            if (runForce || fingerprint !== previousStatus || Date.now() - lastDataRead >= refreshInterval) {
              const cursor = runForce ? undefined : currentCursor;
              const isManualForce = runForce && previousStatus !== undefined;
              if (isManualForce) {
                // Explicit manual refresh clears stale detail so operators re-inspect current revision.
                autoSelectAllowed = false;
              }
              try {
                await refresh(cursor, !runForce && previousStatus !== undefined, Boolean(widget || runForce || fingerprint !== previousStatus));
              } catch (error) {
                if (!cursor || ![400, 409].includes(error.status)) throw error;
                await refresh(undefined, true, true);
              }
              if (!section.isConnected) return;
              lastDataRead = Date.now();
            }
            if (fingerprint !== previousStatus) {
              freshness.replaceChildren(
                renderSyncPill(element, status.state, syncStateLabel(status.state)),
                ...(status.capturedAt ? [element('span', {}, '采集批次 '), syncTime(element, status.capturedAt)] : []),
                ...(status.visibleAsOf ? [element('span', {}, '可查批次 '), syncTime(element, status.visibleAsOf)] : []),
              );
              previousStatus = fingerprint;
            }
            if (!queuedForce || !section.isConnected) break;
            runForce = true;
          }
        } catch (error) {
          if (widget) {
            selection++;
            currentItems = [];
            widget.update([]);
            results.replaceChildren();
            detail.replaceChildren();
            actions.replaceChildren();
          }
          freshness.textContent = '数据刷新失败，请重试。';
          previousStatus = undefined;
          if (force) throw error;
        } finally {
          pending = false;
          queuedForce = false;
          const delay = status?.state === 'waiting' || status?.state === 'partial' ? 3000 : refreshInterval;
          if (section.isConnected) timer = setTimeout(poll, delay);
        }
      }

      function poll() {
        if (!section.isConnected) return;
        if (document.hidden) timer = setTimeout(poll, refreshInterval);
        else void updateFreshness();
      }

      await updateFreshness(true);
    }

    for (const view of classified.primaryTabs) {
      const tabClass = `workshop-tab${view.kind === 'approval_queue' ? ' tab-approval' : ''}`;
      const tab = button(view.title, () => show(view), tabClass);
      tab.dataset.id = view.id;
      nav.append(tab);
    }

    const defaultView = pickDefaultView(installation.views);
    if (defaultView) {
      await show(defaultView);
    } else {
      await refreshMetrics();
    }
  }

  if (previewSpec) {
    const previewInstallation = buildPreviewInstallation(previewSpec);
    if (previewInstallation) {
      await open(previewInstallation);
      return;
    }
  }
  const selected = items.find((item) => item.id === installationId);
  if (selected) await open(selected);
  else home();
}
