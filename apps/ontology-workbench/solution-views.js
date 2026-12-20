import { mountWorkshopWidget, renderReactiveWorkshopApp } from './widget-host.js';
import {
  AGG_OPS,
  CHART_TYPES,
  DERIVED_OPS,
  METRIC_FORMATS,
  VARIABLE_KINDS,
  WIDGET_KINDS,
  createReactiveStore,
  packWidgetLayouts,
  validateWorkshopApp,
} from './workshop-runtime.js';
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

function slugifyText(text, fallback = 'workshop-app') {
  const slug = String(text ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, '-')
    .replace(/^[^a-z0-9]+|[-_]+$/g, '')
    .slice(0, 48);
  return slug || fallback;
}

function summarizeReactiveValue(value) {
  if (value === null || value === undefined) return 'null';
  if (Array.isArray(value)) return `[${value.length} 项]`;
  if (typeof value === 'object') {
    if (value.ref && typeof value.ref.id === 'string') {
      return `${value.ref.type}:${value.ref.id}`;
    }
    const keys = Object.keys(value);
    if (!keys.length) return '{}';
    const preview = keys
      .slice(0, 3)
      .map((k) => `${k}=${String(value[k])}`)
      .join(', ');
    return `{ ${preview}${keys.length > 3 ? ', …' : ''} }`;
  }
  const str = String(value);
  return str.length > 36 ? `${str.slice(0, 33)}…` : str;
}

export function createDefaultWorkshopAppDraft(model) {
  const objectTypes = Array.isArray(model?.objectTypes) ? model.objectTypes : [];
  const actionTypes = Array.isArray(model?.actionTypes) ? model.actionTypes : [];
  const primaryOt = objectTypes[0] ?? null;
  const objectTypeName = primaryOt?.apiName || 'Item';
  const propEntries = Object.entries(primaryOt?.properties ?? {});
  const propNames = propEntries.map(([name]) => name);
  const numericProp = propEntries.find(([, def]) =>
    ['number', 'integer', 'double', 'float', 'long', 'decimal'].includes(def?.type),
  )?.[0];
  const categoryProp =
    propEntries.find(([name, def]) =>
      def?.type === 'string' && !/^(id|createdAt|updatedAt|description|summary|notes)$/i.test(name),
    )?.[0] ??
    propNames[0] ??
    'status';
  const filterFields = propNames.slice(0, 3);
  const tableColumns = propNames.slice(0, 5);

  const matchingAction = actionTypes.find((act) => {
    const objParams = act?.objectParameters && typeof act.objectParameters === 'object'
      ? Object.values(act.objectParameters)
      : [];
    return !objParams.length || objParams.includes(objectTypeName);
  });
  const firstObjParam = matchingAction?.objectParameters
    ? Object.keys(matchingAction.objectParameters)[0]
    : null;

  const variables = [
    {
      name: 'activeFilter',
      label: '筛选条件',
      kind: 'filter',
      objectType: objectTypeName,
      defaultValue: {},
    },
    {
      name: 'records',
      label: `${objectTypeName} 集合`,
      kind: 'objectSet',
      objectType: objectTypeName,
      filterVar: 'activeFilter',
      limit: 100,
    },
    {
      name: 'selectedRecord',
      label: '当前选中对象',
      kind: 'objectRef',
      objectType: objectTypeName,
      defaultValue: null,
    },
    {
      name: 'recordCount',
      label: '记录总数',
      kind: 'derived',
      dependsOn: ['records'],
      expression: { op: 'count', source: 'records' },
    },
  ];

  const widgets = [
    {
      id: 'filter-bar',
      title: '实时筛选栏',
      kind: 'filter-bar',
      objectType: objectTypeName,
      bindings: {},
      outputs: { filter: 'activeFilter' },
      config: { filterFields: filterFields.length ? filterFields : [categoryProp] },
      layout: { colSpan: 12 },
    },
    {
      id: 'kpi-count',
      title: '匹配对象数',
      kind: 'metric-card',
      bindings: { value: 'recordCount' },
      config: { label: `${objectTypeName} 总数`, format: 'number', unit: '条' },
      layout: { colSpan: numericProp ? 4 : 6 },
    },
  ];

  if (numericProp) {
    variables.push({
      name: 'totalMetric',
      label: `${numericProp} 汇总`,
      kind: 'derived',
      dependsOn: ['records'],
      expression: { op: 'sum', source: 'records', property: numericProp },
    });
    widgets.push({
      id: 'kpi-sum',
      title: `${numericProp} 合计`,
      kind: 'metric-card',
      bindings: { value: 'totalMetric' },
      config: { label: `${numericProp} 汇总`, format: 'number' },
      layout: { colSpan: 4 },
    });
  }

  widgets.push(
    {
      id: 'distribution-chart',
      title: `${objectTypeName} 分布图`,
      kind: 'chart',
      objectType: objectTypeName,
      bindings: { objects: 'records' },
      outputs: { selected: 'activeFilter' },
      config: {
        chartType: 'bar',
        xField: categoryProp,
        ...(numericProp ? { yField: numericProp, aggOp: 'sum' } : { aggOp: 'count' }),
      },
      layout: { colSpan: numericProp ? 4 : 6 },
    },
    {
      id: 'records-table',
      title: `${objectTypeName} 列表`,
      kind: 'table',
      objectType: objectTypeName,
      columns: tableColumns,
      bindings: { objects: 'records' },
      outputs: { selected: 'selectedRecord' },
      config: { pageSize: 25 },
      layout: { colSpan: 8 },
    },
    {
      id: 'record-inspector',
      title: '对象详情检视',
      kind: 'object-view',
      objectType: objectTypeName,
      columns: propNames.slice(0, 8),
      bindings: { object: 'selectedRecord' },
      layout: { colSpan: 4 },
    },
  );

  if (matchingAction) {
    widgets.push({
      id: 'primary-action',
      title: matchingAction.apiName,
      kind: 'action-button',
      objectType: objectTypeName,
      action: matchingAction.apiName,
      bindings: firstObjParam ? { object: 'selectedRecord' } : {},
      config: {
        label: `执行 ${matchingAction.apiName}`,
        actionParamBindings: firstObjParam ? { [firstObjParam]: 'selectedRecord' } : {},
        refreshVars: ['records'],
      },
      layout: { colSpan: 4 },
    });
  }

  return {
    id: slugifyText(`${objectTypeName}-workshop`, 'reactive-workshop'),
    title: `${objectTypeName} 响应式工作台`,
    version: '1.0.0',
    description: `基于 ${objectTypeName} 的实时响应式 Workshop 应用`,
    variables,
    widgets: packWidgetLayouts(widgets, 12),
    layout: { columns: 12, gap: 16 },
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
    applyAction,
    jsonSchemaForm,
    ontology,
    organization,
    installationId,
    model,
    previewSpec,
    onExitPreview,
    onSelectObject,
  } = ctx;

  const items = previewSpec ? [] : ((await service('installed_solution_views'))?.items ?? []);
  const scope = { ontology, ...(organization ? { organization } : {}) };
  const liveQuery = (query, opts = {}) => request('/ontology/query', { ...scope, query }, opts);

  let reactiveApps = [];
  let reactiveAppsLoaded = false;
  let reactivePersistenceAvailable = true;
  let activeBuilderDraft = null;
  let activeReactiveCleanup = null;

  function teardownReactiveMount() {
    if (activeReactiveCleanup) {
      try {
        activeReactiveCleanup();
      } catch {
        // Ignore cleanup failures
      }
      activeReactiveCleanup = null;
    }
  }

  async function loadReactiveApps(force = false) {
    if (reactiveAppsLoaded && !force) return reactiveApps;
    try {
      const res = await service('list_workshop_apps', {});
      reactiveApps = Array.isArray(res?.items) ? res.items : [];
      reactivePersistenceAvailable = true;
      reactiveAppsLoaded = true;
    } catch (err) {
      reactiveApps = [];
      reactiveAppsLoaded = true;
      if (err?.status === 404) {
        reactivePersistenceAvailable = false;
      } else {
        notice?.(`加载响应式应用列表失败：${err?.message || '未知错误'}`, true);
      }
    }
    return reactiveApps;
  }

  async function queryReactiveObjects(query) {
    const maxItems = Math.max(1, Math.min(500, query?.limit ?? 100));
    const collected = [];
    let cursor;
    do {
      const pageLimit = Math.min(100, maxItems - collected.length);
      const payload = {
        type: query.type,
        where: query.where ?? {},
        ...(Array.isArray(query.orderBy) && query.orderBy.length ? { orderBy: query.orderBy } : {}),
        limit: pageLimit,
        ...(cursor ? { cursor } : {}),
      };
      const page = await liveQuery(payload, { bypassCache: true });
      if (Array.isArray(page?.items)) collected.push(...page.items);
      cursor = page?.cursor;
    } while (cursor && collected.length < maxItems);
    return { items: collected };
  }

  async function runReactiveAction(actionName, input) {
    if (typeof applyAction === 'function') {
      return applyAction(actionName, input);
    }
    return request('/ontology/actions', {
      ...scope,
      action: actionName,
      input,
      requestId: crypto.randomUUID(),
    });
  }

  function renderVariableInspectorStrip(store, app) {
    const strip = element('div', {
      class: 'rw-var-inspector',
      'data-testid': 'rw-var-inspector',
      'aria-label': '响应式变量实时状态',
    });
    const update = () => {
      const snap = store.snapshot();
      const chips = (app.variables ?? []).map((v) =>
        element(
          'span',
          { class: `rw-var-state-chip kind-${v.kind}`, 'data-var-name': v.name },
          element('strong', {}, v.name),
          element('span', { class: 'rw-var-kind-tag' }, v.kind),
          element('code', {}, summarizeReactiveValue(snap[v.name])),
        ),
      );
      strip.replaceChildren(
        element('span', { class: 'rw-var-inspector-label' }, '变量状态'),
        ...chips,
      );
    };
    update();
    const unsub = store.subscribeAll(update);
    return { node: strip, unsubscribe: unsub };
  }

  function openReactiveApp(appRecord, { returnToBuilder = false } = {}) {
    teardownReactiveMount();
    const rawApp = appRecord?.app ?? appRecord;
    let validated;
    try {
      validated = validateWorkshopApp(rawApp);
    } catch (err) {
      notice?.(`Workshop 应用校验失败：${err?.message || '结构无效'}`, true);
      return;
    }
    const app = validated.app;
    const store = createReactiveStore(app, {
      queryObjects: queryReactiveObjects,
      applyAction: runReactiveAction,
    });

    const mountHost = element('div', { class: 'rw-runtime-host', 'data-testid': 'rw-runtime-host' });
    const inspector = renderVariableInspectorStrip(store, app);

    const headerActions = [
      button('刷新数据', () => store.refresh()),
      button('编辑应用', () => {
        activeBuilderDraft = structuredClone(app);
        home('builder');
      }),
      button(returnToBuilder ? '返回构建器' : '返回应用列表', () => {
        home(returnToBuilder ? 'builder' : 'reactive');
      }),
    ];

    container.replaceChildren(
      heading(
        app.title,
        `${app.description ? `${app.description} · ` : ''}v${app.version} · ${app.variables.length} 个响应式变量 · ${app.widgets.length} 个交互组件`,
        ...headerActions,
      ),
      inspector.node,
      mountHost,
    );

    const mounted = renderReactiveWorkshopApp(mountHost, app, store, {
      element,
      notice,
      model,
      onSelectObject,
      readObject: (ref) => service('read_object', { object: ref }),
    });

    activeReactiveCleanup = () => {
      inspector.unsubscribe();
      mounted.destroy();
    };
  }

  function renderReactiveBuilderInto(host) {
    teardownReactiveMount();
    if (!activeBuilderDraft) {
      activeBuilderDraft = createDefaultWorkshopAppDraft(model);
    }

    let editorTab = 'variables';
    let editingVarIdx = -1;
    let editingWidgetIdx = -1;
    let previewHandle = null;
    let previewInspectorUnsub = null;

    const cleanupPreview = () => {
      if (previewInspectorUnsub) {
        previewInspectorUnsub();
        previewInspectorUnsub = null;
      }
      if (previewHandle) {
        previewHandle.destroy();
        previewHandle = null;
      }
    };
    activeReactiveCleanup = cleanupPreview;

    const objectTypeNames = (Array.isArray(model?.objectTypes) ? model.objectTypes : []).map((ot) => ot.apiName);
    const actionTypeNames = (Array.isArray(model?.actionTypes) ? model.actionTypes : []).map((act) => act.apiName);

    const validationBanner = element('div', {
      class: 'rw-validation-banner',
      'data-testid': 'rw-builder-validation',
      role: 'status',
    });
    const saveReceipt = element('div', { class: 'rw-save-receipt', role: 'status' });
    const editorNav = element('div', { class: 'rw-builder-subtabs' });
    const editorBody = element('div', { class: 'rw-builder-editor-body' });
    const previewHeader = element('div', { class: 'rw-preview-header' });
    const previewInspectorHost = element('div');
    const previewCanvasHost = element('div', {
      class: 'rw-builder-preview-host',
      'data-testid': 'rw-builder-preview',
    });

    const idInput = element('input', {
      type: 'text',
      class: 'rw-meta-input',
      'data-testid': 'rw-builder-id',
      value: activeBuilderDraft.id || '',
      placeholder: 'app-slug',
      oninput: () => {
        activeBuilderDraft.id = idInput.value.trim();
        validateAndUpdatePreview(false);
      },
    });
    const titleInput = element('input', {
      type: 'text',
      class: 'rw-meta-input',
      'data-testid': 'rw-builder-title',
      value: activeBuilderDraft.title || '',
      placeholder: '应用标题',
      oninput: () => {
        activeBuilderDraft.title = titleInput.value;
        validateAndUpdatePreview(false);
      },
    });
    const versionInput = element('input', {
      type: 'text',
      class: 'rw-meta-input rw-meta-sm',
      value: activeBuilderDraft.version || '1.0.0',
      placeholder: '1.0.0',
      oninput: () => {
        activeBuilderDraft.version = versionInput.value.trim() || '1.0.0';
        validateAndUpdatePreview(false);
      },
    });
    const descInput = element('input', {
      type: 'text',
      class: 'rw-meta-input rw-meta-wide',
      value: activeBuilderDraft.description || '',
      placeholder: '应用说明（可选）',
      oninput: () => {
        const val = descInput.value.trim();
        if (val) activeBuilderDraft.description = val;
        else delete activeBuilderDraft.description;
        validateAndUpdatePreview(false);
      },
    });

    const saveBtn = button(
      '保存应用',
      async () => {
        let validated;
        try {
          validated = validateWorkshopApp(activeBuilderDraft);
        } catch (err) {
          notice?.(`校验未通过：${err?.message || '请检查配置'}`, true);
          return;
        }
        try {
          const saved = await service('save_workshop_app', validated.app);
          reactivePersistenceAvailable = true;
          reactiveAppsLoaded = false;
          saveReceipt.replaceChildren(
            element(
              'div',
              { class: 'rw-receipt-ok', 'data-testid': 'rw-builder-save-receipt' },
              `已保存响应式应用 ${saved?.title || validated.app.title} v${saved?.version || validated.app.version}`,
              saved?.installationId ? ` · 安装 ID ${String(saved.installationId).slice(0, 8)}` : '',
            ),
          );
          notice?.(`已保存 Workshop 应用「${validated.app.title}」`);
        } catch (err) {
          if (err?.status === 404) {
            reactivePersistenceAvailable = false;
            saveReceipt.replaceChildren(
              element(
                'div',
                { class: 'rw-receipt-warn' },
                '当前后端暂未启用 save_workshop_app 持久化接口；应用配置已校验通过并可在右侧实时预览。',
              ),
            );
          } else {
            const msg = err?.message || '保存失败，请检查配置';
            saveReceipt.replaceChildren(
              element(
                'div',
                { class: 'rw-receipt-warn', role: 'alert' },
                `保存失败${err?.status ? ` (HTTP ${err.status})` : ''}：${msg}`,
              ),
            );
            notice?.(`保存失败：${msg}`, true);
          }
        }
      },
      'primary',
    );
    saveBtn.dataset.testid = 'rw-builder-save-btn';

    const metaBar = surface(
      element(
        'div',
        { class: 'rw-builder-meta-grid' },
        element('label', { class: 'rw-inline-field' }, element('span', {}, '应用 ID'), idInput),
        element('label', { class: 'rw-inline-field' }, element('span', {}, '标题'), titleInput),
        element('label', { class: 'rw-inline-field' }, element('span', {}, '版本'), versionInput),
        element('label', { class: 'rw-inline-field rw-inline-grow' }, element('span', {}, '说明'), descInput),
        element(
          'div',
          { class: 'rw-builder-actions' },
          button('从本体重置模板', () => {
            activeBuilderDraft = createDefaultWorkshopAppDraft(model);
            editingVarIdx = -1;
            editingWidgetIdx = -1;
            idInput.value = activeBuilderDraft.id;
            titleInput.value = activeBuilderDraft.title;
            versionInput.value = activeBuilderDraft.version;
            descInput.value = activeBuilderDraft.description || '';
            renderEditor();
            validateAndUpdatePreview(true);
          }),
          button('刷新实时预览', () => validateAndUpdatePreview(true)),
          button('全屏运行', () => openReactiveApp(activeBuilderDraft, { returnToBuilder: true })),
          saveBtn,
        ),
      ),
      validationBanner,
      saveReceipt,
    );

    function validateAndUpdatePreview(remount = true) {
      let validated;
      try {
        validated = validateWorkshopApp(activeBuilderDraft);
        validationBanner.className = 'rw-validation-banner is-valid';
        validationBanner.textContent = `✓ 校验通过 · 拓扑求值顺序：${validated.order.length ? validated.order.join(' → ') : '（无变量）'}`;
      } catch (err) {
        validationBanner.className = 'rw-validation-banner is-invalid';
        validationBanner.textContent = `✕ 校验失败：${err instanceof Error ? err.message : String(err)}`;
        if (remount) {
          cleanupPreview();
          previewInspectorHost.replaceChildren();
          previewCanvasHost.replaceChildren(
            empty('请先修复上方校验错误（如循环依赖或未知变量引用）以渲染实时预览。'),
          );
        }
        return;
      }

      if (!remount) return;

      cleanupPreview();
      const app = validated.app;
      const store = createReactiveStore(app, {
        queryObjects: queryReactiveObjects,
        applyAction: runReactiveAction,
      });
      const inspector = renderVariableInspectorStrip(store, app);
      previewInspectorUnsub = inspector.unsubscribe;
      previewInspectorHost.replaceChildren(inspector.node);

      previewHandle = renderReactiveWorkshopApp(previewCanvasHost, app, store, {
        element,
        notice,
        model,
        onSelectObject,
        readObject: (ref) => service('read_object', { object: ref }),
      });
    }

    function renderVariableForm(existingIdx) {
      const existing = existingIdx >= 0 ? activeBuilderDraft.variables[existingIdx] : null;
      const formDraft = existing
        ? structuredClone(existing)
        : {
            name: `var${activeBuilderDraft.variables.length + 1}`,
            kind: 'string',
          };

      const formBox = element('div', { class: 'rw-form-card' });

      const redrawForm = () => {
        const otherVarNames = activeBuilderDraft.variables
          .map((v) => v.name)
          .filter((n) => n && n !== formDraft.name);

        const nameInp = element('input', {
          type: 'text',
          value: formDraft.name || '',
          placeholder: 'camelCaseVar',
          oninput: () => { formDraft.name = nameInp.value.trim(); },
        });
        const labelInp = element('input', {
          type: 'text',
          value: formDraft.label || '',
          placeholder: '显示名称（可选）',
          oninput: () => {
            const v = labelInp.value.trim();
            if (v) formDraft.label = v;
            else delete formDraft.label;
          },
        });
        const kindSel = element(
          'select',
          {
            onchange: () => {
              formDraft.kind = kindSel.value;
              if (formDraft.kind === 'objectSet' && !formDraft.objectType && objectTypeNames[0]) {
                formDraft.objectType = objectTypeNames[0];
              }
              if (formDraft.kind === 'derived' && !formDraft.expression) {
                formDraft.expression = otherVarNames[0]
                  ? { op: 'count', source: otherVarNames[0] }
                  : { op: 'count' };
              }
              redrawForm();
            },
          },
          VARIABLE_KINDS.map((k) => element('option', { value: k, selected: formDraft.kind === k }, k)),
        );

        const extraFields = [];

        if (['objectSet', 'objectRef', 'filter'].includes(formDraft.kind)) {
          const otCtrl = objectTypeNames.length
            ? element(
                'select',
                {
                  onchange: () => {
                    const val = otCtrl.value.trim();
                    if (val) formDraft.objectType = val;
                    else delete formDraft.objectType;
                  },
                },
                element('option', { value: '' }, '（可选 / 选择对象类型）'),
                ...objectTypeNames.map((ot) =>
                  element('option', { value: ot, selected: formDraft.objectType === ot }, ot),
                ),
              )
            : element('input', {
                type: 'text',
                value: formDraft.objectType || '',
                placeholder: 'ObjectType',
                oninput: () => {
                  const val = otCtrl.value.trim();
                  if (val) formDraft.objectType = val;
                  else delete formDraft.objectType;
                },
              });
          extraFields.push(element('label', { class: 'rw-inline-field' }, element('span', {}, '对象类型 (objectType)'), otCtrl));
        }

        if (formDraft.kind === 'objectSet') {
          const filterCandidates = activeBuilderDraft.variables
            .filter((v) => v.name !== formDraft.name && (v.kind === 'filter' || v.kind === 'derived'))
            .map((v) => v.name);
          const filterSel = element(
            'select',
            {
              onchange: () => {
                if (filterSel.value) formDraft.filterVar = filterSel.value;
                else delete formDraft.filterVar;
              },
            },
            element('option', { value: '' }, '（不绑定筛选变量）'),
            ...filterCandidates.map((fn) =>
              element('option', { value: fn, selected: formDraft.filterVar === fn }, fn),
            ),
          );
          const limitInp = element('input', {
            type: 'number',
            min: '1',
            max: '500',
            value: String(formDraft.limit ?? 100),
            oninput: () => {
              const n = Number(limitInp.value);
              if (Number.isInteger(n) && n >= 1 && n <= 500) formDraft.limit = n;
            },
          });
          const orderPropInp = element('input', {
            type: 'text',
            value: formDraft.orderBy?.property || '',
            placeholder: '排序属性（可选）',
            oninput: () => {
              const prop = orderPropInp.value.trim();
              if (prop) formDraft.orderBy = { property: prop, direction: formDraft.orderBy?.direction || 'asc' };
              else delete formDraft.orderBy;
            },
          });
          const orderDirSel = element(
            'select',
            {
              onchange: () => {
                if (formDraft.orderBy?.property) {
                  formDraft.orderBy = { property: formDraft.orderBy.property, direction: orderDirSel.value };
                }
              },
            },
            element('option', { value: 'asc', selected: (formDraft.orderBy?.direction || 'asc') === 'asc' }, 'asc'),
            element('option', { value: 'desc', selected: formDraft.orderBy?.direction === 'desc' }, 'desc'),
          );
          extraFields.push(
            element('label', { class: 'rw-inline-field' }, element('span', {}, '关联筛选变量 (filterVar)'), filterSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '条数上限 (limit)'), limitInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '排序属性 (orderBy)'), orderPropInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '排序方向'), orderDirSel),
          );
        }

        if (['string', 'number', 'boolean'].includes(formDraft.kind)) {
          const defInp = formDraft.kind === 'boolean'
            ? element(
                'select',
                {
                  onchange: () => { formDraft.defaultValue = defInp.value === 'true'; },
                },
                element('option', { value: 'false', selected: !formDraft.defaultValue }, 'false'),
                element('option', { value: 'true', selected: Boolean(formDraft.defaultValue) }, 'true'),
              )
            : element('input', {
                type: formDraft.kind === 'number' ? 'number' : 'text',
                value: formDraft.defaultValue === null || formDraft.defaultValue === undefined ? '' : String(formDraft.defaultValue),
                placeholder: '默认值（可选）',
                oninput: () => {
                  const raw = defInp.value;
                  if (raw === '') delete formDraft.defaultValue;
                  else formDraft.defaultValue = formDraft.kind === 'number' ? Number(raw) : raw;
                },
              });
          extraFields.push(element('label', { class: 'rw-inline-field' }, element('span', {}, '默认值 (defaultValue)'), defInp));
        }

        if (formDraft.kind === 'derived') {
          formDraft.expression ??= otherVarNames[0] ? { op: 'count', source: otherVarNames[0] } : { op: 'count' };
          const opSel = element(
            'select',
            {
              onchange: () => {
                formDraft.expression = { ...formDraft.expression, op: opSel.value };
              },
            },
            DERIVED_OPS.map((op) =>
              element('option', { value: op, selected: formDraft.expression.op === op }, op),
            ),
          );
          const srcSel = element(
            'select',
            {
              onchange: () => {
                if (srcSel.value) formDraft.expression.source = srcSel.value;
                else delete formDraft.expression.source;
              },
            },
            element('option', { value: '' }, '（无 source）'),
            ...otherVarNames.map((vn) =>
              element('option', { value: vn, selected: formDraft.expression.source === vn }, vn),
            ),
          );
          const propInp = element('input', {
            type: 'text',
            value: formDraft.expression.property || '',
            placeholder: '属性名（如 amount / status）',
            oninput: () => {
              const v = propInp.value.trim();
              if (v) formDraft.expression.property = v;
              else delete formDraft.expression.property;
            },
          });
          const valInp = element('input', {
            type: 'text',
            value: formDraft.expression.value === undefined ? '' : String(formDraft.expression.value),
            placeholder: '字面量 / 分隔符（可选）',
            oninput: () => {
              if (valInp.value === '') delete formDraft.expression.value;
              else formDraft.expression.value = valInp.value;
            },
          });
          const argsInp = element('input', {
            type: 'text',
            value: Array.isArray(formDraft.expression.args) ? formDraft.expression.args.join(', ') : '',
            placeholder: '逗号分隔变量名，如 varA, varB',
            oninput: () => {
              const list = argsInp.value.split(',').map((s) => s.trim()).filter(Boolean);
              if (list.length) formDraft.expression.args = list;
              else delete formDraft.expression.args;
            },
          });
          extraFields.push(
            element('label', { class: 'rw-inline-field' }, element('span', {}, '计算操作 (op)'), opSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '源变量 (source)'), srcSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '属性 (property)'), propInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '字面量 (value)'), valInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '参数变量 (args)'), argsInp),
          );
        }

        formBox.replaceChildren(
          element('h4', {}, existing ? `编辑变量 · ${existing.name}` : '新建响应式变量'),
          element(
            'div',
            { class: 'rw-form-grid' },
            element('label', { class: 'rw-inline-field' }, element('span', {}, '变量名 (name)'), nameInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '类型 (kind)'), kindSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '显示标签 (label)'), labelInp),
            ...extraFields,
          ),
          element(
            'div',
            { class: 'rw-form-actions' },
            button(
              existing ? '更新变量' : '添加变量',
              () => {
                if (typeof formDraft.label === 'string' && !formDraft.label.trim()) delete formDraft.label;
                if (formDraft.kind !== 'objectSet' && typeof formDraft.objectType === 'string' && !formDraft.objectType.trim()) {
                  delete formDraft.objectType;
                }
                if (formDraft.kind === 'derived') {
                  if (typeof formDraft.expression?.source === 'string' && !formDraft.expression.source.trim()) {
                    delete formDraft.expression.source;
                  }
                  const deps = [];
                  if (formDraft.expression?.source) deps.push(formDraft.expression.source);
                  if (Array.isArray(formDraft.expression?.args)) deps.push(...formDraft.expression.args);
                  if (deps.length) formDraft.dependsOn = [...new Set(deps)];
                  else delete formDraft.dependsOn;
                }
                if (existingIdx >= 0) activeBuilderDraft.variables[existingIdx] = formDraft;
                else activeBuilderDraft.variables.push(formDraft);
                editingVarIdx = -1;
                renderEditor();
                validateAndUpdatePreview(true);
              },
              'primary',
            ),
            button('取消', () => {
              editingVarIdx = -1;
              renderEditor();
            }),
          ),
        );
      };

      redrawForm();
      return formBox;
    }

    function renderWidgetForm(existingIdx) {
      const existing = existingIdx >= 0 ? activeBuilderDraft.widgets[existingIdx] : null;
      const gridCols = activeBuilderDraft.layout?.columns ?? 12;
      const nextRow = activeBuilderDraft.widgets.reduce(
        (acc, w) => Math.max(acc, (w.layout?.row ?? 1) + (w.layout?.rowSpan ?? 1)),
        1,
      );
      const formDraft = existing
        ? structuredClone(existing)
        : {
            id: `widget-${activeBuilderDraft.widgets.length + 1}`,
            title: '新组件',
            kind: 'metric-card',
            bindings: {},
            outputs: {},
            config: {},
            layout: { col: 1, row: Math.min(128, nextRow), colSpan: 6, rowSpan: 1 },
          };
      formDraft.bindings ??= {};
      formDraft.outputs ??= {};
      formDraft.config ??= {};
      formDraft.layout = {
        col: formDraft.layout?.col ?? 1,
        row: formDraft.layout?.row ?? Math.min(128, nextRow),
        colSpan: formDraft.layout?.colSpan ?? 6,
        rowSpan: formDraft.layout?.rowSpan ?? 1,
      };

      const formBox = element('div', { class: 'rw-form-card' });

      const redrawForm = () => {
        const allVarNames = activeBuilderDraft.variables.map((v) => v.name);
        const writableVarNames = activeBuilderDraft.variables.filter((v) => v.kind !== 'derived').map((v) => v.name);

        const idInp = element('input', {
          type: 'text',
          value: formDraft.id || '',
          oninput: () => { formDraft.id = idInp.value.trim(); },
        });
        const titleInp = element('input', {
          type: 'text',
          value: formDraft.title || '',
          oninput: () => { formDraft.title = titleInp.value; },
        });
        const kindSel = element(
          'select',
          {
            onchange: () => {
              formDraft.kind = kindSel.value;
              redrawForm();
            },
          },
          WIDGET_KINDS.map((k) => element('option', { value: k, selected: formDraft.kind === k }, k)),
        );
        const colSpanInp = element('input', {
          type: 'number',
          min: '1',
          max: '12',
          value: String(formDraft.layout?.colSpan ?? 6),
          oninput: () => {
            const n = Number(colSpanInp.value);
            if (Number.isInteger(n) && n >= 1 && n <= 12) {
              const col = Math.min(formDraft.layout?.col ?? 1, Math.max(1, gridCols - n + 1));
              formDraft.layout = {
                col,
                row: formDraft.layout?.row ?? 1,
                colSpan: n,
                rowSpan: formDraft.layout?.rowSpan ?? 1,
              };
            }
          },
        });

        const makeVarSelect = (current, list, onChange, emptyLabel = '（不绑定）') => {
          const sel = element(
            'select',
            { onchange: () => onChange(sel.value) },
            element('option', { value: '' }, emptyLabel),
            ...list.map((vn) => element('option', { value: vn, selected: current === vn }, vn)),
          );
          return sel;
        };

        const extraFields = [];

        if (formDraft.kind === 'filter-bar') {
          extraFields.push(
            element(
              'label',
              { class: 'rw-inline-field' },
              element('span', {}, '输出筛选变量 (outputs.filter)'),
              makeVarSelect(formDraft.outputs.filter, writableVarNames, (v) => {
                if (v) formDraft.outputs.filter = v;
                else delete formDraft.outputs.filter;
              }),
            ),
          );
          const fieldsInp = element('input', {
            type: 'text',
            value: Array.isArray(formDraft.config.filterFields) ? formDraft.config.filterFields.join(', ') : '',
            placeholder: 'status, region',
            oninput: () => {
              const cols = fieldsInp.value.split(',').map((s) => s.trim()).filter(Boolean);
              if (cols.length) formDraft.config.filterFields = cols;
              else delete formDraft.config.filterFields;
            },
          });
          extraFields.push(element('label', { class: 'rw-inline-field' }, element('span', {}, '筛选字段 (filterFields)'), fieldsInp));
        } else if (formDraft.kind === 'metric-card') {
          extraFields.push(
            element(
              'label',
              { class: 'rw-inline-field' },
              element('span', {}, '指标值变量 (bindings.value)'),
              makeVarSelect(formDraft.bindings.value, allVarNames, (v) => {
                if (v) formDraft.bindings.value = v;
                else delete formDraft.bindings.value;
              }),
            ),
          );
          const fmtSel = element(
            'select',
            { onchange: () => { formDraft.config.format = fmtSel.value; } },
            METRIC_FORMATS.map((f) => element('option', { value: f, selected: (formDraft.config.format || 'number') === f }, f)),
          );
          const unitInp = element('input', {
            type: 'text',
            value: formDraft.config.unit || '',
            placeholder: '单位或币种（如 CNY / 条）',
            oninput: () => {
              const v = unitInp.value.trim();
              if (v) formDraft.config.unit = v;
              else delete formDraft.config.unit;
            },
          });
          extraFields.push(
            element('label', { class: 'rw-inline-field' }, element('span', {}, '格式 (format)'), fmtSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '单位 (unit)'), unitInp),
          );
        } else if (formDraft.kind === 'table') {
          extraFields.push(
            element(
              'label',
              { class: 'rw-inline-field' },
              element('span', {}, '对象集合变量 (bindings.objects)'),
              makeVarSelect(formDraft.bindings.objects, allVarNames, (v) => {
                if (v) formDraft.bindings.objects = v;
                else delete formDraft.bindings.objects;
              }),
            ),
            element(
              'label',
              { class: 'rw-inline-field' },
              element('span', {}, '选中输出变量 (outputs.selected)'),
              makeVarSelect(formDraft.outputs.selected, writableVarNames, (v) => {
                if (v) formDraft.outputs.selected = v;
                else delete formDraft.outputs.selected;
              }),
            ),
          );
          const colsInp = element('input', {
            type: 'text',
            value: Array.isArray(formDraft.columns) ? formDraft.columns.join(', ') : '',
            placeholder: '逗号分隔列名，留空自动推断',
            oninput: () => {
              const cols = colsInp.value.split(',').map((s) => s.trim()).filter(Boolean);
              if (cols.length) formDraft.columns = cols;
              else delete formDraft.columns;
            },
          });
          const pageInp = element('input', {
            type: 'number',
            min: '1',
            max: '200',
            value: String(formDraft.config.pageSize ?? 25),
            oninput: () => {
              const n = Number(pageInp.value);
              if (Number.isInteger(n) && n >= 1 && n <= 200) formDraft.config.pageSize = n;
            },
          });
          extraFields.push(
            element('label', { class: 'rw-inline-field' }, element('span', {}, '展示列 (columns)'), colsInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '每页条数 (pageSize)'), pageInp),
          );
        } else if (formDraft.kind === 'chart') {
          extraFields.push(
            element(
              'label',
              { class: 'rw-inline-field' },
              element('span', {}, '对象集合变量 (bindings.objects)'),
              makeVarSelect(formDraft.bindings.objects, allVarNames, (v) => {
                if (v) formDraft.bindings.objects = v;
                else delete formDraft.bindings.objects;
              }),
            ),
            element(
              'label',
              { class: 'rw-inline-field' },
              element('span', {}, '点击输出变量 (outputs.selected)'),
              makeVarSelect(formDraft.outputs.selected, writableVarNames, (v) => {
                if (v) formDraft.outputs.selected = v;
                else delete formDraft.outputs.selected;
              }),
            ),
          );
          const chartTypeSel = element(
            'select',
            { onchange: () => { formDraft.config.chartType = chartTypeSel.value; } },
            CHART_TYPES.map((ct) => element('option', { value: ct, selected: (formDraft.config.chartType || 'bar') === ct }, ct)),
          );
          const aggSel = element(
            'select',
            { onchange: () => { formDraft.config.aggOp = aggSel.value; } },
            AGG_OPS.map((op) => element('option', { value: op, selected: (formDraft.config.aggOp || 'count') === op }, op)),
          );
          const xInp = element('input', {
            type: 'text',
            value: formDraft.config.xField || '',
            placeholder: 'X 轴字段',
            oninput: () => {
              const v = xInp.value.trim();
              if (v) formDraft.config.xField = v;
              else delete formDraft.config.xField;
            },
          });
          const yInp = element('input', {
            type: 'text',
            value: formDraft.config.yField || '',
            placeholder: 'Y 轴数值字段（count 可留空）',
            oninput: () => {
              const v = yInp.value.trim();
              if (v) formDraft.config.yField = v;
              else delete formDraft.config.yField;
            },
          });
          extraFields.push(
            element('label', { class: 'rw-inline-field' }, element('span', {}, '图表类型 (chartType)'), chartTypeSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '聚合 (aggOp)'), aggSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, 'X 轴字段 (xField)'), xInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, 'Y 轴字段 (yField)'), yInp),
          );
        } else if (formDraft.kind === 'object-view') {
          extraFields.push(
            element(
              'label',
              { class: 'rw-inline-field' },
              element('span', {}, '对象引用变量 (bindings.object)'),
              makeVarSelect(formDraft.bindings.object, allVarNames, (v) => {
                if (v) formDraft.bindings.object = v;
                else delete formDraft.bindings.object;
              }),
            ),
          );
          const colsInp = element('input', {
            type: 'text',
            value: Array.isArray(formDraft.columns) ? formDraft.columns.join(', ') : '',
            placeholder: '展示字段（留空展示全部）',
            oninput: () => {
              const cols = colsInp.value.split(',').map((s) => s.trim()).filter(Boolean);
              if (cols.length) formDraft.columns = cols;
              else delete formDraft.columns;
            },
          });
          extraFields.push(element('label', { class: 'rw-inline-field' }, element('span', {}, '展示字段 (columns)'), colsInp));
        } else if (formDraft.kind === 'action-button') {
          const actionCtrl = actionTypeNames.length
            ? element(
                'select',
                {
                  onchange: () => {
                    const val = actionCtrl.value.trim();
                    if (val) formDraft.action = val;
                    else delete formDraft.action;
                  },
                },
                element('option', { value: '' }, '（选择 Ontology Action）'),
                ...actionTypeNames.map((act) =>
                  element('option', { value: act, selected: formDraft.action === act }, act),
                ),
              )
            : element('input', {
                type: 'text',
                value: formDraft.action || '',
                placeholder: 'ActionName',
                oninput: () => {
                  const val = actionCtrl.value.trim();
                  if (val) formDraft.action = val;
                  else delete formDraft.action;
                },
              });
          const labelInp = element('input', {
            type: 'text',
            value: formDraft.config.label || '',
            placeholder: '按钮文案',
            oninput: () => {
              const v = labelInp.value.trim();
              if (v) formDraft.config.label = v;
              else delete formDraft.config.label;
            },
          });
          const paramPairsText = Object.entries(formDraft.config.actionParamBindings ?? {})
            .map(([k, v]) => `${k}=${String(v)}`)
            .join(', ');
          const paramsInp = element('input', {
            type: 'text',
            value: paramPairsText,
            placeholder: 'param=varName 或 param=selected.id',
            oninput: () => {
              const map = {};
              for (const part of paramsInp.value.split(',')) {
                const eq = part.indexOf('=');
                if (eq > 0) {
                  const k = part.slice(0, eq).trim();
                  const v = part.slice(eq + 1).trim();
                  if (k && v) map[k] = v;
                }
              }
              if (Object.keys(map).length > 0) formDraft.config.actionParamBindings = map;
              else delete formDraft.config.actionParamBindings;
            },
          });
          const refreshInp = element('input', {
            type: 'text',
            value: Array.isArray(formDraft.config.refreshVars) ? formDraft.config.refreshVars.join(', ') : '',
            placeholder: '执行后刷新变量，如 records',
            oninput: () => {
              const list = refreshInp.value.split(',').map((s) => s.trim()).filter(Boolean);
              if (list.length) formDraft.config.refreshVars = list;
              else delete formDraft.config.refreshVars;
            },
          });
          extraFields.push(
            element('label', { class: 'rw-inline-field' }, element('span', {}, '本体操作 (action)'), actionCtrl),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '按钮文案 (label)'), labelInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '参数绑定 (actionParamBindings)'), paramsInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '刷新变量 (refreshVars)'), refreshInp),
          );
        }

        formBox.replaceChildren(
          element('h4', {}, existing ? `编辑组件 · ${existing.id}` : '新建交互组件'),
          element(
            'div',
            { class: 'rw-form-grid' },
            element('label', { class: 'rw-inline-field' }, element('span', {}, '组件 ID'), idInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '标题'), titleInp),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '组件类型 (kind)'), kindSel),
            element('label', { class: 'rw-inline-field' }, element('span', {}, '栅格列宽 (1..12)'), colSpanInp),
            ...extraFields,
          ),
          element(
            'div',
            { class: 'rw-form-actions' },
            button(
              existing ? '更新组件' : '添加组件',
              () => {
                if (typeof formDraft.objectType === 'string' && !formDraft.objectType.trim()) delete formDraft.objectType;
                if (typeof formDraft.action === 'string' && !formDraft.action.trim()) delete formDraft.action;
                if (Object.keys(formDraft.outputs).length === 0) delete formDraft.outputs;
                if (Object.keys(formDraft.config).length === 0) delete formDraft.config;
                if (existingIdx >= 0) activeBuilderDraft.widgets[existingIdx] = formDraft;
                else activeBuilderDraft.widgets.push(formDraft);
                activeBuilderDraft.widgets = packWidgetLayouts(
                  activeBuilderDraft.widgets,
                  activeBuilderDraft.layout?.columns ?? 12,
                );
                editingWidgetIdx = -1;
                renderEditor();
                validateAndUpdatePreview(true);
              },
              'primary',
            ),
            button('取消', () => {
              editingWidgetIdx = -1;
              renderEditor();
            }),
          ),
        );
      };

      redrawForm();
      return formBox;
    }

    function renderEditor() {
      const tabs = [
        ['variables', `变量 (${activeBuilderDraft.variables.length})`],
        ['widgets', `组件 (${activeBuilderDraft.widgets.length})`],
        ['json', 'JSON 定义'],
      ];
      editorNav.replaceChildren(
        ...tabs.map(([id, label]) =>
          button(
            label,
            () => {
              editorTab = id;
              renderEditor();
            },
            `workshop-tab${editorTab === id ? ' active' : ''}`,
          ),
        ),
      );

      if (editorTab === 'variables') {
        const list = element(
          'div',
          { class: 'rw-item-list' },
          activeBuilderDraft.variables.map((v, idx) => {
            const detailParts = [];
            if (v.objectType) detailParts.push(v.objectType);
            if (v.filterVar) detailParts.push(`filterVar=${v.filterVar}`);
            if (v.expression?.op) {
              detailParts.push(
                `${v.expression.op}(${v.expression.source || (v.expression.args ?? []).join(',')}${v.expression.property ? `.${v.expression.property}` : ''})`,
              );
            }
            return element(
              'div',
              { class: 'rw-item-row' },
              element(
                'div',
                { class: 'rw-item-main' },
                element('strong', {}, v.name),
                element('span', { class: 'badge' }, v.kind),
                detailParts.length ? element('span', { class: 'subtle' }, detailParts.join(' · ')) : null,
              ),
              element(
                'div',
                { class: 'rw-item-actions' },
                button('编辑', () => {
                  editingVarIdx = idx;
                  renderEditor();
                }, 'btn-compact'),
                button('删除', () => {
                  activeBuilderDraft.variables.splice(idx, 1);
                  if (editingVarIdx === idx) editingVarIdx = -1;
                  renderEditor();
                  validateAndUpdatePreview(true);
                }, 'btn-compact'),
              ),
            );
          }),
        );

        const addBtn = button('+ 添加变量', () => {
          editingVarIdx = -2;
          renderEditor();
        }, 'primary');

        editorBody.replaceChildren(
          element('div', { class: 'rw-editor-toolbar' }, element('span', { class: 'subtle' }, '定义响应式状态、对象集与声明式派生公式。'), addBtn),
          editingVarIdx === -2 ? renderVariableForm(-1) : editingVarIdx >= 0 ? renderVariableForm(editingVarIdx) : null,
          activeBuilderDraft.variables.length ? list : empty('尚未定义变量。'),
        );
      } else if (editorTab === 'widgets') {
        const list = element(
          'div',
          { class: 'rw-item-list' },
          activeBuilderDraft.widgets.map((w, idx) => {
            const bindSummary = [
              ...Object.entries(w.bindings ?? {}).map(([k, v]) => `in:${k}=${v}`),
              ...Object.entries(w.outputs ?? {}).map(([k, v]) => `out:${k}=${v}`),
            ].join(' · ');
            return element(
              'div',
              { class: 'rw-item-row' },
              element(
                'div',
                { class: 'rw-item-main' },
                element('strong', {}, w.title),
                element('span', { class: 'badge' }, w.kind),
                element('span', { class: 'subtle' }, bindSummary || w.id),
              ),
              element(
                'div',
                { class: 'rw-item-actions' },
                idx > 0 && button('↑', () => {
                  const [moved] = activeBuilderDraft.widgets.splice(idx, 1);
                  activeBuilderDraft.widgets.splice(idx - 1, 0, moved);
                  renderEditor();
                  validateAndUpdatePreview(true);
                }, 'btn-compact'),
                button('编辑', () => {
                  editingWidgetIdx = idx;
                  renderEditor();
                }, 'btn-compact'),
                button('删除', () => {
                  activeBuilderDraft.widgets.splice(idx, 1);
                  if (editingWidgetIdx === idx) editingWidgetIdx = -1;
                  renderEditor();
                  validateAndUpdatePreview(true);
                }, 'btn-compact'),
              ),
            );
          }),
        );

        const addBtn = button('+ 添加组件', () => {
          editingWidgetIdx = -2;
          renderEditor();
        }, 'primary');

        editorBody.replaceChildren(
          element('div', { class: 'rw-editor-toolbar' }, element('span', { class: 'subtle' }, '组合筛选栏、表格、指标卡、Canvas 图表、对象检视器与操作按钮。'), addBtn),
          editingWidgetIdx === -2 ? renderWidgetForm(-1) : editingWidgetIdx >= 0 ? renderWidgetForm(editingWidgetIdx) : null,
          activeBuilderDraft.widgets.length ? list : empty('尚未添加组件。'),
        );
      } else {
        const jsonArea = element('textarea', {
          class: 'rw-json-editor',
          'data-testid': 'rw-builder-json',
          spellcheck: 'false',
          rows: '16',
        });
        jsonArea.value = JSON.stringify(activeBuilderDraft, null, 2);
        const applyJsonBtn = button(
          '应用 JSON 并校验预览',
          () => {
            let parsed;
            try {
              parsed = JSON.parse(jsonArea.value);
            } catch (err) {
              validationBanner.className = 'rw-validation-banner is-invalid';
              validationBanner.textContent = `✕ JSON 解析失败：${err instanceof Error ? err.message : String(err)}`;
              return;
            }
            activeBuilderDraft = parsed;
            idInput.value = parsed?.id || '';
            titleInput.value = parsed?.title || '';
            versionInput.value = parsed?.version || '1.0.0';
            descInput.value = parsed?.description || '';
            validateAndUpdatePreview(true);
          },
          'primary',
        );
        editorBody.replaceChildren(
          element('div', { class: 'rw-editor-toolbar' }, element('span', { class: 'subtle' }, '直接编辑或粘贴标准 WorkshopApp JSON。'), applyJsonBtn),
          jsonArea,
        );
      }
    }

    previewHeader.replaceChildren(
      element('h3', {}, '实时交互预览'),
      element('span', { class: 'subtle' }, `连接实时本体 ${ontology}${organization ? ` · 组织 ${organization}` : ''}`),
    );

    host.replaceChildren(
      metaBar,
      element(
        'div',
        { class: 'rw-builder-workspace' },
        surface(editorNav, editorBody),
        surface(previewHeader, previewInspectorHost, previewCanvasHost),
      ),
    );

    renderEditor();
    validateAndUpdatePreview(true);
  }

  const home = (rawTab = 'installed') => {
    const activeTab = typeof rawTab === 'string' ? rawTab : 'installed';
    teardownReactiveMount();
    const tabContent = element('div', { class: 'workshop-mode-content' });

    const newAppBtn = button(
      '+ 新建响应式应用',
      () => {
        activeBuilderDraft = createDefaultWorkshopAppDraft(model);
        home('builder');
      },
      'primary',
    );
    newAppBtn.dataset.testid = 'workshop-new-reactive-btn';

    const modeTabs = [
      { id: 'installed', label: `已安装应用 (${items.length})`, testId: 'workshop-installed-tab' },
      { id: 'reactive', label: '响应式应用', testId: 'workshop-reactive-apps-tab' },
      { id: 'builder', label: '应用构建器', testId: 'workshop-reactive-builder-tab' },
    ];

    const modeBar = element(
      'div',
      { class: 'workshop-tabs workshop-mode-tabs', role: 'tablist', 'aria-label': '业务应用模式切换' },
      modeTabs.map((tab) => {
        const btn = button(
          tab.label,
          () => home(tab.id),
          `workshop-tab${activeTab === tab.id ? ' active' : ''}`,
        );
        btn.dataset.testid = tab.testId;
        btn.setAttribute('role', 'tab');
        btn.setAttribute('aria-selected', String(activeTab === tab.id));
        return btn;
      }),
    );

    container.replaceChildren(
      heading('业务应用', '选择已安装的业务应用，或使用响应式 Workshop 构建器创建实时交互应用。', newAppBtn),
      modeBar,
      tabContent,
    );

    if (activeTab === 'installed') {
      tabContent.replaceChildren(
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
      return;
    }

    if (activeTab === 'builder') {
      renderReactiveBuilderInto(tabContent);
      return;
    }

    // Reactive WorkshopApps list tab (lazy-loads list_workshop_apps)
    tabContent.replaceChildren(surface(empty('正在加载响应式 Workshop 应用…')));
    void loadReactiveApps(true).then((appsList) => {
      if (!tabContent.isConnected) return;
      if (!reactivePersistenceAvailable) {
        tabContent.replaceChildren(
          surface(
            element(
              'div',
              { class: 'rw-fallback-card' },
              element('strong', {}, '当前后端尚未启用 list_workshop_apps 持久化接口'),
              element('p', { class: 'subtle' }, '您仍可立即进入「应用构建器」编排响应式变量与多组件看板，并连接当前本体实时预览与执行操作。'),
              element(
                'div',
                { class: 'actions' },
                button('打开应用构建器', () => home('builder'), 'primary'),
              ),
            ),
          ),
        );
        return;
      }
      if (!appsList.length) {
        tabContent.replaceChildren(
          surface(
            element(
              'div',
              { class: 'rw-fallback-card' },
              element('strong', {}, '当前作用域尚无已保存的响应式 Workshop 应用'),
              element('p', { class: 'subtle' }, '通过可视化构建器组合筛选栏、表格、指标卡、Canvas 图表、对象详情与操作按钮。'),
              element(
                'div',
                { class: 'actions' },
                button('+ 创建第一个响应式应用', () => {
                  activeBuilderDraft = createDefaultWorkshopAppDraft(model);
                  home('builder');
                }, 'primary'),
              ),
            ),
          ),
        );
        return;
      }
      tabContent.replaceChildren(
        element(
          'div',
          { class: 'app-grid', 'data-testid': 'reactive-apps-grid' },
          appsList.map((entry) => {
            const spec = entry.app ?? entry;
            const varCount = Array.isArray(spec.variables) ? spec.variables.length : 0;
            const widgetCount = Array.isArray(spec.widgets) ? spec.widgets.length : 0;
            return element(
              'article',
              { class: 'app-card', 'data-workshop-app-id': entry.id || spec.id },
              element(
                'div',
                { class: 'app-card-head' },
                element('h2', { class: 'app-card-title' }, entry.title || spec.title || entry.id),
                element('span', { class: 'badge' }, `v${entry.version || spec.version || '1.0.0'}`),
              ),
              (entry.description || spec.description) &&
                element('p', { class: 'subtle' }, entry.description || spec.description),
              element(
                'div',
                { class: 'app-card-stats' },
                element('span', { class: 'app-stat-chip' }, `${varCount} 响应式变量`),
                element('span', { class: 'app-stat-chip' }, `${widgetCount} 交互组件`),
              ),
              element(
                'div',
                { class: 'app-card-footer' },
                button('编辑', () => {
                  activeBuilderDraft = structuredClone(spec);
                  home('builder');
                }),
                button('打开运行', () => openReactiveApp(entry), 'primary'),
              ),
            );
          }),
        ),
      );
    });
  };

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
