// Global Quick-Jump Command Palette (Cmd/Ctrl+P) for MDN Foundry Ontology Workbench.
// Zero external dependencies, zero SVG, pure safe DOM node APIs only.

export const WORKBENCH_VIEW_ITEMS = [
  {
    id: 'view:solutionViews',
    page: 'solutionViews',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '业务应用',
    subtitle: 'Workshop · 已安装业务应用、指标与审批队列',
    keywords: 'solution views workshop app 业务应用 审批 指标',
    memberAllowed: true,
  },
  {
    id: 'view:published',
    page: 'published',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '已发布流程',
    subtitle: 'Published Workflows · 已发布业务流程入口',
    keywords: 'published workflows 已发布流程',
    memberAllowed: true,
  },
  {
    id: 'view:objects',
    page: 'objects',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '对象探索',
    subtitle: 'Objects Explorer · 查询、筛选与检视实时业务对象',
    keywords: 'objects explorer search 对象探索 查询 检索',
    memberAllowed: false,
  },
  {
    id: 'view:sqlStudio',
    page: 'sqlStudio',
    category: 'view',
    categoryLabel: '工作区视图',
    title: 'SQL Studio',
    subtitle: 'Ontology SQL · 只读 SQL 分析与推演工作台',
    keywords: 'sql studio query ontology sql 分析 推演',
    memberAllowed: false,
  },
  {
    id: 'view:graph',
    page: 'graph',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '关系与模拟',
    subtitle: 'Relations & Simulation · 交互式对象关系图谱',
    keywords: 'graph relations simulation canvas 关系与模拟 图谱',
    memberAllowed: false,
  },
  {
    id: 'view:scenarios',
    page: 'scenarios',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '方案比较',
    subtitle: 'Scenarios · 多方案沙箱推演与差异对比',
    keywords: 'scenarios compare evaluation 方案比较 推演',
    memberAllowed: false,
  },
  {
    id: 'view:functionInvocations',
    page: 'functionInvocations',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '函数调用',
    subtitle: 'Functions · 调试并运行已发布本体函数',
    keywords: 'functions invocations sandbox 函数调用',
    memberAllowed: false,
  },
  {
    id: 'view:pipelines',
    page: 'pipelines',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '数据管道 / Pipeline Builder',
    subtitle: 'Visual Pipeline Builder DAG · 数据连接、构建与隔离行',
    keywords: 'pipelines builder dag etl 数据管道 导入 隔离行',
    memberAllowed: false,
  },
  {
    id: 'view:model',
    page: 'model',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '本体建模',
    subtitle: 'Ontology Model · 对象类型、关系图谱与分支提案',
    keywords: 'model schema ontology graph 本体建模 对象类型 关系',
    memberAllowed: false,
  },
  {
    id: 'view:rules',
    page: 'rules',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '规则与监测',
    subtitle: 'Automations & Rules · 自动化规则与状态观测',
    keywords: 'rules automations observation 规则与监测 自动化',
    memberAllowed: false,
    requiresWorkflowAuthoring: true,
  },
  {
    id: 'view:processes',
    page: 'processes',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '流程运行 / Machinery',
    subtitle: 'Machinery Canvas · 流程挖掘、任务与自动化运行记录',
    keywords: 'processes machinery tasks workflows 流程运行 流程分析',
    memberAllowed: false,
  },
  {
    id: 'view:governanceBundles',
    page: 'governanceBundles',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '变更与门禁',
    subtitle: 'Governance & Candidate Bundles · 候选包审核与发布门禁',
    keywords: 'governance bundles release gate 变更与门禁 治理',
    memberAllowed: false,
  },
  {
    id: 'view:aipEvolve',
    page: 'aipEvolve',
    category: 'view',
    categoryLabel: '工作区视图',
    title: 'AIP Evolve',
    subtitle: 'AIP Evolve · 多专家工作流模型与提示词受控演进、对比试验与发布',
    keywords: 'aip evolve workflow trial model prompt 演进 试验 优化',
    memberAllowed: false,
  },
  {
    id: 'view:organizations',
    page: 'organizations',
    category: 'view',
    categoryLabel: '工作区视图',
    title: '组织与协作',
    subtitle: 'Organizations · 切换组织作用域与成员权限',
    keywords: 'organizations scope members 组织与协作 作用域',
    memberAllowed: false,
  },
];

export const COMMAND_AIFDE_MODES = [
  {
    id: 'ontology_assistant',
    label: '本体业务助手',
    enLabel: 'Ontology Assistant',
    subtitle: 'AI FDE · 业务查改与受控确认 · 日常对象问答与 Action 操作',
    keywords: 'ai fde ontology assistant business action 本体业务助手 查改 助手',
  },
  {
    id: 'data_integration',
    label: '数据集成',
    enLabel: 'Data Integration',
    subtitle: 'AI FDE · 隔离草稿干跑 · CSV/JSON 与 Pipeline Builder DAG',
    keywords: 'ai fde data integration pipeline csv 数据集成 管道',
  },
  {
    id: 'ontology_editing',
    label: '本体建模',
    enLabel: 'Ontology Editing',
    subtitle: 'AI FDE · 隔离分支校验 · Schema 补丁与四眼提案',
    keywords: 'ai fde ontology editing schema branch 本体建模 分支',
  },
  {
    id: 'functions_editing',
    label: '函数编写',
    enLabel: 'Functions Editing',
    subtitle: 'AI FDE · 隔离沙箱单测 · 行变换与查询函数开发',
    keywords: 'ai fde functions editing sandbox unit test 函数编写 沙箱',
  },
  {
    id: 'workshop_builder',
    label: '应用构建',
    enLabel: 'Workshop Builder',
    subtitle: 'AI FDE · 只读实时预览 · 声明式 Workshop 业务视图',
    keywords: 'ai fde workshop builder preview 应用构建 视图',
  },
  {
    id: 'governance_triage',
    label: '治理排查',
    enLabel: 'Governance Triage',
    subtitle: 'AI FDE · 只读根因定位 · SLA 瓶颈与隔离行排查',
    keywords: 'ai fde governance triage sla quarantine 治理排查 根因',
  },
  {
    id: 'exploration',
    label: '只读探索',
    enLabel: 'Exploration',
    subtitle: 'AI FDE · 只读问答 · 本体关系解释与 Ontology SQL',
    keywords: 'ai fde exploration sql qa 只读探索 问答',
  },
  {
    id: 'evolve',
    label: 'AIP 演进',
    enLabel: 'AIP Evolve',
    subtitle: 'AI FDE · 隔离试验 · 多专家工作流模型与提示词演进',
    keywords: 'ai fde aip evolve workflow model prompt 演进 试验 优化',
  },
];

const CATEGORY_ORDER = {
  view: 0,
  objectType: 1,
  pipeline: 2,
  process: 3,
  aifdeMode: 4,
};

/**
 * Pure fuzzy string matcher returning match flag, score, and highlighted character indices.
 * Supports exact prefix, word boundary, contiguous substring, and subsequence matching.
 */
export function fuzzyMatch(rawQuery, rawText) {
  const query = String(rawQuery ?? '').trim().toLowerCase();
  const text = String(rawText ?? '');
  if (!query) return { matched: true, score: 1, indices: [] };
  if (!text) return { matched: false, score: 0, indices: [] };

  const lower = text.toLowerCase();

  // 1. Exact match
  if (lower === query) {
    return {
      matched: true,
      score: 1200,
      indices: Array.from({ length: query.length }, (_, i) => i),
    };
  }

  // 2. Prefix match
  if (lower.startsWith(query)) {
    return {
      matched: true,
      score: 1000 - Math.min(200, text.length - query.length),
      indices: Array.from({ length: query.length }, (_, i) => i),
    };
  }

  // 3. Contiguous substring match
  const subIdx = lower.indexOf(query);
  if (subIdx !== -1) {
    const prevCh = subIdx > 0 ? text[subIdx - 1] : ' ';
    const atBoundary = /[\s/_.:-]/.test(prevCh) || (/[a-z]/.test(prevCh) && /[A-Z]/.test(text[subIdx]));
    return {
      matched: true,
      score: (atBoundary ? 840 : 700) - Math.min(180, subIdx * 3) - Math.min(80, text.length * 0.5),
      indices: Array.from({ length: query.length }, (_, i) => subIdx + i),
    };
  }

  // 4. Subsequence fuzzy match (e.g. "cd" -> "CustomerDeal", "pb" -> "Pipeline Builder")
  const indices = [];
  let qi = 0;
  let score = 420;
  let consecutive = 0;

  for (let ti = 0; ti < lower.length && qi < query.length; ti++) {
    if (lower[ti] === query[qi]) {
      indices.push(ti);
      const prevCh = ti > 0 ? text[ti - 1] : ' ';
      const isBoundary =
        ti === 0 ||
        /[\s/_.:-]/.test(prevCh) ||
        (/[a-z]/.test(prevCh) && /[A-Z]/.test(text[ti]));
      if (isBoundary) score += 28;
      if (indices.length > 1 && indices[indices.length - 1] === indices[indices.length - 2] + 1) {
        consecutive++;
        score += 18 + consecutive * 4;
      } else {
        consecutive = 0;
      }
      qi++;
    }
  }

  if (qi < query.length) {
    return { matched: false, score: 0, indices: [] };
  }

  const span = indices[indices.length - 1] - indices[0] + 1;
  score -= Math.min(160, (span - query.length) * 3);
  score -= Math.min(80, indices[0] * 1.5);
  return { matched: true, score: Math.max(10, Math.round(score)), indices };
}

/**
 * Build the complete searchable catalog across Views, ObjectTypes, Pipelines,
 * Machinery Processes, and AI FDE Modes.
 */
export function buildCommandCatalog({
  membership = null,
  model = null,
  pipelines = [],
  processes = [],
  modes = COMMAND_AIFDE_MODES,
  activePage = 'objects',
} = {}) {
  const isMember = membership?.role === 'member';
  const canAuthorWorkflows = membership?.canAuthorWorkflows !== false;
  const items = [];

  for (const v of WORKBENCH_VIEW_ITEMS) {
    if (isMember && !v.memberAllowed) continue;
    if (v.requiresWorkflowAuthoring && !canAuthorWorkflows) continue;
    items.push({
      ...v,
      badge: v.page === activePage ? '当前视图' : '视图',
      kind: 'view',
    });
  }

  if (!isMember) {
    for (const ot of model?.objectTypes ?? []) {
      const propCount = Object.keys(ot.properties ?? {}).length;
      const display = ot.displayName && ot.displayName !== ot.apiName
        ? `${ot.displayName} (${ot.apiName})`
        : ot.apiName;
      items.push({
        id: `objectType:${ot.apiName}`,
        category: 'objectType',
        categoryLabel: '对象类型',
        kind: 'objectType',
        title: display,
        subtitle: ot.description || `主键 ${ot.primaryKey || 'id'} · ${propCount} 个属性`,
        badge: `${propCount} 属性`,
        keywords: `${ot.apiName} ${ot.displayName || ''} ${ot.description || ''} object type 对象`,
        apiName: ot.apiName,
        hint: 'Enter 探索 · Shift+Enter 建模',
      });
    }

    for (const pipe of pipelines ?? []) {
      if (!pipe?.id && !pipe?.name) continue;
      const target = pipe.definition?.output?.objectType || pipe.targetObjectType || '';
      const stepsCount = Array.isArray(pipe.definition?.steps) ? pipe.definition.steps.length : 0;
      items.push({
        id: `pipeline:${pipe.id || pipe.name}`,
        category: 'pipeline',
        categoryLabel: '数据管道',
        kind: 'pipeline',
        title: pipe.name || pipe.id,
        subtitle: target
          ? `Pipeline Builder DAG · 输出 -> ${target}${stepsCount ? ` · ${stepsCount} 步` : ''}`
          : `Pipeline Builder DAG · v${pipe.version ?? 1}`,
        badge: `v${pipe.version ?? 1}`,
        keywords: `${pipe.name || ''} ${pipe.id || ''} ${target} pipeline dag 管道`,
        pipelineId: pipe.id,
        hint: '打开 DAG 画布',
      });
    }

    for (const proc of processes ?? []) {
      const procType = typeof proc === 'string' ? proc : proc?.type || proc?.name || proc?.id || proc?.processName;
      if (!procType) continue;
      const label = typeof proc === 'object' ? (proc.name || proc.title || proc.displayName || procType) : procType;
      const stateCount = Array.isArray(proc?.states) ? proc.states.length : proc?.stateCount;
      items.push({
        id: `process:${procType}`,
        category: 'process',
        categoryLabel: 'Machinery 流程',
        kind: 'process',
        title: label === procType ? procType : `${label} (${procType})`,
        subtitle: stateCount
          ? `Machinery 流程分析画布 · ${stateCount} 个状态节点`
          : 'Machinery 流程分析画布',
        badge: 'Machinery',
        keywords: `${procType} ${label} machinery process 流程`,
        processName: procType,
        hint: '打开流程画布',
      });
    }
  }

  for (const mode of modes ?? COMMAND_AIFDE_MODES) {
    items.push({
      id: `aifdeMode:${mode.id}`,
      category: 'aifdeMode',
      categoryLabel: 'AI FDE 模式',
      kind: 'aifdeMode',
      title: `${mode.label} · ${mode.enLabel || mode.id}`,
      subtitle: mode.subtitle || mode.description || `打开 AI FDE 并切换至「${mode.label}」模式`,
      badge: 'AI FDE',
      keywords: `${mode.id} ${mode.label} ${mode.enLabel || ''} ${mode.keywords || ''} aifde`,
      modeId: mode.id,
      hint: '打开抽屉并切换',
    });
  }

  return items;
}

/**
 * Filter and rank command catalog items for a query string.
 */
export function rankCommands(catalog, rawQuery) {
  const query = String(rawQuery ?? '').trim();
  if (!query) {
    return catalog.map((item) => ({
      item,
      score: 100 - (CATEGORY_ORDER[item.category] ?? 9) * 10,
      titleIndices: [],
    }));
  }

  // Support multi-term queries (all space-separated tokens must match somewhere).
  const tokens = query.toLowerCase().split(/\s+/).filter(Boolean);
  const results = [];

  for (const item of catalog) {
    const titleMatch = fuzzyMatch(query, item.title);
    const subMatch = fuzzyMatch(query, item.subtitle || '');
    const kwMatch = fuzzyMatch(query, item.keywords || '');

    let bestScore = 0;
    let titleIndices = [];

    if (titleMatch.matched) {
      bestScore = Math.max(bestScore, titleMatch.score + 220);
      titleIndices = titleMatch.indices;
    }
    if (subMatch.matched) {
      bestScore = Math.max(bestScore, subMatch.score + 60);
    }
    if (kwMatch.matched) {
      bestScore = Math.max(bestScore, kwMatch.score);
    }

    if (bestScore === 0 && tokens.length > 1) {
      const haystack = `${item.title} ${item.subtitle || ''} ${item.keywords || ''}`.toLowerCase();
      if (tokens.every((tok) => haystack.includes(tok))) {
        bestScore = 320;
      }
    }

    if (bestScore > 0) {
      results.push({ item, score: bestScore, titleIndices });
    }
  }

  results.sort((a, b) => {
    if (b.score !== a.score) return b.score - a.score;
    const catDiff = (CATEGORY_ORDER[a.item.category] ?? 9) - (CATEGORY_ORDER[b.item.category] ?? 9);
    if (catDiff !== 0) return catDiff;
    return String(a.item.title).localeCompare(String(b.item.title));
  });

  return results;
}

function renderHighlightedText(element, text, indices) {
  const frag = document.createDocumentFragment();
  if (!indices || !indices.length) {
    frag.append(document.createTextNode(text));
    return frag;
  }
  const hiSet = new Set(indices);
  let i = 0;
  while (i < text.length) {
    const isHi = hiSet.has(i);
    let j = i + 1;
    while (j < text.length && hiSet.has(j) === isHi) j++;
    const slice = text.slice(i, j);
    frag.append(isHi ? element('mark', { class: 'cmd-hl' }, slice) : document.createTextNode(slice));
    i = j;
  }
  return frag;
}

/**
 * Mount and manage the global Cmd/Ctrl+P Command Palette.
 */
export function createCommandPalette({
  element,
  state,
  navigate,
  openObjectType,
  openModelObjectType,
  openPipelineBuilder,
  openMachineryProcess,
  openAiFdeMode,
  getDynamicResources,
}) {
  const isMac = typeof navigator !== 'undefined' && /Mac|iPhone|iPad|iPod/i.test(navigator.platform || navigator.userAgent || '');
  const shortcutLabel = isMac ? '⌘P' : 'Ctrl+P';

  let dialogEl = null;
  let triggerBtn = null;
  let inputEl = null;
  let listEl = null;
  let countEl = null;
  let activeIndex = 0;
  let visibleResults = [];
  let cachedPipelines = [];
  let cachedProcesses = [];
  let previousFocus = null;
  let dynamicFetchSeq = 0;

  function buildList() {
    const catalog = buildCommandCatalog({
      membership: state.membership,
      model: state.model,
      pipelines: cachedPipelines,
      processes: cachedProcesses,
      activePage: state.page,
    });
    visibleResults = rankCommands(catalog, inputEl?.value ?? '');
    if (activeIndex >= visibleResults.length) {
      activeIndex = Math.max(0, visibleResults.length - 1);
    }
    if (countEl) {
      countEl.textContent = `${visibleResults.length} 项匹配`;
    }

    if (!listEl) return;
    if (!visibleResults.length) {
      listEl.replaceChildren(
        element(
          'div',
          { class: 'cmd-empty' },
          element('strong', {}, '没有匹配的视图、对象或操作'),
          element('span', {}, '尝试输入对象名称、管道名、流程名或 AI FDE 模式（如「函数编写」「SQL」）。'),
        ),
      );
      inputEl?.removeAttribute('aria-activedescendant');
      return;
    }

    const frag = document.createDocumentFragment();
    const showCategoryHeaders = !(inputEl?.value ?? '').trim();
    let lastCategory = null;

    visibleResults.forEach((entry, idx) => {
      const { item, titleIndices } = entry;
      if (showCategoryHeaders && item.category !== lastCategory) {
        lastCategory = item.category;
        frag.append(element('div', { class: 'cmd-group-label', role: 'presentation' }, item.categoryLabel));
      }

      const optionId = `cmd-opt-${idx}`;
      const isActive = idx === activeIndex;
      const titleNode = element('span', { class: 'cmd-item-title' });
      titleNode.append(renderHighlightedText(element, item.title, titleIndices));

      const rightChildren = [];
      if (item.kind === 'objectType') {
        rightChildren.push(
          element(
            'button',
            {
              type: 'button',
              class: 'cmd-inline-chip',
              title: '在本体建模中检视 (Shift+Enter)',
              onclick: (ev) => {
                ev.stopPropagation();
                executeItem(item, { shiftKey: true });
              },
            },
            '建模',
          ),
        );
      }
      if (item.badge) {
        rightChildren.push(element('span', { class: `cmd-badge cmd-badge-${item.category}` }, item.badge));
      }

      const row = element(
        'div',
        {
          id: optionId,
          class: `cmd-item${isActive ? ' active' : ''}`,
          role: 'option',
          'aria-selected': String(isActive),
          'data-cmd-id': item.id,
          'data-cmd-category': item.category,
          onmouseenter: () => {
            if (activeIndex !== idx) {
              activeIndex = idx;
              syncActiveRow(false);
            }
          },
          onclick: (ev) => executeItem(item, { shiftKey: ev.shiftKey }),
        },
        element(
          'div',
          { class: 'cmd-item-main' },
          element(
            'div',
            { class: 'cmd-item-head' },
            element('span', { class: `cmd-dot cmd-dot-${item.category}`, 'aria-hidden': 'true' }),
            titleNode,
          ),
          item.subtitle && element('div', { class: 'cmd-item-sub' }, item.subtitle),
        ),
        element('div', { class: 'cmd-item-right' }, ...rightChildren),
      );

      frag.append(row);
    });

    listEl.replaceChildren(frag);
    syncActiveRow(false);
  }

  function syncActiveRow(scrollIntoView = true) {
    if (!listEl) return;
    const rows = listEl.querySelectorAll('.cmd-item');
    rows.forEach((row, idx) => {
      const active = idx === activeIndex;
      row.classList.toggle('active', active);
      row.setAttribute('aria-selected', String(active));
      if (active) {
        inputEl?.setAttribute('aria-activedescendant', row.id);
        if (scrollIntoView) row.scrollIntoView({ block: 'nearest' });
      }
    });
  }

  function close() {
    if (dialogEl?.open) {
      dialogEl.close();
    }
    if (previousFocus && typeof previousFocus.focus === 'function' && previousFocus.isConnected) {
      previousFocus.focus();
    }
    previousFocus = null;
  }

  function executeItem(item, { shiftKey = false } = {}) {
    if (!item) return;
    close();
    if (item.kind === 'view') {
      void navigate(item.page);
    } else if (item.kind === 'objectType') {
      if (shiftKey) {
        void openModelObjectType?.(item.apiName);
      } else {
        void openObjectType?.(item.apiName);
      }
    } else if (item.kind === 'pipeline') {
      void openPipelineBuilder?.(item.pipelineId);
    } else if (item.kind === 'process') {
      void openMachineryProcess?.(item.processName);
    } else if (item.kind === 'aifdeMode') {
      void openAiFdeMode?.(item.modeId);
    }
  }

  async function refreshDynamicCatalog() {
    const authed = state.isAuthenticated ? state.isAuthenticated() : Boolean(state.token || state.sessionInfo);
    if (!authed || typeof getDynamicResources !== 'function') return;
    const seq = ++dynamicFetchSeq;
    try {
      const res = await getDynamicResources();
      if (seq !== dynamicFetchSeq) return;
      cachedPipelines = Array.isArray(res?.pipelines) ? res.pipelines : [];
      cachedProcesses = Array.isArray(res?.processes) ? res.processes : [];
      if (dialogEl?.open) {
        buildList();
      }
    } catch {
      // Ignore background catalog refresh errors cleanly.
    }
  }

  function open() {
    const authed = state.isAuthenticated ? state.isAuthenticated() : Boolean(state.token || state.sessionInfo);
    if (!authed || !dialogEl) return;
    if (dialogEl.open) {
      inputEl?.focus();
      inputEl?.select();
      return;
    }
    previousFocus = document.activeElement;
    activeIndex = 0;
    if (inputEl) inputEl.value = '';
    buildList();
    dialogEl.showModal();
    inputEl?.focus();
    void refreshDynamicCatalog();
  }

  function toggle() {
    if (dialogEl?.open) close();
    else open();
  }

  function syncTriggerVisibility() {
    const authed = state.isAuthenticated ? state.isAuthenticated() : Boolean(state.token || state.sessionInfo);
    if (triggerBtn) {
      triggerBtn.hidden = !authed;
    }
  }

  function mount() {
    // 1. Mount topbar quick-jump search pill right next to AI FDE ⌘K
    const controls = document.querySelector('.topbar-controls');
    if (controls && !document.querySelector('#command-palette-trigger')) {
      triggerBtn = element(
        'button',
        {
          id: 'command-palette-trigger',
          type: 'button',
          class: 'cmd-palette-trigger',
          'data-testid': 'command-palette-trigger',
          title: `全局快速跳转 (${shortcutLabel})`,
          'aria-label': `搜索 / 跳转 (${shortcutLabel})`,
          hidden: !(state.isAuthenticated ? state.isAuthenticated() : Boolean(state.token || state.sessionInfo)),
          onclick: () => open(),
        },
        element('span', { class: 'cmd-trigger-label' }, '搜索 / 跳转'),
        element('kbd', { class: 'cmd-kbd' }, shortcutLabel),
      );
      const aiToggle = controls.querySelector('#ai-fde-toggle');
      const connectionPill = controls.querySelector('#connection');
      const anchor = aiToggle || connectionPill;
      if (anchor) {
        controls.insertBefore(triggerBtn, anchor);
      } else {
        controls.prepend(triggerBtn);
      }
    }

    // 2. Mount native <dialog> command palette overlay (zero SVG, pure DOM node APIs)
    inputEl = element('input', {
      id: 'command-palette-input',
      type: 'search',
      class: 'cmd-input',
      placeholder: '搜索视图、对象类型、数据管道、Machinery 流程或 AI FDE 模式…',
      autocomplete: 'off',
      spellcheck: 'false',
      role: 'combobox',
      'aria-expanded': 'true',
      'aria-controls': 'command-palette-list',
      'aria-label': '全局快速跳转搜索',
    });

    countEl = element('span', { class: 'cmd-count' }, '');
    listEl = element('div', {
      id: 'command-palette-list',
      class: 'cmd-list',
      role: 'listbox',
      'aria-label': '快速跳转结果列表',
    });

    const footer = element(
      'footer',
      { class: 'cmd-footer' },
      element(
        'div',
        { class: 'cmd-footer-hints' },
        element('span', {}, element('kbd', { class: 'cmd-kbd' }, '↑↓'), ' 选择'),
        element('span', {}, element('kbd', { class: 'cmd-kbd' }, 'Enter'), ' 跳转'),
        element('span', {}, element('kbd', { class: 'cmd-kbd' }, 'Shift+Enter'), ' 建模'),
        element('span', {}, element('kbd', { class: 'cmd-kbd' }, 'Esc'), ' 关闭'),
      ),
      countEl,
    );

    dialogEl = element(
      'dialog',
      {
        id: 'command-palette',
        class: 'cmd-palette-dialog',
        'data-testid': 'command-palette',
        'aria-label': '全局快速跳转命令面板',
      },
      element(
        'div',
        { class: 'cmd-palette-shell' },
        element(
          'div',
          { class: 'cmd-header' },
          element('span', { class: 'cmd-prompt-glyph', 'aria-hidden': 'true' }, '⌘'),
          inputEl,
          element('kbd', { class: 'cmd-kbd' }, 'Esc'),
        ),
        listEl,
        footer,
      ),
    );

    // Clicking backdrop closes the dialog cleanly.
    dialogEl.addEventListener('click', (event) => {
      if (event.target === dialogEl) close();
    });

    inputEl.addEventListener('input', () => {
      activeIndex = 0;
      buildList();
    });

    inputEl.addEventListener('keydown', (event) => {
      if (event.key === 'ArrowDown') {
        event.preventDefault();
        if (visibleResults.length > 0) {
          activeIndex = (activeIndex + 1) % visibleResults.length;
          syncActiveRow(true);
        }
      } else if (event.key === 'ArrowUp') {
        event.preventDefault();
        if (visibleResults.length > 0) {
          activeIndex = (activeIndex - 1 + visibleResults.length) % visibleResults.length;
          syncActiveRow(true);
        }
      } else if (event.key === 'Enter') {
        event.preventDefault();
        const chosen = visibleResults[activeIndex]?.item;
        if (chosen) executeItem(chosen, { shiftKey: event.shiftKey });
      } else if (event.key === 'Escape') {
        event.preventDefault();
        event.stopPropagation();
        close();
      }
    });

    document.body.append(dialogEl);

    // 3. Global Cmd/Ctrl+P shortcut (strictly preserves Cmd/Ctrl+K for AI FDE Drawer!)
    window.addEventListener(
      'keydown',
      (event) => {
        const authed = state.isAuthenticated ? state.isAuthenticated() : Boolean(state.token || state.sessionInfo);
        if (!authed) return;
        if (
          (event.metaKey || event.ctrlKey) &&
          !event.altKey &&
          !event.shiftKey &&
          event.key.toLowerCase() === 'p'
        ) {
          event.preventDefault();
          toggle();
        }
      },
      true,
    );
  }

  mount();

  return {
    open,
    close,
    toggle,
    isOpen: () => Boolean(dialogEl?.open),
    onConnected: () => {
      syncTriggerVisibility();
      cachedPipelines = [];
      cachedProcesses = [];
    },
    onDisconnected: () => {
      close();
      syncTriggerVisibility();
      cachedPipelines = [];
      cachedProcesses = [];
    },
    setDynamicResources: ({ pipelines, processes } = {}) => {
      if (Array.isArray(pipelines)) cachedPipelines = pipelines;
      if (Array.isArray(processes)) cachedProcesses = processes;
      if (dialogEl?.open) buildList();
    },
  };
}
