const $ = (selector) => document.querySelector(selector);
const LOGGED_OUT_FLAG_KEY = 'foundry_workbench_logged_out';
const state = {
  token: null,
  authMode: null,
  csrfToken: null,
  sessionInfo: null,
  workbenchConfig: null,
  identity: null,
  ontology: null,
  organization: null,
  organizations: [],
  page: 'objects',
  model: null,
  membership: null,
  raw: null,
  scenario: null,
  selected: null,
  rows: [],
  cursor: undefined,
  session: null,
  activeType: null,
  lastError: null,
  pendingPipelineDraft: null,
  pendingPipelineId: null,
  pendingModelObjectType: null,
  pendingMachineryProcess: null,
  pendingSqlDraft: null,
  pendingWorkshopPreview: null,
  lastRequestMeta: null,
};
function isWorkbenchAuthenticated(s = state) {
  return Boolean(s && (s.authMode === 'session' ? s.sessionInfo : s.token));
}
function currentAuthKey(s = state) {
  if (!s) return null;
  return s.authMode === 'session' ? (s.sessionInfo?.id ?? null) : (s.token ?? null);
}
function workbenchAuthHeaders(method = 'GET', s = state) {
  const upper = String(method || 'GET').toUpperCase();
  if (s?.token) return { Authorization: 'Bearer ' + s.token };
  if (s?.csrfToken && !['GET', 'HEAD', 'OPTIONS'].includes(upper)) {
    return { 'X-Foundry-CSRF': s.csrfToken };
  }
  return {};
}
state.isAuthenticated = () => isWorkbenchAuthenticated(state);
state.authKey = () => currentAuthKey(state);
state.authHeaders = (method = 'GET') => workbenchAuthHeaders(method, state);
let cleanup = () => {};
let formatModulePromise = null;
let perfModule = null;
let perfModulePromise = null;
let perfCache = null;
let commandPalette = null;
let commandPalettePromise = null;
let activePageAbort = null;
let idlePrefetchTimer = null;
let idlePrefetchIdleId = null;
let aiFdeDrawer = null;
let aiFdeDrawerPromise = null;
const sidebarRail = {
  aiOpen: false,
  manualCollapsed: false,
  manualExpandedWhileAiOpen: false,
};

function isSidebarRailActive() {
  if (typeof window !== 'undefined' && window.innerWidth <= 720) return false;
  if (sidebarRail.aiOpen) {
    if (sidebarRail.manualExpandedWhileAiOpen) return false;
    return typeof window === 'undefined' || window.innerWidth <= 1680;
  }
  return sidebarRail.manualCollapsed;
}

function hideRailTooltip() {
  const tip = $('#rail-tooltip');
  if (!tip) return;
  tip.classList.remove('show');
  tip.hidden = true;
}

function showRailTooltip(target) {
  if (!isSidebarRailActive()) return;
  const tip = $('#rail-tooltip');
  const label = target?.dataset?.tooltip || target?.getAttribute('aria-label') || target?.textContent?.trim();
  if (!tip || !label) return;
  const rect = target.getBoundingClientRect();
  tip.textContent = label;
  tip.hidden = false;
  tip.style.top = `${Math.round(rect.top + rect.height / 2)}px`;
  tip.classList.add('show');
}

function applySidebarRailMode() {
  const workspace = document.querySelector('.workspace');
  const toggleBtn = $('#sidebar-rail-toggle');
  const collapsed = isSidebarRailActive();
  if (workspace) {
    workspace.classList.toggle('rail-mode', collapsed);
    workspace.dataset.railMode = collapsed ? 'true' : 'false';
  }
  if (toggleBtn) {
    toggleBtn.setAttribute('aria-pressed', String(collapsed));
    toggleBtn.title = collapsed ? '展开侧栏' : '收起侧栏';
  }
  if (!collapsed) hideRailTooltip();
}

function handleAiFdeOpenChange(nextOpen) {
  const open = Boolean(nextOpen);
  if (sidebarRail.aiOpen !== open) {
    sidebarRail.aiOpen = open;
    sidebarRail.manualExpandedWhileAiOpen = false;
  }
  applySidebarRailMode();
}

function toggleSidebarRailManually() {
  const currentlyCollapsed = isSidebarRailActive();
  if (sidebarRail.aiOpen) {
    sidebarRail.manualExpandedWhileAiOpen = currentlyCollapsed;
    if (!currentlyCollapsed) sidebarRail.manualCollapsed = false;
  } else {
    sidebarRail.manualCollapsed = !currentlyCollapsed;
  }
  applySidebarRailMode();
}

function ensurePerfCache() {
  if (perfCache && perfModule) return Promise.resolve({ perfCache, perfModule });
  perfModulePromise ??= loadModule(() => import('./perf-cache.js'))
    .then((mod) => {
      perfModule = mod;
      perfCache ??= mod.createWorkbenchPerfCache({ defaultTtlMs: 15_000, defaultStaleTtlMs: 120_000 });
      window.__foundryPerfCache = perfCache;
      window.__foundryVirtualTable = mod.createVirtualTable;
      return { perfCache, perfModule };
    })
    .catch((error) => {
      perfModulePromise = null;
      if (!error?.staleBuild) console.warn('Perf cache module failed to initialize:', error);
      return { perfCache: null, perfModule: null };
    });
  return perfModulePromise;
}

function currentCacheScope() {
  return {
    ontology: state.ontology || '',
    organization: state.organization || '',
    scenarioId: state.scenario || '',
    releaseDigest: state.membership?.release || '',
  };
}

function ensureCommandPalette() {
  if (commandPalette) return Promise.resolve(commandPalette);
  commandPalettePromise ??= loadModule(() => import('./command-palette.js'))
    .then(({ createCommandPalette }) => {
      commandPalette = createCommandPalette({
        element,
        state,
        navigate,
        openObjectType: async (apiName) => {
          if (apiName) {
            state.group = '';
            state.type = apiName;
          }
          await navigate('objects');
        },
        openModelObjectType: async (apiName) => {
          state.pendingModelObjectType = apiName || null;
          await navigate('model');
        },
        openPipelineBuilder: async (pipelineId) => {
          state.pendingPipelineId = pipelineId || null;
          await navigate('pipelines');
        },
        openMachineryProcess: async (processName) => {
          state.pendingMachineryProcess = processName || null;
          await navigate('processes');
        },
        openAiFdeMode: async (modeId) => {
          const drawer = await ensureAiFdeDrawer();
          if (drawer) {
            drawer.open();
            if (modeId) drawer.setMode(modeId);
          }
        },
        getDynamicResources: async () => {
          if (!isWorkbenchAuthenticated() || state.membership?.role === 'member') {
            return { pipelines: [], processes: [] };
          }
          const safeRead = async (name) => {
            try {
              const res = await service(name);
              return Array.isArray(res?.items) ? res.items : Array.isArray(res?.processes) ? res.processes : Array.isArray(res) ? res : [];
            } catch {
              return [];
            }
          };
          const [pipelines, processes] = await Promise.all([
            state.model?.dataSources?.length ? safeRead('list_pipelines') : Promise.resolve([]),
            safeRead('machinery_processes'),
          ]);
          return { pipelines, processes };
        },
      });
      return commandPalette;
    })
    .catch((error) => {
      commandPalettePromise = null;
      if (!error?.staleBuild) console.warn('Command palette failed to initialize:', error);
      return null;
    });
  return commandPalettePromise;
}
function ensureAiFdeDrawer() {
  if (aiFdeDrawer) return Promise.resolve(aiFdeDrawer);
  aiFdeDrawerPromise ??= loadModule(() => import('./ai-fde-drawer.js'))
    .then(({ createAiFdeDrawer }) => {
      aiFdeDrawer = createAiFdeDrawer({
        element,
        field,
        button,
        select,
        surface,
        empty,
        notice,
        modal,
        request,
        service,
        state,
        handleAuthExpired,
        currentType,
        titleOf,
        navigate,
        onOpenChange: handleAiFdeOpenChange,
        loadDraftIntoPipelineBuilder: async (draftSpec, previewResult = null, stagedUpload = null) => {
          const primaryAlias = draftSpec?.definition?.primaryInput || draftSpec?.primaryInput || 'raw';
          state.pendingPipelineDraft = {
            draftSpec,
            previewResult,
            stagedInputs: stagedUpload ? { [primaryAlias]: stagedUpload } : null,
          };
          await navigate('pipelines');
        },
        loadQueryIntoSqlStudio: async (sqlText) => {
          state.pendingSqlDraft = typeof sqlText === 'string' ? sqlText.trim() : '';
          await navigate('sqlStudio');
        },
        openWorkshopReadOnlyPreview: async (normalizedViewSpec) => {
          state.pendingWorkshopPreview = normalizedViewSpec ?? null;
          await navigate('solutionViews');
        },
        exitWorkshopReadOnlyPreview: async () => {
          state.pendingWorkshopPreview = null;
          if (state.page === 'solutionViews') {
            await navigate('solutionViews');
          }
        },
        openImportWizardWithUpload: async (stagedUpload) => {
          const { openFdeImportWizard } = await loadModule(() => import('./import-wizard.js'));
          const safeList = async (name) => {
            try {
              const res = await service(name);
              return Array.isArray(res?.items) ? res.items : [];
            } catch {
              return [];
            }
          };
          const [connections, pipelines] = await Promise.all([
            safeList('list_data_connections'),
            safeList('list_pipelines'),
          ]);
          openFdeImportWizard(
            {
              element,
              field,
              button,
              surface,
              table,
              empty,
              notice,
              modal,
              select,
              service,
              state,
              handleAuthExpired,
              openObjects: (objectType) => {
                if (objectType) {
                  state.group = '';
                  state.type = objectType;
                }
                navigate('objects');
              },
            },
            {
              connections,
              pipelines,
              initialStagedUpload: stagedUpload,
              onCompleted: () => navigate('pipelines'),
            },
          );
        },
      });
      return aiFdeDrawer;
    })
    .catch((error) => {
      aiFdeDrawerPromise = null;
      if (!error?.staleBuild) console.warn('AI FDE drawer failed to initialize:', error);
      return null;
    });
  return aiFdeDrawerPromise;
}
function syncAiFdeContext() {
  aiFdeDrawer?.notifyContextChange?.();
}
function isStaleModuleImportError(error) {
  const message = String(error?.message ?? error ?? '');
  return (
    /Failed to fetch dynamically imported module/i.test(message) ||
    /error loading dynamically imported module/i.test(message) ||
    /Importing a module script failed/i.test(message) ||
    /ChunkLoadError/i.test(message)
  );
}
function showUpgradeReloadNotice() {
  const box = $('#notice');
  if (!box) return;
  box.style.background = '#1e3a5f';
  box.replaceChildren(
    element('span', {}, '工作台已升级到新版本，请刷新页面加载最新界面'),
    element(
      'button',
      {
        type: 'button',
        class: 'notice-reload-btn',
        onclick: () => location.reload(),
      },
      '刷新页面',
    ),
  );
  box.hidden = false;
  clearTimeout(notice.timer);
}
async function loadModule(loader) {
  try {
    return await loader();
  } catch (error) {
    if (isStaleModuleImportError(error)) {
      showUpgradeReloadNotice();
      throw Object.assign(new Error('工作台已升级到新版本，请刷新页面加载最新界面'), {
        staleBuild: true,
        cause: error,
      });
    }
    throw error;
  }
}
const loadFormat = () => {
  formatModulePromise ??= loadModule(() => import('./format.js')).catch((error) => {
    formatModulePromise = null;
    throw error;
  });
  return formatModulePromise;
};

function updateTopbarContext() {
  const ctx = $('#topbar-context');
  if (!ctx) return;
  if (!isWorkbenchAuthenticated()) {
    ctx.hidden = true;
    ctx.replaceChildren();
    return;
  }
  const orgObj = state.organizations.find((o) => o.id === state.organization);
  const scopeLabel = orgObj ? `组织 · ${orgObj.displayName}` : state.organization ? `组织 · ${state.organization}` : '个人私有空间';
  const scopeCaption = $('#sidebar-scope-caption');
  if (scopeCaption) scopeCaption.textContent = scopeLabel;
  const ontLabel = state.membership?.version ? `${state.ontology} v${state.membership.version}` : state.ontology;
  const releaseDigest = state.membership?.release ?? '';
  ctx.hidden = false;
  ctx.replaceChildren(
    ontLabel &&
      element(
        'button',
        {
          type: 'button',
          class: 'context-pill accent context-pill-copy',
          title: releaseDigest ? `点击复制发布摘要：${releaseDigest}` : ontLabel,
          onclick: async (ev) => {
            if (!releaseDigest) return;
            const btn = ev.currentTarget;
            try {
              await navigator.clipboard?.writeText?.(releaseDigest);
              btn.dataset.copied = 'true';
              notice(`已复制发布摘要 ${releaseDigest.slice(0, 12)}…`);
              setTimeout(() => {
                if (btn.isConnected) delete btn.dataset.copied;
              }, 1400);
            } catch {
              notice(releaseDigest);
            }
          },
        },
        ontLabel,
      ),
    element('span', { class: 'context-pill' }, scopeLabel),
  );
  syncAiFdeContext();
}

function copyButton(value, label = '复制') {
  const text = String(value ?? '');
  const btn = element(
    'button',
    {
      type: 'button',
      class: 'copy-inline-btn',
      title: `复制 ${text}`,
      'aria-label': `${label} ${text}`,
      onclick: async (event) => {
        event.stopPropagation();
        try {
          if (navigator.clipboard?.writeText) {
            await navigator.clipboard.writeText(text);
          }
          btn.textContent = '✓ 已复制';
          btn.classList.add('copied');
          setTimeout(() => {
            if (btn.isConnected) {
              btn.textContent = label;
              btn.classList.remove('copied');
            }
          }, 1500);
        } catch {
          notice('无法访问剪贴板', true);
        }
      },
    },
    label,
  );
  return btn;
}

function renderTableSkeleton(rowCount = 7) {
  return element(
    'div',
    { class: 'skeleton-table', role: 'status', 'aria-label': '正在加载数据' },
    element(
      'div',
      { class: 'skeleton-row skeleton-head' },
      element('span', { class: 'skeleton-bar w-28' }),
      element('span', { class: 'skeleton-bar w-24' }),
      element('span', { class: 'skeleton-bar w-20' }),
      element('span', { class: 'skeleton-bar w-16' }),
    ),
    Array.from({ length: rowCount }, (_, i) =>
      element(
        'div',
        { class: 'skeleton-row' },
        element('span', { class: `skeleton-bar ${i % 2 === 0 ? 'w-32' : 'w-24'}` }),
        element('span', { class: `skeleton-bar ${i % 3 === 0 ? 'w-20' : 'w-28'}` }),
        element('span', { class: 'skeleton-bar w-16' }),
        element('span', { class: 'skeleton-bar w-20' }),
      ),
    ),
  );
}

function renderPageSkeleton(page) {
  if (page === 'model' || page === 'graph') {
    return element(
      'div',
      { class: 'skeleton-page', role: 'status', 'aria-label': '正在加载视图' },
      element('div', { class: 'skeleton-header' }, element('span', { class: 'skeleton-bar h-lg w-36' }), element('span', { class: 'skeleton-bar w-48' })),
      element('div', { class: 'skeleton-canvas-box' }),
    );
  }
  return element(
    'div',
    { class: 'skeleton-page', role: 'status', 'aria-label': '正在加载视图' },
    element('div', { class: 'skeleton-header' }, element('span', { class: 'skeleton-bar h-lg w-32' }), element('span', { class: 'skeleton-bar w-56' })),
    element('div', { class: 'skeleton-toolbar' }, element('span', { class: 'skeleton-bar h-md w-24' }), element('span', { class: 'skeleton-bar h-md w-40' }), element('span', { class: 'skeleton-bar h-md w-20' })),
    surface(renderTableSkeleton(6)),
  );
}

function updateNavGroupVisibility() {
  document.querySelectorAll('.sidebar .nav-group').forEach((group) => {
    const buttons = [...group.querySelectorAll('[data-page]')];
    if (buttons.length > 0) {
      group.hidden = buttons.every((btn) => btn.hidden);
    }
  });
}

function element(tag, attributes = {}, ...children) {
  const node = document.createElement(tag);
  for (const [key, value] of Object.entries(attributes)) {
    if (key.startsWith('on')) node.addEventListener(key.slice(2), value);
    else if (key === 'class') node.className = value;
    else if (key === 'text') node.textContent = value;
    else if (value !== undefined && value !== false)
      node.setAttribute(key, value === true ? '' : String(value));
  }
  for (const child of children.flat(Infinity))
    if (child !== undefined && child !== null && child !== false && child !== true)
      node.append(child instanceof Node ? child : document.createTextNode(String(child)));
  return node;
}
function notice(message, error = false) {
  if (error && message) {
    state.lastError = { message: String(message), at: Date.now(), page: state.page };
    syncAiFdeContext();
  }
  $('#notice').textContent = message;
  $('#notice').hidden = false;
  $('#notice').style.background = error ? '#991b1b' : '#0f172a';
  clearTimeout(notice.timer);
  notice.timer = setTimeout(() => {
    $('#notice').hidden = true;
  }, 6500);
}
function button(label, action, className = '') {
  return element(
    'button',
    {
      class: className,
      onclick: async (event) => {
        const target = event.currentTarget;
        target.disabled = true;
        try {
          await action(event);
        } catch (error) {
          notice(error.message, true);
        } finally {
          target.disabled = false;
        }
      },
    },
    label,
  );
}
function select(options, value, change) {
  const node = element(
    'select',
    {},
    options.map((option) => {
      const [key, label] = Array.isArray(option) ? option : [option, option];
      return element('option', { value: key, selected: String(key) === String(value) }, label);
    }),
  );
  if (change) node.addEventListener('change', () => change(node.value));
  return node;
}
let fieldSequence = 0;
function field(label, input, hint) {
  const id = 'field-' + ++fieldSequence,
    caption = element('label', { id: id + '-label' }, label);
  if (input.matches('input,select,textarea')) {
    input.id ||= id;
    caption.setAttribute('for', input.id);
  } else {
    input.setAttribute('role', 'group');
    input.setAttribute('aria-labelledby', id + '-label');
  }
  return element('div', { class: 'field' }, caption, input, hint && element('small', {}, hint));
}
function heading(title, description, ...actions) {
  return element(
    'div',
    { class: 'page-heading' },
    element('div', {}, element('h1', {}, title), description && element('p', {}, description)),
    element('span', { class: 'spacer' }),
    ...actions,
  );
}
function empty(text) {
  return element('div', { class: 'empty' }, text);
}
function surface(...children) {
  return element('section', { class: 'surface' }, ...children);
}
function table(headers, rows, click) {
  if (rows.length > 60 && perfModule?.createVirtualTable) {
    return perfModule.createVirtualTable({
      element,
      headers,
      items: rows,
      renderRowCells: (row) => row,
      onSelect: click ? (index) => Promise.resolve(click(index)).catch((error) => notice(error.message, true)) : undefined,
    });
  }
  return element(
    'div',
    { class: 'scroll' },
    element(
      'table',
      {},
      element(
        'thead',
        {},
        element(
          'tr',
          {},
          headers.map((text) => element('th', {}, text)),
        ),
      ),
      element(
        'tbody',
        {},
        rows.map((row, index) => {
          const activate = click
            ? () => Promise.resolve(click(index)).catch((error) => notice(error.message, true))
            : undefined;
          return element(
            'tr',
            {
              class: click ? 'selectable' : '',
              ...(click ? { tabindex: '0', 'aria-selected': 'false' } : {}),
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
            row.map((value) => element('td', {}, value ?? '—')),
          );
        }),
      ),
    ),
  );
}
function modal(title, contents, options = {}) {
  const dialog = $('#editor');
  dialog.classList.toggle('modal-wide', Boolean(options?.wide));
  $('#editor-title').textContent = title;
  $('#editor-content').replaceChildren(contents);
  if (!dialog.open) dialog.showModal();
}
function jsonInput(value) {
  const input = element('textarea', { spellcheck: false });
  input.value = JSON.stringify(value, null, 2);
  return input;
}
function stringify(value) {
  return value == null ? '—' : typeof value === 'object' ? JSON.stringify(value) : String(value);
}
function titleOf(object) {
  const type = state.model?.objectTypes.find((type) => type.apiName === object.ref.type);
  return String(object.properties[type?.titleProperty ?? 'name'] ?? object.ref.id);
}
function currentType() {
  return $('#object-type')?.value ?? state.model?.objectTypes[0]?.apiName;
}
function download(name, data, mime = 'application/json') {
  const url = URL.createObjectURL(
    new Blob([typeof data === 'string' ? data : JSON.stringify(data, null, 2)], { type: mime }),
  );
  const link = element('a', { href: url, download: name });
  link.click();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}
function authMethodLabel(method) {
  return (
    {
      tailscale: 'Tailscale 身份（HttpOnly 会话）',
      passkey: 'Passkey 生物识别（HttpOnly 会话）',
      oidc_pkce: 'OIDC 账户（HttpOnly 会话）',
      device_oauth: 'OAuth 账户（HttpOnly 会话）',
      token: '访问令牌（HttpOnly 会话）',
    }[method] ?? 'Bearer 令牌'
  );
}
function formatShortTime(iso) {
  if (!iso) return '—';
  const d = new Date(iso);
  if (Number.isNaN(d.getTime())) return String(iso);
  return d.toLocaleString('zh-CN', { hour12: false });
}
function handleAuthExpired(authKey) {
  const activeKey = currentAuthKey();
  if (!authKey || authKey !== activeKey) return;
  state.token = null;
  state.authMode = null;
  state.csrfToken = null;
  state.sessionInfo = null;
  state.identity = null;
  state.model = null;
  state.raw = null;
  state.scenario = null;
  state.session = null;
  sessionStorage.removeItem(solution.tokenKey);
  const dialog = $('#editor');
  if (dialog?.open) dialog.close();
  $('#connection').textContent = '登录已过期';
  $('#connection').className = 'connection-pill expired';
  $('#connection').title = '';
  $('#connect').hidden = false;
  $('#account').hidden = true;
  $('#logout').hidden = true;
  $('#definition-status').textContent = '连接后加载已授权的定义';
  updateTopbarContext();
  cancelIdlePrefetch();
  if (activePageAbort) {
    activePageAbort.abort();
    activePageAbort = null;
  }
  perfCache?.invalidateAll();
  commandPalette?.onDisconnected?.();
  aiFdeDrawer?.onDisconnected?.();
  $('#main').replaceChildren(
    element(
      'div',
      { class: 'empty' },
      element('p', {}, '当前工作台会话已过期或已吊销，请重新验证身份。'),
      button('重新连接', () => login().catch((error) => notice(error.message, true)), 'primary'),
    ),
  );
}
async function recoverStaleSessionCsrf(authKey) {
  if (state.authMode !== 'session') return false;
  try {
    const res = await fetch('/workbench/session', {
      method: 'GET',
      credentials: 'same-origin',
      cache: 'no-store',
    });
    if (!res.ok) {
      handleAuthExpired(authKey);
      return false;
    }
    const data = await res.json().catch(() => null);
    if (!data?.authenticated || !data.csrfToken) {
      handleAuthExpired(authKey);
      return false;
    }
    const priorOwner = state.sessionInfo?.owner || state.identity?.owner || null;
    const nextOwner = data.session?.owner || null;
    if (priorOwner && nextOwner && priorOwner !== nextOwner) {
      handleAuthExpired(authKey);
      return false;
    }
    state.csrfToken = data.csrfToken;
    if (data.session) state.sessionInfo = data.session;
    return true;
  } catch {
    return false;
  }
}
async function rawFetchJson(path, input, options = {}) {
  const authKey = currentAuthKey();
  const { headers: extraHeaders, bypassCache: _b, cache: _c, _csrfRetried = false, ...fetchOptions } = options;
  const method = fetchOptions.method || (input === undefined ? 'GET' : 'POST');
  const response = await fetch(path, {
    method,
    credentials: 'same-origin',
    ...fetchOptions,
    headers: {
      ...workbenchAuthHeaders(method),
      ...(input === undefined ? {} : { 'Content-Type': 'application/json' }),
      ...extraHeaders,
    },
    body: input === undefined ? undefined : JSON.stringify(input),
  });
  const body = await response.json().catch(() => ({ error: '服务返回了无法读取的结果' }));
  if (!response.ok) {
    if (response.status === 403 && body?.code === 'csrf_invalid' && state.authMode === 'session' && !_csrfRetried) {
      const recovered = await recoverStaleSessionCsrf(authKey);
      if (recovered) {
        return rawFetchJson(path, input, { ...options, _csrfRetried: true });
      }
    }
    if (response.status === 401 && authKey) {
      handleAuthExpired(authKey);
    }
    throw Object.assign(new Error(body.error || '请求失败'), { status: response.status, code: body.code });
  }
  return body;
}
async function requestWithMeta(path, input, options = {}) {
  if (perfCache) {
    const res = await perfCache.fetchWithCache(
      currentCacheScope(),
      path,
      input,
      (signal) => rawFetchJson(path, input, { ...options, signal: signal ?? options.signal }),
      options,
    );
    state.lastRequestMeta = { path, source: res.source, elapsedMs: res.elapsedMs };
    return res;
  }
  const t0 = performance.now();
  const data = await rawFetchJson(path, input, options);
  const elapsedMs = performance.now() - t0;
  state.lastRequestMeta = { path, source: 'network', elapsedMs };
  return { data, source: 'network', elapsedMs };
}
async function request(path, input, options = {}) {
  const { data } = await requestWithMeta(path, input, options);
  return data;
}
function ontologyDescribePath() {
  const params = new URLSearchParams();
  if (state.ontology) params.set('ontology', state.ontology);
  if (state.organization) params.set('organization', state.organization);
  return '/ontology' + (params.size ? '?' + params : '');
}
function servicePayload(input = {}) {
  const payload = { ...input, _ontology: state.ontology };
  if (state.organization && !Object.hasOwn(payload, '_organization')) {
    payload._organization = state.organization;
  } else if (Object.hasOwn(payload, '_organization') && payload._organization === undefined) {
    delete payload._organization;
  }
  return payload;
}
const service = (name, input = {}, options = {}) =>
  request('/ontology/services/' + name, servicePayload(input), options);
const queryWithMeta = (input, options = {}) =>
  requestWithMeta(
    '/ontology/query',
    {
      ontology: state.ontology,
      query: input,
      ...(state.scenario ? { scenarioId: state.scenario } : {}),
      ...(state.organization ? { organization: state.organization } : {}),
    },
    options,
  );
const query = (input, options = {}) => queryWithMeta(input, options).then((res) => res.data);
// The relationship service rejects more than 100 objects, so related objects page through
// the authorized Link query. A short page does not end the read; only an empty cursor does.
const relatedObjectLimit = 1000;
function linkTarget(type, link) {
  for (const definition of state.model?.linkTypes ?? []) {
    if (definition.from.type === type && definition.from.name === link) return definition.to.type;
    if (definition.to.type === type && definition.to.name === link) return definition.from.type;
  }
}
async function relatedObjects(object, link, { scenarioId = state.scenario, complete = false } = {}) {
  const type = linkTarget(object.type, link);
  if (!type) throw new Error('当前定义中没有可读取的关系：' + link);
  const items = [];
  let cursor;
  do {
    const page = await request('/ontology/query', {
      ontology: state.ontology,
      query: { type, from: { object, link }, limit: 100, ...(cursor ? { cursor } : {}) },
      ...(scenarioId ? { scenarioId } : {}),
      ...(state.organization ? { organization: state.organization } : {}),
    });
    items.push(...page.items);
    cursor = page.cursor;
  } while (cursor && items.length < relatedObjectLimit);
  if (cursor && complete) throw new Error(`关联对象超过 ${relatedObjectLimit} 个，无法在此完整编辑。`);
  return { items, truncated: Boolean(cursor) };
}
const relatedNotice = (related) =>
  related.truncated ? [element('p', { class: 'subtle' }, `仅显示前 ${related.items.length} 个关联对象。`)] : [];
async function applyAction(action, input, scenarioId = state.scenario) {
  const requestId = crypto.randomUUID();
  const result = await request('/ontology/actions', {
    ontology: state.ontology,
    action,
    input,
    requestId,
    ...(scenarioId ? { scenarioId } : {}),
    ...(state.organization ? { organization: state.organization } : {}),
  });
  sessionStorage.setItem(solution.actionKey, requestId);
  return result;
}
function displayPublication(membership) {
  const status = $('#definition-status');
  status.textContent = membership.ontology + ' · 版本 ' + membership.version;
  status.title = membership.release ?? '';
  status.dataset.release = membership.release ?? '';
}
async function connected() {
  await ensurePerfCache();
  perfCache?.invalidateAll();
  const identity = await request('/identity');
  // Validate/refresh saved organization before any org-scoped requests so suspended or removed orgs never block login.
  await refreshOrganizations(identity?.defaultOrganization ?? null);
  const membership = await service('workbench_access', { _organization: undefined });
  state.membership = membership;
  state.model = membership.role === 'member' ? null
    : await request(ontologyDescribePath());
  if (membership.role === 'member') state.page = 'published';
  document.querySelectorAll('[data-page]').forEach(item => {
    item.hidden = !['published', 'solutionViews'].includes(item.dataset.page) &&
      (membership.role === 'member' || item.dataset.page === 'rules' && !membership.canAuthorWorkflows);
    item.classList.toggle('active', item.dataset.page === state.page);
  });
  updateNavGroupVisibility();
  $('#ontology-name').disabled = membership.role === 'member';
  state.identity = identity;
  const connEl = $('#connection');
  if (state.sessionInfo?.authMethod === 'tailscale') {
    const label = state.sessionInfo.subject || state.sessionInfo.displayName || 'Tailscale';
    connEl.textContent = '已连接 · ' + label;
    connEl.title = `${state.sessionInfo.email || label} · ${authMethodLabel(state.sessionInfo.authMethod)}`;
  } else {
    connEl.textContent = '已连接';
    connEl.title = state.sessionInfo ? authMethodLabel(state.sessionInfo.authMethod) : '';
  }
  connEl.className = 'connection-pill connected';
  $('#connect').hidden = true;
  $('#account').hidden = false;
  $('#logout').hidden = false;
  displayPublication(membership);
  updateTopbarContext();
  ensureCommandPalette().then((palette) => palette?.onConnected?.());
  ensureAiFdeDrawer().then((drawer) => drawer?.onConnected?.());
  state.raw = null;
  await render();
  scheduleIdlePrefetch();
  return identity;
}
function activateSessionState(payload) {
  state.token = null;
  state.authMode = 'session';
  state.csrfToken = payload.csrfToken;
  state.sessionInfo = payload.session;
  sessionStorage.removeItem(solution.tokenKey);
  sessionStorage.removeItem(LOGGED_OUT_FLAG_KEY);
}
async function connectSessionPayload(payload) {
  activateSessionState(payload);
  try {
    await connected();
  } catch (error) {
    state.authMode = null;
    state.csrfToken = null;
    state.sessionInfo = null;
    throw error;
  }
}
async function connectDirectProvider(provider) {
  const loginPath = provider?.loginPath || `/workbench/auth/${encodeURIComponent(provider.id)}/login`;
  const result = await rawFetchJson(loginPath, {});
  if (!result?.authenticated || !result?.session) {
    throw new Error('身份服务未返回有效会话。');
  }
  await connectSessionPayload(result);
}
async function connectToken(token, preloadedConfig = null) {
  const config = preloadedConfig ?? state.workbenchConfig ?? (await rawFetchJson('/workbench/config').catch(() => ({})));
  state.workbenchConfig = config;
  sessionStorage.removeItem(LOGGED_OUT_FLAG_KEY);
  if (config?.sessionsEnabled) {
    const result = await rawFetchJson('/workbench/auth/token', { token });
    await connectSessionPayload(result);
    return;
  }
  state.authMode = 'bearer';
  state.token = token;
  state.csrfToken = null;
  state.sessionInfo = null;
  try {
    await connected();
    sessionStorage.setItem(solution.tokenKey, token);
  } catch (error) {
    state.authMode = null;
    state.token = null;
    sessionStorage.removeItem(solution.tokenKey);
    throw error;
  }
}
function updateWelcomeAuthUi(config) {
  const actions = document.querySelector('.welcome-actions');
  const welcomeBtn = $('#welcome-connect');
  if (!actions || !welcomeBtn || !config) return;
  actions.querySelectorAll('.welcome-identity-extra').forEach((node) => node.remove());
  const directProvider = (config.providers ?? []).find(
    (p) => p.enabled && p.flow === 'direct' && p.detected?.available,
  );
  if (directProvider) {
    welcomeBtn.textContent = `使用 ${directProvider.label}连接`;
    welcomeBtn.onclick = async () => {
      welcomeBtn.disabled = true;
      try {
        await connectDirectProvider(directProvider);
      } catch (error) {
        notice(error.message, true);
        await login().catch(() => {});
      } finally {
        welcomeBtn.disabled = false;
      }
    };
    const identityText = directProvider.detected.mappedSubject
      ? `${directProvider.detected.login || directProvider.detected.displayName} → ${directProvider.detected.mappedSubject}`
      : directProvider.detected.login || directProvider.detected.displayName;
    actions.append(
      element(
        'button',
        {
          type: 'button',
          class: 'welcome-identity-extra',
          onclick: () => login().catch((error) => notice(error.message, true)),
        },
        '其他连接方式',
      ),
      element(
        'span',
        { class: 'welcome-identity-extra welcome-identity-chip', 'data-testid': 'welcome-detected-identity' },
        `已识别身份：${identityText}`,
      ),
    );
  } else {
    welcomeBtn.textContent = '连接账户';
    welcomeBtn.onclick = () => login().catch((error) => notice(error.message, true));
    const unmapped = (config.providers ?? []).find((p) => p.enabled && p.flow === 'direct' && p.detected?.unmapped);
    if (unmapped) {
      actions.append(
        element(
          'span',
          { class: 'welcome-identity-extra welcome-identity-warn' },
          `当前 Tailscale 账号（${unmapped.detected.login}）尚未在白名单中授权。`,
        ),
      );
    }
  }
}
async function login() {
  const config = await rawFetchJson('/workbench/config');
  state.workbenchConfig = config;
  const content = $('#login-options');
  const dialog = $('#login');
  const status = $('#login-status');
  const attempt = new AbortController();
  dialog.onclose = () => attempt.abort();
  content.replaceChildren();
  status.textContent = '';
  const providers = Array.isArray(config.providers) ? config.providers : [];
  const directProviders = providers.filter((p) => p.enabled && p.flow === 'direct');
  for (const provider of directProviders) {
    const detected = provider.detected ?? { available: false };
    const card = element('div', { class: 'identity-provider-card', 'data-provider': provider.id });
    card.append(
      element(
        'div',
        { class: 'identity-provider-head' },
        element('strong', {}, provider.label),
        element(
          'span',
          { class: `identity-badge ${detected.available ? 'ready' : 'muted'}` },
          detected.available ? '已识别' : detected.unmapped ? '未授权' : '未检测到',
        ),
      ),
      element('p', { class: 'subtle' }, provider.description),
    );
    if (detected.available) {
      const targetLabel = detected.mappedSubject
        ? `${detected.login || detected.displayName} → ${detected.mappedSubject}`
        : detected.login || detected.displayName;
      card.append(element('p', { class: 'identity-chip' }, targetLabel));
      card.append(
        button(
          `使用 ${provider.label}登录`,
          async () => {
            status.textContent = `正在验证 ${provider.label}…`;
            try {
              await connectDirectProvider(provider);
              dialog.close();
            } catch (error) {
              status.textContent = error.message;
            }
          },
          'primary',
        ),
      );
    } else if (detected.hint) {
      card.append(element('p', { class: 'subtle' }, detected.hint));
    }
    content.append(card);
  }
  if (config.deviceLogin)
    content.append(
      button(
        '通过账户登录',
        async () => {
          try {
            status.textContent = '正在准备登录…';
            const started = await rawFetchJson('/workbench/login/start', {}, { signal: attempt.signal });
            status.replaceChildren(
              element('span', {}, '在登录页面确认代码 ' + started.userCode + '。 '),
              element('a', { href: started.url, target: '_blank', rel: 'noopener noreferrer' }, '打开登录页面'),
            );
            const expires = Date.now() + (started.expiresIn ?? 900) * 1000;
            let interval = started.interval;
            while (!attempt.signal.aborted && dialog.open && Date.now() < expires) {
              await new Promise((resolve) => setTimeout(resolve, interval * 1000));
              if (attempt.signal.aborted || !dialog.open || Date.now() >= expires) break;
              const result = await rawFetchJson('/workbench/login/poll', { id: started.id }, { signal: attempt.signal });
              if (result.pending) {
                interval = result.interval;
                continue;
              }
              if (result.authenticated && result.session) {
                await connectSessionPayload(result);
              } else {
                await connectToken(result.accessToken, config);
              }
              dialog.close();
              return;
            }
            if (!attempt.signal.aborted) status.textContent = '登录已过期，请重新开始。';
          } catch (error) {
            if (!attempt.signal.aborted) status.textContent = error.message;
          }
        },
        'primary',
      ),
    );
  const showTokenFallback =
    config.tokenFallbackEnabled !== undefined
      ? Boolean(config.tokenFallbackEnabled)
      : Boolean(config.development || !config.deviceLogin);
  if (showTokenFallback && (config.development || !config.deviceLogin || directProviders.length > 0)) {
    const token = element('input', {
      type: 'password',
      autocomplete: 'off',
      placeholder: config.development ? '本地访问密钥' : '已有账户访问令牌',
    });
    const tokenHint = config.sessionsEnabled
      ? '令牌仅用于一次性换取服务端 HttpOnly 会话，不会保存在浏览器本地存储。'
      : config.deviceLogin
        ? ''
        : '管理员可配置 Tailscale 身份或 OAuth 客户端以启用免令牌登录。';
    const tokenBlock = element(
      'div',
      { class: 'login-token-form' },
      field(config.development ? '本地开发连接' : '使用已有登录凭据', token, tokenHint),
      button(
        '连接',
        async () => {
          const value = token.value.trim();
          if (!value) throw new Error('请输入访问凭据');
          await connectToken(value, config);
          dialog.close();
        },
        directProviders.some((p) => p.detected?.available) ? '' : 'primary',
      ),
    );
    if (directProviders.length > 0 && !config.development) {
      content.append(
        element(
          'details',
          { class: 'login-fallback', open: !directProviders.some((p) => p.detected?.available) },
          element('summary', {}, '高级：使用已有访问令牌（降级模式）'),
          tokenBlock,
        ),
      );
    } else {
      content.append(tokenBlock);
    }
  }
  if (config.sessionsEnabled) {
    const reserved = Array.isArray(config.reservedProviders) && config.reservedProviders.length
      ? `（架构已预留 ${config.reservedProviders.join(' / ')} 身份扩展槽位）`
      : '';
    content.append(
      element(
        'p',
        { class: 'subtle login-session-note' },
        `工作台已启用 BFF 服务端 HttpOnly 会话，支持自动续期与主动吊销${reserved}。`,
      ),
    );
  }
  dialog.showModal();
}
function jsonSchemaForm(schema, initial = {}) {
  const root = element('div'),
    readers = {};
  if (schema.oneOf || schema.anyOf) {
    const choices = (schema.oneOf ?? schema.anyOf).filter((choice) => choice.type !== 'null');
    const labels = choices.map((choice, index) => [
      String(index),
      choice.properties?.status?.const ?? choice.title ?? '选项 ' + (index + 1),
    ]);
    let selected = Math.max(
      0,
      choices.findIndex((choice) => choice.properties?.status?.const === initial.status),
    );
    const picker = select(labels, String(selected)),
      holder = element('div');
    let form;
    const draw = () => {
      form = jsonSchemaForm(choices[Number(picker.value)], initial);
      holder.replaceChildren(form.node);
    };
    picker.onchange = draw;
    draw();
    root.append(field('响应类型', picker), holder);
    return { node: root, read: () => form.read() };
  }
  const propertyNames = Object.keys(schema.properties ?? {});
  for (const name of propertyNames) {
    const definition = schema.properties[name],
      required = (schema.required ?? []).includes(name);
    let type = Array.isArray(definition.type)
      ? definition.type.find((type) => type !== 'null')
      : definition.type;
    let control, read;
    if (Object.hasOwn(definition, 'const')) {
      control = element('input', { value: String(definition.const), disabled: true });
      read = () => definition.const;
    } else if (definition.enum) {
      control = select(
        [...(required ? [] : [['', '未设置']]), ...definition.enum],
        initial[name] ?? definition.default ?? (required ? definition.enum[0] : ''),
      );
      read = () =>
        control.value === '' ? undefined : definition.enum.find((value) => String(value) === control.value);
    } else if (type === 'boolean') {
      control = element('input', { type: 'checkbox' });
      control.checked = initial[name] ?? definition.default ?? false;
      read = () => control.checked;
    } else if (type === 'object' && definition.properties) {
      const nested = jsonSchemaForm(definition, initial[name] ?? {});
      control = element('fieldset', {}, nested.node);
      read = () => {
        const value = nested.read();
        return !required && !Object.keys(value).length ? undefined : value;
      };
    } else if (type === 'array' || type === 'object' || definition.anyOf || definition.oneOf) {
      control = jsonInput(initial[name] ?? definition.default ?? (type === 'array' ? [] : {}));
      read = () => (control.value.trim() ? JSON.parse(control.value) : undefined);
    } else if (definition.format === 'date-time') {
      control = element('input', { type: 'datetime-local' });
      if (initial[name]) {
        const date = new Date(initial[name]);
        control.value = new Date(date.getTime() - date.getTimezoneOffset() * 60000)
          .toISOString()
          .slice(0, 16);
      }
      read = () => (control.value ? new Date(control.value).toISOString() : undefined);
    } else {
      control = element('input', {
        type: type === 'number' || type === 'integer' ? 'number' : 'text',
        placeholder: definition.format === 'date-time' ? '2026-11-20T09:00:00+08:00' : '',
        step: type === 'integer' ? '1' : 'any',
      });
      control.value = initial[name] ?? definition.default ?? '';
      read = () =>
        control.value === ''
          ? undefined
          : type === 'number' || type === 'integer'
            ? Number(control.value)
            : control.value;
    }
    root.append(field(name + (required ? ' *' : ''), control, definition.description));
    readers[name] = read;
  }
  return {
    node: root,
    read() {
      const result = {};
      for (const [name, read] of Object.entries(readers)) {
        const value = read();
        if (value !== undefined) result[name] = value;
      }
      return result;
    },
  };
}
function resolvePropertyLabel(property, key) {
  const hintLabel = property?.renderHints?.label;
  return typeof hintLabel === 'string' && hintLabel.trim() ? hintLabel.trim() : key;
}

function isInspectorValueEmpty(val) {
  return (
    val === null ||
    val === undefined ||
    val === '' ||
    (Array.isArray(val) && val.length === 0)
  );
}

function isPropertySuppressedForObject(name, propDef, schema, objProps) {
  if (!propDef) return false;
  if (name === schema?.primaryKey || name === schema?.titleProperty) return true;
  const hints = propDef.renderHints;
  if (!hints) return false;
  if (hints.hidden === true) return true;
  const condField = hints.visibleWhenField;
  if (typeof condField === 'string' && condField) {
    const actual = String(objProps?.[condField] ?? '').trim();
    const rawVal = objProps?.[name];
    if (typeof hints.visibleWhenIn === 'string' && hints.visibleWhenIn.trim()) {
      const allowed = hints.visibleWhenIn.split(',').map((s) => s.trim()).filter(Boolean);
      if (!allowed.includes(actual) && isInspectorValueEmpty(rawVal)) return true;
    }
    if (typeof hints.visibleWhenNotIn === 'string' && hints.visibleWhenNotIn.trim()) {
      const excluded = hints.visibleWhenNotIn.split(',').map((s) => s.trim()).filter(Boolean);
      if (excluded.includes(actual) && isInspectorValueEmpty(rawVal)) return true;
    }
  }
  return false;
}

function compactObjectIdForCard(typeName, rawId) {
  const id = String(rawId ?? '');
  const lowerType = String(typeName ?? '').toLowerCase();
  const stripped = id.replace(/^src:/i, '');
  if (lowerType && stripped.toLowerCase().startsWith(lowerType + ':')) {
    return stripped.slice(lowerType.length + 1);
  }
  return stripped;
}

function resolveRelationNavLabel(fromTypeName, navName) {
  const typeDef = state.model?.objectTypes?.find((t) => t.apiName === fromTypeName);
  if (typeDef?.properties) {
    for (const prop of Object.values(typeDef.properties)) {
      if (prop?.renderHints?.navName === navName && typeof prop.renderHints.label === 'string') {
        return prop.renderHints.label;
      }
    }
  }
  const meta = resolveLinkMetadata(fromTypeName, navName);
  if (meta?.targetType) {
    const targetDef = state.model?.objectTypes?.find((t) => t.apiName === meta.targetType);
    if (targetDef?.displayName) return `${targetDef.displayName} (${navName})`;
  }
  return navName;
}

function formatExactDecimalGrouping(rawAmount) {
  const str = String(rawAmount ?? '').trim();
  const m = str.match(/^(-?)(\d+)(\.\d+)?$/);
  if (!m) return str;
  const [, sign, intDigits, fracPart = ''] = m;
  if (intDigits.length < 4) return str;
  const groupedInt = intDigits.replace(/\B(?=(\d{3})+(?!\d))/g, ',');
  return `${sign}${groupedInt}${fracPart}`;
}

function formatMoneyStruct(selected) {
  if (!selected || typeof selected !== 'object' || Array.isArray(selected)) return null;
  if (selected.amount === undefined || selected.amount === null || selected.amount === '') return null;
  const formattedAmt = formatExactDecimalGrouping(selected.amount);
  return selected.assetId ? `${formattedAmt} ${selected.assetId}` : formattedAmt;
}

function displayProperty(value, property, key, fmt, properties, options = {}) {
  if (value == null || value === '') return fmt ? fmt.formatCellValue(element, value, { key }) : '—';

  const hints = property?.renderHints;
  const refTargetType =
    hints?.refTargetType ||
    (hints?.polymorphicTargetTypeField ? properties?.[hints.polymorphicTargetTypeField] : null);
  if (refTargetType && typeof value === 'string' && value.trim() && typeof options.onNavigateRef === 'function') {
    const targetSchema = state.model?.objectTypes?.find((t) => t.apiName === refTargetType);
    const badgeLabel = targetSchema?.displayName || refTargetType;
    const targetRef = { type: String(refTargetType), id: value.trim() };
    return element(
      'button',
      {
        type: 'button',
        class: 'inspector-ref-chip',
        title: `点击跳转到 ${refTargetType} / ${targetRef.id}`,
        onclick: (ev) => {
          ev.stopPropagation();
          options.onNavigateRef(targetRef);
        },
      },
      element('span', { class: 'inspector-ref-badge' }, badgeLabel),
      element('span', { class: 'code' }, compactObjectIdForCard(refTargetType, targetRef.id)),
    );
  }

  const struct = property?.struct;
  if (struct && typeof value === 'object') {
    const structType = state.model.structTypes?.find((type) => type.apiName === struct.type);
    const main = struct.mainField ?? structType?.mainField;
    let selected = value;
    if (Array.isArray(value) && struct.reducer) {
      const reducer = struct.reducer;
      if (reducer.op === 'first') selected = value[0];
      else if (reducer.op === 'last') selected = value.at(-1);
      else
        selected = [...value]
          .filter((item) => item?.[reducer.field] != null)
          .sort((a, b) =>
            a[reducer.field] > b[reducer.field] ? 1 : a[reducer.field] < b[reducer.field] ? -1 : 0,
          ).at(reducer.op==='min'?0:-1);
    }

    if (structType?.renderHints?.displayStyle === 'money' || struct.type === 'MoneyAmount') {
      if (Array.isArray(selected)) {
        return selected.map((item) => formatMoneyStruct(item) ?? stringify(item)).join(', ');
      }
      const moneyText = formatMoneyStruct(selected);
      if (moneyText) return element('span', { class: 'val-num' }, moneyText);
    }

    if (options.detailedStruct && selected && typeof selected === 'object' && !Array.isArray(selected)) {
      const entries = Object.entries(selected).filter(([, v]) => v !== null && v !== undefined && v !== '');
      if (!entries.length) return fmt ? fmt.formatCellValue(element, null, { key }) : '—';
      return element(
        'div',
        { class: 'inspector-struct-grid' },
        entries.map(([subKey, subVal]) => {
          const subLabel = structType?.renderHints?.[`label_${subKey}`] || subKey;
          const renderedVal =
            typeof subVal === 'boolean'
              ? subVal
                ? '是'
                : '否'
              : fmt
                ? fmt.formatCellValue(element, subVal, { key: subKey })
                : stringify(subVal);
          return element(
            'div',
            { class: 'inspector-struct-row', title: subKey },
            element('span', { class: 'inspector-struct-key' }, subLabel),
            element('span', { class: 'inspector-struct-val' }, renderedVal),
          );
        }),
      );
    }

    if (main) {
      const mainVal = Array.isArray(selected) ? selected.map((item) => item?.[main]) : selected?.[main];
      if (mainVal !== undefined && mainVal !== null && mainVal !== '') {
        return stringify(mainVal);
      }
    }
    if (selected && typeof selected === 'object' && !Array.isArray(selected)) {
      const compactPairs = Object.entries(selected)
        .filter(([, v]) => v !== null && v !== undefined && v !== '')
        .slice(0, 3)
        .map(([k, v]) => `${structType?.renderHints?.[`label_${k}`] || k}: ${v}`);
      if (compactPairs.length) return compactPairs.join(' · ');
    }
  }
  const format = property?.format ?? property?.metadata?.format;
  if (typeof value === 'number' && format && ['number', 'percent'].includes(format.kind))
    return element(
      'span',
      { class: 'val-num' },
      new Intl.NumberFormat(format.locale ?? 'zh-CN', {
        style: format.kind === 'percent' ? 'percent' : 'decimal',
        minimumFractionDigits: format.minimumFractionDigits,
        maximumFractionDigits: format.maximumFractionDigits,
      }).format(value),
    );
  if (typeof value === 'number' && format?.kind === 'currency')
    return element(
      'span',
      { class: 'val-num' },
      fmt?.formatCurrencyValue?.(value, format, properties) ?? new Intl.NumberFormat('zh-CN').format(value),
    );
  if (property?.schema?.format === 'date-time') {
    return fmt ? fmt.renderTime(element, value) : new Date(value).toLocaleString();
  }
  if (fmt) {
    return fmt.formatCellValue(element, value, { key });
  }
  return stringify(value);
}
async function renderObjects() {
  if (!state.model.objectTypes.length) {
    $('#main').replaceChildren(heading('对象探索'), empty('当前本体没有可见的对象类型。'));
    return;
  }
  const visibleTypes = state.model.objectTypes.filter(
    (type) => !state.group || type.groups?.includes(state.group),
  );
  const type = visibleTypes.some((type) => type.apiName === state.type)
    ? state.type
    : visibleTypes[0]?.apiName;
  state.type = type;
  state.selected = null;
  const groupSelect = select(
    [['', '全部分组'], ...(state.model.typeGroups ?? []).map((group) => [group.apiName, group.displayName])],
    state.group ?? '',
    (value) => {
      state.group = value;
      renderObjects();
    },
  );
  const typeSelect = select(
    visibleTypes.map((type) => [type.apiName, type.displayName]),
    type,
    (value) => {
      state.type = value;
      renderObjects();
    },
  );
  typeSelect.id = 'object-type';
  const search = element('input', { type: 'search', placeholder: '搜索对象名称或属性值' });
  const mode = select(
    [
      ['text', '文字搜索'],
      ['semantic', '语义搜索'],
    ],
    'text',
  );
  const semanticName = element('input', { placeholder: '语义索引名称', hidden: true });
  mode.onchange = () => {
    semanticName.hidden = mode.value !== 'semantic';
  };
  const fmt = await loadFormat();
  const initialQueryPayload = {
    ontology: state.ontology,
    query: { type, limit: 100 },
    ...(state.scenario ? { scenarioId: state.scenario } : {}),
    ...(state.organization ? { organization: state.organization } : {}),
  };
  const isInitialWarm = Boolean(perfCache?.getSync(currentCacheScope(), '/ontology/query', initialQueryPayload).hit);
  const results = surface(isInitialWarm ? element('div') : renderTableSkeleton(7)),
    detail = surface(
      element(
        'div',
        { class: 'inspector-empty' },
        element('strong', {}, '对象检视面板'),
        element('span', {}, '点击左侧任意对象查看完整属性、关联关系与可执行操作。'),
      ),
    );
  const propertyNames = Object.keys(
    state.model.objectTypes.find((t) => t.apiName === type)?.properties ?? {},
  );
  const filterProperty = select(
    propertyNames,
    propertyNames.find((name) => name === 'name') || propertyNames[0],
  );
  const filterOp = select(
    [
      ['eq', '等于'],
      ['contains', '包含'],
      ['gt', '大于'],
      ['lt', '小于'],
      ['regex', '正则'],
    ],
    'eq',
  );
  const filterValue = element('input', { placeholder: '筛选值' }),
    advanced = element(
      'details',
      {},
      element('summary', {}, '筛选条件'),
      element('div', { class: 'toolbar' }, filterProperty, filterOp, filterValue),
    );
  const localFilter = element('input', {
    id: 'objects-local-filter',
    type: 'search',
    class: 'local-filter-input',
    placeholder: '即时过滤已加载行…',
    'aria-label': '即时过滤已加载对象',
  });
  const perfPill = element('span', { id: 'objects-perf-pill', class: 'perf-badge', hidden: true });
  let lastQuery, nextCursor;
  let queryAbort = null;
  let activeVirtualTable = null;
  let selectedObjectKey = null;
  let localFilterTimer = 0;

  const prevCleanup = cleanup;
  cleanup = () => {
    prevCleanup();
    clearTimeout(localFilterTimer);
    if (queryAbort) {
      queryAbort.abort();
      queryAbort = null;
    }
  };

  function updatePerfBadge(source, elapsedMs) {
    if (!perfPill) return;
    const ms = Math.max(0, Math.round(elapsedMs));
    const isHit = source === 'fresh' || source === 'stale';
    perfPill.hidden = false;
    perfPill.className = `perf-badge${isHit ? ' cache-hit' : ''}`;
    perfPill.dataset.cacheSource = source;
    perfPill.textContent = isHit ? `⚡ 缓存命中 · ${ms} ms` : `${ms} ms`;
  }

  const activeTypeCountBadge = element('span', { class: 'panel-count', hidden: true });
  const typeRail = element(
    'aside',
    { class: 'explorer-type-rail', 'data-testid': 'explorer-type-rail', 'aria-label': '对象类型目录' },
    element(
      'div',
      { class: 'explorer-type-rail-head' },
      element('span', {}, '对象类型'),
      element('span', {}, `${visibleTypes.length} 类`),
    ),
    element(
      'div',
      { class: 'explorer-type-list' },
      visibleTypes.map((t) => {
        const isCurrent = t.apiName === type;
        return element(
          'button',
          {
            type: 'button',
            class: `explorer-type-item${isCurrent ? ' active' : ''}`,
            'data-explorer-type': t.apiName,
            'aria-current': isCurrent ? 'true' : 'false',
            onclick: () => {
              if (state.type === t.apiName) return;
              state.type = t.apiName;
              renderObjects();
            },
          },
          element(
            'span',
            { class: 'explorer-type-names' },
            element('span', {}, t.displayName || t.apiName),
            t.displayName && t.displayName !== t.apiName
              ? element('span', { class: 'explorer-type-sub' }, t.apiName)
              : null,
          ),
          isCurrent ? activeTypeCountBadge : null,
        );
      }),
    ),
  );

  function renderRowsTable(autoSelectFirst = false) {
    const schema = state.model.objectTypes.find((t) => t.apiName === type);
    const columns = [
      schema.titleProperty,
      ...propertyNames.filter((name) => name !== schema.titleProperty && name !== schema.primaryKey),
      schema.primaryKey,
    ].slice(0, 5);
    if (mode.value === 'semantic') columns.push('__score');

    const needle = localFilter.value.trim().toLowerCase();
    const visibleRows = needle
      ? state.rows.filter((obj) => {
          if (String(obj.ref?.id ?? '').toLowerCase().includes(needle)) return true;
          return columns.some((col) => {
            if (col === '__score') return false;
            const v = obj.properties?.[col];
            return v != null && String(v).toLowerCase().includes(needle);
          });
        })
      : state.rows;

    const selectRow = (index) => {
      const targetObj = visibleRows[index];
      if (!targetObj) return Promise.resolve();
      selectedObjectKey = `${targetObj.ref.type}:${targetObj.ref.id}`;
      if (activeVirtualTable) {
        activeVirtualTable.setSelected({ index, key: selectedObjectKey });
      } else {
        results.querySelectorAll('tbody tr').forEach((tr, i) => {
          const selected = i === index;
          tr.classList.toggle('selected', selected);
          tr.setAttribute('aria-selected', String(selected));
        });
      }
      return showObject(targetObj, detail, fmt);
    };

    const renderCells = (object) =>
      columns.map((name) =>
        name === '__score'
          ? element('span', { class: 'val-num' }, object.semanticScore.toFixed(3))
          : name === schema.titleProperty
            ? element('span', { class: 'obj-title' }, stringify(object.properties[name]))
            : name === schema.primaryKey
              ? element('span', { class: 'code' }, stringify(object.properties[name]))
              : displayProperty(object.properties[name], schema.properties[name], name, fmt, object.properties),
      );

    activeVirtualTable = null;
    if (!state.rows.length) {
      results.replaceChildren(empty('没有符合条件的对象。'));
    } else if (!visibleRows.length) {
      results.replaceChildren(empty('当前本地筛选条件下没有匹配对象。'));
    } else if (visibleRows.length > 60 && perfModule?.createVirtualTable) {
      const vScroll = perfModule.createVirtualTable({
        element,
        headers: columns.map((name) => (name === '__score' ? '相似度' : name)),
        items: visibleRows,
        renderRowCells: renderCells,
        selectedKey: selectedObjectKey,
        getRowKey: (obj) => `${obj.ref.type}:${obj.ref.id}`,
        onSelect: (index) => Promise.resolve(selectRow(index)).catch((error) => notice(error.message, true)),
      });
      activeVirtualTable = vScroll._virtualTable;
      results.replaceChildren(vScroll);
    } else {
      results.replaceChildren(
        table(
          columns.map((name) => (name === '__score' ? '相似度' : name)),
          visibleRows.map(renderCells),
          selectRow,
        ),
      );
    }

    if (nextCursor) {
      results.append(element('div', { class: 'workshop-pagination' }, button('继续加载', () => load(true))));
    }
    const countNode = $('#result-count');
    if (countNode) {
      countNode.textContent = needle
        ? `显示 ${visibleRows.length} / ${state.rows.length} 个对象${nextCursor ? '，还有更多' : ''}`
        : `${state.rows.length} 个对象${nextCursor ? '，还有更多' : ''}`;
    }
    if (activeTypeCountBadge) {
      activeTypeCountBadge.hidden = false;
      activeTypeCountBadge.textContent = `${state.rows.length}${nextCursor ? '+' : ''}`;
    }
    if (autoSelectFirst && visibleRows.length > 0) {
      void selectRow(0).catch((error) => notice(error.message, true));
    }
  }

  localFilter.addEventListener('input', () => {
    clearTimeout(localFilterTimer);
    localFilterTimer = setTimeout(() => {
      renderRowsTable(false);
    }, 100);
  });

  const load = async (append = false, { force = false } = {}) => {
    if (queryAbort) queryAbort.abort();
    const controller = new AbortController();
    queryAbort = controller;
    let page;
    let reqMeta = { source: 'network', elapsedMs: 0 };
    try {
      if (mode.value === 'semantic') {
        if (!semanticName.value) throw new Error('请输入已配置的语义索引名称');
        const t0 = performance.now();
        const found = await service(
          'semantic_search',
          {
            name: semanticName.value,
            text: search.value,
            ...(state.scenario ? { scenarioId: state.scenario } : {}),
          },
          { signal: controller.signal },
        );
        reqMeta = { source: 'network', elapsedMs: performance.now() - t0 };
        page = { items: found.items ?? found.results ?? [] };
        page.items = page.items.map((item) => ({ ...(item.object ?? item), semanticScore: item.score }));
        if (page.items.some((item) => item.ref.type !== type)) throw new Error('语义索引与当前选择的对象类型不同');
      } else {
        const predicates = [];
        if (search.value)
          predicates.push({
            op: 'text',
            property: state.model.objectTypes.find((t) => t.apiName === type).titleProperty,
            value: search.value,
          });
        if (filterValue.value) {
          const fieldType = state.model.objectTypes.find((t) => t.apiName === type).properties[
            filterProperty.value
          ]?.schema.type;
          predicates.push({
            op: filterOp.value,
            property: filterProperty.value,
            value: ['number', 'integer'].includes(fieldType) ? Number(filterValue.value) : filterValue.value,
          });
        }
        lastQuery = { type, limit: 100, ...(predicates.length ? { filter: { op: 'all', predicates } } : {}) };
        const res = await queryWithMeta(
          { ...lastQuery, ...(append && nextCursor ? { cursor: nextCursor } : {}) },
          { signal: controller.signal, bypassCache: force },
        );
        page = res.data;
        reqMeta = res;
      }
    } catch (error) {
      if (error?.name === 'AbortError' || controller.signal.aborted) return;
      throw error;
    } finally {
      if (queryAbort === controller) queryAbort = null;
    }
    if (!results.isConnected || controller.signal.aborted) return;
    state.rows = append ? [...state.rows, ...page.items] : page.items;
    nextCursor = page.cursor;
    updatePerfBadge(reqMeta.source, reqMeta.elapsedMs);
    renderRowsTable(!append);
  };
  search.onkeydown = (event) => {
    if (event.key === 'Enter') load(false, { force: true }).catch((error) => notice(error.message, true));
  };
  $('#main').replaceChildren(
    heading(
      '对象探索',
      '查询已授权的对象，沿关系导航，并查看每项变更。',
      button('保存对象集', () => {
        const name = element('input', { placeholder: '对象集名称' }),
          setMode = select(
            mode.value==='semantic'?[['static','固定语义结果']]:[['dynamic','动态查询'],['static','固定成员']],
            mode.value==='semantic'?'static':'dynamic',
          );
        modal(
          '保存对象集',
          element(
            'div',
            {},
            field('名称', name),
            field('成员方式',setMode),
            button(
              '保存',
              async () => {
                const set=mode.value==='semantic'?{op:'refs',objects:state.rows.map(object=>object.ref)}:{op:'query',query:{...lastQuery}};
                if(set.query)delete set.query.limit;
                await service('save_set', {
                  requestId: crypto.randomUUID(),
                  name: name.value,
                  mode:setMode.value,
                  set,
                });
                $('#editor').close();
                notice('对象集已保存');
              },
              'primary',
            ),
          ),
        );
      }),
      button('语义索引', () => semanticDialog(type)),
      button('视图设置', async () => {
        const view = await service('object_view', { type }),
          checks = propertyNames.map((name) => {
            const check = element('input', { type: 'checkbox' });
            check.checked = view.properties.includes(name);
            return { name, check };
          });
        modal(
          '配置对象详情',
          element(
            'div',
            {},
            checks.map((item) => element('label', { class: 'check' }, item.check, item.name)),
            button(
              '保存视图',
              async () => {
                await service('save_object_view', {
                  ...view,
                  properties: checks.filter((item) => item.check.checked).map((item) => item.name),
                });
                $('#editor').close();
                notice('视图已保存');
              },
              'primary',
            ),
          ),
        );
      }),
    ),
    element(
      'div',
      { class: 'explorer-3pane' },
      typeRail,
      element(
        'div',
        { class: 'explorer-main-col' },
        element(
          'div',
          { class: 'toolbar' },
          groupSelect,
          typeSelect,
          mode,
          search,
          semanticName,
          button('查询', () => load(false, { force: true }), 'primary'),
        ),
        advanced,
        element(
          'div',
          { class: 'toolbar' },
          element('span', { id: 'result-count', class: 'subtle' }),
          perfPill,
          localFilter,
          element('span', { class: 'spacer' }),
          state.scenario && element('span', { class: 'badge' }, '当前方案 ' + state.scenario.slice(0, 8)),
          button('聚合', async () => {
            const property = select(propertyNames, propertyNames[0]),
              metric = select(['count', 'sum', 'avg', 'min', 'max'], 'count');
            modal(
              '聚合当前对象集',
              element(
                'div',
                {},
                field('计算', metric),
                field('属性', property),
                button(
                  '计算',
                  async () => {
                    const { limit, ...q } = lastQuery;
                    const result = await service('aggregate_set', {
                      set: { op: 'query', query: q },
                      metrics: {
                        value:
                          metric.value === 'count'
                            ? { op: 'count' }
                            : { op: metric.value, property: property.value },
                      },
                      ...(state.scenario ? { scenarioId: state.scenario } : {}),
                    });
                    modal(
                      '聚合结果',
                      table(
                        ['结果'],
                        result.items.map((item) => [stringify(item.metrics.value)]),
                      ),
                    );
                  },
                  'primary',
                ),
              ),
            );
          }),
        ),
        element('div', { class: 'split' }, results, detail),
      ),
    ),
  );
  await load();
}
const PERSON_TYPE_RE = /^(person|people|contact|user|member|employee|stakeholder|owner|individual)$/i;
const ORG_TYPE_RE = /^(organization|org|company|enterprise|customerorg|vendor|partner|team|department)$/i;

function resolveLinkMetadata(sourceType, navName) {
  for (const def of state.model?.linkTypes ?? []) {
    if (def.from?.type === sourceType && def.from?.name === navName) {
      return {
        navName,
        apiName: def.apiName,
        description: def.description ?? '',
        targetType: def.to?.type ?? '',
        cardinality: def.to?.cardinality ?? 'many',
        direction: 'outbound',
      };
    }
    if (def.to?.type === sourceType && def.to?.name === navName) {
      return {
        navName,
        apiName: def.apiName,
        description: def.description ?? '',
        targetType: def.from?.type ?? '',
        cardinality: def.from?.cardinality ?? 'many',
        direction: 'inbound',
      };
    }
  }
  return null;
}

function classifyKeyStakeholderLink(meta) {
  if (!meta || !meta.targetType) return null;
  const nav = String(meta.navName ?? '');
  const api = String(meta.apiName ?? '');
  const combined = `${nav} ${api}`.toLowerCase();
  const isPersonTarget = PERSON_TYPE_RE.test(meta.targetType);
  const isOrgTarget = ORG_TYPE_RE.test(meta.targetType);
  const targetModel = state.model?.objectTypes?.find((t) => t.apiName === meta.targetType);

  if (/(^|[_\s-])(ownerperson|owner|ownedby|accountowner|dealowner|projectowner)($|[_\s-])|ownerperson|owner_person/i.test(combined)) {
    return { ...meta, priority: 10, roleLabel: '负责人', emptyLabel: '未指派', kind: isOrgTarget ? 'org' : 'person' };
  }
  if (/(^|[_\s-])(assignee|assignedto|handler)($|[_\s-])/i.test(combined)) {
    return { ...meta, priority: 15, roleLabel: '经办人', emptyLabel: '未指派', kind: isOrgTarget ? 'org' : 'person' };
  }
  if (/primarycontact|primary_contact|maincontact|main_contact/i.test(combined)) {
    return { ...meta, priority: 20, roleLabel: '主联系人', emptyLabel: '未关联', kind: 'person' };
  }
  if (/(^|[_\s-])(contact|contacts|contactperson|contactpersons)($|[_\s-])/i.test(combined)) {
    return { ...meta, priority: 25, roleLabel: '联系人', emptyLabel: '未关联', kind: 'person' };
  }
  if (/stakeholder|keyperson|relatedperson|persons|people/i.test(combined)) {
    return { ...meta, priority: 30, roleLabel: '关系人', emptyLabel: '未关联', kind: 'person' };
  }
  if (/participant|attendee/i.test(combined)) {
    return { ...meta, priority: 34, roleLabel: '参与人', emptyLabel: '未关联', kind: 'person' };
  }
  if (/promisedby|promised_by/i.test(combined)) {
    return { ...meta, priority: 36, roleLabel: '承诺方', emptyLabel: '未关联', kind: isOrgTarget ? 'org' : 'person' };
  }
  if (/promisedto|promised_to/i.test(combined)) {
    return { ...meta, priority: 37, roleLabel: '受诺方', emptyLabel: '未关联', kind: isOrgTarget ? 'org' : 'person' };
  }
  if (/counterparty/i.test(combined)) {
    return { ...meta, priority: 38, roleLabel: '对手方', emptyLabel: '未关联', kind: isPersonTarget ? 'person' : 'org' };
  }
  if (/(^|[_\s-])(organization|organizations|org|company|customerorg|clientorg)($|[_\s-])/i.test(combined)) {
    return { ...meta, priority: 40, roleLabel: '关联组织', emptyLabel: '未关联', kind: 'org' };
  }
  if (/(^|[_\s-])subject($|[_\s-])/i.test(combined) && (isPersonTarget || isOrgTarget)) {
    return { ...meta, priority: 44, roleLabel: '主体对象', emptyLabel: '未关联', kind: isOrgTarget ? 'org' : 'person' };
  }
  if (/reviewer|approver/i.test(combined) && (isPersonTarget || isOrgTarget)) {
    return { ...meta, priority: 46, roleLabel: '审阅人', emptyLabel: '未指派', kind: isOrgTarget ? 'org' : 'person' };
  }
  if (isPersonTarget) {
    const desc = meta.description && meta.description.length <= 10 ? meta.description : '';
    const roleLabel = desc || targetModel?.displayName || meta.navName;
    return { ...meta, priority: 60, roleLabel, emptyLabel: '未关联', kind: 'person' };
  }
  if (isOrgTarget) {
    const desc = meta.description && meta.description.length <= 10 ? meta.description : '';
    const roleLabel = desc || targetModel?.displayName || '关联组织';
    return { ...meta, priority: 65, roleLabel, emptyLabel: '未关联', kind: 'org' };
  }
  return null;
}

function getActionsForObject(object) {
  const typeDef = state.model?.objectTypes?.find((t) => t.apiName === object?.ref?.type);
  const ifaceNames = new Set(Object.keys(typeDef?.interfaces ?? {}));
  return (state.model?.actionTypes ?? []).filter((action) =>
    Object.values(action.objectParameters ?? {}).some(
      (paramType) => paramType === object?.ref?.type || ifaceNames.has(paramType),
    ),
  );
}

function pickBindingActionForLink(object, linkInfo, objectActions) {
  if (!objectActions.length) return null;
  const navLower = String(linkInfo.navName ?? '').toLowerCase();
  const targetLower = String(linkInfo.targetType ?? '').toLowerCase();
  const scoreAction = (action) => {
    let score = 0;
    const text = `${action.apiName} ${action.description ?? ''} ${Object.keys(action.parameters?.properties ?? {}).join(' ')}`.toLowerCase();
    if (navLower && text.includes(navLower)) score += 6;
    if (targetLower && text.includes(targetLower)) score += 3;
    if (/link|bind|assign|owner|contact|stakeholder|relation|establish/i.test(text)) score += 4;
    if (/update|edit|set/i.test(text)) score += 1;
    return score;
  };
  const ranked = [...objectActions].sort((a, b) => scoreAction(b) - scoreAction(a));
  return ranked[0] ?? null;
}

function objectMonogram(title) {
  const clean = String(title ?? '').trim();
  if (!clean) return 'O';
  if (/^[A-Za-z0-9]/.test(clean)) {
    const parts = clean.split(/[\s_-]+/).filter(Boolean);
    if (parts.length >= 2) return (parts[0][0] + parts[1][0]).toUpperCase();
    return clean.slice(0, 2).toUpperCase();
  }
  return clean.slice(0, 1);
}

let showObjectGeneration = 0;
async function showObject(object, target, fmtArg, navStack = []) {
  const generation = ++showObjectGeneration;
  state.selected = object;
  state.activeType = object?.ref?.type ?? state.activeType;
  syncAiFdeContext();
  const fmt = fmtArg ?? (await loadFormat());
  if (generation !== showObjectGeneration) return;
  const type = state.model.objectTypes.find((t) => t.apiName === object.ref.type);
  let view;
  try {
    view = await service('object_view', { type: object.ref.type });
  } catch {
    view = {
      type: object.ref.type,
      title: type?.displayName ?? object.ref.type,
      properties: Object.keys(type?.properties ?? object.properties ?? {}),
      links: [],
      actions: [],
      revision: 0,
    };
  }
  if (generation !== showObjectGeneration) return;
  const isWide = (val, key = '') => {
    if (val == null) return false;
    if (typeof val === 'object') return true;
    if (/summary|description|note|content|body|detail|reason|title/i.test(key)) return true;
    if (typeof val === 'string') {
      let units = 0;
      for (const ch of val) units += ch.charCodeAt(0) > 127 ? 2 : 1;
      return units > 28;
    }
    return false;
  };

  const navigateToLinkedObject = async (linkedObj) => {
    let resolved = linkedObj;
    try {
      resolved = await service('read_object', {
        object: linkedObj.ref,
        ...(state.scenario ? { scenarioId: state.scenario } : {}),
      });
    } catch {
      resolved = linkedObj;
    }
    await showObject(resolved, target, fmt, [...navStack, object]);
  };

  const objectActions = getActionsForObject(object);
  const displayTitle = titleOf(object);
  const backBtn =
    navStack.length > 0
      ? button(
          `← 返回 ${titleOf(navStack[navStack.length - 1])}`,
          () => showObject(navStack[navStack.length - 1], target, fmt, navStack.slice(0, -1)),
          'obj360-back-btn',
        )
      : null;
  if (backBtn) backBtn.dataset.testid = 'obj360-back-btn';

  // Classify prioritized Person / Organization / stakeholder / owner links dynamically
  const keyLinks = (view.links ?? [])
    .map((navName) => classifyKeyStakeholderLink(resolveLinkMetadata(object.ref.type, navName)))
    .filter(Boolean)
    .sort((a, b) => a.priority - b.priority)
    .slice(0, 6);

  const keyLinksStrip = keyLinks.length
    ? element(
        'section',
        { class: 'obj360-key-links', 'data-testid': 'obj360-key-links', 'aria-label': '关键关联对象（负责人 · 关系人 · 组织）' },
        element(
          'div',
          { class: 'obj360-key-links-head' },
          element('span', {}, '关键关联对象'),
          element('span', { class: 'subtle' }, '点击直达 360° 视图'),
        ),
        element(
          'div',
          { class: 'obj360-key-links-chips' },
          element('span', { class: 'subtle' }, '正在读取关键关联…'),
        ),
      )
    : null;

  const node = element(
    'div',
    { class: 'inspector-card obj360-card' },
    element(
      'div',
      { class: 'inspector-header' },
      backBtn,
      element(
        'div',
        { class: 'obj360-identity' },
        element('div', { class: 'obj360-avatar', 'aria-hidden': 'true' }, objectMonogram(displayTitle)),
        element(
          'div',
          { class: 'obj360-title-wrap' },
          element(
            'div',
            { class: 'obj360-title-row' },
            element('h2', {}, displayTitle),
            element('span', { class: 'badge' }, type?.displayName || object.ref.type),
            element('span', { class: 'inspector-rev' }, `修订 ${object.revision}`),
          ),
          element(
            'div',
            { class: 'inspector-meta-row' },
            element('span', { class: 'code subtle' }, `${object.ref.type}:${object.ref.id}`),
            copyButton(object.ref.id, '复制 ID'),
          ),
        ),
      ),
      element(
        'div',
        { class: 'inspector-actions obj360-actions' },
        button('执行操作', () => actionDialog(object), 'primary btn-compact'),
        button(
          '编辑历史',
          async () => {
            const history = await service('edit_history', { object: object.ref });
            modal(
              '编辑历史',
              history.items.length
                ? table(
                    ['操作', '时间', '修改后'],
                    history.items.map((item) => [
                      item.operation,
                      fmt.renderHumanTime(element, item.at),
                      fmt.formatCellValue(element, item.after),
                    ]),
                  )
                : empty('没有可见的编辑记录。'),
            );
          },
          'btn-compact',
        ),
        button(
          '查看图谱',
          () => {
            state.graphRoot = object.ref;
            navigate('graph');
          },
          'btn-compact',
        ),
        button('来源身份', () => identityDialog(object), 'btn-compact'),
      ),
    ),
    keyLinksStrip,
    element(
      'dl',
      { class: 'inspector-props' },
      (view.properties ?? [])
        .filter((name) => type?.properties?.[name] && !isPropertySuppressedForObject(name, type.properties[name], type, object.properties))
        .map((name) => {
          const raw = object.properties[name];
          const propDef = type.properties[name];
          return element(
            'div',
            { class: `inspector-prop${isWide(raw, name) ? ' wide' : ''}` },
            element('dt', { title: `${name}${propDef?.description ? ' — ' + propDef.description : ''}` }, resolvePropertyLabel(propDef, name)),
            element(
              'dd',
              {},
              displayProperty(raw, propDef, name, fmt, object.properties, {
                detailedStruct: true,
                onNavigateRef: (targetRef) => navigateToLinkedObject({ ref: targetRef, properties: {} }),
              }),
            ),
          );
        }),
    ),
  );

  // Cache loaded links per navName so hoisted strip & bottom relation tabs share data cleanly
  const loadedLinkCache = new Map();

  if (view.links?.length > 0) {
    const relTabs = element('div', { class: 'obj360-rel-tabs', role: 'tablist', 'aria-label': '关联关系' });
    const relBody = element('div', { class: 'obj360-rel-body' });
    let activeRelLink = null;
    const relButtons = new Map();

    const openRelTab = async (linkName) => {
      activeRelLink = linkName;
      for (const [name, btn] of relButtons) {
        const isActive = name === linkName;
        btn.classList.toggle('active', isActive);
        btn.setAttribute('aria-selected', String(isActive));
      }
      relBody.replaceChildren(element('span', { class: 'subtle' }, '正在加载关联对象…'));
      try {
        let items = loadedLinkCache.get(linkName);
        let truncated = false;
        if (!items) {
          const related = await relatedObjects(object.ref, linkName);
          items = related.items;
          truncated = related.truncated;
          loadedLinkCache.set(linkName, items);
        }
        if (generation !== showObjectGeneration || activeRelLink !== linkName || !relBody.isConnected) return;
        const countSpan = relButtons.get(linkName)?.querySelector('.panel-count');
        if (countSpan) countSpan.textContent = String(items.length);
        relBody.replaceChildren(
          items.length
            ? element(
                'div',
                {},
                ...(truncated ? [element('p', { class: 'subtle' }, `仅显示前 ${items.length} 个关联对象。`)] : []),
                table(
                  ['对象', '类型', '标识'],
                  items.map((item) => [
                    element('span', { class: 'obj-title' }, titleOf(item)),
                    element('span', { class: 'badge' }, item.ref.type),
                    element('span', { class: 'code subtle' }, item.ref.id),
                  ]),
                  (index) => navigateToLinkedObject(items[index]),
                ),
              )
            : element('div', { class: 'subtle' }, '该关系下暂无关联对象。'),
        );
      } catch (error) {
        if (generation === showObjectGeneration && activeRelLink === linkName && relBody.isConnected) {
          relBody.replaceChildren(element('div', { class: 'subtle' }, error.message || '读取关联对象失败'));
        }
      }
    };

    for (const linkName of view.links) {
      const meta = resolveLinkMetadata(object.ref.type, linkName);
      const classified = classifyKeyStakeholderLink(meta);
      const tabLabel = classified?.roleLabel ? `${classified.roleLabel} (${linkName})` : linkName;
      const tabBtn = element(
        'button',
        {
          type: 'button',
          role: 'tab',
          class: 'obj360-rel-tab',
          'aria-selected': 'false',
          onclick: () => void openRelTab(linkName),
        },
        element('span', {}, tabLabel),
        element('span', { class: 'panel-count' }, '·'),
      );
      relButtons.set(linkName, tabBtn);
      relTabs.append(tabBtn);
    }
    relBody.replaceChildren(element('div', { class: 'subtle' }, '点击上方关联关系标签查看并直达关联对象。'));
    node.append(element('section', { class: 'obj360-relations' }, relTabs, relBody));
  }

  target.replaceChildren(node);

  // Hydrate hoisted key Person / Organization / stakeholder chips asynchronously via SWR-cached follow_links
  if (keyLinksStrip && keyLinks.length) {
    const chipsHost = keyLinksStrip.querySelector('.obj360-key-links-chips');
    const results = await Promise.allSettled(
      keyLinks.map(async (linkInfo) => {
        const res = await service('follow_links', {
          object: object.ref,
          link: linkInfo.navName,
          ...(state.scenario ? { scenarioId: state.scenario } : {}),
        });
        const items = Array.isArray(res) ? res : Array.isArray(res?.items) ? res.items : [];
        return { linkInfo, items };
      }),
    );
    if (generation !== showObjectGeneration || !chipsHost?.isConnected) return;

    const chipNodes = [];
    for (const outcome of results) {
      if (outcome.status !== 'fulfilled') continue;
      const { linkInfo, items } = outcome.value;
      loadedLinkCache.set(linkInfo.navName, items);
      // Update matching bottom relation tab count badge if present
      const matchingTab = node.querySelector(`.obj360-rel-tab`);
      if (matchingTab) {
        for (const tabBtn of node.querySelectorAll('.obj360-rel-tab')) {
          if (tabBtn.textContent?.includes(linkInfo.navName)) {
            const c = tabBtn.querySelector('.panel-count');
            if (c) c.textContent = String(items.length);
          }
        }
      }

      if (items.length > 0) {
        const visibleItems = items.slice(0, 6);
        for (const linked of visibleItems) {
          const targetName = titleOf(linked);
          const chip = element(
            'button',
            {
              type: 'button',
              class: `key-link-chip${linkInfo.kind === 'org' ? ' org-chip' : ''}`,
              'data-testid': 'key-link-chip',
              'data-link-name': linkInfo.navName,
              'data-target-type': linked.ref.type,
              'data-target-id': linked.ref.id,
              title: `查看 ${linkInfo.roleLabel}：${targetName} (${linked.ref.type}:${linked.ref.id})`,
              onclick: () => void navigateToLinkedObject(linked).catch((err) => notice(err.message, true)),
            },
            element('span', { class: 'key-link-role' }, linkInfo.roleLabel),
            element('span', { 'aria-hidden': 'true' }, '·'),
            element('span', { class: 'key-link-name' }, targetName),
          );
          chipNodes.push(chip);
        }
        if (items.length > 6) {
          chipNodes.push(
            element('span', { class: 'panel-count' }, `${linkInfo.roleLabel} +${items.length - 6}`),
          );
        }
      } else {
        const bindAction = pickBindingActionForLink(object, linkInfo, objectActions);
        const assignBtn = bindAction
          ? element(
              'button',
              {
                type: 'button',
                class: 'key-link-assign-btn',
                'data-testid': 'key-link-assign-btn',
                title: `通过 ${bindAction.apiName} 补全${linkInfo.roleLabel}`,
                onclick: () =>
                  actionDialog(object, {
                    defaultAction: bindAction.apiName,
                    actions: objectActions.map((a) => a.apiName),
                  }),
              },
              linkInfo.emptyLabel === '未指派' ? '指派' : '关联',
            )
          : null;
        chipNodes.push(
          element(
            'span',
            {
              class: 'key-link-empty-chip',
              'data-testid': 'key-link-empty',
              'data-link-name': linkInfo.navName,
            },
            element('span', {}, `${linkInfo.roleLabel}：${linkInfo.emptyLabel}`),
            assignBtn,
          ),
        );
      }
    }

    if (chipNodes.length > 0) {
      chipsHost.replaceChildren(...chipNodes);
    } else {
      keyLinksStrip.remove();
    }
  }
}
function actionDialog(object, options = {}) {
  const scenarioId = options.live ? null : state.scenario;
  const actions = options.actions
    ? state.model.actionTypes.filter(action => options.actions.includes(action.apiName))
    : state.model.actionTypes;
  if (!actions.length) throw new Error('当前身份没有可用的流程操作。');
  const defaultActionName =
    options.defaultAction && actions.some((a) => a.apiName === options.defaultAction)
      ? options.defaultAction
      : actions[0].apiName;
  const picker = select(
      actions.map((action) => [action.apiName, action.apiName]),
      defaultActionName,
    ),
    holder = element('div');
  const draw = () => {
    const action = actions.find((action) => action.apiName === picker.value),
      initial = { ...options.initial };
    for (const [name, type] of Object.entries(action.objectParameters))
      if (
        type === object?.ref.type ||
        state.model.objectTypes.find((item) => item.apiName === object?.ref.type)?.interfaces[type]
      )
        initial[name] ??= object.ref;
    const form = jsonSchemaForm(action.parameters, initial);
    holder.replaceChildren(
      element('p', {}, action.description),
      form.node,
      element(
        'div',
        { class: 'actions' },
        button(
          scenarioId ? '提交到当前方案' : '提交操作',
          async () => {
            const result = await applyAction(action.apiName, form.read(), scenarioId);
            $('#editor').close();
            notice('操作已提交');
            if (result?.type && result?.id) {
              const current = await service('read_object', {
                object: result,
                ...(scenarioId ? { scenarioId } : {}),
              });
              state.selected = current;
            }
            await render();
          },
          'primary',
        ),
      ),
    );
  };
  picker.onchange = draw;
  draw();
  modal('对象操作', element('div', {}, picker, holder));
}

async function renderFunctionInvocations() {
  const ontology = state.ontology;
  const fmt = await loadFormat();
  const functions = [...new Set(state.model.functionTypes.map(item => item.apiName))].sort();
  if (!functions.length) {
    $('#main').replaceChildren(
      heading('函数调用', '查看已发布本体函数的调用历史、执行耗时、Fuel 与模型用量统计。'),
      empty('当前没有可查看的函数。'),
    );
    return;
  }
  const picker = select(functions, functions[0]);
  const results = element('div');
  let generation = 0;
  async function load(cursor) {
    const sequence = ++generation;
    const query = new URLSearchParams({ ontology, function: picker.value });
    if (cursor) query.set('before', cursor);
    const data = await request('/ontology/function-invocations?' + query);
    if (sequence !== generation || !results.isConnected) return;
    const callbackText = callbacks => Object.entries(callbacks)
      .map(([operation, values]) => `${operation} ×${values.count} · ${values.durationMs.toFixed(1)} ms`).join(' / ');
    results.replaceChildren(
      data.items.length ? table(
        ['时间', '版本', '调用者', '状态', '耗时', '宿主耗时', 'Fuel', '模型用量', '宿主回调'],
        data.items.map(item => [
          fmt.renderHumanTime(element, item.startedAt), item.version ?? '内置', item.owner,
          item.status === 'returned'
            ? fmt.renderStatusPill(element, '成功', 'success', item.status)
            : fmt.renderStatusPill(element, item.errorCode || '异常', 'danger', item.errorCode || item.status),
          item.durationMs + ' ms', item.hostMs === null ? null : item.hostMs + ' ms',
          item.fuelUsed?.toLocaleString(), item.modelUsage?.map(row => row.alias + ' · 输入 ' + row.inputTokens + ' / 输出 ' + row.outputTokens
            + (row.reportedCalls < row.calls ? '（' + (row.calls - row.reportedCalls) + ' 次无完整报告）' : '')).join('，'), callbackText(item.callbacks),
        ]),
      ) : empty('过去 30 天没有此函数的调用记录。'),
      ...(data.cursor ? [button('更早的调用', () => load(data.cursor))] : []),
    );
  }
  picker.onchange = () => { results.replaceChildren(); void load().catch(error => notice(error.message, true)); };
  $('#main').replaceChildren(
    heading('函数调用', '查看已发布本体函数的调用历史、执行耗时、Fuel 与模型用量统计。'),
    surface(field('函数', picker), button('刷新', () => load()), results),
  );
  await load();
}

function isProcessLogType(type) {
  if (!type) return false;
  if (type.typeClasses?.some((item) => item.kind === 'machinery-log')) return true;
  if (/(?:Process|Transition|State)Log$/i.test(type.apiName ?? '')) return true;
  if (/process log|流程日志|状态日志|过程日志/i.test(type.displayName ?? '')) return true;
  return false;
}
function cardinalityLabel(link) {
  const from = link?.from?.cardinality === 'one' ? '1' : 'N';
  const to = link?.to?.cardinality === 'one' ? '1' : from === 'N' ? 'M' : 'N';
  return `${from}:${to}`;
}
async function renderModel() {
  const pageSignal = activePageAbort?.signal;
  const freshRaw = await service('raw_definition', {}, { signal: pageSignal });
  if (pageSignal?.aborted) return;
  state.raw = freshRaw;
  const baseRelease = state.membership.release;
  const draft = structuredClone(state.raw);
  draft.objectTypes ??= [];
  draft.linkTypes ??= [];
  const pendingModelType = state.pendingModelObjectType;
  state.pendingModelObjectType = null;
  const pendingIdx = pendingModelType
    ? draft.objectTypes.findIndex((t) => t.apiName === pendingModelType)
    : -1;
  const selected = { group: 'objectTypes', index: pendingIdx >= 0 ? pendingIdx : 0 };
  const groups = [
    ['objectTypes', '对象类型'],
    ['interfaceTypes', 'Interfaces'],
    ['sharedProperties', '共享属性'],
    ['valueTypes', '值类型'],
    ['structTypes', 'Structs'],
    ['typeGroups', '类型分组'],
    ['linkTypes', '关系类型'],
    ['actionTypes', '操作类型'],
  ];
  const graphCapableGroups = new Set(['objectTypes', 'linkTypes']);
  let viewMode = state.modelView ?? 'graph';
  const processLogTypes = () => (draft.objectTypes ?? []).filter(isProcessLogType);
  let hideProcessLogs = processLogTypes().length > 0;
  let searchQuery = '';
  let graphLayout = state.modelGraphLayout ?? 'force';
  let graphController = null;

  const group = select(groups, selected.group);
  const list = element('div', { class: 'list model-tree' });
  const editor = element('div', { class: 'surface pad model-editor-pane' });
  const bodyHost = element('div', { class: 'model-body-host' });
  const graphCanvasHost = element('div', { class: 'model-graph-canvas-host' });
  const graphStats = element('div', { class: 'graph-stats-strip' });
  const graphSearchInput = element('input', {
    type: 'search',
    class: 'graph-search-input',
    placeholder: '搜索对象类型或关系，回车定位…',
    'aria-label': '搜索本体对象类型或关系',
  });
  const searchHint = element('span', { class: 'graph-search-hint' });

  const viewGraphBtn = element(
    'button',
    {
      type: 'button',
      class: 'seg-btn',
      role: 'tab',
      onclick: () => setViewMode('graph'),
    },
    '网状图谱',
  );
  const viewListBtn = element(
    'button',
    {
      type: 'button',
      class: 'seg-btn',
      role: 'tab',
      onclick: () => setViewMode('list'),
    },
    '列表表单',
  );
  const viewSwitcher = element(
    'div',
    { class: 'segmented-control', role: 'tablist', 'aria-label': '建模视图切换' },
    viewGraphBtn,
    viewListBtn,
  );

  const layoutButtons = [
    ['force', '力导向'],
    ['radial', '环形'],
    ['hierarchical', '分层'],
  ].map(([mode, label]) =>
    element(
      'button',
      {
        type: 'button',
        class: 'pill-toggle',
        'data-layout-mode': mode,
        onclick: () => {
          graphLayout = mode;
          state.modelGraphLayout = mode;
          updateLayoutButtons();
          graphController?.setLayout(mode);
        },
      },
      label,
    ),
  );
  const updateLayoutButtons = () => {
    for (const btn of layoutButtons) {
      const active = btn.dataset.layoutMode === graphLayout;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    }
  };

  const noiseFilterBtn = element('button', {
    type: 'button',
    class: 'pill-toggle',
    onclick: () => {
      hideProcessLogs = !hideProcessLogs;
      updateNoiseFilterButton();
      syncGraph({ preservePositions: false, fit: true });
      updateGraphStats();
    },
  });
  const updateNoiseFilterButton = () => {
    const count = processLogTypes().length;
    noiseFilterBtn.hidden = count === 0;
    noiseFilterBtn.textContent = `隐藏流程日志 (${count})`;
    noiseFilterBtn.classList.toggle('active', hideProcessLogs);
    noiseFilterBtn.setAttribute('aria-pressed', String(hideProcessLogs));
  };

  const isGraphModeActive = () => viewMode === 'graph' && graphCapableGroups.has(group.value);

  const updateViewSwitcher = () => {
    const graphActive = isGraphModeActive();
    viewGraphBtn.classList.toggle('active', graphActive);
    viewGraphBtn.setAttribute('aria-selected', String(graphActive));
    viewListBtn.classList.toggle('active', !graphActive);
    viewListBtn.setAttribute('aria-selected', String(!graphActive));
  };

  const buildTypeGroupMap = () => {
    const map = new Map();
    for (const tg of draft.typeGroups ?? []) {
      for (const apiName of tg.objectTypes ?? []) {
        if (!map.has(apiName)) map.set(apiName, tg.apiName);
      }
    }
    return map;
  };

  const buildSchemaGraphData = () => {
    const allTypes = draft.objectTypes ?? [];
    const visibleTypes = hideProcessLogs ? allTypes.filter((t) => !isProcessLogType(t)) : allTypes;
    const visibleSet = new Set(visibleTypes.map((t) => t.apiName));
    const allLinks = draft.linkTypes ?? [];
    const visibleLinks = allLinks.filter((l) => visibleSet.has(l.from?.type) && visibleSet.has(l.to?.type));

    const linkCountByType = new Map();
    for (const l of visibleLinks) {
      linkCountByType.set(l.from.type, (linkCountByType.get(l.from.type) ?? 0) + 1);
      if (l.to.type !== l.from.type) {
        linkCountByType.set(l.to.type, (linkCountByType.get(l.to.type) ?? 0) + 1);
      }
    }
    const groupMap = buildTypeGroupMap();

    const nodes = visibleTypes.map((type) => {
      const propCount = Object.keys(type.properties ?? {}).length;
      const relCount = linkCountByType.get(type.apiName) ?? 0;
      const cat = groupMap.get(type.apiName) ?? type.groups?.[0] ?? type.apiName;
      const statusText =
        type.status === 'experimental' ? '实验' : type.status === 'deprecated' ? '已弃用' : '正式使用';
      return {
        id: type.apiName,
        label: type.displayName || type.apiName,
        sublabel: type.apiName,
        badge: `${propCount}P · ${relCount}L`,
        category: cat,
        status: type.status ?? 'active',
        tooltip: {
          title: type.displayName || type.apiName,
          subtitle: type.apiName,
          lines: [
            `属性 ${propCount} 个 · 关联关系 ${relCount} 条 · ${statusText}`,
            ...(type.description ? [type.description] : []),
          ],
        },
        data: type,
      };
    });

    const edges = visibleLinks.map((link, idx) => {
      const card = cardinalityLabel(link);
      const fromType = visibleTypes.find((t) => t.apiName === link.from.type);
      const toType = visibleTypes.find((t) => t.apiName === link.to.type);
      return {
        id: `link:${idx}:${link.apiName}`,
        source: link.from.type,
        target: link.to.type,
        label: link.from?.name || link.apiName,
        sublabel: link.apiName,
        badge: card,
        tooltip: {
          title: `${link.apiName} (${card})`,
          subtitle: `${fromType?.displayName || link.from.type} → ${toType?.displayName || link.to.type}`,
          lines: [
            `正向导航: ${link.from?.name ?? '—'} · 反向导航: ${link.to?.name ?? '—'}`,
            ...(link.description ? [link.description] : []),
          ],
        },
        data: { link, index: allLinks.indexOf(link) },
      };
    });

    return { nodes, edges };
  };

  const updateGraphStats = () => {
    const { nodes, edges } = buildSchemaGraphData();
    let neighborCount = 0;
    let selectionSummary = '未选中';
    if (group.value === 'objectTypes') {
      const cur = draft.objectTypes?.[selected.index];
      if (cur) {
        const adj = new Set();
        for (const e of edges) {
          if (e.source === cur.apiName) adj.add(e.target);
          if (e.target === cur.apiName) adj.add(e.source);
        }
        neighborCount = adj.size;
        selectionSummary = `${cur.displayName || cur.apiName}（${neighborCount} 个邻接类型）`;
      }
    } else if (group.value === 'linkTypes') {
      const cur = draft.linkTypes?.[selected.index];
      if (cur) {
        selectionSummary = `关系 ${cur.apiName}（${cur.from?.type ?? '?'} → ${cur.to?.type ?? '?'}）`;
      }
    }
    graphStats.replaceChildren(
      element('span', { class: 'graph-stat-pill' }, `对象类型 ${nodes.length}`),
      element('span', { class: 'graph-stat-pill' }, `链接关系 ${edges.length}`),
      element('span', { class: 'graph-stat-pill accent' }, `当前选中：${selectionSummary}`),
      element('span', { class: 'spacer' }),
      element('span', { class: 'graph-hint-text' }, '点击节点或连线编辑 · 滚轮缩放 · 拖拽移位 · Esc 取消聚焦'),
    );
  };

  const syncGraphSelection = () => {
    if (!graphController) return;
    if (group.value === 'objectTypes') {
      const cur = draft.objectTypes?.[selected.index];
      graphController.setSelection({ nodeId: cur?.apiName ?? null, edgeId: null });
    } else if (group.value === 'linkTypes') {
      const cur = draft.linkTypes?.[selected.index];
      const { edges } = buildSchemaGraphData();
      const matched = cur ? edges.find((e) => e.data.index === selected.index) : null;
      graphController.setSelection({ nodeId: null, edgeId: matched?.id ?? null });
    } else {
      graphController.setSelection({ nodeId: null, edgeId: null });
    }
  };

  const syncGraph = (opts = { preservePositions: true, fit: false }) => {
    updateNoiseFilterButton();
    if (!graphController) return;
    const { nodes, edges } = buildSchemaGraphData();
    graphController.setData(nodes, edges, opts);
    syncGraphSelection();
    applyGraphSearch(false);
    updateGraphStats();
  };

  const applyGraphSearch = (flyToFirst = false) => {
    const q = searchQuery.trim().toLowerCase();
    if (!q) {
      searchHint.textContent = '';
      graphController?.setSearchMatches(null);
      return;
    }
    const { nodes, edges } = buildSchemaGraphData();
    const matchedNodes = nodes.filter(
      (n) =>
        n.id.toLowerCase().includes(q) ||
        (n.label ?? '').toLowerCase().includes(q) ||
        (n.data?.description ?? '').toLowerCase().includes(q),
    );
    const matchedEdges = edges.filter(
      (e) =>
        (e.sublabel ?? '').toLowerCase().includes(q) ||
        (e.label ?? '').toLowerCase().includes(q) ||
        (e.data?.link?.to?.name ?? '').toLowerCase().includes(q),
    );
    const ids = new Set(matchedNodes.map((n) => n.id));
    for (const e of matchedEdges) {
      ids.add(e.source);
      ids.add(e.target);
    }
    graphController?.setSearchMatches(ids);
    if (matchedNodes.length || matchedEdges.length) {
      searchHint.textContent = `匹配 ${matchedNodes.length} 个类型 · ${matchedEdges.length} 条关系`;
    } else {
      searchHint.textContent = '无匹配项';
    }
    if (flyToFirst) {
      if (matchedNodes.length > 0) {
        const target = matchedNodes[0];
        const idx = draft.objectTypes.findIndex((t) => t.apiName === target.id);
        if (idx >= 0) {
          group.value = 'objectTypes';
          selected.group = 'objectTypes';
          show(idx);
          graphController?.focusNode(target.id, { select: true, zoom: 0.95 });
        }
      } else if (matchedEdges.length > 0) {
        const edge = matchedEdges[0];
        if (edge.data.index >= 0) {
          group.value = 'linkTypes';
          selected.group = 'linkTypes';
          show(edge.data.index);
          graphController?.focusEdge(edge.id, { select: true, zoom: 1.1 });
        }
      }
    }
  };

  graphSearchInput.addEventListener('input', () => {
    searchQuery = graphSearchInput.value;
    applyGraphSearch(false);
  });
  graphSearchInput.addEventListener('keydown', (event) => {
    if (event.key === 'Enter') {
      event.preventDefault();
      searchQuery = graphSearchInput.value;
      applyGraphSearch(true);
    } else if (event.key === 'Escape') {
      graphSearchInput.value = '';
      searchQuery = '';
      applyGraphSearch(false);
    }
  });

  const persist = async () => {
    const name = element('input', { value: '工作台定义修改' });
    const version = element('input', { value: draft.version, required: true });
    modal(
      '创建定义提案',
      element(
        'div',
        {},
        field('提案名称', name),
        field('本体版本', version),
        button(
          '保存提案',
          async () => {
            const branch = await service('create_branch', {
              ontology: state.ontology,
              name: name.value,
              baseRelease,
              body: { ...draft, version: version.value.trim() },
            });
            $('#editor').close();
            notice('定义提案已保存');
            await proposalDialog(branch);
          },
          'primary',
        ),
      ),
    );
  };

  const renderObjectNeighborChips = (value) => {
    const incident = (draft.linkTypes ?? [])
      .map((link, idx) => ({ link, idx }))
      .filter(({ link }) => link.from?.type === value.apiName || link.to?.type === value.apiName);
    if (!incident.length) return null;
    const chips = element('div', { class: 'neighbor-chips' });
    for (const { link } of incident) {
      const isOut = link.from?.type === value.apiName;
      const otherName = isOut ? link.to?.type : link.from?.type;
      const otherType = (draft.objectTypes ?? []).find((t) => t.apiName === otherName);
      const navName = isOut ? link.from?.name || link.apiName : link.to?.name || link.apiName;
      const arrow = isOut ? '→' : '←';
      chips.append(
        element(
          'button',
          {
            type: 'button',
            class: 'neighbor-chip',
            title: `${link.apiName} (${cardinalityLabel(link)})`,
            onclick: () => {
              const targetIdx = (draft.objectTypes ?? []).findIndex((t) => t.apiName === otherName);
              if (targetIdx < 0) return;
              if (hideProcessLogs && isProcessLogType(draft.objectTypes[targetIdx])) {
                hideProcessLogs = false;
                updateNoiseFilterButton();
                syncGraph({ preservePositions: false, fit: false });
              }
              group.value = 'objectTypes';
              selected.group = 'objectTypes';
              show(targetIdx);
              graphController?.focusNode(otherName, { select: true, zoom: 0.95 });
            },
          },
          element('span', { class: 'neighbor-chip-rel' }, `${arrow} ${navName}`),
          element('span', { class: 'neighbor-chip-target' }, otherType?.displayName || otherName),
        ),
      );
    }
    return element(
      'div',
      { class: 'neighbor-summary' },
      element('div', { class: 'neighbor-summary-label' }, `关联类型 (${incident.length})`),
      chips,
    );
  };

  const show = (index) => {
    selected.group = group.value;
    selected.index = index;
    const value = draft[group.value]?.[index];
    if (group.value === 'objectTypes' && value?.apiName) {
      state.activeType = value.apiName;
      syncAiFdeContext();
    }
    editor.replaceChildren();
    if (!value) {
      editor.append(empty('选择或添加一个定义。'));
      syncGraphSelection();
      updateGraphStats();
      return;
    }
    const titleHeading = element('h2', {}, value.displayName && group.value === 'objectTypes' ? `${value.displayName}` : value.apiName);
    const titleSub =
      group.value === 'objectTypes' && value.displayName && value.displayName !== value.apiName
        ? element('span', { class: 'code subtle' }, value.apiName)
        : null;
    const headerRow = element(
      'div',
      { class: 'model-editor-header' },
      element('div', { class: 'model-editor-title-group' }, titleHeading, titleSub),
      group.value === 'linkTypes' && element('span', { class: 'badge' }, cardinalityLabel(value)),
    );
    editor.append(headerRow);

    if (group.value === 'objectTypes') {
      const neighborBlock = renderObjectNeighborChips(value);
      if (neighborBlock) editor.append(neighborBlock);
    }

    const apiName = element('input', { value: value.apiName }),
      description = element('input', { value: value.description ?? '' });
    apiName.oninput = () => {
      const oldName = value.apiName;
      value.apiName = apiName.value;
      if (group.value === 'objectTypes' && oldName && oldName !== apiName.value) {
        for (const l of draft.linkTypes ?? []) {
          if (l.from?.type === oldName) l.from.type = apiName.value;
          if (l.to?.type === oldName) l.to.type = apiName.value;
        }
      }
      if (!value.displayName || group.value !== 'objectTypes') titleHeading.textContent = apiName.value;
      if (titleSub) titleSub.textContent = apiName.value;
      redrawList();
      syncGraph({ preservePositions: true, fit: false });
    };
    description.oninput = () => {
      value.description = description.value;
    };
    editor.append(field('API 名称', apiName), field('说明', description));
    if (group.value !== 'typeGroups')
      editor.append(
        field(
          '生命周期',
          select(
            [
              ['experimental', '实验'],
              ['active', '正式使用'],
              ['deprecated', '已弃用'],
            ],
            value.status ?? 'active',
            (status) => {
              value.status = status;
              syncGraph({ preservePositions: true, fit: false });
            },
          ),
        ),
      );
    if (group.value === 'objectTypes') {
      const display = element('input', { value: value.displayName ?? value.apiName });
      display.oninput = () => {
        value.displayName = display.value;
        titleHeading.textContent = display.value || value.apiName;
        redrawList();
        syncGraph({ preservePositions: true, fit: false });
      };
      editor.append(field('显示名称', display));
      const keys = select(Object.keys(value.properties), value.primaryKey, (key) => (value.primaryKey = key)),
        titles = select(
          Object.keys(value.properties),
          value.titleProperty,
          (key) => (value.titleProperty = key),
        );
      editor.append(
        element('div', { class: 'form-grid' }, field('主键属性', keys), field('标题属性', titles)),
      );
    }
    if (value.properties) {
      const properties = element('div', { class: 'section' });
      const redraw = () => {
        properties.replaceChildren(
          table(
            ['属性', '类型或引用', '必填', ''],
            Object.entries(value.properties).map(([name, property]) => [
              name,
              property.sharedProperty ||
                property.valueType?.name ||
                property.struct?.type ||
                property.schema?.type ||
                '—',
              property.required ? '是' : '否',
              button('编辑', () => editProperty(value, name, property, redraw)),
            ]),
          ),
          button('添加属性', () =>
            editProperty(value, '', { description: '', schema: { type: 'string' }, required: false }, redraw),
          ),
        );
        syncGraph({ preservePositions: true, fit: false });
      };
      redraw();
      editor.append(properties);
    }
    if (group.value === 'interfaceTypes') {
      const parents = element('input', {
        value: (value.extends ?? []).join(', '),
        placeholder: '父接口名称，逗号分隔',
      });
      parents.onchange = () =>
        (value.extends = parents.value
          .split(',')
          .map((s) => s.trim())
          .filter(Boolean));
      editor.append(field('继承接口', parents));
    }
    if (group.value === 'valueTypes') {
      const version = element('input', { value: value.version ?? '1' });
      version.onchange = () => (value.version = version.value);
      editor.append(field('版本', version));
    }
    if (group.value === 'linkTypes') {
      for (const side of ['from', 'to']) {
        value[side] ??= {
          type: draft.objectTypes[0]?.apiName ?? '',
          name: side === 'from' ? 'related' : 'relatedFrom',
          cardinality: 'many',
        };
        const name = element('input', { value: value[side].name });
        name.oninput = () => {
          value[side].name = name.value;
          syncGraph({ preservePositions: true, fit: false });
        };
        editor.append(
          element('h3', {}, side === 'from' ? '关系起点' : '关系终点'),
          field(
            '对象类型',
            select(
              draft.objectTypes.map((type) => type.apiName),
              value[side].type,
              (type) => {
                value[side].type = type;
                syncGraph({ preservePositions: true, fit: false });
              },
            ),
          ),
          field('导航名称', name),
          field(
            '基数',
            select(
              [
                ['one', '单个对象'],
                ['many', '多个对象'],
              ],
              value[side].cardinality,
              (cardinality) => {
                value[side].cardinality = cardinality;
                syncGraph({ preservePositions: true, fit: false });
              },
            ),
          ),
        );
      }
    }
    if (['sharedProperties', 'valueTypes'].includes(group.value)) {
      value.schema ??= { type: 'string' };
      editor.append(
        field(
          '基础类型',
          select(['string', 'number', 'integer', 'boolean'], value.schema.type ?? 'string', (type) => (value.schema.type = type)),
        ),
      );
      for (const [key, label] of [
        ['pattern', '文本格式（正则）'],
        ['minimum', '最小值'],
        ['maximum', '最大值'],
        ['minLength', '最短文本长度'],
        ['maxLength', '最长文本长度'],
      ]) {
        const input = element('input', {
          value: value.schema[key] ?? '',
          type: key === 'pattern' ? 'text' : 'number',
        });
        input.oninput = () => {
          if (input.value === '') delete value.schema[key];
          else value.schema[key] = key === 'pattern' ? input.value : Number(input.value);
        };
        editor.append(field(label, input));
      }
    }
    if (group.value === 'structTypes') {
      const fields = element('div'),
        draw = () => {
          fields.replaceChildren(
            table(
              ['字段', '类型', '必填'],
              Object.entries(value.fields ?? {}).map(([name, schema]) => [
                name,
                select(['string', 'number', 'integer', 'boolean'], schema.type, (type) => (schema.type = type)),
                button((value.required ?? []).includes(name) ? '必填' : '可选', () => {
                  value.required ??= [];
                  value.required = value.required.includes(name)
                    ? value.required.filter((item) => item !== name)
                    : [...value.required, name];
                  draw();
                }),
              ]),
            ),
          );
        };
      draw();
      const name = element('input', { placeholder: '新字段名称' });
      editor.append(
        fields,
        field(
          '主字段',
          select(
            [['', '展示全部字段'], ...Object.keys(value.fields ?? {})],
            value.mainField ?? '',
            (selectedField) => {
              if (selectedField) value.mainField = selectedField;
              else delete value.mainField;
            },
          ),
        ),
        field('添加字段', name),
        button('添加字段', () => {
          value.fields ??= {};
          value.fields[name.value] = { type: 'string' };
          name.value = '';
          draw();
        }),
      );
    }
    if (group.value === 'actionTypes') {
      const mode = select(
          [
            ['function', '函数实现'],
            ['rules', '声明式编辑'],
          ],
          value.function ? 'function' : 'rules',
        ),
        container = element('div');
      const draw = () => {
        if (mode.value === 'function') {
          const choices = state.model.functionTypes.filter((fn) => fn.edits),
            picker = select(
              choices.map((fn) => fn.apiName),
              value.function ?? choices[0]?.apiName,
            );
          container.replaceChildren(
            field('编辑函数', picker),
            button('使用函数契约', () => {
              const fn = choices.find((fn) => fn.apiName === picker.value);
              if (!fn) throw new Error('没有已发布的编辑函数');
              value.function = fn.apiName;
              value.parameters = structuredClone(fn.parameters);
              value.objectParameters = {};
              value.submissionCriteria ??= [];
              delete value.rules;
              delete value.result;
              notice('已使用该函数的输入契约');
            }),
          );
        } else {
          const type = select(
            draft.objectTypes.map((type) => type.apiName),
            draft.objectTypes[0]?.apiName,
          );
          container.replaceChildren(
            field('新建对象类型', type),
            button('生成创建对象规则', () => {
              const object = draft.objectTypes.find((item) => item.apiName === type.value),
                fields = Object.entries(
                  state.model.objectTypes.find((item) => item.apiName === type.value)?.properties ??
                    object.properties,
                ).filter(([, property]) => !property.derived);
              value.parameters = {
                type: 'object',
                properties: Object.fromEntries(fields.map(([name, property]) => [name, property.schema])),
                required: fields.filter(([, property]) => property.required).map(([name]) => name),
                additionalProperties: false,
              };
              value.objectParameters = {};
              value.submissionCriteria = [];
              value.rules = [
                {
                  op: 'createObject',
                  object: { type: type.value, id: { parameter: object.primaryKey } },
                  properties: Object.fromEntries(fields.map(([name]) => [name, { parameter: name }])),
                },
              ];
              value.result = { type: type.value, id: { parameter: object.primaryKey } };
              delete value.function;
              notice('创建规则已写入草稿');
            }),
          );
        }
      };
      mode.onchange = draw;
      draw();
      editor.append(field('操作实现', mode), container);
    }
    const advanced = jsonInput(value);
    editor.append(
      element(
        'details',
        { class: 'section' },
        element('summary', {}, '完整定义与高级约束'),
        advanced,
        button('应用定义内容', () => {
          const updated = JSON.parse(advanced.value);
          draft[group.value][index] = updated;
          show(index);
          redrawList();
          syncGraph({ preservePositions: true, fit: false });
          notice('已应用到当前草稿');
        }),
      ),
    );
    syncGraphSelection();
    updateGraphStats();
  };

  const redrawList = () =>
    list.replaceChildren(
      ...(draft[group.value] ?? []).map((value, index) =>
        button(
          value.displayName || value.apiName,
          () => show(index),
          index === selected.index && group.value === selected.group ? 'active' : '',
        ),
      ),
    );

  const destroyGraph = () => {
    graphController?.destroy();
    graphController = null;
  };

  const mountBody = async () => {
    destroyGraph();
    updateViewSwitcher();
    if (isGraphModeActive()) {
      updateLayoutButtons();
      updateNoiseFilterButton();
      const graphSurface = element(
        'section',
        { class: 'surface model-graph-surface' },
        element(
          'div',
          { class: 'graph-toolbar' },
          element('div', { class: 'graph-search-wrap' }, graphSearchInput, searchHint),
          element('div', { class: 'graph-toolbar-pills', role: 'group', 'aria-label': '图谱布局' }, ...layoutButtons),
          noiseFilterBtn,
        ),
        graphCanvasHost,
        graphStats,
      );
      bodyHost.replaceChildren(element('div', { class: 'model-graph-layout' }, graphSurface, editor));
      const { createGraphCanvas } = await loadModule(() => import('./graph-canvas.js'));
      if (!graphCanvasHost.isConnected) return;
      const { nodes, edges } = buildSchemaGraphData();
      graphController = createGraphCanvas(graphCanvasHost, {
        layout: graphLayout,
        nodes,
        edges,
        ariaLabel: '本体建模 Schema 关系网状图谱',
        emptyText: '当前本体尚未定义对象类型，点击「添加定义」开始建模。',
        onSelectNode: (node) => {
          if (!node) {
            updateGraphStats();
            return;
          }
          const idx = (draft.objectTypes ?? []).findIndex((t) => t.apiName === node.id);
          if (idx >= 0) {
            group.value = 'objectTypes';
            selected.group = 'objectTypes';
            redrawList();
            show(idx);
          }
        },
        onSelectEdge: (edge) => {
          if (!edge) {
            updateGraphStats();
            return;
          }
          const idx = edge.data?.index ?? -1;
          if (idx >= 0) {
            group.value = 'linkTypes';
            selected.group = 'linkTypes';
            redrawList();
            show(idx);
          }
        },
        onDoubleClickNode: (node) => {
          if (node) graphController?.focusNode(node.id, { select: true, zoom: 1.25 });
        },
      });
      cleanup = destroyGraph;
      syncGraphSelection();
      updateGraphStats();
    } else {
      bodyHost.replaceChildren(element('div', { class: 'split model-layout' }, list, editor));
      cleanup = () => {};
    }
  };

  const setViewMode = (mode) => {
    viewMode = mode;
    state.modelView = mode;
    if (mode === 'graph' && !graphCapableGroups.has(group.value)) {
      group.value = 'objectTypes';
      selected.group = 'objectTypes';
      redrawList();
      show(0);
    }
    void mountBody().catch((error) => notice(error.message, true));
  };

  group.onchange = () => {
    redrawList();
    show(0);
    const shouldBeGraph = isGraphModeActive();
    if (shouldBeGraph && !graphController) {
      void mountBody().catch((error) => notice(error.message, true));
    } else if (!shouldBeGraph && graphController) {
      void mountBody().catch((error) => notice(error.message, true));
    } else {
      updateViewSwitcher();
      syncGraphSelection();
      updateGraphStats();
    }
  };

  $('#main').replaceChildren(
    heading(
      '本体建模',
      '编辑类型与可复用约束，通过提案检查依赖和发布影响。',
      button('提案列表', async () => {
        const branches = await service('list_branches', { ontology: state.ontology });
        modal(
          '定义提案',
          branches.length
            ? table(
                ['名称', '状态', '修订'],
                branches.map((row) => [row.name, row.state, row.revision]),
                (index) => proposalDialog(branches[index]),
              )
            : empty('还没有定义提案。'),
        );
      }),
      button('保存为提案', persist, 'primary'),
    ),
    element(
      'div',
      { class: 'toolbar' },
      group,
      viewSwitcher,
      button('添加定义', () => {
        const groupName = group.value;
        const minimal =
          groupName === 'objectTypes'
            ? {
                apiName: 'NewObject',
                displayName: '新对象',
                description: '新业务对象',
                primaryKey: 'id',
                titleProperty: 'name',
                properties: {
                  id: { description: '对象标识', schema: { type: 'string' }, required: true },
                  name: { description: '名称', schema: { type: 'string' }, required: true },
                },
                interfaces: {},
              }
            : groupName === 'linkTypes'
              ? {
                  apiName: 'NewLink',
                  description: '新建对象关联关系',
                  from: {
                    type: draft.objectTypes[0]?.apiName ?? '',
                    name: 'related',
                    cardinality: 'many',
                  },
                  to: {
                    type: draft.objectTypes[0]?.apiName ?? '',
                    name: 'relatedFrom',
                    cardinality: 'many',
                  },
                }
              : groupName === 'valueTypes'
                ? { apiName: 'NewValue', version: '1', description: '可复用业务值', schema: { type: 'string' } }
                : groupName === 'sharedProperties'
                  ? {
                      apiName: 'NewProperty',
                      description: '共享属性',
                      schema: { type: 'string' },
                      required: false,
                    }
                  : groupName === 'structTypes'
                    ? {
                        apiName: 'NewStruct',
                        description: '复合属性',
                        fields: { value: { type: 'string' } },
                        mainField: 'value',
                      }
                    : groupName === 'typeGroups'
                      ? {
                          apiName: 'NewGroup',
                          displayName: '新分组',
                          description: '对象类型分组',
                          objectTypes: [],
                        }
                      : groupName === 'interfaceTypes'
                        ? {
                            apiName: 'NewInterface',
                            description: '共享业务能力',
                            properties: {},
                            optionalProperties: [],
                            links: {},
                            actions: {},
                          }
                        : { apiName: 'NewDefinition', description: '请在完整定义中设置端点或规则' };
        draft[groupName] ??= [];
        draft[groupName].push(minimal);
        const newIdx = draft[groupName].length - 1;
        redrawList();
        show(newIdx);
        syncGraph({ preservePositions: true, fit: true });
        if (groupName === 'objectTypes') {
          graphController?.focusNode(minimal.apiName, { select: true });
        }
      }),
      button('导出资源包', async () => {
        const value = draft[group.value]?.[selected.index];
        if (!value) throw new Error('请选择已发布的资源');
        const kinds = {
          objectTypes: 'object',
          interfaceTypes: 'interface',
          sharedProperties: 'sharedProperty',
          valueTypes: 'valueType',
          structTypes: 'struct',
          typeGroups: 'group',
          linkTypes: 'link',
          actionTypes: 'action',
        };
        const bundle = await service('export_package', {
          ontology: state.ontology,
          resources: [
            {
              kind: kinds[group.value],
              name: value.apiName,
              ...(group.value === 'valueTypes' ? { version: value.version } : {}),
            },
          ],
        });
        download(value.apiName + '.ontology.json', bundle);
      }),
      button('迁移到其他本体', () => migrationDialog()),
      button('导入资源包', () => {
        const file = element('input', { type: 'file', accept: '.json' }),
          namespace = element('input', { placeholder: '导入前缀，如 Shared' }),
          mode = select(
            [
              ['shared', '固定版本共享引用'],
              ['copy', '复制并独立维护'],
            ],
            'shared',
          );
        modal(
          '导入资源包',
          element(
            'div',
            {},
            field('资源包', file),
            field('命名空间', namespace),
            field('导入方式', mode),
            button(
              '创建导入提案',
              async () => {
                if (!file.files[0]) throw new Error('请选择资源包');
                const result = await service('import_package', {
                  targetOntology: state.ontology,
                  namespace: namespace.value,
                  package: JSON.parse(await file.files[0].text()),
                  branchName: '导入 ' + file.files[0].name,
                  mode: mode.value,
                });
                $('#editor').close();
                await proposalDialog(result);
              },
              'primary',
            ),
          ),
        );
      }),
    ),
    bodyHost,
  );
  redrawList();
  show(selected.index);
  await mountBody();
  if (pendingModelType && pendingIdx >= 0) {
    graphController?.focusNode(pendingModelType, { select: true, zoom: 0.95 });
  }
}
function editProperty(owner, name, property, done) {
  const key = element('input', { value: name }),
    description = element('input', { value: property.description ?? '' });
  const type = select(
    ['string', 'number', 'integer', 'boolean', 'object', 'array', 'shared', 'value', 'struct', 'derived'],
    property.sharedProperty
      ? 'shared'
      : property.valueType
        ? 'value'
        : property.struct
          ? 'struct'
          : property.derived
            ? 'derived'
            : (property.schema?.type ?? 'string'),
  );
  const originalType = type.value;
  const required = element('input', { type: 'checkbox' });
  required.checked = property.required;
  const reference = element('input', {
    placeholder: '资源名称',
    value: property.sharedProperty ?? property.valueType?.name ?? property.struct?.type ?? '',
  });
  const version = element('input', { placeholder: '值类型版本', value: property.valueType?.version ?? '1' });
  const advanced = jsonInput(property.derived ?? property.schema ?? { type: 'string' });
  modal(
    name ? '编辑属性' : '添加属性',
    element(
      'div',
      {},
      field('属性名称', key),
      field('说明', description),
      field('类型', type),
      element('label', { class: 'check' }, required, '必填属性'),
      field('共享属性、值类型或 Struct 名称', reference),
      field('值类型版本', version),
      element('details', {}, element('summary', {}, '值结构或派生表达式'), advanced),
      button(
        '应用到草稿',
        () => {
          const updated = { ...property, description: description.value, required: required.checked };
          if (type.value !== originalType) {
            for (const field of ['sharedProperty', 'valueType', 'struct', 'derived', 'schema']) delete updated[field];
          }
          if (type.value === 'shared') updated.sharedProperty = reference.value;
          else if (type.value === 'value')
            updated.valueType = { name: reference.value, version: version.value };
          else if (type.value === 'struct') updated.struct = { ...updated.struct, type: reference.value };
          else if (type.value === 'derived') {
            updated.derived = JSON.parse(advanced.value);
            updated.schema ??= { type: 'number' };
            updated.required = false;
          } else if (type.value === originalType || ['array', 'object'].includes(type.value)) {
            updated.schema = JSON.parse(advanced.value);
            if (type.value !== originalType) updated.schema.type = type.value;
          } else updated.schema = { type: type.value };
          if (name && name !== key.value) delete owner.properties[name];
          owner.properties[key.value] = updated;
          $('#editor').close();
          done();
        },
        'primary',
      ),
    ),
  );
}
async function proposalDialog(branch) {
  const current = await service('get_branch', { id: branch.id });
  const comparison=await service('proposal_diff',{id:branch.id});
  const node = element(
    'div',
    {},
    element('p', {}, current.name),
    table(
      ['状态', '修订', '基线'],
      [[current.state, current.revision, String(current.base_release).slice(0, 16)]],
    ),
  );
  const evidence = current.proposalEvidence;
  if (evidence) {
    const source = { recorded:'提案创建时记录', reviewer:'按审阅者当前权限复算', restricted:'来源数据受限', unavailable:'当前无法复算该时间窗', earlier_revision:'依据属于较早的提案版本' };
    node.append(element('p', {}, `${evidence.process} · ${source[evidence.scope]} · ${evidence.from} 至 ${evidence.to}`));
    if (evidence.scope==='earlier_revision' && current.state!=='merged') node.append(button('按此时间窗重新分析流程', async () => {
      await service('refresh_machinery_proposal_evidence',{id:current.id,revision:current.revision,
        analysis:{ type:evidence.process,from:evidence.from,to:evidence.to }});
      await proposalDialog({id:current.id});
    }));
    if (evidence.summary) {
      const facts = evidence.summary;
      node.append(table(['观察实例','基线偏离实例','候选模型偏离实例'],[[facts.cases,facts.deviationCases,facts.candidateDeviationCases]]));
      if (facts.bottlenecks.length) node.append(table(['瓶颈状态','已完成停留 P95（毫秒）'],
        facts.bottlenecks.map(row=>[row.state,row.completedP95Ms ?? '无样本'])));
      if (facts.affectedEdges.length) node.append(table(['原状态','目标状态','观察到的实例'],
        facts.affectedEdges.map(row=>[row.from ?? '起点',row.to ?? '终点',row.observedCases])));
    }
  }
  node.append(table(['资源类型','名称','变更'],comparison.changes.map(change=>[change.kind,change.name,change.before===null?'新增':change.after===null?'移除':Object.keys(change.after).filter(key=>JSON.stringify(change.before?.[key])!==JSON.stringify(change.after[key])).join('、')])));
  const invoke = (name) => async () => {
    const result = await service(name, {
      id: current.id,
      revision: current.revision,
      ...(['review_branch', 'merge_branch'].includes(name) ? { release: current.candidate } : {}),
    });
    notice('提案已更新');
    await proposalDialog({ id: result.id });
  };
  node.append(
    element(
      'div',
      { class: 'actions' },
      button('准备候选', invoke('prepare_branch')),
      button('追赶数据', invoke('catch_up_branch')),
      button('合并主线定义', invoke('rebase_branch')),
      button('审核候选', invoke('review_branch')),
      button(
        '激活已审核发布',
        async () => {
          await invoke('merge_branch')();
          state.model = await request(ontologyDescribePath());
          state.raw = null;
          state.membership = await service('workbench_access');
          displayPublication(state.membership);
          if (state.page === 'model') await renderModel();
        },
        'primary',
      ),
    ),
  );
  node.append(
    element(
      'details',
      { class: 'section' },
      element('summary', {}, '提案定义'),
      element('pre', { class: 'code' }, JSON.stringify(current.body, null, 2)),
    ),
  );
  if ($('#editor').open) {
    $('#editor-title').textContent = '定义提案';
    $('#editor-content').replaceChildren(node);
  } else modal('定义提案', node);
}

function semanticDialog(type) {
  const embeddings = state.model.functionTypes.filter(
    (fn) => fn.version && !fn.edits && fn.returns?.type === 'array' && fn.returns.items?.type === 'number',
  );
  if (!embeddings.length) {
    modal('语义检索配置', empty('先注册并发布接收 text、返回数值向量的版本化嵌入函数，然后在这里创建索引。'));
    return;
  }
  const name = element('input', { value: type + 'Meaning' }),
    property = select(
      Object.keys(state.model.objectTypes.find((item) => item.apiName === type).properties),
      'name',
    );
  const fn = select(
      embeddings.map((item) => [item.apiName, item.apiName + ' · ' + item.version]),
      embeddings[0].apiName,
    ),
    dimensions = element('input', { type: 'number', min: '1', max: '4096', value: '384' });
  modal(
    '配置语义索引',
    element(
      'div',
      {},
      field('索引名称', name),
      field('文本属性', property),
      field('嵌入函数', fn),
      field('向量维度', dimensions),
      element(
        'div',
        { class: 'actions' },
        button('创建索引', async () => {
          await service('semantic_configure', {
            name: name.value,
            type,
            property: property.value,
            embeddingFunction: fn.value,
            dimensions: Number(dimensions.value),
          });
          notice('索引已配置');
        }),
        button('索引当前结果', async () => {
          if (!state.rows.length) throw new Error('先查询需要索引的对象');
          const result = await service('semantic_index', {
            name: name.value,
            objects: state.rows.slice(0, 100).map((item) => item.ref),
          });
          notice('已处理 ' + result.indexed + ' 个对象');
        }),
        button('检查索引', async () => {
          const status = await service('semantic_status', {
            name: name.value,
            ...(state.scenario ? { scenarioId: state.scenario } : {}),
          });
          modal('索引状态', element('pre', { class: 'code' }, JSON.stringify(status, null, 2)));
        }),
      ),
    ),
  );
}
function identityDialog(object) {
  const sources = state.model.dataSources.filter((source) => source.objectType === object.ref.type);
  if (!sources.length) throw new Error('该类型没有发布的数据源');
  const source = select(
      sources.map((source) => source.apiName),
      sources[0].apiName,
    ),
    externalId = element('input', { placeholder: '来源系统的对象 ID' }),
    reason = element('input', { placeholder: '说明这些记录代表同一个业务实体的依据' });
  modal(
    '绑定来源身份',
    element(
      'div',
      {},
      field('来源', source),
      field('来源对象 ID', externalId),
      field('绑定依据', reason),
      element('p', { class: 'subtle' }, '目标为 ' + object.ref.type + '/' + object.ref.id),
      button(
        '检查并绑定',
        async () => {
          const existing = await service('lookup_entity', {
            source: source.value,
            externalId: externalId.value,
          });
          await service('bind_entity', {
            source: source.value,
            externalId: externalId.value,
            target: object.ref,
            expectedRevision: existing.revision,
            reason: reason.value,
          });
          $('#editor').close();
          notice('来源身份已绑定，后续接入将使用此业务对象');
        },
        'primary',
      ),
    ),
  );
}
function migrationDialog() {
  const target = element('input', { placeholder: '目标本体名称' }),
    types = jsonInput({}),
    links = jsonInput({}),
    mode = select(
      [
        ['definitions', '迁移定义'],
        ['data', '复制授权数据'],
      ],
      'definitions',
    );
  modal(
    '跨本体迁移',
    element(
      'div',
      {},
      field('迁移内容', mode),
      field('目标本体', target),
      field('对象类型映射', types),
      field('关系类型映射', links),
      button(
        '执行已配置的迁移',
        async () => {
          const typeMapping = JSON.parse(types.value),
            linkMapping = JSON.parse(links.value);
          if (mode.value === 'data') {
            const result = await service('migrate_data', {
              sourceOntology: state.ontology,
              targetOntology: target.value,
              requestId: crypto.randomUUID(),
              types: typeMapping,
              links: linkMapping,
            });
            modal('迁移记录', element('pre', { class: 'code' }, JSON.stringify(result, null, 2)));
          } else {
            const result = await service('migrate_definitions', {
              ontology: state.ontology,
              targetOntology: target.value,
              resources: Object.keys(typeMapping).map((name) => ({ kind: 'object', name })),
              mapping: { object: typeMapping, link: linkMapping },
              branchName: '迁移 ' + state.ontology + ' 定义',
            });
            modal('目标本体提案', element('pre', { class: 'code' }, JSON.stringify(result, null, 2)));
          }
        },
        'primary',
      ),
    ),
  );
}

async function openScenarioEvaluation(method, scenarios, initialSet) {
  const { scenarioEvaluation } = await loadModule(() => import('./scenario-evaluation.js'));
  return scenarioEvaluation({
    element, field, button, modal, table, jsonInput, jsonSchemaForm, stringify, select, service, model: state.model, trialPreset: solution.trialPreset,
  }, scenarios)[method](initialSet);
}

async function renderScenarios(reviewPage = 1) {
  const [list, reviews] = await Promise.all([
    request('/ontology/scenarios?ontology=' + encodeURIComponent(state.ontology)),
    service('pending_scenario_reviews', { page: reviewPage }),
  ]);
  const holder = surface();
  const inspect = async (id) => {
    const diff = await request(
      '/ontology/scenarios/' + id + '?ontology=' + encodeURIComponent(state.ontology),
    );
    const model = element(
      'div',
      {},
      element('p', {}, diff.name),
      element('span', { class: 'badge' }, '修订 ' + diff.revision),
    );
    if (diff.review?.reviewers.length) {
      model.append(element('p', {}, '审阅人'),
        element('ul', { class: 'review-identities' }, diff.review.reviewers.map((reviewer) => element('li', {}, reviewer))));
    }
    model.append(
      table(
        ['对象', '原值', '方案值', '冲突'],
        diff.objects.map((change) => [
          change.ref.type + '/' + change.ref.id,
          stringify(change.before),
          stringify(change.after),
          change.conflict ? '需要处理' : '无',
        ]),
      ),
    );
    if (diff.links.length)
      model.append(
        table(
          ['关系', '起点', '终点', '变更', '冲突'],
          diff.links.map((link) => [
            link.type,
            link.from.id,
            link.to.id,
            link.removed ? '移除' : '添加',
            link.conflict ? '需要处理' : '无',
          ]),
        ),
      );
    model.append(
      element(
        'div',
        { class: 'actions' },
        button('在方案中探索', () => {
          state.scenario = id;
          $('#editor').close();
          navigate('objects');
        }),
        diff.review?.canInvite && button('邀请审阅', () => {
          const readers = element('textarea', { rows: '4', placeholder: '每行一个审阅身份' });
          readers.value = diff.review.reviewers.join('\n');
          $('#editor-content').replaceChildren(
            field('审阅人', readers, '审阅者可从顶栏「我的身份」复制身份。修改名单后需要审阅新的修订。'),
            button('保存审阅人', async () => {
              const reviewers = [...new Set(readers.value.split(/[\s,，]+/).filter(Boolean))];
              if (reviewers.includes(state.identity?.owner)) throw new Error('请邀请其他账户审阅。');
              if (!reviewers.length) throw new Error('请输入审阅人的身份。');
              await service('invite_scenario_reviewers', { id, revision: diff.revision, reviewers });
              await renderScenarios(reviewPage);
              await inspect(id);
              notice('已更新审阅人。');
            }, 'primary'),
            button('返回方案差异', () => inspect(id)),
          );
        }),
        button('同步正式数据', async () => {
          const result = await service('rebase_scenario', { id, revision: diff.revision });
          await renderScenarios(reviewPage);
          await inspect(id);
          notice(result.revision === diff.revision ? '方案已与正式数据同步。' : '已同步正式数据，请审阅新修订。');
        }),
        button('刷新差异', () => inspect(id)),
        button('共享元数据', () => {
          const readers = element('input', { placeholder: '读者身份，逗号分隔' });
          $('#editor-content').replaceChildren(
            field('允许查看方案元数据的读者', readers),
            button(
              '保存共享',
              async () => {
                await service('share_scenario', {
                  id,
                  revision: diff.revision,
                  readers: readers.value
                    .split(',')
                    .map((s) => s.trim())
                    .filter(Boolean),
                });
                $('#editor').close();
                await renderScenarios();
              },
              'primary',
            ),
          );
        }),
        button(
          '通过合并操作提交',
          () => {
            state.scenario = null;
            const actions = state.model.actionTypes.filter(
              (action) =>
                solution.isMergeAction?.(action) ||
                action.rules?.some((rule) => rule.op === 'applyScenario'),
            );
            if (!actions.length) throw new Error('请先在本体中发布限定类型范围的方案合并操作');
            const picker = select(
                actions.map((action) => action.apiName),
                actions[0].apiName,
              ),
              form = element('div');
            const draw = () => {
              const action = actions.find((action) => action.apiName === picker.value);
              const input = jsonSchemaForm(action.parameters, { scenarioId: id, revision: diff.revision });
              form.replaceChildren(
                input.node,
                button(
                  '提交已检查的方案',
                  async () => {
                    await applyAction(action.apiName, input.read(), null);
                    $('#editor').close();
                    notice('方案已合并');
                    await renderScenarios();
                  },
                  'primary',
                ),
              );
            };
            picker.onchange = draw;
            draw();
            $('#editor-content').replaceChildren(
              element('p', {}, '选择已发布的合并操作，并核对其业务参数。'),
              picker,
              form,
            );
          },
          'primary',
        ),
        button(
          '放弃方案',
          async () => {
            await request('/ontology/scenarios/' + id + '/discard', {
              revision: diff.revision,
              ontology: state.ontology,
            });
            if (state.scenario === id) state.scenario = null;
            $('#editor').close();
            await renderScenarios();
          },
          'danger',
        ),
      ),
    );
    modal('方案差异', model);
  };
  holder.append(
    list.items.length
      ? table(
          ['名称', '修订', '状态', '到期'],
          list.items.map((row) => [
            row.name,
            row.revision,
            row.state,
            new Date(row.expires_at).toLocaleString(),
          ]),
          (index) => inspect(list.items[index].id),
        )
      : empty('创建一个方案，再在方案中应用对象操作。'),
  );
  $('#main').replaceChildren(
    heading(
      '方案比较',
      '查看拟议变更，处理冲突，再通过业务操作确认合并。',
      button('接续方案',async()=>{
        const {items}=await service('scenario_continuation_sources');
        modal('接续到当前发布',items.length?table(['草稿','版本','状态',''],items.map(item=>[
          item.name,String(item.release ?? '').slice(0,8),item.continuation.status==='blocked'?'操作记录不完整，需要重新提案':'可尝试接续，提交时检查契约与冲突',
          item.continuation.status==='blocked'?button('查看差异并重新提案',async()=>{
            const diff=await service('inspect_scenario_continuation',{id:item.id,revision:item.revision});
            modal('旧方案恢复',element('div',{},
              element('p',{},'以下差异按当前权限显示。新方案从正式数据开始，请通过业务操作重新提出这些变更并送审。'),
              table(['对象','原值','拟议值'],diff.objects.map(change=>[
                change.ref.type+' / '+change.ref.id,stringify(change.before),stringify(change.after),
              ])),
              table(['关系','起点','终点','操作'],diff.links.map(change=>[
                change.type,change.from.id,change.to.id,change.removed?'移除':'添加',
              ])),
              button('新建方案重新提案',async()=>{
                const saved=await request('/ontology/scenarios',{ontology:state.ontology,requestId:crypto.randomUUID(),
                  name:String(diff.name ?? '').slice(0,180)+'（重新提案）',kind:'persisted',
                  description:`依据旧方案 ${diff.id} 修订 ${diff.revision} 重新提案，未复制旧审批或编辑。`});
                state.scenario=saved.id;
                $('#editor').close();
                await renderScenarios();
                notice('新方案已创建，请通过业务操作重新提出变更并送审');
              }),
            ));
          }):button('复制为持久方案',async()=>{
            const saved=await service('continue_scenario',{id:item.id,revision:item.revision,requestId:crypto.randomUUID()});
            state.scenario=saved.id;
            $('#editor').close();
            await renderScenarios();
          }),
        ])):empty('没有可接续或恢复的草稿。'));
      }),
      list.items.length >= 2 && button('并排比较', () => openScenarioEvaluation('compare', list.items)),
      button('离线试跑', () => openScenarioEvaluation('trial', list.items)),
      button('回到正式数据', () => {
        state.scenario = null;
        notice('已切换到正式数据');
      }),
      button(
        '创建方案',
        () => {
          const name = element('input', { placeholder: '方案名称' }),
            kind = select(
              [
                ['persisted', '保存的方案'],
                ['temporary', '当前会话临时方案'],
              ],
              'persisted',
            );
          modal(
            '创建方案',
            element(
              'div',
              {},
              field('名称', name),
              field('保存方式', kind),
              button(
                '创建',
                async () => {
                  if (kind.value === 'temporary' && !state.session) {
                    const session = await service('open_scenario_session', {});
                    state.session = session.id ?? session.sessionId;
                  }
                  const created = await request('/ontology/scenarios', {
                    ontology: state.ontology,
                    requestId: crypto.randomUUID(),
                    name: name.value,
                    kind: kind.value,
                    ...(kind.value === 'temporary' ? { sessionId: state.session } : {}),
                  });
                  state.scenario = created.id;
                  $('#editor').close();
                  notice('方案已创建，后续操作将写入此方案');
                  await renderScenarios();
                },
                'primary',
              ),
            ),
          );
        },
        'primary',
      ),
    ),
    holder,
    scenarioReviews(reviews, reviewPage, renderScenarios),
    element(
      'div',
      { class: 'toolbar' },
      state.session &&
        button('结束临时会话', async () => {
          await service('close_scenario_session', { sessionId: state.session });
          state.session = null;
          state.scenario = null;
          await renderScenarios();
        }),
      button('撤销最近的数据操作', async () => {
        const original = sessionStorage.getItem(solution.actionKey);
        if (!original) throw new Error('当前会话没有可撤销的操作');
        const result = await service('undo_action', {
          originalRequestId: original,
          requestId: crypto.randomUUID(),
        });
        notice('数据变更已补偿。外部副作用请查看原操作投递状态。');
        modal('撤销结果', element('pre', { class: 'code' }, JSON.stringify(result, null, 2)));
      }),
    ),
  );
}
async function renderGraph() {
  if (!state.model?.objectTypes?.length) {
    $('#main').replaceChildren(heading('关系与模拟'), empty('当前本体没有可见的对象类型。'));
    return;
  }
  const type = select(
    state.model.objectTypes.map((item) => [item.apiName, item.displayName]),
    state.graphRoot?.type ?? state.model.objectTypes[0]?.apiName,
  );
  const datalistId = 'graph-root-options-' + ++fieldSequence;
  const datalist = element('datalist', { id: datalistId });
  const id = element('input', {
    class: 'graph-object-picker',
    list: datalistId,
    value: state.graphRoot?.id ?? '',
    placeholder: '搜索对象名称或输入对象 ID',
    'aria-label': '起始对象',
  });
  const depth = select(
    [
      ['1', '1 跳'],
      ['2', '2 跳'],
      ['3', '3 跳'],
    ],
    String(state.graphDepth ?? 2),
    (v) => {
      state.graphDepth = Number(v);
    },
  );
  const limitSelect = select(
    [
      ['60', '60 节点'],
      ['100', '100 节点'],
      ['150', '150 节点'],
    ],
    String(state.graphLimit ?? 100),
    (v) => {
      state.graphLimit = Number(v);
    },
  );

  let graphLayout = state.relationsGraphLayout ?? 'force';
  let graphController = null;
  let currentObjects = new Map(); // refKey -> object
  let currentRawEdges = [];
  let pickerCandidates = []; // [{ id, title, display }]
  let loadGeneration = 0;
  let inspectorGeneration = 0;

  const truncateBanner = element('div', { class: 'graph-truncate-banner', role: 'status', hidden: true });
  const canvasHost = element('div', { class: 'relations-graph-canvas-host' });
  const graphStats = element('div', { class: 'graph-stats-strip' });
  const inspector = surface(
    element(
      'div',
      { class: 'inspector-empty' },
      element('strong', {}, '关系对象检视'),
      element('span', {}, '单击图谱中的任意节点查看完整标题与属性，双击节点可切换中心继续展开。'),
    ),
  );

  const layoutButtons = [
    ['force', '力导向'],
    ['radial', '环形'],
    ['hierarchical', '分层'],
  ].map(([mode, label]) =>
    element(
      'button',
      {
        type: 'button',
        class: 'pill-toggle',
        'data-layout-mode': mode,
        onclick: () => {
          graphLayout = mode;
          state.relationsGraphLayout = mode;
          updateLayoutButtons();
          graphController?.setLayout(mode);
        },
      },
      label,
    ),
  );
  const updateLayoutButtons = () => {
    for (const btn of layoutButtons) {
      const active = btn.dataset.layoutMode === graphLayout;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-pressed', String(active));
    }
  };
  updateLayoutButtons();

  const destroyGraph = () => {
    graphController?.destroy();
    graphController = null;
  };

  const populateObjectPicker = async (objectType) => {
    try {
      const page = await query({ type: objectType, limit: 50 });
      pickerCandidates = page.items.map((obj) => {
        const title = titleOf(obj);
        return { id: obj.ref.id, title, display: `${title} (${obj.ref.id})`, object: obj };
      });
      datalist.replaceChildren(
        ...pickerCandidates.map((item) =>
          element('option', { value: item.id, label: item.title !== item.id ? item.display : item.id }),
        ),
      );
      return page.items;
    } catch {
      pickerCandidates = [];
      datalist.replaceChildren();
      return [];
    }
  };

  const resolveInputObjectId = (rawInput) => {
    const trimmed = String(rawInput ?? '').trim();
    if (!trimmed) return '';
    // Direct ID match
    const byId = pickerCandidates.find((c) => c.id === trimmed);
    if (byId) return byId.id;
    // Matched "Title (id)" format or exact title match
    const byDisplay = pickerCandidates.find((c) => c.display === trimmed || c.title === trimmed);
    if (byDisplay) return byDisplay.id;
    const parenMatch = trimmed.match(/\(([^()]+)\)$/);
    if (parenMatch) {
      const candidate = pickerCandidates.find((c) => c.id === parenMatch[1]);
      if (candidate) return candidate.id;
    }
    return trimmed;
  };

  const navigateGraphToRef = async (targetRef) => {
    if (!targetRef?.type || !targetRef?.id) return;
    const targetKey = JSON.stringify(targetRef);
    const onCanvas = currentObjects.get(targetKey);
    if (onCanvas && graphController) {
      graphController.focusNode(targetKey, { select: true });
      await showNodeInspector(onCanvas);
      return;
    }
    type.value = targetRef.type;
    id.value = targetRef.id;
    state.graphRoot = targetRef;
    await populateObjectPicker(targetRef.type);
    await load();
  };

  const showNodeInspector = async (object) => {
    const myGen = ++inspectorGeneration;
    if (!object) {
      inspector.replaceChildren(
        element(
          'div',
          { class: 'inspector-empty' },
          element('strong', {}, '关系对象检视'),
          element('span', {}, '单击图谱中的任意节点查看完整标题与属性，双击节点可切换中心继续展开。'),
        ),
      );
      return;
    }
    const [fmt, view] = await Promise.all([
      loadFormat(),
      service('object_view', { type: object.ref.type }).catch(() => null),
    ]);
    if (myGen !== inspectorGeneration || !inspector.isConnected) return;
    state.selected = object;
    if (object?.ref?.type) state.activeType = object.ref.type;
    syncAiFdeContext();

    const schema = state.model.objectTypes.find((t) => t.apiName === object.ref.type);
    const candidateKeys =
      view?.properties?.length > 0
        ? view.properties.filter((k) => schema?.properties?.[k])
        : Object.keys(schema?.properties ?? object.properties ?? {});
    const visibleKeys = candidateKeys.filter(
      (name) => !isPropertySuppressedForObject(name, schema?.properties?.[name], schema, object.properties),
    );

    const primaryKeys = [];
    const emptyOptionalKeys = [];
    for (const name of visibleKeys) {
      const raw = object.properties?.[name];
      const propDef = schema?.properties?.[name];
      if (!isInspectorValueEmpty(raw) || propDef?.required) {
        primaryKeys.push(name);
      } else {
        emptyOptionalKeys.push(name);
      }
    }

    const renderPropEntry = (name) => {
      const raw = object.properties?.[name];
      const propDef = schema?.properties?.[name];
      const isMoney =
        propDef?.struct?.type === 'MoneyAmount' ||
        state.model?.structTypes?.find((st) => st.apiName === propDef?.struct?.type)?.renderHints?.displayStyle === 'money';
      const wide =
        (typeof raw === 'object' && raw !== null && !isMoney) ||
        (typeof raw === 'string' && raw.length > 26) ||
        /summary|description|note|content|body|title|objective|problem|assessment|recommendations|formula/i.test(name);
      return element(
        'div',
        { class: `inspector-prop${wide ? ' wide' : ''}` },
        element(
          'dt',
          { title: `${name}${propDef?.description ? ' — ' + propDef.description : ''}` },
          resolvePropertyLabel(propDef, name),
        ),
        element(
          'dd',
          {},
          displayProperty(raw, propDef, name, fmt, object.properties, {
            detailedStruct: true,
            onNavigateRef: (targetRef) => {
              void navigateGraphToRef(targetRef).catch((err) => notice(err.message, true));
            },
          }),
        ),
      );
    };

    // Collect immediate graph neighbors + hidden backing *Ref targets so relations appear as clickable chips
    const neighborChips = [];
    const seenNeighborKeys = new Set();
    const selfKey = JSON.stringify(object.ref);
    for (const edge of currentRawEdges) {
      const fromKey = JSON.stringify(edge.from);
      const toKey = JSON.stringify(edge.to);
      if (fromKey !== selfKey && toKey !== selfKey) continue;
      const peerRef = fromKey === selfKey ? edge.to : edge.from;
      const peerKey = JSON.stringify(peerRef);
      if (seenNeighborKeys.has(peerKey)) continue;
      seenNeighborKeys.add(peerKey);
      const peerObj = currentObjects.get(peerKey);
      const navLabel = fromKey === selfKey
        ? resolveRelationNavLabel(object.ref.type, edge.name || edge.type)
        : (state.model?.objectTypes?.find((t) => t.apiName === peerRef.type)?.displayName || peerRef.type);
      neighborChips.push({
        roleLabel: navLabel,
        peerRef,
        title: peerObj ? titleOf(peerObj) : compactObjectIdForCard(peerRef.type, peerRef.id),
        onCanvas: Boolean(peerObj),
      });
    }
    if (schema?.properties) {
      for (const [propName, propDef] of Object.entries(schema.properties)) {
        const hints = propDef?.renderHints;
        if (!hints?.hidden || !hints?.targetType) continue;
        const rawRef = object.properties?.[propName];
        const ids = Array.isArray(rawRef) ? rawRef : typeof rawRef === 'string' && rawRef ? [rawRef] : [];
        for (const targetId of ids.slice(0, 6)) {
          const peerRef = { type: String(hints.targetType), id: String(targetId) };
          const peerKey = JSON.stringify(peerRef);
          if (seenNeighborKeys.has(peerKey)) continue;
          seenNeighborKeys.add(peerKey);
          const peerObj = currentObjects.get(peerKey);
          neighborChips.push({
            roleLabel: resolvePropertyLabel(propDef, propName),
            peerRef,
            title: peerObj ? titleOf(peerObj) : compactObjectIdForCard(peerRef.type, peerRef.id),
            onCanvas: Boolean(peerObj),
          });
        }
      }
    }

    const relationsSection = neighborChips.length
      ? element(
          'section',
          { class: 'graph-inspector-relations', 'aria-label': '关联对象导航' },
          element(
            'div',
            { class: 'graph-inspector-relations-head' },
            element('span', {}, `关联对象 (${neighborChips.length})`),
            element('span', { class: 'subtle' }, '点击聚焦或切换中心展开'),
          ),
          element(
            'div',
            { class: 'graph-inspector-relations-list' },
            neighborChips.map((item) =>
              element(
                'button',
                {
                  type: 'button',
                  class: `inspector-ref-chip${item.onCanvas ? ' on-canvas' : ''}`,
                  title: `${item.roleLabel} → ${item.peerRef.type} / ${item.peerRef.id}`,
                  onclick: () => {
                    void navigateGraphToRef(item.peerRef).catch((err) => notice(err.message, true));
                  },
                },
                element('span', { class: 'inspector-ref-badge' }, item.roleLabel),
                element('span', { class: 'inspector-ref-title' }, item.title),
              ),
            ),
          ),
        )
      : null;

    const applicableActions = getActionsForObject(object);
    const isRoot =
      state.graphRoot &&
      state.graphRoot.type === object.ref.type &&
      state.graphRoot.id === object.ref.id;

    inspector.replaceChildren(
      element(
        'div',
        { class: 'inspector-card' },
        element(
          'div',
          { class: 'inspector-header' },
          element('h2', {}, titleOf(object)),
          element(
            'div',
            { class: 'inspector-meta-row' },
            element('span', { class: 'badge' }, schema?.displayName || object.ref.type),
            isRoot && element('span', { class: 'badge' }, '当前中心'),
            element('p', { class: 'inspector-rev' }, `修订 ${object.revision ?? '—'}`),
          ),
          element(
            'div',
            { class: 'inspector-meta-row' },
            element('span', { class: 'code subtle' }, `${object.ref.type} / ${object.ref.id}`),
            copyButton(object.ref.id, '复制 ID'),
          ),
          element(
            'div',
            { class: 'inspector-actions' },
            !isRoot &&
              button(
                '以此为中心展开',
                async () => {
                  type.value = object.ref.type;
                  id.value = object.ref.id;
                  state.graphRoot = object.ref;
                  await populateObjectPicker(object.ref.type);
                  await load();
                },
                'primary',
              ),
            applicableActions.length > 0 && button('执行操作', () => actionDialog(object)),
            button('编辑历史', async () => {
              const history = await service('edit_history', { object: object.ref });
              modal(
                '编辑历史',
                history.items.length
                  ? table(
                      ['操作', '时间', '修改后'],
                      history.items.map((item) => [
                        item.operation,
                        fmt.renderTime(element, item.at),
                        fmt.formatCellValue(element, item.after),
                      ]),
                    )
                  : empty('没有可见的编辑记录。'),
              );
            }),
          ),
        ),
        relationsSection,
        primaryKeys.length > 0
          ? element('dl', { class: 'inspector-props' }, primaryKeys.map(renderPropEntry))
          : element('p', { class: 'subtle' }, '当前对象无额外标量属性。'),
        emptyOptionalKeys.length > 0 &&
          element(
            'details',
            { class: 'inspector-empty-fold' },
            element('summary', {}, `已折叠 ${emptyOptionalKeys.length} 项未填可选属性`),
            element('dl', { class: 'inspector-props' }, emptyOptionalKeys.map(renderPropEntry)),
          ),
      ),
    );
  };

  const load = async () => {
    const seq = ++loadGeneration;
    let resolvedId = resolveInputObjectId(id.value);
    if (!resolvedId) {
      const items = pickerCandidates.length
        ? pickerCandidates.map((c) => c.object)
        : await populateObjectPicker(type.value);
      if (seq !== loadGeneration || !canvasHost.isConnected) return;
      if (!items.length) {
        destroyGraph();
        truncateBanner.hidden = true;
        canvasHost.replaceChildren(empty('当前类型没有可展开的对象。'));
        graphStats.replaceChildren(element('span', { class: 'graph-stat-pill' }, '节点 0'), element('span', { class: 'graph-stat-pill' }, '关系 0'));
        await showNodeInspector(null);
        return;
      }
      resolvedId = items[0].ref.id;
      id.value = resolvedId;
    } else {
      id.value = resolvedId;
    }

    state.graphRoot = { type: type.value, id: resolvedId };
    const requestedLimit = Number(limitSelect.value) || 100;
    const graph = await service('explore_graph', {
      object: state.graphRoot,
      depth: Number(depth.value),
      limit: requestedLimit,
      truncate: true,
      ...(state.scenario ? { scenarioId: state.scenario } : {}),
    });
    if (seq !== loadGeneration || !canvasHost.isConnected) return;

    if (graph.truncated) {
      truncateBanner.textContent = `已展示前 ${graph.nodes.length} 个关联节点，可双击任意节点切换中心继续展开`;
      truncateBanner.hidden = false;
    } else {
      truncateBanner.hidden = true;
    }

    currentObjects = new Map();
    currentRawEdges = graph.edges ?? [];
    const rootKey = JSON.stringify(state.graphRoot);
    const canvasNodes = graph.nodes.map((obj) => {
      const key = JSON.stringify(obj.ref);
      currentObjects.set(key, obj);
      const schema = state.model.objectTypes.find((t) => t.apiName === obj.ref.type);
      const fullTitle = titleOf(obj);
      const isRoot = key === rootKey;
      const previewLines = Object.entries(obj.properties ?? {})
        .filter(
          ([k, v]) =>
            v != null &&
            v !== '' &&
            k !== schema?.titleProperty &&
            k !== schema?.primaryKey &&
            !isPropertySuppressedForObject(k, schema?.properties?.[k], schema, obj.properties) &&
            typeof v !== 'object',
        )
        .slice(0, 3)
        .map(([k, v]) => `${resolvePropertyLabel(schema?.properties?.[k], k)}: ${String(v).slice(0, 48)}`);
      return {
        id: key,
        label: fullTitle,
        sublabel: `${obj.ref.type} · ${compactObjectIdForCard(obj.ref.type, obj.ref.id)}`,
        badge: isRoot ? '中心' : schema?.displayName || obj.ref.type,
        category: obj.ref.type,
        isRoot,
        tooltip: {
          title: fullTitle,
          subtitle: `${schema?.displayName || obj.ref.type} (${obj.ref.type}/${obj.ref.id})`,
          lines: previewLines,
        },
        data: obj,
      };
    });

    const pairEdges = new Map();
    const canvasEdges = [];
    for (const link of graph.edges ?? []) {
      const src = JSON.stringify(link.from);
      const tgt = JSON.stringify(link.to);
      if (!currentObjects.has(src) || !currentObjects.has(tgt)) continue;
      // Collapse reverse traversal of the same link type between the same two objects into one clean edge
      const a = src < tgt ? src : tgt;
      const b = src < tgt ? tgt : src;
      const pairTypeKey = `${link.type}|${a}|${b}`;
      const existing = pairEdges.get(pairTypeKey);
      if (existing) {
        if (link.name && link.name !== existing.label && !existing._reverseNames.has(link.name)) {
          existing._reverseNames.add(link.name);
          existing.tooltip.lines.push(`反向导航: ${link.name}`);
        }
        continue;
      }
      const edgeItem = {
        id: pairTypeKey,
        source: src,
        target: tgt,
        label: link.name || link.type,
        sublabel: link.type,
        _reverseNames: new Set([link.name]),
        tooltip: {
          title: link.name || link.type,
          subtitle: link.type,
          lines: [`${titleOf(currentObjects.get(src))} → ${titleOf(currentObjects.get(tgt))}`],
        },
        data: link,
      };
      pairEdges.set(pairTypeKey, edgeItem);
      canvasEdges.push(edgeItem);
    }

    const { createGraphCanvas } = await loadModule(() => import('./graph-canvas.js'));
    if (seq !== loadGeneration || !canvasHost.isConnected) return;

    destroyGraph();
    graphController = createGraphCanvas(canvasHost, {
      layout: graphLayout,
      nodes: canvasNodes,
      edges: canvasEdges,
      selectedNodeId: currentObjects.has(rootKey) ? rootKey : null,
      ariaLabel: '关系与模拟对象网络图谱',
      emptyText: '当前对象暂无可见的关联关系。',
      onSelectNode: (node) => {
        void showNodeInspector(node?.data ?? null).catch((error) => notice(error.message, true));
      },
      onDoubleClickNode: async (node) => {
        if (!node?.data) return;
        const nextRef = node.data.ref;
        type.value = nextRef.type;
        id.value = nextRef.id;
        state.graphRoot = nextRef;
        await populateObjectPicker(nextRef.type);
        await load();
      },
    });
    cleanup = destroyGraph;

    graphStats.replaceChildren(
      element('span', { class: 'graph-stat-pill' }, `节点 ${canvasNodes.length}`),
      element('span', { class: 'graph-stat-pill' }, `连线 ${canvasEdges.length}`),
      ...(state.scenario ? [element('span', { class: 'graph-stat-pill accent' }, '方案 ' + state.scenario.slice(0, 8))] : []),
      element('span', { class: 'spacer' }),
      element('span', { class: 'graph-hint-text' }, '单击查看详情 · 双击切换中心展开 · 滚轮缩放 · 拖拽移位'),
    );

    const rootObj = currentObjects.get(rootKey) ?? graph.nodes[0] ?? null;
    await showNodeInspector(rootObj);
  };

  type.addEventListener('change', async () => {
    id.value = '';
    await populateObjectPicker(type.value);
    if (pickerCandidates.length > 0) {
      id.value = pickerCandidates[0].id;
    }
  });
  id.addEventListener('keydown', (event) => {
    if (event.key === 'Enter') {
      event.preventDefault();
      void load().catch((error) => notice(error.message, true));
    }
  });

  const graphSurface = element(
    'section',
    { class: 'surface relations-graph-surface' },
    element(
      'div',
      { class: 'graph-toolbar' },
      element('span', { class: 'graph-toolbar-title' }, '对象关联网络'),
      element('span', { class: 'spacer' }),
      element('div', { class: 'graph-toolbar-pills', role: 'group', 'aria-label': '图谱布局' }, ...layoutButtons),
    ),
    truncateBanner,
    canvasHost,
    graphStats,
  );

  $('#main').replaceChildren(
    heading(
      '关系与模拟',
      '从业务对象展开关联，在隔离方案中执行操作并比较计算结果。',
      button('创建模拟方案', async () => {
        const created = await request('/ontology/scenarios', {
          ontology: state.ontology,
          requestId: crypto.randomUUID(),
          name: '图谱模拟 ' + new Date().toLocaleTimeString(),
        });
        state.scenario = created.id;
        notice('模拟方案已创建');
      }),
      button('执行方案操作', () => actionDialog({ ref: state.graphRoot })),
    ),
    element(
      'div',
      { class: 'toolbar graph-query-toolbar' },
      type,
      id,
      datalist,
      element('label', { class: 'inline-select-label' }, '深度', depth),
      element('label', { class: 'inline-select-label' }, '上限', limitSelect),
      button('展开关系', load, 'primary'),
      button('比较计算', () => {
        const functions = state.model.functionTypes.filter((fn) => !fn.edits && !fn.source);
        if (!functions.length) throw new Error('没有可用于比较的对象计算函数');
        const picker = select(
            functions.map((fn) => fn.apiName),
            functions[0].apiName,
          ),
          holder = element('div');
        const redraw = () => {
          const fn = functions.find((fn) => fn.apiName === picker.value),
            form = jsonSchemaForm(fn.parameters);
          holder.replaceChildren(
            form.node,
            button(
              '计算正式与方案结果',
              async () => {
                const input = form.read();
                const live = await request('/ontology/functions', {
                  ontology: state.ontology,
                  function: fn.apiName,
                  input,
                  ...(state.organization ? { organization: state.organization } : {}),
                });
                const proposed = state.scenario
                  ? await request('/ontology/functions', {
                      ontology: state.ontology,
                      function: fn.apiName,
                      input,
                      scenarioId: state.scenario,
                      ...(state.organization ? { organization: state.organization } : {}),
                    })
                  : null;
                modal(
                  '计算比较',
                  element(
                    'div',
                    { class: 'two' },
                    surface(
                      element(
                        'div',
                        { class: 'detail' },
                        element('h3', {}, '正式数据'),
                        element('pre', { class: 'code' }, JSON.stringify(live, null, 2)),
                      ),
                    ),
                    surface(
                      element(
                        'div',
                        { class: 'detail' },
                        element('h3', {}, '当前方案'),
                        element(
                          'pre',
                          { class: 'code' },
                          proposed === null ? '请先创建方案' : JSON.stringify(proposed, null, 2),
                        ),
                      ),
                    ),
                  ),
                );
              },
              'primary',
            ),
          );
        };
        picker.onchange = redraw;
        redraw();
        modal('选择模拟函数', element('div', {}, picker, holder));
      }),
    ),
    element('div', { class: 'relations-graph-layout' }, graphSurface, inspector),
  );
  await populateObjectPicker(type.value);
  await load();
}
async function renderPublishedWorkflows() {
  const [published, runs, fmt] = await Promise.all([
    service('published_workflows'),
    service('workflow_runs'),
    loadFormat(),
  ]);
  const open = async workflow => {
    const outcome = element('div');
    const input = select([['','选择对象']], '');
    async function load(cursor) {
      const result = await query({type:workflow.targetType,limit:30,...(cursor?{cursor}:{})});
      input.replaceChildren(...select([['','选择对象'],...result.items.map(item =>
        [item.ref.id,item.properties.name ?? item.ref.id])], '').children);
      outcome.replaceChildren(result.cursor ? button('下一页对象',()=>load(result.cursor)) : null);
    }
    await load();
    modal(workflow.name, element('div', {},
      workflow.description && element('p',{},workflow.description),
      field('运行对象',input),outcome,
      button('运行流程',async()=>{
        if (!input.value) throw new Error('请选择运行对象');
        const result=await service('run_published_workflow',{workflow:workflow.id,revision:workflow.revision,
          object:{type:workflow.targetType,id:input.value},requestId:crypto.randomUUID()});
        $('#editor').close();
        notice('流程已提交 · '+result.id);
        await renderPublishedWorkflows();
      },'primary')));
  };
  const label = {pending:'待执行',working:'执行中',completed:'已完成',failed:'异常',canceled:'已取消',
    'waiting-proposal':'等待生成方案','waiting-approval':'待审批'};
  $('#main').replaceChildren(
    heading('已发布流程','面向业务成员的受控流程入口，选择流程和已授权对象即可一键触发并追踪进度。',button('刷新',renderPublishedWorkflows)),
    surface(published.items.length ? table(['流程','说明','操作'],published.items.map(item=>[
      element('span', { class: 'cell-title' }, item.name),item.description || '—',button('运行',()=>open(item), 'primary btn-compact'),
    ])) : empty('暂无可用的已发布流程。')),
    element('section',{class:'section'},element('h2',{},'我的运行'),
      surface(runs.items.length ? table(['流程','状态','进度'],runs.items.map(run=>[
        element('span', { class: 'cell-title' }, run.name),
        fmt.renderChineseStatusPill(element, run.state, {
          overrides: {
            pending: { tone: 'warning', label: label.pending },
            working: { tone: 'info', label: label.working },
            completed: { tone: 'success', label: label.completed },
            failed: { tone: 'danger', label: label.failed },
            canceled: { tone: 'neutral', label: label.canceled },
            'waiting-proposal': { tone: 'warning', label: label['waiting-proposal'] },
            'waiting-approval': { tone: 'warning', label: label['waiting-approval'] },
          },
        }),
        element('span', { class: 'val-num' }, run.step+' / '+run.stepCount),
      ])) : empty('暂无流程运行。'))));
}
function workflowPublication(workflow) {
  const type=select(state.model.objectTypes.map(item=>item.apiName),workflow.publication?.targetType);
  modal('发布流程',element('div',{},
    field('运行对象类型',type),
    button('发布此修订',async()=>{
      await service('publish_workflow',{id:workflow.id,revision:Number(workflow.revision),targetType:type.value});
      $('#editor').close();
      await renderRules();
    },'primary')));
}
async function renderRules() {
  const [workflows, rules, fmt] = await Promise.all([service('workflows'), service('rules'), loadFormat()]);
  const panel = surface(
    rules.items.length
      ? table(
          ['规则', '触发条件', '状态', '最近检查', '操作'],
          rules.items.map((rule) => {
            const process = rule.process;
            const condition = process
              ? process.type + ' · ' + (process.from === null ? '空' : process.from ?? '任意') +
                ' → ' + (process.to ?? '任意') + (process.dwellSeconds ? ' · ' + process.dwellSeconds + ' 秒' : '')
              : rule.query.type;
            const openPreview = async () => {
              const list=await request('/ontology/scenarios?ontology='+encodeURIComponent(state.ontology));
              const choices=list.items.map(row=>({row,checkbox:element('input',{type:'checkbox'})}));
              const elapsed=element('input',{type:'number',min:0,value:0});
              const results=element('div');
              modal('自动化预演',element('div',{},
                choices.map(({row,checkbox})=>element('label',{class:'toolbar'},checkbox,row.name)),
                field('模拟经过的秒数',elapsed),
                button('运行预演',async()=>{
                  const scenarios=choices.filter(item=>item.checkbox.checked).map(({row})=>({id:row.id,revision:Number(row.revision)}));
                  const report=await service('preview_automation',{rule:rule.id,revision:Number(rule.revision),scenarios,elapsedSeconds:Number(elapsed.value)});
                  results.replaceChildren(table(['方案','匹配且执行','仍在等待'],report.scenarios.map(item=>[
                    item.name,item.results.length,item.waiting.length])),
                  element('pre',{class:'code'},JSON.stringify(report.scenarios,null,2)));
                }),results));
            };
            return [
              element('span', { class: 'cell-title' }, rule.name),
              element('span', { class: 'code' }, condition),
              fmt.renderStatusPill(element, rule.enabled ? '监测中' : '已停用', rule.enabled ? 'success' : 'neutral'),
              rule.error
                ? fmt.renderStatusPill(element, rule.error, 'danger', rule.error)
                : rule.lastScan
                  ? fmt.renderHumanTime(element, rule.lastScan)
                  : element('span', { class: 'val-null' }, '尚未检查'),
              element(
                'div',
                { class: 'actions-row' },
                button(
                  rule.enabled ? '停用' : '启用',
                  async () => {
                    const { lastScan, error, ...input } = rule;
                    await service('save_rule', { ...input, enabled: !rule.enabled });
                    await renderRules();
                  },
                  rule.enabled ? 'btn-compact' : 'primary btn-compact',
                ),
                !rule.machineryReview &&
                  fmt.renderOverflowMenu(element, [{ label: '自动化预演', onClick: openPreview }], {
                    ariaLabel: `规则 ${rule.name} 更多操作`,
                  }),
              ),
            ];
          }),
        )
      : empty('创建规则并显式启用后，符合条件的新对象状态会触发流程。'),
  );
  const makeWorkflow = () => {
    const name = element('input', { placeholder: '流程名称' }),
      proposal = element('textarea', { spellcheck: false, rows: 7 }),
      steps = [],
      list = element('div', { class: 'list' });
    const addStep = () => {
      const action = select(
        state.model.actionTypes.map((action) => action.apiName),
        state.model.actionTypes[0]?.apiName,
      );
      const fields = element('div'),
        item = { action, read: () => ({}) };
      steps.push(item);
      const draw = () => {
        const definition = state.model.actionTypes.find((item) => item.apiName === action.value),
          bindings = [];
        fields.replaceChildren();
        for (const [key, schema] of Object.entries(definition.parameters.properties ?? {})) {
          const mode = select(
            [
              ['literal', '固定值'],
              ['object', '触发对象'],
              ['property', '对象属性'],
              ['revision', '当前修订号'],
            ],
            definition.objectParameters[key] ? 'object' : 'literal',
          );
          const input = element('div'),
            property = element('input', { value: key, placeholder: '属性名，例如 name' }),
            literal = jsonSchemaForm({
              properties: { value: schema },
              required: definition.parameters.required?.includes(key) ? ['value'] : [],
            });
          const update = () =>
            input.replaceChildren(
              mode.value === 'literal'
                ? literal.node
                : mode.value === 'property'
                  ? property
                  : element(
                      'p',
                      { class: 'subtle' },
                      mode.value === 'object'
                        ? '使用触发此流程的对象引用。'
                        : '使用执行此步骤时的对象修订号。',
                    ),
            );
          mode.onchange = update;
          update();
          fields.append(field(key, element('div', {}, mode, input)));
          bindings.push({ key, mode, property, literal });
        }
        item.read = () =>
          Object.fromEntries(
            bindings.flatMap((binding) => {
              if (binding.mode.value === 'object') return [[binding.key, { object: true }]];
              if (binding.mode.value === 'property')
                return [[binding.key, { property: binding.property.value }]];
              if (binding.mode.value === 'revision') return [[binding.key, { property: '$revision' }]];
              const value = binding.literal.read().value;
              return value === undefined ? [] : [[binding.key, { literal: value }]];
            }),
          );
      };
      action.onchange = draw;
      draw();
      const card = surface(element('div', { class: 'detail' },
        field('操作', action), fields, button('移除此步骤', () => {
          steps.splice(steps.indexOf(item), 1);
          card.remove();
        }),
      ));
      list.append(card);
    };
    addStep();
    modal(
      '创建流程',
      element(
        'div',
        {},
        field('名称', name),
        list,
        button('添加步骤', addStep),
        element('details', {},
          element('summary', {}, 'Scenario 认知提案'),
          field('提案配置 JSON', proposal,
            '填写 name、goal、actions、functions、validation、mergeAction、mergeObjectParameter 和 reviewers。留空时只执行上面的 Action 步骤。'),
        ),
        button(
          '保存流程',
          async () => {
            await service('save_workflow', {
              name: name.value,
              ...(proposal.value.trim() ? { proposal: JSON.parse(proposal.value) } : {}),
              steps: steps.map((item, index) => ({
                name: 'Step' + (index + 1),
                action: item.action.value,
                input: item.read(),
              })),
            });
            $('#editor').close();
            await renderRules();
          },
          'primary',
        ),
      ),
    );
  };
  const actionWorkflows = workflows.items.filter((item) => Array.isArray(item.steps) && !solution.workflowLabel?.(item));
  $('#main').replaceChildren(
    heading(
      '规则与监测',
      '配置对象匹配、状态转换与停留时长监测规则，并管理可由规则触发的受控业务流程。',
      button('创建流程', makeWorkflow),
      button(
        '创建规则',
        () => {
          if (!actionWorkflows.length) throw new Error('请先创建一个可由规则触发的流程');
          const name = element('input', { placeholder: '规则名称' }),
            type = select(
              state.model.objectTypes.map((type) => type.apiName),
              state.model.objectTypes[0].apiName,
            ),
            property = element('input', { placeholder: '属性名' }),
            value = element('input', { placeholder: '匹配值' }),
            workflow = select(
              actionWorkflows.map((item) => [item.id, item.name]),
              actionWorkflows[0].id,
            );
          const processes = state.model.objectTypes.flatMap((log) => {
            const target = log.typeClasses?.find((item) => item.kind === 'machinery-log')?.name;
            const property = log.typeClasses?.find((item) => item.kind === 'machinery-property')?.name;
            const model = state.model.objectTypes.find((item) => item.apiName === target);
            const states = model?.properties[property]?.schema?.enum;
            return Array.isArray(states) ? [{ type: log.apiName, states }] : [];
          });
          const mode = select([['query', '对象匹配'], ...(processes.length ? [['process', '状态转换']] : [])], 'query');
          const query = element('div', {}, field('对象类型', type), field('属性', property), field('匹配值', value));
          const log = select(processes.map((process) => process.type), processes[0]?.type);
          const from = element('select'), to = element('select');
          const dwell = element('input', { type: 'number', min: 1, max: 2678400, placeholder: '留空则立即触发' });
          const process = element('div', { hidden: true },
            field('过程日志', log), field('原状态', from), field('目标状态', to), field('停留秒数', dwell));
          log.onchange = () => {
            const states = processes.find((item) => item.type === log.value)?.states ?? [];
            const options = states.map((state) => [JSON.stringify(state), state]);
            from.replaceChildren(...select([['', '任意'], ['null', '空'], ...options], '').children);
            to.replaceChildren(...select([['', '任意'], ...options], '').children);
          };
          log.onchange();
          mode.onchange = () => {
            query.hidden = mode.value !== 'query';
            process.hidden = mode.value !== 'process';
          };
          modal(
            '创建监测规则',
            element(
              'div',
              {},
              field('名称', name),
              field('触发方式', mode),
              query,
              process,
              field('触发流程', workflow),
              button(
                '保存为停用状态',
                async () => {
                  await service('save_rule', {
                    name: name.value,
                    ...(mode.value === 'process' ? {
                      process: {
                        type: log.value,
                        ...(from.value ? { from: JSON.parse(from.value) } : {}),
                        ...(to.value ? { to: JSON.parse(to.value) } : {}),
                        ...(dwell.value ? { dwellSeconds: Number(dwell.value) } : {}),
                      },
                    } : {
                      query: { type: type.value, where: property.value ? { [property.value]: value.value } : {} },
                    }),
                    workflow: workflow.value,
                    enabled: false,
                  });
                  $('#editor').close();
                  await renderRules();
                },
                'primary',
              ),
            ),
          );
        },
        'primary',
      ),
    ),
    panel,
    element(
      'div',
      { class: 'section' },
      element('h2', {}, '可运行流程'),
      surface(
        workflows.items.length
          ? table(
              ['名称', '步骤', '操作'],
              workflows.items.map((workflow) => {
                const canPub = Boolean(state.membership?.canPublishWorkflows && !solution.workflowLabel?.(workflow));
                const overflowItems = [
                  canPub && { label: '发布到工作区', onClick: () => workflowPublication(workflow) },
                  canPub && workflow.publication && {
                    label: '下架已发布版本',
                    danger: true,
                    onClick: async () => {
                      await service('withdraw_workflow', { id: workflow.id, revision: workflow.publication.revision });
                      await renderRules();
                    },
                  },
                ].filter(Boolean);
                return [
                  element('span', { class: 'cell-title' }, workflow.name),
                  solution.workflowLabel?.(workflow) ?? workflow.steps.map((step) => step.action).join(' → '),
                  element(
                    'div',
                    { class: 'actions-row' },
                    button(
                      '运行',
                      () => {
                        if (solution.runWorkflow?.(workflow)) return;
                        const form = jsonSchemaForm({
                          properties: { type: { type: 'string' }, id: { type: 'string' } },
                          required: ['type', 'id'],
                        });
                        modal(
                          '选择流程对象',
                          element(
                            'div',
                            {},
                            form.node,
                            button(
                              '运行流程',
                              async () => {
                                await service('run_workflow', {
                                  workflow: workflow.id,
                                  object: form.read(),
                                  requestId: crypto.randomUUID(),
                                });
                                $('#editor').close();
                                navigate('processes');
                              },
                              'primary',
                            ),
                          ),
                        );
                      },
                      'btn-compact',
                    ),
                    fmt.renderOverflowMenu(element, overflowItems, { ariaLabel: `流程 ${workflow.name} 更多操作` }),
                  ),
                ];
              }),
            )
          : empty('流程由已发布的 Action 组成。'),
      ),
    ),
  );
}
function scenarioReviews(reviews, page, refresh) {
  const inspectReview = async (item) => {
    const review = await service('inspect_scenario_review', { id: item.id });
    const ref = ({ type, id }) => type + ' · ' + id;
    const changes = review.objects.flatMap((object) =>
      object.editedFields.map((field) => [
        ref(object.ref), field, stringify(object.before?.[field]), stringify(object.after?.[field]),
      ]),
    );
    const blocked = review.evidenceChanged
      ? '决策证据已变化。需要重新生成提案。'
      : review.conflicts ? '方案存在冲突。需要处理冲突后重新审阅。' : '';
    const decision = review.decisionMemory && solution.decisionReview?.(review.decisionMemory);
    modal(review.name, element('div', {},
      element('p', {}, '方案第 ' + review.revision + ' 版'),
      blocked && element('p', {}, blocked),
      review.evidenceVersion && element('p', {}, '决策版本 ' + String(review.evidenceVersion).slice(0, 12)),
      changes.length > 0 && table(['对象', '字段', '原值', '拟议值'], changes),
      review.links.length > 0 && table(['关系', '起点', '终点', '变更'],
        review.links.map((link) => [link.type, ref(link.from), ref(link.to), link.removed ? '移除' : '新增'])),
      !review.evidenceChanged && (review.evidence?.length ?? 0) > 0 && table(['证据对象', '修订号'],
        review.evidence.map((entry) => [ref(entry.ref), entry.revision])),
      review.commit && element('div', { class: 'section' },
        element('h3', {}, '合并 Action 与外发内容'),
        element('pre', { class: 'code' }, JSON.stringify(review.commit, null, 2)),
      ),
      decision && decision.node,
      !review.conflicts && button('批准此版本', async () => {
        await service('approve_scenario_review', {
          id: review.id, revision: review.revision, snapshot: review.snapshot,
          ...(decision && !item.approved ? { decision: decision.read() } : {}),
        });
        $('#editor').close();
        await refresh(page);
        notice('已批准此修订。');
      }, 'primary'),
    ));
  };
  return element('section', { class: 'section' },
    element('h2', {}, '受邀审阅'),
    surface(reviews.items.length
      ? table(['方案', '版本', '状态'], reviews.items.map((review) => [
          review.name, review.revision, review.approved ? '已批准' : review.conflicts ? '需处理冲突' : '待审阅',
        ]), (index) => inspectReview(reviews.items[index]))
      : empty('这一页没有可审阅的方案。')),
    page > 1 && button('上一页', () => refresh(page - 1)),
    reviews.nextPage && button('下一页', () => refresh(reviews.nextPage)),
  );
}

function inspectTask(task) {
  const details = element('div');
  const custom = solution.renderTaskForm?.(task, details) ?? {};
  const body = element('div', {}, !custom.hideResult && element('p', {}, task.state + (task.error ? ' · ' + task.error : '')), details);
  if (!custom.handledPA && task.state === 'input-required' && task.result?.kind === 'pa-request') {
    const requestData = task.result;
    const form = jsonSchemaForm(requestData.responseSchema);
    body.append(
      element('h3', {}, requestData.capability),
      form.node,
      button(
        '回传原任务',
        async () => {
          await request('/tasks/' + task.id + '/pa-response', {
            requestId: requestData.requestId,
            response: form.read(),
          });
          $('#editor').close();
          await renderProcesses();
        },
        'primary',
      ),
    );
  }
  if (task.result?.execution?.steps)
    body.append(
      table(
        ['操作', '结果', '耗时'],
        task.result.execution.steps.map((step) => [step.tool, step.outcome, step.durationMs + ' ms']),
      ),
    );
  if (task.result && !custom.hideResult)
    body.append(
      element(
        'details',
        { class: 'section' },
        element('summary', {}, '任务结果'),
        element('pre', { class: 'code' }, JSON.stringify(task.result, null, 2)),
      ),
    );
  modal('任务 ' + String(task.id ?? '').slice(0, 8), body);
}

async function renderProcesses(reviewPage = 1) {
  if (typeof reviewPage !== 'number') reviewPage = 1;
  const pageSignal = activePageAbort?.signal;
  const pendingProcess = state.pendingMachineryProcess;
  state.pendingMachineryProcess = null;
  const [tasks, workflows, reviews, fmt] = await Promise.all([
    service('tasks', {}, { signal: pageSignal }),
    service('workflow_runs', {}, { signal: pageSignal }),
    service('pending_scenario_reviews', { page: reviewPage }, { signal: pageSignal }),
    loadFormat(),
  ]);
  if (pageSignal?.aborted) return;
  const machinery = element('div', { class: 'section' });
  const loadMachinery = async (preferred = pendingProcess || solution.preferredProcess) => {
    const { renderMachinery } = await loadModule(() => import('./machinery.js'));
    await renderMachinery(machinery, { observationPreset: await solution.observationPreset?.(), preferredProcess: preferred, actions:state.model?.actionTypes ?? [], functions:state.model?.functionTypes ?? [],
      objectTypes:state.model?.objectTypes ?? [], scopes:state.identity?.scopes ?? [], evaluate:(name,input)=>request('/ontology/functions',{ontology:state.ontology,function:name,input,...(state.organization?{organization:state.organization}:{})}),
      element, button, field, select, table, modal, jsonInput, service, proposalDialog,
      openActions: (ref, actions, initial) => actionDialog({ ref }, { actions, initial, live: true }),
      openEvaluation: (id) => openScenarioEvaluation('trial', [], id),
      inspectTask: async (id) => {
        const task = await request('/tasks/' + encodeURIComponent(id));
        $('#editor').close();
        inspectTask(task);
      },
    });
  };
  $('#main').replaceChildren(
    heading('流程运行', '统一追踪后台任务、受邀方案审阅、自动化规则执行及 Machinery 流程挖掘分析。', button('刷新', () => {
      perfCache?.invalidateBuckets(['processes', 'machinery']);
      return renderProcesses(reviewPage);
    })),
    element('section', { class: 'section' },
      element('h2', {}, 'Machinery'), button('打开流程分析', () => loadMachinery()), machinery),
    scenarioReviews(reviews, reviewPage, renderProcesses),
    surface(
      tasks.items.length
        ? table(
            ['任务', '状态', '创建时间'],
            tasks.items.map((task) => [
              fmt.renderDigestChip(element, task.id, {
                length: 12,
                onCopied: (_v, failed) => notice(failed ? '无法访问剪贴板' : '已复制任务 ID', Boolean(failed)),
              }),
              fmt.renderChineseStatusPill(element, task.state),
              fmt.renderHumanTime(element, task.createdAt),
            ]),
            (index) => inspectTask(tasks.items[index]),
          )
        : empty('当前身份没有任务。'),
    ),
    element(
      'div',
      { class: 'section' },
      element('h2', {}, '自动化执行'),
      surface(
        workflows.items.length
          ? table(
              ['流程', '状态', '进度', '反馈', '操作'],
              workflows.items.map((run) => [
                element('span', { class: 'cell-title' }, run.name),
                fmt.renderChineseStatusPill(element, run.state),
                element('span', { class: 'val-num' }, run.step + ' / ' + run.stepCount),
                run.error ? element('span', { class: 'subtle' }, run.error) : element('span', { class: 'val-null' }, '—'),
                element(
                  'div',
                  { class: 'actions-row' },
                  run.state === 'waiting-approval' && run.proposal && run.object &&
                    button(
                      '提交已批准方案',
                      async () => {
                        const scenarioId = run.proposal.scenarioId;
                        const proposal = await request('/ontology/scenarios/' + encodeURIComponent(scenarioId) +
                          '?ontology=' + encodeURIComponent(state.ontology));
                        await applyAction(run.proposal.mergeAction, {
                          [run.proposal.mergeObjectParameter]: run.object, scenarioId, revision: proposal.revision,
                        }, null);
                        await renderProcesses(reviewPage);
                      },
                      'primary btn-compact',
                    ),
                  run.state === 'failed' && !run.proposal
                    ? button(
                        '重试剩余步骤',
                        async () => {
                          await service('retry_workflow', { id: run.id });
                          await renderProcesses(reviewPage);
                        },
                        'primary btn-compact',
                      )
                    : ['pending', 'working', 'waiting-proposal', 'waiting-approval', 'failed'].includes(run.state)
                      && button(
                        '停止后续步骤',
                        async () => {
                          await service('cancel_workflow', { id: run.id });
                          await renderProcesses(reviewPage);
                        },
                        'btn-compact',
                      ),
                ),
              ]),
            )
          : empty('没有流程执行记录。'),
      ),
    ),
  );
  if (pendingProcess) {
    await loadMachinery(pendingProcess);
  }
}
const PERSONAL_ORG_SENTINEL = '__personal__';
async function refreshOrganizations(defaultOrgId = state.identity?.defaultOrganization ?? null) {
  const scopeSelect = $('#organization-scope');
  if (!scopeSelect) return;
  try {
    const orgs = await service('list_organizations', { _organization: undefined });
    state.organizations = Array.isArray(orgs) ? orgs : [];
  } catch {
    state.organizations = [];
  }
  const storedPref = sessionStorage.getItem('foundry_workbench_org');
  if (state.organization && !state.organizations.some((o) => o.id === state.organization && (!o.status || o.status === 'active'))) {
    state.organization = null;
    sessionStorage.removeItem('foundry_workbench_org');
  }
  if (!state.organization && storedPref !== PERSONAL_ORG_SENTINEL && defaultOrgId) {
    if (state.organizations.some((o) => o.id === defaultOrgId && (!o.status || o.status === 'active'))) {
      state.organization = defaultOrgId;
      sessionStorage.setItem('foundry_workbench_org', defaultOrgId);
    }
  }
  scopeSelect.replaceChildren(
    element('option', { value: '' }, '个人私有空间'),
    ...state.organizations.map((org) =>
      element('option', { value: org.id, selected: org.id === state.organization }, `${org.displayName} (${org.role})`),
    ),
  );
  scopeSelect.value = state.organization ?? '';
}
async function setOrganization(orgId) {
  const next = orgId || null;
  const changed = state.organization !== next;
  if (changed) {
    // Close any active scenario session under the previous organization scope before switching.
    if (state.session) {
      await service('close_scenario_session', { sessionId: state.session }).catch(() => {});
    }
    state.session = null;
    state.scenario = null;
    state.selected = null;
    state.solutionInstallation = null;
    state.rows = [];
    state.cursor = undefined;
    perfCache?.invalidateAll();
  }
  state.organization = next;
  if (state.organization) sessionStorage.setItem('foundry_workbench_org', state.organization);
  else sessionStorage.setItem('foundry_workbench_org', PERSONAL_ORG_SENTINEL);
  const scopeSelect = $('#organization-scope');
  if (scopeSelect) scopeSelect.value = state.organization ?? '';
  if (changed && isWorkbenchAuthenticated() && state.ontology && state.membership?.role !== 'member') {
    state.model = await request(ontologyDescribePath()).catch(() => state.model);
    state.raw = null;
  }
  updateTopbarContext();
}
async function renderOrganizationsPage() {
  const { renderOrganizations } = await loadModule(() => import('./organizations.js'));
  await renderOrganizations($('#main'), {
    element, field, button, heading, surface, table, empty, notice, modal, select, service, state, setOrganization, refreshOrganizations,
  });
}
async function renderPipelinesPage() {
  const container = element('div');
  $('#main').replaceChildren(container);
  const { renderPipelines } = await loadModule(() => import('./pipelines.js'));
  if (!container.isConnected) return;
  const pendingDraft = state.pendingPipelineDraft;
  state.pendingPipelineDraft = null;
  const pendingPipelineId = state.pendingPipelineId;
  state.pendingPipelineId = null;
  const viewState = pendingDraft
    ? {
        mode: 'builder',
        createNew: true,
        initialDraft: pendingDraft.draftSpec,
        initialPreviewResult: pendingDraft.previewResult ?? null,
        initialStagedInputs: pendingDraft.stagedInputs ?? null,
      }
    : pendingPipelineId
      ? {
          mode: 'builder',
          pipelineId: pendingPipelineId,
          createNew: false,
        }
      : {};
  await renderPipelines(container, {
    element, field, button, heading, surface, table, empty, notice, modal, select, request, service, state, handleAuthExpired,
    openObjects: (objectType) => {
      if (objectType) {
        state.group = '';
        state.type = objectType;
      }
      navigate('objects');
    },
  }, viewState);
}
async function renderGovernanceBundlesPage() {
  const { renderGovernanceBundles } = await loadModule(() => import('./governance-bundles.js'));
  await renderGovernanceBundles($('#main'), {
    element, field, button, heading, surface, table, empty, notice, modal, select, service, state,
    openInstallation: id => { state.solutionInstallation = id; navigate('solutionViews'); },
  });
}
async function renderAipEvolvePageView() {
  const { renderAipEvolvePage } = await loadModule(() => import('./aip-evolve.js'));
  await renderAipEvolvePage($('#main'), {
    element, field, button, heading, surface, table, empty, notice, modal, select, request, service, state,
  });
}
async function renderSqlStudioPage() {
  const { renderSqlStudio } = await loadModule(() => import('./sql-studio.js'));
  const pendingSql = state.pendingSqlDraft;
  state.pendingSqlDraft = null;
  await renderSqlStudio(
    $('#main'),
    {
      element, field, button, heading, surface, table, empty, notice, modal, select, request, service, state, stringify, download,
    },
    pendingSql ? { initialQuery: pendingSql } : {},
  );
}
let solution;
const pages = {
  published: renderPublishedWorkflows,
  solutionViews: async () => {
    const container = element('div');
    $('#main').replaceChildren(container);
    const { renderSolutionViews } = await loadModule(() => import('./solution-views.js'));
    await renderSolutionViews(container, {
      element, field, button, heading, surface, table, empty, notice, select, service, request, applyAction, jsonSchemaForm, stringify,
      ontology: state.ontology, organization: state.organization, installationId: state.solutionInstallation,
      model: state.model,
      previewSpec: state.pendingWorkshopPreview,
      widgets: solution.widgets,
      onSelectObject: (object) => {
        state.selected = object ?? null;
        if (object?.ref?.type) state.activeType = object.ref.type;
        syncAiFdeContext();
      },
      onExitPreview: async () => {
        state.pendingWorkshopPreview = null;
        await navigate('solutionViews');
      },
    });
  },
  objects: renderObjects,
  model: renderModel,
  functionInvocations: renderFunctionInvocations,
  sqlStudio: renderSqlStudioPage,
  scenarios: renderScenarios,
  graph: renderGraph,
  rules: renderRules,
  processes: renderProcesses,
  organizations: renderOrganizationsPage,
  pipelines: renderPipelinesPage,
  governanceBundles: renderGovernanceBundlesPage,
  aipEvolve: renderAipEvolvePageView,
};
const prefetchedPages = new Map();
function prefetchServiceSilent(name, input = {}) {
  if (!perfCache || !isWorkbenchAuthenticated()) return Promise.resolve(false);
  const path = '/ontology/services/' + name;
  const payload = servicePayload(input);
  return perfCache.prefetch(currentCacheScope(), path, payload, (signal) =>
    rawFetchJson(path, payload, { signal }),
  );
}

function prefetchPage(page) {
  if (!isWorkbenchAuthenticated() || !perfCache) return;
  if (state.membership?.role === 'member' && !['published', 'solutionViews'].includes(page)) return;
  const now = Date.now();
  const key = `${currentCacheScope().releaseDigest}:${currentCacheScope().organization}:${page}`;
  if (now - (prefetchedPages.get(key) ?? 0) < 5000) return;
  prefetchedPages.set(key, now);

  if (page === 'pipelines') {
    void loadModule(() => import('./pipelines.js')).catch(() => {});
    if (state.model?.dataSources?.length) {
      void prefetchServiceSilent('list_pipelines');
      void prefetchServiceSilent('list_data_connections');
      void prefetchServiceSilent('list_input_snapshots');
      void prefetchServiceSilent('list_pipeline_builds', { limit: 30 });
      void prefetchServiceSilent('list_pipeline_sync_schedules');
    }
  } else if (page === 'model') {
    void loadModule(() => import('./graph-canvas.js')).catch(() => {});
    void prefetchServiceSilent('raw_definition');
  } else if (page === 'processes') {
    void loadModule(() => import('./machinery.js')).catch(() => {});
    void prefetchServiceSilent('tasks');
    void prefetchServiceSilent('workflow_runs');
    void prefetchServiceSilent('pending_scenario_reviews', { page: 1 });
    void prefetchServiceSilent('machinery_processes');
  } else if (page === 'solutionViews') {
    void loadModule(() => import('./solution-views.js')).catch(() => {});
    void prefetchServiceSilent('installed_solution_views');
  } else if (page === 'published') {
    void prefetchServiceSilent('published_workflows');
  } else if (page === 'sqlStudio') {
    void loadModule(() => import('./sql-studio.js')).catch(() => {});
  } else if (page === 'graph') {
    void loadModule(() => import('./graph-canvas.js')).catch(() => {});
  } else if (page === 'governanceBundles') {
    void loadModule(() => import('./governance-bundles.js')).catch(() => {});
    void prefetchServiceSilent('list_candidate_bundles');
    void prefetchServiceSilent('list_solution_installations');
  } else if (page === 'aipEvolve') {
    void loadModule(() => import('./aip-evolve.js')).catch(() => {});
    void prefetchServiceSilent('workflows');
    void prefetchServiceSilent('list_cleared_models');
  } else if (page === 'objects' && state.model?.objectTypes?.length) {
    const t = state.type || state.model.objectTypes[0]?.apiName;
    if (t) {
      const payload = {
        ontology: state.ontology,
        query: { type: t, limit: 100 },
        ...(state.scenario ? { scenarioId: state.scenario } : {}),
        ...(state.organization ? { organization: state.organization } : {}),
      };
      void perfCache.prefetch(currentCacheScope(), '/ontology/query', payload, (signal) =>
        rawFetchJson('/ontology/query', payload, { signal }),
      );
      void prefetchServiceSilent('object_view', { type: t });
    }
  }
}

function cancelIdlePrefetch() {
  if (idlePrefetchTimer !== null) {
    clearTimeout(idlePrefetchTimer);
    idlePrefetchTimer = null;
  }
  if (idlePrefetchIdleId !== null && typeof cancelIdleCallback === 'function') {
    cancelIdleCallback(idlePrefetchIdleId);
    idlePrefetchIdleId = null;
  }
}

function scheduleIdlePrefetch() {
  cancelIdlePrefetch();
  const run = () => {
    idlePrefetchTimer = null;
    idlePrefetchIdleId = null;
    if (!isWorkbenchAuthenticated() || !perfCache) return;
    const isMember = state.membership?.role === 'member';
    void prefetchServiceSilent('installed_solution_views');
    if (!isMember) {
      void prefetchServiceSilent('raw_definition');
      if (state.model?.dataSources?.length) {
        void prefetchServiceSilent('list_pipelines');
      }
      void prefetchServiceSilent('machinery_processes');
    }
  };
  if (typeof requestIdleCallback === 'function') {
    idlePrefetchIdleId = requestIdleCallback(run, { timeout: 1500 });
  } else {
    idlePrefetchTimer = setTimeout(run, 650);
  }
}

function isPageWarm(page) {
  if (!perfCache) return false;
  const scope = currentCacheScope();
  if (page === 'model') {
    return perfCache.getSync(scope, '/ontology/services/raw_definition', servicePayload()).hit;
  }
  if (page === 'pipelines') {
    return perfCache.getSync(scope, '/ontology/services/list_pipelines', servicePayload()).hit;
  }
  if (page === 'processes') {
    return (
      perfCache.getSync(scope, '/ontology/services/tasks', servicePayload()).hit &&
      perfCache.getSync(scope, '/ontology/services/workflow_runs', servicePayload()).hit
    );
  }
  if (page === 'solutionViews') {
    return perfCache.getSync(scope, '/ontology/services/installed_solution_views', servicePayload()).hit;
  }
  if (page === 'objects') {
    const t = state.type || state.model?.objectTypes?.[0]?.apiName;
    if (!t) return true;
    const payload = {
      ontology: state.ontology,
      query: { type: t, limit: 100 },
      ...(state.scenario ? { scenarioId: state.scenario } : {}),
      ...(state.organization ? { organization: state.organization } : {}),
    };
    return perfCache.getSync(scope, '/ontology/query', payload).hit;
  }
  return false;
}

let renderGeneration = 0;
async function render() {
  const generation = ++renderGeneration;
  if (activePageAbort) {
    activePageAbort.abort();
  }
  activePageAbort = new AbortController();
  cleanup();
  cleanup = () => {};
  if (!isWorkbenchAuthenticated() || (!state.model && !['published', 'solutionViews'].includes(state.page))) return;
  if (!isPageWarm(state.page)) {
    $('#main').replaceChildren(renderPageSkeleton(state.page));
  }
  try {
    await pages[state.page]();
  } catch (error) {
    if (generation !== renderGeneration || error?.name === 'AbortError') return;
    if (error?.staleBuild || isStaleModuleImportError(error)) {
      showUpgradeReloadNotice();
      $('#main').replaceChildren(
        heading(document.querySelector(`[data-page="${state.page}"]`)?.textContent || '工作台'),
        element(
          'div',
          { class: 'upgrade-banner', role: 'alert' },
          element('span', {}, '工作台已升级到新版本，请刷新页面加载最新界面'),
          button('刷新页面', () => location.reload(), 'primary'),
        ),
      );
      return;
    }
    $('#main').replaceChildren(
      heading(document.querySelector(`[data-page="${state.page}"]`)?.textContent || '工作台'),
      element('div', { class: 'error' }, error.message),
      button('重试', render),
    );
  }
}
function navigate(page) {
  if (state.membership?.role==='member' && !['published', 'solutionViews'].includes(page)) return Promise.resolve();
  state.page = page;
  document
    .querySelectorAll('[data-page]')
    .forEach((button) => button.classList.toggle('active', button.dataset.page === page));
  syncAiFdeContext();
  return render();
}
function startWorkbench(options = {}) {
  solution = { tokenKey: 'foundry_workbench_token', actionKey: 'foundry_workbench_action', ...options };
  Object.assign(pages, solution.pages);
  state.ontology = $('#ontology-name').value;
  const initialStoredOrg = sessionStorage.getItem('foundry_workbench_org');
  state.organization = initialStoredOrg && initialStoredOrg !== PERSONAL_ORG_SENTINEL ? initialStoredOrg : null;
  const legacyStoredToken = sessionStorage.getItem(solution.tokenKey);
  const scopeSelect = $('#organization-scope');
  if (scopeSelect) {
    scopeSelect.onchange = async () => {
      await setOrganization(scopeSelect.value || null);
      await render();
    };
  }
  const railToggle = $('#sidebar-rail-toggle');
  if (railToggle) {
    railToggle.onclick = () => toggleSidebarRailManually();
  }
  window.addEventListener('resize', () => applySidebarRailMode(), { passive: true });
  applySidebarRailMode();
  document.querySelectorAll('[data-page]').forEach((btn) => {
    btn.onclick = () => {
      hideRailTooltip();
      return navigate(btn.dataset.page);
    };
    let hoverTimer = 0;
    const scheduleHoverPrefetch = () => {
      clearTimeout(hoverTimer);
      hoverTimer = setTimeout(() => prefetchPage(btn.dataset.page), 60);
    };
    btn.addEventListener(
      'pointerenter',
      () => {
        showRailTooltip(btn);
        scheduleHoverPrefetch();
      },
      { passive: true },
    );
    btn.addEventListener(
      'focus',
      () => {
        showRailTooltip(btn);
        scheduleHoverPrefetch();
      },
      { passive: true },
    );
    btn.addEventListener(
      'pointerleave',
      () => {
        clearTimeout(hoverTimer);
        hideRailTooltip();
      },
      { passive: true },
    );
    btn.addEventListener('blur', () => hideRailTooltip(), { passive: true });
  });
  $('#connect').onclick = () => login().catch((error) => notice(error.message, true));
  $('#welcome-connect').onclick = $('#connect').onclick;
  $('#account').onclick = () => {
    if (!state.identity) return;
    const owner = state.identity.owner;
    const identifier = element('input', { value: owner, readonly: true });
    const roleName = ({ admin: 'Admin', editor: '服务团队', member: '流程使用者' })[state.membership?.role] ?? '';
    const sessionSummary = state.sessionInfo ?? (state.identity.sessionId ? state.identity : null);
    const metaRows = [];
    if (roleName) metaRows.push(element('p', {}, `角色：${roleName}`));
    metaRows.push(element('p', { class: 'subtle' }, `认证方式：${authMethodLabel(sessionSummary?.authMethod)}`));
    if (sessionSummary?.email || sessionSummary?.displayName || state.identity.subject) {
      const display = [sessionSummary?.displayName, sessionSummary?.email, state.identity.subject ? `主体 ${state.identity.subject}` : '']
        .filter(Boolean)
        .join(' · ');
      metaRows.push(element('p', { class: 'subtle' }, `当前身份：${display}`));
    }
    if (sessionSummary?.idleExpiresAt || sessionSummary?.absoluteExpiresAt) {
      metaRows.push(
        element(
          'p',
          { class: 'subtle' },
          `会话续期上限：${formatShortTime(sessionSummary.absoluteExpiresAt)}（空闲超时：${formatShortTime(sessionSummary.idleExpiresAt)}）`,
        ),
      );
    }
    const sessionsBox = element('div', { class: 'session-list-section' });
    const loadSessions = async () => {
      if (state.authMode !== 'session') return;
      sessionsBox.replaceChildren(element('p', { class: 'subtle' }, '正在加载活跃会话…'));
      try {
        const data = await rawFetchJson('/workbench/sessions');
        const list = Array.isArray(data?.sessions) ? data.sessions : [];
        if (!list.length) {
          sessionsBox.replaceChildren(element('p', { class: 'subtle' }, '暂无可管理的活跃会话。'));
          return;
        }
        const rows = list.map((item) =>
          element(
            'div',
            { class: `session-row${item.current ? ' current' : ''}` },
            element(
              'div',
              { class: 'session-row-meta' },
              element('strong', {}, `${authMethodLabel(item.authMethod)}${item.current ? '（当前）' : ''}`),
              element(
                'small',
                { class: 'subtle' },
                `${item.email || item.subject || item.owner.slice(0, 12)} · 最近活跃 ${formatShortTime(item.lastSeenAt)}${item.ipAddress ? ' · ' + item.ipAddress : ''}`,
              ),
            ),
            item.current
              ? element('span', { class: 'identity-badge ready' }, '当前设备')
              : button('吊销', async () => {
                  await rawFetchJson(`/workbench/sessions/${encodeURIComponent(item.id)}/revoke`, {});
                  notice('已吊销该会话。');
                  await loadSessions();
                }),
          ),
        );
        const otherCount = list.filter((item) => !item.current).length;
        sessionsBox.replaceChildren(
          element(
            'div',
            { class: 'session-list-head' },
            element('strong', {}, `活跃会话（${list.length}）`),
            otherCount > 0
              ? button('退出其他所有会话', async () => {
                  const res = await rawFetchJson('/workbench/sessions/revoke-others', {});
                  notice(`已退出 ${res.revokedCount ?? 0} 个其他会话。`);
                  await loadSessions();
                })
              : null,
          ),
          ...rows,
        );
      } catch (error) {
        sessionsBox.replaceChildren(element('p', { class: 'subtle' }, `加载会话失败：${error.message}`));
      }
    };
    modal(
      '我的身份',
      element(
        'div',
        { class: 'account-modal-body' },
        ...metaRows,
        field('审阅身份', identifier, '把这个身份提供给方案发起人，即可接收审阅邀请。'),
        button('复制身份', async () => {
          await navigator.clipboard.writeText(owner);
          notice('已复制身份。');
        }),
        sessionsBox,
      ),
    );
    void loadSessions();
  };
  $('#logout').onclick = async () => {
    cancelIdlePrefetch();
    if (activePageAbort) {
      activePageAbort.abort();
      activePageAbort = null;
    }
    if (state.session) await service('close_scenario_session', { sessionId: state.session }).catch(() => {});
    if (state.authMode === 'session') {
      await rawFetchJson('/workbench/session/logout', {}).catch(() => {});
    }
    sessionStorage.setItem(LOGGED_OUT_FLAG_KEY, '1');
    sessionStorage.removeItem(solution.tokenKey);
    sessionStorage.removeItem('foundry_workbench_org');
    state.token = null;
    state.authMode = null;
    state.csrfToken = null;
    state.sessionInfo = null;
    state.organization = null;
    perfCache?.invalidateAll();
    commandPalette?.onDisconnected?.();
    aiFdeDrawer?.onDisconnected?.();
    location.reload();
  };
  $('#reload').onclick = async () => {
    cancelIdlePrefetch();
    state.ontology = $('#ontology-name').value;
    perfCache?.invalidateAll();
    try {
      await connected();
    } catch (error) {
      notice(error.message, true);
    }
  };
  window.addEventListener('pagehide', () => {
    cancelIdlePrefetch();
    if (activePageAbort) {
      activePageAbort.abort();
      activePageAbort = null;
    }
    perfCache?.invalidateAll();
    if (state.session && isWorkbenchAuthenticated())
      fetch('/ontology/services/close_scenario_session', {
        method: 'POST',
        keepalive: true,
        credentials: 'same-origin',
        headers: { ...workbenchAuthHeaders('POST'), 'Content-Type': 'application/json' },
        body: JSON.stringify({
          sessionId: state.session,
          _ontology: state.ontology,
          ...(state.organization ? { _organization: state.organization } : {}),
        }),
      }).catch(() => {});
  });
  void (async () => {
    try {
      const sessionRes = await rawFetchJson('/workbench/session').catch(() => ({ authenticated: false }));
      if (sessionRes?.authenticated && sessionRes?.session) {
        await connectSessionPayload(sessionRes);
        return;
      }
      const config = await rawFetchJson('/workbench/config').catch(() => null);
      if (config) {
        state.workbenchConfig = config;
        updateWelcomeAuthUi(config);
        const explicitLogout = sessionStorage.getItem(LOGGED_OUT_FLAG_KEY) === '1';
        if (!explicitLogout && config.autoLoginProvider) {
          const provider = (config.providers ?? []).find((p) => p.id === config.autoLoginProvider && p.enabled);
          if (provider && provider.flow === 'direct') {
            try {
              await connectDirectProvider(provider);
              return;
            } catch (error) {
              notice(error.message, true);
            }
          }
        }
      }
      if (legacyStoredToken) {
        try {
          await connectToken(legacyStoredToken, config);
        } catch (error) {
          sessionStorage.removeItem(solution.tokenKey);
          notice(error.message, true);
          await login().catch(() => {});
        }
      }
    } catch (error) {
      notice(error.message, true);
    }
  })();
}
