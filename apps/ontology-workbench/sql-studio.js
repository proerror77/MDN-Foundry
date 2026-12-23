const SQL_INTEGER_TYPES = new Set([
  'INT', 'INT2', 'INT4', 'INT8', 'INTEGER', 'BIGINT', 'SMALLINT', 'TINYINT', 'SERIAL', 'BIGSERIAL',
]);
const SQL_NUMBER_TYPES = new Set([
  'FLOAT', 'FLOAT4', 'FLOAT8', 'DOUBLE', 'DOUBLE PRECISION', 'REAL', 'NUMERIC', 'DECIMAL', 'NUMBER',
]);
const SQL_BOOLEAN_TYPES = new Set(['BOOL', 'BOOLEAN']);

export function quoteSqlIdentifier(name) {
  return '"' + String(name).replace(/"/g, '""') + '"';
}

export function formatTableRef(kind, apiName) {
  if (kind === 'linkType') {
    return `${quoteSqlIdentifier('links')}.${quoteSqlIdentifier(apiName)}`;
  }
  return quoteSqlIdentifier(apiName);
}

export function getColumnsForSchemaItem(kind, item) {
  const columns = [];
  const seen = new Set();
  const push = (name, type = 'string', system = false) => {
    if (!name || seen.has(name)) return;
    seen.add(name);
    columns.push({ name, type, system });
  };

  if (kind === 'interface') {
    push('$objectType', 'string', true);
    push('id', 'string', true);
  } else if (kind === 'linkType') {
    push('from_id', 'string', true);
    push('to_id', 'string', true);
  } else {
    push(item?.primaryKey || 'id', 'string', true);
  }

  for (const [propName, propDef] of Object.entries(item?.properties ?? {})) {
    const rawType = propDef?.schema?.type ?? propDef?.type ?? 'any';
    const typeLabel = Array.isArray(rawType) ? rawType.join(' | ') : String(rawType);
    push(propName, typeLabel, false);
  }
  return columns;
}

export function buildStarterQuery(kind, item, limit = 50) {
  const apiName = item?.apiName ?? 'Object';
  const tableRef = formatTableRef(kind, apiName);
  const cols = getColumnsForSchemaItem(kind, item).slice(0, 6);
  const selectList = cols.length
    ? cols.map((c) => quoteSqlIdentifier(c.name)).join(', ')
    : '*';
  return `SELECT ${selectList}\nFROM ${tableRef}\nLIMIT ${limit};`;
}

export function mapSqlTypeToJsonSchemaType(sqlType) {
  if (!sqlType) return 'string';
  const normalized = String(sqlType).trim().toUpperCase().replace(/\(.*\)$/, '').trim();
  if (SQL_INTEGER_TYPES.has(normalized)) return 'integer';
  if (SQL_NUMBER_TYPES.has(normalized)) return 'number';
  if (SQL_BOOLEAN_TYPES.has(normalized)) return 'boolean';
  if (normalized === 'JSON' || normalized === 'JSONB' || normalized === 'OBJECT') return 'object';
  if (normalized.endsWith('[]') || normalized === 'ARRAY') return 'array';
  return 'string';
}

function stripSqlCommentsAndLiterals(sql) {
  let out = '';
  let i = 0;
  const len = sql.length;
  while (i < len) {
    const ch = sql[i];
    const next = sql[i + 1];
    // Line comment -- ...
    if (ch === '-' && next === '-') {
      i += 2;
      while (i < len && sql[i] !== '\n') i += 1;
      out += ' ';
      continue;
    }
    // Block comment /* ... */
    if (ch === '/' && next === '*') {
      i += 2;
      while (i < len && !(sql[i] === '*' && sql[i + 1] === '/')) i += 1;
      i = Math.min(len, i + 2);
      out += ' ';
      continue;
    }
    // Single-quoted string literal '...'
    if (ch === "'") {
      i += 1;
      while (i < len) {
        if (sql[i] === "'" && sql[i + 1] === "'") {
          i += 2;
          continue;
        }
        if (sql[i] === "'") {
          i += 1;
          break;
        }
        i += 1;
      }
      out += " '' ";
      continue;
    }
    // Double-quoted identifier "..."
    if (ch === '"') {
      i += 1;
      while (i < len) {
        if (sql[i] === '"' && sql[i + 1] === '"') {
          i += 2;
          continue;
        }
        if (sql[i] === '"') {
          i += 1;
          break;
        }
        i += 1;
      }
      out += ' "" ';
      continue;
    }
    out += ch;
    i += 1;
  }
  return out;
}

function parseSqlLiteralDefault(raw, jsonType) {
  if (raw == null) return undefined;
  const trimmed = raw.trim();
  if (!trimmed || /^NULL$/i.test(trimmed)) return null;
  if (trimmed.startsWith("'") && trimmed.endsWith("'") && trimmed.length >= 2) {
    return trimmed.slice(1, -1).replace(/''/g, "'");
  }
  if (jsonType === 'boolean') {
    if (/^true$/i.test(trimmed)) return true;
    if (/^false$/i.test(trimmed)) return false;
  }
  if (jsonType === 'integer' || jsonType === 'number') {
    const num = Number(trimmed);
    if (!Number.isNaN(num)) return num;
  }
  return trimmed;
}

export function inferSqlParameters(sql) {
  const source = String(sql ?? '');
  const params = new Map();

  // 1. Parse DECLARE @name TYPE [= default]; statements on original SQL (stripping comments only)
  const noComments = source
    .replace(/--[^\n]*/g, ' ')
    .replace(/\/\*[\s\S]*?\*\//g, ' ');
  const declareRe = /\bDECLARE\s+@([A-Za-z_][A-Za-z0-9_]*)\s+([A-Za-z][A-Za-z0-9_\s()]*?)(?:\s*=\s*([^;]+?))?\s*(?:;|$)/gi;
  let match;
  while ((match = declareRe.exec(noComments)) !== null) {
    const name = match[1];
    const sqlType = match[2].trim();
    const jsonType = mapSqlTypeToJsonSchemaType(sqlType);
    const hasDefault = match[3] !== undefined && match[3].trim().length > 0;
    const defaultValue = hasDefault ? parseSqlLiteralDefault(match[3], jsonType) : undefined;
    params.set(name, {
      name,
      type: jsonType,
      required: !hasDefault,
      ...(hasDefault ? { defaultValue } : {}),
    });
  }

  // 2. Scan $name and @name tokens outside comments, string literals, and double-quoted identifiers
  const stripped = stripSqlCommentsAndLiterals(source);
  const tokenRe = /(^|[^A-Za-z0-9_$@])([@$])([A-Za-z_][A-Za-z0-9_]*)/g;
  while ((match = tokenRe.exec(stripped)) !== null) {
    const prefix = match[2];
    const name = match[3];
    // Skip system column $objectType
    if (prefix === '$' && name === 'objectType') continue;
    if (!params.has(name)) {
      params.set(name, { name, type: 'string', required: true });
    }
  }

  const list = [...params.values()];
  const properties = {};
  const required = [];
  for (const param of list) {
    properties[param.name] = {
      type: param.type,
      ...(param.defaultValue !== undefined ? { default: param.defaultValue } : {}),
    };
    if (param.required) required.push(param.name);
  }

  const schema = {
    type: 'object',
    properties,
    ...(required.length ? { required } : {}),
    additionalProperties: false,
  };

  return { parameters: list, schema };
}

export function inferReturnsSchema(columns) {
  if (!Array.isArray(columns) || !columns.length) {
    return {
      type: 'array',
      items: {
        type: 'object',
        additionalProperties: true,
      },
    };
  }
  const properties = {};
  for (const col of columns) {
    if (!col?.name) continue;
    properties[col.name] = {
      type: [mapSqlTypeToJsonSchemaType(col.dataType), 'null'],
    };
  }
  return {
    type: 'array',
    items: {
      type: 'object',
      properties,
    },
  };
}

export function buildOntologySqlFunctionSpec({
  apiName = 'queryOntologySql',
  description = 'Declarative Ontology SQL query function',
  version = '1.0.0',
  sql = '',
  maxRows = 200,
  columns = null,
} = {}) {
  const cleanName = String(apiName || 'queryOntologySql').trim();
  const cleanDescription = String(description || 'Declarative Ontology SQL query function').trim();
  const cleanVersion = String(version || '1.0.0').trim();
  const numericMaxRows = Number(maxRows);
  const safeMaxRows = Number.isFinite(numericMaxRows) && numericMaxRows > 0
    ? Math.floor(numericMaxRows)
    : 200;
  const inferred = inferSqlParameters(sql);
  return {
    apiName: cleanName,
    description: cleanDescription,
    version: cleanVersion,
    parameters: inferred.schema,
    returns: inferReturnsSchema(columns),
    implementation: {
      kind: 'ontology_sql',
      sql: String(sql ?? '').trim(),
      maxRows: safeMaxRows,
    },
  };
}

export function formatSqlError(status, body) {
  const rawMessage = typeof body?.error === 'string'
    ? body.error
    : typeof body?.message === 'string'
      ? body.message
      : '';
  if (status === 501 || status === 503) {
    return {
      title: `Ontology SQL 引擎暂不可用（HTTP ${status}）`,
      detail: rawMessage || '当前 Gateway 未启用原生 Kernel SQL 引擎或引擎尚未就绪，请联系管理员开启 native Kernel 后重试。',
      isUnavailable: true,
    };
  }
  if (status === 401 || status === 403) {
    return {
      title: `访问被拒绝（HTTP ${status}）`,
      detail: rawMessage || '当前账户没有执行该本体 SQL 查询的权限，或登录会话已过期。',
      isUnavailable: false,
    };
  }
  return {
    title: status ? `SQL 执行失败（HTTP ${status}）` : 'SQL 执行失败',
    detail: rawMessage || '请检查 SQL 语法、表名/列名引号及参数格式。',
    isUnavailable: false,
  };
}

export function formatCellValue(value) {
  if (value === null || value === undefined) return '—';
  if (typeof value === 'object') {
    try {
      return JSON.stringify(value);
    } catch {
      return String(value);
    }
  }
  return String(value);
}

export async function executeSqlQuery({
  ontology,
  query,
  parameters,
  scenarioId,
  organization,
  maxRows,
  timeoutMs,
  explain = false,
  token,
  csrfToken,
  authHeaders,
  fetchImpl = globalThis.fetch,
}) {
  const path = `/api/v2/ontologies/${encodeURIComponent(ontology)}/sql/query`;
  const payload = {
    query,
    ...(parameters && Object.keys(parameters).length ? { parameters } : {}),
    ...(scenarioId ? { scenarioId } : {}),
    ...(organization ? { organization } : {}),
    ...(Number.isFinite(Number(maxRows)) && Number(maxRows) > 0 ? { maxRows: Math.floor(Number(maxRows)) } : {}),
    ...(Number.isFinite(Number(timeoutMs)) && Number(timeoutMs) > 0 ? { timeoutMs: Math.floor(Number(timeoutMs)) } : {}),
    explain: Boolean(explain),
  };
  const resolvedAuth =
    authHeaders ??
    (token ? { Authorization: 'Bearer ' + token } : csrfToken ? { 'X-Foundry-CSRF': csrfToken } : {});
  const response = await fetchImpl(path, {
    method: 'POST',
    credentials: 'same-origin',
    headers: {
      'Content-Type': 'application/json',
      ...resolvedAuth,
    },
    body: JSON.stringify(payload),
  });
  const body = await response.json().catch(() => ({ error: '服务返回了无法解析的响应' }));
  if (!response.ok) {
    const err = new Error(body?.error || body?.message || `HTTP ${response.status}`);
    err.status = response.status;
    err.body = body;
    throw err;
  }
  return body;
}

function insertAtCursor(textarea, text) {
  const start = textarea.selectionStart ?? textarea.value.length;
  const end = textarea.selectionEnd ?? textarea.value.length;
  const before = textarea.value.slice(0, start);
  const after = textarea.value.slice(end);
  textarea.value = before + text + after;
  const nextPos = start + text.length;
  textarea.selectionStart = nextPos;
  textarea.selectionEnd = nextPos;
  textarea.focus();
}

export async function loadScenarios(request, ontology, maxPages = 10) {
  const items = [];
  const seen = new Set();
  let cursor;
  for (let page = 0; page < maxPages; page += 1) {
    const query =
      'ontology=' +
      encodeURIComponent(ontology) +
      (cursor ? '&cursor=' + encodeURIComponent(cursor) : '');
    let list;
    try {
      list = await request('/ontology/scenarios?' + query);
    } catch {
      break;
    }
    for (const item of list?.items ?? []) {
      if (!item?.id || seen.has(item.id)) continue;
      seen.add(item.id);
      items.push(item);
    }
    if (!list?.cursor || list.cursor === cursor) break;
    cursor = list.cursor;
  }
  return items;
}

export async function renderSqlStudio(container, ctx, options = {}) {
  const { element, field, button, heading, surface, empty, notice, modal, select, request, state, download } = ctx;
  const fetchImpl = ctx.fetchImpl ?? globalThis.fetch;

  const model = state.model ?? {};
  const objectTypes = model.objectTypes ?? [];
  const interfaceTypes = model.interfaceTypes ?? model.interfaces ?? [];
  const linkTypes = model.linkTypes ?? [];

  const scenarios = await loadScenarios(request, state.ontology);

  let lastResult = null;
  let isRunning = false;

  const defaultQuery = objectTypes.length
    ? buildStarterQuery('objectType', objectTypes[0])
    : interfaceTypes.length
      ? buildStarterQuery('interface', interfaceTypes[0])
      : linkTypes.length
        ? buildStarterQuery('linkType', linkTypes[0])
        : 'SELECT 1 AS "ok";';

  // SQL Editor
  const editor = element('textarea', {
    id: 'sql-studio-editor',
    class: 'sql-editor',
    rows: '8',
    spellcheck: 'false',
    placeholder: '输入只读 Ontology SQL（例如 SELECT "id" FROM "Order" WHERE "status" = $status LIMIT 50;）',
  });
  editor.value =
    typeof options?.initialQuery === 'string' && options.initialQuery.trim()
      ? options.initialQuery.trim()
      : defaultQuery;

  // Parameters JSON input
  const paramsInput = element('textarea', {
    id: 'sql-studio-params',
    class: 'sql-params-input',
    rows: '3',
    spellcheck: 'false',
    placeholder: '{ "status": "ACTIVE" }',
  });
  paramsInput.value = '{}';

  // Scenario selector
  const scenarioOptions = [
    ['', '正式数据（Live）'],
    ...scenarios.map((s) => [s.id, `${s.name}（修订 ${s.revision ?? 0}）`]),
  ];
  if (state.scenario && !scenarios.some((s) => s.id === state.scenario)) {
    scenarioOptions.push([state.scenario, `当前方案（${state.scenario}）`]);
  }
  const scenarioSelect = select(scenarioOptions, state.scenario ?? '');
  scenarioSelect.id = 'sql-studio-scenario';

  // Max rows & timeout
  const maxRowsInput = element('input', {
    id: 'sql-studio-max-rows',
    type: 'number',
    min: '1',
    max: '10000',
    value: '200',
  });
  const timeoutInput = element('input', {
    id: 'sql-studio-timeout',
    type: 'number',
    min: '100',
    max: '60000',
    value: '10000',
  });

  // Error banner, telemetry bar, explain output, results host
  const errorBanner = element('div', {
    id: 'sql-studio-error',
    class: 'sql-error-banner',
    role: 'alert',
    hidden: true,
  });
  const telemetryBar = element('div', {
    id: 'sql-studio-telemetry',
    class: 'sql-telemetry-bar',
    hidden: true,
  });
  const explainHolder = element('div', {
    id: 'sql-studio-explain',
    hidden: true,
  });
  const resultsHolder = element('div', {
    id: 'sql-studio-results',
  }, empty('点击「运行 SQL」或按 Cmd/Ctrl + Enter 执行只读查询。'));

  function showError(title, detail, isUnavailable = false) {
    errorBanner.className = isUnavailable ? 'sql-error-banner unavailable' : 'sql-error-banner';
    errorBanner.replaceChildren(
      element('strong', {}, title),
      element('p', {}, detail),
    );
    errorBanner.hidden = false;
  }

  function clearError() {
    errorBanner.hidden = true;
    errorBanner.replaceChildren();
  }

  function renderTelemetry(result) {
    const evidence = result.readEvidence ?? {};
    const pills = [
      element('span', { class: 'badge' }, `${result.rowCount ?? (result.rows?.length ?? 0)} 行`),
      element('span', { class: 'badge' }, `${result.executionMs ?? 0} ms`),
    ];
    if (result.truncated) {
      pills.push(element('span', { class: 'badge warning' }, '结果已截断'));
    }

    const evidenceItems = [];
    if (evidence.ontology) {
      const releaseTag = evidence.release ? `@${String(evidence.release).slice(0, 8)}` : '';
      evidenceItems.push(`本体: ${evidence.ontology}${releaseTag}`);
    }
    if (evidence.objectTypes?.length) {
      evidenceItems.push(`ObjectTypes: ${evidence.objectTypes.join(', ')}`);
    }
    if (evidence.interfaces?.length) {
      evidenceItems.push(`Interfaces: ${evidence.interfaces.join(', ')}`);
    }
    if (evidence.linkTypes?.length) {
      evidenceItems.push(`LinkTypes: ${evidence.linkTypes.join(', ')}`);
    }
    evidenceItems.push(`Scenario: ${evidence.scenarioId ? evidence.scenarioId : 'live'}`);

    telemetryBar.replaceChildren(
      element('div', { class: 'sql-telemetry-metrics' }, ...pills),
      element(
        'div',
        { class: 'sql-evidence-list' },
        ...evidenceItems.map((text) => element('span', { class: 'sql-evidence-pill' }, text)),
      ),
    );
    telemetryBar.hidden = false;
  }

  function renderResultsTable(result) {
    const columns = Array.isArray(result.columns) ? result.columns : [];
    const rows = Array.isArray(result.rows) ? result.rows : [];
    if (!columns.length && !rows.length) {
      resultsHolder.replaceChildren(empty('查询执行成功，未返回任何列或行。'));
      return;
    }
    const effectiveCols = columns.length
      ? columns
      : Object.keys(rows[0] ?? {}).map((name) => ({ name, dataType: 'unknown' }));

    const headerCells = effectiveCols.map((col) =>
      element(
        'th',
        {},
        element('span', { class: 'sql-col-name' }, String(col.name ?? '')),
        col.dataType ? element('span', { class: 'sql-col-type' }, String(col.dataType)) : false,
      ),
    );

    const bodyRows = rows.map((row) =>
      element(
        'tr',
        {},
        effectiveCols.map((col) => element('td', {}, formatCellValue(row?.[col.name]))),
      ),
    );

    resultsHolder.replaceChildren(
      rows.length
        ? element(
            'div',
            { class: 'scroll' },
            element(
              'table',
              { class: 'sql-results-table' },
              element('thead', {}, element('tr', {}, ...headerCells)),
              element('tbody', {}, ...bodyRows),
            ),
          )
        : empty('查询返回 0 行数据。'),
    );
  }

  function renderExplainPlan(plan) {
    if (!plan) {
      explainHolder.hidden = true;
      explainHolder.replaceChildren();
      return;
    }
    explainHolder.replaceChildren(
      element('h3', { class: 'sql-subhead' }, '执行计划（EXPLAIN）'),
      element('pre', { class: 'code sql-explain-plan' }, String(plan)),
    );
    explainHolder.hidden = false;
  }

  async function runQuery(explain = false) {
    if (isRunning) return;
    clearError();
    const sql = editor.value.trim();
    if (!sql) {
      showError('SQL 不能为空', '请输入要执行的 SELECT 查询。');
      return;
    }

    let parsedParams;
    const rawParams = paramsInput.value.trim();
    if (rawParams) {
      try {
        const parsed = JSON.parse(rawParams);
        if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
          showError('参数格式错误', 'Parameters 必须是 JSON 对象（例如 { "status": "ACTIVE" }）。');
          return;
        }
        parsedParams = parsed;
      } catch (parseErr) {
        showError('参数 JSON 解析失败', parseErr.message);
        return;
      }
    }

    isRunning = true;
    runBtn.disabled = true;
    explainBtn.disabled = true;
    resultsHolder.replaceChildren(element('div', { class: 'spinner' }, explain ? '正在生成执行计划…' : '正在执行查询…'));
    try {
      const result = await executeSqlQuery({
        ontology: state.ontology,
        query: sql,
        parameters: parsedParams,
        scenarioId: scenarioSelect.value || undefined,
        organization: state.organization || undefined,
        maxRows: Number(maxRowsInput.value),
        timeoutMs: Number(timeoutInput.value),
        explain,
        token: state.token,
        csrfToken: state.csrfToken,
        authHeaders: state.authHeaders?.('POST'),
        fetchImpl,
      });
      lastResult = result;
      renderTelemetry(result);
      renderExplainPlan(result.explainPlan);
      renderResultsTable(result);
    } catch (error) {
      telemetryBar.hidden = true;
      explainHolder.hidden = true;
      resultsHolder.replaceChildren(empty('未返回查询结果。'));
      const formatted = formatSqlError(error.status, error.body ?? { error: error.message });
      showError(formatted.title, formatted.detail, formatted.isUnavailable);
    } finally {
      isRunning = false;
      runBtn.disabled = false;
      explainBtn.disabled = false;
    }
  }

  function openExportModal() {
    const sql = editor.value.trim();
    if (!sql) {
      notice('请先在编辑器中输入 SQL 查询。', true);
      return;
    }
    const nameInput = element('input', { value: 'queryOntologySql', placeholder: '例如 queryActiveOrders' });
    const descInput = element('input', { value: 'Declarative Ontology SQL query function', placeholder: '函数用途说明' });
    const versionInput = element('input', { value: '1.0.0', placeholder: '1.0.0' });
    const preview = element('pre', { class: 'code sql-export-preview' });

    const refreshPreview = () => {
      const spec = buildOntologySqlFunctionSpec({
        apiName: nameInput.value,
        description: descInput.value,
        version: versionInput.value,
        sql,
        maxRows: Number(maxRowsInput.value),
        columns: lastResult?.columns ?? null,
      });
      preview.textContent = JSON.stringify(spec, null, 2);
      return spec;
    };

    nameInput.addEventListener('input', refreshPreview);
    descInput.addEventListener('input', refreshPreview);
    versionInput.addEventListener('input', refreshPreview);
    refreshPreview();

    modal(
      '导出为 Ontology SQL Function',
      element(
        'div',
        { class: 'sql-export-modal' },
        element('p', { class: 'subtle' }, '已自动从 SQL 中的 $param / @param 推断参数 Schema，并结合最近一次查询结果推断返回值 Schema。'),
        element(
          'div',
          { class: 'two' },
          field('函数 apiName', nameInput),
          field('语义版本号', versionInput),
        ),
        field('函数描述', descInput),
        preview,
        element(
          'div',
          { class: 'actions-row' },
          button(
            '复制 JSON',
            async () => {
              const json = preview.textContent;
              if (navigator.clipboard?.writeText) {
                await navigator.clipboard.writeText(json);
                notice('已复制 FunctionType JSON 到剪贴板。');
              } else {
                notice('当前浏览器不支持剪贴板 API，请直接下载或手动复制。', true);
              }
            },
            'primary',
          ),
          button('下载 JSON', () => {
            const spec = refreshPreview();
            download(`${spec.apiName || 'ontology-sql-function'}.json`, spec);
            notice('已下载 FunctionType JSON 文件。');
          }),
        ),
      ),
    );
  }

  editor.addEventListener('keydown', (event) => {
    if ((event.metaKey || event.ctrlKey) && event.key === 'Enter') {
      event.preventDefault();
      runQuery(false);
    }
  });

  const runBtn = button('Run SQL', () => runQuery(false), 'primary');
  runBtn.id = 'sql-studio-run';
  const explainBtn = button('Explain Plan', () => runQuery(true));
  explainBtn.id = 'sql-studio-explain-btn';
  const exportBtn = button('Export as Ontology SQL Function', openExportModal);
  exportBtn.id = 'sql-studio-export-btn';

  // Schema Explorer Sidebar
  const schemaFilter = element('input', {
    type: 'search',
    placeholder: '筛选 Object / Interface / Link…',
    'aria-label': '筛选 Schema',
  });
  const schemaList = element('div', { class: 'sql-schema-list' });

  function renderSchemaSection(title, kind, items, filterText) {
    const needle = filterText.trim().toLowerCase();
    const filtered = items.filter((item) => {
      if (!needle) return true;
      if (String(item.apiName ?? '').toLowerCase().includes(needle)) return true;
      if (String(item.displayName ?? '').toLowerCase().includes(needle)) return true;
      return Object.keys(item.properties ?? {}).some((p) => p.toLowerCase().includes(needle));
    });

    const sectionHeader = element(
      'div',
      { class: 'sql-schema-group-header' },
      element('span', {}, title),
      element('span', { class: 'badge' }, String(filtered.length)),
    );

    if (!filtered.length) {
      return element(
        'div',
        { class: 'sql-schema-group' },
        sectionHeader,
        element('p', { class: 'subtle' }, needle ? '无匹配项' : '暂无定义'),
      );
    }

    const cards = filtered.map((item) => {
      const tableRef = formatTableRef(kind, item.apiName);
      const cols = getColumnsForSchemaItem(kind, item);
      const colsContainer = element(
        'div',
        { class: 'sql-col-chips' },
        ...cols.map((col) =>
          element(
            'button',
            {
              type: 'button',
              class: col.system ? 'sql-chip sql-chip-col system' : 'sql-chip sql-chip-col',
              title: `点击插入 ${quoteSqlIdentifier(col.name)} (${col.type})`,
              onclick: () => insertAtCursor(editor, quoteSqlIdentifier(col.name)),
            },
            col.name,
          ),
        ),
      );

      const details = element(
        'details',
        { class: 'sql-schema-item' },
        element(
          'summary',
          { class: 'sql-schema-item-head' },
          element(
            'button',
            {
              type: 'button',
              class: 'sql-chip sql-chip-table',
              title: `点击插入表名 ${tableRef}`,
              onclick: (ev) => {
                ev.preventDefault();
                ev.stopPropagation();
                insertAtCursor(editor, tableRef);
              },
            },
            tableRef,
          ),
          element(
            'button',
            {
              type: 'button',
              class: 'sql-chip-starter',
              title: `生成 ${item.apiName} 的 SELECT 模板`,
              onclick: (ev) => {
                ev.preventDefault();
                ev.stopPropagation();
                editor.value = buildStarterQuery(kind, item);
                editor.focus();
              },
            },
            'SELECT',
          ),
        ),
        item.description ? element('small', { class: 'subtle sql-schema-desc' }, item.description) : false,
        kind === 'linkType' && item.from && item.to
          ? element('small', { class: 'subtle sql-schema-desc' }, `${item.from.type} → ${item.to.type}`)
          : false,
        colsContainer,
      );
      return details;
    });

    return element('div', { class: 'sql-schema-group' }, sectionHeader, ...cards);
  }

  function refreshSchema() {
    const q = schemaFilter.value;
    schemaList.replaceChildren(
      renderSchemaSection('ObjectTypes', 'objectType', objectTypes, q),
      renderSchemaSection('Interfaces', 'interface', interfaceTypes, q),
      renderSchemaSection('LinkTypes', 'linkType', linkTypes, q),
    );
  }
  schemaFilter.addEventListener('input', refreshSchema);
  refreshSchema();

  const schemaSidebar = element(
    'aside',
    { class: 'surface pad sql-schema-sidebar', 'aria-label': 'Schema Explorer' },
    element('h3', {}, 'Schema Explorer'),
    schemaFilter,
    schemaList,
  );

  const editorCard = element(
    'section',
    { class: 'surface pad sql-editor-card' },
    field('SQL 查询（Cmd/Ctrl + Enter 运行）', editor),
    element(
      'div',
      { class: 'sql-controls' },
      field('Scenario', scenarioSelect),
      field('Max Rows', maxRowsInput),
      field('Timeout (ms)', timeoutInput),
    ),
    field('Parameters (JSON)', paramsInput, '支持 $name 或 DECLARE @name TYPE = default;'),
    element(
      'div',
      { class: 'actions-row sql-actions' },
      runBtn,
      explainBtn,
      element('span', { class: 'spacer' }),
      exportBtn,
    ),
  );

  const resultsCard = element(
    'section',
    { class: 'surface pad sql-results-card' },
    errorBanner,
    telemetryBar,
    explainHolder,
    resultsHolder,
  );

  const workspace = element(
    'div',
    { class: 'sql-studio-layout' },
    schemaSidebar,
    element('div', { class: 'sql-studio-main' }, editorCard, resultsCard),
  );

  container.replaceChildren(
    heading(
      'SQL Studio',
      '在当前本体的只读关系视图上执行 SQL 查询、查看执行计划并导出声明式 Ontology SQL Function。',
    ),
    workspace,
  );
}
