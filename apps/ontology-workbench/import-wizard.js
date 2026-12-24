import { syncStateLabel } from './sync-status.js';

export function normalizeMatchKey(value) {
  return String(value ?? '')
    .normalize('NFC')
    .toLowerCase()
    .replace(/[^a-z0-9\u4e00-\u9fff]+/g, '');
}

export function sanitizeSlug(text, fallback = 'data') {
  const cleaned = String(text ?? '')
    .replace(/\.[^.]+$/, '')
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, '-')
    .replace(/^[^a-z0-9]+|[^a-z0-9]+$/g, '')
    .slice(0, 48);
  return cleaned || fallback;
}

export function inferCastForSchema(schema) {
  const rawType = schema?.type;
  const type = Array.isArray(rawType) ? rawType.find((t) => t !== 'null') : rawType;
  if (type === 'integer') return 'integer';
  if (type === 'number') return 'number';
  if (type === 'boolean') return 'boolean';
  if (type === 'array' || type === 'object') return 'json';
  return 'string';
}

export function parseStaticDefaultValue(rawText, schema) {
  if (rawText === undefined || rawText === null) return undefined;
  const text = String(rawText);
  if (text === '') return undefined;
  const cast = inferCastForSchema(schema);
  if (cast === 'integer' || cast === 'number') {
    const num = Number(text.trim());
    if (!Number.isFinite(num)) {
      throw new Error(`静态默认值 "${text}" 不是有效数字`);
    }
    if (cast === 'integer' && !Number.isSafeInteger(num)) {
      throw new Error(`静态默认值 "${text}" 不是有效整数`);
    }
    return num;
  }
  if (cast === 'boolean') {
    const lower = text.trim().toLowerCase();
    if (lower === 'true' || lower === '1' || lower === 'yes') return true;
    if (lower === 'false' || lower === '0' || lower === 'no') return false;
    throw new Error(`静态默认值 "${text}" 不是有效布尔值（true/false）`);
  }
  return text;
}

export function autoMatchColumns(sourceColumns, dataSource, objectType) {
  const cols = (sourceColumns ?? []).map((c) => (typeof c === 'string' ? c : c.name));
  const exactSet = new Set(cols);
  const lowerMap = new Map();
  const normMap = new Map();
  for (const col of cols) {
    const lower = col.toLowerCase();
    if (!lowerMap.has(lower)) lowerMap.set(lower, col);
    const norm = normalizeMatchKey(col);
    if (norm && !normMap.has(norm)) normMap.set(norm, col);
  }

  const result = {};
  for (const [propName, sourcePath] of Object.entries(dataSource?.properties ?? {})) {
    const leaf = sourcePath.includes('.') ? sourcePath.split('.').at(-1) : sourcePath;
    const candidates = [...new Set([sourcePath, propName, leaf].filter(Boolean))];
    let matched = '';
    for (const candidate of candidates) {
      if (exactSet.has(candidate)) {
        matched = candidate;
        break;
      }
    }
    if (!matched) {
      for (const candidate of candidates) {
        const hit = lowerMap.get(candidate.toLowerCase());
        if (hit) {
          matched = hit;
          break;
        }
      }
    }
    if (!matched) {
      for (const candidate of candidates) {
        const hit = normMap.get(normalizeMatchKey(candidate));
        if (hit) {
          matched = hit;
          break;
        }
      }
    }
    const propDef = objectType?.properties?.[propName];
    result[propName] = {
      propName,
      targetField: sourcePath,
      sourceField: matched,
      defaultText: '',
      required: Boolean(propDef?.required),
      isPrimaryKey: objectType?.primaryKey === propName,
      schema: propDef?.schema ?? { type: 'string' },
    };
  }
  return result;
}

export function suggestNextPipelineVersion(name, existingPipelines = []) {
  const matching = existingPipelines.filter((p) => p.name === name);
  if (!matching.length) return '1.0.0';
  let best = [1, 0, 0];
  let found = false;
  for (const p of matching) {
    const m = /^(\d+)\.(\d+)\.(\d+)/.exec(String(p.version ?? ''));
    if (!m) continue;
    const parts = [Number(m[1]), Number(m[2]), Number(m[3])];
    if (
      !found ||
      parts[0] > best[0] ||
      (parts[0] === best[0] && parts[1] > best[1]) ||
      (parts[0] === best[0] && parts[1] === best[1] && parts[2] > best[2])
    ) {
      best = parts;
      found = true;
    }
  }
  return found ? `${best[0]}.${best[1]}.${best[2] + 1}` : '1.0.1';
}

export function buildImportPipelineDefinition({
  connectionName,
  dataSource,
  objectType,
  mappings,
  deduplicateByPk = true,
  trim = true,
  unicodeNfc = true,
}) {
  if (!dataSource || !objectType) {
    throw new Error('请选择有效的目标数据源与对象类型');
  }
  const mappingRules = [];
  for (const [propName, sourcePath] of Object.entries(dataSource.properties ?? {})) {
    const entry = mappings[propName] ?? {};
    const propDef = objectType.properties?.[propName] ?? { required: false, schema: { type: 'string' } };
    const sourceField = (entry.sourceField ?? '').trim();
    const defaultValue = parseStaticDefaultValue(entry.defaultText, propDef.schema);
    if (!sourceField && defaultValue === undefined) {
      if (propDef.required) {
        // Still include targetField without sourceField so downstream expectation / validation reports clearly if needed
        mappingRules.push({
          targetField: sourcePath,
          omitEmpty: false,
        });
      }
      continue;
    }
    const cast = inferCastForSchema(propDef.schema);
    const rule = {
      targetField: sourcePath,
      ...(sourceField ? { sourceField } : {}),
      ...(defaultValue !== undefined ? { defaultValue } : {}),
      ...(trim && sourceField ? { trim: true } : {}),
      ...(unicodeNfc && sourceField ? { unicodeNfc: true } : {}),
      cast,
      omitEmpty: !propDef.required,
    };
    mappingRules.push(rule);
  }
  if (!mappingRules.length) {
    throw new Error('请至少映射一个目标字段或配置静态默认值');
  }
  const pkField = dataSource.properties?.[objectType.primaryKey] ?? objectType.primaryKey;
  const steps = [
    {
      id: 'map_columns',
      kind: 'map_fields',
      dropUnmapped: true,
      mappings: mappingRules,
    },
  ];
  if (deduplicateByPk && pkField) {
    steps.push({
      id: 'dedup_pk',
      kind: 'deduplicate',
      keys: [pkField],
      onDuplicate: 'merge_into_winner',
      reason: 'fde_import_pk_dedup',
    });
  }
  const expectations = [];
  if (pkField) {
    expectations.push({
      name: 'primary-key-present',
      kind: 'primary_key',
      field: pkField,
      onFailure: 'quarantine_row',
    });
  }
  for (const [propName, sourcePath] of Object.entries(dataSource.properties ?? {})) {
    if (propName === objectType.primaryKey) continue;
    const propDef = objectType.properties?.[propName];
    if (propDef?.required) {
      expectations.push({
        name: `required-${propName}`,
        kind: 'not_null',
        field: sourcePath,
        onFailure: 'quarantine_row',
      });
    }
  }
  return {
    primaryInput: 'raw',
    inputs: [{ alias: 'raw', connectionName }],
    steps,
    expectations,
  };
}

function formatBytes(bytes) {
  if (bytes < 1024) return `${bytes} B`;
  if (bytes < 1024 * 1024) return `${(bytes / 1024).toFixed(1)} KB`;
  return `${(bytes / (1024 * 1024)).toFixed(2)} MB`;
}

function schemaTypeLabel(schema) {
  const rawType = schema?.type;
  const type = Array.isArray(rawType) ? rawType.find((t) => t !== 'null') : rawType;
  return type ?? 'string';
}

function resolveFieldValue(row, path) {
  if (!row || typeof row !== 'object') return undefined;
  if (Object.hasOwn(row, path)) return row[path];
  return path.split('.').reduce((acc, key) => (acc && typeof acc === 'object' ? acc[key] : undefined), row);
}

function formatCell(value) {
  if (value === null || value === undefined) return '—';
  if (typeof value === 'object') return JSON.stringify(value);
  return String(value);
}

export function buildConnectionForm(ctx, { onCreated, submitLabel = '注册数据连接' } = {}) {
  const { element, field, button, select, service, state } = ctx;
  const dataSources = state.model?.dataSources ?? [];

  const nameInput = element('input', { placeholder: '例如：crm-leads-csv' });
  const kindSelect = select(
    [
      ['file_csv', 'file_csv（CSV 文件）'],
      ['file_parquet', 'file_parquet（Parquet 文件）'],
      ['postgres_readonly', 'postgres_readonly（只读 PostgreSQL）'],
      ['http_json', 'http_json（HTTP JSON / NDJSON）'],
    ],
    'file_csv',
  );
  const dsSelect = select(
    [['', '— 不限定目标数据源 —'], ...dataSources.map((d) => [d.apiName, `${d.apiName} (${d.objectType})`])],
    dataSources[0]?.apiName ?? '',
  );
  const syncModeSelect = select(
    [
      ['snapshot', 'snapshot（全量快照）'],
      ['incremental', 'incremental（增量水位）'],
    ],
    'snapshot',
  );
  const watermarkInput = element('input', { placeholder: '例如：updated_at' });
  const watermarkField = field('水位列（增量模式必填）', watermarkInput);
  watermarkField.hidden = true;
  syncModeSelect.addEventListener('change', () => {
    watermarkField.hidden = syncModeSelect.value !== 'incremental';
  });

  // Kind-specific inputs
  const filePathInput = element('input', { placeholder: '允许目录内的文件路径或 upload:<uuid>.csv' });
  const csvDelimiterSelect = select(
    [
      [',', '逗号 (,)'],
      ['\t', '制表符 (Tab)'],
      [';', '分号 (;)'],
      ['|', '竖线 (|)'],
    ],
    ',',
  );
  const csvHasHeader = element('input', { type: 'checkbox', checked: true });

  const pgHost = element('input', { placeholder: '127.0.0.1 或 db.internal' });
  const pgPort = element('input', { type: 'number', value: '5432', min: '1', max: '65535' });
  const pgDb = element('input', { placeholder: 'postgres' });
  const pgSchema = element('input', { value: 'public' });
  const pgMode = select([['table', '按表读取'], ['query', '自定义只读 SELECT 查询']], 'table');
  const pgTable = element('input', { placeholder: '例如：leads' });
  const pgQuery = element('textarea', { rows: '3', placeholder: 'SELECT id, name, status FROM public.leads' });
  const pgSsl = element('input', { type: 'checkbox' });
  const pgSecretRef = element('input', { placeholder: '密钥引用名（必填，如 crm_pg_ro）' });

  const httpUrl = element('input', { placeholder: 'https://api.example.com/v1/items' });
  const httpItemsPath = element('input', { placeholder: '可选，如 data.items（顶层为数组则留空）' });
  const httpAuthHeader = element('input', { value: 'Authorization' });
  const httpAuthPrefix = element('input', { value: 'Bearer ' });
  const httpSecretRef = element('input', { placeholder: '可选，密钥引用名' });

  const configSlot = element('div');
  const errorBox = element('div', { class: 'error', hidden: true });

  const renderKindConfig = () => {
    const kind = kindSelect.value;
    if (kind === 'file_csv') {
      configSlot.replaceChildren(
        field('CSV 文件路径', filePathInput, '须位于允许输入目录内，或使用上传暂存生成的 upload: 引用。'),
        element(
          'div',
          { class: 'form-grid' },
          field('列分隔符', csvDelimiterSelect),
          field('表头设置', element('label', { class: 'check' }, csvHasHeader, '首行为列名表头')),
        ),
      );
    } else if (kind === 'file_parquet') {
      configSlot.replaceChildren(
        field('Parquet 文件路径', filePathInput, '须位于运营商允许的输入目录内。'),
      );
    } else if (kind === 'postgres_readonly') {
      const tableField = field('源表名', pgTable);
      const queryField = field('只读 SELECT 查询（禁止分号与写操作）', pgQuery);
      const syncPgMode = () => {
        tableField.hidden = pgMode.value !== 'table';
        queryField.hidden = pgMode.value !== 'query';
      };
      pgMode.onchange = syncPgMode;
      syncPgMode();
      configSlot.replaceChildren(
        element(
          'div',
          { class: 'form-grid' },
          field('主机地址', pgHost),
          field('端口', pgPort),
          field('数据库名', pgDb),
          field('Schema', pgSchema),
        ),
        field('读取方式', pgMode),
        tableField,
        queryField,
        element(
          'div',
          { class: 'form-grid' },
          field('凭证 Secret Ref（必填）', pgSecretRef),
          field('TLS/SSL', element('label', { class: 'check' }, pgSsl, '启用 SSL 连接')),
        ),
      );
    } else {
      configSlot.replaceChildren(
        field('数据接口 URL（HTTPS）', httpUrl),
        field('数组路径 itemsPath（可选）', httpItemsPath),
        element(
          'div',
          { class: 'form-grid' },
          field('认证 Header', httpAuthHeader),
          field('认证前缀', httpAuthPrefix),
        ),
        field('凭证 Secret Ref（可选）', httpSecretRef),
      );
    }
  };
  kindSelect.addEventListener('change', renderKindConfig);
  renderKindConfig();

  const submit = async () => {
    errorBox.hidden = true;
    const name = nameInput.value.trim();
    if (!name) throw new Error('请输入连接名称');
    const kind = kindSelect.value;
    const payload = {
      name,
      kind,
      syncMode: syncModeSelect.value,
      ...(dsSelect.value ? { datasource: dsSelect.value } : {}),
      ...(syncModeSelect.value === 'incremental' && watermarkInput.value.trim()
        ? { watermarkColumn: watermarkInput.value.trim() }
        : {}),
      config: {},
    };
    if (kind === 'file_csv') {
      const path = filePathInput.value.trim();
      if (!path) throw new Error('请输入 CSV 文件路径');
      payload.config = { path, delimiter: csvDelimiterSelect.value, hasHeader: csvHasHeader.checked, encoding: 'utf8' };
    } else if (kind === 'file_parquet') {
      const path = filePathInput.value.trim();
      if (!path) throw new Error('请输入 Parquet 文件路径');
      payload.config = { path };
    } else if (kind === 'postgres_readonly') {
      if (!pgHost.value.trim() || !pgDb.value.trim()) throw new Error('请填写主机与数据库名');
      if (!pgSecretRef.value.trim()) throw new Error('postgres_readonly 需要指定凭证 Secret Ref');
      payload.secretRef = pgSecretRef.value.trim();
      payload.config = {
        host: pgHost.value.trim(),
        port: Number(pgPort.value) || 5432,
        database: pgDb.value.trim(),
        schema: pgSchema.value.trim() || 'public',
        ssl: pgSsl.checked,
        ...(pgMode.value === 'table'
          ? { table: pgTable.value.trim() }
          : { query: pgQuery.value.trim() }),
      };
    } else {
      if (!httpUrl.value.trim()) throw new Error('请填写 HTTP JSON URL');
      if (httpSecretRef.value.trim()) payload.secretRef = httpSecretRef.value.trim();
      payload.config = {
        url: httpUrl.value.trim(),
        ...(httpItemsPath.value.trim() ? { itemsPath: httpItemsPath.value.trim() } : {}),
        authHeader: httpAuthHeader.value.trim() || 'Authorization',
        authPrefix: httpAuthPrefix.value,
      };
    }
    try {
      const created = await service('register_data_connection', payload);
      await onCreated?.(created);
    } catch (error) {
      errorBox.textContent = error.message;
      errorBox.hidden = false;
      throw error;
    }
  };

  return element(
    'div',
    {},
    errorBox,
    element(
      'div',
      { class: 'form-grid' },
      field('连接名称', nameInput, '允许字母、数字及 . _ : -'),
      field('连接类型', kindSelect),
    ),
    element(
      'div',
      { class: 'form-grid' },
      field('绑定目标数据源（可选）', dsSelect),
      field('同步模式', syncModeSelect),
    ),
    watermarkField,
    configSlot,
    element('div', { class: 'actions' }, button(submitLabel, submit, 'primary')),
  );
}

export function openNewConnectionModal(ctx, { onCreated } = {}) {
  const { modal, notice } = ctx;
  modal(
    '新建数据连接（Data Connection）',
    buildConnectionForm(ctx, {
      submitLabel: '保存数据连接',
      onCreated: async (created) => {
        document.querySelector('#editor')?.close();
        notice(`数据连接「${created.name}」已注册。`);
        await onCreated?.(created);
      },
    }),
  );
}

export function openFdeImportWizard(ctx, hooks = {}) {
  const { element, field, button, surface, table, empty, notice, modal, select, service, state, openObjects, handleAuthExpired } = ctx;
  const existingConnections = [...(hooks.connections ?? [])];
  const existingPipelines = [...(hooks.pipelines ?? [])];
  const dataSources = state.model?.dataSources ?? [];
  const objectTypesByName = new Map((state.model?.objectTypes ?? []).map((t) => [t.apiName, t]));

  const initialUpload = hooks.initialStagedUpload ?? null;
  const wizard = {
    step: initialUpload && dataSources.length ? 2 : 1,
    sourceMode: 'upload', // 'upload' | 'connection'
    // Upload state
    uploadDelimiter: initialUpload?.delimiter ?? ',',
    uploadHasHeader: initialUpload?.hasHeader ?? true,
    stagedUpload: initialUpload, // StagedUploadResult
    uploadError: null,
    uploading: false,
    // Existing connection state
    selectedConnectionName: existingConnections[0]?.name ?? '',
    showInlineNewConnection: false,
    probedConnection: null, // { connection, schema, rowCount, sampleRows }
    probeError: null,
    // Step 2 mapping state
    targetDatasourceName: dataSources[0]?.apiName ?? '',
    mappings: {},
    deduplicateByPk: true,
    trim: true,
    unicodeNfc: true,
    mappingAutoInitializedFor: null,
    // Step 3 preview state
    previewLoading: false,
    previewResult: null,
    previewError: null,
    // Step 4 import state
    connectionNameInput: '',
    createdConnection: null, // { name, datasource, uploadPath, record }
    pipelineNameInput: '',
    pipelineVersionInput: '1.0.0',
    enableSchedule: false,
    scheduleIntervalSeconds: 300,
    scheduleMode: 'full',
    importing: false,
    importProgress: [],
    importError: null,
    receipt: null, // { connection, snapshot, pipeline, build, schedule }
  };

  let pollTimer = null;
  let pollInFlight = false;
  const stopPolling = () => {
    if (pollTimer !== null) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
    pollInFlight = false;
  };
  const editorDialog = document.querySelector('#editor');
  const onDialogClose = () => {
    stopPolling();
    editorDialog?.removeEventListener('close', onDialogClose);
  };
  editorDialog?.addEventListener('close', onDialogClose);

  const root = element('div', { class: 'fde-wizard' });

  const activeSourceMeta = () => {
    if (wizard.sourceMode === 'upload') {
      if (!wizard.stagedUpload) return null;
      return {
        kind: 'upload',
        label: wizard.stagedUpload.filename ?? wizard.stagedUpload.path,
        columns: wizard.stagedUpload.schema?.columns ?? [],
        rowCount: wizard.stagedUpload.rowCount,
        sampleRows: wizard.stagedUpload.sampleRows ?? [],
        sourceId: `upload:${wizard.stagedUpload.uploadId}`,
      };
    }
    if (!wizard.probedConnection) return null;
    return {
      kind: 'connection',
      label: wizard.probedConnection.connection.name,
      columns: wizard.probedConnection.schema?.columns ?? [],
      rowCount: wizard.probedConnection.rowCount,
      sampleRows: wizard.probedConnection.sampleRows ?? [],
      sourceId: `conn:${wizard.probedConnection.connection.name}`,
    };
  };

  const selectedDataSource = () => dataSources.find((d) => d.apiName === wizard.targetDatasourceName) ?? null;
  const selectedObjectType = () => {
    const ds = selectedDataSource();
    return ds ? objectTypesByName.get(ds.objectType) ?? null : null;
  };

  const ensureMappingsInitialized = (force = false) => {
    const src = activeSourceMeta();
    const ds = selectedDataSource();
    const objType = selectedObjectType();
    if (!src || !ds || !objType) return;
    const key = `${src.sourceId}|${ds.apiName}`;
    if (!force && wizard.mappingAutoInitializedFor === key) return;
    wizard.mappings = autoMatchColumns(src.columns, ds, objType);
    wizard.mappingAutoInitializedFor = key;
  };

  const ensureStep4Defaults = () => {
    const ds = selectedDataSource();
    const dsSlug = sanitizeSlug(ds?.apiName ?? 'data', 'data');
    if (wizard.sourceMode === 'upload' && wizard.stagedUpload) {
      const fileSlug = sanitizeSlug(wizard.stagedUpload.filename ?? dsSlug, dsSlug);
      if (!wizard.connectionNameInput) {
        wizard.connectionNameInput = `upload-${fileSlug}-${wizard.stagedUpload.uploadId.slice(0, 6)}`;
      }
      if (!wizard.pipelineNameInput) {
        wizard.pipelineNameInput = `import-${dsSlug}`;
      }
    } else if (wizard.probedConnection) {
      wizard.connectionNameInput = wizard.probedConnection.connection.name;
      if (!wizard.pipelineNameInput) {
        wizard.pipelineNameInput = `import-${dsSlug}`;
      }
    }
    wizard.pipelineVersionInput = suggestNextPipelineVersion(wizard.pipelineNameInput, existingPipelines);
  };

  const uploadFileToStaging = async (file) => {
    if (!file) return;
    wizard.uploading = true;
    wizard.uploadError = null;
    renderWizard();
    try {
      const bytes = await file.arrayBuffer();
      const params = new URLSearchParams({ ontology: state.ontology });
      if (state.organization) params.set('organization', state.organization);
      const authKey = state.authKey ? state.authKey() : state.token;
      const authHdrs = state.authHeaders ? state.authHeaders('POST') : (state.token ? { Authorization: 'Bearer ' + state.token } : {});
      const response = await fetch(`/ontology/pipeline-uploads?${params.toString()}`, {
        method: 'POST',
        credentials: 'same-origin',
        headers: {
          ...authHdrs,
          'Content-Type': 'application/octet-stream',
          'x-upload-filename': encodeURIComponent(file.name),
          'x-upload-format': 'auto',
          'x-upload-delimiter': encodeURIComponent(wizard.uploadDelimiter),
          'x-upload-has-header': String(wizard.uploadHasHeader),
        },
        body: bytes,
      });
      const body = await response.json().catch(() => ({ error: '上传响应无法解析' }));
      if (!response.ok) {
        if (response.status === 401) {
          handleAuthExpired?.(authKey);
        }
        throw new Error(body.error || `上传失败（HTTP ${response.status}）`);
      }
      wizard.stagedUpload = body;
      wizard.uploadError = null;
      wizard.connectionNameInput = '';
      wizard.createdConnection = null;
      wizard.mappingAutoInitializedFor = null;
      wizard.previewResult = null;
    } catch (error) {
      wizard.stagedUpload = null;
      wizard.uploadError = error.message;
    } finally {
      wizard.uploading = false;
      renderWizard();
    }
  };

  const probeSelectedConnection = async () => {
    if (!wizard.selectedConnectionName) {
      wizard.probeError = '请先选择一个数据连接';
      renderWizard();
      return;
    }
    wizard.probeError = null;
    try {
      const probed = await service('probe_data_connection', { connectionName: wizard.selectedConnectionName });
      wizard.probedConnection = probed;
      wizard.mappingAutoInitializedFor = null;
      wizard.previewResult = null;
      if (probed.connection?.datasource && dataSources.some((d) => d.apiName === probed.connection.datasource)) {
        wizard.targetDatasourceName = probed.connection.datasource;
      }
    } catch (error) {
      wizard.probedConnection = null;
      wizard.probeError = error.message;
    }
    renderWizard();
  };

  const buildDraftPreviewRequest = () => {
    const ds = selectedDataSource();
    const objType = selectedObjectType();
    const connectionName = wizard.sourceMode === 'upload'
      ? (wizard.connectionNameInput || 'staged-upload')
      : wizard.probedConnection?.connection?.name;
    const definition = buildImportPipelineDefinition({
      connectionName,
      dataSource: ds,
      objectType: objType,
      mappings: wizard.mappings,
      deduplicateByPk: wizard.deduplicateByPk,
      trim: wizard.trim,
      unicodeNfc: wizard.unicodeNfc,
    });
    const draftInputs = wizard.sourceMode === 'upload'
      ? {
          raw: {
            kind: 'staged_upload',
            path: wizard.stagedUpload.path,
            delimiter: wizard.stagedUpload.delimiter ?? ',',
            hasHeader: wizard.stagedUpload.hasHeader ?? true,
          },
        }
      : {
          raw: {
            kind: 'connection',
            connectionName: wizard.probedConnection.connection.name,
          },
        };
    return {
      targetDatasource: ds.apiName,
      definition,
      draftInputs,
      sampleLimit: 20,
    };
  };

  const runDryRunPreview = async () => {
    wizard.previewLoading = true;
    wizard.previewError = null;
    renderWizard();
    try {
      const payload = buildDraftPreviewRequest();
      wizard.previewResult = await service('preview_pipeline', payload);
    } catch (error) {
      wizard.previewResult = null;
      wizard.previewError = error.message;
    } finally {
      wizard.previewLoading = false;
      renderWizard();
    }
  };

  const startReceiptPolling = (buildId) => {
    stopPolling();
    pollTimer = setInterval(async () => {
      if (pollInFlight) return;
      if (!editorDialog?.open || !wizard.receipt || wizard.receipt.build.id !== buildId) {
        stopPolling();
        return;
      }
      if (wizard.receipt.build.visibility?.state !== 'waiting') {
        stopPolling();
        return;
      }
      pollInFlight = true;
      try {
        const refreshed = await service('get_pipeline_build', { buildId });
        if (!wizard.receipt || wizard.receipt.build.id !== buildId) {
          stopPolling();
          return;
        }
        const prev = wizard.receipt.build;
        const changed =
          prev.visibility?.state !== refreshed.visibility?.state ||
          JSON.stringify(prev.visibility?.retryableTransactionIds ?? []) !==
            JSON.stringify(refreshed.visibility?.retryableTransactionIds ?? []);
        wizard.receipt.build = refreshed;
        if (changed) renderWizard();
        if (refreshed.visibility?.state !== 'waiting') {
          stopPolling();
        }
      } catch {
        stopPolling();
      } finally {
        pollInFlight = false;
      }
    }, 500);
  };

  const executeOneClickImport = async () => {
    const ds = selectedDataSource();
    const objType = selectedObjectType();
    const connName = wizard.connectionNameInput.trim();
    const pipeName = wizard.pipelineNameInput.trim();
    const pipeVersion = wizard.pipelineVersionInput.trim() || '1.0.0';
    if (!connName) {
      wizard.importError = '请输入数据连接名称';
      renderWizard();
      return;
    }
    if (!pipeName) {
      wizard.importError = '请输入管道名称';
      renderWizard();
      return;
    }
    wizard.importing = true;
    wizard.importError = null;
    wizard.importProgress = [];
    renderWizard();

    const stepLog = (label, stateText) => {
      const existing = wizard.importProgress.find((item) => item.label === label);
      if (existing) existing.state = stateText;
      else wizard.importProgress.push({ label, state: stateText });
      renderWizard();
    };

    try {
      let connection;
      stepLog('1. 注册 / 确认数据连接', '进行中…');
      if (wizard.sourceMode === 'upload') {
        const reusable = wizard.createdConnection
          && wizard.createdConnection.name === connName
          && wizard.createdConnection.datasource === ds.apiName
          && wizard.createdConnection.uploadPath === wizard.stagedUpload.path;
        if (reusable) {
          connection = wizard.createdConnection.record;
        } else {
          connection = await service('register_data_connection', {
            name: connName,
            kind: 'file_csv',
            datasource: ds.apiName,
            syncMode: 'snapshot',
            config: {
              path: wizard.stagedUpload.path,
              delimiter: wizard.stagedUpload.delimiter ?? ',',
              hasHeader: wizard.stagedUpload.hasHeader ?? true,
              encoding: 'utf8',
            },
          });
          wizard.createdConnection = {
            name: connName,
            datasource: ds.apiName,
            uploadPath: wizard.stagedUpload.path,
            record: connection,
          };
        }
      } else {
        connection = wizard.probedConnection.connection;
      }
      stepLog('1. 注册 / 确认数据连接', `完成（${connection.name}）`);

      stepLog('2. 抓取不可变输入快照', '进行中…');
      const snapshot = await service('capture_input_snapshot', {
        connectionName: connection.name,
      });
      stepLog('2. 抓取不可变输入快照', `完成（${snapshot.rowCount} 行 · ${snapshot.id.slice(0, 8)}）`);

      stepLog('3. 注册数据管道定义', '进行中…');
      const definition = buildImportPipelineDefinition({
        connectionName: connection.name,
        dataSource: ds,
        objectType: objType,
        mappings: wizard.mappings,
        deduplicateByPk: wizard.deduplicateByPk,
        trim: wizard.trim,
        unicodeNfc: wizard.unicodeNfc,
      });
      const pipeline = await service('register_pipeline', {
        name: pipeName,
        version: pipeVersion,
        targetDatasource: ds.apiName,
        definition,
      });
      stepLog('3. 注册数据管道定义', `完成（${pipeline.name}@${pipeline.version}）`);

      stepLog('4. 执行管道构建与索引提交', '进行中…');
      const build = await service('run_pipeline', {
        pipelineId: pipeline.id,
        inputSnapshots: { raw: snapshot.id },
        mode: 'full',
      });
      stepLog('4. 执行管道构建与索引提交', `完成（产出 ${build.emittedRows} · 隔离 ${build.quarantinedRows}）`);

      let schedule = null;
      if (wizard.enableSchedule) {
        stepLog('5. 配置定时同步排程', '进行中…');
        schedule = await service('configure_pipeline_sync_schedule', {
          pipelineId: pipeline.id,
          intervalSeconds: Math.max(10, Number(wizard.scheduleIntervalSeconds) || 300),
          mode: wizard.scheduleMode,
          enabled: true,
          startImmediately: false,
        });
        stepLog('5. 配置定时同步排程', `已启用（每 ${schedule.intervalSeconds}s）`);
      }

      // Immediately refresh build once to catch fast local indexers
      let latestBuild = build;
      try {
        latestBuild = await service('get_pipeline_build', { buildId: build.id });
      } catch {
        // keep initial build
      }

      wizard.receipt = { connection, snapshot, pipeline, build: latestBuild, schedule, objectType: objType.apiName };
      notice(`导入完成：产出 ${latestBuild.emittedRows} 行，隔离 ${latestBuild.quarantinedRows} 行。`);
      if (latestBuild.visibility?.state === 'waiting') {
        startReceiptPolling(latestBuild.id);
      }
      await hooks.onComplete?.();
    } catch (error) {
      wizard.importError = error.message;
    } finally {
      wizard.importing = false;
      renderWizard();
    }
  };

  const renderSamplePreview = (meta) => {
    const cols = meta.columns ?? [];
    const sampleRows = (meta.sampleRows ?? []).slice(0, 10);
    return element(
      'div',
      { class: 'section' },
      element(
        'div',
        { class: 'wizard-meta-bar' },
        element('span', { class: 'badge matched' }, `已探测 ${cols.length} 列`),
        element('span', { class: 'badge' }, `共 ${meta.rowCount} 行`),
        wizard.sourceMode === 'upload' && wizard.stagedUpload
          ? [
              element('span', { class: 'badge' }, `格式：${wizard.stagedUpload.detectedFormat.toUpperCase()}`),
              element('span', { class: 'badge' }, formatBytes(wizard.stagedUpload.byteLength)),
            ]
          : null,
      ),
      element(
        'details',
        { open: true, class: 'wizard-details' },
        element('summary', {}, `源列与样本预览（前 ${sampleRows.length} 行）`),
        cols.length && sampleRows.length
          ? table(
              cols.map((c) => `${c.name} (${c.type})`),
              sampleRows.map((row) => cols.map((c) => formatCell(row[c.name]))),
            )
          : cols.length
            ? table(
                ['列名', '推断类型', '可空'],
                cols.map((c) => [c.name, c.type, c.nullable ? '是' : '否']),
              )
            : empty('未检测到可用列。'),
      ),
    );
  };

  const renderStep1 = () => {
    const tabBar = element(
      'div',
      { class: 'tabs' },
      element(
        'button',
        {
          class: wizard.sourceMode === 'upload' ? 'active' : '',
          onclick: () => {
            wizard.sourceMode = 'upload';
            renderWizard();
          },
        },
        '直接上传文件（CSV / JSON / NDJSON）',
      ),
      element(
        'button',
        {
          class: wizard.sourceMode === 'connection' ? 'active' : '',
          onclick: () => {
            wizard.sourceMode = 'connection';
            renderWizard();
          },
        },
        '选择已有连接 / 现场新建',
      ),
    );

    const body = element('div');
    if (wizard.sourceMode === 'upload') {
      const fileInput = element('input', {
        type: 'file',
        id: 'fde-wizard-file-input',
        accept: '.csv,.tsv,.json,.ndjson,.jsonl,text/csv,application/json',
        class: 'dropzone-input',
      });
      fileInput.addEventListener('change', () => {
        const file = fileInput.files?.[0];
        if (file) void uploadFileToStaging(file);
      });

      const dropzone = element(
        'label',
        { class: 'dropzone', for: 'fde-wizard-file-input' },
        element('strong', {}, wizard.uploading ? '正在上传并解析文件…' : '拖拽 CSV / JSON / NDJSON 文件到此处，或点击选择文件'),
        element('span', { class: 'subtle' }, '支持 UTF-8 / UTF-8 BOM，最大 10 MB，暂存于当前作用域受控目录，绝不暴露服务器路径'),
        fileInput,
      );
      dropzone.addEventListener('dragover', (e) => {
        e.preventDefault();
        dropzone.classList.add('dragover');
      });
      dropzone.addEventListener('dragleave', () => dropzone.classList.remove('dragover'));
      dropzone.addEventListener('drop', (e) => {
        e.preventDefault();
        dropzone.classList.remove('dragover');
        const file = e.dataTransfer?.files?.[0];
        if (file) void uploadFileToStaging(file);
      });

      const delimSelect = select(
        [
          [',', '逗号 (,)'],
          ['\t', '制表符 (Tab)'],
          [';', '分号 (;)'],
          ['|', '竖线 (|)'],
        ],
        wizard.uploadDelimiter,
        (val) => {
          wizard.uploadDelimiter = val;
        },
      );
      const headerCheck = element('input', { type: 'checkbox', checked: wizard.uploadHasHeader });
      headerCheck.addEventListener('change', () => {
        wizard.uploadHasHeader = headerCheck.checked;
      });

      body.append(
        dropzone,
        element(
          'div',
          { class: 'form-grid' },
          field('CSV 分隔符（仅 CSV 生效）', delimSelect),
          field('CSV 表头选项', element('label', { class: 'check' }, headerCheck, '首行为列名表头')),
        ),
        wizard.uploadError && element('div', { class: 'error' }, wizard.uploadError),
      );
      const meta = activeSourceMeta();
      if (meta) body.append(renderSamplePreview(meta));
    } else {
      const connSelect = select(
        existingConnections.length
          ? existingConnections.map((c) => [c.name, `${c.name} (${c.kind}${c.datasource ? ' · ' + c.datasource : ''})`])
          : [['', '暂无已有数据连接']],
        wizard.selectedConnectionName,
        (val) => {
          wizard.selectedConnectionName = val;
          wizard.probedConnection = null;
          wizard.probeError = null;
          renderWizard();
        },
      );
      body.append(
        element(
          'div',
          { class: 'toolbar' },
          connSelect,
          button('探测 Schema', probeSelectedConnection, 'primary'),
          button(wizard.showInlineNewConnection ? '收起新建表单' : '现场新建连接', () => {
            wizard.showInlineNewConnection = !wizard.showInlineNewConnection;
            renderWizard();
          }),
        ),
        wizard.showInlineNewConnection &&
          surface(
            element(
              'div',
              { class: 'detail' },
              element('h3', {}, '现场注册新数据连接'),
              buildConnectionForm(ctx, {
                submitLabel: '创建并选中连接',
                onCreated: async (created) => {
                  const idx = existingConnections.findIndex((c) => c.name === created.name);
                  if (idx >= 0) existingConnections[idx] = created;
                  else existingConnections.push(created);
                  wizard.selectedConnectionName = created.name;
                  wizard.showInlineNewConnection = false;
                  notice(`连接「${created.name}」已创建，正在探测 Schema…`);
                  await probeSelectedConnection();
                },
              }),
            ),
          ),
        wizard.probeError && element('div', { class: 'error' }, wizard.probeError),
      );
      const meta = activeSourceMeta();
      if (meta) body.append(renderSamplePreview(meta));
    }

    const ready = Boolean(activeSourceMeta()?.columns?.length);
    const nextBtn = button(
      '下一步：映射目标对象',
      () => {
        ensureMappingsInitialized(false);
        wizard.step = 2;
        renderWizard();
      },
      'primary',
    );
    if (!ready) nextBtn.disabled = true;

    return element(
      'div',
      {},
      tabBar,
      body,
      element('div', { class: 'wizard-footer' }, element('span', { class: 'spacer' }), nextBtn),
    );
  };

  const renderStep2 = () => {
    const src = activeSourceMeta();
    if (!dataSources.length) {
      return element(
        'div',
        {},
        element(
          'div',
          { class: 'error' },
          '当前本体尚未定义任何目标 DataSource。请先前往「本体建模」为目标 ObjectType 添加并发布一个 DataSource 后，再执行数据导入。',
        ),
        element(
          'div',
          { class: 'wizard-footer' },
          button('上一步', () => {
            wizard.step = 1;
            renderWizard();
          }),
        ),
      );
    }

    ensureMappingsInitialized(false);
    const ds = selectedDataSource();
    const objType = selectedObjectType();
    const sourceColOptions = [
      ['', '— 不映射 —'],
      ...(src?.columns ?? []).map((c) => [c.name, `${c.name} (${c.type})`]),
    ];

    const dsPicker = select(
      dataSources.map((d) => {
        const ot = objectTypesByName.get(d.objectType);
        const pk = ot?.primaryKey ?? 'id';
        return [d.apiName, `${d.apiName} → ${ot?.displayName ?? d.objectType} (${d.objectType}) · 主键: ${pk}`];
      }),
      wizard.targetDatasourceName,
      (val) => {
        wizard.targetDatasourceName = val;
        wizard.mappingAutoInitializedFor = null;
        wizard.previewResult = null;
        wizard.pipelineNameInput = '';
        ensureMappingsInitialized(true);
        renderWizard();
      },
    );

    const propEntries = Object.entries(ds?.properties ?? {});
    const requiredCount = propEntries.filter(([p]) => objType?.properties?.[p]?.required).length;
    const optionalCount = propEntries.length - requiredCount;

    const pkConfigured = () => {
      const pkEntry = objType ? wizard.mappings[objType.primaryKey] : null;
      return Boolean(pkEntry?.sourceField || pkEntry?.defaultText);
    };
    const pkWarn = element(
      'div',
      { class: 'error', hidden: pkConfigured() },
      `请先为主键字段「${objType?.primaryKey}」选择对应的源列（或设置默认值）。`,
    );

    const nextBtn = button(
      '下一步：试跑预览',
      async () => {
        wizard.step = 3;
        await runDryRunPreview();
      },
      'primary',
    );
    nextBtn.disabled = !pkConfigured();

    const syncPkReady = () => {
      const ok = pkConfigured();
      nextBtn.disabled = !ok;
      pkWarn.hidden = ok;
    };

    const mappingRows = propEntries.map(([propName, sourcePath]) => {
      const propDef = objType?.properties?.[propName];
      const isPk = objType?.primaryKey === propName;
      const isReq = Boolean(propDef?.required);
      const current = wizard.mappings[propName] ?? {
        propName,
        targetField: sourcePath,
        sourceField: '',
        defaultText: '',
      };
      wizard.mappings[propName] = current;

      const statusBadge = element('span', { class: 'badge' });
      const syncBadge = () => {
        if (current.sourceField) {
          statusBadge.className = 'badge matched';
          statusBadge.textContent = '已匹配';
        } else if (current.defaultText) {
          statusBadge.className = 'badge warning';
          statusBadge.textContent = '默认值';
        } else {
          statusBadge.className = 'badge unmapped';
          statusBadge.textContent = '未映射';
        }
      };
      syncBadge();

      const colSelect = select(sourceColOptions, current.sourceField ?? '', (val) => {
        current.sourceField = val;
        wizard.previewResult = null;
        syncBadge();
        syncPkReady();
      });
      colSelect.setAttribute('aria-label', `映射源列 ${propName}`);

      const defaultInput = element('input', {
        value: current.defaultText ?? '',
        placeholder: isReq ? '缺失时默认值（可选）' : '可选默认值',
        'aria-label': `静态默认值 ${propName}`,
      });
      defaultInput.addEventListener('input', () => {
        current.defaultText = defaultInput.value;
        wizard.previewResult = null;
        syncBadge();
        syncPkReady();
      });

      return [
        element(
          'div',
          { class: 'mapping-prop-cell' },
          element('strong', {}, propName),
          element('span', { class: 'subtle' }, ` (${schemaTypeLabel(propDef?.schema)})`),
          element(
            'div',
            { class: 'actions-row' },
            isPk ? element('span', { class: 'badge primary-key' }, '主键') : null,
            isReq ? element('span', { class: 'badge required' }, '必填') : element('span', { class: 'badge' }, '可选'),
            sourcePath !== propName ? element('span', { class: 'subtle code' }, `→ ${sourcePath}`) : null,
          ),
        ),
        statusBadge,
        colSelect,
        defaultInput,
      ];
    });

    const dedupCheck = element('input', { type: 'checkbox', checked: wizard.deduplicateByPk });
    dedupCheck.addEventListener('change', () => {
      wizard.deduplicateByPk = dedupCheck.checked;
      wizard.previewResult = null;
    });
    const trimCheck = element('input', { type: 'checkbox', checked: wizard.trim });
    trimCheck.addEventListener('change', () => {
      wizard.trim = trimCheck.checked;
      wizard.previewResult = null;
    });
    const nfcCheck = element('input', { type: 'checkbox', checked: wizard.unicodeNfc });
    nfcCheck.addEventListener('change', () => {
      wizard.unicodeNfc = nfcCheck.checked;
      wizard.previewResult = null;
    });

    return element(
      'div',
      {},
      field('目标数据源（DataSource）', dsPicker),
      element(
        'div',
        { class: 'wizard-meta-bar' },
        element('span', { class: 'badge' }, `目标对象：${objType?.displayName ?? ds?.objectType}`),
        element('span', { class: 'badge primary-key' }, `主键：${objType?.primaryKey ?? '-'}`),
        element('span', { class: 'badge required' }, `必填属性：${requiredCount}`),
        element('span', { class: 'badge' }, `可选属性：${optionalCount}`),
        element('span', { class: 'spacer' }),
        button('重新自动匹配', () => {
          ensureMappingsInitialized(true);
          renderWizard();
        }),
      ),
      pkWarn,
      surface(table(['目标属性', '状态', '对应源列', '静态默认值（缺失时）'], mappingRows)),
      element(
        'div',
        { class: 'wizard-options' },
        element('label', { class: 'check' }, dedupCheck, `按主键（${objType?.primaryKey}）自动去重合并`),
        element('label', { class: 'check' }, trimCheck, '去除文本首尾空白（trim）'),
        element('label', { class: 'check' }, nfcCheck, 'Unicode NFC 规范化（unicodeNfc）'),
      ),
      element(
        'div',
        { class: 'wizard-footer' },
        button('上一步', () => {
          wizard.step = 1;
          renderWizard();
        }),
        element('span', { class: 'spacer' }),
        nextBtn,
      ),
    );
  };

  const renderStep3 = () => {
    const ds = selectedDataSource();
    const propEntries = Object.entries(ds?.properties ?? {});
    const p = wizard.previewResult;

    const content = element('div');
    if (wizard.previewLoading) {
      content.append(element('div', { class: 'spinner' }, '正在试跑管道（Dry-Run Preview）…'));
    } else if (wizard.previewError) {
      content.append(
        element('div', { class: 'error' }, `试跑预览失败：${wizard.previewError}`),
        element('div', { class: 'actions' }, button('重试试跑', runDryRunPreview)),
      );
    } else if (p) {
      content.append(
        element(
          'div',
          { class: 'wizard-stats' },
          element('div', { class: 'stat-card' }, element('small', {}, '输入行'), element('strong', {}, String(p.inputRows))),
          element('div', { class: 'stat-card ok' }, element('small', {}, '产出行'), element('strong', {}, String(p.emittedRows))),
          element('div', { class: 'stat-card' }, element('small', {}, '去重合并'), element('strong', {}, String(p.mergedRows))),
          element(
            'div',
            { class: `stat-card ${p.quarantinedRows > 0 ? 'warn' : ''}` },
            element('small', {}, '隔离行'),
            element('strong', {}, String(p.quarantinedRows)),
          ),
        ),
      );
      if (p.aborted) {
        content.append(element('div', { class: 'error' }, '数据质量期望触发了中止（aborted），请调整映射或源数据后重新试跑。'));
      }
      content.append(
        element(
          'div',
          { class: 'section' },
          element('h3', {}, `转换后对象预览（前 ${(p.sampleEmitted ?? []).length} 条）`),
          surface(
            (p.sampleEmitted ?? []).length
              ? table(
                  propEntries.map(([propName]) => propName),
                  p.sampleEmitted.map((row) =>
                    propEntries.map(([, sourcePath]) => formatCell(resolveFieldValue(row, sourcePath))),
                  ),
                )
              : empty('本次试跑没有可产出的有效对象。'),
          ),
        ),
      );
      if ((p.sampleQuarantined ?? []).length > 0) {
        content.append(
          element(
            'div',
            { class: 'section' },
            element('h3', {}, `隔离行预览（共 ${p.quarantinedRows} 行被隔离，不会阻塞有效行入库）`),
            surface(
              table(
                ['行定位', '错误码', '原因详情', '原始行数据'],
                p.sampleQuarantined.map((q) => [
                  q.rowLocator,
                  element('span', { class: 'badge failed' }, q.reasonCode),
                  q.reasonDetail,
                  element('span', { class: 'code' }, JSON.stringify(q.rawRow)),
                ]),
              ),
            ),
          ),
        );
      }
    }

    const nextBtn = button(
      '下一步：配置并落地导入',
      () => {
        ensureStep4Defaults();
        wizard.step = 4;
        renderWizard();
      },
      'primary',
    );
    if (!p || wizard.previewLoading || p.aborted) nextBtn.disabled = true;

    return element(
      'div',
      {},
      content,
      element(
        'div',
        { class: 'wizard-footer' },
        button('上一步：调整映射', () => {
          wizard.step = 2;
          renderWizard();
        }),
        button('重新试跑', runDryRunPreview),
        element('span', { class: 'spacer' }),
        nextBtn,
      ),
    );
  };

  const renderStep4 = () => {
    if (wizard.receipt) {
      const { connection, snapshot, pipeline, build, schedule, objectType } = wizard.receipt;
      const retryIds = build.visibility?.retryableTransactionIds ?? [];
      return element(
        'div',
        {},
        element(
          'div',
          { class: 'wizard-receipt-banner' },
          element('strong', {}, '导入已落地执行'),
          element('span', { class: 'badge matched' }, `索引状态：${syncStateLabel(build.visibility?.state)}`),
        ),
        element(
          'div',
          { class: 'wizard-stats' },
          element('div', { class: 'stat-card' }, element('small', {}, '输入行'), element('strong', {}, String(build.inputRows))),
          element('div', { class: 'stat-card ok' }, element('small', {}, '已产出'), element('strong', {}, String(build.emittedRows))),
          element('div', { class: 'stat-card' }, element('small', {}, '去重合并'), element('strong', {}, String(build.mergedRows))),
          element(
            'div',
            { class: `stat-card ${build.quarantinedRows > 0 ? 'warn' : ''}` },
            element('small', {}, '隔离行'),
            element('strong', {}, String(build.quarantinedRows)),
          ),
        ),
        surface(
          element(
            'div',
            { class: 'detail' },
            element('dl', {},
              element('div', { class: 'property' }, element('dt', {}, '数据连接'), element('dd', {}, connection.name)),
              element('div', { class: 'property' }, element('dt', {}, '输入快照'), element('dd', { class: 'code' }, snapshot.id)),
              element('div', { class: 'property' }, element('dt', {}, '数据管道'), element('dd', {}, `${pipeline.name}@${pipeline.version}`)),
              element('div', { class: 'property' }, element('dt', {}, '构建 ID'), element('dd', { class: 'code' }, build.id)),
              schedule
                ? element('div', { class: 'property' }, element('dt', {}, '同步排程'), element('dd', {}, `已启用 · 每 ${schedule.intervalSeconds}s (${schedule.mode})`))
                : null,
            ),
          ),
        ),
        element(
          'div',
          { class: 'wizard-footer' },
          build.quarantinedRows > 0 && hooks.openQuarantineModal
            ? button(
                `处理隔离行 (${build.quarantinedRows})`,
                async () => {
                  stopPolling();
                  await hooks.openQuarantineModal(build);
                },
              )
            : null,
          ...retryIds.map((txId) =>
            button(retryIds.length === 1 ? '重试索引' : `重试索引 ${txId.slice(0, 8)}`, async () => {
              if (hooks.retryFailedIndex) {
                await hooks.retryFailedIndex(txId);
              } else {
                await service('retry_index', { id: txId });
              }
              wizard.receipt.build = await service('get_pipeline_build', { buildId: build.id });
              renderWizard();
              startReceiptPolling(build.id);
            }),
          ),
          element('span', { class: 'spacer' }),
          button('完成并返回管道列表', async () => {
            stopPolling();
            editorDialog?.close();
            await hooks.onComplete?.();
          }),
          openObjects
            ? button(
                '前往对象探索',
                () => {
                  stopPolling();
                  editorDialog?.close();
                  openObjects(objectType);
                },
                'primary',
              )
            : null,
        ),
      );
    }

    const connInput = element('input', {
      value: wizard.connectionNameInput,
      disabled: wizard.sourceMode !== 'upload',
      placeholder: '例如：upload-leads',
    });
    connInput.addEventListener('input', () => {
      wizard.connectionNameInput = connInput.value;
    });

    const pipeNameInput = element('input', {
      value: wizard.pipelineNameInput,
      placeholder: '例如：import-leadfeed',
    });
    pipeNameInput.addEventListener('input', () => {
      wizard.pipelineNameInput = pipeNameInput.value;
      const suggested = suggestNextPipelineVersion(wizard.pipelineNameInput.trim(), existingPipelines);
      wizard.pipelineVersionInput = suggested;
      versionInput.value = suggested;
    });

    const versionInput = element('input', {
      value: wizard.pipelineVersionInput,
      placeholder: '1.0.0',
    });
    versionInput.addEventListener('input', () => {
      wizard.pipelineVersionInput = versionInput.value;
    });

    const schedCheck = element('input', { type: 'checkbox', checked: wizard.enableSchedule });
    const intervalInput = element('input', {
      type: 'number',
      min: '10',
      value: String(wizard.scheduleIntervalSeconds),
    });
    intervalInput.addEventListener('input', () => {
      wizard.scheduleIntervalSeconds = Number(intervalInput.value) || 300;
    });
    const modeSelect = select(
      [
        ['full', 'full（全量）'],
        ['incremental', 'incremental（增量）'],
      ],
      wizard.scheduleMode,
      (val) => {
        wizard.scheduleMode = val;
      },
    );
    const schedPanel = element(
      'div',
      { class: 'form-grid', hidden: !wizard.enableSchedule },
      field('同步间隔（秒，>= 10）', intervalInput),
      field('排程同步模式', modeSelect),
    );
    schedCheck.addEventListener('change', () => {
      wizard.enableSchedule = schedCheck.checked;
      schedPanel.hidden = !wizard.enableSchedule;
    });

    const confirmBtn = button(wizard.importing ? '正在导入…' : '确认并导入', executeOneClickImport, 'primary');
    if (wizard.importing) confirmBtn.disabled = true;

    return element(
      'div',
      {},
      element(
        'div',
        { class: 'form-grid' },
        field('数据连接名称', connInput, wizard.sourceMode === 'upload' ? '自动注册为受控 file_csv 数据连接。' : '复用已选定的数据连接。'),
        field('目标数据源', element('input', { value: wizard.targetDatasourceName, disabled: true })),
      ),
      element(
        'div',
        { class: 'form-grid' },
        field('管道名称', pipeNameInput, '允许字母、数字及 . _ : -'),
        field('管道版本（SemVer）', versionInput, '若同名管道已存在会自动递增补丁号。'),
      ),
      field('自动同步排程（可选）', element('label', { class: 'check' }, schedCheck, '导入成功后自动开启定时同步排程')),
      schedPanel,
      wizard.importError && element('div', { class: 'error' }, wizard.importError),
      wizard.importProgress.length > 0 &&
        element(
          'div',
          { class: 'wizard-progress' },
          wizard.importProgress.map((item) =>
            element('div', { class: 'wizard-progress-row' }, element('span', {}, item.label), element('span', { class: 'subtle' }, item.state)),
          ),
        ),
      element(
        'div',
        { class: 'wizard-footer' },
        button('上一步', () => {
          wizard.step = 3;
          renderWizard();
        }),
        element('span', { class: 'spacer' }),
        confirmBtn,
      ),
    );
  };

  const renderWizard = () => {
    const steps = [
      [1, '1. 选择或上传数据源'],
      [2, '2. 目标对象与字段映射'],
      [3, '3. 试跑预览'],
      [4, '4. 一键落地导入'],
    ];
    const stepper = element(
      'div',
      { class: 'wizard-stepper', role: 'list' },
      steps.map(([num, label]) =>
        element(
          'div',
          {
            role: 'listitem',
            class: `wizard-step ${wizard.step === num ? 'active' : wizard.step > num ? 'done' : ''}`,
          },
          label,
        ),
      ),
    );
    const body =
      wizard.step === 1
        ? renderStep1()
        : wizard.step === 2
          ? renderStep2()
          : wizard.step === 3
            ? renderStep3()
            : renderStep4();
    root.replaceChildren(stepper, body);
  };

  if (initialUpload && wizard.step === 2) {
    ensureMappingsInitialized();
  }
  renderWizard();
  modal('一键导入数据（FDE 向导）', root, { wide: true });
}
