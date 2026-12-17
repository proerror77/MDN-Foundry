// Palantir-Style Visual Pipeline Builder (Zero-SVG 60fps HiDPI Canvas DAG Editor)
// Built strictly on graph-canvas.js with safe DOM node APIs (zero inline markup injection).

import { createGraphCanvas } from './graph-canvas.js';
import { renderStatusPill } from './format.js';
import { syncTime } from './sync-status.js';

export const STEP_KIND_META = {
  map_fields: {
    label: '字段映射',
    shortLabel: 'Map Fields',
    accent: '#15803d',
    description: '列映射、类型转换（cast）与静态默认值',
  },
  normalize: {
    label: '数据标准化',
    shortLabel: 'Normalize',
    accent: '#0f6258',
    description: 'Trim、大小写、NFC、数字/布尔解析与值映射',
  },
  filter: {
    label: '条件过滤',
    shortLabel: 'Filter',
    accent: '#0f6258',
    description: '按行谓词条件保留匹配行，其余丢弃',
  },
  join: {
    label: '多源连接',
    shortLabel: 'Join',
    accent: '#0e7490',
    description: '将辅助输入源按连接键合并到主流',
  },
  deduplicate: {
    label: '主键去重',
    shortLabel: 'Deduplicate',
    accent: '#0f6258',
    description: '按业务键去重，支持排序取胜出并合并或丢弃',
  },
  split: {
    label: '条件分流',
    shortLabel: 'Split',
    accent: '#0f766e',
    description: '不满足谓词条件的行可路由至隔离区或丢弃',
  },
  wasm_row_transform: {
    label: 'WASM 行函数',
    shortLabel: 'WASM Transform',
    accent: '#4f46e5',
    description: '调用已发布本体 WASM 函数执行自定义行级变换',
  },
};

export const STEP_KINDS = Object.keys(STEP_KIND_META);

export const EXPECTATION_KIND_META = {
  primary_key: { label: '主键唯一非空', shortLabel: 'primary_key', description: '校验主键字段非空且批次内唯一' },
  not_null: { label: '字段非空', shortLabel: 'not_null', description: '校验指定字段不为空值或空字符串' },
  enum_in: { label: '枚举值集合', shortLabel: 'enum_in', description: '校验字段值落在允许的枚举集合内' },
  regex: { label: '正则匹配', shortLabel: 'regex', description: '校验字符串字段匹配指定正则表达式' },
  range: { label: '数值范围', shortLabel: 'range', description: '校验数值字段在 [min, max] 区间内' },
  row_expression: { label: '行表达式校验', shortLabel: 'row_expression', description: '按自定义行谓词表达式校验每一行' },
  row_count_bounds: { label: '行数与隔离率边界', shortLabel: 'row_count_bounds', description: '整批产出行数上下界与最大隔离比例（超限中止构建）' },
};

export const EXPECTATION_KINDS = Object.keys(EXPECTATION_KIND_META);

export const PREDICATE_OPS = [
  ['eq', '等于 (eq)'],
  ['neq', '不等于 (neq)'],
  ['gt', '大于 (gt)'],
  ['gte', '大于等于 (gte)'],
  ['lt', '小于 (lt)'],
  ['lte', '小于等于 (lte)'],
  ['in', '包含于集合 (in)'],
  ['not_null', '非空 (not_null)'],
  ['is_null', '为空 (is_null)'],
  ['regex', '正则匹配 (regex)'],
];

export function bumpSemverPatch(version) {
  const match = String(version ?? '').trim().match(/^(\d+)\.(\d+)\.(\d+)(.*)$/);
  if (!match) return '1.0.0';
  return `${match[1]}.${match[2]}.${Number(match[3]) + 1}${match[4] || ''}`;
}

export function suggestNextVersion(name, pipelines = []) {
  const same = pipelines.filter((p) => p.name === name);
  if (!same.length) return '1.0.0';
  const sorted = [...same].sort((a, b) => {
    const pa = String(a.version).split(/[.-]/).map(Number);
    const pb = String(b.version).split(/[.-]/).map(Number);
    for (let i = 0; i < 3; i++) {
      if ((pb[i] || 0) !== (pa[i] || 0)) return (pb[i] || 0) - (pa[i] || 0);
    }
    return 0;
  });
  return bumpSemverPatch(sorted[0].version);
}

export function parseScalarInput(rawText) {
  const trimmed = String(rawText ?? '').trim();
  if (trimmed === 'true') return true;
  if (trimmed === 'false') return false;
  if (trimmed === 'null') return null;
  if (trimmed !== '' && /^-?\d+(?:\.\d+)?$/.test(trimmed)) {
    const n = Number(trimmed);
    if (Number.isFinite(n)) return n;
  }
  return trimmed;
}

export function formatScalarInput(val) {
  if (val === null || val === undefined) return '';
  return String(val);
}

function uniqueStepId(prefix, existingSteps = []) {
  const used = new Set(existingSteps.map((s) => s.id));
  let idx = 1;
  while (used.has(`${prefix}_${idx}`)) idx++;
  return `${prefix}_${idx}`;
}

function uniqueExpectationName(prefix, existing = []) {
  const used = new Set(existing.map((e) => e.name));
  let idx = 1;
  while (used.has(`${prefix}-${idx}`)) idx++;
  return `${prefix}-${idx}`;
}

function defaultFieldName(context = {}) {
  return context.primaryKey || context.sampleColumns?.[0] || context.targetFields?.[0] || 'id';
}

export function createDefaultStep(kind, existingSteps = [], context = {}) {
  const field = defaultFieldName(context);
  const id = uniqueStepId(kind, existingSteps);
  switch (kind) {
    case 'map_fields': {
      const targetFields = context.targetFields?.length ? context.targetFields.slice(0, 3) : [field];
      return {
        id,
        kind: 'map_fields',
        dropUnmapped: true,
        mappings: targetFields.map((tf) => ({
          targetField: tf,
          sourceField: tf,
          trim: true,
        })),
      };
    }
    case 'normalize':
      return {
        id,
        kind: 'normalize',
        rules: [{ field, trim: true, unicodeNfc: true }],
      };
    case 'filter':
      return {
        id,
        kind: 'filter',
        predicate: { op: 'not_null', field },
        dropReason: 'filtered_out',
      };
    case 'join': {
      const secondary = (context.inputs ?? []).find((inp) => inp.alias !== context.primaryInput)?.alias
        || context.primaryInput
        || 'ref';
      return {
        id,
        kind: 'join',
        rightInput: secondary,
        leftKey: field,
        rightKey: field,
        joinType: 'left',
        selectRight: { [field]: `${secondary}_${field}` },
        dropReason: 'join_unmatched',
      };
    }
    case 'deduplicate':
      return {
        id,
        kind: 'deduplicate',
        keys: [field],
        onDuplicate: 'merge_into_winner',
        reason: 'batch_deduplicated',
      };
    case 'split':
      return {
        id,
        kind: 'split',
        predicate: { op: 'not_null', field },
        onFalse: 'quarantine',
        reasonCode: 'split_rejected',
        reasonDetail: '行记录不满足分流条件',
      };
    case 'wasm_row_transform':
      return {
        id,
        kind: 'wasm_row_transform',
        functionName: context.functions?.[0] || 'TransformRow',
        outputFields: [field],
      };
    default:
      throw new Error(`Unsupported step kind: ${kind}`);
  }
}

export function createDefaultExpectation(kind, existing = [], context = {}) {
  const field = defaultFieldName(context);
  const name = uniqueExpectationName(kind.replaceAll('_', '-'), existing);
  switch (kind) {
    case 'primary_key':
      return { name, kind: 'primary_key', field, onFailure: 'quarantine_row' };
    case 'not_null':
      return { name, kind: 'not_null', field, onFailure: 'quarantine_row' };
    case 'enum_in':
      return { name, kind: 'enum_in', field, values: ['active', 'open'], onFailure: 'quarantine_row' };
    case 'regex':
      return { name, kind: 'regex', field, pattern: '^[A-Za-z0-9_-]+$', onFailure: 'quarantine_row' };
    case 'range':
      return { name, kind: 'range', field, min: 0, onFailure: 'quarantine_row' };
    case 'row_expression':
      return { name, kind: 'row_expression', predicate: { op: 'not_null', field }, onFailure: 'quarantine_row' };
    case 'row_count_bounds':
      return { name, kind: 'row_count_bounds', minRows: 1, maxQuarantineRatio: 0.5, onFailure: 'abort_build' };
    default:
      throw new Error(`Unsupported expectation kind: ${kind}`);
  }
}

export function createEmptyDraft(context = {}) {
  const firstConn = context.connections?.[0]?.name || 'source_connection';
  const firstDs = context.dataSources?.[0]?.apiName || '';
  return {
    sourcePipelineId: null,
    name: 'visual-pipeline',
    version: '1.0.0',
    targetDatasource: firstDs,
    dirty: true,
    definition: {
      fullSyncBehavior: 'upsert',
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: firstConn }],
      steps: [],
      expectations: [],
    },
  };
}

export function createDraftFromPipeline(pipeline, allPipelines = []) {
  const def = structuredClone(pipeline.definition || {});
  if (!Array.isArray(def.inputs) || !def.inputs.length) {
    def.inputs = [{ alias: def.primaryInput || 'raw', connectionName: '' }];
  }
  if (!def.primaryInput) def.primaryInput = def.inputs[0].alias;
  if (!Array.isArray(def.steps)) def.steps = [];
  if (!Array.isArray(def.expectations)) def.expectations = [];
  return {
    sourcePipelineId: pipeline.id,
    sourceVersion: pipeline.version,
    name: pipeline.name,
    version: pipeline.version,
    suggestedNextVersion: suggestNextVersion(pipeline.name, allPipelines),
    targetDatasource: pipeline.targetDatasource,
    dirty: false,
    definition: def,
  };
}

export function createDraftFromAiFdeSpec(draftSpec, context = {}) {
  const firstConn = context.connections?.[0]?.name || 'staged_upload_source';
  const firstDs = context.dataSources?.[0]?.apiName || '';
  const rawDef = draftSpec?.definition && typeof draftSpec.definition === 'object'
    ? structuredClone(draftSpec.definition)
    : {
        fullSyncBehavior: draftSpec?.fullSyncBehavior || 'upsert',
        primaryInput: draftSpec?.primaryInput || draftSpec?.inputs?.[0]?.alias || 'raw',
        inputs: Array.isArray(draftSpec?.inputs) ? structuredClone(draftSpec.inputs) : [],
        steps: Array.isArray(draftSpec?.steps) ? structuredClone(draftSpec.steps) : [],
        expectations: Array.isArray(draftSpec?.expectations) ? structuredClone(draftSpec.expectations) : [],
      };
  if (!Array.isArray(rawDef.inputs) || !rawDef.inputs.length) {
    rawDef.inputs = [{ alias: rawDef.primaryInput || 'raw', connectionName: firstConn }];
  }
  if (!rawDef.primaryInput) rawDef.primaryInput = rawDef.inputs[0].alias;
  if (!Array.isArray(rawDef.steps)) rawDef.steps = [];
  if (!Array.isArray(rawDef.expectations)) rawDef.expectations = [];
  if (!rawDef.fullSyncBehavior) rawDef.fullSyncBehavior = 'upsert';
  return {
    sourcePipelineId: null,
    name: String(draftSpec?.name || 'aifde-pipeline-draft').trim() || 'aifde-pipeline-draft',
    version: String(draftSpec?.version || '1.0.0').trim() || '1.0.0',
    targetDatasource: String(draftSpec?.targetDatasource || draftSpec?.target || firstDs).trim() || firstDs,
    dirty: true,
    aiFdeDraft: true,
    aiFdeMeta: draftSpec?.aiFdeMeta ?? null,
    definition: rawDef,
  };
}

function cleanPredicate(pred) {
  const op = pred?.op || 'not_null';
  const field = String(pred?.field || '').trim() || 'id';
  if (op === 'not_null' || op === 'is_null') return { op, field };
  if (op === 'regex') return { op, field, pattern: String(pred?.pattern ?? '.+') || '.+' };
  if (op === 'in') {
    const vals = Array.isArray(pred?.values) && pred.values.length ? pred.values : [''];
    return { op, field, values: vals };
  }
  if (op === 'gt' || op === 'gte' || op === 'lt' || op === 'lte') {
    const raw = pred?.value;
    const val = typeof raw === 'number' || typeof raw === 'string' ? raw : 0;
    return { op, field, value: val };
  }
  return { op, field, value: pred?.value !== undefined ? pred.value : '' };
}

export function cleanDefinitionForSubmission(definition) {
  const inputs = (definition.inputs ?? [])
    .map((inp) => ({
      alias: String(inp.alias || '').trim(),
      connectionName: String(inp.connectionName || '').trim(),
    }))
    .filter((inp) => inp.alias && inp.connectionName);

  const steps = (definition.steps ?? []).map((step) => {
    const id = String(step.id || '').trim();
    if (step.kind === 'filter') {
      return {
        id,
        kind: 'filter',
        predicate: cleanPredicate(step.predicate),
        dropReason: String(step.dropReason || 'filtered_out').trim() || 'filtered_out',
      };
    }
    if (step.kind === 'normalize') {
      return {
        id,
        kind: 'normalize',
        rules: (step.rules ?? []).map((r) => {
          const out = { field: String(r.field || '').trim() };
          if (r.targetField && String(r.targetField).trim()) out.targetField = String(r.targetField).trim();
          if (r.trim) out.trim = true;
          if (r.lowercase) out.lowercase = true;
          if (r.uppercase) out.uppercase = true;
          if (r.unicodeNfc) out.unicodeNfc = true;
          if (r.parseNumber) out.parseNumber = true;
          if (r.parseBoolean) out.parseBoolean = true;
          if (r.defaultValue !== undefined && r.defaultValue !== '') out.defaultValue = r.defaultValue;
          if (r.mapValues && typeof r.mapValues === 'object' && Object.keys(r.mapValues).length) {
            out.mapValues = r.mapValues;
          }
          return out;
        }),
      };
    }
    if (step.kind === 'map_fields') {
      return {
        id,
        kind: 'map_fields',
        dropUnmapped: step.dropUnmapped !== false,
        mappings: (step.mappings ?? []).map((m) => {
          const out = { targetField: String(m.targetField || '').trim() };
          if (m.sourceField && String(m.sourceField).trim()) out.sourceField = String(m.sourceField).trim();
          if (m.defaultValue !== undefined && m.defaultValue !== '') out.defaultValue = m.defaultValue;
          if (m.trim) out.trim = true;
          if (m.unicodeNfc) out.unicodeNfc = true;
          if (m.lowercase) out.lowercase = true;
          if (m.uppercase) out.uppercase = true;
          if (m.cast) out.cast = m.cast;
          if (m.omitEmpty !== undefined) out.omitEmpty = Boolean(m.omitEmpty);
          return out;
        }),
      };
    }
    if (step.kind === 'join') {
      const selectRight = {};
      for (const [k, v] of Object.entries(step.selectRight ?? {})) {
        const rk = String(k).trim();
        const rv = String(v).trim();
        if (rk && rv) selectRight[rk] = rv;
      }
      return {
        id,
        kind: 'join',
        rightInput: String(step.rightInput || '').trim(),
        leftKey: String(step.leftKey || '').trim(),
        rightKey: String(step.rightKey || '').trim(),
        joinType: step.joinType === 'inner' ? 'inner' : 'left',
        selectRight,
        dropReason: String(step.dropReason || 'join_unmatched').trim() || 'join_unmatched',
      };
    }
    if (step.kind === 'deduplicate') {
      const out = {
        id,
        kind: 'deduplicate',
        keys: (step.keys ?? []).map((k) => String(k).trim()).filter(Boolean),
        onDuplicate: step.onDuplicate === 'drop' ? 'drop' : 'merge_into_winner',
        reason: String(step.reason || 'batch_deduplicated').trim() || 'batch_deduplicated',
      };
      if (step.orderBy?.field && String(step.orderBy.field).trim()) {
        out.orderBy = {
          field: String(step.orderBy.field).trim(),
          direction: step.orderBy.direction === 'asc' ? 'asc' : 'desc',
        };
      }
      return out;
    }
    if (step.kind === 'split') {
      return {
        id,
        kind: 'split',
        predicate: cleanPredicate(step.predicate),
        onFalse: step.onFalse === 'drop' ? 'drop' : 'quarantine',
        reasonCode: String(step.reasonCode || 'split_rejected').trim() || 'split_rejected',
        reasonDetail: String(step.reasonDetail || 'Row did not match split condition').trim() || 'Row did not match split condition',
      };
    }
    // wasm_row_transform
    const out = {
      id,
      kind: 'wasm_row_transform',
      functionName: String(step.functionName || '').trim(),
      outputFields: (step.outputFields ?? []).map((f) => String(f).trim()).filter(Boolean),
    };
    const inputFields = (step.inputFields ?? []).map((f) => String(f).trim()).filter(Boolean);
    if (inputFields.length) out.inputFields = inputFields;
    return out;
  });

  const expectations = (definition.expectations ?? []).map((exp) => {
    const name = String(exp.name || '').trim() || `exp-${exp.kind}`;
    const onFailure = exp.onFailure === 'abort_build' ? 'abort_build' : 'quarantine_row';
    if (exp.kind === 'primary_key' || exp.kind === 'not_null') {
      return { name, kind: exp.kind, field: String(exp.field || '').trim(), onFailure };
    }
    if (exp.kind === 'enum_in') {
      return {
        name,
        kind: 'enum_in',
        field: String(exp.field || '').trim(),
        values: Array.isArray(exp.values) && exp.values.length ? exp.values : [''],
        onFailure,
      };
    }
    if (exp.kind === 'regex') {
      return {
        name,
        kind: 'regex',
        field: String(exp.field || '').trim(),
        pattern: String(exp.pattern || '.+'),
        onFailure,
      };
    }
    if (exp.kind === 'range') {
      const out = { name, kind: 'range', field: String(exp.field || '').trim(), onFailure };
      if (exp.min !== undefined && exp.min !== '' && Number.isFinite(Number(exp.min))) out.min = Number(exp.min);
      if (exp.max !== undefined && exp.max !== '' && Number.isFinite(Number(exp.max))) out.max = Number(exp.max);
      return out;
    }
    if (exp.kind === 'row_expression') {
      return { name, kind: 'row_expression', predicate: cleanPredicate(exp.predicate), onFailure };
    }
    // row_count_bounds
    const out = { name, kind: 'row_count_bounds', onFailure: 'abort_build' };
    if (exp.minRows !== undefined && exp.minRows !== '' && Number.isFinite(Number(exp.minRows))) {
      out.minRows = Math.max(0, Math.floor(Number(exp.minRows)));
    }
    if (exp.maxRows !== undefined && exp.maxRows !== '' && Number.isFinite(Number(exp.maxRows))) {
      out.maxRows = Math.max(0, Math.floor(Number(exp.maxRows)));
    }
    if (exp.maxQuarantineRatio !== undefined && exp.maxQuarantineRatio !== '' && Number.isFinite(Number(exp.maxQuarantineRatio))) {
      out.maxQuarantineRatio = Math.max(0, Math.min(1, Number(exp.maxQuarantineRatio)));
    }
    return out;
  });

  const out = {
    ...(definition.fullSyncBehavior ? { fullSyncBehavior: definition.fullSyncBehavior } : {}),
    primaryInput: String(definition.primaryInput || inputs[0]?.alias || 'raw').trim(),
    inputs,
    steps,
    expectations,
  };

  if (
    definition.entityResolution?.externalIdField?.trim()
    && definition.entityResolution?.primaryKeyField?.trim()
  ) {
    out.entityResolution = {
      externalIdField: definition.entityResolution.externalIdField.trim(),
      primaryKeyField: definition.entityResolution.primaryKeyField.trim(),
      ...(definition.entityResolution.quarantineAmbiguousOnField?.trim()
        ? { quarantineAmbiguousOnField: definition.entityResolution.quarantineAmbiguousOnField.trim() }
        : {}),
    };
  }
  return out;
}

function summarizePredicate(pred) {
  if (!pred) return '—';
  if (pred.op === 'not_null') return `${pred.field} 非空`;
  if (pred.op === 'is_null') return `${pred.field} 为空`;
  if (pred.op === 'in') return `${pred.field} ∈ [${(pred.values ?? []).slice(0, 3).join(', ')}]`;
  if (pred.op === 'regex') return `${pred.field} ~ /${pred.pattern}/`;
  return `${pred.field} ${pred.op} ${pred.value}`;
}

function summarizeStepSublabel(step) {
  switch (step.kind) {
    case 'map_fields':
      return `${(step.mappings ?? []).length} 项映射${step.dropUnmapped !== false ? ' · 仅保留已映射' : ''}`;
    case 'normalize':
      return `${(step.rules ?? []).length} 条清洗规则`;
    case 'filter':
      return summarizePredicate(step.predicate);
    case 'join':
      return `${(step.joinType || 'left').toUpperCase()} · ${step.leftKey} = ${step.rightInput}.${step.rightKey}`;
    case 'deduplicate':
      return `键: ${(step.keys ?? []).join(', ')} · ${step.onDuplicate === 'drop' ? '丢弃重复' : '合并胜出'}`;
    case 'split':
      return `${summarizePredicate(step.predicate)} → ${step.onFalse === 'drop' ? '丢弃' : '隔离'}`;
    case 'wasm_row_transform':
      return `${step.functionName} → ${(step.outputFields ?? []).join(', ')}`;
    default:
      return step.kind;
  }
}

export function buildPipelineDagModel(draft, options = {}) {
  const def = draft.definition || { inputs: [], steps: [], expectations: [] };
  const connByName = new Map((options.connections ?? []).map((c) => [c.name, c]));
  const probedByConn = options.probedSchemas || new Map();
  const stagedByAlias = options.stagedInputs || new Map();
  const preview = options.previewResult || null;
  const dataSources = options.dataSources || [];
  const schedule = options.schedule || null;

  const nodes = [];
  const edges = [];

  // 1. Input Source Nodes (Layer 0)
  const inputs = def.inputs ?? [];
  const primaryAlias = def.primaryInput || inputs[0]?.alias;
  const orderedInputs = [...inputs].sort((a, b) => {
    if (a.alias === primaryAlias) return -1;
    if (b.alias === primaryAlias) return 1;
    return a.alias.localeCompare(b.alias);
  });

  orderedInputs.forEach((inp, idx) => {
    const isPrimary = inp.alias === primaryAlias;
    const conn = connByName.get(inp.connectionName);
    const probed = probedByConn.get(inp.connectionName);
    const staged = stagedByAlias.get(inp.alias);
    const colCount = probed?.schema?.columns?.length ?? staged?.schema?.columns?.length ?? null;
    const kindLabel = staged ? 'staged_upload' : (conn?.kind || 'connection');
    const subParts = [inp.connectionName || '未绑定连接', kindLabel];
    if (colCount !== null) subParts.push(`${colCount} 列`);

    let metric = null;
    let metricTone = 'info';
    if (preview && isPrimary) {
      metric = `输入 ${preview.inputRows} 行`;
      metricTone = 'info';
    } else if (probed?.rowCount !== undefined) {
      metric = `样本探测 ${probed.rowCount} 行 · ${colCount ?? 0} 列`;
      metricTone = 'neutral';
    }

    nodes.push({
      id: `input:${inp.alias}`,
      nodeKind: 'input',
      alias: inp.alias,
      label: `${inp.alias}`,
      sublabel: subParts.join(' · '),
      badge: isPrimary ? '主输入源' : '辅助输入',
      badgeTone: isPrimary ? 'info' : 'neutral',
      accent: isPrimary ? '#1d5fa7' : '#475569',
      layer: 0,
      order: idx,
      metric,
      metricTone,
      tooltip: {
        title: `输入源 · ${inp.alias}${isPrimary ? '（主输入）' : '（辅助连接）'}`,
        subtitle: `${inp.connectionName || '未绑定'} (${kindLabel})`,
        lines: [
          colCount !== null ? `Schema 列数：${colCount}` : '点击在右侧探测 Schema 与样本行',
          ...(preview && isPrimary ? [`干跑输入行数：${preview.inputRows}`] : []),
        ],
      },
    });
  });

  // 2. Transform Step Nodes (Layers 1..N)
  const steps = def.steps ?? [];
  let prevNodeId = primaryAlias ? `input:${primaryAlias}` : null;

  steps.forEach((step, idx) => {
    const meta = STEP_KIND_META[step.kind] || { label: step.kind, accent: '#0f6258', shortLabel: step.kind };
    const nodeId = `step:${step.id}`;

    let metric = null;
    let metricTone = 'accent';
    if (preview) {
      if (step.kind === 'deduplicate') {
        metric = `去重合并 ${preview.mergedRows} 行 · 产出 ${preview.emittedRows} 行`;
        metricTone = preview.mergedRows > 0 ? 'info' : 'accent';
      } else if (step.kind === 'filter' || step.kind === 'split') {
        metric = `丢弃 ${preview.droppedRows} · 隔离 ${preview.quarantinedRows} 行`;
        metricTone = preview.quarantinedRows > 0 ? 'warning' : 'accent';
      } else {
        metric = `输入 ${preview.inputRows} 行 → 输出 ${preview.emittedRows} 行`;
        metricTone = 'accent';
      }
    }

    nodes.push({
      id: nodeId,
      nodeKind: 'step',
      stepIndex: idx,
      stepId: step.id,
      stepKind: step.kind,
      label: `${meta.label} · ${step.id}`,
      sublabel: summarizeStepSublabel(step),
      badge: `#${idx + 1} ${step.kind}`,
      badgeTone: 'accent',
      accent: meta.accent,
      layer: idx + 1,
      order: 0,
      metric,
      metricTone,
      tooltip: {
        title: `步骤 #${idx + 1} · ${meta.label} (${step.kind})`,
        subtitle: step.id,
        lines: [summarizeStepSublabel(step), meta.description],
      },
    });

    if (prevNodeId) {
      edges.push({
        id: `edge:${prevNodeId}->${nodeId}`,
        source: prevNodeId,
        target: nodeId,
        label: idx === 0 && preview ? `${preview.inputRows} 行` : '',
        directed: true,
      });
    }

    // Visual multi-input edge from secondary input node into join step
    if (step.kind === 'join' && step.rightInput) {
      const rightNodeId = `input:${step.rightInput}`;
      if (nodes.some((n) => n.id === rightNodeId) && rightNodeId !== prevNodeId) {
        edges.push({
          id: `edge:join:${rightNodeId}->${nodeId}`,
          source: rightNodeId,
          target: nodeId,
          label: `${(step.joinType || 'left').toUpperCase()} ON ${step.leftKey}=${step.rightKey}`,
          accent: '#0e7490',
          dashed: true,
          directed: true,
        });
      }
    }

    prevNodeId = nodeId;
  });

  // 3. Data Quality Expectations Gate Node (Layer N+1)
  const exps = def.expectations ?? [];
  const qRuleCount = exps.filter((e) => e.onFailure !== 'abort_build').length;
  const aRuleCount = exps.filter((e) => e.onFailure === 'abort_build').length;
  const expReport = preview?.expectationReport ?? [];
  const expPassedCount = expReport.filter((r) => r.passed).length;
  const expFailedCount = expReport.filter((r) => !r.passed).length;

  let expAccent = '#b45309';
  let expBadge = `${exps.length} 条规则`;
  let expBadgeTone = 'warning';
  let expMetric = null;
  let expMetricTone = 'warning';
  if (preview) {
    expMetric = `输入 ${preview.inputRows} 行 → 输出 ${preview.emittedRows} 行 · 隔离 ${preview.quarantinedRows} 行`;
    if (preview.aborted) {
      expAccent = '#be123c';
      expBadge = '门禁中止';
      expBadgeTone = 'danger';
      expMetricTone = 'danger';
    } else if (preview.quarantinedRows > 0 || expFailedCount > 0) {
      expAccent = '#b45309';
      expBadge = `隔离 ${preview.quarantinedRows} 行`;
      expBadgeTone = 'warning';
      expMetricTone = 'warning';
    } else {
      expAccent = '#15803d';
      expBadge = expReport.length ? `${expPassedCount}/${expReport.length} 通过` : '校验通过';
      expBadgeTone = 'success';
      expMetricTone = 'success';
    }
  }

  const expNodeId = 'expectations';
  nodes.push({
    id: expNodeId,
    nodeKind: 'expectations',
    label: '数据质量门禁',
    sublabel: exps.length
      ? `隔离 ${qRuleCount} 条 · 中止 ${aRuleCount} 条`
      : '尚未配置质量规则 · 点击添加',
    badge: expBadge,
    badgeTone: expBadgeTone,
    accent: expAccent,
    layer: steps.length + 1,
    order: 0,
    metric: expMetric,
    metricTone: expMetricTone,
    tooltip: {
      title: '数据质量期望门禁（Data Expectations）',
      subtitle: `${exps.length} 条规则（隔离 ${qRuleCount} / 中止 ${aRuleCount}）`,
      lines: preview
        ? [
            `输入 ${preview.inputRows} 行 → 产出 ${preview.emittedRows} 行 · 合并 ${preview.mergedRows} · 丢弃 ${preview.droppedRows} · 隔离 ${preview.quarantinedRows}`,
            preview.aborted ? '状态：触发 abort_build 规则，构建中止' : '状态：可正常写出并隔离异常行',
          ]
        : ['点击在右侧配置主键、非空、枚举、正则、范围、表达式及行数边界规则'],
    },
  });

  if (prevNodeId) {
    edges.push({
      id: `edge:${prevNodeId}->${expNodeId}`,
      source: prevNodeId,
      target: expNodeId,
      directed: true,
    });
  }

  // 4. Target Output Node (Layer N+2)
  const matchedSources = dataSources.filter((ds) => ds.apiName === draft.targetDatasource);
  const mappedObjectTypes = [...new Set(matchedSources.map((ds) => ds.objectType).filter(Boolean))];
  const syncModeLabel = def.fullSyncBehavior === 'replace_datasource' ? 'replace_datasource' : 'upsert';
  const schedTiming = schedule
    ? (schedule.dailyAt ? `每日 ${schedule.dailyAt} (${schedule.timezone ?? 'UTC'})` : `${schedule.intervalSeconds}s`)
    : '';
  const schedSummary = schedule
    ? `${schedule.enabled ? '自动同步' : '排程已暂停'} ${schedTiming}${schedule.skipUnchanged ? ' · skipUnchanged' : ''}`
    : '手动触发';

  let targetMetric = null;
  let targetMetricTone = 'success';
  if (preview) {
    targetMetric = preview.aborted
      ? `构建中止 · 0 行写出 · 隔离 ${preview.quarantinedRows} 行`
      : `输出 ${preview.emittedRows} 行 · 合并 ${preview.mergedRows} · 隔离 ${preview.quarantinedRows}`;
    targetMetricTone = preview.aborted ? 'danger' : preview.quarantinedRows > 0 ? 'warning' : 'success';
  } else if (schedule) {
    targetMetric = `${schedule.enabled ? '启用中' : '已暂停'} · ${schedule.dailyAt ? `每日 ${schedule.dailyAt} (${schedule.timezone ?? 'UTC'})` : `每 ${schedule.intervalSeconds}s`} (${schedule.mode})`;
    targetMetricTone = schedule.enabled ? 'success' : 'neutral';
  }

  const targetNodeId = 'target';
  nodes.push({
    id: targetNodeId,
    nodeKind: 'target',
    label: draft.targetDatasource ? `目标输出 · ${draft.targetDatasource}` : '目标输出（未绑定）',
    sublabel: `${syncModeLabel} · ${schedSummary}`,
    badge: mappedObjectTypes.length ? mappedObjectTypes.join(', ') : 'Output',
    badgeTone: schedule?.enabled ? 'success' : 'info',
    accent: schedule?.enabled ? '#15803d' : '#4f46e5',
    layer: steps.length + 2,
    order: 0,
    metric: targetMetric,
    metricTone: targetMetricTone,
    tooltip: {
      title: `目标数据源 · ${draft.targetDatasource || '未选择'}`,
      subtitle: mappedObjectTypes.length ? `映射对象类型：${mappedObjectTypes.join(', ')}` : '请在右侧选择目标数据源',
      lines: [
        `写入策略：${syncModeLabel}`,
        `同步排程：${schedSummary}`,
        ...(def.entityResolution ? [`实体解析：${def.entityResolution.externalIdField} → ${def.entityResolution.primaryKeyField}`] : []),
      ],
    },
  });

  edges.push({
    id: `edge:${expNodeId}->${targetNodeId}`,
    source: expNodeId,
    target: targetNodeId,
    label: preview ? `输出 ${preview.emittedRows} 行` : '',
    accent: preview?.aborted ? '#be123c' : preview ? '#15803d' : undefined,
    directed: true,
  });

  return { nodes, edges };
}

export function computeStaticFieldLineage(draft, dataSourceDef, propertyName) {
  const sourcePath = dataSourceDef?.properties?.[propertyName] || propertyName;
  const rootField = String(sourcePath).split('.')[0];
  const def = draft.definition || { inputs: [], steps: [] };
  const highlightedNodeIds = new Set(['target', 'expectations']);
  const chain = [];

  // Walk backward through steps to discover which steps and inputs contribute to rootField
  let tracked = new Set([sourcePath, rootField]);
  const steps = def.steps ?? [];
  for (let i = steps.length - 1; i >= 0; i--) {
    const step = steps[i];
    if (step.kind === 'map_fields') {
      const matched = (step.mappings ?? []).filter(
        (m) => tracked.has(m.targetField) || tracked.has(String(m.targetField).split('.')[0]),
      );
      if (matched.length) {
        highlightedNodeIds.add(`step:${step.id}`);
        const nextTracked = new Set();
        for (const m of matched) {
          chain.unshift({
            stage: `step:${step.id}`,
            kind: 'map_fields',
            detail: m.sourceField
              ? `${m.sourceField} → ${m.targetField}${m.cast ? ` (${m.cast})` : ''}`
              : `默认值(${JSON.stringify(m.defaultValue)}) → ${m.targetField}`,
          });
          if (m.sourceField) {
            nextTracked.add(m.sourceField);
            nextTracked.add(String(m.sourceField).split('.')[0]);
          }
        }
        tracked = nextTracked;
      }
    } else if (step.kind === 'normalize') {
      const matched = (step.rules ?? []).filter((r) => tracked.has(r.targetField || r.field));
      if (matched.length) {
        highlightedNodeIds.add(`step:${step.id}`);
        for (const r of matched) {
          chain.unshift({
            stage: `step:${step.id}`,
            kind: 'normalize',
            detail: `${r.field}${r.targetField ? ` → ${r.targetField}` : ''}`,
          });
          tracked.add(r.field);
        }
      }
    } else if (step.kind === 'join') {
      const rightMatches = Object.entries(step.selectRight ?? {}).filter(([, outCol]) => tracked.has(outCol));
      if (rightMatches.length) {
        highlightedNodeIds.add(`step:${step.id}`);
        highlightedNodeIds.add(`input:${step.rightInput}`);
        for (const [rCol, outCol] of rightMatches) {
          chain.unshift({
            stage: `step:${step.id}`,
            kind: 'join',
            detail: `${step.rightInput}.${rCol} → ${outCol}`,
          });
          tracked.delete(outCol);
        }
      }
    } else if (step.kind === 'wasm_row_transform') {
      const matched = (step.outputFields ?? []).filter((f) => tracked.has(f));
      if (matched.length) {
        highlightedNodeIds.add(`step:${step.id}`);
        chain.unshift({
          stage: `step:${step.id}`,
          kind: 'wasm_row_transform',
          detail: `${step.functionName} → ${matched.join(', ')}`,
        });
        for (const inf of step.inputFields ?? []) tracked.add(inf);
      }
    }
  }

  if (tracked.size > 0 && def.primaryInput) {
    highlightedNodeIds.add(`input:${def.primaryInput}`);
    chain.unshift({
      stage: `input:${def.primaryInput}`,
      kind: 'input_field',
      detail: `${def.primaryInput}.${[...tracked][0]}`,
    });
  }

  return { sourcePath, highlightedNodeIds, chain };
}

export async function renderPipelineBuilder(container, ctx, options = {}) {
  const { element, field, button, select, table, empty, notice, modal, service, state } = ctx;
  const connections = options.connections ?? [];
  const snapshots = options.snapshots ?? [];
  const pipelines = options.pipelines ?? [];
  const schedules = options.schedules ?? [];
  const dataSources = state.model?.dataSources ?? [];
  const objectTypes = state.model?.objectTypes ?? [];
  const functionTypes = state.model?.functionTypes ?? [];

  const scheduleByPipeline = new Map(schedules.map((s) => [s.pipelineId, s]));
  const probedSchemas = new Map();
  const stagedInputs = new Map();
  const previewInputOverrides = new Map(); // alias -> { mode: 'latest_snapshot' | 'connection' | 'snapshot', snapshotId?: string }

  const initialPipeline = options.initialDraft
    ? null
    : (options.initialPipeline ?? (options.createNew ? null : pipelines[0] ?? null));

  let draft = options.initialDraft
    ? createDraftFromAiFdeSpec(options.initialDraft, { connections, dataSources })
    : initialPipeline
      ? createDraftFromPipeline(initialPipeline, pipelines)
      : createEmptyDraft({ connections, dataSources });

  if (options.initialStagedInputs instanceof Map) {
    for (const [alias, staged] of options.initialStagedInputs.entries()) {
      if (alias && staged) stagedInputs.set(alias, staged);
    }
  } else if (options.initialStagedInputs && typeof options.initialStagedInputs === 'object') {
    for (const [alias, staged] of Object.entries(options.initialStagedInputs)) {
      if (alias && staged) stagedInputs.set(alias, staged);
    }
  }
  if (options.initialDraft?.stagedUpload && draft.definition.primaryInput) {
    stagedInputs.set(draft.definition.primaryInput, options.initialDraft.stagedUpload);
  }

  let selectedNodeId = draft.definition.steps.length
    ? `step:${draft.definition.steps[0].id}`
    : draft.definition.inputs.length
      ? `input:${draft.definition.inputs[0].alias}`
      : 'target';

  let layoutMode = 'dag';
  let previewResult = options.initialPreviewResult ?? null;
  let previewError = null;
  let previewRunning = false;
  let previewTrayCollapsed = false;
  let previewTab = options.initialPreviewResult?.quarantinedRows > 0 ? 'quarantine' : 'output'; // 'output' | 'quarantine' | 'expectations'
  let openMenu = null; // 'step' | 'expectation' | null
  let activeLineage = null; // { property, objectType, edges, inputFields, staticChain, highlightedNodeIds }
  let graphApi = null;

  const getActiveSchedule = () => (draft.sourcePipelineId ? scheduleByPipeline.get(draft.sourcePipelineId) : null);

  const getTargetDatasourceDef = () => dataSources.find((ds) => ds.apiName === draft.targetDatasource) ?? null;

  const getTargetObjectType = () => {
    const ds = getTargetDatasourceDef();
    if (!ds) return null;
    return objectTypes.find((ot) => ot.apiName === ds.objectType) ?? null;
  };

  const getStepContext = () => {
    const ds = getTargetDatasourceDef();
    const ot = getTargetObjectType();
    const primaryConn = draft.definition.inputs.find((i) => i.alias === draft.definition.primaryInput)?.connectionName;
    const probed = primaryConn ? probedSchemas.get(primaryConn) : null;
    return {
      primaryKey: ot?.primaryKey,
      targetFields: ds ? Object.values(ds.properties ?? {}) : [],
      sampleColumns: (probed?.schema?.columns ?? []).map((c) => c.name),
      inputs: draft.definition.inputs,
      primaryInput: draft.definition.primaryInput,
      functions: functionTypes.map((f) => f.apiName),
    };
  };

  const markDirty = () => {
    if (!draft.dirty) {
      draft.dirty = true;
      if (draft.sourcePipelineId && draft.version === draft.sourceVersion && draft.suggestedNextVersion) {
        draft.version = draft.suggestedNextVersion;
      }
    }
  };

  // Root DOM slots
  const root = element('div', { class: 'pb-root', 'data-testid': 'pipeline-builder-root' });
  const topBarHost = element('div', { class: 'pb-topbar-host' });
  const workspaceSplit = element('div', { class: 'pb-workspace' });
  const canvasColumn = element('div', { class: 'pb-canvas-col' });
  const canvasHost = element('div', { class: 'pb-canvas-host', 'data-testid': 'pb-dag-canvas-host' });
  const quickNavStrip = element('div', { class: 'pb-node-strip', 'aria-label': 'DAG 节点快速跳转' });
  const inspectorHost = element('aside', { class: 'pb-inspector', 'aria-label': '节点配置面板' });
  const previewTrayHost = element('section', { class: 'pb-preview-tray', 'aria-label': '干跑预览与隔离行面板' });

  canvasColumn.append(canvasHost, quickNavStrip);
  workspaceSplit.append(canvasColumn, inspectorHost);
  root.append(topBarHost, workspaceSplit, previewTrayHost);
  container.replaceChildren(root);

  const destroyGraph = () => {
    if (graphApi) {
      graphApi.destroy();
      graphApi = null;
      delete canvasHost.__pbGraph;
    }
  };

  const syncGraph = (opts = {}) => {
    const dag = buildPipelineDagModel(draft, {
      connections,
      probedSchemas,
      stagedInputs,
      previewResult,
      dataSources,
      schedule: getActiveSchedule(),
    });
    if (!graphApi) {
      graphApi = createGraphCanvas(canvasHost, {
        layout: layoutMode,
        ariaLabel: '可视化数据管道 DAG 画布',
        emptyText: '请添加输入源或变换节点以构建数据管道 DAG。',
        onSelectNode: (node) => {
          selectedNodeId = node ? node.id : null;
          renderQuickNav(dag);
          renderInspector();
        },
      });
      canvasHost.__pbGraph = graphApi;
    }
    graphApi.setData(dag.nodes, dag.edges, {
      preservePositions: Boolean(opts.preservePositions),
      fit: opts.fit !== false,
      animateFit: Boolean(opts.animateFit),
    });
    graphApi.setSelection({ nodeId: selectedNodeId });
    if (activeLineage?.highlightedNodeIds?.size) {
      graphApi.setSearchMatches(activeLineage.highlightedNodeIds);
    } else {
      graphApi.setSearchMatches(null);
    }
    renderQuickNav(dag);
  };

  const renderQuickNav = (dag) => {
    const legendItems = [
      { color: '#1d5fa7', label: '输入源' },
      { color: '#0f6258', label: '变换节点' },
      { color: '#b45309', label: '质量门禁' },
      { color: '#4f46e5', label: '目标输出' },
    ];
    quickNavStrip.replaceChildren(
      element(
        'div',
        { class: 'pb-legend' },
        ...legendItems.map((item) =>
          element(
            'span',
            { class: 'pb-legend-item' },
            element('span', { class: 'pb-legend-dot', style: `background:${item.color}` }),
            item.label,
          ),
        ),
      ),
      element(
        'div',
        { class: 'pb-node-chips' },
        ...(dag.nodes ?? []).map((n) =>
          element(
            'button',
            {
              type: 'button',
              class: `pb-node-chip${n.id === selectedNodeId ? ' active' : ''}`,
              'data-pb-node-id': n.id,
              onclick: () => {
                selectedNodeId = n.id;
                graphApi?.setSelection({ nodeId: n.id });
                graphApi?.focusNode(n.id, { select: true });
                renderQuickNav(dag);
                renderInspector();
              },
            },
            element('span', { class: 'pb-node-chip-dot', style: `background:${n.accent}` }),
            n.label,
          ),
        ),
      ),
    );
  };

  // --- Actions ---
  const addTransformStep = (kind) => {
    openMenu = null;
    markDirty();
    const newStep = createDefaultStep(kind, draft.definition.steps, getStepContext());
    draft.definition.steps.push(newStep);
    selectedNodeId = `step:${newStep.id}`;
    activeLineage = null;
    renderTopBar();
    syncGraph({ fit: true });
    renderInspector();
    notice(`已添加变换节点：${STEP_KIND_META[kind].label} (${newStep.id})`);
  };

  const addExpectationRule = (kind) => {
    openMenu = null;
    markDirty();
    const newExp = createDefaultExpectation(kind, draft.definition.expectations, getStepContext());
    draft.definition.expectations.push(newExp);
    selectedNodeId = 'expectations';
    renderTopBar();
    syncGraph({ fit: true });
    renderInspector();
    notice(`已添加质量门禁规则：${EXPECTATION_KIND_META[kind].label} (${newExp.name})`);
  };

  const runDryRunPreview = async () => {
    if (previewRunning) return;
    if (!draft.targetDatasource) {
      notice('请先在「目标输出」节点选择目标数据源。');
      selectedNodeId = 'target';
      syncGraph({ fit: false });
      renderInspector();
      return;
    }
    previewRunning = true;
    previewError = null;
    previewTrayCollapsed = false;
    renderTopBar();
    renderPreviewTray();
    try {
      const cleanedDef = cleanDefinitionForSubmission(draft.definition);
      const inputSnapshots = {};
      const draftInputs = {};

      for (const inp of cleanedDef.inputs) {
        const override = previewInputOverrides.get(inp.alias);
        const staged = stagedInputs.get(inp.alias);
        if (staged?.path) {
          draftInputs[inp.alias] = { kind: 'staged_upload', path: staged.path, delimiter: ',', hasHeader: true };
        } else if (override?.mode === 'snapshot' && override.snapshotId) {
          inputSnapshots[inp.alias] = override.snapshotId;
        } else if (override?.mode === 'connection') {
          draftInputs[inp.alias] = { kind: 'connection', connectionName: inp.connectionName };
        } else {
          const latestSnap = snapshots.find((s) => s.connectionName === inp.connectionName);
          if (latestSnap) {
            inputSnapshots[inp.alias] = latestSnap.id;
          } else {
            draftInputs[inp.alias] = { kind: 'connection', connectionName: inp.connectionName };
          }
        }
      }

      const payload = {
        mode: 'full',
        targetDatasource: draft.targetDatasource,
        definition: cleanedDef,
        ...(Object.keys(inputSnapshots).length ? { inputSnapshots } : {}),
        ...(Object.keys(draftInputs).length ? { draftInputs } : {}),
        sampleLimit: 50,
      };
      previewResult = await service('preview_pipeline', payload);
      previewError = null;
      previewTrayCollapsed = false;
      notice(
        `干跑预览完成：输入 ${previewResult.inputRows} 行 → 输出 ${previewResult.emittedRows} 行 · 隔离 ${previewResult.quarantinedRows} 行`,
      );
    } catch (err) {
      previewError = err?.message || String(err);
      notice(`干跑预览失败：${previewError}`);
    } finally {
      previewRunning = false;
      renderTopBar();
      syncGraph({ fit: true });
      renderInspector();
      renderPreviewTray();
    }
  };

  const registerDraftPipeline = async () => {
    if (!draft.name?.trim()) {
      notice('请填写管道名称。');
      return null;
    }
    if (!draft.targetDatasource) {
      notice('请选择目标数据源。');
      return null;
    }
    const cleanedDef = cleanDefinitionForSubmission(draft.definition);
    const saved = await service('register_pipeline', {
      name: draft.name.trim(),
      version: draft.version.trim(),
      targetDatasource: draft.targetDatasource,
      definition: cleanedDef,
    });
    draft.sourcePipelineId = saved.id;
    draft.sourceVersion = saved.version;
    draft.suggestedNextVersion = bumpSemverPatch(saved.version);
    draft.dirty = false;
    notice(`已注册管道版本 ${saved.name}@${saved.version}。`);
    renderTopBar();
    syncGraph({ fit: false });
    if (options.onDataChanged) await options.onDataChanged(saved);
    return saved;
  };

  const openRunBuildDialog = () => {
    const cleanedDef = cleanDefinitionForSubmission(draft.definition);
    const snapMap = Object.fromEntries(
      cleanedDef.inputs.map((inp) => {
        const latest = snapshots.find((s) => s.connectionName === inp.connectionName);
        return [inp.alias, latest?.id ?? ''];
      }),
    );
    const missingConns = cleanedDef.inputs
      .filter((inp) => !snapMap[inp.alias])
      .map((inp) => inp.connectionName);

    const snapArea = element('textarea', { rows: '5' });
    snapArea.value = JSON.stringify(snapMap, null, 2);
    const modeSelect = select([['full', 'full（全量）'], ['incremental', 'incremental（增量）']], 'full');
    const infoNote = element(
      'p',
      { class: 'subtle' },
      draft.dirty
        ? `当前草稿有未保存修改，执行前将自动注册版本 ${draft.name}@${draft.version}。`
        : `将执行已注册版本 ${draft.name}@${draft.version}。`,
    );

    const captureMissingBtn = missingConns.length
      ? button('自动抓取缺失输入快照', async () => {
          const parsed = JSON.parse(snapArea.value || '{}');
          for (const inp of cleanedDef.inputs) {
            if (!parsed[inp.alias]) {
              const snap = await service('capture_input_snapshot', { connectionName: inp.connectionName });
              parsed[inp.alias] = snap.id;
              snapshots.unshift(snap);
            }
          }
          snapArea.value = JSON.stringify(parsed, null, 2);
          notice('已为缺失输入源抓取快照。');
        })
      : null;

    modal(
      `立即执行构建 · ${draft.name}@${draft.version}`,
      element(
        'div',
        {},
        infoNote,
        field('输入快照映射（alias -> snapshotId）', snapArea),
        field('运行模式', modeSelect),
        element(
          'div',
          { class: 'actions-row' },
          captureMissingBtn,
          button(
            '确认执行构建',
            async () => {
              let pipelineId = draft.sourcePipelineId;
              if (!pipelineId || draft.dirty) {
                const saved = await registerDraftPipeline();
                if (!saved) return;
                pipelineId = saved.id;
              }
              const build = await service('run_pipeline', {
                pipelineId,
                inputSnapshots: JSON.parse(snapArea.value),
                mode: modeSelect.value,
              });
              document.querySelector('#editor')?.close();
              notice(
                `构建 ${build.state}：输入 ${build.inputRows} 行 → 写出 ${build.emittedRows} 行 · 合并 ${build.mergedRows} · 隔离 ${build.quarantinedRows} 行`,
              );
              if (options.onDataChanged) await options.onDataChanged(null);
            },
            'primary',
          ),
        ),
      ),
    );
  };

  // --- Reusable Predicate Editor ---
  const renderPredicateEditor = (pred, onChange) => {
    const p = pred || { op: 'not_null', field: 'id' };
    const fieldInput = element('input', {
      value: p.field || '',
      placeholder: '字段名（例如 status）',
      'aria-label': '谓词字段',
      oninput: (e) => {
        p.field = e.target.value;
        onChange(p);
      },
    });
    const opSelect = select(PREDICATE_OPS, p.op || 'not_null');
    opSelect.setAttribute('aria-label', '谓词操作符');
    opSelect.addEventListener('change', () => {
      const nextOp = opSelect.value;
      const next = { op: nextOp, field: p.field || 'id' };
      if (nextOp === 'in') next.values = Array.isArray(p.values) && p.values.length ? p.values : ['open'];
      else if (nextOp === 'regex') next.pattern = p.pattern || '^[A-Za-z0-9_-]+$';
      else if (!['not_null', 'is_null'].includes(nextOp)) next.value = p.value ?? '';
      onChange(next, true);
    });

    const extra = [];
    if (p.op === 'regex') {
      const patInput = element('input', {
        value: p.pattern || '',
        placeholder: '正则表达式，如 ^DEAL-\\d+$',
        'aria-label': '正则模式',
        oninput: (e) => {
          p.pattern = e.target.value;
          onChange(p);
        },
      });
      extra.push(field('正则模式', patInput));
    } else if (p.op === 'in') {
      const valsInput = element('input', {
        value: (p.values ?? []).join(', '),
        placeholder: '逗号分隔值，如 open, won, qualified',
        'aria-label': '枚举集合值',
        oninput: (e) => {
          p.values = e.target.value
            .split(',')
            .map((v) => parseScalarInput(v))
            .filter((v) => v !== '');
          onChange(p);
        },
      });
      extra.push(field('集合值（逗号分隔）', valsInput));
    } else if (!['not_null', 'is_null'].includes(p.op)) {
      const valInput = element('input', {
        value: formatScalarInput(p.value),
        placeholder: '比较值（支持数字/布尔/文本）',
        'aria-label': '比较值',
        oninput: (e) => {
          p.value = parseScalarInput(e.target.value);
          onChange(p);
        },
      });
      extra.push(field('比较值', valInput));
    }

    return element(
      'div',
      { class: 'pb-predicate-box' },
      element('div', { class: 'pb-form-row-2' }, field('字段', fieldInput), field('操作符', opSelect)),
      ...extra,
    );
  };

  // --- Top Toolbar ---
  const renderTopBar = () => {
    const pipelinePickerOptions = [
      ['__new__', '＋ 新建可视化管道'],
      ...pipelines.map((p) => [p.id, `${p.name}@v${p.version} → ${p.targetDatasource}`]),
    ];
    const picker = select(pipelinePickerOptions, draft.sourcePipelineId || '__new__');
    picker.className = 'pb-pipeline-select';
    picker.setAttribute('aria-label', '选择要编辑的数据管道');
    picker.addEventListener('change', () => {
      if (picker.value === '__new__') {
        draft = createEmptyDraft({ connections, dataSources });
      } else {
        const target = pipelines.find((p) => p.id === picker.value);
        if (target) draft = createDraftFromPipeline(target, pipelines);
      }
      previewResult = null;
      previewError = null;
      activeLineage = null;
      selectedNodeId = draft.definition.steps.length
        ? `step:${draft.definition.steps[0].id}`
        : draft.definition.inputs.length
          ? `input:${draft.definition.inputs[0].alias}`
          : 'target';
      renderTopBar();
      syncGraph({ fit: true });
      renderInspector();
      renderPreviewTray();
    });

    const nameInput = element('input', {
      class: 'pb-meta-input pb-name-input',
      value: draft.name,
      placeholder: 'pipeline-name',
      'aria-label': '管道名称',
      oninput: (e) => {
        draft.name = e.target.value;
        markDirty();
      },
    });
    const verInput = element('input', {
      class: 'pb-meta-input pb-ver-input',
      value: draft.version,
      placeholder: '1.0.0',
      'aria-label': '管道版本',
      oninput: (e) => {
        draft.version = e.target.value;
        draft.dirty = true;
      },
    });

    const stepMenuWrap = element(
      'div',
      { class: 'pb-menu-wrap' },
      element(
        'button',
        {
          type: 'button',
          class: `pb-toolbar-btn${openMenu === 'step' ? ' active' : ''}`,
          'aria-expanded': String(openMenu === 'step'),
          onclick: () => {
            openMenu = openMenu === 'step' ? null : 'step';
            renderTopBar();
          },
        },
        '+ 添加变换节点 ▾',
      ),
      openMenu === 'step' &&
        element(
          'div',
          { class: 'pb-menu-popover', role: 'menu', 'aria-label': '选择变换节点类型' },
          ...STEP_KINDS.map((kind) => {
            const meta = STEP_KIND_META[kind];
            return element(
              'button',
              {
                type: 'button',
                role: 'menuitem',
                class: 'pb-menu-item',
                'data-add-step-kind': kind,
                onclick: () => addTransformStep(kind),
              },
              element(
                'span',
                { class: 'pb-menu-item-head' },
                element('span', { class: 'pb-menu-dot', style: `background:${meta.accent}` }),
                element('strong', {}, meta.label),
                element('span', { class: 'pb-menu-code' }, kind),
              ),
              element('span', { class: 'pb-menu-desc' }, meta.description),
            );
          }),
        ),
    );

    const expMenuWrap = element(
      'div',
      { class: 'pb-menu-wrap' },
      element(
        'button',
        {
          type: 'button',
          class: `pb-toolbar-btn${openMenu === 'expectation' ? ' active' : ''}`,
          'aria-expanded': String(openMenu === 'expectation'),
          onclick: () => {
            openMenu = openMenu === 'expectation' ? null : 'expectation';
            renderTopBar();
          },
        },
        '+ 添加质量门禁 ▾',
      ),
      openMenu === 'expectation' &&
        element(
          'div',
          { class: 'pb-menu-popover', role: 'menu', 'aria-label': '选择质量门禁规则类型' },
          ...EXPECTATION_KINDS.map((kind) => {
            const meta = EXPECTATION_KIND_META[kind];
            return element(
              'button',
              {
                type: 'button',
                role: 'menuitem',
                class: 'pb-menu-item',
                'data-add-exp-kind': kind,
                onclick: () => addExpectationRule(kind),
              },
              element(
                'span',
                { class: 'pb-menu-item-head' },
                element('span', { class: 'pb-menu-dot', style: 'background:#b45309' }),
                element('strong', {}, meta.label),
                element('span', { class: 'pb-menu-code' }, kind),
              ),
              element('span', { class: 'pb-menu-desc' }, meta.description),
            );
          }),
        ),
    );

    const layoutPill = (mode, label) =>
      element(
        'button',
        {
          type: 'button',
          class: `pill-toggle${layoutMode === mode ? ' active' : ''}`,
          'aria-pressed': String(layoutMode === mode),
          onclick: () => {
            layoutMode = mode;
            graphApi?.setLayout(mode);
            renderTopBar();
          },
        },
        label,
      );

    topBarHost.replaceChildren(
      element(
        'div',
        { class: 'pb-toolbar' },
        element(
          'div',
          { class: 'pb-toolbar-row' },
          element(
            'div',
            { class: 'pb-toolbar-group' },
            picker,
            element('span', { class: 'pb-meta-sep' }, '@'),
            nameInput,
            element('span', { class: 'pb-meta-sep' }, 'v'),
            verInput,
            draft.aiFdeDraft &&
              draft.dirty &&
              element(
                'span',
                { class: 'pb-aifde-draft-pill', 'data-testid': 'pb-aifde-draft-badge' },
                'AI FDE 草稿',
              ),
            draft.dirty
              ? renderStatusPill(element, '草稿未保存', 'warning')
              : renderStatusPill(element, '已注册版本', 'success'),
          ),
          element(
            'div',
            { class: 'pb-toolbar-group pb-toolbar-actions' },
            stepMenuWrap,
            expMenuWrap,
            element(
              'button',
              {
                type: 'button',
                class: 'pb-preview-btn',
                disabled: previewRunning,
                onclick: runDryRunPreview,
              },
              previewRunning ? '预览执行中…' : '干跑预览 (Preview)',
            ),
            button('保存 / 注册新版本', registerDraftPipeline, 'primary'),
            button('立即执行构建', openRunBuildDialog),
          ),
        ),
        element(
          'div',
          { class: 'pb-toolbar-subrow' },
          element(
            'div',
            { class: 'graph-toolbar-pills', role: 'group', 'aria-label': 'DAG 布局模式' },
            element('span', { class: 'pb-subrow-label' }, '画布布局'),
            layoutPill('dag', '分层'),
            layoutPill('hierarchical', '垂直分层'),
            layoutPill('force', '力导向'),
          ),
          element(
            'div',
            { class: 'pb-zoom-strip', role: 'group', 'aria-label': '画布缩放控制' },
            element('button', { type: 'button', class: 'pb-mini-btn', onclick: () => graphApi?.fitToView(true) }, '适应画布'),
            element('button', { type: 'button', class: 'pb-mini-btn', title: '放大', onclick: () => graphApi?.zoomBy(1.2) }, '+'),
            element('button', { type: 'button', class: 'pb-mini-btn', title: '缩小', onclick: () => graphApi?.zoomBy(0.82) }, '−'),
          ),
          element(
            'div',
            { class: 'pb-summary-badges' },
            element('span', { class: 'graph-stat-pill' }, `${draft.definition.inputs.length} 输入源`),
            element('span', { class: 'graph-stat-pill' }, `${draft.definition.steps.length} 变换步骤`),
            element('span', { class: 'graph-stat-pill' }, `${draft.definition.expectations.length} 质量门禁`),
            previewResult &&
              element(
                'span',
                { class: `graph-stat-pill ${previewResult.aborted ? '' : 'accent'}` },
                `预览：输入 ${previewResult.inputRows} → 输出 ${previewResult.emittedRows} · 隔离 ${previewResult.quarantinedRows}`,
              ),
          ),
        ),
      ),
    );
  };

  // --- Right-Side Node Inspector ---
  const renderInputInspector = (alias) => {
    const idx = draft.definition.inputs.findIndex((i) => i.alias === alias);
    const inp = draft.definition.inputs[idx];
    if (!inp) return empty('未找到对应的输入源节点。');

    const isPrimary = draft.definition.primaryInput === inp.alias;
    const connNames = connections.map((c) => c.name);
    const connOptions = connNames.includes(inp.connectionName)
      ? connNames.map((n) => [n, n])
      : [[inp.connectionName || '', inp.connectionName ? `${inp.connectionName}（未注册）` : '— 请选择连接 —'], ...connNames.map((n) => [n, n])];

    const aliasInput = element('input', {
      value: inp.alias,
      'aria-label': '输入别名',
      onchange: (e) => {
        const nextAlias = e.target.value.trim();
        if (!nextAlias || nextAlias === inp.alias) return;
        const oldAlias = inp.alias;
        inp.alias = nextAlias;
        if (draft.definition.primaryInput === oldAlias) draft.definition.primaryInput = nextAlias;
        for (const s of draft.definition.steps) {
          if (s.kind === 'join' && s.rightInput === oldAlias) s.rightInput = nextAlias;
        }
        selectedNodeId = `input:${nextAlias}`;
        markDirty();
        renderTopBar();
        syncGraph({ fit: true });
        renderInspector();
      },
    });

    const connSelect = select(connOptions, inp.connectionName);
    connSelect.setAttribute('aria-label', '绑定数据连接');
    connSelect.addEventListener('change', () => {
      inp.connectionName = connSelect.value;
      markDirty();
      renderTopBar();
      syncGraph({ fit: false });
      renderInspector();
    });

    const connSnaps = snapshots.filter((s) => s.connectionName === inp.connectionName);
    const override = previewInputOverrides.get(inp.alias) || { mode: connSnaps.length ? 'latest_snapshot' : 'connection' };
    const sourceOptions = [
      ['latest_snapshot', connSnaps.length ? `最新快照 (${connSnaps[0].id.slice(0, 8)} · ${connSnaps[0].rowCount} 行)` : '最新快照（暂无，自动回退直连）'],
      ['connection', '直连实时读取 (draftInputs.connection)'],
      ...connSnaps.map((s) => [`snap:${s.id}`, `指定快照 ${s.id.slice(0, 8)} (${s.rowCount} 行)`]),
    ];
    const sourceSelect = select(
      sourceOptions,
      override.mode === 'snapshot' ? `snap:${override.snapshotId}` : override.mode,
    );
    sourceSelect.addEventListener('change', () => {
      if (sourceSelect.value.startsWith('snap:')) {
        previewInputOverrides.set(inp.alias, { mode: 'snapshot', snapshotId: sourceSelect.value.slice(5) });
      } else {
        previewInputOverrides.set(inp.alias, { mode: sourceSelect.value });
      }
    });

    const probed = probedSchemas.get(inp.connectionName);
    const probeOut = element('div', { class: 'pb-probe-box' });
    const renderProbeOutput = () => {
      const p = probedSchemas.get(inp.connectionName);
      if (!p) {
        probeOut.replaceChildren(element('p', { class: 'subtle' }, '点击「探测 Schema 与样本行」可实时查看原始列结构与前 5 行样本数据。'));
        return;
      }
      const cols = p.schema?.columns ?? [];
      const rows = (p.sampleRows ?? []).slice(0, 5);
      probeOut.replaceChildren(
        element('div', { class: 'pb-probe-meta' }, `格式：${p.schema?.format ?? '-'} · 总行数：${p.rowCount ?? 0} · ${cols.length} 列`),
        element(
          'div',
          { class: 'pb-col-pills' },
          ...cols.map((c) => element('span', { class: 'pb-col-pill' }, `${c.name}: ${c.type}${c.nullable ? '?' : ''}`)),
        ),
        rows.length
          ? element(
              'div',
              { class: 'pb-mini-table-wrap' },
              table(
                cols.slice(0, 6).map((c) => c.name),
                rows.map((r) =>
                  cols.slice(0, 6).map((c) => {
                    const v = r[c.name];
                    return v == null ? '—' : typeof v === 'object' ? JSON.stringify(v) : String(v);
                  }),
                ),
              ),
            )
          : null,
      );
    };
    renderProbeOutput();

    const addSecondaryInput = () => {
      let n = draft.definition.inputs.length + 1;
      while (draft.definition.inputs.some((x) => x.alias === `ref_${n}`)) n++;
      const nextAlias = `ref_${n}`;
      const altConn = connections.find((c) => c.name !== inp.connectionName)?.name || connections[0]?.name || inp.connectionName;
      draft.definition.inputs.push({ alias: nextAlias, connectionName: altConn });
      selectedNodeId = `input:${nextAlias}`;
      markDirty();
      renderTopBar();
      syncGraph({ fit: true });
      renderInspector();
      notice(`已添加辅助输入源：${nextAlias}`);
    };

    return element(
      'div',
      { class: 'pb-inspector-body', 'data-inspector-kind': 'input' },
      element(
        'div',
        { class: 'pb-inspector-header' },
        element(
          'div',
          {},
          element('span', { class: 'pb-kind-tag', style: 'background:#e8f2fc;color:#164b80;border-color:#bad4f0' }, isPrimary ? '主输入源' : '辅助输入源'),
          element('h3', {}, `输入节点 · ${inp.alias}`),
        ),
        !isPrimary &&
          button(
            '删除',
            () => {
              draft.definition.inputs.splice(idx, 1);
              selectedNodeId = `input:${draft.definition.primaryInput}`;
              markDirty();
              renderTopBar();
              syncGraph({ fit: true });
              renderInspector();
            },
            'danger',
          ),
      ),
      field('输入别名（alias）', aliasInput),
      field('数据连接（connectionName）', connSelect),
      field('干跑预览读取方式', sourceSelect),
      !isPrimary &&
        button('设为主输入源 (primaryInput)', () => {
          draft.definition.primaryInput = inp.alias;
          markDirty();
          renderTopBar();
          syncGraph({ fit: true });
          renderInspector();
        }),
      element(
        'div',
        { class: 'actions-row pb-inspector-actions' },
        button(
          '探测 Schema 与样本行',
          async () => {
            if (!inp.connectionName) {
              notice('请先选择数据连接。');
              return;
            }
            const res = await service('probe_data_connection', { connectionName: inp.connectionName });
            probedSchemas.set(inp.connectionName, res);
            renderProbeOutput();
            syncGraph({ fit: false });
            notice(`探测完成：${res.schema?.columns?.length ?? 0} 列，共 ${res.rowCount ?? 0} 行。`);
          },
          'primary',
        ),
        button('+ 添加辅助输入源', addSecondaryInput),
      ),
      element('div', { class: 'pb-subsection' }, element('h4', {}, '连接 Schema 与原始样本'), probeOut),
    );
  };

  const renderStepInspector = (stepId) => {
    const idx = draft.definition.steps.findIndex((s) => s.id === stepId);
    const step = draft.definition.steps[idx];
    if (!step) return empty('未找到对应的变换步骤节点。');

    const meta = STEP_KIND_META[step.kind] || { label: step.kind, accent: '#0f6258', description: '' };
    const ds = getTargetDatasourceDef();
    const targetFieldHints = ds ? Object.values(ds.properties ?? {}) : [];

    const stepIdInput = element('input', {
      value: step.id,
      'aria-label': '步骤 ID',
      onchange: (e) => {
        const next = e.target.value.trim();
        if (!next || next === step.id) return;
        if (draft.definition.steps.some((s, i) => i !== idx && s.id === next)) {
          notice(`步骤 ID "${next}" 已存在。`);
          e.target.value = step.id;
          return;
        }
        step.id = next;
        selectedNodeId = `step:${next}`;
        markDirty();
        renderTopBar();
        syncGraph({ fit: false });
        renderInspector();
      },
    });

    const moveStep = (delta) => {
      const targetIdx = idx + delta;
      if (targetIdx < 0 || targetIdx >= draft.definition.steps.length) return;
      const [moved] = draft.definition.steps.splice(idx, 1);
      draft.definition.steps.splice(targetIdx, 0, moved);
      markDirty();
      renderTopBar();
      syncGraph({ fit: true });
      renderInspector();
    };

    const deleteStep = () => {
      draft.definition.steps.splice(idx, 1);
      selectedNodeId = draft.definition.steps[Math.max(0, idx - 1)]
        ? `step:${draft.definition.steps[Math.max(0, idx - 1)].id}`
        : 'expectations';
      markDirty();
      renderTopBar();
      syncGraph({ fit: true });
      renderInspector();
      notice(`已删除变换节点 ${step.id}。`);
    };

    let formBody = null;

    if (step.kind === 'map_fields') {
      const dropCheck = element('input', {
        type: 'checkbox',
        checked: step.dropUnmapped !== false,
        onchange: (e) => {
          step.dropUnmapped = e.target.checked;
          markDirty();
          syncGraph({ fit: false });
        },
      });
      const mappings = step.mappings || (step.mappings = []);
      formBody = element(
        'div',
        { class: 'pb-step-form' },
        element('label', { class: 'pb-check-row' }, dropCheck, '仅保留已映射字段（dropUnmapped）'),
        element(
          'div',
          { class: 'pb-card-list' },
          ...mappings.map((m, mIdx) => {
            const srcIn = element('input', {
              value: m.sourceField ?? '',
              placeholder: '源列名（留空则用默认值）',
              'aria-label': `源字段 ${mIdx + 1}`,
              oninput: (e) => {
                m.sourceField = e.target.value || undefined;
                markDirty();
                syncGraph({ fit: false });
              },
            });
            const tgtIn = element('input', {
              value: m.targetField ?? '',
              placeholder: '目标字段名',
              'aria-label': `目标字段 ${mIdx + 1}`,
              oninput: (e) => {
                m.targetField = e.target.value;
                markDirty();
                syncGraph({ fit: false });
              },
            });
            const castSel = select(
              [['', '不转换'], ['string', 'string'], ['number', 'number'], ['integer', 'integer'], ['boolean', 'boolean'], ['json', 'json']],
              m.cast ?? '',
            );
            castSel.addEventListener('change', () => {
              m.cast = castSel.value || undefined;
              markDirty();
            });
            const defIn = element('input', {
              value: formatScalarInput(m.defaultValue),
              placeholder: '默认值（可选）',
              oninput: (e) => {
                m.defaultValue = e.target.value === '' ? undefined : parseScalarInput(e.target.value);
                markDirty();
              },
            });
            const mkFlag = (key, label) => {
              const cb = element('input', {
                type: 'checkbox',
                checked: Boolean(m[key]),
                onchange: (e) => {
                  m[key] = e.target.checked;
                  markDirty();
                },
              });
              return element('label', { class: 'pb-flag-chip' }, cb, label);
            };
            return element(
              'div',
              { class: 'pb-rule-card' },
              element(
                'div',
                { class: 'pb-rule-head' },
                element('strong', {}, `映射 #${mIdx + 1}`),
                mappings.length > 1 &&
                  button(
                    '移除',
                    () => {
                      mappings.splice(mIdx, 1);
                      markDirty();
                      syncGraph({ fit: false });
                      renderInspector();
                    },
                    'ghost',
                  ),
              ),
              element('div', { class: 'pb-form-row-2' }, field('源列 (sourceField)', srcIn), field('目标列 (targetField)', tgtIn)),
              element('div', { class: 'pb-form-row-2' }, field('类型转换 (cast)', castSel), field('默认值', defIn)),
              element('div', { class: 'pb-flag-row' }, mkFlag('trim', 'trim'), mkFlag('unicodeNfc', 'NFC'), mkFlag('lowercase', 'lower'), mkFlag('omitEmpty', 'omitEmpty')),
            );
          }),
        ),
        element(
          'div',
          { class: 'actions-row' },
          button('+ 添加字段映射', () => {
            mappings.push({ targetField: targetFieldHints[mappings.length] || `field_${mappings.length + 1}`, sourceField: '', trim: true });
            markDirty();
            syncGraph({ fit: false });
            renderInspector();
          }),
          targetFieldHints.length > 0 &&
            button('补全目标数据源字段', () => {
              const existingTargets = new Set(mappings.map((m) => m.targetField));
              for (const tf of targetFieldHints) {
                if (!existingTargets.has(tf)) mappings.push({ targetField: tf, sourceField: tf, trim: true });
              }
              markDirty();
              syncGraph({ fit: false });
              renderInspector();
            }),
        ),
      );
    } else if (step.kind === 'normalize') {
      const rules = step.rules || (step.rules = []);
      formBody = element(
        'div',
        { class: 'pb-step-form' },
        element(
          'div',
          { class: 'pb-card-list' },
          ...rules.map((r, rIdx) => {
            const fIn = element('input', {
              value: r.field ?? '',
              placeholder: '源字段',
              oninput: (e) => {
                r.field = e.target.value;
                markDirty();
                syncGraph({ fit: false });
              },
            });
            const tIn = element('input', {
              value: r.targetField ?? '',
              placeholder: '输出字段（留空原地覆盖）',
              oninput: (e) => {
                r.targetField = e.target.value || undefined;
                markDirty();
              },
            });
            const defIn = element('input', {
              value: formatScalarInput(r.defaultValue),
              placeholder: '空值默认值',
              oninput: (e) => {
                r.defaultValue = e.target.value === '' ? undefined : parseScalarInput(e.target.value);
                markDirty();
              },
            });
            const mkFlag = (key, label) => {
              const cb = element('input', {
                type: 'checkbox',
                checked: Boolean(r[key]),
                onchange: (e) => {
                  r[key] = e.target.checked;
                  markDirty();
                },
              });
              return element('label', { class: 'pb-flag-chip' }, cb, label);
            };
            return element(
              'div',
              { class: 'pb-rule-card' },
              element(
                'div',
                { class: 'pb-rule-head' },
                element('strong', {}, `清洗规则 #${rIdx + 1}`),
                rules.length > 1 &&
                  button(
                    '移除',
                    () => {
                      rules.splice(rIdx, 1);
                      markDirty();
                      syncGraph({ fit: false });
                      renderInspector();
                    },
                    'ghost',
                  ),
              ),
              element('div', { class: 'pb-form-row-2' }, field('源字段', fIn), field('目标字段（可选）', tIn)),
              field('默认值（可选）', defIn),
              element(
                'div',
                { class: 'pb-flag-row' },
                mkFlag('trim', 'trim'),
                mkFlag('lowercase', 'lowercase'),
                mkFlag('uppercase', 'uppercase'),
                mkFlag('unicodeNfc', 'NFC'),
                mkFlag('parseNumber', 'parseNumber'),
                mkFlag('parseBoolean', 'parseBoolean'),
              ),
            );
          }),
        ),
        button('+ 添加标准化规则', () => {
          rules.push({ field: defaultFieldName(getStepContext()), trim: true });
          markDirty();
          syncGraph({ fit: false });
          renderInspector();
        }),
      );
    } else if (step.kind === 'filter') {
      const reasonIn = element('input', {
        value: step.dropReason ?? 'filtered_out',
        'aria-label': '丢弃原因',
        oninput: (e) => {
          step.dropReason = e.target.value;
          markDirty();
        },
      });
      formBody = element(
        'div',
        { class: 'pb-step-form' },
        element('h4', {}, '保留条件（Row Predicate）'),
        renderPredicateEditor(step.predicate, (next, rerender) => {
          step.predicate = next;
          markDirty();
          syncGraph({ fit: false });
          if (rerender) renderInspector();
        }),
        field('未命中丢弃原因 (dropReason)', reasonIn),
      );
    } else if (step.kind === 'join') {
      const aliasOpts = draft.definition.inputs.map((i) => [i.alias, `${i.alias} (${i.connectionName})`]);
      const rightSel = select(aliasOpts, step.rightInput);
      rightSel.setAttribute('aria-label', '右表输入别名');
      rightSel.addEventListener('change', () => {
        step.rightInput = rightSel.value;
        markDirty();
        syncGraph({ fit: true });
        renderInspector();
      });
      const typeSel = select([['left', 'LEFT JOIN（保留主表未匹配行）'], ['inner', 'INNER JOIN（丢弃未匹配行）']], step.joinType || 'left');
      typeSel.addEventListener('change', () => {
        step.joinType = typeSel.value;
        markDirty();
        syncGraph({ fit: false });
      });
      const leftKeyIn = element('input', {
        value: step.leftKey ?? '',
        'aria-label': '左表连接键',
        oninput: (e) => {
          step.leftKey = e.target.value;
          markDirty();
          syncGraph({ fit: false });
        },
      });
      const rightKeyIn = element('input', {
        value: step.rightKey ?? '',
        'aria-label': '右表连接键',
        oninput: (e) => {
          step.rightKey = e.target.value;
          markDirty();
          syncGraph({ fit: false });
        },
      });
      const entries = Object.entries(step.selectRight ?? {});
      const syncSelectRight = (pairs) => {
        const next = {};
        for (const [k, v] of pairs) {
          if (k.trim()) next[k.trim()] = v.trim() || k.trim();
        }
        step.selectRight = next;
        markDirty();
      };
      const pairList = entries.length ? entries : [['', '']];
      formBody = element(
        'div',
        { class: 'pb-step-form' },
        field('右表输入源 (rightInput)', rightSel),
        field('连接类型 (joinType)', typeSel),
        element('div', { class: 'pb-form-row-2' }, field('左表键 (leftKey)', leftKeyIn), field('右表键 (rightKey)', rightKeyIn)),
        element(
          'div',
          { class: 'pb-subsection' },
          element('h4', {}, '引入右表列（selectRight）'),
          ...pairList.map(([rCol, outCol], pIdx) => {
            const rk = element('input', {
              value: rCol,
              placeholder: '右表列名',
              oninput: (e) => {
                pairList[pIdx][0] = e.target.value;
                syncSelectRight(pairList);
              },
            });
            const rv = element('input', {
              value: outCol,
              placeholder: '输出列名',
              oninput: (e) => {
                pairList[pIdx][1] = e.target.value;
                syncSelectRight(pairList);
              },
            });
            return element('div', { class: 'pb-form-row-2' }, rk, rv);
          }),
          button('+ 添加右表列映射', () => {
            step.selectRight = { ...(step.selectRight ?? {}), [`col_${pairList.length + 1}`]: `right_col_${pairList.length + 1}` };
            markDirty();
            renderInspector();
          }),
        ),
      );
    } else if (step.kind === 'deduplicate') {
      const keysIn = element('input', {
        value: (step.keys ?? []).join(', '),
        placeholder: '逗号分隔主键字段，如 dealId',
        'aria-label': '去重键字段',
        oninput: (e) => {
          step.keys = e.target.value.split(',').map((k) => k.trim()).filter(Boolean);
          markDirty();
          syncGraph({ fit: false });
        },
      });
      const orderFieldIn = element('input', {
        value: step.orderBy?.field ?? '',
        placeholder: '排序字段（可选，如 updatedAt）',
        oninput: (e) => {
          const val = e.target.value.trim();
          step.orderBy = val ? { field: val, direction: step.orderBy?.direction || 'desc' } : undefined;
          markDirty();
        },
      });
      const orderDirSel = select([['desc', '降序 (desc · 最新胜出)'], ['asc', '升序 (asc · 最早胜出)']], step.orderBy?.direction || 'desc');
      orderDirSel.addEventListener('change', () => {
        if (step.orderBy?.field) {
          step.orderBy.direction = orderDirSel.value;
          markDirty();
        }
      });
      const dupSel = select(
        [['merge_into_winner', '合并到胜出行 (merge_into_winner)'], ['drop', '直接丢弃重复行 (drop)']],
        step.onDuplicate || 'merge_into_winner',
      );
      dupSel.addEventListener('change', () => {
        step.onDuplicate = dupSel.value;
        markDirty();
        syncGraph({ fit: false });
      });
      const reasonIn = element('input', {
        value: step.reason ?? 'batch_deduplicated',
        oninput: (e) => {
          step.reason = e.target.value;
          markDirty();
        },
      });
      formBody = element(
        'div',
        { class: 'pb-step-form' },
        field('去重主键列（keys，逗号分隔）', keysIn),
        element('div', { class: 'pb-form-row-2' }, field('排序字段 (orderBy.field)', orderFieldIn), field('排序方向', orderDirSel)),
        field('重复行处理策略 (onDuplicate)', dupSel),
        field('处理原因 (reason)', reasonIn),
      );
    } else if (step.kind === 'split') {
      const onFalseSel = select([['quarantine', '送入隔离区 (quarantine)'], ['drop', '直接丢弃 (drop)']], step.onFalse || 'quarantine');
      onFalseSel.addEventListener('change', () => {
        step.onFalse = onFalseSel.value;
        markDirty();
        syncGraph({ fit: false });
      });
      const codeIn = element('input', {
        value: step.reasonCode ?? 'split_rejected',
        oninput: (e) => {
          step.reasonCode = e.target.value;
          markDirty();
        },
      });
      const detailIn = element('input', {
        value: step.reasonDetail ?? '',
        oninput: (e) => {
          step.reasonDetail = e.target.value;
          markDirty();
        },
      });
      formBody = element(
        'div',
        { class: 'pb-step-form' },
        element('h4', {}, '通过条件（Predicate）'),
        renderPredicateEditor(step.predicate, (next, rerender) => {
          step.predicate = next;
          markDirty();
          syncGraph({ fit: false });
          if (rerender) renderInspector();
        }),
        field('不满足条件时动作 (onFalse)', onFalseSel),
        field('原因码 (reasonCode)', codeIn),
        field('原因说明 (reasonDetail)', detailIn),
      );
    } else if (step.kind === 'wasm_row_transform') {
      const fnNames = functionTypes.map((f) => f.apiName);
      const fnControl = fnNames.length
        ? select(
            fnNames.includes(step.functionName)
              ? fnNames.map((n) => [n, n])
              : [[step.functionName, `${step.functionName}（自定义）`], ...fnNames.map((n) => [n, n])],
            step.functionName,
          )
        : element('input', { value: step.functionName ?? '', placeholder: '已发布本体函数名称' });
      fnControl.addEventListener('change', () => {
        step.functionName = fnControl.value;
        markDirty();
        syncGraph({ fit: false });
      });
      const inFields = element('input', {
        value: (step.inputFields ?? []).join(', '),
        placeholder: '留空传入整行，或逗号分隔字段',
        oninput: (e) => {
          const arr = e.target.value.split(',').map((f) => f.trim()).filter(Boolean);
          step.inputFields = arr.length ? arr : undefined;
          markDirty();
        },
      });
      const outFields = element('input', {
        value: (step.outputFields ?? []).join(', '),
        placeholder: '逗号分隔输出字段',
        oninput: (e) => {
          step.outputFields = e.target.value.split(',').map((f) => f.trim()).filter(Boolean);
          markDirty();
          syncGraph({ fit: false });
        },
      });
      formBody = element(
        'div',
        { class: 'pb-step-form' },
        field('WASM 函数名称 (functionName)', fnControl),
        field('输入字段（inputFields，可选）', inFields),
        field('输出字段（outputFields）', outFields),
      );
    }

    return element(
      'div',
      { class: 'pb-inspector-body', 'data-inspector-kind': 'step', 'data-step-kind': step.kind },
      element(
        'div',
        { class: 'pb-inspector-header' },
        element(
          'div',
          {},
          element('span', { class: 'pb-kind-tag', style: `background:#e6f3f0;color:#0f6258;border-color:#9fd0c8` }, `步骤 #${idx + 1} · ${step.kind}`),
          element('h3', {}, meta.label),
        ),
        element(
          'div',
          { class: 'pb-step-order-btns' },
          element('button', { type: 'button', class: 'pb-mini-btn', title: '上移步骤', disabled: idx === 0, onclick: () => moveStep(-1) }, '↑'),
          element('button', { type: 'button', class: 'pb-mini-btn', title: '下移步骤', disabled: idx === draft.definition.steps.length - 1, onclick: () => moveStep(1) }, '↓'),
          button('删除', deleteStep, 'danger'),
        ),
      ),
      element('p', { class: 'subtle' }, meta.description),
      field('步骤 ID（step.id）', stepIdInput),
      formBody,
    );
  };

  const renderExpectationsInspector = () => {
    const exps = draft.definition.expectations || (draft.definition.expectations = []);
    const addSel = select(
      EXPECTATION_KINDS.map((k) => [k, `${EXPECTATION_KIND_META[k].label} (${k})`]),
      'not_null',
    );
    addSel.setAttribute('aria-label', '新增质量规则类型');

    return element(
      'div',
      { class: 'pb-inspector-body', 'data-inspector-kind': 'expectations' },
      element(
        'div',
        { class: 'pb-inspector-header' },
        element(
          'div',
          {},
          element('span', { class: 'pb-kind-tag', style: 'background:#fef5e3;color:#854a08;border-color:#f0cf93' }, 'Data Expectations'),
          element('h3', {}, `数据质量门禁 (${exps.length})`),
        ),
      ),
      element(
        'div',
        { class: 'pb-add-inline' },
        addSel,
        button('+ 添加规则', () => addExpectationRule(addSel.value), 'primary'),
      ),
      exps.length
        ? element(
            'div',
            { class: 'pb-card-list' },
            ...exps.map((exp, eIdx) => {
              const meta = EXPECTATION_KIND_META[exp.kind] || { label: exp.kind };
              const nameIn = element('input', {
                value: exp.name ?? '',
                oninput: (e) => {
                  exp.name = e.target.value;
                  markDirty();
                },
              });
              const failSel = select(
                exp.kind === 'row_count_bounds'
                  ? [['abort_build', '中止构建 (abort_build)']]
                  : [['quarantine_row', '隔离异常行 (quarantine_row)'], ['abort_build', '中止构建 (abort_build)']],
                exp.onFailure || 'quarantine_row',
              );
              failSel.addEventListener('change', () => {
                exp.onFailure = failSel.value;
                markDirty();
                syncGraph({ fit: false });
              });

              const specificFields = [];
              if (['primary_key', 'not_null', 'enum_in', 'regex', 'range'].includes(exp.kind)) {
                const fieldIn = element('input', {
                  value: exp.field ?? '',
                  oninput: (e) => {
                    exp.field = e.target.value;
                    markDirty();
                  },
                });
                specificFields.push(field('校验字段 (field)', fieldIn));
              }
              if (exp.kind === 'enum_in') {
                const valsIn = element('input', {
                  value: (exp.values ?? []).join(', '),
                  placeholder: '逗号分隔允许值',
                  oninput: (e) => {
                    exp.values = e.target.value.split(',').map((v) => parseScalarInput(v)).filter((v) => v !== '');
                    markDirty();
                  },
                });
                specificFields.push(field('允许枚举集合 (values)', valsIn));
              } else if (exp.kind === 'regex') {
                const patIn = element('input', {
                  value: exp.pattern ?? '',
                  oninput: (e) => {
                    exp.pattern = e.target.value;
                    markDirty();
                  },
                });
                specificFields.push(field('正则模式 (pattern)', patIn));
              } else if (exp.kind === 'range') {
                const minIn = element('input', {
                  type: 'number',
                  value: exp.min !== undefined ? String(exp.min) : '',
                  placeholder: '下界 min',
                  oninput: (e) => {
                    exp.min = e.target.value === '' ? undefined : Number(e.target.value);
                    markDirty();
                  },
                });
                const maxIn = element('input', {
                  type: 'number',
                  value: exp.max !== undefined ? String(exp.max) : '',
                  placeholder: '上界 max',
                  oninput: (e) => {
                    exp.max = e.target.value === '' ? undefined : Number(e.target.value);
                    markDirty();
                  },
                });
                specificFields.push(element('div', { class: 'pb-form-row-2' }, field('最小值 (min)', minIn), field('最大值 (max)', maxIn)));
              } else if (exp.kind === 'row_expression') {
                specificFields.push(
                  renderPredicateEditor(exp.predicate, (next, rerender) => {
                    exp.predicate = next;
                    markDirty();
                    if (rerender) renderInspector();
                  }),
                );
              } else if (exp.kind === 'row_count_bounds') {
                const minR = element('input', {
                  type: 'number',
                  min: '0',
                  value: exp.minRows !== undefined ? String(exp.minRows) : '',
                  oninput: (e) => {
                    exp.minRows = e.target.value === '' ? undefined : Number(e.target.value);
                    markDirty();
                  },
                });
                const maxR = element('input', {
                  type: 'number',
                  min: '0',
                  value: exp.maxRows !== undefined ? String(exp.maxRows) : '',
                  oninput: (e) => {
                    exp.maxRows = e.target.value === '' ? undefined : Number(e.target.value);
                    markDirty();
                  },
                });
                const ratioIn = element('input', {
                  type: 'number',
                  min: '0',
                  max: '1',
                  step: '0.05',
                  value: exp.maxQuarantineRatio !== undefined ? String(exp.maxQuarantineRatio) : '',
                  oninput: (e) => {
                    exp.maxQuarantineRatio = e.target.value === '' ? undefined : Number(e.target.value);
                    markDirty();
                  },
                });
                specificFields.push(
                  element('div', { class: 'pb-form-row-2' }, field('最少行数', minR), field('最多行数', maxR)),
                  field('最大隔离比例 (0–1)', ratioIn),
                );
              }

              return element(
                'div',
                { class: 'pb-rule-card' },
                element(
                  'div',
                  { class: 'pb-rule-head' },
                  element('strong', {}, `${meta.label} (${exp.kind})`),
                  button(
                    '移除',
                    () => {
                      exps.splice(eIdx, 1);
                      markDirty();
                      renderTopBar();
                      syncGraph({ fit: false });
                      renderInspector();
                    },
                    'ghost',
                  ),
                ),
                element('div', { class: 'pb-form-row-2' }, field('规则名', nameIn), field('失败策略', failSel)),
                ...specificFields,
              );
            }),
          )
        : empty('尚未配置数据质量门禁规则，可使用上方选择器添加。'),
    );
  };

  const renderTargetInspector = () => {
    const dsOpts = dataSources.length
      ? dataSources.map((ds) => [ds.apiName, `${ds.apiName} → ${ds.objectType}`])
      : [[draft.targetDatasource || '', draft.targetDatasource || '— 暂无可用数据源 —']];
    const dsSel = select(dsOpts, draft.targetDatasource);
    dsSel.setAttribute('aria-label', '目标数据源');
    dsSel.addEventListener('change', () => {
      draft.targetDatasource = dsSel.value;
      activeLineage = null;
      markDirty();
      renderTopBar();
      syncGraph({ fit: false });
      renderInspector();
    });

    const syncSel = select(
      [
        ['upsert', 'upsert（按主键增量合并）'],
        ['replace_datasource', 'replace_datasource（全量原子替换数据源）'],
      ],
      draft.definition.fullSyncBehavior || 'upsert',
    );
    syncSel.setAttribute('aria-label', '全量同步写入策略');
    syncSel.addEventListener('change', () => {
      draft.definition.fullSyncBehavior = syncSel.value;
      markDirty();
      syncGraph({ fit: false });
    });

    const hasEr = Boolean(draft.definition.entityResolution);
    const erCheck = element('input', {
      type: 'checkbox',
      checked: hasEr,
      onchange: (e) => {
        if (e.target.checked) {
          const pk = getTargetObjectType()?.primaryKey || 'id';
          draft.definition.entityResolution = { externalIdField: pk, primaryKeyField: pk };
        } else {
          delete draft.definition.entityResolution;
        }
        markDirty();
        syncGraph({ fit: false });
        renderInspector();
      },
    });

    const erBox = hasEr
      ? element(
          'div',
          { class: 'pb-rule-card' },
          field(
            '外部标识字段 (externalIdField)',
            element('input', {
              value: draft.definition.entityResolution.externalIdField ?? '',
              oninput: (e) => {
                draft.definition.entityResolution.externalIdField = e.target.value;
                markDirty();
              },
            }),
          ),
          field(
            '主键字段 (primaryKeyField)',
            element('input', {
              value: draft.definition.entityResolution.primaryKeyField ?? '',
              oninput: (e) => {
                draft.definition.entityResolution.primaryKeyField = e.target.value;
                markDirty();
              },
            }),
          ),
          field(
            '歧义隔离字段 (可选)',
            element('input', {
              value: draft.definition.entityResolution.quarantineAmbiguousOnField ?? '',
              placeholder: '如 customerName',
              oninput: (e) => {
                draft.definition.entityResolution.quarantineAmbiguousOnField = e.target.value || undefined;
                markDirty();
              },
            }),
          ),
        )
      : null;

    const schedule = getActiveSchedule();
    const dsDef = getTargetDatasourceDef();
    const mappedProps = Object.entries(dsDef?.properties ?? {});

    const inspectPropertyLineage = async (propName) => {
      if (!dsDef) return;
      const staticRes = computeStaticFieldLineage(draft, dsDef, propName);
      let serverEdges = [];
      let serverInputs = [];
      try {
        const res = await service('trace_property_lineage', {
          objectType: dsDef.objectType,
          property: propName,
        });
        serverEdges = res.edges ?? [];
        serverInputs = res.inputFields ?? [];
      } catch {
        // Fallback cleanly to static draft lineage when no build exists or permission unavailable
      }
      activeLineage = {
        objectType: dsDef.objectType,
        property: propName,
        sourcePath: staticRes.sourcePath,
        edges: serverEdges,
        inputFields: serverInputs,
        staticChain: staticRes.chain,
        highlightedNodeIds: staticRes.highlightedNodeIds,
      };
      graphApi?.setSearchMatches(staticRes.highlightedNodeIds);
      renderInspector();
    };

    return element(
      'div',
      { class: 'pb-inspector-body', 'data-inspector-kind': 'target' },
      element(
        'div',
        { class: 'pb-inspector-header' },
        element(
          'div',
          {},
          element('span', { class: 'pb-kind-tag', style: 'background:#eef2ff;color:#3730a3;border-color:#c7d2fe' }, 'Target Output'),
          element('h3', {}, draft.targetDatasource || '目标输出配置'),
        ),
      ),
      field('目标数据源 (targetDatasource)', dsSel),
      field('写入行为 (fullSyncBehavior)', syncSel),
      schedule &&
        element(
          'div',
          { class: 'pb-schedule-card' },
          element('div', { class: 'pb-rule-head' }, element('strong', {}, '自动同步排程'), renderStatusPill(element, schedule.enabled ? '启用中' : '已暂停', schedule.enabled ? 'success' : 'warning')),
          element('div', { class: 'subtle' }, `${schedule.dailyAt ? `每日：${schedule.dailyAt} (${schedule.timezone ?? 'UTC'})` : `间隔：每 ${schedule.intervalSeconds}s`} · 模式：${schedule.mode}${schedule.skipUnchanged ? ' · skipUnchanged' : ''}`),
          element('div', { class: 'subtle' }, '最近可查时间：', syncTime(element, schedule.visibility?.visibleAsOf)),
        ),
      element('label', { class: 'pb-check-row' }, erCheck, '启用实体解析 (EntityResolution)'),
      erBox,
      element(
        'div',
        { class: 'pb-subsection' },
        element(
          'div',
          { class: 'pb-rule-head' },
          element('h4', {}, `字段血缘追溯 (${dsDef?.objectType ?? '—'})`),
          activeLineage &&
            button(
              '清除高亮',
              () => {
                activeLineage = null;
                graphApi?.setSearchMatches(null);
                renderInspector();
              },
              'ghost',
            ),
        ),
        mappedProps.length
          ? element(
              'div',
              { class: 'pb-lineage-props' },
              ...mappedProps.map(([propName, srcPath]) =>
                element(
                  'button',
                  {
                    type: 'button',
                    class: `pb-lineage-prop-btn${activeLineage?.property === propName ? ' active' : ''}`,
                    onclick: () => inspectPropertyLineage(propName),
                  },
                  element('strong', {}, propName),
                  element('span', { class: 'code' }, `← ${srcPath}`),
                ),
              ),
            )
          : element('p', { class: 'subtle' }, '选择目标数据源后可点击任意本体属性高亮上游血缘。'),
        activeLineage &&
          element(
            'div',
            { class: 'pb-lineage-result' },
            element('div', { class: 'pb-lineage-title' }, `${activeLineage.objectType}.${activeLineage.property} 上游血缘`),
            activeLineage.staticChain.length
              ? element(
                  'div',
                  { class: 'pb-lineage-chain' },
                  ...activeLineage.staticChain.map((item) =>
                    element('div', { class: 'pb-lineage-step' }, element('span', { class: 'val-chip code' }, item.stage), item.detail),
                  ),
                )
              : null,
            activeLineage.edges.length
              ? element(
                  'div',
                  { class: 'pb-lineage-live' },
                  element('small', {}, `已登记构建血缘边 (${activeLineage.edges.length})`),
                  ...activeLineage.edges.slice(0, 6).map((e) =>
                    element('div', { class: 'pb-lineage-edge code' }, `${e.sourceRef} → ${e.targetRef}`),
                  ),
                )
              : element('p', { class: 'subtle' }, '当前展示草稿静态血缘路径（执行构建后将同步持久化血缘边）。'),
          ),
      ),
    );
  };

  const renderInspector = () => {
    if (!selectedNodeId) {
      inspectorHost.replaceChildren(
        element(
          'div',
          { class: 'pb-inspector-empty' },
          element('h3', {}, '节点检视器'),
          element('p', { class: 'subtle' }, '点击画布上的任意输入源、变换节点、质量门禁或目标输出卡片，即可编辑其配置、探测样本或追溯字段血缘。'),
        ),
      );
      return;
    }
    if (selectedNodeId.startsWith('input:')) {
      inspectorHost.replaceChildren(renderInputInspector(selectedNodeId.slice(6)));
    } else if (selectedNodeId.startsWith('step:')) {
      inspectorHost.replaceChildren(renderStepInspector(selectedNodeId.slice(5)));
    } else if (selectedNodeId === 'expectations') {
      inspectorHost.replaceChildren(renderExpectationsInspector());
    } else if (selectedNodeId === 'target') {
      inspectorHost.replaceChildren(renderTargetInspector());
    }
  };

  // --- Bottom Collapsible Live Preview & Quarantine Tray ---
  const renderPreviewTray = () => {
    const outRows = previewResult?.sampleEmitted ?? [];
    const qRows = previewResult?.sampleQuarantined ?? [];
    const expReport = previewResult?.expectationReport ?? [];

    const totalIn = previewResult?.inputRows ?? 0;
    const pct = (n) => (totalIn > 0 ? Math.max(n > 0 ? 4 : 0, Math.round((n / totalIn) * 100)) : 0);

    const header = element(
      'div',
      { class: 'pb-tray-header' },
      element(
        'div',
        { class: 'pb-tray-title-group' },
        element(
          'button',
          {
            type: 'button',
            class: 'pb-tray-toggle',
            'aria-expanded': String(!previewTrayCollapsed),
            onclick: () => {
              previewTrayCollapsed = !previewTrayCollapsed;
              renderPreviewTray();
            },
          },
          previewTrayCollapsed ? '▸ 展开干跑预览面板' : '▾ 干跑预览与隔离行工作台',
        ),
        previewResult &&
          element(
            'div',
            { class: 'pb-conservation-pills', 'data-testid': 'pb-row-conservation' },
            element('span', { class: 'pb-stat-chip info' }, `输入 ${previewResult.inputRows}`),
            element('span', { class: 'pb-stat-chip success' }, `输出 ${previewResult.emittedRows}`),
            element('span', { class: 'pb-stat-chip neutral' }, `合并 ${previewResult.mergedRows}`),
            element('span', { class: 'pb-stat-chip neutral' }, `丢弃 ${previewResult.droppedRows}`),
            element(
              'span',
              { class: `pb-stat-chip ${previewResult.quarantinedRows > 0 ? 'warning' : 'neutral'}` },
              `隔离 ${previewResult.quarantinedRows}`,
            ),
            previewResult.aborted && renderStatusPill(element, '门禁中止 (aborted)', 'danger'),
          ),
      ),
      previewResult &&
        element(
          'div',
          { class: 'pb-tray-tabs', role: 'tablist', 'aria-label': '干跑预览结果标签页' },
          element(
            'button',
            {
              type: 'button',
              role: 'tab',
              'aria-selected': String(previewTab === 'output'),
              class: `pb-tab-btn${previewTab === 'output' ? ' active' : ''}`,
              onclick: () => {
                previewTab = 'output';
                previewTrayCollapsed = false;
                renderPreviewTray();
              },
            },
            `输出预览行 (${outRows.length})`,
          ),
          element(
            'button',
            {
              type: 'button',
              role: 'tab',
              'aria-selected': String(previewTab === 'quarantine'),
              class: `pb-tab-btn${previewTab === 'quarantine' ? ' active' : ''}`,
              onclick: () => {
                previewTab = 'quarantine';
                previewTrayCollapsed = false;
                renderPreviewTray();
              },
            },
            `被隔离行 (Quarantine) (${qRows.length})`,
          ),
          element(
            'button',
            {
              type: 'button',
              role: 'tab',
              'aria-selected': String(previewTab === 'expectations'),
              class: `pb-tab-btn${previewTab === 'expectations' ? ' active' : ''}`,
              onclick: () => {
                previewTab = 'expectations';
                previewTrayCollapsed = false;
                renderPreviewTray();
              },
            },
            `期望校验汇总 (${expReport.length})`,
          ),
        ),
    );

    let body = null;
    if (!previewTrayCollapsed) {
      if (previewRunning) {
        body = element('div', { class: 'pb-tray-body' }, element('div', { class: 'spinner' }, '正在执行无副作用干跑预览…'));
      } else if (previewError) {
        body = element(
          'div',
          { class: 'pb-tray-body' },
          element('div', { class: 'pb-error-banner', role: 'alert' }, `干跑预览失败：${previewError}`),
        );
      } else if (!previewResult) {
        body = element(
          'div',
          { class: 'pb-tray-body pb-tray-placeholder' },
          element('span', { class: 'subtle' }, '点击顶部「干跑预览 (Preview)」可在不写入生产本体的情况下试跑当前管道草稿，并将实时行数叠加到 DAG 节点上。'),
          button('立即干跑预览', runDryRunPreview, 'primary'),
        );
      } else if (previewTab === 'output') {
        const cols = [...new Set(outRows.flatMap((r) => Object.keys(r || {})))];
        body = element(
          'div',
          { class: 'pb-tray-body', 'data-testid': 'pb-preview-output-panel' },
          cols.length
            ? element(
                'div',
                { class: 'pb-col-pills' },
                ...cols.map((c) => element('span', { class: 'pb-col-pill' }, c)),
              )
            : null,
          outRows.length
            ? element(
                'div',
                { class: 'pb-tray-table-wrap' },
                table(
                  cols,
                  outRows.map((row) =>
                    cols.map((c) => {
                      const v = row[c];
                      if (v === null || v === undefined) return element('span', { class: 'val-null' }, '—');
                      if (typeof v === 'object') return element('span', { class: 'code' }, JSON.stringify(v));
                      return String(v);
                    }),
                  ),
                ),
              )
            : empty('本次干跑预览没有产出有效输出行。'),
        );
      } else if (previewTab === 'quarantine') {
        body = element(
          'div',
          { class: 'pb-tray-body', 'data-testid': 'pb-preview-quarantine-panel' },
          qRows.length
            ? element(
                'div',
                { class: 'pb-tray-table-wrap' },
                table(
                  ['行定位', '期望 / 错误码', '隔离原因', '原始行数据'],
                  qRows.map((q) => [
                    element('span', { class: 'code' }, q.rowLocator),
                    renderStatusPill(element, q.reasonCode, 'warning', q.reasonCode),
                    q.reasonDetail || '—',
                    element('span', { class: 'code pb-raw-json' }, JSON.stringify(q.rawRow ?? {})),
                  ]),
                ),
              )
            : empty('本次干跑预览没有被隔离的异常行。'),
        );
      } else {
        body = element(
          'div',
          { class: 'pb-tray-body', 'data-testid': 'pb-preview-expectations-panel' },
          element(
            'div',
            { class: 'pb-conservation-bar', title: `输入 ${totalIn} = 输出 ${previewResult.emittedRows} + 合并 ${previewResult.mergedRows} + 丢弃 ${previewResult.droppedRows} + 隔离 ${previewResult.quarantinedRows}` },
            previewResult.emittedRows > 0 && element('span', { class: 'pb-bar-seg success', style: `width:${pct(previewResult.emittedRows)}%` }),
            previewResult.mergedRows > 0 && element('span', { class: 'pb-bar-seg info', style: `width:${pct(previewResult.mergedRows)}%` }),
            previewResult.droppedRows > 0 && element('span', { class: 'pb-bar-seg neutral', style: `width:${pct(previewResult.droppedRows)}%` }),
            previewResult.quarantinedRows > 0 && element('span', { class: 'pb-bar-seg warning', style: `width:${pct(previewResult.quarantinedRows)}%` }),
          ),
          expReport.length
            ? element(
                'div',
                { class: 'pb-exp-summary-list' },
                ...expReport.map((r) =>
                  element(
                    'div',
                    { class: `pb-exp-pill-row ${r.passed ? 'pass' : 'fail'}` },
                    renderStatusPill(element, r.passed ? '通过' : `失败 (${r.failedCount})`, r.passed ? 'success' : 'danger'),
                    element('strong', {}, r.name),
                    element('span', { class: 'val-chip code' }, r.kind),
                    element('span', { class: 'subtle' }, r.onFailure === 'abort_build' ? '策略：中止构建' : '策略：隔离异常行'),
                    r.detail && element('span', { class: 'subtle' }, r.detail),
                  ),
                ),
              )
            : empty('本次管道未配置数据质量期望规则。'),
        );
      }
    }

    previewTrayHost.replaceChildren(header, body);
  };

  // Close menus on outside click
  const onDocClick = (e) => {
    if (openMenu && !e.target.closest?.('.pb-menu-wrap')) {
      openMenu = null;
      renderTopBar();
    }
  };
  document.addEventListener('click', onDocClick);

  // Initial render
  renderTopBar();
  syncGraph({ fit: true });
  renderInspector();
  renderPreviewTray();

  return {
    destroy() {
      document.removeEventListener('click', onDocClick);
      destroyGraph();
    },
    getDraft: () => draft,
    loadDraft(draftSpec, nextPreview = null, stagedMap = null) {
      draft = createDraftFromAiFdeSpec(draftSpec, { connections, dataSources });
      stagedInputs.clear();
      if (stagedMap instanceof Map) {
        for (const [alias, staged] of stagedMap.entries()) {
          if (alias && staged) stagedInputs.set(alias, staged);
        }
      } else if (stagedMap && typeof stagedMap === 'object') {
        for (const [alias, staged] of Object.entries(stagedMap)) {
          if (alias && staged) stagedInputs.set(alias, staged);
        }
      }
      if (draftSpec?.stagedUpload && draft.definition.primaryInput) {
        stagedInputs.set(draft.definition.primaryInput, draftSpec.stagedUpload);
      }
      previewResult = nextPreview ?? null;
      previewError = null;
      previewTrayCollapsed = false;
      selectedNodeId = draft.definition.steps.length
        ? `step:${draft.definition.steps[0].id}`
        : draft.definition.inputs.length
          ? `input:${draft.definition.inputs[0].alias}`
          : 'target';
      renderTopBar();
      syncGraph({ fit: true });
      renderInspector();
      renderPreviewTray();
    },
    selectNode(nodeId) {
      selectedNodeId = nodeId;
      graphApi?.setSelection({ nodeId });
      renderInspector();
    },
  };
}
