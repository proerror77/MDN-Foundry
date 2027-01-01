import { autoMatchColumns } from './import-wizard.js';
import { cleanDefinitionForSubmission, STEP_KINDS } from './pipeline-builder.js';

export const MAX_TEXT_ATTACHMENT_BYTES = 256 * 1024;
export const MAX_AUTONOMOUS_LOOP_ITERATIONS = 3;

const DRAWER_WIDTH_STORAGE_KEY = 'foundry_workbench_aifde_width';
const DRAWER_DEFAULT_WIDTH = 384;
const DRAWER_MIN_WIDTH = 340;
const DRAWER_MAX_WIDTH = 640;

const STRUCTURED_EXTENSIONS = new Set(['csv', 'tsv', 'jsonl', 'ndjson']);
const TEXT_EXTENSIONS = new Set(['md', 'markdown', 'txt', 'yaml', 'yml', 'sql']);

export const DEFAULT_AIFDE_MODES = [
  {
    id: 'ontology_assistant',
    label: '本体业务助手',
    enLabel: 'Ontology Assistant',
    scopePill: '业务查改 · 受控确认',
    description: '日常业务对象问答、关系补充与受控 Action 操作（写入变更前先人工确认）',
    isolation: 'governed_action_confirm',
    readOnly: false,
    placeholder: '直接对话查询对象、补充关系或触发受控业务操作（例如：“蔡詩穎 这是我妈”）…',
  },
  {
    id: 'data_integration',
    label: '数据集成',
    enLabel: 'Data Integration',
    scopePill: '隔离草稿 · 仅干跑',
    description: 'CSV/JSON 探查、Pipeline Builder DAG 生成、干跑自修与画布载入',
    isolation: 'draft_dry_run_only',
    readOnly: false,
    placeholder: '描述管道变换/清洗要求，或直接点击上方「AI FDE 生成管道并干跑自修」…',
  },
  {
    id: 'ontology_editing',
    label: '本体建模',
    enLabel: 'Ontology Editing',
    scopePill: '隔离分支 · 不直写主干',
    description: '自然语言 Schema 补丁、隔离 Branch 校验自修、结构化 Diff 与四眼提案',
    isolation: 'isolated_branch_only',
    readOnly: false,
    placeholder: '描述要修改的对象类型、字段或关系（仅在隔离分支校验，绝不直写 main）…',
  },
  {
    id: 'functions_editing',
    label: '函数编写',
    enLabel: 'Functions Editing',
    scopePill: '隔离沙箱 · 仅单测',
    description: '对话式起草 Foundry 行变换/查询函数与单元测试，隔离沙箱自修后提交四眼提案',
    isolation: 'sandbox_only',
    readOnly: false,
    placeholder: '描述要编写的行变换或查询函数逻辑与单测断言（仅在隔离沙箱验证）…',
  },
  {
    id: 'workshop_builder',
    label: '应用构建',
    enLabel: 'Workshop Builder',
    scopePill: '只读预览 · 不落库',
    description: '声明式 Workshop 视图生成、本体绑定校验自修、工作台一键只读预览与四眼提案',
    isolation: 'preview_only',
    readOnly: false,
    placeholder: '描述要构建的 Workshop 业务视图（KPI、列表、筛选器、检视字段与绑定操作）…',
  },
  {
    id: 'governance_triage',
    label: '治理排查',
    enLabel: 'Governance Triage',
    scopePill: '只读分析 · 根因定位',
    description: 'Machinery 流程 SLA 违规、隔离行根因定位与下游依赖影响分析',
    isolation: 'read_only',
    readOnly: true,
    placeholder: '询问构建失败、隔离行根因、SLA 瓶颈或变更影响面…',
  },
  {
    id: 'exploration',
    label: '只读探索',
    enLabel: 'Exploration',
    scopePill: '只读探索 · 问答/SQL',
    description: '只读问答、本体结构/关系解释与 Ontology SQL 草案生成（一键载入 SQL Studio）',
    isolation: 'read_only',
    readOnly: true,
    placeholder: '询问本体结构、业务含义，或要求生成只读 Ontology SQL 查询…',
  },
  {
    id: 'evolve',
    label: 'AIP 演进',
    enLabel: 'AIP Evolve',
    scopePill: '隔离试验 · 候选版本',
    description: '协调多专家 AI FDE 团队在隔离 Scenario 中对已发布工作流认知步骤执行基线与候选对比试验，生成带证据的四眼提案并受控发布',
    isolation: 'trial_scenario_only',
    readOnly: false,
    placeholder: '输入演进目标、模型迁移限制或补充指令（仅在隔离试验 Scenario 中验证，绝不直写生产版本）…',
  },
];

export const TERMINAL_TURN_STATUSES = new Set([
  'requires_action',
  'blocked',
  'completed',
  'failed',
  'cancelled',
  'idle',
]);

export function isTerminalTurnStatus(status) {
  const normalized = String(status ?? '').trim().toLowerCase();
  if (normalized === 'canceled') return true;
  return TERMINAL_TURN_STATUSES.has(normalized);
}

/**
 * Context-aware default AI FDE mode routing by active Workbench page.
 */
export function resolveDefaultModeForPage(page) {
  const p = String(page ?? '').trim();
  if (p === 'objects' || p === 'graph' || p === 'solutionViews' || p === 'published') {
    return 'ontology_assistant';
  }
  if (p === 'pipelines' || p === 'dataSources' || p === 'imports') {
    return 'data_integration';
  }
  if (p === 'model' || p === 'branches') {
    return 'ontology_editing';
  }
  if (p === 'functionInvocations' || p === 'functions') {
    return 'functions_editing';
  }
  if (
    p === 'alerts' ||
    p === 'machinery' ||
    p === 'audit' ||
    p === 'processes' ||
    p === 'rules' ||
    p === 'governanceBundles'
  ) {
    return 'governance_triage';
  }
  if (p === 'sqlStudio') {
    return 'exploration';
  }
  if (p === 'aipEvolve') {
    return 'evolve';
  }
  return 'ontology_assistant';
}

export function safeJsonPreview(value, maxLen = 80, fallback = '未指定') {
  if (value === undefined) return fallback;
  try {
    const serialized = JSON.stringify(value);
    if (typeof serialized !== 'string') return fallback;
    return serialized.length > maxLen ? serialized.slice(0, maxLen) : serialized;
  } catch {
    return String(value ?? fallback).slice(0, maxLen);
  }
}

const MODE_BY_ID = new Map(DEFAULT_AIFDE_MODES.map((m) => [m.id, m]));
const VALID_STEP_KINDS = new Set(STEP_KINDS);

const PAGE_LABELS = {
  solutionViews: '业务应用',
  published: '已发布流程',
  objects: '对象探索',
  sqlStudio: 'SQL Studio',
  graph: '关系与模拟',
  scenarios: '方案比较',
  functionInvocations: '函数调用',
  pipelines: '数据管道',
  model: '本体建模',
  rules: '规则与监测',
  processes: '流程运行',
  governanceBundles: '变更与门禁',
  aipEvolve: 'AIP Evolve',
  organizations: '组织与协作',
};

const PROPOSAL_STATUS_META = {
  draft: { label: '草稿', tone: 'neutral' },
  awaiting_human_approval: { label: '待人工审批', tone: 'warning' },
  requires_action: { label: '待确认操作', tone: 'warning' },
  approved: { label: '已批准', tone: 'success' },
  applied: { label: '已受控落地', tone: 'success' },
  rejected: { label: '已驳回', tone: 'danger' },
  continued: { label: '已继续执行', tone: 'info' },
  completed: { label: '已完成', tone: 'success' },
  cancelled: { label: '已取消', tone: 'neutral' },
  blocked: { label: '门禁阻塞', tone: 'danger' },
  gate_blocked: { label: '门禁阻塞', tone: 'danger' },
  failed: { label: '执行失败', tone: 'danger' },
  execution_failed: { label: '落地失败', tone: 'danger' },
};

const ARTIFACT_KIND_META = {
  pipeline_draft: { label: '管道草案', tone: 'info', targetOp: 'register_pipeline', applyable: true },
  ontology_branch: { label: '本体分支', tone: 'warning', targetOp: 'merge_branch', applyable: true },
  wasm_function: { label: '函数代码', tone: 'info', targetOp: 'register_function_component', applyable: true },
  workshop_view: { label: 'Workshop 视图', tone: 'info', targetOp: 'save_workshop_view', applyable: true },
  workflow_revision: { label: '工作流候选版本', tone: 'info', targetOp: 'publish_workflow_candidate', applyable: true },
  read_only_analysis: { label: '只读分析', tone: 'neutral', targetOp: null, applyable: false },
};

export function formatArtifactKind(kind) {
  if (!kind) return null;
  return ARTIFACT_KIND_META[kind] ?? { label: String(kind), tone: 'neutral', targetOp: null, applyable: false };
}

/**
 * `mdn-jcs-v1` (RFC 8785) canonical JSON, identical to the gateway's `canonicalizeArtifactJson`
 * (`packages/core/canonical-json.ts`) for the anti-TOCTOU SHA-256 check. Keys are written in sorted
 * order directly: a rebuilt object would let integer-like keys such as "9" and "10" reorder.
 */
export function canonicalizeArtifactJson(value) {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return '[' + value.map(canonicalizeArtifactJson).join(',') + ']';
  const keys = Object.keys(value).filter((key) => value[key] !== undefined).sort();
  return '{' + keys.map((key) => JSON.stringify(key) + ':' + canonicalizeArtifactJson(value[key])).join(',') + '}';
}

export async function computeArtifactDigestHex(artifact) {
  if (!artifact || typeof artifact !== 'object' || Array.isArray(artifact)) return null;
  const subtle = globalThis.crypto?.subtle;
  if (!subtle) return null;
  const bytes = new TextEncoder().encode(canonicalizeArtifactJson(artifact));
  const hashBuf = await subtle.digest('SHA-256', bytes);
  return Array.from(new Uint8Array(hashBuf), (b) => b.toString(16).padStart(2, '0')).join('');
}

export function formatShortDigest(digest) {
  const raw = String(digest ?? '').trim();
  if (!raw) return '—';
  if (raw.length <= 16) return raw;
  return `${raw.slice(0, 8)}…${raw.slice(-6)}`;
}

function summarizePipelineStepDetail(step) {
  if (!step || typeof step !== 'object') return '';
  if (step.kind === 'map_fields' && Array.isArray(step.mappings)) {
    const fields = step.mappings.map((m) => m?.targetField ?? m?.target_field).filter(Boolean);
    return `映射 ${fields.length} 字段${fields.length ? ` (${fields.slice(0, 4).join(', ')}${fields.length > 4 ? '…' : ''})` : ''}`;
  }
  if (step.kind === 'normalize' && Array.isArray(step.rules)) {
    const fields = step.rules.map((r) => r?.field).filter(Boolean);
    return `标准化 ${fields.join(', ')}`;
  }
  if (step.kind === 'deduplicate' && Array.isArray(step.keys)) {
    return `按 [${step.keys.filter(Boolean).join(', ')}] 去重 (${step.onDuplicate ?? step.on_duplicate ?? 'keep_first'})`;
  }
  if (step.kind === 'filter') {
    return step.predicate?.field ? `过滤字段 ${step.predicate.field}` : '条件过滤';
  }
  if (step.kind === 'derive') {
    const targetField = step.targetField ?? step.target_field;
    return targetField ? `派生字段 ${targetField}` : '字段派生';
  }
  return typeof step.description === 'string' ? step.description : '';
}

function normalizeDiffOp(rawOp) {
  const op = String(rawOp ?? '').toLowerCase();
  if (op === 'remove' || op === 'removed' || op === 'delete' || op === 'deleted' || op === '-') return 'remove';
  if (op === 'modify' || op === 'modified' || op === 'update' || op === 'updated' || op === 'change' || op === '~') return 'modify';
  return 'add';
}

/**
 * Build a deterministic, structured, color-coded diff model for a proposal card
 * covering pipeline_draft (inputs, steps, expectations, target),
 * ontology_branch (objectTypes, properties, linkTypes, actions),
 * wasm_function, and workshop_view. Never throws on malformed/snake_case payloads.
 */
export function buildStructuredProposalDiff(proposal) {
  if (!proposal || typeof proposal !== 'object') return null;
  try {
    const artifact = proposal.artifact && typeof proposal.artifact === 'object' ? proposal.artifact : null;
    const rawDiffSummary = proposal.diff_summary ?? proposal.diffSummary;
    const diffSummary = rawDiffSummary && typeof rawDiffSummary === 'object' ? rawDiffSummary : null;
    const kind = artifact?.kind ?? diffSummary?.kind ?? null;
    if (!artifact && !diffSummary) return null;

    const sections = [];
    const counts = { add: 0, modify: 0, remove: 0 };
    const pushSection = (title, rows) => {
      if (!Array.isArray(rows) || !rows.length) return;
      for (const row of rows) {
        if (row.op === 'add') counts.add += 1;
        else if (row.op === 'modify') counts.modify += 1;
        else if (row.op === 'remove') counts.remove += 1;
      }
      sections.push({ title, rows });
    };

    if (kind === 'pipeline_draft') {
      const spec = artifact?.spec && typeof artifact.spec === 'object' ? artifact.spec : artifact ?? {};
      const def = spec.definition && typeof spec.definition === 'object' ? spec.definition : {};
      const name = spec.name ?? diffSummary?.name ?? 'pipeline';
      const version = spec.version ?? diffSummary?.version ?? '1.0.0';
      const targetDatasource =
        spec.targetDatasource ??
        spec.target_datasource ??
        diffSummary?.target_datasource ??
        diffSummary?.targetDatasource ??
        '—';

      const targetRows = [
        {
          op: 'add',
          tag: '注册管道',
          name: `${name}@${version}`,
          detail: `目标数据源 → ${targetDatasource}`,
        },
      ];
      for (const inp of Array.isArray(def.inputs) ? def.inputs : []) {
        if (!inp || typeof inp !== 'object') continue;
        targetRows.push({
          op: 'add',
          tag: '输入源',
          name: String(inp.alias ?? 'raw'),
          detail: `连接 ${inp.connectionName ?? inp.connection_name ?? '—'}`,
        });
      }
      pushSection('管道目标与输入', targetRows);

      const modifiedStepIds = new Set(
        Array.isArray(diffSummary?.modified_steps)
          ? diffSummary.modified_steps
          : Array.isArray(diffSummary?.modifiedSteps)
            ? diffSummary.modifiedSteps
            : [],
      );
      const stepRows = [];
      for (const step of Array.isArray(def.steps) ? def.steps : []) {
        if (!step || typeof step !== 'object') continue;
        stepRows.push({
          op: modifiedStepIds.has(step.id) ? 'modify' : 'add',
          tag: String(step.kind ?? 'step'),
          name: String(step.id ?? step.kind ?? 'step'),
          detail: summarizePipelineStepDetail(step),
        });
      }
      const removedSteps = Array.isArray(diffSummary?.removed_steps)
        ? diffSummary.removed_steps
        : Array.isArray(diffSummary?.removedSteps)
          ? diffSummary.removedSteps
          : [];
      for (const removedId of removedSteps) {
        if (removedId == null) continue;
        stepRows.push({
          op: 'remove',
          tag: '移除步骤',
          name: String(removedId),
          detail: '从管道 DAG 移除',
        });
      }
      pushSection(`变换步骤 (${stepRows.length})`, stepRows);

      const expRows = [];
      for (const exp of Array.isArray(def.expectations) ? def.expectations : []) {
        if (!exp || typeof exp !== 'object') continue;
        expRows.push({
          op: 'add',
          tag: String(exp.kind ?? 'expectation'),
          name: String(exp.name ?? exp.field ?? 'check'),
          detail: `字段 ${exp.field ?? '—'} · 失败动作 ${exp.onFailure ?? exp.on_failure ?? 'quarantine_row'}`,
        });
      }
      const removedExps = Array.isArray(diffSummary?.removed_expectations)
        ? diffSummary.removed_expectations
        : Array.isArray(diffSummary?.removedExpectations)
          ? diffSummary.removedExpectations
          : [];
      for (const removedExp of removedExps) {
        if (removedExp == null) continue;
        expRows.push({
          op: 'remove',
          tag: '移除门禁',
          name: String(removedExp),
          detail: '已移除的质量门禁',
        });
      }
      pushSection(`数据质量门禁 (${expRows.length})`, expRows);

      if (Array.isArray(diffSummary?.changes) && diffSummary.changes.length) {
        const changeRows = diffSummary.changes
          .filter((c) => c && typeof c === 'object')
          .map((c) => ({
            op: normalizeDiffOp(c.op ?? c.action),
            tag: String(c.kind ?? c.section ?? '变更'),
            name: String(c.name ?? c.path ?? ''),
            detail: String(c.detail ?? c.description ?? ''),
          }));
        pushSection('附加差异项', changeRows);
      }
    } else if (
      kind === 'ontology_branch' ||
      diffSummary?.entries ||
      diffSummary?.items ||
      diffSummary?.added_object_types ||
      diffSummary?.objectTypes
    ) {
      const objectRows = [];
      const linkRows = [];
      const actionRows = [];
      const seen = new Set();
      const pushUnique = (targetList, row) => {
        const key = `${row.op}|${row.tag}|${row.name}`;
        if (seen.has(key)) return;
        seen.add(key);
        targetList.push(row);
      };

      const routeEntry = (entry) => {
        if (!entry || typeof entry !== 'object') return;
        const op = normalizeDiffOp(entry.op ?? entry.action);
        const rawKind = String(entry.kind ?? 'objectType');
        const name = String(entry.name ?? entry.apiName ?? entry.api_name ?? '');
        const detail = String(entry.detail ?? entry.description ?? '');
        if (/link/i.test(rawKind)) {
          pushUnique(linkRows, { op, tag: '关系类型', name, detail });
        } else if (/action/i.test(rawKind)) {
          pushUnique(actionRows, { op, tag: '操作', name, detail });
        } else if (/prop/i.test(rawKind)) {
          pushUnique(objectRows, { op, tag: '属性', name, detail });
        } else {
          pushUnique(objectRows, { op, tag: '对象类型', name, detail });
        }
      };

      if (Array.isArray(diffSummary?.entries)) {
        for (const entry of diffSummary.entries) routeEntry(entry);
      }
      if (Array.isArray(diffSummary?.items)) {
        for (const entry of diffSummary.items) routeEntry(entry);
      }
      for (const name of Array.isArray(diffSummary?.added_object_types) ? diffSummary.added_object_types : []) {
        pushUnique(objectRows, { op: 'add', tag: '对象类型', name: String(name), detail: '新增对象类型定义' });
      }
      const updatedTypes = [
        ...(Array.isArray(diffSummary?.updated_object_types) ? diffSummary.updated_object_types : []),
        ...(Array.isArray(diffSummary?.modified_object_types) ? diffSummary.modified_object_types : []),
      ];
      for (const name of updatedTypes) {
        const typeName = String(name);
        const hasDetailAlready = objectRows.some(
          (r) => r.name === typeName || r.name.startsWith(`${typeName}.`),
        );
        if (!hasDetailAlready) {
          pushUnique(objectRows, { op: 'modify', tag: '对象类型', name: typeName, detail: '更新属性或元数据' });
        }
      }
      for (const name of Array.isArray(diffSummary?.removed_object_types) ? diffSummary.removed_object_types : []) {
        pushUnique(objectRows, { op: 'remove', tag: '对象类型', name: String(name), detail: '删除对象类型' });
      }
      for (const name of Array.isArray(diffSummary?.added_link_types) ? diffSummary.added_link_types : []) {
        pushUnique(linkRows, { op: 'add', tag: '关系类型', name: String(name), detail: '新增本体关系' });
      }
      for (const name of Array.isArray(diffSummary?.updated_link_types) ? diffSummary.updated_link_types : []) {
        pushUnique(linkRows, { op: 'modify', tag: '关系类型', name: String(name), detail: '更新关系配置' });
      }
      for (const name of Array.isArray(diffSummary?.removed_link_types) ? diffSummary.removed_link_types : []) {
        pushUnique(linkRows, { op: 'remove', tag: '关系类型', name: String(name), detail: '删除关系类型' });
      }
      for (const name of Array.isArray(diffSummary?.added_action_types) ? diffSummary.added_action_types : []) {
        pushUnique(actionRows, { op: 'add', tag: '操作', name: String(name), detail: '新增受控操作' });
      }
      for (const name of Array.isArray(diffSummary?.removed_action_types) ? diffSummary.removed_action_types : []) {
        pushUnique(actionRows, { op: 'remove', tag: '操作', name: String(name), detail: '删除操作定义' });
      }

      // Support structured objectTypes / properties / linkTypes / actions lists if supplied directly
      for (const ot of Array.isArray(diffSummary?.objectTypes) ? diffSummary.objectTypes : []) {
        if (ot == null) continue;
        routeEntry(typeof ot === 'string' ? { op: 'add', kind: 'objectType', name: ot } : { kind: 'objectType', ...ot });
      }
      for (const pr of Array.isArray(diffSummary?.properties) ? diffSummary.properties : []) {
        if (pr == null) continue;
        routeEntry(typeof pr === 'string' ? { op: 'add', kind: 'property', name: pr } : { kind: 'property', ...pr });
      }
      for (const lt of Array.isArray(diffSummary?.linkTypes) ? diffSummary.linkTypes : []) {
        if (lt == null) continue;
        routeEntry(typeof lt === 'string' ? { op: 'add', kind: 'linkType', name: lt } : { kind: 'linkType', ...lt });
      }
      for (const act of Array.isArray(diffSummary?.actions) ? diffSummary.actions : []) {
        if (act == null) continue;
        routeEntry(typeof act === 'string' ? { op: 'add', kind: 'action', name: act } : { kind: 'action', ...act });
      }

      pushSection(`对象类型与属性 (${objectRows.length})`, objectRows);
      pushSection(`关系类型 (${linkRows.length})`, linkRows);
      pushSection(`受控操作 (${actionRows.length})`, actionRows);
    } else if (kind === 'wasm_function') {
      const spec = artifact?.spec && typeof artifact.spec === 'object' ? artifact.spec : artifact ?? {};
      const fnName = spec.name ?? diffSummary?.name ?? 'function';
      const fnVersion = spec.version ?? diffSummary?.version ?? '1.0.0';
      const fnKind = spec.functionKind ?? spec.function_kind ?? diffSummary?.function_kind ?? diffSummary?.functionKind ?? 'row_transform';
      const fnLang = String(spec.language ?? diffSummary?.language ?? 'javascript');
      const sourceText = typeof spec.source === 'string' ? spec.source : '';
      const lineCount = sourceText ? sourceText.split(/\r?\n/).length : Number(diffSummary?.source_lines ?? diffSummary?.sourceLines ?? 0);
      const tests = Array.isArray(spec.testCases)
        ? spec.testCases
        : Array.isArray(spec.test_cases)
          ? spec.test_cases
          : [];
      pushSection('函数组件定义', [
        {
          op: 'add',
          tag: fnKind === 'query_function' ? '查询函数' : '行变换函数',
          name: `${fnName}@${fnVersion}`,
          detail: `${fnLang.toUpperCase()} · ${lineCount} 行 · SHA-256 ${formatShortDigest(spec.sourceDigest ?? spec.source_digest)}`,
        },
      ]);
      const validTests = tests.filter((tc) => tc && typeof tc === 'object');
      if (validTests.length) {
        pushSection(
          `沙箱单元测试 (${validTests.length})`,
          validTests.map((tc) => {
            const expected = tc.expectedOutput !== undefined ? tc.expectedOutput : tc.expected_output;
            return {
              op: 'add',
              tag: '单测',
              name: String(tc.name ?? 'case'),
              detail: `期望输出 ${safeJsonPreview(expected, 80, '未指定')}`,
            };
          }),
        );
      }
    } else if (kind === 'workshop_view') {
      const spec =
        (artifact?.view_spec && typeof artifact.view_spec === 'object' && artifact.view_spec) ||
        (artifact?.viewSpec && typeof artifact.viewSpec === 'object' && artifact.viewSpec) ||
        (artifact?.spec && typeof artifact.spec === 'object' && artifact.spec) ||
        artifact ||
        {};
      const appId = spec.id ?? diffSummary?.id ?? 'workshop-view';
      const appTitle = spec.title ?? diffSummary?.title ?? appId;
      const appVersion = spec.version ?? diffSummary?.version ?? '1.0.0';
      const objectType = spec.objectType ?? spec.object_type ?? diffSummary?.object_type ?? diffSummary?.objectType ?? '—';
      pushSection('Workshop 应用定义', [
        {
          op: 'add',
          tag: 'SolutionView',
          name: `${appTitle} (${appId}@${appVersion})`,
          detail: `主对象类型 → ${objectType}`,
        },
      ]);
      const views = Array.isArray(spec.views) ? spec.views.filter((v) => v && typeof v === 'object') : [];
      const kpiRows = views
        .filter((v) => v.kind === 'metric')
        .map((v) => {
          const vOt = v.objectType ?? v.object_type ?? objectType;
          const whereStr =
            v.where && typeof v.where === 'object' && Object.keys(v.where).length
              ? ` · ${safeJsonPreview(v.where, 120, '{}')}`
              : '';
          return {
            op: 'add',
            tag: 'KPI',
            name: String(v.title ?? v.id ?? 'kpi'),
            detail: `${vOt}${whereStr}`,
          };
        });
      const listRows = views
        .filter((v) => v.kind !== 'metric' && v.kind !== 'action_form')
        .map((v) => ({
          op: 'add',
          tag: String(v.kind ?? 'view'),
          name: String(v.title ?? v.id ?? 'view'),
          detail: `${v.objectType ?? v.object_type ?? objectType} · 列 [${(Array.isArray(v.columns) ? v.columns : []).join(', ')}]`,
        }));
      const actionRows = (Array.isArray(spec.actions) ? spec.actions : [])
        .filter((act) => act != null)
        .map((act) => ({
          op: 'add',
          tag: '绑定操作',
          name: String(act),
          detail: `绑定对象 ${objectType}`,
        }));
      pushSection(`实时指标 KPI (${kpiRows.length})`, kpiRows);
      pushSection(`列表与检视视图 (${listRows.length})`, listRows);
      pushSection(`绑定本体操作 (${actionRows.length})`, actionRows);
    } else if (diffSummary && typeof diffSummary === 'object') {
      const genericRows = [];
      for (const [k, v] of Object.entries(diffSummary)) {
        if (k === 'summary' || k === 'kind') continue;
        if (typeof v === 'string' || typeof v === 'number' || typeof v === 'boolean') {
          genericRows.push({ op: 'modify', tag: k, name: String(v), detail: '' });
        }
      }
      pushSection('变更概要', genericRows);
    }

    return {
      kind,
      summary: diffSummary?.summary || proposal.generated_changes?.summary || proposal.generatedChanges?.summary || '',
      counts,
      sections,
    };
  } catch {
    return null;
  }
}

export function formatVerificationReceiptSummary(proposal) {
  try {
    const rec = proposal?.verification_receipt ?? proposal?.verificationReceipt;
    if (!rec || typeof rec !== 'object') return null;
    const kind = proposal?.artifact?.kind ?? proposal?.diff_summary?.kind ?? proposal?.diffSummary?.kind ?? null;
    const verified = rec.verified === true;
    const iterations = Number(rec.iterations ?? 1);
    const pills = [];

    if (kind === 'pipeline_draft') {
      const quarantined = Number(rec.quarantined_rows ?? rec.quarantinedRows ?? 0);
      const emitted = rec.emitted_rows ?? rec.emittedRows;
      const inputRows = rec.input_rows ?? rec.inputRows;
      const expPassed = rec.expectations_passed ?? rec.expectationsPassed;
      const expTotal = rec.expectations_total ?? rec.expectationsTotal;
      if (inputRows !== undefined) pills.push({ text: `输入 ${inputRows} 行`, tone: 'neutral' });
      if (emitted !== undefined) pills.push({ text: `输出 ${emitted} 行`, tone: 'ok' });
      if (expTotal !== undefined) pills.push({ text: `门禁 ${expPassed ?? 0}/${expTotal}`, tone: expPassed === expTotal ? 'ok' : 'warn' });
      pills.push({ text: `隔离 ${quarantined} 行`, tone: quarantined === 0 ? 'ok' : 'warn' });
      return {
        verified,
        tone: verified ? 'ok' : 'warn',
        headline: verified
          ? `干跑校验通过 · ${iterations} 轮自修 · ${quarantined} 隔离`
          : `干跑校验未通过 · ${iterations} 轮 · ${quarantined} 隔离`,
        pills,
      };
    }

    if (kind === 'ontology_branch') {
      const candidate =
        rec.candidate_release ??
        rec.candidateRelease ??
        rec.candidate_digest ??
        rec.candidateDigest ??
        proposal?.artifact?.candidate_digest ??
        proposal?.artifact?.candidate_release;
      const branchName = proposal?.artifact?.branch_name ?? proposal?.artifact?.branchName;
      const rev = rec.revision ?? proposal?.artifact?.revision;
      if (branchName) pills.push({ text: `分支 ${branchName}`, tone: 'neutral' });
      if (rev !== undefined) pills.push({ text: `r${rev}`, tone: 'neutral' });
      if (candidate) pills.push({ text: `候选 ${formatShortDigest(candidate)}`, tone: 'ok' });
      if (rec.main_untouched !== false && rec.mainUntouched !== false) pills.push({ text: '主干未修改', tone: 'ok' });
      return {
        verified,
        tone: verified ? 'ok' : 'warn',
        headline: verified
          ? `隔离分支校验通过 · ${iterations} 轮自修${candidate ? ` · 候选 ${formatShortDigest(candidate)}` : ''}`
          : `隔离分支校验未通过 · ${iterations} 轮`,
        pills,
      };
    }

    if (kind === 'wasm_function') {
      const passed = Number(rec.passed_count ?? rec.passedCount ?? 0);
      const total = Number(rec.total_count ?? rec.totalCount ?? 0);
      const srcDigest = rec.source_digest ?? rec.sourceDigest ?? proposal?.artifact?.source_digest ?? proposal?.artifact?.sourceDigest;
      pills.push({ text: `单测 ${passed}/${total}`, tone: passed === total && total > 0 ? 'ok' : 'warn' });
      if (srcDigest) pills.push({ text: `源码 ${formatShortDigest(srcDigest)}`, tone: 'neutral' });
      pills.push({ text: '零副作用沙箱', tone: 'ok' });
      return {
        verified,
        tone: verified ? 'ok' : 'warn',
        headline: verified
          ? `沙箱编译与单测通过 · ${iterations} 轮自修 · ${passed}/${total} 通过`
          : `沙箱单测未通过 · ${iterations} 轮 · ${passed}/${total} 通过`,
        pills,
      };
    }

    if (kind === 'workshop_view') {
      const viewSpec = proposal?.artifact?.view_spec ?? proposal?.artifact?.viewSpec;
      const viewCount = Number(rec.view_count ?? rec.views_count ?? rec.viewCount ?? viewSpec?.views?.length ?? 0);
      const kpiCount = Number(rec.kpi_count ?? rec.kpiCount ?? viewSpec?.kpis?.length ?? 0);
      const actionCount = Number(rec.action_count ?? rec.actionCount ?? viewSpec?.actions?.length ?? 0);
      pills.push({ text: `${viewCount} 个视图`, tone: 'ok' });
      if (kpiCount > 0) pills.push({ text: `${kpiCount} 项 KPI`, tone: 'ok' });
      if (actionCount > 0) pills.push({ text: `${actionCount} 个操作`, tone: 'neutral' });
      pills.push({ text: '本体绑定校验通过', tone: verified ? 'ok' : 'warn' });
      return {
        verified,
        tone: verified ? 'ok' : 'warn',
        headline: verified
          ? `Workshop 视图 Schema 校验通过 · ${iterations} 轮自修 · ${viewCount} 个视图`
          : `Workshop 视图校验未通过 · ${iterations} 轮`,
        pills,
      };
    }

    return {
      verified,
      tone: verified ? 'ok' : 'warn',
      headline: verified ? `校验通过 · ${iterations} 轮` : `校验未通过 · ${iterations} 轮`,
      pills,
    };
  } catch {
    return null;
  }
}

export function fileExtension(filename) {
  const name = String(filename ?? '').trim().toLowerCase();
  const idx = name.lastIndexOf('.');
  return idx >= 0 ? name.slice(idx + 1) : '';
}

/**
 * Classify a dropped/picked file for AI FDE drawer handling.
 * - `.csv`, `.tsv`, `.jsonl`, `.ndjson` -> 'structured' (staged via /ontology/pipeline-uploads)
 * - `.json` -> 'json' (tries structured upload first; falls back to bounded text doc if non-tabular)
 * - `.md`, `.markdown`, `.txt`, `.yaml`, `.yml`, `.sql` -> 'text' (bounded client-side UTF-8 read <= 256 KB)
 */
export function classifyDroppedFile(filename, mimeType = '') {
  const ext = fileExtension(filename);
  if (STRUCTURED_EXTENSIONS.has(ext)) return 'structured';
  if (ext === 'json') return 'json';
  if (TEXT_EXTENSIONS.has(ext)) return 'text';
  const mime = String(mimeType ?? '').toLowerCase();
  if (mime.includes('csv') || mime.includes('tab-separated-values')) return 'structured';
  if (mime.includes('json')) return 'json';
  if (mime.startsWith('text/')) return 'text';
  return 'unsupported';
}

export function uploadOptionsForFile(filename) {
  const ext = fileExtension(filename);
  if (ext === 'tsv') return { format: 'csv', delimiter: '\t', hasHeader: true };
  if (ext === 'jsonl' || ext === 'ndjson') return { format: 'ndjson', delimiter: ',', hasHeader: true };
  if (ext === 'csv') return { format: 'csv', delimiter: ',', hasHeader: true };
  if (ext === 'json') return { format: 'json', delimiter: ',', hasHeader: true };
  return { format: 'auto', delimiter: ',', hasHeader: true };
}

export function formatProposalStatus(status) {
  return PROPOSAL_STATUS_META[status] ?? { label: String(status || '未知'), tone: 'neutral' };
}

export function formatBytes(bytes) {
  const n = Number(bytes) || 0;
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

/**
 * Extract the last valid JSON object block from an assistant reply.
 * Prefers fenced ```json ... ``` blocks, falling back to balanced `{ ... }` scanning.
 */
export function extractStructuredJsonFromReply(rawText) {
  const text = String(rawText ?? '').trim();
  if (!text) return { ok: false, error: 'AI FDE 回复为空，未返回 JSON 结构。' };

  const fenceRegex = /```(?:json)?\s*([\s\S]*?)```/gi;
  const fencedCandidates = [];
  let match;
  while ((match = fenceRegex.exec(text)) !== null) {
    if (match[1]?.trim()) fencedCandidates.push(match[1].trim());
  }
  for (let i = fencedCandidates.length - 1; i >= 0; i--) {
    try {
      const parsed = JSON.parse(fencedCandidates[i]);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return { ok: true, value: parsed };
      }
    } catch {
      // keep searching earlier blocks
    }
  }

  // Fallback: direct JSON parse if whole reply is JSON
  if (text.startsWith('{') && text.endsWith('}')) {
    try {
      const parsed = JSON.parse(text);
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return { ok: true, value: parsed };
      }
    } catch {
      // fall through
    }
  }

  // Fallback: scan outermost balanced JSON object
  const firstBrace = text.indexOf('{');
  const lastBrace = text.lastIndexOf('}');
  if (firstBrace >= 0 && lastBrace > firstBrace) {
    try {
      const parsed = JSON.parse(text.slice(firstBrace, lastBrace + 1));
      if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
        return { ok: true, value: parsed };
      }
    } catch (err) {
      return { ok: false, error: `无法解析 JSON 结构：${err.message}` };
    }
  }
  return { ok: false, error: '回复中未找到有效的 JSON 代码块（```json ... ```）。' };
}

/**
 * Extract a SQL query from an exploration reply (```sql ... ``` or standalone SELECT statement).
 */
export function extractSqlBlockFromReply(rawText) {
  const text = String(rawText ?? '');
  const sqlFence = /```sql\s*([\s\S]*?)```/i.exec(text);
  if (sqlFence?.[1]?.trim()) return sqlFence[1].trim();
  const selectMatch = /\b(SELECT\s+[\s\S]+?FROM\s+[\s\S]+?(?:;|$))/i.exec(text);
  if (selectMatch?.[1]?.trim()) return selectMatch[1].trim();
  return null;
}

/**
 * Validate and normalize an AI-generated Pipeline Builder draft spec.
 */
export function normalizeAiPipelineDraft(rawSpec, context = {}) {
  if (!rawSpec || typeof rawSpec !== 'object' || Array.isArray(rawSpec)) {
    return { ok: false, errors: ['管道草案必须是 JSON 对象。'] };
  }
  const errors = [];
  const dataSources = Array.isArray(context.dataSources) ? context.dataSources : [];
  const defaultDs = context.defaultTargetDatasource || dataSources[0]?.apiName || '';
  const defaultConn = context.defaultConnectionName || 'staged_upload_source';

  const defSource =
    rawSpec.definition && typeof rawSpec.definition === 'object' && !Array.isArray(rawSpec.definition)
      ? rawSpec.definition
      : rawSpec;

  const targetDatasource = String(
    rawSpec.targetDatasource ??
      rawSpec.target_datasource ??
      rawSpec.target?.datasource ??
      (typeof rawSpec.target === 'string' ? rawSpec.target : '') ??
      defaultDs,
  ).trim();

  if (!targetDatasource) {
    errors.push('缺少 targetDatasource 目标数据源。');
  } else if (dataSources.length && !dataSources.some((ds) => ds.apiName === targetDatasource)) {
    errors.push(`未知目标数据源「${targetDatasource}」，可选：${dataSources.map((d) => d.apiName).join(', ')}`);
  }

  const rawInputs = Array.isArray(defSource.inputs) && defSource.inputs.length
    ? defSource.inputs
    : [{ alias: String(defSource.primaryInput || 'raw'), connectionName: defaultConn }];
  const inputs = rawInputs
    .map((inp, idx) => ({
      alias: String(inp?.alias || (idx === 0 ? 'raw' : `src_${idx}`)).trim(),
      connectionName: String(inp?.connectionName || defaultConn).trim(),
    }))
    .filter((inp) => inp.alias && inp.connectionName);

  if (!inputs.length) {
    errors.push('inputs 不能为空。');
  }

  const primaryInput = String(defSource.primaryInput || inputs[0]?.alias || 'raw').trim();
  if (inputs.length && !inputs.some((i) => i.alias === primaryInput)) {
    errors.push(`primaryInput「${primaryInput}」必须在 inputs 别名列表中声明。`);
  }

  const rawSteps = Array.isArray(defSource.steps) ? defSource.steps : [];
  const steps = [];
  const seenStepIds = new Set();
  for (let i = 0; i < rawSteps.length; i++) {
    const s = rawSteps[i];
    if (!s || typeof s !== 'object') {
      errors.push(`steps[${i}] 必须是对象。`);
      continue;
    }
    const kind = String(s.kind || '').trim();
    if (!VALID_STEP_KINDS.has(kind)) {
      errors.push(`steps[${i}] 包含不支持的变换类型「${kind}」。`);
      continue;
    }
    let id = String(s.id || `${kind}_${i + 1}`).trim();
    while (seenStepIds.has(id)) id = `${id}_${i + 1}`;
    seenStepIds.add(id);
    steps.push({ ...s, id, kind });
  }

  const expectations = Array.isArray(defSource.expectations) ? defSource.expectations : [];

  if (errors.length) {
    return { ok: false, errors };
  }

  const cleanedDef = cleanDefinitionForSubmission({
    fullSyncBehavior: defSource.fullSyncBehavior || 'upsert',
    primaryInput,
    inputs,
    steps,
    expectations,
  });

  return {
    ok: true,
    draft: {
      name: String(rawSpec.name || context.defaultName || 'aifde-pipeline').trim() || 'aifde-pipeline',
      version: String(rawSpec.version || '1.0.0').trim() || '1.0.0',
      targetDatasource,
      summary: typeof rawSpec.summary === 'string' ? rawSpec.summary.trim() : '',
      definition: cleanedDef,
    },
  };
}

/**
 * Apply a structured Ontology Branch patch (or full body draft) onto a cloned base OntologyDocument.
 * Never mutates the base document or live main identity.
 */
export function applyOntologyBranchPatch(baseDocument, patch) {
  if (!baseDocument || typeof baseDocument !== 'object') {
    throw new Error('缺少基础本体定义（raw_definition）。');
  }
  if (!patch || typeof patch !== 'object' || Array.isArray(patch)) {
    throw new Error('本体补丁必须是 JSON 对象。');
  }

  if (patch.body && typeof patch.body === 'object' && !Array.isArray(patch.body)) {
    const full = structuredClone(patch.body);
    full.id = baseDocument.id;
    return full;
  }
  if (Array.isArray(patch.objectTypes) && typeof patch.version === 'string' && !patch.addObjectTypes && !patch.updateObjectTypes) {
    const full = structuredClone(patch);
    full.id = baseDocument.id;
    return full;
  }

  const next = structuredClone(baseDocument);
  next.objectTypes = Array.isArray(next.objectTypes) ? next.objectTypes : [];
  next.linkTypes = Array.isArray(next.linkTypes) ? next.linkTypes : [];
  next.actionTypes = Array.isArray(next.actionTypes) ? next.actionTypes : [];
  next.interfaceTypes = Array.isArray(next.interfaceTypes) ? next.interfaceTypes : [];
  next.functionTypes = Array.isArray(next.functionTypes) ? next.functionTypes : [];
  next.dataSources = Array.isArray(next.dataSources) ? next.dataSources : [];

  const upsertByApiName = (arr, item) => {
    if (!item || typeof item !== 'object') return;
    const idx = arr.findIndex((x) => x.apiName === item.apiName);
    if (idx >= 0) arr[idx] = structuredClone(item);
    else arr.push(structuredClone(item));
  };

  if (Array.isArray(patch.removeObjectTypes)) {
    const toRemove = new Set(patch.removeObjectTypes);
    next.objectTypes = next.objectTypes.filter((ot) => !toRemove.has(ot.apiName));
  }
  if (Array.isArray(patch.addObjectTypes)) {
    for (const ot of patch.addObjectTypes) {
      const normalized = structuredClone(ot);
      if (normalized && typeof normalized === 'object' && normalized.interfaces === undefined) {
        normalized.interfaces = {};
      }
      upsertByApiName(next.objectTypes, normalized);
    }
  }
  if (Array.isArray(patch.updateObjectTypes)) {
    for (const upd of patch.updateObjectTypes) {
      if (!upd || typeof upd !== 'object' || !upd.apiName) continue;
      const target = next.objectTypes.find((ot) => ot.apiName === upd.apiName);
      if (!target) {
        throw new Error(`要更新的对象类型「${upd.apiName}」不存在于当前本体中。`);
      }
      if (typeof upd.displayName === 'string') target.displayName = upd.displayName;
      if (typeof upd.description === 'string') target.description = upd.description;
      if (typeof upd.titleProperty === 'string') target.titleProperty = upd.titleProperty;
      if (typeof upd.primaryKey === 'string') target.primaryKey = upd.primaryKey;
      target.properties = target.properties && typeof target.properties === 'object' ? target.properties : {};
      if (upd.addProperties && typeof upd.addProperties === 'object') {
        for (const [propName, propDef] of Object.entries(upd.addProperties)) {
          target.properties[propName] = structuredClone(propDef);
        }
      }
      if (upd.updateProperties && typeof upd.updateProperties === 'object') {
        for (const [propName, propDef] of Object.entries(upd.updateProperties)) {
          target.properties[propName] = structuredClone(propDef);
        }
      }
      if (Array.isArray(upd.removeProperties)) {
        for (const propName of upd.removeProperties) {
          delete target.properties[propName];
        }
      }
    }
  }

  if (Array.isArray(patch.removeLinkTypes)) {
    const toRemove = new Set(patch.removeLinkTypes);
    next.linkTypes = next.linkTypes.filter((lt) => !toRemove.has(lt.apiName));
  }
  if (Array.isArray(patch.addLinkTypes)) {
    for (const lt of patch.addLinkTypes) upsertByApiName(next.linkTypes, lt);
  }
  if (Array.isArray(patch.removeActionTypes)) {
    const toRemove = new Set(patch.removeActionTypes);
    next.actionTypes = next.actionTypes.filter((at) => !toRemove.has(at.apiName));
  }
  if (Array.isArray(patch.addActionTypes)) {
    for (const at of patch.addActionTypes) upsertByApiName(next.actionTypes, at);
  }
  if (Array.isArray(patch.addFunctionTypes)) {
    for (const ft of patch.addFunctionTypes) upsertByApiName(next.functionTypes, ft);
  }
  if (Array.isArray(patch.addDataSources)) {
    for (const ds of patch.addDataSources) upsertByApiName(next.dataSources, ds);
  }
  if (typeof patch.version === 'string' && patch.version.trim()) {
    next.version = patch.version.trim();
  }

  return next;
}

/**
 * Compute a crisp, structured diff summary comparing baseDoc and candidateDoc (enriched with Foundry proposal_diff).
 */
export function computeOntologyDiffSummary(baseDoc, candidateDoc, foundryChanges = []) {
  const baseObjects = new Map((baseDoc?.objectTypes ?? []).map((o) => [o.apiName, o]));
  const nextObjects = new Map((candidateDoc?.objectTypes ?? []).map((o) => [o.apiName, o]));
  const baseLinks = new Map((baseDoc?.linkTypes ?? []).map((l) => [l.apiName, l]));
  const nextLinks = new Map((candidateDoc?.linkTypes ?? []).map((l) => [l.apiName, l]));
  const baseActions = new Map((baseDoc?.actionTypes ?? []).map((a) => [a.apiName, a]));
  const nextActions = new Map((candidateDoc?.actionTypes ?? []).map((a) => [a.apiName, a]));

  const addedObjectTypes = [];
  const modifiedObjectTypes = [];
  const addedProperties = [];
  const addedLinkTypes = [];
  const addedActionTypes = [];
  const items = [];

  for (const [apiName, obj] of nextObjects.entries()) {
    const prev = baseObjects.get(apiName);
    if (!prev) {
      addedObjectTypes.push(apiName);
      const propNames = Object.keys(obj.properties ?? {});
      items.push({
        op: 'add',
        kind: 'objectType',
        name: apiName,
        detail: `新增对象类型（主键 ${obj.primaryKey}，${propNames.length} 个属性）`,
      });
    } else if (JSON.stringify(prev) !== JSON.stringify(obj)) {
      modifiedObjectTypes.push(apiName);
      const prevProps = prev.properties ?? {};
      const nextProps = obj.properties ?? {};
      const newPropLabels = [];
      for (const [propName, propDef] of Object.entries(nextProps)) {
        if (!(propName in prevProps)) {
          const schemaType = propDef?.schema?.type ?? 'any';
          addedProperties.push({ object_type: apiName, property: propName, type: String(schemaType) });
          newPropLabels.push(`+${propName}:${schemaType}`);
        } else if (JSON.stringify(prevProps[propName]) !== JSON.stringify(propDef)) {
          newPropLabels.push(`~${propName}`);
        }
      }
      for (const propName of Object.keys(prevProps)) {
        if (!(propName in nextProps)) {
          newPropLabels.push(`-${propName}`);
        }
      }
      items.push({
        op: 'modify',
        kind: 'objectType',
        name: apiName,
        detail: newPropLabels.length ? `更新属性：${newPropLabels.join(', ')}` : '更新对象元数据',
      });
    }
  }

  for (const [apiName, lt] of nextLinks.entries()) {
    if (!baseLinks.has(apiName)) {
      addedLinkTypes.push(apiName);
      items.push({
        op: 'add',
        kind: 'linkType',
        name: apiName,
        detail: `新增关系 ${lt.from?.type ?? '?'} → ${lt.to?.type ?? '?'}`,
      });
    }
  }

  for (const [apiName] of nextActions.entries()) {
    if (!baseActions.has(apiName)) {
      addedActionTypes.push(apiName);
      items.push({
        op: 'add',
        kind: 'actionType',
        name: apiName,
        detail: '新增操作定义',
      });
    }
  }

  const totalChanges = Math.max(items.length, Array.isArray(foundryChanges) ? foundryChanges.length : 0);
  const summaryParts = [];
  if (addedObjectTypes.length) summaryParts.push(`新增对象类型 ${addedObjectTypes.join(', ')}`);
  if (addedProperties.length) {
    summaryParts.push(
      `新增属性 ${addedProperties.map((p) => `${p.object_type}.${p.property}`).join(', ')}`,
    );
  } else if (modifiedObjectTypes.length) {
    summaryParts.push(`更新对象类型 ${modifiedObjectTypes.join(', ')}`);
  }
  if (addedLinkTypes.length) summaryParts.push(`新增关系 ${addedLinkTypes.join(', ')}`);
  if (addedActionTypes.length) summaryParts.push(`新增操作 ${addedActionTypes.join(', ')}`);

  return {
    kind: 'ontology_branch',
    added_object_types: addedObjectTypes,
    modified_object_types: modifiedObjectTypes,
    added_properties: addedProperties,
    added_link_types: addedLinkTypes,
    added_action_types: addedActionTypes,
    total_changes: totalChanges,
    summary: summaryParts.join('；') || `共 ${totalChanges} 处本体定义变更`,
    items,
    foundry_changes: Array.isArray(foundryChanges)
      ? foundryChanges.map((c) => ({ kind: c.kind, name: c.name, op: c.before === null ? 'add' : c.after === null ? 'remove' : 'modify' }))
      : [],
  };
}

export function buildLiveContextSnapshot(state, resolveCurrentType, resolveTitleOf) {
  const page = state?.page ?? 'objects';
  const pageLabel = PAGE_LABELS[page] ?? page;
  const ontology = state?.ontology ?? null;
  const version = state?.membership?.version ?? null;
  const release = state?.membership?.release ?? null;
  const organization = state?.organization ?? null;
  const selected = state?.selected ?? null;
  const selectedObjectRef = selected?.ref ? `${selected.ref.type}/${selected.ref.id}` : null;
  let selectedObjectTitle = null;
  if (selected?.ref) {
    try {
      selectedObjectTitle = resolveTitleOf ? resolveTitleOf(selected) : selected.ref.id;
    } catch {
      selectedObjectTitle = selected.ref.id;
    }
  }
  let objectType = selected?.ref?.type ?? state?.activeType ?? null;
  if (!objectType && resolveCurrentType) {
    try {
      objectType = resolveCurrentType() ?? null;
    } catch {
      objectType = null;
    }
  }
  const lastError = state?.lastError?.message ? String(state.lastError.message).slice(0, 140) : null;

  const chips = [];
  if (ontology) {
    chips.push({
      id: 'ontology',
      kind: 'ontology',
      label: `当前本体: ${ontology}${version ? ` v${version}` : ''}`,
      value: ontology,
    });
  }
  if (pageLabel) {
    chips.push({
      id: 'page',
      kind: 'page',
      label: `当前页面: ${pageLabel}`,
      value: page,
    });
  }
  if (objectType) {
    chips.push({
      id: 'objectType',
      kind: 'objectType',
      label: `对象类型: ${objectType}`,
      value: objectType,
    });
  }
  if (selectedObjectRef) {
    chips.push({
      id: 'objectRef',
      kind: 'objectRef',
      label: `选中对象: ${selectedObjectTitle && selectedObjectTitle !== selected?.ref?.id ? `${selectedObjectTitle} (${selectedObjectRef})` : selectedObjectRef}`,
      value: selectedObjectRef,
    });
  }
  if (organization) {
    chips.push({
      id: 'organization',
      kind: 'organization',
      label: `组织作用域: ${organization}`,
      value: organization,
    });
  }
  if (lastError) {
    chips.push({
      id: 'lastError',
      kind: 'error',
      label: `最近报错: ${lastError}`,
      value: lastError,
    });
  }

  const selectedObject = selected?.ref
    ? {
        ref: { type: selected.ref.type, id: selected.ref.id },
        revision: selected.revision ?? null,
        title: selectedObjectTitle,
        properties:
          selected.properties && typeof selected.properties === 'object' && !Array.isArray(selected.properties)
            ? { ...selected.properties }
            : null,
      }
    : null;

  const objectTypeDef =
    objectType && Array.isArray(state?.model?.objectTypes)
      ? state.model.objectTypes.find((t) => t?.apiName === objectType) ?? null
      : null;
  const implementedInterfaces = new Set(
    objectTypeDef?.interfaces && typeof objectTypeDef.interfaces === 'object'
      ? Object.keys(objectTypeDef.interfaces)
      : [],
  );
  const availableActionTypes =
    objectType && Array.isArray(state?.model?.actionTypes)
      ? state.model.actionTypes
          .filter((act) => {
            if (!act || typeof act !== 'object' || typeof act.apiName !== 'string') return false;
            const objParams =
              act.objectParameters && typeof act.objectParameters === 'object'
                ? Object.values(act.objectParameters)
                : [];
            return objParams.some((target) => target === objectType || implementedInterfaces.has(target));
          })
          .map((act) => ({
            apiName: act.apiName,
            description: typeof act.description === 'string' ? act.description : '',
            objectParameters:
              act.objectParameters && typeof act.objectParameters === 'object' ? { ...act.objectParameters } : {},
            requiredParameters: Array.isArray(act.parameters?.required) ? [...act.parameters.required] : [],
            parameterKeys:
              act.parameters?.properties && typeof act.parameters.properties === 'object'
                ? Object.keys(act.parameters.properties)
                : [],
          }))
      : [];

  return {
    ontology,
    version,
    release,
    organization,
    page,
    pageLabel,
    objectType,
    selectedObjectRef,
    selectedObjectTitle,
    selectedObject,
    availableActionTypes,
    lastError,
    chips,
  };
}

export function formatContextPromptPrefix(liveContext, dismissedIds, attachments, options = {}) {
  const mode = options?.mode ?? null;
  const lines = [];
  const activeChips = (liveContext?.chips ?? []).filter((c) => !dismissedIds?.has(c.id));
  if (activeChips.length) {
    lines.push('[Workbench 实时上下文]');
    for (const chip of activeChips) {
      lines.push(`- ${chip.label}`);
    }
  }
  if (mode === 'ontology_assistant') {
    if (liveContext?.selectedObject?.properties && !dismissedIds?.has('objectRef')) {
      const sel = liveContext.selectedObject;
      const revText = sel.revision != null ? ` (revision: ${sel.revision})` : '';
      lines.push('[选中对象完整属性]');
      lines.push(`- ref: ${sel.ref.type}/${sel.ref.id}${revText}`);
      lines.push(`- properties: ${safeJsonPreview(sel.properties, 3000, '{}')}`);
    }
    if (Array.isArray(liveContext?.availableActionTypes) && liveContext.availableActionTypes.length && !dismissedIds?.has('objectType')) {
      lines.push(`[针对 ${liveContext.objectType ?? '当前对象类型'} 可用的受控 ActionTypes]`);
      for (const act of liveContext.availableActionTypes.slice(0, 15)) {
        const objParamsStr = Object.entries(act.objectParameters ?? {})
          .map(([k, v]) => `${k}=${v}`)
          .join(', ');
        const paramKeysStr = (act.parameterKeys ?? []).slice(0, 10).join(', ');
        const desc = act.description ? `：${act.description.slice(0, 100)}` : '';
        lines.push(`- ${act.apiName} (对象参数: ${objParamsStr || '无'}; 参数: ${paramKeysStr || '无'})${desc}`);
      }
    }
  }
  if (attachments?.length) {
    lines.push('[附加文件上下文]');
    for (const att of attachments) {
      if (att.kind === 'structured') {
        const cols = (att.columns ?? []).map((c) => (typeof c === 'string' ? c : `${c.name}:${c.type ?? 'string'}`)).join(', ');
        lines.push(`- 数据文件 ${att.filename}（${att.rowCount ?? 0} 行，uploadPath=${att.stagedUpload?.path ?? ''}）`);
        if (cols) lines.push(`  列摘要: ${cols}`);
        if (att.sampleRows?.length) {
          lines.push(`  样本行(前2行): ${safeJsonPreview(att.sampleRows.slice(0, 2), 800, '[]')}`);
        }
      } else {
        lines.push(`- 文档 ${att.filename}（${formatBytes(att.size)}，${att.lineCount ?? 0} 行）:`);
        lines.push(String(att.text ?? '').slice(0, 4000));
      }
    }
  }
  return lines.join('\n');
}

function extractMatchedTargets(proposal) {
  const fromPlan = proposal?.impact_plan?.matched_targets;
  if (Array.isArray(fromPlan)) return fromPlan;
  if (Array.isArray(proposal?.matched_targets)) return proposal.matched_targets;
  return [];
}

function summarizeGeneratedChanges(generatedChanges) {
  if (!generatedChanges || typeof generatedChanges !== 'object') return '无生成变更摘要';
  const keys = Object.keys(generatedChanges);
  if (!keys.length) return '只读影响评估草案（未包含直接写入）';
  if (typeof generatedChanges.summary === 'string' && generatedChanges.summary.trim()) {
    return generatedChanges.summary.trim();
  }
  return keys
    .slice(0, 4)
    .map((k) => {
      const v = generatedChanges[k];
      if (Array.isArray(v)) return `${k} (${v.length})`;
      if (v && typeof v === 'object') return `${k} (${Object.keys(v).length} 项)`;
      return `${k}: ${String(v).slice(0, 48)}`;
    })
    .join(' · ');
}

function normalizeEventsList(raw) {
  if (Array.isArray(raw)) return raw;
  if (raw && typeof raw === 'object') {
    if (Array.isArray(raw.events)) return raw.events;
    if (Array.isArray(raw.items)) return raw.items;
  }
  return [];
}

function normalizeTurnStatusValue(raw) {
  const s = String(raw ?? '').trim().toLowerCase();
  if (!s) return null;
  if (s === 'canceled') return 'cancelled';
  return s;
}

function extractTextFromMessageField(val) {
  if (typeof val === 'string' && val.trim()) return val.trim();
  if (Array.isArray(val)) {
    const joined = val
      .map((part) => {
        if (typeof part === 'string') return part;
        if (part && typeof part === 'object') return part.text ?? part.content ?? '';
        return '';
      })
      .filter(Boolean)
      .join('\n')
      .trim();
    if (joined) return joined;
  }
  return null;
}

function mapEventTypeToTerminalStatus(eventType, payload, ev) {
  const t = String(eventType ?? '').trim().toLowerCase();
  if (t === 'session.loop.started' || t === 'session.status_running') return 'running';
  if (t === 'session.goal.completed') return 'completed';
  if (t === 'session.goal.blocked') return 'blocked';
  if (
    t === 'requires_action' ||
    t === 'session.requires_action' ||
    t === 'turn.requires_action' ||
    t === 'action.required' ||
    t === 'approval.required' ||
    t === 'confirmation.required'
  ) {
    return 'requires_action';
  }
  if (
    t === 'blocked' ||
    t === 'session.blocked' ||
    t === 'turn.blocked' ||
    t === 'policy.blocked' ||
    t === 'tool.blocked' ||
    t === 'guard.blocked'
  ) {
    return 'blocked';
  }
  if (t === 'completed' || t === 'session.completed' || t === 'turn.completed' || t === 'run.completed') {
    return 'completed';
  }
  if (t === 'failed' || t === 'session.failed' || t === 'turn.failed' || t === 'run.failed' || t === 'error' || t === 'session.error') {
    return 'failed';
  }
  if (t === 'cancelled' || t === 'canceled' || t === 'session.cancelled' || t === 'session.canceled' || t === 'turn.cancelled') {
    return 'cancelled';
  }
  if (t === 'idle' || t === 'session.idle') {
    return 'idle';
  }
  if (
    t === 'session.status_changed' ||
    t === 'session.status' ||
    t === 'turn.status' ||
    t === 'status' ||
    t === 'run.status'
  ) {
    return normalizeTurnStatusValue(payload?.status ?? payload?.state ?? ev?.status ?? ev?.state);
  }
  return null;
}

/**
 * Inspect session events + optional wrapper/response metadata to detect both assistant replies
 * and terminal turn states (`requires_action`, `blocked`, `completed`, `failed`, `cancelled`, `idle`).
 */
export function inspectSessionTurnOutcome(eventsRaw, afterSeq = -1, responseMeta = null) {
  const events = normalizeEventsList(eventsRaw);
  // A delayed result from a previous turn must never answer a newer message.
  if (responseMeta?.event_type === 'user.message' && Number.isSafeInteger(responseMeta.seq)) {
    afterSeq = Math.max(afterSeq, responseMeta.seq);
  }
  const relevant = events.filter((e) => Number(e?.seq ?? 0) > afterSeq);
  let maxSeq = afterSeq;
  let assistantText = null;
  let assistantSeq = afterSeq;
  let eventStatus = null;
  let blockerText = null;
  let requiredAction = null;

  for (const ev of relevant) {
    const seq = Number(ev?.seq ?? maxSeq);
    if (Number.isFinite(seq) && seq > maxSeq) maxSeq = seq;
    const type = String(ev?.event_type ?? ev?.type ?? '');
    const payload = ev?.payload && typeof ev.payload === 'object' ? ev.payload : ev;
    if (type === 'session.goal.completed') {
      const summary = extractTextFromMessageField(payload?.summary) ?? extractTextFromMessageField(payload?.reason);
      if (summary && !assistantText) assistantText = summary;
    }
    const isAssistant =
      type === 'assistant.message' ||
      type === 'agent.message' ||
      type === 'session.assistant_message' ||
      type === 'message.assistant' ||
      ev?.role === 'assistant' ||
      payload?.role === 'assistant';
    if (isAssistant) {
      const txt =
        extractTextFromMessageField(payload?.message) ??
        extractTextFromMessageField(payload?.content) ??
        extractTextFromMessageField(payload?.text);
      if (txt) {
        assistantText = txt;
        assistantSeq = seq;
      }
    }
    const mappedStatus = mapEventTypeToTerminalStatus(type, payload, ev);
    if (mappedStatus) {
      eventStatus = mappedStatus;
      const detail =
        extractTextFromMessageField(payload?.message) ??
        extractTextFromMessageField(payload?.reason) ??
        extractTextFromMessageField(payload?.blocker) ??
        extractTextFromMessageField(payload?.error) ??
        extractTextFromMessageField(payload?.detail) ??
        extractTextFromMessageField(payload?.prompt) ??
        extractTextFromMessageField(payload?.question) ??
        extractTextFromMessageField(payload?.summary) ??
        extractTextFromMessageField(ev?.message) ??
        extractTextFromMessageField(ev?.error);
      if (detail && mappedStatus !== 'completed' && mappedStatus !== 'running') blockerText = detail;
      const actionCandidate = payload?.required_action ?? payload?.action ?? payload?.pending_approval ?? payload?.proposal_id ?? null;
      if (actionCandidate) requiredAction = actionCandidate;
    }
  }

  const eventsObj = eventsRaw && typeof eventsRaw === 'object' && !Array.isArray(eventsRaw) ? eventsRaw : null;
  const respObj = responseMeta && typeof responseMeta === 'object' && !Array.isArray(responseMeta) ? responseMeta : null;
  const wrapperStatus = normalizeTurnStatusValue(
    eventsObj?.status ??
      eventsObj?.session_status ??
      eventsObj?.turn_status ??
      eventsObj?.state ??
      respObj?.status ??
      respObj?.session_status ??
      respObj?.turn_status ??
      respObj?.state,
  );
  if (!blockerText) {
    blockerText =
      extractTextFromMessageField(eventsObj?.reason) ??
      extractTextFromMessageField(eventsObj?.blocker) ??
      extractTextFromMessageField(eventsObj?.error) ??
      extractTextFromMessageField(eventsObj?.prompt) ??
      extractTextFromMessageField(respObj?.reason) ??
      extractTextFromMessageField(respObj?.blocker) ??
      extractTextFromMessageField(respObj?.error) ??
      extractTextFromMessageField(respObj?.prompt) ??
      null;
  }
  if (!requiredAction) {
    requiredAction =
      eventsObj?.required_action ??
      eventsObj?.pending_approval ??
      respObj?.required_action ??
      respObj?.pending_approval ??
      null;
  }

  const status = eventStatus ?? wrapperStatus ?? (assistantText ? 'completed' : null);
  const terminal = Boolean(assistantText) || isTerminalTurnStatus(status);
  return {
    terminal,
    status,
    replyText: assistantText,
    blockerText,
    requiredAction,
    seq: assistantText ? Math.max(maxSeq, assistantSeq) : maxSeq,
  };
}

function extractAssistantReplyFromEvents(eventsRaw, afterSeq = -1) {
  const outcome = inspectSessionTurnOutcome(eventsRaw, afterSeq);
  if (outcome.replyText) {
    return { text: outcome.replyText, seq: outcome.seq };
  }
  return null;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

export function createAiFdeDrawer(ctx) {
  const {
    element,
    field,
    button,
    select,
    empty,
    notice,
    request,
    service,
    state,
    handleAuthExpired,
    currentType,
    titleOf,
    navigate,
    openImportWizardWithUpload,
    loadDraftIntoPipelineBuilder,
    loadQueryIntoSqlStudio,
    openWorkshopReadOnlyPreview,
    exitWorkshopReadOnlyPreview,
  } = ctx;

  const drawerState = {
    open: false,
    tab: 'chat', // 'chat' | 'proposals' | 'actions'
    activeMode: resolveDefaultModeForPage(state?.page),
    modePinnedInCurrentOpen: false,
    lastObservedPage: state?.page ?? 'objects',
    modes: DEFAULT_AIFDE_MODES.map((m) => ({ ...m })),
    modesSource: 'foundry_builtin',
    width: Math.max(
      DRAWER_MIN_WIDTH,
      Math.min(DRAWER_MAX_WIDTH, Number(sessionStorage.getItem(DRAWER_WIDTH_STORAGE_KEY)) || DRAWER_DEFAULT_WIDTH),
    ),
    status: {
      configured: false,
      healthy: false,
      mode: 'local_foundry_only',
      providersCount: undefined,
      capabilities: [
        'local_impact_analysis',
        'local_pipeline_preview',
        'local_upload_staging',
        'local_context_assist',
        'multi_mode_builder',
        'autonomous_pipeline_loop',
        'autonomous_branch_loop',
        'autonomous_functions_loop',
        'autonomous_workshop_loop',
      ],
      defaults: { mcpServerId: null, projectId: null, agentId: null },
    },
    statusLoading: false,
    dismissedContextIds: new Set(),
    attachments: [],
    uploading: false,
    dragDepth: 0,
    // Chat state (per-mode session isolation)
    sessionId: null,
    lastEventSeq: -1,
    sessionByMode: new Map(), // mode -> { sessionId, lastEventSeq }
    messages: [],
    sending: false,
    composerText: '',
    // Data Integration autonomous loop state
    diSelectedAttachmentId: '',
    diTargetDatasource: '',
    diInstruction: '',
    diLoop: {
      running: false,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [], // [{ iteration, status: 'running'|'repaired'|'passed'|'failed', message, detail? }]
      draft: null,
      previewResult: null,
      attachment: null,
      verified: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    },
    // Ontology Editing isolated-branch autonomous loop state
    oeInstruction: '',
    oeBranchName: '',
    oeLoop: {
      running: false,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [],
      branch: null, // { id, name, revision, base_release, candidate, state }
      diffSummary: null,
      candidateDoc: null,
      verified: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    },
    // Functions Editing isolated-sandbox autonomous loop state
    fnInstruction: '',
    fnKind: 'row_transform',
    fnLoop: {
      running: false,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [],
      draft: null, // { name, kind, language, version, description, source, testCases, targetObjectType? }
      sandboxResult: null,
      verified: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    },
    // Workshop Builder validation & read-only preview autonomous loop state
    wsInstruction: '',
    wsLoop: {
      running: false,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [],
      draft: null,
      validationResult: null, // { ok, errors, warnings, diffSummary, normalizedViewSpec }
      verified: false,
      previewActive: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    },
    // Proposals state
    proposals: [],
    proposalsLoading: false,
    proposalsError: null,
    proposalFilterStatus: '',
    selectedProposalId: null,
    selectedProposalDetail: null,
    detailLoading: false,
    showNewProposalForm: false,
    draftTitle: '',
    draftGoal: '',
    draftMcpServerId: '',
    draftSubmitting: false,
    reviewerTokenByProposal: new Map(),
    reviewCommentByProposal: new Map(),
    actionBusyId: null,
    // P1 Structured Diff Review & Governed Apply state
    diffCollapsedByProposal: new Map(),
    applyConfirmProposalId: null,
    applyNoteByProposal: new Map(),
    applyErrorByProposal: new Map(),
    appliedReceiptsByProposal: new Map(),
    artifactDigestByProposal: new Map(),
  };

  let mounted = false;
  let toggleBtn = null;
  let toggleDot = null;
  let drawerEl = null;
  let dropOverlay = null;
  let fileInput = null;
  let headerStatusEl = null;
  let modeButtons = {};
  let modeScopeEl = null;
  let contextChipsEl = null;
  let tabButtons = {};
  let bodyEl = null;
  let attachmentsEl = null;
  let composerEl = null;
  let composerWrapEl = null;

  const isMac = /Mac|iPhone|iPad|iPod/i.test(navigator.platform ?? navigator.userAgent ?? '');

  const getLiveContext = () => buildLiveContextSnapshot(state, currentType, titleOf);

  const getActiveModeMeta = () =>
    drawerState.modes.find((m) => m.id === drawerState.activeMode) ??
    MODE_BY_ID.get(drawerState.activeMode) ??
    DEFAULT_AIFDE_MODES[0];

  const getSessionSlot = (mode) => {
    let slot = drawerState.sessionByMode.get(mode);
    if (!slot) {
      slot = { sessionId: null, lastEventSeq: -1 };
      drawerState.sessionByMode.set(mode, slot);
    }
    return slot;
  };

  const applyWidth = (px) => {
    const clamped = Math.max(DRAWER_MIN_WIDTH, Math.min(DRAWER_MAX_WIDTH, Math.round(px)));
    drawerState.width = clamped;
    sessionStorage.setItem(DRAWER_WIDTH_STORAGE_KEY, String(clamped));
    document.documentElement.style.setProperty('--aifde-width', `${clamped}px`);
  };

  const isAuthed = () => (state.isAuthenticated ? state.isAuthenticated() : Boolean(state.token || state.sessionInfo));
  const getAuthKey = () => (state.authKey ? state.authKey() : state.token);
  const getAuthHeaders = (method = 'POST') =>
    state.authHeaders ? state.authHeaders(method) : (state.token ? { Authorization: 'Bearer ' + state.token } : {});

  const syncToggleVisual = () => {
    if (!toggleBtn || !toggleDot) return;
    toggleBtn.hidden = !isAuthed();
    toggleBtn.classList.toggle('active', drawerState.open);
    toggleBtn.setAttribute('aria-expanded', String(drawerState.open));
    const tone = drawerState.status.configured
      ? drawerState.status.healthy
        ? 'connected'
        : 'degraded'
      : 'local';
    toggleDot.className = `aifde-dot ${tone}`;
    toggleBtn.title = drawerState.status.configured
      ? drawerState.status.healthy
        ? 'AI FDE（MDN-Agents 已连接 · Cmd/Ctrl+K）'
        : 'AI FDE（MDN-Agents 暂时离线 · 本地辅助可用）'
      : 'AI FDE（本地 Foundry 辅助模式 · Cmd/Ctrl+K）';
  };

  const syncOpenClass = () => {
    const isVisibleOpen = drawerState.open && isAuthed();
    const workspace = document.querySelector('.workspace');
    if (workspace) {
      workspace.classList.toggle('ai-fde-open', isVisibleOpen);
    }
    if (drawerEl) {
      drawerEl.hidden = !isVisibleOpen;
    }
    syncToggleVisual();
    ctx.onOpenChange?.(isVisibleOpen);
  };

  const renderHeaderStatus = () => {
    if (!headerStatusEl) return;
    const s = drawerState.status;
    const parts = [];
    if (drawerState.statusLoading) {
      parts.push(element('span', { class: 'aifde-badge neutral' }, '探测中…'));
    } else if (s.configured && s.healthy) {
      parts.push(element('span', { class: 'aifde-badge success' }, 'MDN-Agents 已连接'));
      if (typeof s.providersCount === 'number') {
        parts.push(element('span', { class: 'aifde-badge info' }, `${s.providersCount} 模型通道`));
      }
    } else if (s.configured && !s.healthy) {
      parts.push(element('span', { class: 'aifde-badge warning' }, 'MDN-Agents 离线（本地兜底）'));
    } else {
      parts.push(element('span', { class: 'aifde-badge neutral' }, '本地 Foundry 辅助模式'));
    }
    headerStatusEl.replaceChildren(...parts);
    syncToggleVisual();
  };

  const renderModeBar = () => {
    const active = getActiveModeMeta();
    for (const [id, btn] of Object.entries(modeButtons)) {
      const isActive = id === drawerState.activeMode;
      btn.classList.toggle('active', isActive);
      btn.setAttribute('aria-selected', String(isActive));
    }
    if (modeScopeEl) {
      const toneClass =
        active.isolation === 'governed_action_confirm'
          ? 'assistant'
          : active.isolation === 'draft_dry_run_only'
            ? 'draft'
            : active.isolation === 'isolated_branch_only'
              ? 'branch'
              : active.isolation === 'sandbox_only'
                ? 'sandbox'
                : active.isolation === 'preview_only'
                  ? 'preview'
                  : 'readonly';
      modeScopeEl.replaceChildren(
        element('span', { class: 'aifde-mode-active-badge', 'data-testid': 'aifde-mode-badge' }, active.label),
        element(
          'span',
          {
            class: `aifde-mode-scope-pill ${toneClass}`,
            'data-testid': 'aifde-mode-scope-pill',
          },
          active.scopePill,
        ),
        element('span', { class: 'aifde-mode-desc', title: active.description }, active.description),
      );
    }
    if (composerEl) {
      composerEl.placeholder = active.placeholder || '向 AI FDE 提问、粘贴文档，或将 CSV/JSON/MD 拖入抽屉…';
    }
  };

  const setActiveMode = (modeId, { userPinned = true } = {}) => {
    if (!MODE_BY_ID.has(modeId)) return;
    if (userPinned) {
      drawerState.modePinnedInCurrentOpen = true;
    }
    drawerState.activeMode = modeId;
    const slot = getSessionSlot(modeId);
    drawerState.sessionId = slot.sessionId;
    drawerState.lastEventSeq = slot.lastEventSeq;
    renderModeBar();
    renderBody();
  };

  const renderContextBar = () => {
    if (!contextChipsEl) return;
    const live = getLiveContext();
    const visibleChips = live.chips.filter((c) => !drawerState.dismissedContextIds.has(c.id));
    if (!visibleChips.length) {
      contextChipsEl.replaceChildren(
        element('span', { class: 'subtle aifde-context-empty' }, '已移除所有上下文标签，点右侧「刷新」恢复。'),
      );
      return;
    }
    contextChipsEl.replaceChildren(
      ...visibleChips.map((chip) =>
        element(
          'span',
          { class: `aifde-context-chip ${chip.kind === 'error' ? 'danger' : chip.kind === 'ontology' ? 'accent' : ''}`, 'data-context-chip': chip.id },
          element('span', { class: 'aifde-chip-text', title: chip.label }, chip.label),
          element(
            'button',
            {
              type: 'button',
              class: 'aifde-chip-remove',
              'aria-label': `移除 ${chip.label}`,
              onclick: () => {
                drawerState.dismissedContextIds.add(chip.id);
                renderContextBar();
              },
            },
            '×',
          ),
        ),
      ),
    );
  };

  const pushMessage = (msg) => {
    drawerState.messages.push({
      id: msg.id ?? `msg-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
      role: msg.role,
      text: msg.text ?? '',
      meta: msg.meta ?? null,
      details: msg.details ?? null,
      actions: msg.actions ?? [],
      at: msg.at ?? new Date().toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' }),
    });
    if (drawerState.tab === 'chat') {
      renderBody();
      requestAnimationFrame(() => {
        if (bodyEl) bodyEl.scrollTop = bodyEl.scrollHeight;
      });
    }
  };

  const suggestBestDatasourceForAttachment = (att) => {
    const dataSources = state.model?.dataSources ?? [];
    if (!dataSources.length) return '';
    if (!att) return dataSources[0].apiName;
    const objectTypesByName = new Map((state.model?.objectTypes ?? []).map((t) => [t.apiName, t]));
    let bestDs = dataSources[0].apiName;
    let bestScore = -1;
    for (const ds of dataSources) {
      const ot = objectTypesByName.get(ds.objectType);
      const mappings = autoMatchColumns(att.columns ?? [], ds, ot);
      const matchedCount = Object.values(mappings).filter((m) => m.sourceField).length;
      if (matchedCount > bestScore) {
        bestScore = matchedCount;
        bestDs = ds.apiName;
      }
    }
    return bestDs;
  };

  const renderAttachments = () => {
    if (!attachmentsEl) return;
    if (!drawerState.attachments.length && !drawerState.uploading) {
      attachmentsEl.hidden = true;
      attachmentsEl.replaceChildren();
      return;
    }
    attachmentsEl.hidden = false;
    const cards = [];
    if (drawerState.uploading) {
      cards.push(element('div', { class: 'aifde-file-card uploading' }, '正在暂存并探查文件结构…'));
    }
    for (const att of drawerState.attachments) {
      if (att.kind === 'structured') {
        const colNames = (att.columns ?? []).map((c) => (typeof c === 'string' ? c : c.name));
        const colSummary = colNames.length
          ? `${colNames.slice(0, 6).join(', ')}${colNames.length > 6 ? ` 等 ${colNames.length} 列` : ''}`
          : '未识别列名';
        cards.push(
          element(
            'div',
            { class: 'aifde-file-card structured', 'data-attachment-id': att.id, 'data-attachment-kind': 'structured' },
            element(
              'div',
              { class: 'aifde-file-card-head' },
              element('span', { class: 'aifde-file-badge' }, (att.format || 'CSV').toUpperCase()),
              element('strong', { class: 'aifde-file-name', title: att.filename }, att.filename),
              element('span', { class: 'subtle' }, `${att.rowCount ?? 0} 行 · ${formatBytes(att.size)}`),
              element(
                'button',
                {
                  type: 'button',
                  class: 'aifde-icon-btn',
                  'aria-label': `移除 ${att.filename}`,
                  onclick: () => {
                    drawerState.attachments = drawerState.attachments.filter((x) => x.id !== att.id);
                    if (drawerState.diSelectedAttachmentId === att.id) {
                      const nextStructured = drawerState.attachments.find((x) => x.kind === 'structured');
                      drawerState.diSelectedAttachmentId = nextStructured?.id ?? '';
                    }
                    renderAttachments();
                    if (drawerState.tab === 'chat' && drawerState.activeMode === 'data_integration') {
                      renderBody();
                    }
                  },
                },
                '×',
              ),
            ),
            element('div', { class: 'aifde-file-columns', title: colNames.join(', ') }, `列摘要：${colSummary}`),
            element(
              'div',
              { class: 'aifde-file-actions' },
              button(
                'AI FDE 生成管道并干跑自修',
                () => {
                  drawerState.diSelectedAttachmentId = att.id;
                  if (!drawerState.diTargetDatasource) {
                    drawerState.diTargetDatasource = suggestBestDatasourceForAttachment(att);
                  }
                  setActiveMode('data_integration');
                  setTab('chat');
                  runDataIntegrationAutonomousLoop(att);
                },
                'primary aifde-btn-sm',
              ),
              button(
                '让 AI FDE 分析并起草导入/变更方案',
                () => draftPlanFromAttachment(att),
                'aifde-btn-sm',
              ),
              button(
                '一键带入数据导入向导',
                async () => {
                  if (!openImportWizardWithUpload) {
                    notice('当前页面暂未启用导入向导。', true);
                    return;
                  }
                  await openImportWizardWithUpload(att.stagedUpload);
                },
                'aifde-btn-sm',
              ),
            ),
          ),
        );
      } else {
        const preview = String(att.text ?? '').split('\n').slice(0, 2).join(' ').slice(0, 110);
        cards.push(
          element(
            'div',
            { class: 'aifde-file-card doc', 'data-attachment-id': att.id, 'data-attachment-kind': 'text' },
            element(
              'div',
              { class: 'aifde-file-card-head' },
              element('span', { class: 'aifde-file-badge doc' }, (fileExtension(att.filename) || 'DOC').toUpperCase()),
              element('strong', { class: 'aifde-file-name', title: att.filename }, att.filename),
              element('span', { class: 'subtle' }, `${att.lineCount ?? 0} 行 · ${formatBytes(att.size)}`),
              element(
                'button',
                {
                  type: 'button',
                  class: 'aifde-icon-btn',
                  'aria-label': `移除 ${att.filename}`,
                  onclick: () => {
                    drawerState.attachments = drawerState.attachments.filter((x) => x.id !== att.id);
                    renderAttachments();
                  },
                },
                '×',
              ),
            ),
            preview && element('div', { class: 'aifde-file-preview' }, preview),
            element(
              'div',
              { class: 'aifde-file-actions' },
              button(
                '让 AI FDE 基于文档起草变更方案',
                () => draftPlanFromAttachment(att),
                'primary aifde-btn-sm',
              ),
            ),
          ),
        );
      }
    }
    attachmentsEl.replaceChildren(...cards);
  };

  const stageStructuredUpload = async (file) => {
    const opts = uploadOptionsForFile(file.name);
    const bytes = await file.arrayBuffer();
    const params = new URLSearchParams({ ontology: state.ontology });
    if (state.organization) params.set('organization', state.organization);
    const authKey = getAuthKey();
    const response = await fetch(`/ontology/pipeline-uploads?${params.toString()}`, {
      method: 'POST',
      credentials: 'same-origin',
      headers: {
        ...getAuthHeaders('POST'),
        'Content-Type': 'application/octet-stream',
        'x-upload-filename': encodeURIComponent(file.name),
        'x-upload-format': opts.format,
        'x-upload-delimiter': encodeURIComponent(opts.delimiter),
        'x-upload-has-header': String(opts.hasHeader),
      },
      body: bytes,
    });
    const body = await response.json().catch(() => ({ error: '暂存上传响应无法解析' }));
    if (!response.ok) {
      if (response.status === 401) {
        handleAuthExpired?.(authKey);
      }
      throw new Error(body.error || `暂存上传失败（HTTP ${response.status}）`);
    }
    return body;
  };

  const readBoundedTextFile = async (file) => {
    if (file.size > MAX_TEXT_ATTACHMENT_BYTES) {
      throw new Error(`文档「${file.name}」超过 ${formatBytes(MAX_TEXT_ATTACHMENT_BYTES)} 上限，请拆分后附加。`);
    }
    const text = await file.text();
    const lineCount = text ? text.split(/\r?\n/).length : 0;
    return {
      id: `att-${Date.now()}-${Math.random().toString(36).slice(2, 7)}`,
      kind: 'text',
      filename: file.name,
      size: file.size,
      text,
      lineCount,
    };
  };

  const handleIncomingFiles = async (fileList) => {
    const files = Array.from(fileList ?? []).filter(Boolean);
    if (!files.length) return;
    if (!isAuthed()) {
      notice('请先连接账户后再拖入文件。', true);
      return;
    }
    drawerState.uploading = true;
    renderAttachments();
    try {
      for (const file of files) {
        const kind = classifyDroppedFile(file.name, file.type);
        if (kind === 'unsupported') {
          notice(`暂不支持文件类型：${file.name}（支持 CSV/TSV/JSON/JSONL/MD/TXT/YAML/SQL）`, true);
          continue;
        }
        if (kind === 'structured' || kind === 'json') {
          try {
            const staged = await stageStructuredUpload(file);
            const att = {
              id: `att-${staged.uploadId ?? Date.now()}`,
              kind: 'structured',
              filename: staged.filename ?? file.name,
              format: staged.format ?? fileExtension(file.name),
              size: staged.bytes ?? file.size,
              rowCount: staged.rowCount ?? 0,
              columns: staged.schema?.columns ?? [],
              sampleRows: staged.sampleRows ?? [],
              stagedUpload: staged,
            };
            drawerState.attachments.push(att);
            drawerState.diSelectedAttachmentId = att.id;
            drawerState.diTargetDatasource = suggestBestDatasourceForAttachment(att);
            notice(`已暂存数据文件「${file.name}」（${staged.rowCount ?? 0} 行）。`);
          } catch (uploadError) {
            if (kind === 'json' && file.size <= MAX_TEXT_ATTACHMENT_BYTES) {
              const docAtt = await readBoundedTextFile(file);
              drawerState.attachments.push(docAtt);
              notice(`已将 JSON 文档「${file.name}」作为结构化上下文附加。`);
            } else {
              throw uploadError;
            }
          }
        } else {
          const docAtt = await readBoundedTextFile(file);
          drawerState.attachments.push(docAtt);
          notice(`已附加文档上下文「${file.name}」（${docAtt.lineCount} 行）。`);
        }
      }
    } catch (error) {
      notice(error.message || '文件处理失败', true);
    } finally {
      drawerState.uploading = false;
      renderAttachments();
      if (drawerState.tab === 'chat' && drawerState.activeMode === 'data_integration') {
        renderBody();
      }
    }
  };

  const refreshModes = async () => {
    if (!isAuthed()) return;
    try {
      const data = await request('/workbench/aifde/modes');
      const incoming = Array.isArray(data) ? data : Array.isArray(data?.modes) ? data.modes : null;
      if (incoming?.length) {
        const merged = DEFAULT_AIFDE_MODES.map((fallback) => {
          const remote = incoming.find((m) => m?.id === fallback.id);
          return remote
            ? {
                ...fallback,
                label: remote.label || fallback.label,
                enLabel: remote.enLabel || fallback.enLabel,
                scopePill: remote.scopePill || fallback.scopePill,
                description: remote.description || fallback.description,
                isolation: remote.isolation || fallback.isolation,
                readOnly: typeof remote.readOnly === 'boolean' ? remote.readOnly : fallback.readOnly,
              }
            : { ...fallback };
        });
        drawerState.modes = merged;
        drawerState.modesSource = data?.source ?? 'mdn_agents';
        renderModeBar();
      }
    } catch {
      // Keep canonical built-in 4 modes gracefully
    }
  };

  const refreshStatus = async () => {
    if (!isAuthed()) return;
    drawerState.statusLoading = true;
    renderHeaderStatus();
    try {
      const data = await request('/workbench/aifde/status');
      drawerState.status = {
        configured: Boolean(data.configured),
        healthy: Boolean(data.healthy),
        mode: data.mode ?? (data.configured ? 'mdn_agents_governed' : 'local_foundry_only'),
        providersCount: typeof data.providersCount === 'number' ? data.providersCount : undefined,
        reviewerTokenConfigured: Boolean(data.reviewerTokenConfigured),
        capabilities: Array.isArray(data.capabilities) ? data.capabilities : [],
        defaults: data.defaults ?? { mcpServerId: null, projectId: null, agentId: null },
      };
      if (!drawerState.draftMcpServerId && drawerState.status.defaults?.mcpServerId) {
        drawerState.draftMcpServerId = drawerState.status.defaults.mcpServerId;
      }
    } catch {
      drawerState.status = {
        configured: false,
        healthy: false,
        mode: 'local_foundry_only',
        capabilities: ['local_impact_analysis', 'local_pipeline_preview', 'local_upload_staging', 'local_context_assist'],
        defaults: { mcpServerId: null, projectId: null, agentId: null },
      };
    } finally {
      drawerState.statusLoading = false;
      renderHeaderStatus();
      if (drawerState.open && drawerState.tab === 'proposals') {
        renderBody();
      }
    }
  };

  const buildScopedProposalsQuery = (statusFilter = '') => {
    const params = new URLSearchParams();
    if (statusFilter) params.set('status', statusFilter);
    const defaultMcp = drawerState.status.defaults?.mcpServerId;
    if (defaultMcp) params.set('mcp_server_id', defaultMcp);
    if (state.ontology) params.set('target_ontology', state.ontology);
    const qs = params.toString();
    return qs ? `?${qs}` : '';
  };

  /**
   * Send one turn to MDN-Agents governed session under an explicit mode, reading inline reply or polling /events cleanly.
   * Stops polling immediately on any terminal turn state (`requires_action`, `blocked`, `completed`, `failed`, `cancelled`, `idle`).
   */
  const requestAiFdeTurn = async ({ mode, message, title, context = {}, attachments = [], resetSession = false }) => {
    const slot = getSessionSlot(mode);
    if (resetSession) {
      slot.sessionId = null;
      slot.lastEventSeq = -1;
    }

    const defaultMcp = drawerState.status.defaults?.mcpServerId;
    const activeOntology = state.ontology ?? drawerState.status.defaults?.ontology ?? undefined;
    let response;
    if (!slot.sessionId) {
      response = await request('/workbench/aifde/sessions', {
        title: title || `Foundry Workbench · ${activeOntology ?? 'Ontology'} (${mode})`,
        mode,
        ...(drawerState.status.defaults?.agentId ? { agent_id: drawerState.status.defaults.agentId } : {}),
        ...(defaultMcp ? { mcp_server_id: defaultMcp } : {}),
        ...(activeOntology ? { target_ontology: activeOntology } : {}),
        context,
        attachments,
        message,
      });
      slot.sessionId = response?.id ?? response?.session_id ?? null;
      slot.lastEventSeq = -1;
    } else {
      const sessionId = slot.sessionId;
      try {
        response = await request(`/workbench/aifde/sessions/${encodeURIComponent(sessionId)}/messages`, {
          mode, message, context, attachments,
        });
      } catch (error) {
        // A failed poll may follow an accepted turn. Only offer recovery for a rejected send.
        if (error.status === 403 && error.code === 'forbidden') error.deniedSession = { mode, sessionId };
        throw error;
      }
    }

    if (drawerState.sessionByMode.get(mode) !== slot) throw new Error('工作台登录已更改。');
    if (mode === drawerState.activeMode) {
      drawerState.sessionId = slot.sessionId;
      drawerState.lastEventSeq = slot.lastEventSeq;
    }

    const inlineReply =
      (typeof response?.reply === 'string' && response.reply.trim()) ||
      (typeof response?.assistant_message === 'string' && response.assistant_message.trim()) ||
      (typeof response?.message_reply === 'string' && response.message_reply.trim()) ||
      null;
    const inlineStatus = normalizeTurnStatusValue(
      response?.status ?? response?.session_status ?? response?.turn_status ?? response?.state,
    );
    const inlineBlocker =
      extractTextFromMessageField(response?.reason) ??
      extractTextFromMessageField(response?.blocker) ??
      extractTextFromMessageField(response?.error) ??
      extractTextFromMessageField(response?.prompt) ??
      null;

    if (inlineReply) {
      return {
        sessionId: slot.sessionId,
        replyText: inlineReply,
        status: inlineStatus ?? 'completed',
        blockerText: inlineBlocker,
        requiredAction: response?.required_action ?? response?.pending_approval ?? null,
        terminal: true,
      };
    }

    if (slot.sessionId) {
      // Short fast schedule for synchronous/mock backends; extends cleanly when upstream reports an active running status
      const fastDelays = [0, 120, 220, 350, 500];
      const activeExtraDelays = [700, 1000, 1200, 1500, 1500, 1500, 2000, 2000, 2000, 2000, 2000, 2000];
      let latestOutcome = null;
      const pollOnce = async () => {
        if (drawerState.sessionByMode.get(mode) !== slot) throw new Error('工作台登录已更改。');
        const events = await request(`/workbench/aifde/sessions/${encodeURIComponent(slot.sessionId)}/events`);
        if (drawerState.sessionByMode.get(mode) !== slot) throw new Error('工作台登录已更改。');
        // A newly queued session can still be idle in the POST snapshot.
        return inspectSessionTurnOutcome(events, slot.lastEventSeq, inlineStatus === 'idle' ? null : response);
      };

      let sawActiveStatus = inlineStatus === 'idle' || response?.event_type === 'user.message';
      for (const delayMs of fastDelays) {
        if (delayMs > 0) await sleep(delayMs);
        try {
          const outcome = await pollOnce();
          latestOutcome = outcome;
          if (outcome.seq > slot.lastEventSeq) {
            slot.lastEventSeq = outcome.seq;
            if (mode === drawerState.activeMode) drawerState.lastEventSeq = slot.lastEventSeq;
          }
          if (outcome.terminal) {
            return {
              sessionId: slot.sessionId,
              replyText: outcome.replyText,
              status: outcome.status,
              blockerText: outcome.blockerText ?? inlineBlocker,
              requiredAction: outcome.requiredAction,
              terminal: true,
            };
          }
          if (outcome.status && !isTerminalTurnStatus(outcome.status)) {
            sawActiveStatus = true;
          }
        } catch {
          break;
        }
      }

      if (sawActiveStatus && !latestOutcome?.terminal) {
        for (const delayMs of activeExtraDelays) {
          await sleep(delayMs);
          try {
            const outcome = await pollOnce();
            latestOutcome = outcome;
            if (outcome.seq > slot.lastEventSeq) {
              slot.lastEventSeq = outcome.seq;
              if (mode === drawerState.activeMode) drawerState.lastEventSeq = slot.lastEventSeq;
            }
            if (outcome.terminal) {
              return {
                sessionId: slot.sessionId,
                replyText: outcome.replyText,
                status: outcome.status,
                blockerText: outcome.blockerText ?? inlineBlocker,
                requiredAction: outcome.requiredAction,
                terminal: true,
              };
            }
          } catch {
            break;
          }
        }
      }

      if (latestOutcome) {
        return {
          sessionId: slot.sessionId,
          replyText: latestOutcome.replyText,
          status: latestOutcome.status ?? inlineStatus,
          blockerText: latestOutcome.blockerText ?? inlineBlocker,
          requiredAction: latestOutcome.requiredAction,
          terminal: Boolean(latestOutcome.terminal || isTerminalTurnStatus(inlineStatus)),
        };
      }
    }

    return {
      sessionId: slot.sessionId,
      replyText: null,
      status: inlineStatus,
      blockerText: inlineBlocker,
      requiredAction: response?.required_action ?? response?.pending_approval ?? null,
      terminal: isTerminalTurnStatus(inlineStatus),
    };
  };

  const refreshProposals = async () => {
    if (!isAuthed()) return;
    if (!drawerState.status.configured) {
      drawerState.proposals = [];
      drawerState.proposalsError = null;
      renderBody();
      return;
    }
    drawerState.proposalsLoading = true;
    drawerState.proposalsError = null;
    renderBody();
    try {
      const qs = buildScopedProposalsQuery(drawerState.proposalFilterStatus);
      const list = await request(`/workbench/aifde/proposals${qs}`);
      const rawItems = Array.isArray(list)
        ? list
        : Array.isArray(list?.items)
          ? list.items
          : Array.isArray(list?.proposals)
            ? list.proposals
            : [];
      drawerState.proposals = rawItems.filter((item) => item && typeof item === 'object');
      // Pre-warm canonical artifact digests for proposals that omit upstream artifact_digest
      for (const item of drawerState.proposals) {
        const pid = item?.id ?? item?.proposal_id ?? item?.proposalId;
        const existingDigest = item.artifact_digest ?? item.artifactDigest;
        if (pid && item.artifact && typeof item.artifact === 'object' && !existingDigest && !drawerState.artifactDigestByProposal.has(pid)) {
          void computeArtifactDigestHex(item.artifact).then((hex) => {
            if (hex) {
              drawerState.artifactDigestByProposal.set(pid, hex);
              if (drawerState.open && drawerState.tab === 'proposals') renderBody();
            }
          });
        }
      }
    } catch (error) {
      drawerState.proposalsError = error?.message || '读取 FDE 提案失败';
    } finally {
      drawerState.proposalsLoading = false;
      renderBody();
    }
  };

  const inspectProposalDetail = async (proposalId) => {
    drawerState.selectedProposalId = proposalId;
    drawerState.detailLoading = true;
    renderBody();
    try {
      const reviewerToken = (drawerState.reviewerTokenByProposal.get(proposalId) ?? '').trim();
      const detail = await request(`/workbench/aifde/proposals/${encodeURIComponent(proposalId)}`, undefined, {
        headers: reviewerToken ? { 'X-Reviewer-Authorization': reviewerToken } : undefined,
      });
      drawerState.selectedProposalDetail = detail;
    } catch (error) {
      notice(error.message || '读取提案详情失败', true);
    } finally {
      drawerState.detailLoading = false;
      renderBody();
    }
  };

  const submitProposalAction = async (proposalId, action) => {
    const reviewerToken = (drawerState.reviewerTokenByProposal.get(proposalId) ?? '').trim();
    const comment = (drawerState.reviewCommentByProposal.get(proposalId) ?? '').trim();
    if (action === 'reject' && !comment) {
      notice('驳回提案时请填写驳回原因。', true);
      return;
    }
    drawerState.actionBusyId = `${proposalId}:${action}`;
    renderBody();
    try {
      const body =
        action === 'approve'
          ? comment ? { comment } : {}
          : action === 'reject'
            ? { reason: comment }
            : action === 'continue'
              ? comment ? { note: comment } : {}
              : comment ? { cancel_reason: comment } : {};
      const updated = await request(
        `/workbench/aifde/proposals/${encodeURIComponent(proposalId)}/${action}`,
        body,
        {
          headers: reviewerToken ? { 'X-Reviewer-Authorization': reviewerToken } : undefined,
        },
      );
      notice(`提案操作（${action}）已完成，当前状态：${formatProposalStatus(updated?.status).label}。`);
      if (drawerState.selectedProposalId === proposalId) {
        drawerState.selectedProposalDetail = updated;
      }
      await refreshProposals();
    } catch (error) {
      notice(error.message || `提案操作失败（${action}）`, true);
    } finally {
      drawerState.actionBusyId = null;
      renderBody();
    }
  };

  const refreshFoundryAfterGovernedApply = async (artifactKind) => {
    try {
      if (artifactKind === 'ontology_branch') {
        const membership = await service('workbench_access', { _organization: undefined });
        state.membership = membership;
        const statusEl = document.querySelector('#definition-status');
        if (statusEl && membership) {
          statusEl.textContent = `${membership.ontology} · 版本 ${membership.version}`;
          statusEl.title = membership.release ?? '';
          statusEl.dataset.release = membership.release ?? '';
        }
        state.model = await request('/ontology?ontology=' + encodeURIComponent(state.ontology));
        state.raw = null;
        await navigate(state.page);
      } else if (artifactKind === 'pipeline_draft') {
        if (state.page === 'pipelines') {
          await navigate('pipelines');
        }
      } else if (artifactKind === 'workshop_view') {
        drawerState.wsLoop.previewActive = false;
        if (state.pendingWorkshopPreview) {
          state.pendingWorkshopPreview = null;
        }
        if (state.page === 'solutionViews') {
          await navigate('solutionViews');
        }
      } else if (artifactKind === 'wasm_function') {
        if (state.page === 'functionInvocations') {
          await navigate('functionInvocations');
        }
      }
    } catch {
      // Best-effort live UI refresh; the governed apply already succeeded on Foundry.
    }
  };

  const executeGovernedApply = async (proposal) => {
    const pid = proposal?.id ?? proposal?.proposal_id;
    if (!pid || drawerState.actionBusyId !== null) return;
    let expectedDigest =
      typeof proposal.artifact_digest === 'string' && proposal.artifact_digest.trim()
        ? proposal.artifact_digest.trim().toLowerCase()
        : drawerState.artifactDigestByProposal.get(pid);
    if (!expectedDigest && proposal.artifact && typeof proposal.artifact === 'object') {
      expectedDigest = await computeArtifactDigestHex(proposal.artifact);
    }
    if (!expectedDigest) {
      drawerState.applyErrorByProposal.set(pid, {
        code: 'artifact_digest_missing',
        error: '缺少合法的 SHA-256 产物摘要，无法执行防篡改受控落地。',
      });
      renderBody();
      return;
    }

    const expectedBaseReleaseDigest =
      proposal.artifact?.base_release_digest ??
      proposal.artifact?.base_release ??
      proposal.base_release_digest ??
      proposal.ontology_release ??
      undefined;
    const note = (drawerState.applyNoteByProposal.get(pid) ?? '').trim();

    drawerState.applyErrorByProposal.delete(pid);
    drawerState.actionBusyId = `${pid}:apply`;
    renderBody();
    try {
      const authKey = getAuthKey();
      const response = await fetch(`/workbench/aifde/proposals/${encodeURIComponent(pid)}/apply`, {
        method: 'POST',
        credentials: 'same-origin',
        headers: {
          ...getAuthHeaders('POST'),
          'Content-Type': 'application/json',
        },
        body: JSON.stringify({
          expectedArtifactDigest: expectedDigest,
          ...(typeof expectedBaseReleaseDigest === 'string' && /^[0-9a-f]{64}$/i.test(expectedBaseReleaseDigest)
            ? { expectedBaseReleaseDigest: expectedBaseReleaseDigest.toLowerCase() }
            : {}),
          ...(note ? { note } : {}),
        }),
      });
      const body = await response.json().catch(() => ({ error: '受控落地响应解析失败' }));
      if (response.status === 401) {
        handleAuthExpired(authKey);
      }
      if (!response.ok || body?.ok === false) {
        const errCode = body?.code || `http_${response.status}`;
        const errMsg = body?.error || `受控落地被安全门禁拦截（HTTP ${response.status}）`;
        drawerState.applyErrorByProposal.set(pid, {
          code: errCode,
          status: response.status,
          error: errMsg,
        });
        notice(errMsg, true);
        return;
      }

      drawerState.applyConfirmProposalId = null;
      drawerState.appliedReceiptsByProposal.set(pid, body);
      const artifactKind = body?.artifactKind ?? proposal.artifact?.kind;
      const successDesc =
        artifactKind === 'pipeline_draft'
          ? `管道 ${body?.result?.name ?? ''}@${body?.result?.version ?? ''} 已受控注册到 Foundry`
          : artifactKind === 'wasm_function'
            ? `函数组件 ${body?.result?.name ?? ''}@${body?.result?.version ?? ''} 已通过沙箱复检并受控注册`
            : artifactKind === 'workshop_view'
              ? `Workshop 视图「${body?.result?.title ?? body?.result?.solution_id ?? ''}」已受控安装到业务应用`
              : `本体分支已受控合并并激活发布 ${formatShortDigest(body?.result?.release_digest ?? body?.result?.releaseDigest)}`;
      notice(`受控落地完成：${successDesc}。`);
      await refreshFoundryAfterGovernedApply(artifactKind);
      await refreshProposals();
    } catch (error) {
      const errMsg = error?.message || '受控落地请求失败';
      drawerState.applyErrorByProposal.set(pid, { code: 'network_error', error: errMsg });
      notice(errMsg, true);
    } finally {
      drawerState.actionBusyId = null;
      renderBody();
    }
  };

  const submitDraftProposal = async ({
    title,
    goal,
    mcpServerId,
    attachments = drawerState.attachments,
    mode = drawerState.activeMode,
    artifact,
    diffSummary,
    verificationReceipt,
    generatedChangesSummary,
  } = {}) => {
    if (drawerState.draftSubmitting) return null;
    const live = getLiveContext();
    const finalTitle = String(title ?? drawerState.draftTitle ?? '').trim() || `${live.ontology ?? 'Ontology'} 变更与导入提案`;
    const finalGoal = String(goal ?? drawerState.draftGoal ?? '').trim() || '基于当前工作台上下文与附加样本生成只读 FDE 变更方案。';
    const finalMcpServerId = String(mcpServerId ?? drawerState.draftMcpServerId ?? drawerState.status.defaults?.mcpServerId ?? '').trim();

    const changedProperties = [];
    if (live.objectType && state.model?.objectTypes) {
      const ot = state.model.objectTypes.find((t) => t.apiName === live.objectType);
      if (ot) {
        for (const prop of Object.keys(ot.properties ?? {}).slice(0, 6)) {
          changedProperties.push({ object_type: ot.apiName, property: prop });
        }
      }
    }
    const sourceFields = [];
    const inputSamples = {
      workbench_context: {
        ontology: live.ontology,
        page: live.page,
        object_type: live.objectType,
        selected_object: live.selectedObjectRef,
      },
      attachments: attachments.map((att) =>
        att.kind === 'structured'
          ? {
              kind: 'structured',
              filename: att.filename,
              upload_path: att.stagedUpload?.path,
              row_count: att.rowCount,
              columns: att.columns,
              sample_rows: (att.sampleRows ?? []).slice(0, 3),
            }
          : {
              kind: 'text',
              filename: att.filename,
              size: att.size,
              preview: String(att.text ?? '').slice(0, 4000),
            },
      ),
    };
    for (const att of attachments) {
      if (att.kind === 'structured') {
        for (const col of att.columns ?? []) {
          const name = typeof col === 'string' ? col : col.name;
          if (name && sourceFields.length < 30) sourceFields.push(name);
        }
      }
    }

    const payload = {
      title: finalTitle,
      goal: finalGoal,
      ...(mode && MODE_BY_ID.has(mode) ? { mode } : {}),
      ...(finalMcpServerId ? { mcp_server_id: finalMcpServerId } : {}),
      ...(live.ontology ? { target_ontology: live.ontology, ontology: live.ontology } : {}),
      ...(drawerState.status.defaults?.projectId ? { project_id: drawerState.status.defaults.projectId } : {}),
      ...(live.release ? { ontology_release: live.release } : {}),
      ...(artifact && typeof artifact === 'object' ? { artifact } : {}),
      ...(diffSummary && typeof diffSummary === 'object' ? { diff_summary: diffSummary } : {}),
      ...(verificationReceipt && typeof verificationReceipt === 'object' ? { verification_receipt: verificationReceipt } : {}),
      changed_properties: changedProperties,
      source_fields: sourceFields,
      input_samples: inputSamples,
      generated_changes: {
        summary:
          generatedChangesSummary ||
          `围绕 ${live.objectType ?? live.ontology ?? '当前本体'} 与 ${attachments.length} 份附件生成的只读草案`,
      },
    };

    drawerState.draftSubmitting = true;
    renderBody();
    try {
      const created = await request('/workbench/aifde/proposals', payload);
      drawerState.showNewProposalForm = false;
      drawerState.draftTitle = '';
      drawerState.draftGoal = '';
      drawerState.selectedProposalId = created?.id ?? created?.proposal_id ?? null;
      drawerState.selectedProposalDetail = created;
      notice(`已提交结构化 FDE 提案「${created?.title ?? finalTitle}」。`);
      await refreshProposals();
      return created;
    } catch (error) {
      notice(error.message || '创建 FDE 提案失败', true);
      throw error;
    } finally {
      drawerState.draftSubmitting = false;
      renderBody();
    }
  };

  // =========================================================================
  // Autonomous Loop #1: Data Integration (CSV/JSON -> Draft DAG -> preview_pipeline -> Self-Repair <= 3)
  // =========================================================================
  const buildLocalFallbackPipelineSpec = (att, targetDsName) => {
    const dataSources = state.model?.dataSources ?? [];
    const ds = dataSources.find((d) => d.apiName === targetDsName) ?? dataSources[0];
    const ot = (state.model?.objectTypes ?? []).find((t) => t.apiName === ds?.objectType);
    const mappings = ds ? autoMatchColumns(att.columns ?? [], ds, ot) : {};
    const fieldMappings = Object.values(mappings)
      .filter((m) => m.sourceField)
      .map((m) => {
        const propSchemaType = ot?.properties?.[m.propName]?.schema?.type;
        const cast =
          propSchemaType === 'number'
            ? 'number'
            : propSchemaType === 'integer'
              ? 'integer'
              : propSchemaType === 'boolean'
                ? 'boolean'
                : undefined;
        return {
          targetField: m.propName,
          sourceField: m.sourceField,
          trim: true,
          ...(cast ? { cast } : {}),
        };
      });
    const baseName = String(att.filename || 'upload')
      .replace(/\.[^.]+$/, '')
      .replace(/[^A-Za-z0-9_-]+/g, '-')
      .toLowerCase();
    return {
      name: `aifde-${baseName || 'import'}`,
      version: '1.0.0',
      targetDatasource: ds?.apiName || targetDsName,
      definition: {
        fullSyncBehavior: 'upsert',
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: 'staged_upload_source' }],
        steps: [
          {
            id: 'map_fields_1',
            kind: 'map_fields',
            dropUnmapped: true,
            mappings: fieldMappings,
          },
        ],
        expectations: ot?.primaryKey
          ? [{ name: 'primary-key-1', kind: 'primary_key', field: ot.primaryKey, onFailure: 'quarantine_row' }]
          : [],
      },
    };
  };

  const runDataIntegrationAutonomousLoop = async (specificAttachment = null) => {
    if (drawerState.diLoop.running) return;
    if (!isAuthed()) {
      notice('请先连接账户后再运行管道生成自修循环。', true);
      return;
    }
    const structuredAttachments = drawerState.attachments.filter((a) => a.kind === 'structured');
    const att =
      specificAttachment ??
      structuredAttachments.find((a) => a.id === drawerState.diSelectedAttachmentId) ??
      structuredAttachments[structuredAttachments.length - 1];

    if (!att) {
      notice('请先拖入或选择 CSV / TSV / JSON / JSONL 文件，再运行管道生成与干跑自修。', true);
      fileInput?.click();
      return;
    }

    const dataSources = state.model?.dataSources ?? [];
    const targetDsName =
      drawerState.diTargetDatasource ||
      suggestBestDatasourceForAttachment(att) ||
      dataSources[0]?.apiName ||
      '';
    if (!targetDsName) {
      notice('当前本体尚未注册任何 DataSource，无法执行 Pipeline 干跑预览。', true);
      return;
    }
    drawerState.diSelectedAttachmentId = att.id;
    drawerState.diTargetDatasource = targetDsName;

    const targetDs = dataSources.find((d) => d.apiName === targetDsName);
    const targetOt = (state.model?.objectTypes ?? []).find((t) => t.apiName === targetDs?.objectType);
    const stagedOpts = uploadOptionsForFile(att.filename);

    const loop = {
      running: true,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [],
      draft: null,
      previewResult: null,
      attachment: att,
      verified: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    };
    drawerState.diLoop = loop;
    renderBody();

    const schemaBrief = {
      ontology: state.ontology,
      targetDatasource: targetDsName,
      targetObjectType: targetOt
        ? {
            apiName: targetOt.apiName,
            primaryKey: targetOt.primaryKey,
            properties: Object.fromEntries(
              Object.entries(targetOt.properties ?? {}).map(([k, v]) => [
                k,
                { type: v?.schema?.type ?? 'string', required: Boolean(v?.required) },
              ]),
            ),
          }
        : null,
      stagedFile: {
        filename: att.filename,
        rowCount: att.rowCount,
        columns: att.columns ?? [],
        sampleRows: (att.sampleRows ?? []).slice(0, 5),
      },
    };

    const userIntent = drawerState.diInstruction.trim();
    let lastDiagnostic = null;

    try {
      for (let iter = 1; iter <= MAX_AUTONOMOUS_LOOP_ITERATIONS; iter++) {
        loop.iterations = iter;
        const traceEntry = {
          iteration: iter,
          status: 'running',
          message: iter === 1 ? `第 1 轮：正在向 AI FDE 起草 Pipeline Builder DAG…` : `第 ${iter} 轮：正在根据干跑诊断自动修正管道草案…`,
          detail: '',
        };
        loop.trace.push(traceEntry);
        renderBody();

        let rawSpec = null;
        if (drawerState.status.configured && drawerState.status.healthy) {
          const prompt =
            iter === 1
              ? [
                  '[AI FDE 模式: data_integration · 隔离草稿干跑循环]',
                  `请基于以下暂存文件与目标本体 DataSource 生成一个合法的 MDN-Foundry Pipeline Builder DAG JSON（仅输出 \`\`\`json ... \`\`\` 代码块，字段包含 name, version, targetDatasource, definition: { fullSyncBehavior, primaryInput, inputs, steps, expectations }）。`,
                  `可用 step.kind：${STEP_KINDS.join(', ')}。`,
                  userIntent ? `用户补充要求：${userIntent}` : '',
                  `上下文：${JSON.stringify(schemaBrief)}`,
                ]
                  .filter(Boolean)
                  .join('\n')
              : [
                  `[第 ${iter - 1} 轮干跑自修反馈]`,
                  `上一轮 preview_pipeline 干跑未通过，具体诊断如下：`,
                  lastDiagnostic,
                  `请修正上述问题，返回完整修复后的 Pipeline Builder DAG JSON（\`\`\`json ... \`\`\` 代码块），确保 0 隔离行且所有质量门禁通过。`,
                ].join('\n');

          const turn = await requestAiFdeTurn({
            mode: 'data_integration',
            title: `数据集成自修 · ${att.filename} → ${targetDsName}`,
            message: prompt,
            context: {
              ontology: state.ontology,
              targetDatasource: targetDsName,
              iteration: iter,
            },
            attachments: [
              {
                kind: 'structured',
                filename: att.filename,
                uploadPath: att.stagedUpload?.path,
                rowCount: att.rowCount,
              },
            ],
            resetSession: iter === 1,
          });

          if (!turn.replyText) {
            traceEntry.status = 'failed';
            traceEntry.message =
              turn.status === 'requires_action' || turn.status === 'blocked'
                ? `第 ${iter} 轮：上游要求人工确认或策略阻塞 (${turn.status})`
                : `第 ${iter} 轮：上游 AI FDE 未返回有效内容`;
            traceEntry.detail = turn.blockerText || '';
            lastDiagnostic = turn.blockerText || 'AI FDE returned empty response';
            renderBody();
            if (turn.status === 'requires_action' || turn.status === 'blocked' || turn.status === 'cancelled') {
              break;
            }
            continue;
          }
          const extracted = extractStructuredJsonFromReply(turn.replyText);
          if (!extracted.ok) {
            traceEntry.status = 'repaired';
            traceEntry.message = `第 ${iter} 轮：JSON 解析失败 → 自动反馈 AI FDE 修正`;
            traceEntry.detail = extracted.error;
            lastDiagnostic = `JSON parse error: ${extracted.error}`;
            continue;
          }
          rawSpec = extracted.value;
        } else {
          rawSpec = buildLocalFallbackPipelineSpec(att, targetDsName);
        }

        const normalized = normalizeAiPipelineDraft(rawSpec, {
          dataSources,
          defaultTargetDatasource: targetDsName,
          defaultConnectionName: 'staged_upload_source',
          defaultName: `aifde-${targetDsName.toLowerCase()}`,
        });

        if (!normalized.ok) {
          const errMsg = normalized.errors.join('；');
          traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
          traceEntry.message =
            iter < MAX_AUTONOMOUS_LOOP_ITERATIONS
              ? `第 ${iter} 轮：草案结构校验失败 → 自动反馈 AI FDE 修正`
              : `第 ${iter} 轮：草案结构校验失败`;
          traceEntry.detail = errMsg;
          lastDiagnostic = `Pipeline spec schema validation failed: ${errMsg}`;
          renderBody();
          continue;
        }

        loop.draft = normalized.draft;
        const primaryAlias = normalized.draft.definition.primaryInput || normalized.draft.definition.inputs[0]?.alias || 'raw';
        const draftInputs = {};
        for (const inp of normalized.draft.definition.inputs) {
          if (inp.alias === primaryAlias) {
            draftInputs[inp.alias] = {
              kind: 'staged_upload',
              path: att.stagedUpload.path,
              delimiter: stagedOpts.delimiter ?? ',',
              hasHeader: stagedOpts.hasHeader !== false,
            };
          } else {
            draftInputs[inp.alias] = { kind: 'connection', connectionName: inp.connectionName };
          }
        }

        try {
          // Real Foundry dry-run preview_pipeline (STRICTLY read-only, never calls register_pipeline / run_pipeline!)
          const previewRes = await service('preview_pipeline', {
            mode: 'full',
            targetDatasource: normalized.draft.targetDatasource,
            definition: normalized.draft.definition,
            draftInputs,
            sampleLimit: 50,
          });
          loop.previewResult = previewRes;

          const failedExpectations = (previewRes.expectationReport ?? []).filter((e) => !e.passed);
          const hasQuarantine = (previewRes.quarantinedRows ?? 0) > 0;
          const isAborted = Boolean(previewRes.aborted);

          if (!isAborted && !hasQuarantine && failedExpectations.length === 0) {
            traceEntry.status = 'passed';
            traceEntry.message = `第 ${iter} 轮：干跑通过 · 输入 ${previewRes.inputRows} 行 → 输出 ${previewRes.emittedRows} 行 · 隔离 0 行`;
            traceEntry.detail = `质量门禁全部通过 (${(previewRes.expectationReport ?? []).length} 项)`;
            loop.verified = true;
            renderBody();
            break;
          }

          const qSamples = (previewRes.sampleQuarantined ?? []).slice(0, 4);
          const reasonSummary = qSamples
            .map((q) => `${q?.reasonCode ?? q?.reason_code ?? 'error'}: ${q?.reasonDetail ?? q?.reason_detail ?? ''} (row=${safeJsonPreview(q?.rawRow ?? q?.raw_row, 300, '{}')})`)
            .join('; ');
          const expSummary = failedExpectations
            .map((e) => `${e.name}[${e.kind}] failedCount=${e.failedCount}`)
            .join('; ');
          const diagText = [
            `inputRows=${previewRes.inputRows}, emittedRows=${previewRes.emittedRows}, quarantinedRows=${previewRes.quarantinedRows}, aborted=${isAborted}`,
            expSummary ? `failedExpectations: ${expSummary}` : '',
            reasonSummary ? `quarantineSamples: ${reasonSummary}` : '',
          ]
            .filter(Boolean)
            .join('\n');

          traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
          traceEntry.message =
            iter < MAX_AUTONOMOUS_LOOP_ITERATIONS
              ? `第 ${iter} 轮：干跑检出 ${previewRes.quarantinedRows} 条隔离行${failedExpectations.length ? ` / ${failedExpectations.length} 项门禁未过` : ''} → 自动反馈 AI FDE 修正`
              : `第 ${iter} 轮：仍存在 ${previewRes.quarantinedRows} 条隔离行（已达最大自修轮次）`;
          traceEntry.detail = qSamples[0]
            ? `${qSamples[0].reasonCode} — ${qSamples[0].reasonDetail}`
            : expSummary || '干跑未通过质量校验';
          lastDiagnostic = diagText;
          renderBody();
        } catch (previewErr) {
          const errMsg = previewErr?.message || String(previewErr);
          traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
          traceEntry.message =
            iter < MAX_AUTONOMOUS_LOOP_ITERATIONS
              ? `第 ${iter} 轮：preview_pipeline 校验报错 → 自动反馈 AI FDE 修正`
              : `第 ${iter} 轮：preview_pipeline 校验报错`;
          traceEntry.detail = errMsg;
          lastDiagnostic = `preview_pipeline execution error: ${errMsg}`;
          renderBody();
        }
      }

      if (loop.verified) {
        notice(`AI FDE 数据集成自修通过（共 ${loop.iterations} 轮，输出 ${loop.previewResult.emittedRows} 行，隔离 0 行）。`);
      } else {
        notice(`已完成 ${loop.iterations} 轮干跑自修尝试，请查看诊断并可载入画布进一步调整。`, true);
      }
    } catch (error) {
      loop.error = error?.message || String(error);
      notice(`管道生成自修循环失败：${loop.error}`, true);
    } finally {
      loop.running = false;
      renderBody();
    }
  };

  const hydrateDraftIntoPipelineBuilder = async () => {
    const loop = drawerState.diLoop;
    if (!loop.draft) {
      notice('尚未生成可载入的管道草案。', true);
      return;
    }
    if (!loadDraftIntoPipelineBuilder) {
      notice('当前工作台未启用 Pipeline Builder 桥接。', true);
      return;
    }
    await loadDraftIntoPipelineBuilder(
      {
        ...loop.draft,
        stagedUpload: loop.attachment?.stagedUpload ?? null,
        aiFdeMeta: {
          iterations: loop.iterations,
          verified: loop.verified,
          filename: loop.attachment?.filename ?? '',
        },
      },
      loop.previewResult,
      loop.attachment?.stagedUpload ?? null,
    );
    notice(`已将 AI FDE 草案「${loop.draft.name}」载入 Pipeline Builder 画布（草稿未保存）。`);
  };

  const submitDataIntegrationProposal = async () => {
    const loop = drawerState.diLoop;
    if (!loop.draft) {
      notice('请先运行 AI FDE 生成管道并干跑自修。', true);
      return;
    }
    if (!drawerState.status.configured || !drawerState.status.healthy) {
      notice('提交结构化 FDE 提案需要已连接的 MDN-Agents 服务。', true);
      return;
    }
    const pr = loop.previewResult;
    const expReport = Array.isArray(pr?.expectationReport) ? pr.expectationReport : [];
    const expPassed = expReport.filter((e) => e.passed).length;

    const artifact = {
      kind: 'pipeline_draft',
      ontology: state.ontology ?? undefined,
      ...(state.membership?.release ? { base_release_digest: state.membership.release } : {}),
      name: loop.draft.name,
      version: loop.draft.version,
      target_datasource: loop.draft.targetDatasource,
      definition: loop.draft.definition,
      spec: {
        name: loop.draft.name,
        version: loop.draft.version,
        targetDatasource: loop.draft.targetDatasource,
        definition: loop.draft.definition,
      },
      staged_upload: loop.attachment
        ? {
            filename: loop.attachment.filename,
            path: loop.attachment.stagedUpload?.path ?? null,
            row_count: loop.attachment.rowCount ?? 0,
          }
        : null,
    };
    const diffSummary = {
      kind: 'pipeline_draft',
      target_datasource: loop.draft.targetDatasource,
      inputs_count: loop.draft.definition.inputs.length,
      steps_count: loop.draft.definition.steps.length,
      expectations_count: loop.draft.definition.expectations.length,
      step_kinds: loop.draft.definition.steps.map((s) => s.kind),
      summary: `Pipeline Draft ${loop.draft.name}@${loop.draft.version} → ${loop.draft.targetDatasource}（${loop.draft.definition.steps.length} 变换步骤，${loop.draft.definition.expectations.length} 质量门禁）`,
    };
    const verificationReceipt = {
      verified: Boolean(loop.verified),
      iterations: loop.iterations,
      max_iterations: loop.maxIterations,
      input_rows: pr?.inputRows ?? 0,
      emitted_rows: pr?.emittedRows ?? 0,
      merged_rows: pr?.mergedRows ?? 0,
      dropped_rows: pr?.droppedRows ?? 0,
      quarantined_rows: pr?.quarantinedRows ?? 0,
      aborted: Boolean(pr?.aborted),
      expectations_passed: expPassed,
      expectations_total: expReport.length,
      expectation_report: expReport,
      trace: loop.trace.map((t) => ({ iteration: t.iteration, status: t.status, message: t.message })),
    };

    loop.proposalSubmitting = true;
    renderBody();
    try {
      const created = await submitDraftProposal({
        mode: 'data_integration',
        title: `Pipeline Draft: ${loop.draft.name} → ${loop.draft.targetDatasource}`,
        goal:
          drawerState.diInstruction.trim() ||
          `基于 ${loop.attachment?.filename ?? '暂存样本'} 经 ${loop.iterations} 轮干跑自修验证生成的 Pipeline Builder 草案（隔离 ${pr?.quarantinedRows ?? 0} 行）。`,
        attachments: loop.attachment ? [loop.attachment] : drawerState.attachments,
        artifact,
        diffSummary,
        verificationReceipt,
        generatedChangesSummary: diffSummary.summary,
      });
      loop.submittedProposalId = created?.id ?? created?.proposal_id ?? null;
    } finally {
      loop.proposalSubmitting = false;
      renderBody();
    }
  };

  // =========================================================================
  // Autonomous Loop #2: Ontology Editing (NL -> Patch -> Isolated Branch create/update/prepare -> Self-Repair <= 3)
  // NEVER touches live `main` (NEVER calls `merge_branch`)!
  // =========================================================================
  const runOntologyBranchAutonomousLoop = async () => {
    if (drawerState.oeLoop.running) return;
    if (!isAuthed()) {
      notice('请先连接账户后再在隔离分支起草本体变更。', true);
      return;
    }
    const instruction = drawerState.oeInstruction.trim();
    if (!instruction) {
      notice('请输入自然语言本体变更需求（例如：为 CustomerDeal 新增 riskScore 字段）。', true);
      return;
    }

    const branchName =
      drawerState.oeBranchName.trim() ||
      `aifde-draft-${new Date().toISOString().slice(11, 19).replace(/:/g, '')}`;

    const loop = {
      running: true,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [],
      branch: null,
      diffSummary: null,
      candidateDoc: null,
      verified: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    };
    drawerState.oeLoop = loop;
    renderBody();

    try {
      // 1. Read authoritative base definition & create an isolated Foundry Branch (NEVER touching main!)
      const baseDoc = await service('raw_definition');
      const createdBranch = await service('create_branch', {
        ontology: state.ontology,
        name: branchName,
        body: baseDoc,
      });
      loop.branch = {
        id: createdBranch.id,
        name: createdBranch.name ?? branchName,
        revision: createdBranch.revision,
        base_release: createdBranch.base_release,
        candidate: createdBranch.candidate ?? null,
        state: createdBranch.state ?? 'draft',
      };

      const ontologySummary = {
        id: baseDoc.id,
        version: baseDoc.version,
        objectTypes: (baseDoc.objectTypes ?? []).map((ot) => ({
          apiName: ot.apiName,
          displayName: ot.displayName,
          primaryKey: ot.primaryKey,
          titleProperty: ot.titleProperty,
          properties: Object.fromEntries(
            Object.entries(ot.properties ?? {}).map(([k, v]) => [k, v?.schema?.type ?? 'string']),
          ),
        })),
        linkTypes: (baseDoc.linkTypes ?? []).map((lt) => ({
          apiName: lt.apiName,
          from: lt.from,
          to: lt.to,
        })),
        actionTypes: (baseDoc.actionTypes ?? []).map((at) => at.apiName),
      };

      let lastValidationError = null;

      for (let iter = 1; iter <= MAX_AUTONOMOUS_LOOP_ITERATIONS; iter++) {
        loop.iterations = iter;
        const traceEntry = {
          iteration: iter,
          status: 'running',
          message:
            iter === 1
              ? `第 1 轮：正在向 AI FDE 起草隔离分支 Schema 补丁（分支 ${String(loop.branch?.id ?? '').slice(0, 8)}）…`
              : `第 ${iter} 轮：正在根据 Foundry 分支校验错误自动修正补丁…`,
          detail: '',
        };
        loop.trace.push(traceEntry);
        renderBody();

        let patchObj = null;
        if (drawerState.status.configured && drawerState.status.healthy) {
          const prompt =
            iter === 1
              ? [
                  '[AI FDE 模式: ontology_editing · 隔离分支起草与校验]',
                  `请基于当前本体定义与用户意图，返回一个合法的本体分支补丁 JSON（仅输出 \`\`\`json ... \`\`\` 代码块）。`,
                  `补丁格式支持：addObjectTypes, updateObjectTypes([{ apiName, addProperties, updateProperties, removeProperties }]), addLinkTypes, addActionTypes。`,
                  `注意：所有 apiName / 属性名必须匹配 /^[A-Za-z][A-Za-z0-9]*$/，对象类型必须声明合法的 primaryKey、titleProperty 与 properties。`,
                  `用户意图：${instruction}`,
                  `当前本体摘要：${JSON.stringify(ontologySummary)}`,
                ].join('\n')
              : [
                  `[第 ${iter - 1} 轮隔离分支校验失败反馈]`,
                  `Foundry 隔离分支（branch=${loop.branch.id}）校验拒绝了上一轮补丁，真实错误信息如下：`,
                  lastValidationError,
                  `请修复上述 Schema / 引用错误，返回完整修复后的本体补丁 JSON（\`\`\`json ... \`\`\` 代码块）。`,
                ].join('\n');

          const turn = await requestAiFdeTurn({
            mode: 'ontology_editing',
            title: `本体隔离分支 · ${state.ontology}`,
            message: prompt,
            context: {
              ontology: state.ontology,
              branchId: loop.branch.id,
              iteration: iter,
            },
            resetSession: iter === 1,
          });

          if (!turn.replyText) {
            traceEntry.status = 'failed';
            traceEntry.message =
              turn.status === 'requires_action' || turn.status === 'blocked'
                ? `第 ${iter} 轮：上游要求人工确认或策略阻塞 (${turn.status})`
                : `第 ${iter} 轮：AI FDE 未返回有效内容`;
            traceEntry.detail = turn.blockerText || '';
            lastValidationError = turn.blockerText || 'AI FDE returned empty response';
            renderBody();
            if (turn.status === 'requires_action' || turn.status === 'blocked' || turn.status === 'cancelled') {
              break;
            }
            continue;
          }
          const extracted = extractStructuredJsonFromReply(turn.replyText);
          if (!extracted.ok) {
            traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
            traceEntry.message = `第 ${iter} 轮：补丁 JSON 解析失败 → 自动反馈 AI FDE 修正`;
            traceEntry.detail = extracted.error;
            lastValidationError = extracted.error;
            renderBody();
            continue;
          }
          patchObj = extracted.value;
        } else {
          throw new Error('本体建模自治起草需要已连接的 MDN-Agents 上游服务。');
        }

        try {
          const candidateDoc = applyOntologyBranchPatch(baseDoc, patchObj);
          // Validate & persist strictly on the isolated Branch (NEVER merge_branch!)
          const updated = await service('update_branch', {
            id: loop.branch.id,
            revision: loop.branch.revision,
            body: candidateDoc,
          });
          loop.branch.revision = updated.revision;
          loop.branch.state = updated.state ?? 'draft';

          const prepared = await service('prepare_branch', {
            id: loop.branch.id,
            revision: loop.branch.revision,
          });
          loop.branch.revision = prepared.revision;
          loop.branch.candidate = prepared.release ?? null;
          loop.branch.state = prepared.state ?? 'submitted';
          loop.candidateDoc = candidateDoc;

          // Authoritative Foundry branch diff
          const diffRes = await service('proposal_diff', { id: loop.branch.id });
          loop.diffSummary = computeOntologyDiffSummary(baseDoc, candidateDoc, diffRes?.changes ?? []);
          loop.verified = true;

          traceEntry.status = 'passed';
          traceEntry.message = `第 ${iter} 轮：隔离分支校验通过 · 候选修订 v${loop.branch.revision}（主干 main 未变更）`;
          traceEntry.detail = loop.diffSummary.summary;
          renderBody();
          break;
        } catch (branchErr) {
          const errMsg = branchErr?.message || String(branchErr);
          traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
          traceEntry.message =
            iter < MAX_AUTONOMOUS_LOOP_ITERATIONS
              ? `第 ${iter} 轮：隔离分支校验失败 → 自动反馈 AI FDE 修正`
              : `第 ${iter} 轮：隔离分支校验失败（已达最大自修轮次）`;
          traceEntry.detail = errMsg;
          lastValidationError = errMsg;
          renderBody();
        }
      }

      if (loop.verified) {
        notice(`隔离分支 ${String(loop.branch?.id ?? '').slice(0, 8)} 校验通过（共 ${loop.iterations} 轮），主干 main 未受影响。`);
      } else {
        notice(`隔离分支自修达到上限，请查看校验错误详情。`, true);
      }
    } catch (error) {
      loop.error = error?.message || String(error);
      notice(`隔离分支起草失败：${loop.error}`, true);
    } finally {
      loop.running = false;
      renderBody();
    }
  };

  const submitOntologyBranchProposal = async () => {
    const loop = drawerState.oeLoop;
    if (!loop.branch || !loop.verified || !loop.diffSummary) {
      notice('请先在隔离分支完成起草并通过校验。', true);
      return;
    }
    if (!drawerState.status.configured || !drawerState.status.healthy) {
      notice('提交四眼 FDE 提案需要已连接的 MDN-Agents 服务。', true);
      return;
    }

    const artifact = {
      kind: 'ontology_branch',
      ontology: state.ontology,
      branch_id: loop.branch.id,
      branch_name: loop.branch.name,
      revision: loop.branch.revision,
      base_release: loop.branch.base_release,
      base_release_digest: loop.branch.base_release,
      candidate_release: loop.branch.candidate,
      candidate_digest: loop.branch.candidate,
      state: loop.branch.state,
    };
    const verificationReceipt = {
      verified: true,
      iterations: loop.iterations,
      max_iterations: loop.maxIterations,
      branch_id: loop.branch.id,
      revision: loop.branch.revision,
      candidate_release: loop.branch.candidate,
      main_untouched: true,
      trace: loop.trace.map((t) => ({ iteration: t.iteration, status: t.status, message: t.message })),
    };

    loop.proposalSubmitting = true;
    renderBody();
    try {
      const created = await submitDraftProposal({
        mode: 'ontology_editing',
        title: `Ontology Branch: ${loop.branch.name} (${loop.diffSummary.total_changes} 项变更)`,
        goal: drawerState.oeInstruction.trim(),
        artifact,
        diffSummary: loop.diffSummary,
        verificationReceipt,
        generatedChangesSummary: loop.diffSummary.summary,
      });
      loop.submittedProposalId = created?.id ?? created?.proposal_id ?? null;
    } finally {
      loop.proposalSubmitting = false;
      renderBody();
    }
  };

  // =========================================================================
  // Autonomous Loop #3: Functions Editing (NL -> Draft Function + Tests -> Sandbox Test -> Self-Repair <= 3)
  // NEVER touches production registry before Four-Eyes approval!
  // =========================================================================
  const buildLocalFallbackFunctionDraft = (instruction, kind) => {
    const firstOt = state.model?.objectTypes?.[0];
    const fnName = kind === 'query_function' ? 'summarizeMetric' : 'normalizeDealRow';
    return {
      name: fnName,
      kind,
      language: 'javascript',
      version: '1.0.0',
      description: instruction.slice(0, 120) || 'AI FDE 本地草案函数',
      targetObjectType: firstOt?.apiName,
      source:
        kind === 'query_function'
          ? `function ${fnName}(input) {\n  const items = Array.isArray(input?.items) ? input.items : [];\n  return { count: items.length };\n}`
          : `function ${fnName}(row) {\n  const amount = Number(row.dealAmount ?? 0);\n  const tier = amount >= 100000 ? 'enterprise' : 'standard';\n  return { ...row, tier };\n}`,
      testCases:
        kind === 'query_function'
          ? [
              { name: '统计两条记录', input: { items: [{ id: '1' }, { id: '2' }] }, expectedOutput: { count: 2 } },
              { name: '空数组归零', input: { items: [] }, expectedOutput: { count: 0 } },
            ]
          : [
              { name: '大额商机标记 enterprise', input: { dealId: 'D1', dealAmount: 150000 }, expectedOutput: { dealId: 'D1', dealAmount: 150000, tier: 'enterprise' } },
              { name: '普通商机标记 standard', input: { dealId: 'D2', dealAmount: 25000 }, expectedOutput: { dealId: 'D2', dealAmount: 25000, tier: 'standard' } },
            ],
    };
  };

  const runFunctionsEditingAutonomousLoop = async () => {
    if (drawerState.fnLoop.running) return;
    if (!isAuthed()) {
      notice('请先连接账户后再起草函数并运行沙箱单测。', true);
      return;
    }
    const instruction = drawerState.fnInstruction.trim();
    if (!instruction) {
      notice('请输入函数业务需求与单测要求（例如：编写行变换函数按 dealAmount 划分客户分级）。', true);
      return;
    }

    const fnKind = drawerState.fnKind === 'query_function' ? 'query_function' : 'row_transform';
    const loop = {
      running: true,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [],
      draft: null,
      sandboxResult: null,
      verified: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    };
    drawerState.fnLoop = loop;
    renderBody();

    const schemaBrief = {
      ontology: state.ontology,
      functionKind: fnKind,
      objectTypes: (state.model?.objectTypes ?? []).map((ot) => ({
        apiName: ot.apiName,
        displayName: ot.displayName,
        primaryKey: ot.primaryKey,
        properties: Object.keys(ot.properties ?? {}),
      })),
    };

    let lastDiagnostic = null;

    try {
      for (let iter = 1; iter <= MAX_AUTONOMOUS_LOOP_ITERATIONS; iter++) {
        loop.iterations = iter;
        const traceEntry = {
          iteration: iter,
          status: 'running',
          message:
            iter === 1
              ? '第 1 轮：正在向 AI FDE 起草函数代码与单元测试…'
              : `第 ${iter} 轮：正在根据沙箱诊断自动修正函数代码…`,
          detail: '',
        };
        loop.trace.push(traceEntry);
        renderBody();

        let rawDraft = null;
        if (drawerState.status.configured && drawerState.status.healthy) {
          const prompt =
            iter === 1
              ? [
                  '[AI FDE 模式: functions_editing · 隔离沙箱编译与单测闭环]',
                  '请根据用户需求起草一个纯函数及单元测试用例，严格输出 ```json ... ``` 代码块，字段为：{ "name": "CamelCase函数名", "kind": "row_transform|query_function", "language": "javascript|typescript", "version": "1.0.0", "description": "...", "targetObjectType": "可选", "source": "纯函数源码（禁止 process/require/fs/fetch/eval/Function）", "testCases": [{ "name": "...", "input": {...}, "expectedOutput": {...} }] }。',
                  `用户需求：${instruction}`,
                  `当前本体摘要：${JSON.stringify(schemaBrief)}`,
                ].join('\n')
              : [
                  `[第 ${iter - 1} 轮沙箱单测自修反馈]`,
                  '上一轮 /workbench/aifde/functions/sandbox-test 校验未通过，具体诊断如下：',
                  lastDiagnostic,
                  '请修复代码或边界逻辑，返回完整修正后的 JSON（```json ... ``` 代码块），确保所有单元测试全部通过且不含危险全局调用。',
                ].join('\n');

          const turn = await requestAiFdeTurn({
            mode: 'functions_editing',
            title: `函数编写自修 · ${state.ontology ?? 'Ontology'}`,
            message: prompt,
            context: {
              ontology: state.ontology,
              functionKind: fnKind,
              iteration: iter,
            },
            resetSession: iter === 1,
          });

          if (!turn.replyText) {
            traceEntry.status =
              turn.status === 'requires_action' || turn.status === 'blocked' || iter >= MAX_AUTONOMOUS_LOOP_ITERATIONS
                ? 'failed'
                : 'repaired';
            traceEntry.message =
              turn.status === 'requires_action' || turn.status === 'blocked'
                ? `第 ${iter} 轮：上游要求人工确认或策略阻塞 (${turn.status})`
                : `第 ${iter} 轮：上游 AI FDE 未返回有效内容`;
            traceEntry.detail = turn.blockerText || '';
            lastDiagnostic = turn.blockerText || 'AI FDE returned empty response';
            renderBody();
            if (turn.status === 'requires_action' || turn.status === 'blocked' || turn.status === 'cancelled') {
              break;
            }
            continue;
          }
          const extracted = extractStructuredJsonFromReply(turn.replyText);
          if (!extracted.ok) {
            traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
            traceEntry.message = `第 ${iter} 轮：JSON 解析失败 → 自动反馈 AI FDE 修正`;
            traceEntry.detail = extracted.error;
            lastDiagnostic = `JSON parse error: ${extracted.error}`;
            renderBody();
            continue;
          }
          rawDraft = extracted.value;
        } else {
          rawDraft = buildLocalFallbackFunctionDraft(instruction, fnKind);
        }

        const rawTestCases = Array.isArray(rawDraft.testCases)
          ? rawDraft.testCases
          : Array.isArray(rawDraft.test_cases)
            ? rawDraft.test_cases
            : [];
        const normalizedTestCases = rawTestCases
          .filter((tc) => tc && typeof tc === 'object')
          .map((tc) => ({
            name: String(tc.name ?? 'case'),
            input: tc.input,
            expectedOutput: tc.expectedOutput !== undefined ? tc.expectedOutput : tc.expected_output,
          }));
        const draft = {
          name: String(rawDraft.name || 'customTransform').trim(),
          kind: rawDraft.kind === 'query_function' || rawDraft.function_kind === 'query_function' ? 'query_function' : fnKind,
          language: rawDraft.language === 'typescript' ? 'typescript' : 'javascript',
          version: typeof rawDraft.version === 'string' && rawDraft.version.trim() ? rawDraft.version.trim() : '1.0.0',
          description: typeof rawDraft.description === 'string' ? rawDraft.description.trim() : String(instruction ?? '').slice(0, 140),
          source: typeof rawDraft.source === 'string' ? rawDraft.source : '',
          testCases: normalizedTestCases,
          ...((typeof rawDraft.targetObjectType === 'string' && rawDraft.targetObjectType.trim()) ||
          (typeof rawDraft.target_object_type === 'string' && rawDraft.target_object_type.trim())
            ? { targetObjectType: String(rawDraft.targetObjectType ?? rawDraft.target_object_type).trim() }
            : {}),
        };
        loop.draft = draft;

        // Strictly isolated sandbox compilation & unit test harness (zero side effects)
        const authKey = getAuthKey();
        const response = await fetch('/workbench/aifde/functions/sandbox-test', {
          method: 'POST',
          credentials: 'same-origin',
          headers: {
            ...getAuthHeaders('POST'),
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            name: draft.name,
            kind: draft.kind,
            language: draft.language,
            source: draft.source,
            testCases: draft.testCases,
          }),
        });
        if (response.status === 401) {
          handleAuthExpired(authKey);
        }
        const sandboxRes = await response.json().catch(() => ({
          ok: false,
          compiled: false,
          passedCount: 0,
          failedCount: draft.testCases.length,
          totalCount: draft.testCases.length,
          diagnostics: [{ stage: 'runtime', error: `沙箱服务返回无效响应（HTTP ${response.status}）` }],
        }));
        loop.sandboxResult = sandboxRes;

        if (response.ok && sandboxRes.ok === true) {
          traceEntry.status = 'passed';
          traceEntry.message = `第 ${iter} 轮：编译与单测全部通过 (${sandboxRes.passedCount}/${sandboxRes.totalCount})`;
          traceEntry.detail = `SHA-256 ${formatShortDigest(sandboxRes.sourceDigest)} · 隔离沙箱零副作用`;
          loop.verified = true;
          renderBody();
          break;
        }

        const diags = Array.isArray(sandboxRes.diagnostics) ? sandboxRes.diagnostics : [];
        const firstDiag = diags[0]?.error || sandboxRes.error || '沙箱校验失败';
        const failCount = Number(sandboxRes.failedCount ?? diags.length ?? 1);
        const totalCount = Number(sandboxRes.totalCount ?? draft.testCases.length ?? 1);
        traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
        traceEntry.message =
          iter < MAX_AUTONOMOUS_LOOP_ITERATIONS
            ? `第 ${iter} 轮：沙箱单测失败 (${failCount}/${totalCount} 未通过) → 自动反馈 AI FDE 修正`
            : `第 ${iter} 轮：沙箱单测失败 (${failCount}/${totalCount} 未通过，已达最大自修轮次)`;
        traceEntry.detail = firstDiag;
        lastDiagnostic = JSON.stringify(
          diags.length ? diags : [{ stage: 'runtime', error: firstDiag }],
          null,
          2,
        );
        renderBody();
      }

      if (loop.verified) {
        notice(
          `AI FDE 函数沙箱校验通过（${loop.draft.name}，共 ${loop.iterations} 轮，单测 ${loop.sandboxResult.passedCount}/${loop.sandboxResult.totalCount} 通过）。`,
        );
      } else {
        notice(`函数沙箱自修达到上限，请查看诊断并调整需求。`, true);
      }
    } catch (error) {
      loop.error = error?.message || String(error);
      notice(`函数编写自修循环失败：${loop.error}`, true);
    } finally {
      loop.running = false;
      renderBody();
    }
  };

  const submitFunctionsEditingProposal = async () => {
    const loop = drawerState.fnLoop;
    if (!loop.draft || !loop.verified || !loop.sandboxResult) {
      notice('请先运行函数起草并通过隔离沙箱全部单元测试。', true);
      return;
    }
    if (!drawerState.status.configured || !drawerState.status.healthy) {
      notice('提交四眼 FDE 提案需要已连接的 MDN-Agents 服务。', true);
      return;
    }

    const sr = loop.sandboxResult;
    const artifact = {
      kind: 'wasm_function',
      ontology: state.ontology ?? undefined,
      ...(state.organization ? { organization: state.organization } : {}),
      ...(state.membership?.release ? { base_release_digest: state.membership.release } : {}),
      name: loop.draft.name,
      function_kind: loop.draft.kind,
      language: loop.draft.language,
      version: loop.draft.version,
      description: loop.draft.description,
      source: loop.draft.source,
      source_digest: sr.sourceDigest,
      test_cases: loop.draft.testCases,
      ...(loop.draft.targetObjectType ? { target_object_type: loop.draft.targetObjectType } : {}),
    };
    const sourceLines = loop.draft.source ? loop.draft.source.split(/\r?\n/).length : 0;
    const diffSummary = {
      kind: 'wasm_function',
      name: loop.draft.name,
      version: loop.draft.version,
      function_kind: loop.draft.kind,
      language: loop.draft.language,
      source_lines: sourceLines,
      source_digest: sr.sourceDigest,
      tests_count: loop.draft.testCases.length,
      summary: `Function ${loop.draft.name}@${loop.draft.version} (${loop.draft.kind}, ${loop.draft.language}, ${sourceLines} 行, ${sr.passedCount}/${sr.totalCount} 单测通过)`,
    };
    const verificationReceipt = {
      verified: true,
      iterations: loop.iterations,
      max_iterations: loop.maxIterations,
      compiled: true,
      passed_count: sr.passedCount,
      failed_count: sr.failedCount,
      total_count: sr.totalCount,
      source_digest: sr.sourceDigest,
      trace: loop.trace.map((t) => ({ iteration: t.iteration, status: t.status, message: t.message })),
    };

    loop.proposalSubmitting = true;
    renderBody();
    try {
      const created = await submitDraftProposal({
        mode: 'functions_editing',
        title: `Function: ${loop.draft.name}@${loop.draft.version} (${loop.draft.kind})`,
        goal: drawerState.fnInstruction.trim() || loop.draft.description,
        artifact,
        diffSummary,
        verificationReceipt,
        generatedChangesSummary: diffSummary.summary,
      });
      loop.submittedProposalId = created?.id ?? created?.proposal_id ?? null;
    } finally {
      loop.proposalSubmitting = false;
      renderBody();
    }
  };

  // =========================================================================
  // Autonomous Loop #4: Workshop App Builder (NL -> SolutionView JSON -> validate-view -> Self-Repair <= 3 -> Live Read-Only Preview)
  // NEVER mutates installed_solution_views until Four-Eyes approved & governed apply!
  // =========================================================================
  const buildLocalFallbackWorkshopViewSpec = (instruction) => {
    const firstOt = state.model?.objectTypes?.[0];
    const otName = firstOt?.apiName ?? 'Object';
    const propNames = Object.keys(firstOt?.properties ?? {});
    const firstAction = (state.model?.actionTypes ?? []).find((a) =>
      Object.values(a.objectParameters ?? {}).includes(otName),
    );
    const slug = `aifde-${otName.toLowerCase()}-hub`;
    return {
      id: slug,
      title: `${firstOt?.displayName || otName} 业务工作台`,
      version: '1.0.0',
      description: instruction.slice(0, 160) || 'AI FDE 生成的 Workshop 视图',
      objectType: otName,
      kpis: [
        { id: 'total-count', title: `${firstOt?.displayName || otName} 总数`, objectType: otName, metric: 'count', where: {} },
      ],
      columns: propNames.slice(0, 5),
      filters: propNames.includes('status') ? [{ property: 'status', label: '状态', op: 'eq' }] : [],
      inspectorFields: propNames.slice(0, 8),
      actions: firstAction ? [firstAction.apiName] : [],
    };
  };

  const runWorkshopBuilderAutonomousLoop = async () => {
    if (drawerState.wsLoop.running) return;
    if (!isAuthed()) {
      notice('请先连接账户后再构建 Workshop 视图。', true);
      return;
    }
    const instruction = drawerState.wsInstruction.trim();
    if (!instruction) {
      notice('请输入 Workshop 业务视图需求（例如：围绕 CustomerDeal 构建含 KPI、状态筛选和详情面板的商机工作台）。', true);
      return;
    }

    const loop = {
      running: true,
      iterations: 0,
      maxIterations: MAX_AUTONOMOUS_LOOP_ITERATIONS,
      trace: [],
      draft: null,
      validationResult: null,
      verified: false,
      previewActive: false,
      error: null,
      proposalSubmitting: false,
      submittedProposalId: null,
    };
    drawerState.wsLoop = loop;
    renderBody();

    const ontologyBrief = {
      ontology: state.ontology,
      objectTypes: (state.model?.objectTypes ?? []).map((ot) => ({
        apiName: ot.apiName,
        displayName: ot.displayName,
        primaryKey: ot.primaryKey,
        titleProperty: ot.titleProperty,
        properties: Object.keys(ot.properties ?? {}),
      })),
      actionTypes: (state.model?.actionTypes ?? []).map((act) => ({
        apiName: act.apiName,
        description: act.description,
        objectParameters: act.objectParameters ?? {},
      })),
    };

    let lastDiagnostic = null;

    try {
      for (let iter = 1; iter <= MAX_AUTONOMOUS_LOOP_ITERATIONS; iter++) {
        loop.iterations = iter;
        const traceEntry = {
          iteration: iter,
          status: 'running',
          message:
            iter === 1
              ? '第 1 轮：正在向 AI FDE 生成 Workshop SolutionView JSON…'
              : `第 ${iter} 轮：正在根据本体 Schema 校验错误自动修正视图…`,
          detail: '',
        };
        loop.trace.push(traceEntry);
        renderBody();

        let rawViewSpec = null;
        if (drawerState.status.configured && drawerState.status.healthy) {
          const prompt =
            iter === 1
              ? [
                  '[AI FDE 模式: workshop_builder · Workshop 视图声明式构建与只读校验]',
                  '请基于真实本体 Schema 生成声明式 Workshop SolutionView JSON（仅输出 ```json ... ``` 代码块），字段包含：{ "id": "slug-id", "title": "中文视图标题", "version": "1.0.0", "description": "...", "objectType": "真实ObjectType", "kpis": [{ "id": "...", "title": "...", "objectType": "...", "metric": "count", "where": {} }], "columns": ["真实字段"], "filters": [{ "property": "真实字段", "label": "...", "op": "eq", "values": [...] }], "inspectorFields": ["真实字段"], "actions": ["真实Action名称"] }。',
                  `用户需求：${instruction}`,
                  `当前本体真实 Schema：${JSON.stringify(ontologyBrief)}`,
                ].join('\n')
              : [
                  `[第 ${iter - 1} 轮 Workshop 视图校验自修反馈]`,
                  '上一轮 /workbench/aifde/workshop/validate-view 校验发现以下 Schema / 绑定错误：',
                  lastDiagnostic,
                  '请严格参照真实本体 objectTypes / properties / actionTypes 修正上述错误，返回完整修复后的 JSON（```json ... ``` 代码块）。',
                ].join('\n');

          const turn = await requestAiFdeTurn({
            mode: 'workshop_builder',
            title: `应用构建自修 · ${state.ontology ?? 'Ontology'}`,
            message: prompt,
            context: {
              ontology: state.ontology,
              iteration: iter,
            },
            resetSession: iter === 1,
          });

          if (!turn.replyText) {
            traceEntry.status =
              turn.status === 'requires_action' || turn.status === 'blocked' || iter >= MAX_AUTONOMOUS_LOOP_ITERATIONS
                ? 'failed'
                : 'repaired';
            traceEntry.message =
              turn.status === 'requires_action' || turn.status === 'blocked'
                ? `第 ${iter} 轮：上游要求人工确认或策略阻塞 (${turn.status})`
                : `第 ${iter} 轮：上游 AI FDE 未返回有效内容`;
            traceEntry.detail = turn.blockerText || '';
            lastDiagnostic = turn.blockerText || 'AI FDE returned empty response';
            renderBody();
            if (turn.status === 'requires_action' || turn.status === 'blocked' || turn.status === 'cancelled') {
              break;
            }
            continue;
          }
          const extracted = extractStructuredJsonFromReply(turn.replyText);
          if (!extracted.ok) {
            traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
            traceEntry.message = `第 ${iter} 轮：JSON 解析失败 → 自动反馈 AI FDE 修正`;
            traceEntry.detail = extracted.error;
            lastDiagnostic = `JSON parse error: ${extracted.error}`;
            renderBody();
            continue;
          }
          rawViewSpec = extracted.value?.viewSpec && typeof extracted.value.viewSpec === 'object'
            ? extracted.value.viewSpec
            : extracted.value;
        } else {
          rawViewSpec = buildLocalFallbackWorkshopViewSpec(instruction);
        }

        loop.draft = rawViewSpec;
        const authKey = getAuthKey();
        const response = await fetch('/workbench/aifde/workshop/validate-view', {
          method: 'POST',
          credentials: 'same-origin',
          headers: {
            ...getAuthHeaders('POST'),
            'Content-Type': 'application/json',
          },
          body: JSON.stringify({
            viewSpec: rawViewSpec,
            ...(state.ontology ? { ontology: state.ontology } : {}),
            ...(state.organization ? { organization: state.organization } : {}),
          }),
        });
        if (response.status === 401) {
          handleAuthExpired(authKey);
        }
        const valRes = await response.json().catch(() => ({
          ok: false,
          errors: [{ path: 'viewSpec', code: 'invalid_response', message: `校验服务返回无效响应（HTTP ${response.status}）` }],
          warnings: [],
          diffSummary: null,
          normalizedViewSpec: null,
        }));
        loop.validationResult = valRes;

        if (response.ok && valRes.ok === true && valRes.normalizedViewSpec) {
          const norm = valRes.normalizedViewSpec;
          traceEntry.status = 'passed';
          traceEntry.message = `第 ${iter} 轮：Schema 与本体绑定校验通过`;
          traceEntry.detail = `${norm.objectType} · ${norm.views.length} 个子视图 · ${norm.columns.length} 列 · ${norm.actions.length} 个绑定操作`;
          loop.verified = true;
          renderBody();
          break;
        }

        const errs = Array.isArray(valRes.errors) ? valRes.errors : [];
        const firstErr = String(errs[0]?.message || valRes.error || '视图 Schema 校验失败');
        traceEntry.status = iter < MAX_AUTONOMOUS_LOOP_ITERATIONS ? 'repaired' : 'failed';
        traceEntry.message =
          iter < MAX_AUTONOMOUS_LOOP_ITERATIONS
            ? `第 ${iter} 轮：字段校验失败 (${firstErr.slice(0, 72)}) → 自动反馈 AI FDE 修正`
            : `第 ${iter} 轮：字段校验失败（已达最大自修轮次）`;
        traceEntry.detail = errs.map((e) => `${e.path}: ${e.message}`).join('；') || firstErr;
        lastDiagnostic = JSON.stringify(errs.length ? errs : [{ path: 'viewSpec', message: firstErr }], null, 2);
        renderBody();
      }

      if (loop.verified) {
        notice(`Workshop 视图校验通过（共 ${loop.iterations} 轮），可点击「一键在工作台即时只读预览」或提交四眼提案。`);
      } else {
        notice('Workshop 视图自修达到上限，请查看校验错误详情。', true);
      }
    } catch (error) {
      loop.error = error?.message || String(error);
      notice(`Workshop 视图构建失败：${loop.error}`, true);
    } finally {
      loop.running = false;
      renderBody();
    }
  };

  const launchWorkshopReadOnlyPreview = async () => {
    const norm = drawerState.wsLoop.validationResult?.normalizedViewSpec;
    if (!norm) {
      notice('请先生成并通过 Workshop 视图校验。', true);
      return;
    }
    if (!openWorkshopReadOnlyPreview) {
      notice('当前工作台未启用 Workshop 只读预览桥接。', true);
      return;
    }
    drawerState.wsLoop.previewActive = true;
    renderBody();
    await openWorkshopReadOnlyPreview(norm);
    notice(`已在左侧工作台打开「${norm.title}」实时只读预览（未安装，零写操作）。`);
  };

  const submitWorkshopBuilderProposal = async () => {
    const loop = drawerState.wsLoop;
    const norm = loop.validationResult?.normalizedViewSpec;
    if (!norm || !loop.verified) {
      notice('请先生成并通过 Workshop 视图校验。', true);
      return;
    }
    if (!drawerState.status.configured || !drawerState.status.healthy) {
      notice('提交四眼 FDE 提案需要已连接的 MDN-Agents 服务。', true);
      return;
    }

    const artifact = {
      kind: 'workshop_view',
      ontology: state.ontology ?? undefined,
      ...(state.organization ? { organization: state.organization } : {}),
      ...(state.membership?.release ? { base_release_digest: state.membership.release } : {}),
      view_spec: norm,
    };
    const diffSummary = loop.validationResult.diffSummary ?? {
      kind: 'workshop_view',
      id: norm.id,
      title: norm.title,
      version: norm.version,
      object_type: norm.objectType,
      views_count: norm.views.length,
      kpi_count: norm.kpis.length,
      actions_count: norm.actions.length,
      summary: `Workshop 视图「${norm.title}」(${norm.id}@${norm.version}) → ${norm.objectType}`,
    };
    const verificationReceipt = {
      verified: true,
      iterations: loop.iterations,
      max_iterations: loop.maxIterations,
      object_type: norm.objectType,
      view_count: norm.views.length,
      kpi_count: norm.views.filter((v) => v.kind === 'metric').length,
      action_count: norm.actions.length,
      zero_installed_mutation: true,
      trace: loop.trace.map((t) => ({ iteration: t.iteration, status: t.status, message: t.message })),
    };

    loop.proposalSubmitting = true;
    renderBody();
    try {
      const created = await submitDraftProposal({
        mode: 'workshop_builder',
        title: `Workshop View: ${norm.title} (${norm.objectType})`,
        goal: drawerState.wsInstruction.trim() || `围绕 ${norm.objectType} 构建并校验 Workshop 业务视图「${norm.title}」。`,
        artifact,
        diffSummary,
        verificationReceipt,
        generatedChangesSummary: diffSummary.summary,
      });
      loop.submittedProposalId = created?.id ?? created?.proposal_id ?? null;
    } finally {
      loop.proposalSubmitting = false;
      renderBody();
    }
  };

  // =========================================================================
  // Local Read-Only Tools (Impact Analysis, Alerts/Quarantine Triage, Machinery SLA, Exploration SQL)
  // =========================================================================
  const runLocalImpactAnalysis = async (targetObjectType) => {
    const live = getLiveContext();
    const typeName = targetObjectType || live.objectType || state.model?.objectTypes?.[0]?.apiName;
    if (!typeName) {
      pushMessage({
        role: 'assistant',
        meta: '本地 Foundry 只读分析',
        text: '当前本体尚未定义对象类型，无法执行变更影响分析。',
      });
      return;
    }
    const ot = state.model?.objectTypes?.find((t) => t.apiName === typeName);
    const props = Object.keys(ot?.properties ?? {}).slice(0, 12);
    const changedProperties = props.map((property) => ({ objectType: typeName, property }));
    const sourceFields = [];
    for (const att of drawerState.attachments) {
      if (att.kind === 'structured') {
        for (const col of att.columns ?? []) {
          const name = typeof col === 'string' ? col : col.name;
          if (name && sourceFields.length < 20) sourceFields.push(name);
        }
      }
    }
    const report = await service('analyze_change_impact', {
      changedProperties,
      sourceFields,
    });
    const impacted = report?.impacted ?? report ?? {};
    const counts = [
      ['对象属性', impacted.properties?.length ?? 0],
      ['接口', impacted.interfaces?.length ?? 0],
      ['函数', impacted.functions?.length ?? 0],
      ['操作', impacted.actions?.length ?? 0],
      ['数据管道', impacted.pipelines?.length ?? 0],
      ['自动化规则', impacted.rules?.length ?? 0],
      ['关联 RID', impacted.rids?.length ?? report?.affectedRids?.length ?? report?.affected_rids?.length ?? 0],
    ];
    pushMessage({
      role: 'assistant',
      meta: `Foundry 变更影响分析 · ${typeName}`,
      text: `已对对象类型「${ot?.displayName ?? typeName}」(${props.length} 个属性${sourceFields.length ? ` + ${sourceFields.length} 个源字段` : ''}) 执行只读影响面扫描：`,
      details: counts.map(([k, v]) => `${k}: ${v}`).join(' · '),
      actions: drawerState.status.configured && drawerState.status.healthy
        ? [
            {
              label: '转为 FDE 只读提案',
              primary: true,
              onClick: async () => {
                setTab('proposals');
                drawerState.showNewProposalForm = true;
                drawerState.draftTitle = `${typeName} 变更影响评估提案`;
                drawerState.draftGoal = `基于 Foundry analyze_change_impact 扫描结果起草 ${typeName} 的治理变更提案。`;
                renderBody();
              },
            },
          ]
        : [],
    });
  };

  const runLocalPipelineMappingAssist = async (specificAttachment = null) => {
    const structured = specificAttachment ?? drawerState.attachments.find((a) => a.kind === 'structured');
    if (!structured) {
      pushMessage({
        role: 'assistant',
        meta: 'D1 管道映射辅助',
        text: '请先将 CSV / TSV / JSON / JSONL 文件拖入抽屉，或点击下方「附加文件」按钮上传待映射样本。',
        actions: [{ label: '选择数据文件', primary: true, onClick: () => fileInput?.click() }],
      });
      return;
    }
    const dataSources = state.model?.dataSources ?? [];
    const objectTypesByName = new Map((state.model?.objectTypes ?? []).map((t) => [t.apiName, t]));
    if (!dataSources.length) {
      pushMessage({
        role: 'assistant',
        meta: `样本探查 · ${structured.filename}`,
        text: `已暂存「${structured.filename}」（${structured.rowCount} 行，列：${(structured.columns ?? []).map((c) => c.name ?? c).join(', ')}）。当前本体尚未注册 DataSource，可先在本体建模中定义数据源后导入。`,
      });
      return;
    }
    let best = null;
    for (const ds of dataSources) {
      const ot = objectTypesByName.get(ds.objectType);
      const mappings = autoMatchColumns(structured.columns ?? [], ds, ot);
      const entries = Object.values(mappings);
      const matchedCount = entries.filter((m) => m.sourceField).length;
      if (!best || matchedCount > best.matchedCount) {
        best = { ds, ot, mappings, matchedCount, total: entries.length };
      }
    }
    const mappingLines = Object.values(best.mappings)
      .slice(0, 8)
      .map((m) => `${m.propName} ← ${m.sourceField || '（待手动映射）'}`)
      .join('；');
    pushMessage({
      role: 'assistant',
      meta: `D1 映射草案 · ${structured.filename}`,
      text: `推荐映射到数据源「${best.ds.apiName}」→ 对象类型「${best.ot?.displayName ?? best.ds.objectType}」（自动匹配 ${best.matchedCount}/${best.total} 个字段）。`,
      details: mappingLines,
      actions: [
        {
          label: 'AI FDE 生成管道并干跑自修',
          primary: true,
          onClick: () => {
            setActiveMode('data_integration');
            runDataIntegrationAutonomousLoop(structured);
          },
        },
        {
          label: '一键带入数据导入向导',
          onClick: async () => {
            if (openImportWizardWithUpload) {
              await openImportWizardWithUpload(structured.stagedUpload);
            }
          },
        },
      ],
    });
  };

  const runLocalAlertsTriage = async () => {
    const safeList = async (name, input = {}) => {
      try {
        const res = await service(name, input);
        return Array.isArray(res?.items) ? res.items : Array.isArray(res) ? res : [];
      } catch {
        return [];
      }
    };
    const [connections, pipelines, builds] = await Promise.all([
      safeList('list_data_connections'),
      safeList('list_pipelines'),
      safeList('list_pipeline_builds', { limit: 20 }),
    ]);
    const failedBuilds = builds.filter(
      (b) =>
        b &&
        (b.status === 'failed' ||
          b.state === 'failed' ||
          (b.quarantinedRows ?? b.quarantined_rows ?? b.quarantinedCount ?? b.quarantined_count ?? 0) > 0),
    );
    let pendingProposalsCount = 0;
    if (drawerState.status.configured && drawerState.status.healthy) {
      try {
        const qs = buildScopedProposalsQuery('awaiting_human_approval');
        const props = await request(`/workbench/aifde/proposals${qs}`);
        pendingProposalsCount = Array.isArray(props)
          ? props.length
          : Array.isArray(props?.items)
            ? props.items.length
            : Array.isArray(props?.proposals)
              ? props.proposals.length
              : 0;
      } catch {
        // ignore best-effort count
      }
    }
    const summaryParts = [
      `数据连接 ${connections.length} 个`,
      `数据管道 ${pipelines.length} 条`,
      `异常/含隔离行构建 ${failedBuilds.length} 次`,
    ];
    if (drawerState.status.configured && drawerState.status.healthy) {
      summaryParts.push(`待人工四眼审批 FDE 提案 ${pendingProposalsCount} 条`);
    }
    const detail = failedBuilds.length
      ? `需关注构建：${failedBuilds
          .slice(0, 3)
          .map(
            (b) =>
              `${b.pipelineName ?? b.pipeline_name ?? b.pipelineId ?? b.pipeline_id ?? 'pipeline'} (${b.state ?? b.status ?? 'unknown'}, 隔离 ${b.quarantinedRows ?? b.quarantined_rows ?? b.quarantinedCount ?? b.quarantined_count ?? 0} 行)`,
          )
          .join('；')}`
      : '当前数据管道构建状态健康，未发现阻塞性告警。';
    pushMessage({
      role: 'assistant',
      meta: `治理排查 · ${state.ontology}`,
      text: `已完成当前本体只读巡检：${summaryParts.join(' · ')}。`,
      details: detail,
      actions: [
        ...(failedBuilds.length ? [{ label: '前往数据管道排查', onClick: () => navigate?.('pipelines') }] : []),
        ...(pendingProposalsCount > 0 ? [{ label: '查看待审批提案', primary: true, onClick: () => setTab('proposals') }] : []),
      ],
    });
  };

  const runMachinerySlaTriage = async () => {
    try {
      const res = await service('machinery_processes', {});
      const processes = Array.isArray(res?.items) ? res.items : Array.isArray(res) ? res : [];
      if (!processes.length) {
        pushMessage({
          role: 'assistant',
          meta: '治理排查 · Machinery SLA',
          text: `当前本体「${state.ontology}」尚未定义 Machinery 流程状态机，暂无 SLA 违规记录。`,
        });
        return;
      }
      const lines = processes.slice(0, 6).map((p) => {
        const name = p?.objectType ?? p?.object_type ?? p?.process ?? p?.apiName ?? p?.api_name ?? 'Process';
        const stateCount = Array.isArray(p?.states) ? p.states.length : p?.stateCount ?? p?.state_count ?? 0;
        return `${name}（${stateCount} 个状态节点）`;
      });
      pushMessage({
        role: 'assistant',
        meta: '治理排查 · Machinery SLA',
        text: `已扫描 ${processes.length} 个受监测 Machinery 流程：`,
        details: lines.join(' · '),
        actions: [{ label: '前往流程运行画布', onClick: () => navigate?.('processes') }],
      });
    } catch (error) {
      pushMessage({
        role: 'assistant',
        meta: '治理排查 · Machinery SLA',
        text: `读取 Machinery 流程信息受限或未启用：${error?.message || '未知错误'}`,
      });
    }
  };

  const runExplorationSqlDraft = async () => {
    const live = getLiveContext();
    const ot =
      state.model?.objectTypes?.find((t) => t.apiName === live.objectType) ??
      state.model?.objectTypes?.[0];
    if (!ot) {
      pushMessage({
        role: 'assistant',
        meta: '只读探索 · SQL 草案',
        text: '当前本体尚未定义对象类型，无法生成 SQL 探索草案。',
      });
      return;
    }
    const cols = Object.keys(ot.properties ?? {}).slice(0, 6);
    const selectList = cols.length ? cols.map((c) => `"${c}"`).join(', ') : '*';
    const sqlText = `SELECT ${selectList}\nFROM "${ot.apiName}"\nLIMIT 50;`;

    if (drawerState.status.configured && drawerState.status.healthy) {
      await sendChatMessage(
        `请针对对象类型「${ot.apiName}」（字段：${cols.join(', ')}）生成一条只读 Ontology SQL 查询（使用 \`\`\`sql 代码块返回），用于快速排查近期记录。`,
      );
      return;
    }

    pushMessage({
      role: 'assistant',
      meta: `只读探索 · SQL 草案 (${ot.apiName})`,
      text: `已为对象类型「${ot.displayName ?? ot.apiName}」生成只读 Ontology SQL 草案：`,
      details: sqlText,
      actions: loadQueryIntoSqlStudio
        ? [
            {
              label: '载入 SQL Studio',
              primary: true,
              testId: 'aifde-load-sql-btn',
              onClick: async () => {
                await loadQueryIntoSqlStudio(sqlText);
                notice('已将 SQL 草案载入 SQL Studio。');
              },
            },
          ]
        : [],
    });
  };

  const draftPlanFromAttachment = async (att) => {
    setTab('chat');
    if (drawerState.status.configured && drawerState.status.healthy) {
      const prompt =
        att.kind === 'structured'
          ? `请分析我刚拖入的数据文件「${att.filename}」（${att.rowCount} 行，列：${(att.columns ?? []).map((c) => c.name ?? c).join(', ')}），结合当前本体 ${state.ontology} 起草 D1 数据管道导入与变更影响方案。`
          : `请阅读我附加的文档「${att.filename}」，结合当前本体 ${state.ontology} 起草只读变更方案并指出需要四眼审批的风险点。`;
      await sendChatMessage(prompt, { attachmentsOverride: [att] });
    } else if (att.kind === 'structured') {
      pushMessage({
        role: 'user',
        text: `分析并起草「${att.filename}」的数据导入与映射方案`,
      });
      await runLocalPipelineMappingAssist(att);
    } else {
      pushMessage({
        role: 'user',
        text: `分析文档「${att.filename}」并检查当前对象变更影响`,
      });
      await runLocalImpactAnalysis();
    }
  };

  const sendChatMessage = async (rawText, { attachmentsOverride } = {}) => {
    const text = String(rawText ?? drawerState.composerText).trim();
    if (!text || drawerState.sending) return;
    if (!isAuthed()) {
      notice('请先连接账户后再与 AI FDE 协作。', true);
      return;
    }
    const sendMode = drawerState.activeMode;
    const sendSlot = getSessionSlot(sendMode);
    const stillSignedIn = () => drawerState.sessionByMode.get(sendMode) === sendSlot;
    const activeAttachments = attachmentsOverride ?? drawerState.attachments;
    const live = getLiveContext();
    const activeModeMeta = getActiveModeMeta();
    const contextPrefix = formatContextPromptPrefix(live, drawerState.dismissedContextIds, activeAttachments, {
      mode: drawerState.activeMode,
    });
    const modeHeader = `[AI FDE 模式: ${activeModeMeta.id} (${activeModeMeta.label} · ${activeModeMeta.scopePill})]`;
    const composedMessage = contextPrefix
      ? `${modeHeader}\n${contextPrefix}\n\n[用户指令]\n${text}`
      : `${modeHeader}\n\n[用户指令]\n${text}`;

    drawerState.composerText = '';
    if (composerEl) composerEl.value = '';
    drawerState.sending = true;
    pushMessage({ role: 'user', text });
    renderComposerState();

    try {
      if (drawerState.status.configured && drawerState.status.healthy) {
        const turn = await requestAiFdeTurn({
          mode: drawerState.activeMode,
          title: `Foundry Workbench · ${live.ontology ?? 'Ontology'} (${activeModeMeta.label})`,
          message: composedMessage,
          context: {
            ontology: live.ontology,
            target_ontology: live.ontology,
            version: live.version,
            organization: live.organization,
            page: live.page,
            objectType: live.objectType,
            selectedObjectRef: live.selectedObjectRef,
            mode: drawerState.activeMode,
            ...(drawerState.activeMode === 'ontology_assistant'
              ? {
                  selectedObject: live.selectedObject,
                  availableActionTypes: live.availableActionTypes,
                }
              : {}),
          },
          attachments: activeAttachments.map((a) => ({
            kind: a.kind,
            filename: a.filename,
            uploadPath: a.stagedUpload?.path,
            rowCount: a.rowCount,
          })),
        });
        if (!stillSignedIn()) return;
        if (turn.status === 'failed' && turn.blockerText === 'session runtime budget exceeded policy default') {
          throw Object.assign(new Error('会话已超过运行时限。'), {
            deniedSession: { mode: activeModeMeta.id, sessionId: turn.sessionId },
          });
        }
        const statusLabelMap = {
          requires_action: '需确认操作',
          blocked: '已阻塞',
          failed: '执行失败',
          cancelled: '已取消',
        };
        const statusTag = turn.status && statusLabelMap[turn.status] ? ` · ${statusLabelMap[turn.status]}` : '';
        const primaryReply =
          turn.replyText ??
          turn.blockerText ??
          (turn.status === 'requires_action'
            ? '上游助手请求人工确认或补充信息，请检查当前上下文或切换到「FDE 提案 & 审批」确认。'
            : turn.status === 'blocked'
              ? '当前操作已被治理策略或模式范围限制阻塞，请确认模式或检查权限。'
              : '已通过 MDN-Agents 受治理会话提交上下文。如需生成可审计的四眼变更方案，可点击下方「生成只读 FDE 提案」。');
        const extraDetails =
          turn.replyText && turn.blockerText && turn.blockerText !== turn.replyText
            ? `${statusLabelMap[turn.status] ?? '状态提示'}：${turn.blockerText}`
            : null;
        const extractedSql = drawerState.activeMode === 'exploration' ? extractSqlBlockFromReply(primaryReply) : null;
        const msgActions = [];
        if (extractedSql && loadQueryIntoSqlStudio) {
          msgActions.push({
            label: '载入 SQL Studio',
            primary: true,
            testId: 'aifde-load-sql-btn',
            onClick: async () => {
              await loadQueryIntoSqlStudio(extractedSql);
              notice('已将 SQL 草案载入 SQL Studio。');
            },
          });
        }
        if (turn.status === 'requires_action') {
          msgActions.push({
            label: '查看待审批提案',
            primary: !extractedSql,
            onClick: () => setTab('proposals'),
          });
        } else if (!turn.replyText && !turn.blockerText) {
          msgActions.push({
            label: '生成只读 FDE 提案',
            primary: !extractedSql,
            onClick: async () => {
              setTab('proposals');
              await submitDraftProposal({ title: text.slice(0, 64), goal: text, attachments: activeAttachments });
            },
          });
        }
        pushMessage({
          role: 'assistant',
          meta: `MDN-Agents · ${activeModeMeta.label}${statusTag} · ${String(turn.sessionId ?? '').slice(0, 8)}`,
          text: primaryReply,
          details: extraDetails,
          actions: msgActions,
        });
      } else {
        const lowered = text.toLowerCase();
        if (drawerState.activeMode === 'ontology_assistant') {
          const sel = live.selectedObject;
          const actionNames = (live.availableActionTypes ?? []).map((a) => a.apiName);
          const selText = sel
            ? `当前已选中对象「${sel.title || sel.ref.id}」(${sel.ref.type}/${sel.ref.id})，属性：${safeJsonPreview(sel.properties, 240, '{}')}`
            : `当前位于「${live.pageLabel}」${live.objectType ? `（对象类型：${live.objectType}）` : ''}，尚未选中具体对象。`;
          const actText = actionNames.length
            ? `针对 ${live.objectType} 可用的受控 ActionTypes（${actionNames.length} 个）：${actionNames.join(', ')}`
            : '当前对象类型暂无匹配的受控 ActionType，可先连接 MDN-Agents 或检查对象权限。';
          pushMessage({
            role: 'assistant',
            meta: `本地 Foundry 辅助 · ${activeModeMeta.label}`,
            text: `当前未连接 MDN-Agents（本地只读模式）。${selText}`,
            details: actText,
            actions: [
              { label: '分析当前类型影响', primary: true, onClick: () => runLocalImpactAnalysis() },
              { label: '生成只读 SQL 草案', onClick: () => runExplorationSqlDraft() },
            ],
          });
        } else if (drawerState.activeMode === 'exploration' && (lowered.includes('sql') || lowered.includes('查询'))) {
          await runExplorationSqlDraft();
        } else if (lowered.includes('影响') || lowered.includes('impact')) {
          await runLocalImpactAnalysis();
        } else if (
          lowered.includes('导入') ||
          lowered.includes('映射') ||
          lowered.includes('管道') ||
          activeAttachments.some((a) => a.kind === 'structured')
        ) {
          await runLocalPipelineMappingAssist();
        } else if (lowered.includes('告警') || lowered.includes('排查') || lowered.includes('错误') || lowered.includes('隔离')) {
          await runLocalAlertsTriage();
        } else {
          const objectTypesCount = state.model?.objectTypes?.length ?? 0;
          const linkTypesCount = state.model?.linkTypes?.length ?? 0;
          const dsCount = state.model?.dataSources?.length ?? 0;
          pushMessage({
            role: 'assistant',
            meta: `本地 Foundry 只读辅助 · ${activeModeMeta.label}`,
            text: `当前处于本地 Foundry 辅助模式（${activeModeMeta.scopePill}）。本体「${live.ontology ?? '未加载'}」包含 ${objectTypesCount} 个对象类型、${linkTypesCount} 个关系类型与 ${dsCount} 个数据源；当前位于「${live.pageLabel}」${live.objectType ? `（类型：${live.objectType}）` : ''}。`,
            details: activeAttachments.length
              ? `已捕获 ${activeAttachments.length} 份附件上下文，可直接执行干跑自修或本地只读分析。`
              : '可点击下方快速动作执行真实只读影响分析、SQL 探索或告警巡检。',
            actions: [
              { label: '分析当前类型影响', primary: true, onClick: () => runLocalImpactAnalysis() },
              { label: '排查待处理告警', onClick: () => runLocalAlertsTriage() },
            ],
          });
        }
      }
    } catch (error) {
      if (!stillSignedIn()) return;
      const denied = error.deniedSession;
      if (denied && drawerState.sessionByMode.get(denied.mode)?.sessionId === denied.sessionId) {
        if (drawerState.activeMode === denied.mode && !drawerState.composerText) {
          drawerState.composerText = text;
          if (composerEl) composerEl.value = text;
        }
        pushMessage({
          role: 'system',
          text: '此会话已超时或当前身份无法继续。可新建会话，确认内容后再发送。旧消息不会转移。',
          actions: [{
            label: '新建会话',
            primary: true,
            onClick: () => {
              if (drawerState.sending || drawerState.sessionByMode.get(denied.mode)?.sessionId !== denied.sessionId) return;
              drawerState.sessionByMode.delete(denied.mode);
              if (drawerState.activeMode === denied.mode) {
                drawerState.sessionId = null;
                drawerState.lastEventSeq = -1;
              }
              notice('下次发送将新建会话。');
            },
          }],
        });
      } else {
        pushMessage({ role: 'system', text: `请求失败：${error.message || '未知错误'}` });
      }
    } finally {
      if (stillSignedIn()) {
        drawerState.sending = false;
        renderComposerState();
      }
    }
  };

  const renderComposerState = () => {
    if (!composerWrapEl) return;
    composerWrapEl.hidden = drawerState.tab !== 'chat';
    const sendBtn = composerWrapEl.querySelector('.aifde-send-btn');
    if (sendBtn) sendBtn.disabled = drawerState.sending;
  };

  // =========================================================================
  // Mode-Specific Autonomous Builder Workspace Cards (rendered in Chat tab)
  // =========================================================================
  const renderTraceList = (trace, testId) => {
    if (!trace.length) return null;
    return element(
      'div',
      { class: 'aifde-loop-trace', 'data-testid': testId },
      ...trace.map((step) =>
        element(
          'div',
          { class: `aifde-loop-step ${step.status}`, 'data-loop-iter': String(step.iteration) },
          element('span', { class: `aifde-loop-dot ${step.status}`, 'aria-hidden': 'true' }),
          element(
            'div',
            { class: 'aifde-loop-step-body' },
            element('div', { class: 'aifde-loop-step-msg' }, step.message),
            step.detail && element('div', { class: 'aifde-loop-step-detail' }, step.detail),
          ),
        ),
      ),
    );
  };

  const renderDataIntegrationWorkspace = () => {
    const structured = drawerState.attachments.filter((a) => a.kind === 'structured');
    const dataSources = state.model?.dataSources ?? [];
    if (structured.length && !structured.some((a) => a.id === drawerState.diSelectedAttachmentId)) {
      drawerState.diSelectedAttachmentId = structured[structured.length - 1].id;
    }
    const activeAtt = structured.find((a) => a.id === drawerState.diSelectedAttachmentId) ?? null;
    if (!drawerState.diTargetDatasource && dataSources.length) {
      drawerState.diTargetDatasource = activeAtt
        ? suggestBestDatasourceForAttachment(activeAtt)
        : dataSources[0].apiName;
    }

    const dsSelect = dataSources.length
      ? select(
          dataSources.map((d) => [d.apiName, `${d.apiName} → ${d.objectType}`]),
          drawerState.diTargetDatasource || dataSources[0].apiName,
          (val) => {
            drawerState.diTargetDatasource = val;
          },
        )
      : null;
    if (dsSelect) dsSelect.setAttribute('aria-label', '目标数据源');

    const instructionInput = element('input', {
      type: 'text',
      class: 'aifde-loop-input',
      'data-testid': 'aifde-di-instruction',
      placeholder: '可选：补充清洗/标准化/门禁要求（例如：标准化 status 并确保 0 隔离行）',
      value: drawerState.diInstruction,
    });
    instructionInput.addEventListener('input', () => {
      drawerState.diInstruction = instructionInput.value;
    });

    const loop = drawerState.diLoop;
    const runBtn = element(
      'button',
      {
        type: 'button',
        class: 'primary aifde-btn-sm',
        'data-testid': 'aifde-di-run-btn',
        disabled: loop.running,
        onclick: () => runDataIntegrationAutonomousLoop(activeAtt),
      },
      loop.running ? `干跑自修中（第 ${loop.iterations}/${loop.maxIterations} 轮）…` : 'AI FDE 生成管道并干跑自修',
    );

    let receiptCard = null;
    if (!loop.running && loop.draft && loop.previewResult) {
      const pr = loop.previewResult;
      const expReport = Array.isArray(pr.expectationReport) ? pr.expectationReport : [];
      const expPassed = expReport.filter((e) => e.passed).length;
      const loadPbBtn = element(
        'button',
        {
          type: 'button',
          class: 'primary aifde-btn-sm',
          'data-testid': 'aifde-load-pb-btn',
          onclick: () => hydrateDraftIntoPipelineBuilder(),
        },
        '一键载入 Pipeline Builder 画布',
      );
      const proposeBtn = element(
        'button',
        {
          type: 'button',
          class: 'aifde-btn-sm',
          'data-testid': 'aifde-di-propose-btn',
          disabled: loop.proposalSubmitting || !drawerState.status.configured || !drawerState.status.healthy,
          onclick: () => submitDataIntegrationProposal(),
        },
        loop.proposalSubmitting
          ? '提交提案中…'
          : loop.submittedProposalId
            ? `已提交提案 (${loop.submittedProposalId})`
            : '提交为结构化 FDE 提案',
      );
      receiptCard = element(
        'div',
        { class: `aifde-receipt-card ${loop.verified ? 'verified' : 'warning'}`, 'data-testid': 'aifde-di-receipt' },
        element(
          'div',
          { class: 'aifde-receipt-head' },
          element('strong', {}, `干跑校验回执 · ${loop.draft.name}`),
          element(
            'span',
            { class: `aifde-badge ${loop.verified ? 'success' : 'warning'}` },
            loop.verified ? '校验通过 · 0 隔离' : '已达自修上限',
          ),
        ),
        element(
          'div',
          { class: 'aifde-receipt-metrics' },
          element('span', { class: 'aifde-metric-pill' }, `迭代 ${loop.iterations}/${loop.maxIterations} 轮`),
          element('span', { class: 'aifde-metric-pill' }, `输入 ${pr.inputRows} → 输出 ${pr.emittedRows}`),
          element('span', { class: `aifde-metric-pill ${pr.quarantinedRows === 0 ? 'ok' : 'warn'}` }, `隔离 ${pr.quarantinedRows} 行`),
          element('span', { class: 'aifde-metric-pill' }, `门禁 ${expPassed}/${expReport.length}`),
        ),
        element('div', { class: 'aifde-receipt-actions' }, loadPbBtn, proposeBtn),
      );
    }

    return element(
      'section',
      { class: 'aifde-loop-card', 'data-testid': 'aifde-di-workspace' },
      element(
        'div',
        { class: 'aifde-loop-card-head' },
        element('strong', {}, '数据集成自治闭环（干跑自修）'),
        element('span', { class: 'aifde-badge info' }, '最多 3 轮'),
      ),
      activeAtt
        ? element(
            'div',
            { class: 'aifde-loop-meta-row' },
            element('span', { class: 'subtle' }, `暂存源：${activeAtt.filename}（${activeAtt.rowCount} 行）`),
            dsSelect,
          )
        : element(
            'div',
            { class: 'aifde-loop-empty' },
            element('span', { class: 'subtle' }, '拖入或选择 CSV/JSON 样本后，可一键生成 Pipeline DAG 并自动干跑自修。'),
            button('选择 CSV/JSON 文件', () => fileInput?.click(), 'aifde-btn-sm'),
          ),
      activeAtt && instructionInput,
      activeAtt && element('div', { class: 'aifde-loop-actions' }, runBtn),
      loop.error && element('div', { class: 'error' }, loop.error),
      renderTraceList(loop.trace, 'aifde-di-trace'),
      receiptCard,
    );
  };

  const renderOntologyEditingWorkspace = () => {
    const loop = drawerState.oeLoop;
    const instructionArea = element('textarea', {
      class: 'aifde-loop-textarea',
      rows: '2',
      'data-testid': 'aifde-oe-instruction',
      placeholder: '例如：为 CustomerDeal 新增 riskScore (number) 字段，并新建 RiskAlert 对象类型与关联关系',
    });
    instructionArea.value = drawerState.oeInstruction;
    instructionArea.addEventListener('input', () => {
      drawerState.oeInstruction = instructionArea.value;
    });

    const runBtn = element(
      'button',
      {
        type: 'button',
        class: 'primary aifde-btn-sm',
        'data-testid': 'aifde-oe-run-btn',
        disabled: loop.running,
        onclick: () => runOntologyBranchAutonomousLoop(),
      },
      loop.running ? `隔离分支校验中（第 ${loop.iterations}/${loop.maxIterations} 轮）…` : '在隔离分支起草并校验',
    );

    let diffCard = null;
    if (!loop.running && loop.branch && loop.verified && loop.diffSummary) {
      const proposeBtn = element(
        'button',
        {
          type: 'button',
          class: 'primary aifde-btn-sm',
          'data-testid': 'aifde-oe-propose-btn',
          disabled: loop.proposalSubmitting || !drawerState.status.configured || !drawerState.status.healthy,
          onclick: () => submitOntologyBranchProposal(),
        },
        loop.proposalSubmitting
          ? '提交提案中…'
          : loop.submittedProposalId
            ? `已提交四眼提案 (${loop.submittedProposalId})`
            : '提交为四眼 FDE 提案',
      );

      diffCard = element(
        'div',
        { class: 'aifde-diff-card', 'data-testid': 'aifde-oe-diff' },
        element(
          'div',
          { class: 'aifde-receipt-head' },
          element('strong', {}, `隔离分支校验通过 · ${loop.branch.name}`),
          element('span', { class: 'aifde-badge success' }, '主干 main 未变更'),
        ),
        element(
          'div',
          { class: 'aifde-receipt-metrics' },
          element('span', { class: 'aifde-metric-pill', title: loop.branch?.id ?? '' }, `Branch ${String(loop.branch?.id ?? '').slice(0, 8)}`),
          element('span', { class: 'aifde-metric-pill' }, `修订 v${loop.branch?.revision ?? 0}`),
          element('span', { class: 'aifde-metric-pill ok' }, `迭代 ${loop.iterations}/${loop.maxIterations} 轮`),
          loop.branch?.candidate &&
            element('span', { class: 'aifde-metric-pill', title: loop.branch.candidate }, `候选 ${String(loop.branch.candidate).slice(0, 8)}`),
        ),
        element(
          'div',
          { class: 'aifde-diff-list' },
          ...(loop.diffSummary.items.length
            ? loop.diffSummary.items.map((item) =>
                element(
                  'div',
                  { class: `aifde-diff-row ${item.op}` },
                  element('span', { class: `aifde-diff-op ${item.op}` }, item.op === 'add' ? '+ 新增' : '~ 修改'),
                  element('strong', { class: 'aifde-diff-name' }, `${item.kind}:${item.name}`),
                  element('span', { class: 'aifde-diff-detail' }, item.detail),
                ),
              )
            : [element('div', { class: 'subtle' }, loop.diffSummary.summary)]),
        ),
        element('div', { class: 'aifde-receipt-actions' }, proposeBtn),
      );
    }

    return element(
      'section',
      { class: 'aifde-loop-card branch', 'data-testid': 'aifde-oe-workspace' },
      element(
        'div',
        { class: 'aifde-loop-card-head' },
        element('strong', {}, '本体建模自治闭环（隔离分支校验）'),
        element('span', { class: 'aifde-badge warning' }, '绝不直写 main'),
      ),
      instructionArea,
      element('div', { class: 'aifde-loop-actions' }, runBtn),
      loop.error && element('div', { class: 'error' }, loop.error),
      renderTraceList(loop.trace, 'aifde-oe-trace'),
      diffCard,
    );
  };

  const renderFunctionsEditingWorkspace = () => {
    const loop = drawerState.fnLoop;
    const kindSelect = select(
      [
        ['row_transform', '行变换函数 (row_transform)'],
        ['query_function', '查询函数 (query_function)'],
      ],
      drawerState.fnKind,
      (val) => {
        drawerState.fnKind = val;
      },
    );
    kindSelect.dataset.testid = 'aifde-fn-kind-select';

    const instructionArea = element('textarea', {
      class: 'aifde-loop-textarea',
      rows: '2',
      'data-testid': 'aifde-fn-instruction',
      placeholder: '例如：编写 classifyDealRisk 行变换函数，按 dealAmount 与 status 计算 riskTier 并附带 2 条边界单测',
    });
    instructionArea.value = drawerState.fnInstruction;
    instructionArea.addEventListener('input', () => {
      drawerState.fnInstruction = instructionArea.value;
    });

    const runBtn = element(
      'button',
      {
        type: 'button',
        class: 'primary aifde-btn-sm',
        'data-testid': 'aifde-fn-run-btn',
        disabled: loop.running,
        onclick: () => runFunctionsEditingAutonomousLoop(),
      },
      loop.running ? `沙箱自测中（第 ${loop.iterations}/${loop.maxIterations} 轮）…` : 'AI FDE 起草函数并沙箱自测',
    );

    let receiptCard = null;
    if (!loop.running && loop.draft && loop.sandboxResult) {
      const sr = loop.sandboxResult;
      const failedNames = new Set((sr.diagnostics ?? []).map((d) => d.testName).filter(Boolean));
      const proposeBtn = element(
        'button',
        {
          type: 'button',
          class: 'primary aifde-btn-sm',
          'data-testid': 'aifde-fn-propose-btn',
          disabled: !loop.verified || loop.proposalSubmitting || !drawerState.status.configured || !drawerState.status.healthy,
          onclick: () => submitFunctionsEditingProposal(),
        },
        loop.proposalSubmitting
          ? '提交提案中…'
          : loop.submittedProposalId
            ? `已提交四眼提案 (${loop.submittedProposalId})`
            : '提交为四眼 FDE 提案',
      );

      const testTable = loop.draft.testCases?.length
        ? element(
            'div',
            { class: 'aifde-fn-tests-wrap', 'data-testid': 'aifde-fn-tests-table' },
            element(
              'table',
              { class: 'aifde-fn-tests-table' },
              element(
                'thead',
                {},
                element(
                  'tr',
                  {},
                  element('th', {}, '测试用例'),
                  element('th', {}, '状态'),
                  element('th', {}, '期望输出'),
                ),
              ),
              element(
                'tbody',
                {},
                ...loop.draft.testCases.map((tc) => {
                  const passed = loop.verified || (!failedNames.has(tc.name) && sr.compiled);
                  return element(
                    'tr',
                    {},
                    element('td', {}, String(tc.name ?? 'case')),
                    element(
                      'td',
                      {},
                      element('span', { class: `aifde-badge ${passed ? 'success' : 'danger'}` }, passed ? '通过' : '失败'),
                    ),
                    element(
                      'td',
                      { class: 'aifde-fn-expected' },
                      safeJsonPreview(tc?.expectedOutput !== undefined ? tc.expectedOutput : tc?.expected_output, 200, '未指定'),
                    ),
                  );
                }),
              ),
            ),
          )
        : null;

      receiptCard = element(
        'div',
        {
          class: `aifde-receipt-card ${loop.verified ? 'verified' : 'warning'}`,
          'data-testid': 'aifde-fn-receipt',
        },
        element(
          'div',
          { class: 'aifde-receipt-head' },
          element('strong', {}, `${loop.draft.name}@${loop.draft.version}`),
          element(
            'span',
            { class: `aifde-badge ${loop.verified ? 'success' : 'warning'}` },
            loop.verified ? `单测全通过 (${sr.passedCount}/${sr.totalCount})` : `未通过 (${sr.passedCount}/${sr.totalCount})`,
          ),
        ),
        element(
          'div',
          { class: 'aifde-receipt-metrics' },
          element('span', { class: 'aifde-metric-pill' }, `迭代 ${loop.iterations}/${loop.maxIterations} 轮`),
          element('span', { class: 'aifde-metric-pill' }, loop.draft.language.toUpperCase()),
          element('span', { class: `aifde-metric-pill ${loop.verified ? 'ok' : 'warn'}` }, `单测 ${sr.passedCount}/${sr.totalCount}`),
          sr.sourceDigest && element('span', { class: 'aifde-metric-pill', title: sr.sourceDigest }, `SHA ${formatShortDigest(sr.sourceDigest)}`),
        ),
        element(
          'pre',
          { class: 'aifde-code-preview', 'data-testid': 'aifde-fn-code-preview' },
          element('code', {}, loop.draft.source || ''),
        ),
        testTable,
        element('div', { class: 'aifde-receipt-actions' }, proposeBtn),
      );
    }

    return element(
      'section',
      { class: 'aifde-loop-card sandbox', 'data-testid': 'aifde-fn-workspace' },
      element(
        'div',
        { class: 'aifde-loop-card-head' },
        element('strong', {}, '函数编写自治闭环（沙箱单测自修）'),
        element('span', { class: 'aifde-badge info' }, '隔离 VM · 250ms'),
      ),
      element('div', { class: 'aifde-loop-meta-row' }, element('span', { class: 'subtle' }, '函数类型'), kindSelect),
      instructionArea,
      element('div', { class: 'aifde-loop-actions' }, runBtn),
      loop.error && element('div', { class: 'error' }, loop.error),
      renderTraceList(loop.trace, 'aifde-fn-trace'),
      receiptCard,
    );
  };

  const renderWorkshopBuilderWorkspace = () => {
    const loop = drawerState.wsLoop;
    const instructionArea = element('textarea', {
      class: 'aifde-loop-textarea',
      rows: '2',
      'data-testid': 'aifde-ws-instruction',
      placeholder: '例如：围绕 CustomerDeal 生成商机指挥台，含 KPI 指标条、状态筛选器、商机列表与审批操作',
    });
    instructionArea.value = drawerState.wsInstruction;
    instructionArea.addEventListener('input', () => {
      drawerState.wsInstruction = instructionArea.value;
    });

    const runBtn = element(
      'button',
      {
        type: 'button',
        class: 'primary aifde-btn-sm',
        'data-testid': 'aifde-ws-run-btn',
        disabled: loop.running,
        onclick: () => runWorkshopBuilderAutonomousLoop(),
      },
      loop.running ? `Schema 校验自修中（第 ${loop.iterations}/${loop.maxIterations} 轮）…` : 'AI FDE 生成视图并校验自修',
    );

    let receiptCard = null;
    const norm = loop.validationResult?.normalizedViewSpec;
    if (!loop.running && loop.verified && norm) {
      const previewBtn = element(
        'button',
        {
          type: 'button',
          class: 'primary aifde-btn-sm',
          'data-testid': 'aifde-ws-preview-btn',
          onclick: () => launchWorkshopReadOnlyPreview(),
        },
        loop.previewActive ? '刷新工作台只读预览' : '一键在工作台即时只读预览',
      );
      const exitPreviewBtn =
        loop.previewActive && exitWorkshopReadOnlyPreview
          ? element(
              'button',
              {
                type: 'button',
                class: 'aifde-btn-sm',
                onclick: async () => {
                  loop.previewActive = false;
                  await exitWorkshopReadOnlyPreview();
                  renderBody();
                },
              },
              '退出预览',
            )
          : null;
      const proposeBtn = element(
        'button',
        {
          type: 'button',
          class: 'aifde-btn-sm',
          'data-testid': 'aifde-ws-propose-btn',
          disabled: loop.proposalSubmitting || !drawerState.status.configured || !drawerState.status.healthy,
          onclick: () => submitWorkshopBuilderProposal(),
        },
        loop.proposalSubmitting
          ? '提交提案中…'
          : loop.submittedProposalId
            ? `已提交四眼提案 (${loop.submittedProposalId})`
            : '提交为四眼 FDE 提案',
      );

      const metricCount = norm.views.filter((v) => v.kind === 'metric').length;
      receiptCard = element(
        'div',
        { class: 'aifde-receipt-card verified', 'data-testid': 'aifde-ws-receipt' },
        element(
          'div',
          { class: 'aifde-receipt-head' },
          element('strong', {}, `${norm.title} (${norm.id})`),
          element('span', { class: 'aifde-badge success' }, '本体绑定校验通过'),
        ),
        element(
          'div',
          { class: 'aifde-receipt-metrics' },
          element('span', { class: 'aifde-metric-pill' }, `对象 ${norm.objectType}`),
          element('span', { class: 'aifde-metric-pill ok' }, `迭代 ${loop.iterations}/${loop.maxIterations} 轮`),
          element('span', { class: 'aifde-metric-pill' }, `${metricCount} 项 KPI`),
          element('span', { class: 'aifde-metric-pill' }, `${norm.views.length} 个视图`),
          element('span', { class: 'aifde-metric-pill' }, `${norm.actions.length} 个操作`),
        ),
        element(
          'div',
          { class: 'aifde-ws-summary-list' },
          element('div', { class: 'aifde-ws-summary-row' }, element('span', { class: 'subtle' }, '表格列：'), element('code', {}, norm.columns.join(', '))),
          norm.filters.length > 0 &&
            element(
              'div',
              { class: 'aifde-ws-summary-row' },
              element('span', { class: 'subtle' }, '筛选器：'),
              element('code', {}, norm.filters.map((f) => `${f.label}(${f.property})`).join(', ')),
            ),
          norm.actions.length > 0 &&
            element(
              'div',
              { class: 'aifde-ws-summary-row' },
              element('span', { class: 'subtle' }, '绑定操作：'),
              element('code', {}, norm.actions.join(', ')),
            ),
        ),
        element('div', { class: 'aifde-receipt-actions' }, previewBtn, exitPreviewBtn, proposeBtn),
      );
    }

    return element(
      'section',
      { class: 'aifde-loop-card preview', 'data-testid': 'aifde-ws-workspace' },
      element(
        'div',
        { class: 'aifde-loop-card-head' },
        element('strong', {}, 'Workshop 应用构建闭环（只读预览）'),
        element('span', { class: 'aifde-badge success' }, '不落库预览'),
      ),
      instructionArea,
      element('div', { class: 'aifde-loop-actions' }, runBtn),
      loop.error && element('div', { class: 'error' }, loop.error),
      renderTraceList(loop.trace, 'aifde-ws-trace'),
      receiptCard,
    );
  };

  const renderGovernanceTriageWorkspace = () =>
    element(
      'section',
      { class: 'aifde-loop-card readonly', 'data-testid': 'aifde-gt-workspace' },
      element(
        'div',
        { class: 'aifde-loop-card-head' },
        element('strong', {}, '治理排查与只读影响分析'),
        element('span', { class: 'aifde-badge neutral' }, '只读'),
      ),
      element(
        'div',
        { class: 'aifde-inline-chips' },
        button('排查隔离行与失败构建', () => runLocalAlertsTriage(), 'primary aifde-btn-sm'),
        button('分析当前类型下游影响', () => runLocalImpactAnalysis(), 'aifde-btn-sm'),
        button('检查 Machinery 流程 SLA', () => runMachinerySlaTriage(), 'aifde-btn-sm'),
      ),
    );

  const renderOntologyAssistantWorkspace = () => {
    const live = getLiveContext();
    const sel = live.selectedObject;
    const actionsList = Array.isArray(live.availableActionTypes) ? live.availableActionTypes : [];
    const selLabel = sel
      ? `${sel.title && sel.title !== sel.ref.id ? `${sel.title} (${sel.ref.type}/${sel.ref.id})` : `${sel.ref.type}/${sel.ref.id}`}`
      : live.objectType
        ? `对象类型：${live.objectType}（点击左侧任意记录可自动带入完整属性）`
        : '在左侧选中业务对象或直接用自然语言提问';

    return element(
      'section',
      { class: 'aifde-loop-card assistant', 'data-testid': 'aifde-oa-workspace' },
      element(
        'div',
        { class: 'aifde-loop-card-head' },
        element('strong', {}, '本体业务助手（日常查改）'),
        element('span', { class: 'aifde-badge info' }, '受控确认'),
      ),
      element('div', { class: 'subtle' }, selLabel),
      actionsList.length > 0 &&
        element(
          'div',
          { class: 'aifde-receipt-metrics' },
          element('span', { class: 'aifde-metric-pill ok' }, `可用操作 ${actionsList.length} 项`),
          ...actionsList.slice(0, 3).map((act) => element('span', { class: 'aifde-metric-pill', title: act.description || act.apiName }, act.apiName)),
        ),
      element(
        'div',
        { class: 'aifde-inline-chips' },
        sel
          ? button(
              `解读「${sel.title || sel.ref.id}」与关联关系`,
              () => sendChatMessage(`请结合当前选中的对象「${sel.title || sel.ref.id}」(${sel.ref.type}/${sel.ref.id}) 完整属性，帮我解读关键信息与关联关系。`),
              'primary aifde-btn-sm',
            )
          : button(
              `查询「${live.objectType ?? live.ontology ?? '当前本体'}」概览`,
              () => sendChatMessage(`请帮我总结当前本体「${live.ontology ?? ''}」中「${live.objectType ?? '核心对象'}」的关键记录与常用业务操作。`),
              'primary aifde-btn-sm',
            ),
        button(
          '列出可用业务操作',
          () =>
            sendChatMessage(
              `请列出当前针对「${live.objectType ?? live.ontology ?? '当前本体'}」可执行的受控 ActionTypes 及所需参数说明。`,
            ),
          'aifde-btn-sm',
        ),
      ),
    );
  };

  const renderExplorationWorkspace = () =>
    element(
      'section',
      { class: 'aifde-loop-card readonly', 'data-testid': 'aifde-ex-workspace' },
      element(
        'div',
        { class: 'aifde-loop-card-head' },
        element('strong', {}, '只读探索 · 问答与 SQL 草案'),
        element('span', { class: 'aifde-badge neutral' }, '只读'),
      ),
      element(
        'div',
        { class: 'aifde-inline-chips' },
        button('生成只读 SQL 并载入 Studio', () => runExplorationSqlDraft(), 'primary aifde-btn-sm'),
        button(
          '解释当前本体 Schema 与关系',
          () => sendChatMessage(`请只读解读当前本体「${state.ontology}」的核心对象类型、关系与数据流向。`),
          'aifde-btn-sm',
        ),
      ),
    );

  const renderChatTab = () => {
    const items = [];
    const suggestedForPage = resolveDefaultModeForPage(state?.page);
    if (
      drawerState.modePinnedInCurrentOpen &&
      suggestedForPage &&
      suggestedForPage !== drawerState.activeMode &&
      MODE_BY_ID.has(suggestedForPage)
    ) {
      const targetModeMeta = MODE_BY_ID.get(suggestedForPage);
      const pageLabel = PAGE_LABELS[state?.page] || state?.page || '当前页面';
      items.push(
        element(
          'div',
          { class: 'aifde-inline-chips', 'data-testid': 'aifde-mode-suggest-bar' },
          button(
            `当前在「${pageLabel}」，切换至推荐模式：${targetModeMeta.label}`,
            () => {
              drawerState.modePinnedInCurrentOpen = false;
              setActiveMode(suggestedForPage, { userPinned: false });
            },
            'aifde-btn-sm',
          ),
        ),
      );
    }
    if (drawerState.activeMode === 'ontology_assistant') {
      items.push(renderOntologyAssistantWorkspace());
    } else if (drawerState.activeMode === 'data_integration') {
      items.push(renderDataIntegrationWorkspace());
    } else if (drawerState.activeMode === 'ontology_editing') {
      items.push(renderOntologyEditingWorkspace());
    } else if (drawerState.activeMode === 'functions_editing') {
      items.push(renderFunctionsEditingWorkspace());
    } else if (drawerState.activeMode === 'workshop_builder') {
      items.push(renderWorkshopBuilderWorkspace());
    } else if (drawerState.activeMode === 'governance_triage') {
      items.push(renderGovernanceTriageWorkspace());
    } else {
      items.push(renderExplorationWorkspace());
    }

    const activeLoopHasTrace =
      (drawerState.activeMode === 'data_integration' && drawerState.diLoop.trace.length > 0) ||
      (drawerState.activeMode === 'ontology_editing' && drawerState.oeLoop.trace.length > 0) ||
      (drawerState.activeMode === 'functions_editing' && drawerState.fnLoop.trace.length > 0) ||
      (drawerState.activeMode === 'workshop_builder' && drawerState.wsLoop.trace.length > 0);

    if (!drawerState.messages.length && !activeLoopHasTrace) {
      items.push(
        element(
          'div',
          { class: 'aifde-welcome-card' },
          element('strong', {}, 'AI FDE 受治理协作工作区'),
          element(
            'p',
            {},
            drawerState.status.configured && drawerState.status.healthy
              ? '已通过同源网关联通 MDN-Agents。上方支持「本体业务助手」日常查改与 6 种专用工程模式，支持隔离干跑自修、分支校验、函数沙箱单测、Workshop 只读预览与四眼受控落地。'
              : '当前运行在本地 Foundry 辅助模式（未配置 FOUNDRY_AIFDE_URL）。支持拖入文件暂存探查、干跑预览、沙箱函数自测、Workshop 只读预览与 SQL 草案。',
          ),
          element(
            'div',
            { class: 'aifde-inline-chips' },
            button('分析当前类型影响', () => runLocalImpactAnalysis(), 'aifde-btn-sm'),
            button('排查待处理告警', () => runLocalAlertsTriage(), 'aifde-btn-sm'),
            button('附加文件', () => fileInput?.click(), 'aifde-btn-sm'),
          ),
        ),
      );
    } else {
      for (const msg of drawerState.messages) {
        items.push(
          element(
            'article',
            { class: `aifde-msg aifde-msg-${msg.role}` },
            (msg.meta || msg.at) &&
              element(
                'div',
                { class: 'aifde-msg-meta' },
                element('span', {}, msg.meta ?? (msg.role === 'user' ? '你' : '系统')),
                element('span', { class: 'subtle' }, msg.at),
              ),
            element('div', { class: 'aifde-msg-text' }, msg.text),
            msg.details && element('div', { class: 'aifde-msg-details' }, msg.details),
            msg.actions?.length > 0 &&
              element(
                'div',
                { class: 'aifde-msg-actions' },
                msg.actions.map((act) => {
                  const btn = button(act.label, () => act.onClick(), act.primary ? 'primary aifde-btn-sm' : 'aifde-btn-sm');
                  if (act.testId) btn.setAttribute('data-testid', act.testId);
                  return btn;
                }),
              ),
          ),
        );
      }
    }
    return element('div', { class: 'aifde-chat-stream' }, ...items);
  };

  const renderProposalsTab = () => {
    if (!drawerState.status.configured) {
      return element(
        'div',
        { class: 'aifde-empty-box' },
        element('strong', {}, 'FDE 持久化提案需要连接 MDN-Agents'),
        element(
          'p',
          { class: 'subtle' },
          '当前网关未配置 FOUNDRY_AIFDE_URL。配置后可在此浏览持久化提案、核验四眼审批门禁并执行独立审阅操作。',
        ),
        element(
          'div',
          { class: 'aifde-empty-actions' },
          button('切换到快速动作', () => setTab('actions'), 'primary aifde-btn-sm'),
        ),
      );
    }

    const filterSelect = select(
      [
        ['', '全部状态'],
        ['awaiting_human_approval', '待人工审批'],
        ['approved', '已批准'],
        ['applied', '已受控落地'],
        ['rejected', '已驳回'],
        ['continued', '已继续执行'],
        ['cancelled', '已取消'],
      ],
      drawerState.proposalFilterStatus,
      (val) => {
        drawerState.proposalFilterStatus = val;
        refreshProposals();
      },
    );

    const toolbar = element(
      'div',
      { class: 'aifde-proposals-toolbar' },
      filterSelect,
      button('刷新', () => refreshProposals(), 'aifde-btn-sm'),
      button(
        drawerState.showNewProposalForm ? '收起表单' : '新建只读提案',
        () => {
          drawerState.showNewProposalForm = !drawerState.showNewProposalForm;
          renderBody();
        },
        'primary aifde-btn-sm',
      ),
    );

    let draftCard = null;
    if (drawerState.showNewProposalForm) {
      const titleInput = element('input', {
        placeholder: '例如：CustomerDeal 新增风险评分字段影响评估',
        value: drawerState.draftTitle,
      });
      titleInput.addEventListener('input', () => {
        drawerState.draftTitle = titleInput.value;
      });
      const goalInput = element('textarea', {
        rows: '3',
        placeholder: '说明变更目标、预期影响范围或拖入数据文件的映射要求…',
      });
      goalInput.value = drawerState.draftGoal;
      goalInput.addEventListener('input', () => {
        drawerState.draftGoal = goalInput.value;
      });
      const mcpInput = element('input', {
        placeholder: '可选（默认使用网关 FOUNDRY_AIFDE_DEFAULT_MCP_SERVER_ID）',
        value: drawerState.draftMcpServerId,
      });
      mcpInput.addEventListener('input', () => {
        drawerState.draftMcpServerId = mcpInput.value;
      });
      const submitDraftBtn = button(
        drawerState.draftSubmitting ? '提交中…' : '生成只读提案',
        () => submitDraftProposal(),
        'primary aifde-btn-sm',
      );
      submitDraftBtn.disabled = drawerState.draftSubmitting;
      draftCard = element(
        'div',
        { class: 'aifde-draft-card' },
        element('div', { class: 'aifde-draft-title' }, '新建只读 FDE 提案'),
        field('提案标题', titleInput),
        field('变更目标', goalInput),
        field('MCP Server ID（可选）', mcpInput),
        element(
          'div',
          { class: 'aifde-draft-actions' },
          submitDraftBtn,
          button(
            '取消',
            () => {
              drawerState.showNewProposalForm = false;
              renderBody();
            },
            'aifde-btn-sm',
          ),
        ),
      );
    }

    const renderDegradedProposalCard = (rawProposal, err) => {
      const safeId =
        rawProposal && typeof rawProposal === 'object'
          ? String(rawProposal.id ?? rawProposal.proposal_id ?? rawProposal.proposalId ?? 'unknown')
          : 'unknown';
      const safeTitle =
        rawProposal && typeof rawProposal === 'object' && typeof rawProposal.title === 'string' && rawProposal.title.trim()
          ? rawProposal.title.trim()
          : safeId;
      const safeStatus = formatProposalStatus(rawProposal?.status);
      return element(
        'article',
        {
          class: 'aifde-proposal-card aifde-proposal-degraded',
          'data-proposal-id': safeId,
          'data-proposal-degraded': 'true',
        },
        element(
          'div',
          { class: 'aifde-proposal-head' },
          element('strong', { class: 'aifde-proposal-title' }, safeTitle),
          element('span', { class: `aifde-badge ${safeStatus.tone}` }, safeStatus.label),
        ),
        element(
          'div',
          { class: 'aifde-proposal-meta subtle' },
          `提案卡片降级渲染（数据字段异常：${String(err?.message ?? err ?? 'unknown error').slice(0, 120)}）`,
        ),
        safeId !== 'unknown' &&
          element(
            'div',
            { class: 'aifde-review-actions' },
            button('查看审计详情', () => inspectProposalDetail(safeId), 'ghost aifde-btn-sm'),
          ),
      );
    };

    const buildSingleProposalCard = (p) => {
      if (!p || typeof p !== 'object') {
        throw new Error('proposal payload is not an object');
      }
      const pid = String(p.id ?? p.proposal_id ?? p.proposalId ?? '');
      const localReceipt = drawerState.appliedReceiptsByProposal.get(pid) ?? null;
      const rawUpstreamReceipt = p.execution_receipt ?? p.apply_receipt ?? p.applyReceipt;
      const upstreamReceipt = rawUpstreamReceipt && typeof rawUpstreamReceipt === 'object' ? rawUpstreamReceipt : null;
      const appliedReceipt =
        upstreamReceipt?.outcome === 'applied'
          ? upstreamReceipt
          : localReceipt?.outcome === 'applied'
            ? localReceipt.receipt ?? localReceipt
            : null;
      const isAlreadyApplied = Boolean(appliedReceipt) || p.status === 'applied' || p.status === 'completed';
      const effectiveStatus = isAlreadyApplied && p.status === 'approved' ? 'applied' : p.status;
      const st = formatProposalStatus(effectiveStatus);
      const targets = extractMatchedTargets(p);
      const blockers = Array.isArray(p.blocking_reasons)
        ? p.blocking_reasons
        : Array.isArray(p.blockingReasons)
          ? p.blockingReasons
          : [];
      const canApprove = (p.viewer_can_approve ?? p.viewerCanApprove) === true;
      const blockReason = p.viewer_approval_block_reason ?? p.viewerApprovalBlockReason;
      const createdBy = p.created_by ?? p.createdBy ?? p.creator_id ?? '—';
      const approvedBy = p.approved_by ?? p.approvedBy ?? p.reviewed_by ?? p.reviewer_id ?? null;
      const viewerSubject = p.viewer_subject_id ?? p.viewerSubjectId ?? null;
      const reviewerVal = drawerState.reviewerTokenByProposal.get(pid) ?? '';
      const commentVal = drawerState.reviewCommentByProposal.get(pid) ?? '';
      const isSelected = drawerState.selectedProposalId === pid;
      const detail = isSelected ? drawerState.selectedProposalDetail : null;
      const modeMeta = p.mode ? MODE_BY_ID.get(p.mode) : null;
      const modeLabel = modeMeta?.label ?? (p.mode || null);
      const artifactKind = p.artifact?.kind ?? null;
      const artifactKindMeta = formatArtifactKind(artifactKind);
      const isApplyable = Boolean(artifactKindMeta?.applyable);
      const rawDigest = p.artifact_digest ?? p.artifactDigest;
      const fullDigest =
        (typeof rawDigest === 'string' && rawDigest.trim()) ||
        drawerState.artifactDigestByProposal.get(pid) ||
        null;
      const baseReleaseDigest =
        p.artifact?.base_release_digest ??
        p.artifact?.baseReleaseDigest ??
        p.artifact?.base_release ??
        p.base_release_digest ??
        p.baseReleaseDigest ??
        p.ontology_release ??
        p.ontologyRelease ??
        null;
      const structuredDiff = buildStructuredProposalDiff(p);
      const receiptSummary = formatVerificationReceiptSummary(p);
      const defaultExpanded = isSelected || p.status === 'approved' || isAlreadyApplied || drawerState.proposals.length <= 2;
      const isDiffCollapsed = drawerState.diffCollapsedByProposal.has(pid)
        ? drawerState.diffCollapsedByProposal.get(pid)
        : !defaultExpanded;
      const applyError = drawerState.applyErrorByProposal.get(pid) ?? null;
      const isConfirmingApply = drawerState.applyConfirmProposalId === pid;
      const isApplyBusy = drawerState.actionBusyId === `${pid}:apply`;

      const copyDigest = async () => {
        if (!fullDigest) return;
        try {
          if (navigator.clipboard?.writeText) {
            await navigator.clipboard.writeText(fullDigest);
          }
          notice(`已复制 SHA-256 摘要：${formatShortDigest(fullDigest)}`);
        } catch {
          notice(`SHA-256 摘要：${fullDigest}`);
        }
      };

      const reviewerInput = element('input', {
        type: 'password',
        class: 'aifde-reviewer-input',
        placeholder: '独立审阅人 Bearer Token（X-Reviewer-Authorization，四眼审批必填）',
        value: reviewerVal,
        autocomplete: 'off',
      });
      reviewerInput.addEventListener('input', () => {
        drawerState.reviewerTokenByProposal.set(pid, reviewerInput.value);
      });

      const commentInput = element('input', {
        type: 'text',
        class: 'aifde-comment-input',
        placeholder: '审批备注 / 驳回原因…',
        value: commentVal,
      });
      commentInput.addEventListener('input', () => {
        drawerState.reviewCommentByProposal.set(pid, commentInput.value);
      });

      const approveBtn = button(
        '批准',
        () => submitProposalAction(pid, 'approve'),
        'primary aifde-btn-sm',
      );
      const syncApproveDisabled = () => {
        const hasExplicitReviewer = Boolean((drawerState.reviewerTokenByProposal.get(pid) ?? '').trim());
        approveBtn.disabled =
          drawerState.actionBusyId !== null ||
          p.status !== 'awaiting_human_approval' ||
          ((p.viewer_can_approve === false || p.viewerCanApprove === false) && !hasExplicitReviewer);
      };
      reviewerInput.addEventListener('input', syncApproveDisabled);
      syncApproveDisabled();

      // Build structured diff collapsible panel using pure DOM nodes only
      let structuredDiffPanel = null;
      if (structuredDiff && (structuredDiff.sections.length > 0 || structuredDiff.summary)) {
        const diffBody = !isDiffCollapsed
          ? element(
              'div',
              { class: 'aifde-p1-diff-body', 'data-testid': `aifde-diff-body-${pid}` },
              ...structuredDiff.sections.map((sec) =>
                element(
                  'div',
                  { class: 'aifde-p1-diff-section' },
                  element('div', { class: 'aifde-p1-diff-sec-title' }, sec.title),
                  ...sec.rows.map((row) => {
                    const opLabel = row.op === 'add' ? '+ 新增' : row.op === 'remove' ? '- 删除' : '~ 修改';
                    return element(
                      'div',
                      { class: `aifde-p1-diff-row ${row.op}` },
                      element('span', { class: `aifde-p1-diff-op ${row.op}` }, opLabel),
                      row.tag && element('span', { class: 'aifde-p1-diff-tag' }, row.tag),
                      element('code', { class: 'aifde-p1-diff-name' }, row.name),
                      row.detail && element('span', { class: 'aifde-p1-diff-detail' }, row.detail),
                    );
                  }),
                ),
              ),
            )
          : null;

        structuredDiffPanel = element(
          'div',
          { class: 'aifde-p1-diff-panel', 'data-testid': `aifde-diff-panel-${pid}` },
          element(
            'button',
            {
              type: 'button',
              class: 'aifde-p1-diff-toggle',
              'aria-expanded': String(!isDiffCollapsed),
              onclick: () => {
                drawerState.diffCollapsedByProposal.set(pid, !isDiffCollapsed);
                renderBody();
              },
            },
            element('span', { class: 'aifde-p1-diff-toggle-title' }, `${isDiffCollapsed ? '▸' : '▾'} 结构化变更 Diff`),
            element(
              'span',
              { class: 'aifde-p1-diff-counts' },
              element('span', { class: 'aifde-p1-count add' }, `+${structuredDiff.counts.add}`),
              element('span', { class: 'aifde-p1-count modify' }, `~${structuredDiff.counts.modify}`),
              element('span', { class: 'aifde-p1-count remove' }, `-${structuredDiff.counts.remove}`),
            ),
          ),
          diffBody,
        );
      }

      // Build Governed Apply confirmation box & immutable receipt box
      let applySection = null;
      if (isAlreadyApplied && appliedReceipt) {
        const resObj = appliedReceipt.result ?? localReceipt?.result ?? {};
        const pipelineId = resObj.pipeline_id ?? resObj.pipelineId;
        const releaseDigest = resObj.release_digest ?? resObj.releaseDigest;
        const installationId = resObj.installation_id ?? resObj.installationId;
        const resultLine =
          artifactKind === 'pipeline_draft' || pipelineId
            ? `已注册管道 ${resObj.name ?? p.artifact?.spec?.name ?? p.artifact?.name ?? ''}@${resObj.version ?? p.artifact?.spec?.version ?? p.artifact?.version ?? ''} · Pipeline ID: ${formatShortDigest(pipelineId)}`
            : artifactKind === 'wasm_function'
              ? `已注册函数组件 ${resObj.name ?? p.artifact?.name ?? ''}@${resObj.version ?? p.artifact?.version ?? '1.0.0'} · 产品 ${resObj.product ?? '—'} · 单测 ${resObj.tests_passed ?? '—'}/${resObj.tests_total ?? '—'}`
              : artifactKind === 'workshop_view' || installationId
                ? `已安装 Workshop 视图「${resObj.title ?? p.artifact?.view_spec?.title ?? resObj.solution_id ?? ''}」· Installation ID: ${formatShortDigest(installationId)}`
                : `已合并本体分支 · 新发布摘要: ${formatShortDigest(releaseDigest)}`;
        applySection = element(
          'div',
          { class: 'aifde-apply-receipt', 'data-testid': `aifde-apply-receipt-${pid}` },
          element(
            'div',
            { class: 'aifde-apply-receipt-head' },
            element('span', { class: 'aifde-badge success' }, '已受控落地'),
            !upstreamReceipt && localReceipt?.receiptRecorded === false &&
              element('span', { class: 'subtle' }, 'Agents 回执待补报'),
            appliedReceipt.applied_at &&
              element('span', { class: 'subtle aifde-apply-ts' }, String(appliedReceipt.applied_at).replace('T', ' ').slice(0, 19)),
          ),
          element('div', { class: 'aifde-apply-receipt-line' }, resultLine),
          element(
            'div',
            { class: 'aifde-apply-receipt-audit subtle' },
            `SHA-256 ${formatShortDigest(appliedReceipt.artifact_digest ?? fullDigest)} · 审阅人: ${appliedReceipt.approved_by ?? approvedBy ?? '—'} · 执行人: ${appliedReceipt.applied_by ?? '—'}`,
          ),
          element(
            'div',
            { class: 'aifde-apply-receipt-actions' },
            artifactKind === 'pipeline_draft' &&
              button('前往数据管道查看', () => navigate('pipelines'), 'aifde-btn-sm'),
            artifactKind === 'ontology_branch' &&
              button('查看最新本体模型', () => navigate('model'), 'aifde-btn-sm'),
            artifactKind === 'wasm_function' &&
              button('前往函数调用查看', () => navigate('functionInvocations'), 'aifde-btn-sm'),
            artifactKind === 'workshop_view' &&
              button(
                '前往业务应用查看',
                async () => {
                  if (state.pendingWorkshopPreview) state.pendingWorkshopPreview = null;
                  await navigate('solutionViews');
                },
                'aifde-btn-sm',
              ),
          ),
        );
      } else if (isApplyable) {
        const targetOpLabel =
          artifactKind === 'pipeline_draft'
            ? `register_pipeline (${p.artifact?.spec?.name ?? p.artifact?.name ?? 'pipeline'}@${p.artifact?.spec?.version ?? p.artifact?.version ?? '1.0.0'} → ${p.artifact?.spec?.targetDatasource ?? p.artifact?.target_datasource ?? '—'})`
            : artifactKind === 'wasm_function'
              ? `register_function_component (${p.artifact?.name ?? p.artifact?.spec?.name ?? 'function'}@${p.artifact?.version ?? '1.0.0'} · 沙箱复检)`
              : artifactKind === 'workshop_view'
                ? `save_workshop_view (${p.artifact?.view_spec?.title ?? p.artifact?.viewSpec?.title ?? 'Workshop 视图'} → ${p.artifact?.view_spec?.objectType ?? p.artifact?.viewSpec?.objectType ?? '—'})`
                : `merge_branch (分支 ${p.artifact?.branch_name ?? p.artifact?.branch_id ?? '—'})`;

        const applyBtn = button(
          isApplyBusy ? '正在校验并受控落地…' : p.status === 'approved' ? '执行受控落地 (防篡改校验)' : '执行受控落地',
          () => {
            drawerState.applyConfirmProposalId = isConfirmingApply ? null : pid;
            drawerState.applyErrorByProposal.delete(pid);
            renderBody();
          },
          p.status === 'approved' ? 'aifde-apply-trigger-btn aifde-btn-sm' : 'aifde-apply-trigger-btn disabled aifde-btn-sm',
        );
        applyBtn.dataset.testid = `aifde-apply-btn-${pid}`;
        applyBtn.disabled = p.status !== 'approved' || drawerState.actionBusyId !== null;

        let confirmPanel = null;
        if (p.status === 'approved' && isConfirmingApply) {
          const noteInput = element('input', {
            type: 'text',
            class: 'aifde-comment-input',
            placeholder: '可选：执行受控落地备注（将写入不可变审计回执）…',
            value: drawerState.applyNoteByProposal.get(pid) ?? '',
          });
          noteInput.addEventListener('input', () => {
            drawerState.applyNoteByProposal.set(pid, noteInput.value);
          });
          const confirmExecBtn = button(
            isApplyBusy ? '执行中…' : '确认执行受控落地',
            () => executeGovernedApply(p),
            'primary aifde-btn-sm',
          );
          confirmExecBtn.dataset.testid = `aifde-apply-confirm-btn-${pid}`;
          confirmExecBtn.disabled = drawerState.actionBusyId !== null;

          confirmPanel = element(
            'div',
            { class: 'aifde-apply-confirm-panel', 'data-testid': `aifde-apply-confirm-${pid}` },
            element('div', { class: 'aifde-apply-confirm-title' }, '防篡改受控落地确认 (Anti-TOCTOU)'),
            element('div', { class: 'aifde-apply-confirm-row' }, element('span', { class: 'subtle' }, '目标操作：'), element('code', {}, targetOpLabel)),
            element('div', { class: 'aifde-apply-confirm-row' }, element('span', { class: 'subtle' }, 'SHA-256：'), element('code', { class: 'aifde-apply-digest-full' }, fullDigest ?? '计算中…')),
            baseReleaseDigest &&
              element('div', { class: 'aifde-apply-confirm-row' }, element('span', { class: 'subtle' }, '基线版本：'), element('code', {}, formatShortDigest(baseReleaseDigest))),
            element(
              'div',
              { class: 'aifde-apply-confirm-row' },
              element('span', { class: 'subtle' }, '四眼校验：'),
              element('span', {}, `发起人 ${createdBy} ≠ 审阅人 ${approvedBy ?? '—'}`),
            ),
            noteInput,
            element(
              'div',
              { class: 'aifde-review-actions' },
              confirmExecBtn,
              button(
                '取消',
                () => {
                  drawerState.applyConfirmProposalId = null;
                  renderBody();
                },
                'aifde-btn-sm',
              ),
            ),
          );
        }

        applySection = element(
          'div',
          { class: 'aifde-apply-box' },
          element(
            'div',
            { class: 'aifde-apply-bar' },
            applyBtn,
            p.status !== 'approved' &&
              element('span', { class: 'aifde-apply-hint subtle' }, '需独立审阅人四眼批准后方可受控落地'),
          ),
          confirmPanel,
          applyError &&
            element(
              'div',
              { class: 'aifde-apply-error', 'data-testid': `aifde-apply-error-${pid}` },
              element('span', { class: 'aifde-badge danger' }, applyError.code || 'apply_blocked'),
              element('span', {}, applyError.error),
            ),
        );
      }

      const auditHistory = Array.isArray(detail?.audit_history)
        ? detail.audit_history
        : Array.isArray(detail?.auditHistory)
          ? detail.auditHistory
          : [];

      return element(
        'article',
        { class: `aifde-proposal-card ${isSelected ? 'selected' : ''} ${isAlreadyApplied ? 'aifde-p1-applied-card' : ''}`, 'data-proposal-id': pid },
        element(
          'div',
          { class: 'aifde-proposal-head' },
          element('strong', { class: 'aifde-proposal-title' }, p.title || pid),
          element('span', { class: `aifde-badge ${st.tone}` }, st.label),
        ),
        (modeLabel || artifactKindMeta || fullDigest) &&
          element(
            'div',
            { class: 'aifde-p1-badges-row' },
            modeLabel && element('span', { class: 'aifde-badge info' }, modeLabel),
            artifactKindMeta && element('span', { class: `aifde-p1-kind-pill ${artifactKindMeta.tone}` }, artifactKindMeta.label),
            fullDigest &&
              element(
                'button',
                {
                  type: 'button',
                  class: 'aifde-p1-digest-pill',
                  title: `点击复制完整 SHA-256 摘要：${fullDigest}`,
                  'data-testid': `aifde-digest-pill-${pid}`,
                  onclick: copyDigest,
                },
                `SHA-256 · ${formatShortDigest(fullDigest)}`,
              ),
          ),
        receiptSummary &&
          element(
            'div',
            { class: `aifde-p1-receipt-strip ${receiptSummary.tone}`, 'data-testid': `aifde-receipt-strip-${pid}` },
            element(
              'div',
              { class: 'aifde-p1-receipt-headline' },
              element('span', { class: `aifde-p1-dot ${receiptSummary.tone}` }),
              element('strong', {}, receiptSummary.headline),
            ),
            receiptSummary.pills.length > 0 &&
              element(
                'div',
                { class: 'aifde-p1-receipt-pills' },
                ...receiptSummary.pills.map((pill) =>
                  element('span', { class: `aifde-metric-pill ${pill.tone}` }, pill.text),
                ),
              ),
          ),
        element(
          'div',
          { class: 'aifde-proposal-meta subtle' },
          `发起人: ${createdBy}`,
          approvedBy ? ` · 审阅人: ${approvedBy}` : '',
          !approvedBy && viewerSubject ? ` · 当前视角: ${viewerSubject}` : '',
          blockers.length ? ` · 阻塞项 ${blockers.length}` : '',
        ),
        approvedBy &&
          element(
            'div',
            { class: 'aifde-p1-four-eyes-verified', 'data-testid': `aifde-four-eyes-badge-${pid}` },
            element('span', { class: 'aifde-badge success' }, '四眼已批'),
            element('span', { class: 'subtle' }, `独立审阅人 ${approvedBy} 已完成批准`),
          ),
        p.goal && element('div', { class: 'aifde-proposal-goal' }, String(p.goal)),
        structuredDiffPanel,
        targets.length > 0 &&
          element(
            'div',
            { class: 'aifde-target-chips' },
            targets
              .filter((t) => t != null)
              .slice(0, 6)
              .map((t) =>
                element(
                  'span',
                  { class: 'aifde-target-chip' },
                  typeof t === 'string'
                    ? t
                    : `${t.target_kind ?? t.kind ?? 'target'}:${t.target_name ?? t.name ?? t.target_id ?? ''}`,
                ),
              ),
          ),
        !structuredDiffPanel &&
          element(
            'div',
            { class: 'aifde-proposal-changes subtle' },
            `变更摘要：${summarizeGeneratedChanges(p.generated_changes ?? p.generatedChanges)}`,
          ),
        p.status === 'awaiting_human_approval' &&
          element(
            'div',
            { class: `aifde-four-eyes ${canApprove ? 'allowed' : 'blocked'}` },
            element('strong', {}, canApprove ? '四眼校验通过：当前身份可审阅' : '四眼审批保护：禁止发起人自审'),
            blockReason && element('span', {}, String(blockReason)),
          ),
        applySection,
        (p.status === 'awaiting_human_approval' || (p.status === 'approved' && !isAlreadyApplied)) &&
          element(
            'div',
            { class: 'aifde-review-controls' },
            p.status === 'awaiting_human_approval' && reviewerInput,
            commentInput,
            element(
              'div',
              { class: 'aifde-review-actions' },
              p.status === 'awaiting_human_approval' && approveBtn,
              p.status === 'awaiting_human_approval' &&
                button('驳回', () => submitProposalAction(pid, 'reject'), 'danger aifde-btn-sm'),
              p.status === 'approved' &&
                !isApplyable &&
                button('继续执行', () => submitProposalAction(pid, 'continue'), 'primary aifde-btn-sm'),
              button('取消提案', () => submitProposalAction(pid, 'cancel'), 'aifde-btn-sm'),
              button('审计详情', () => inspectProposalDetail(pid), 'ghost aifde-btn-sm'),
            ),
          ),
        p.status !== 'awaiting_human_approval' && (p.status !== 'approved' || isAlreadyApplied) &&
          element(
            'div',
            { class: 'aifde-review-actions' },
            button('查看审计详情', () => inspectProposalDetail(pid), 'ghost aifde-btn-sm'),
          ),
        isSelected &&
          element(
            'div',
            { class: 'aifde-proposal-detail' },
            drawerState.detailLoading
              ? element('span', { class: 'subtle' }, '读取审计轨迹中…')
              : auditHistory.length
                ? element(
                    'div',
                    { class: 'aifde-audit-list' },
                    element('div', { class: 'aifde-audit-heading' }, `审计历史 (${auditHistory.length})`),
                    ...auditHistory.slice(-5).map((entry) =>
                      element(
                        'div',
                        { class: 'aifde-audit-row' },
                        element('span', { class: 'code' }, String(entry?.action ?? '')),
                        element('span', { class: 'subtle' }, String(entry?.actor_type ?? entry?.actorType ?? '')),
                      ),
                    ),
                  )
                : element('span', { class: 'subtle' }, '暂无额外审计记录。'),
          ),
      );
    };

    const listNodes = [];
    if (drawerState.proposalsLoading) {
      listNodes.push(element('div', { class: 'subtle aifde-loading' }, '正在加载 FDE 提案列表…'));
    } else if (drawerState.proposalsError) {
      listNodes.push(element('div', { class: 'error' }, drawerState.proposalsError));
    } else if (!drawerState.proposals.length) {
      listNodes.push(empty('当前筛选条件下暂无 FDE 提案，可点击上方「新建只读提案」起草。'));
    } else {
      for (const p of drawerState.proposals) {
        try {
          listNodes.push(buildSingleProposalCard(p));
        } catch (cardErr) {
          listNodes.push(renderDegradedProposalCard(p, cardErr));
        }
      }
    }

    return element('div', { class: 'aifde-proposals-pane' }, toolbar, draftCard, ...listNodes);
  };

  const renderActionsTab = () => {
    const live = getLiveContext();
    const modeSpecific = [];
    if (drawerState.activeMode === 'ontology_assistant') {
      modeSpecific.push({
        title: live.selectedObject
          ? `解读「${live.selectedObject.title || live.selectedObject.ref.id}」并建议受控操作`
          : `查询「${live.objectType ?? live.ontology ?? '当前本体'}」并列出可用操作`,
        desc: '结合当前选中对象的完整属性与匹配 ActionTypes，在确认前辅助查询与整理业务操作。',
        badge: '本体业务助手',
        run: async () => {
          setTab('chat');
          const prompt = live.selectedObject
            ? `请结合当前选中的对象「${live.selectedObject.title || live.selectedObject.ref.id}」(${live.selectedObject.ref.type}/${live.selectedObject.ref.id}) 的完整属性，帮我总结信息并列出可执行的受控操作。`
            : `请帮我查询当前「${live.objectType ?? live.ontology ?? '本体'}」的核心记录并列出可执行业务操作。`;
          await sendChatMessage(prompt);
        },
      });
    } else if (drawerState.activeMode === 'data_integration') {
      modeSpecific.push({
        title: 'AI FDE 生成管道并干跑自修',
        desc: '围绕暂存 CSV/JSON 生成 Pipeline Builder DAG，自动执行 preview_pipeline 自修（最多 3 轮）并可一键载入画布。',
        badge: '数据集成',
        run: async () => {
          setTab('chat');
          await runDataIntegrationAutonomousLoop();
        },
      });
    } else if (drawerState.activeMode === 'ontology_editing') {
      modeSpecific.push({
        title: '在隔离分支起草并校验本体变更',
        desc: '在独立 Foundry Branch 上应用并校验 Schema 补丁，绝不直接变更 main，校验通过后展示 Diff 并提交四眼提案。',
        badge: '本体建模',
        run: async () => {
          setTab('chat');
          if (drawerState.oeInstruction.trim()) {
            await runOntologyBranchAutonomousLoop();
          } else {
            bodyEl?.querySelector('[data-testid="aifde-oe-instruction"]')?.focus();
          }
        },
      });
    } else if (drawerState.activeMode === 'functions_editing') {
      modeSpecific.push({
        title: '在隔离沙箱起草并单测函数',
        desc: '围绕当前本体 Schema 起草行变换或查询函数并在 250ms 零副作用 VM 沙箱自动自测。',
        badge: '函数编写',
        run: async () => {
          setTab('chat');
          if (drawerState.fnInstruction.trim()) {
            await runFunctionsEditingAutonomousLoop();
          } else {
            bodyEl?.querySelector('[data-testid="aifde-fn-instruction"]')?.focus();
          }
        },
      });
    } else if (drawerState.activeMode === 'workshop_builder') {
      modeSpecific.push({
        title: '生成并只读预览 Workshop 业务视图',
        desc: '声明式生成 KPI、列表、筛选器与绑定操作，通过本体 Schema 校验后一键只读预览。',
        badge: '应用构建',
        run: async () => {
          setTab('chat');
          if (drawerState.wsInstruction.trim()) {
            await runWorkshopBuilderAutonomousLoop();
          } else {
            bodyEl?.querySelector('[data-testid="aifde-ws-instruction"]')?.focus();
          }
        },
      });
    } else if (drawerState.activeMode === 'governance_triage') {
      modeSpecific.push({
        title: '检查 Machinery 流程 SLA 与瓶颈',
        desc: '只读扫描当前本体已注册 Machinery 流程与状态节点，协助排查 SLA 违规。',
        badge: '治理排查',
        run: async () => {
          setTab('chat');
          await runMachinerySlaTriage();
        },
      });
    } else if (drawerState.activeMode === 'exploration') {
      modeSpecific.push({
        title: '生成只读 Ontology SQL 并载入 SQL Studio',
        desc: '基于当前对象类型生成只读 SQL 查询草案，支持一键载入 SQL Studio 编辑器。',
        badge: '只读探索',
        run: async () => {
          setTab('chat');
          await runExplorationSqlDraft();
        },
      });
    }

    const coreCards = [
      {
        title: '检查当前对象变更影响',
        desc: `调用 Foundry 只读 analyze_change_impact，分析「${live.objectType ?? state.model?.objectTypes?.[0]?.apiName ?? '当前对象类型'}」的下游接口、函数、管道与 RID 影响面。`,
        badge: 'Foundry 只读',
        run: async () => {
          setTab('chat');
          pushMessage({ role: 'user', text: `检查当前对象类型「${live.objectType ?? '默认'}」的变更影响面` });
          await runLocalImpactAnalysis();
        },
      },
      {
        title: '把拖入文件映射为 D1 管道',
        desc: drawerState.attachments.some((a) => a.kind === 'structured')
          ? '基于已暂存数据文件的列结构，自动匹配目标数据源字段并生成导入草案。'
          : '拖入或选择 CSV/TSV/JSON/JSONL 文件，自动暂存探查列结构并推荐 D1 管道映射。',
        badge: 'D1 管道',
        run: async () => {
          setTab('chat');
          if (!drawerState.attachments.some((a) => a.kind === 'structured')) {
            fileInput?.click();
            return;
          }
          pushMessage({ role: 'user', text: '把拖入文件映射为 D1 数据管道' });
          await runLocalPipelineMappingAssist();
        },
      },
      {
        title: '排查当前本体待处理告警',
        desc: `巡检本体「${live.ontology ?? '当前本体'}」的管道失败构建、隔离行数量以及待人工四眼审批的 FDE 提案。`,
        badge: '健康巡检',
        run: async () => {
          setTab('chat');
          pushMessage({ role: 'user', text: '排查当前本体待处理告警与隔离行' });
          await runLocalAlertsTriage();
        },
      },
      {
        title: '向 AI FDE 解释当前画布状态',
        desc: `将实时上下文（${live.pageLabel}${live.objectType ? ` · ${live.objectType}` : ''}）与附加文件打包发送至协作流。`,
        badge: drawerState.status.configured && drawerState.status.healthy ? 'MDN-Agents' : '上下文摘要',
        run: async () => {
          setTab('chat');
          await sendChatMessage(`请结合当前「${live.pageLabel}」视图与上下文，总结当前状态并建议下一步操作。`);
        },
      },
    ];

    const cards = [...modeSpecific, ...coreCards];

    return element(
      'div',
      { class: 'aifde-actions-pane' },
      ...cards.map((card) =>
        element(
          'button',
          {
            type: 'button',
            class: 'aifde-action-card',
            onclick: () => Promise.resolve(card.run()).catch((err) => notice(err?.message || String(err || '执行快速动作失败'), true)),
          },
          element(
            'div',
            { class: 'aifde-action-card-head' },
            element('strong', {}, card.title),
            element('span', { class: 'aifde-badge neutral' }, card.badge),
          ),
          element('p', {}, card.desc),
        ),
      ),
    );
  };

  const renderBody = () => {
    if (!bodyEl) return;
    for (const [key, btn] of Object.entries(tabButtons)) {
      const active = drawerState.tab === key;
      btn.classList.toggle('active', active);
      btn.setAttribute('aria-selected', String(active));
    }
    try {
      if (drawerState.tab === 'chat') {
        bodyEl.replaceChildren(renderChatTab());
      } else if (drawerState.tab === 'proposals') {
        bodyEl.replaceChildren(renderProposalsTab());
      } else {
        bodyEl.replaceChildren(renderActionsTab());
      }
    } catch (renderErr) {
      bodyEl.replaceChildren(
        element(
          'div',
          { class: 'aifde-empty-box' },
          element('strong', {}, '面板渲染遇到异常，已自动隔离'),
          element('p', { class: 'subtle' }, String(renderErr?.message ?? renderErr ?? '未知渲染错误')),
        ),
      );
    }
    renderComposerState();
  };

  const setTab = (tab) => {
    drawerState.tab = tab;
    renderBody();
    if (tab === 'proposals' && drawerState.status.configured && !drawerState.proposalsLoading) {
      refreshProposals();
    }
  };

  const applySmartDefaultMode = (page) => {
    const suggested = resolveDefaultModeForPage(page);
    if (!MODE_BY_ID.has(suggested)) return;
    drawerState.activeMode = suggested;
    const slot = getSessionSlot(suggested);
    drawerState.sessionId = slot.sessionId;
    drawerState.lastEventSeq = slot.lastEventSeq;
  };

  const setOpen = (nextOpen) => {
    if (!isAuthed() && nextOpen) return;
    const wasOpen = drawerState.open;
    drawerState.open = Boolean(nextOpen);
    if (drawerState.open && !wasOpen) {
      drawerState.modePinnedInCurrentOpen = false;
      drawerState.lastObservedPage = state?.page ?? 'objects';
      applySmartDefaultMode(state?.page);
    } else if (!drawerState.open) {
      drawerState.modePinnedInCurrentOpen = false;
    }
    syncOpenClass();
    if (drawerState.open) {
      renderModeBar();
      renderContextBar();
      renderAttachments();
      renderBody();
      refreshStatus();
      refreshModes();
      if (drawerState.tab === 'proposals') {
        refreshProposals();
      }
      requestAnimationFrame(() => {
        if (drawerState.tab === 'chat') composerEl?.focus();
      });
    }
  };

  const toggle = () => setOpen(!drawerState.open);

  const mount = () => {
    if (mounted) return;
    mounted = true;
    applyWidth(drawerState.width);

    // 1. Mount topbar toggle button cleanly in .topbar-controls
    const controls = document.querySelector('.topbar-controls');
    toggleDot = element('span', { class: 'aifde-dot local', 'aria-hidden': 'true' });
    toggleBtn = element(
      'button',
      {
        id: 'ai-fde-toggle',
        type: 'button',
        class: 'aifde-toggle-btn',
        hidden: !isAuthed(),
        'aria-expanded': 'false',
        'aria-controls': 'ai-fde-drawer',
        onclick: toggle,
      },
      toggleDot,
      element('span', {}, 'AI FDE'),
      element('kbd', { class: 'aifde-kbd' }, isMac ? '⌘K' : 'Ctrl+K'),
    );
    if (controls) {
      const connectionPill = controls.querySelector('#connection');
      if (connectionPill) {
        controls.insertBefore(toggleBtn, connectionPill);
      } else {
        controls.prepend(toggleBtn);
      }
    }

    // 2. Hidden file input
    fileInput = element('input', {
      type: 'file',
      class: 'aifde-file-input',
      multiple: true,
      accept: '.csv,.tsv,.json,.jsonl,.ndjson,.md,.markdown,.txt,.yaml,.yml,.sql',
      hidden: true,
    });
    fileInput.addEventListener('change', () => {
      if (fileInput.files?.length) {
        handleIncomingFiles(fileInput.files);
        fileInput.value = '';
      }
    });

    // 3. Resizer handle
    const resizer = element('div', {
      class: 'aifde-resizer',
      role: 'separator',
      'aria-orientation': 'vertical',
      'aria-label': '调整 AI FDE 抽屉宽度',
    });
    resizer.addEventListener('pointerdown', (downEvent) => {
      downEvent.preventDefault();
      resizer.classList.add('dragging');
      const startX = downEvent.clientX;
      const startWidth = drawerState.width;
      const onMove = (moveEvent) => {
        const delta = startX - moveEvent.clientX;
        applyWidth(startWidth + delta);
      };
      const onUp = () => {
        resizer.classList.remove('dragging');
        window.removeEventListener('pointermove', onMove);
        window.removeEventListener('pointerup', onUp);
      };
      window.addEventListener('pointermove', onMove);
      window.addEventListener('pointerup', onUp);
    });

    // 4. Header
    headerStatusEl = element('div', { class: 'aifde-header-status' });
    const header = element(
      'header',
      { class: 'aifde-header' },
      element(
        'div',
        { class: 'aifde-header-title-wrap' },
        element('h2', { class: 'aifde-title' }, 'AI FDE'),
        headerStatusEl,
      ),
      element(
        'div',
        { class: 'aifde-header-actions' },
        element(
          'button',
          {
            type: 'button',
            class: 'aifde-icon-btn',
            title: '刷新连接状态',
            'aria-label': '刷新连接状态',
            onclick: () => {
              refreshStatus();
              refreshModes();
            },
          },
          '↻',
        ),
        element(
          'button',
          {
            type: 'button',
            class: 'aifde-icon-btn',
            title: '收起抽屉 (Esc)',
            'aria-label': '收起 AI FDE 抽屉',
            onclick: () => setOpen(false),
          },
          '×',
        ),
      ),
    );

    // 4.5 Palantir-style 4-Mode Switcher Bar directly under header
    modeScopeEl = element('div', { class: 'aifde-mode-scope' });
    const modeTabsRow = element(
      'div',
      { class: 'aifde-mode-tabs', role: 'tablist', 'aria-label': 'AI FDE 工作模式切换' },
      ...DEFAULT_AIFDE_MODES.map((m) => {
        const btn = element(
          'button',
          {
            type: 'button',
            role: 'tab',
            class: `aifde-mode-tab${drawerState.activeMode === m.id ? ' active' : ''}`,
            'data-aifde-mode': m.id,
            'aria-selected': String(drawerState.activeMode === m.id),
            onclick: () => setActiveMode(m.id, { userPinned: true }),
          },
          m.label,
        );
        modeButtons[m.id] = btn;
        return btn;
      }),
    );
    const modeBar = element('div', { class: 'aifde-mode-bar', 'data-testid': 'aifde-mode-bar' }, modeTabsRow, modeScopeEl);

    // 5. Context bar
    contextChipsEl = element('div', { class: 'aifde-context-chips' });
    const contextBar = element(
      'div',
      { class: 'aifde-context-bar' },
      element(
        'div',
        { class: 'aifde-context-bar-head' },
        element('span', { class: 'aifde-section-label' }, '实时上下文'),
        element(
          'button',
          {
            type: 'button',
            class: 'aifde-link-btn',
            onclick: () => {
              drawerState.dismissedContextIds.clear();
              renderContextBar();
            },
          },
          '刷新上下文',
        ),
      ),
      contextChipsEl,
    );

    // 6. Tabs
    const makeTab = (key, label) => {
      const btn = element(
        'button',
        {
          type: 'button',
          role: 'tab',
          class: 'aifde-tab-btn',
          'data-aifde-tab': key,
          'aria-selected': String(drawerState.tab === key),
          onclick: () => setTab(key),
        },
        label,
      );
      tabButtons[key] = btn;
      return btn;
    };
    const tabsBar = element(
      'div',
      { class: 'aifde-tabs', role: 'tablist', 'aria-label': 'AI FDE 功能切换' },
      makeTab('chat', '对话协作'),
      makeTab('proposals', 'FDE 提案 & 审批'),
      makeTab('actions', '快速动作'),
    );

    // 7. Attachments + Scrollable Body
    attachmentsEl = element('div', { class: 'aifde-attachments', hidden: true });
    bodyEl = element('div', { class: 'aifde-body' });

    // 8. Sticky Composer + Inline Dropzone Hint
    composerEl = element('textarea', {
      class: 'aifde-composer-input',
      rows: '2',
      placeholder: getActiveModeMeta().placeholder,
      'aria-label': 'AI FDE 对话输入',
    });
    composerEl.addEventListener('input', () => {
      drawerState.composerText = composerEl.value;
    });
    composerEl.addEventListener('keydown', (e) => {
      if (e.key === 'Enter' && !e.shiftKey && !e.isComposing) {
        e.preventDefault();
        sendChatMessage();
      }
    });
    composerEl.addEventListener('paste', (e) => {
      const pastedFiles = e.clipboardData?.files;
      if (pastedFiles && pastedFiles.length > 0) {
        e.preventDefault();
        handleIncomingFiles(pastedFiles);
      }
    });

    const dropHint = element(
      'div',
      {
        class: 'aifde-drop-strip',
        role: 'button',
        tabindex: '0',
        onclick: () => fileInput.click(),
        onkeydown: (e) => {
          if (e.key === 'Enter' || e.key === ' ') {
            e.preventDefault();
            fileInput.click();
          }
        },
      },
      element('span', {}, '拖拽或点击附加数据/文档（CSV · TSV · JSON · JSONL · MD · SQL · YAML）'),
    );

    const composerActions = element(
      'div',
      { class: 'aifde-composer-actions' },
      element(
        'button',
        {
          type: 'button',
          class: 'aifde-btn-sm',
          onclick: () => fileInput.click(),
        },
        '附加文件',
      ),
      element(
        'button',
        {
          type: 'button',
          class: 'aifde-btn-sm',
          onclick: () => {
            setTab('proposals');
            drawerState.showNewProposalForm = true;
            if (drawerState.composerText.trim()) {
              drawerState.draftGoal = drawerState.composerText.trim();
            }
            renderBody();
          },
        },
        '起草只读提案',
      ),
      element('span', { class: 'spacer' }),
      element(
        'button',
        {
          type: 'button',
          class: 'primary aifde-btn-sm aifde-send-btn',
          onclick: () => sendChatMessage(),
        },
        '发送',
      ),
    );

    composerWrapEl = element('div', { class: 'aifde-composer' }, dropHint, composerEl, composerActions);

    // 9. Full-drawer Drag-and-Drop Overlay
    dropOverlay = element(
      'div',
      { class: 'aifde-drop-overlay', hidden: true },
      element(
        'div',
        { class: 'aifde-drop-overlay-inner' },
        element('strong', {}, '松开以附加到 AI FDE'),
        element('span', {}, 'CSV / TSV / JSONL 自动暂存探查 · MD / SQL / YAML 附加为上下文'),
      ),
    );

    drawerEl = element(
      'aside',
      {
        id: 'ai-fde-drawer',
        class: 'ai-fde-drawer',
        'aria-label': 'AI FDE 协作抽屉',
        hidden: true,
      },
      resizer,
      header,
      modeBar,
      contextBar,
      tabsBar,
      attachmentsEl,
      bodyEl,
      composerWrapEl,
      dropOverlay,
      fileInput,
    );

    // Drag-and-drop listeners over entire drawer
    const hasFiles = (e) => Array.from(e.dataTransfer?.types ?? []).includes('Files');
    drawerEl.addEventListener('dragenter', (e) => {
      if (!hasFiles(e)) return;
      e.preventDefault();
      drawerState.dragDepth++;
      drawerEl.classList.add('drag-over');
      dropOverlay.hidden = false;
    });
    drawerEl.addEventListener('dragover', (e) => {
      if (!hasFiles(e)) return;
      e.preventDefault();
      if (e.dataTransfer) e.dataTransfer.dropEffect = 'copy';
      drawerEl.classList.add('drag-over');
      dropOverlay.hidden = false;
    });
    drawerEl.addEventListener('dragleave', (e) => {
      if (!hasFiles(e)) return;
      e.preventDefault();
      drawerState.dragDepth = Math.max(0, drawerState.dragDepth - 1);
      if (drawerState.dragDepth === 0) {
        drawerEl.classList.remove('drag-over');
        dropOverlay.hidden = true;
      }
    });
    drawerEl.addEventListener('drop', (e) => {
      e.preventDefault();
      drawerState.dragDepth = 0;
      drawerEl.classList.remove('drag-over');
      dropOverlay.hidden = true;
      if (e.dataTransfer?.files?.length) {
        handleIncomingFiles(e.dataTransfer.files);
      }
    });

    const workspace = document.querySelector('.workspace');
    if (workspace) {
      workspace.append(drawerEl);
    }

    // Global keyboard shortcuts
    window.addEventListener('keydown', (e) => {
      if (!isAuthed()) return;
      if ((e.metaKey || e.ctrlKey) && !e.altKey && e.key.toLowerCase() === 'k') {
        e.preventDefault();
        toggle();
        return;
      }
      if (e.key === 'Escape' && drawerState.open && !document.querySelector('dialog[open]')) {
        e.preventDefault();
        setOpen(false);
      }
    });

    renderHeaderStatus();
    renderModeBar();
    renderContextBar();
    renderBody();
    syncOpenClass();
  };

  mount();

  return {
    open: () => setOpen(true),
    close: () => setOpen(false),
    toggle,
    isOpen: () => drawerState.open,
    setMode: setActiveMode,
    getMode: () => drawerState.activeMode,
    refreshStatus,
    refreshModes,
    notifyContextChange: () => {
      syncOpenClass();
      if (drawerState.open) {
        const currentPage = state?.page ?? 'objects';
        const anyLoopRunning =
          drawerState.diLoop.running ||
          drawerState.oeLoop.running ||
          drawerState.fnLoop.running ||
          drawerState.wsLoop.running;
        const pageChanged = currentPage !== drawerState.lastObservedPage;
        if (
          pageChanged &&
          !drawerState.modePinnedInCurrentOpen &&
          !drawerState.sending &&
          !anyLoopRunning
        ) {
          drawerState.lastObservedPage = currentPage;
          applySmartDefaultMode(currentPage);
          renderModeBar();
          renderBody();
        } else {
          drawerState.lastObservedPage = currentPage;
          if (
            drawerState.tab === 'actions' ||
            (drawerState.tab === 'chat' && (pageChanged || drawerState.activeMode === 'ontology_assistant'))
          ) {
            renderBody();
          }
        }
        renderContextBar();
      }
    },
    onConnected: () => {
      syncToggleVisual();
      refreshStatus();
      refreshModes();
      renderContextBar();
    },
    onDisconnected: () => {
      drawerState.open = false;
      drawerState.sessionId = null;
      drawerState.lastEventSeq = -1;
      drawerState.sessionByMode.clear();
      drawerState.sending = false;
      drawerState.messages = [];
      drawerState.composerText = '';
      if (composerEl) composerEl.value = '';
      bodyEl?.replaceChildren();
      drawerState.attachments = [];
      drawerState.proposals = [];
      drawerState.selectedProposalId = null;
      drawerState.selectedProposalDetail = null;
      drawerState.diffCollapsedByProposal.clear();
      drawerState.applyConfirmProposalId = null;
      drawerState.applyNoteByProposal.clear();
      drawerState.applyErrorByProposal.clear();
      drawerState.appliedReceiptsByProposal.clear();
      drawerState.artifactDigestByProposal.clear();
      syncOpenClass();
    },
  };
}
