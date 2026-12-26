import { canonicalizeArtifactJson, computeArtifactDigestHex } from './ai-fde-drawer.js';

export const EVOLVE_GOAL_KINDS = [
  {
    id: 'migrate_model',
    label: '模型迁移',
    enLabel: 'Migrate Model',
    objective: 'target_model_keep_quality',
    description: '将认知步骤迁移到目标已核准模型，同时保持校验与评估质量不低于基线。',
  },
  {
    id: 'reduce_cost',
    label: '降低成本',
    enLabel: 'Reduce Cost',
    objective: 'minimize_cost',
    description: '在满足质量与安全约束的前提下，优先降低单次调用成本与 Token 消耗。',
  },
  {
    id: 'reduce_latency',
    label: '降低延迟',
    enLabel: 'Reduce Latency',
    objective: 'minimize_latency',
    description: '在满足校验通过率的前提下，缩短端到端认知步骤执行延迟。',
  },
  {
    id: 'improve_eval_score',
    label: '提升评估分',
    enLabel: 'Improve Eval Score',
    objective: 'maximize_quality',
    description: '重点优化提示词与模型选择，提高校验通过率与自定义 Ontology Edits 评估得分。',
  },
  {
    id: 'custom',
    label: '自定义目标',
    enLabel: 'Custom Goal',
    objective: 'balanced',
    description: '在质量、成本与延迟之间综合权衡，并遵循自定义的演进指令。',
  },
];

export const EVOLVE_SPECIALIST_ROLES = [
  { id: 'orchestrator', label: '编排器', enLabel: 'Orchestrator', isRoot: true },
  { id: 'analysis', label: '分析专家', enLabel: 'Analysis', isRoot: false },
  { id: 'test_creation', label: '用例构建专家', enLabel: 'Test Creation', isRoot: false },
  { id: 'model_swapping', label: '模型切换专家', enLabel: 'Model Swapping', isRoot: false },
  { id: 'prompt_engineering', label: '提示词工程专家', enLabel: 'Prompt Engineering', isRoot: false },
  { id: 'evaluation', label: '评估专家', enLabel: 'Evaluation', isRoot: false },
  { id: 'proposal_writing', label: '提案撰写专家', enLabel: 'Proposal Writing', isRoot: false },
];

export const EVOLVE_RUN_STATUS_META = {
  unconfirmed: { label: '执行状态待确认', enLabel: 'Unconfirmed', tone: 'warning' },
  created: { label: '已创建', enLabel: 'Created', tone: 'neutral' },
  running: { label: '运行中', enLabel: 'Running', tone: 'info' },
  proposal_ready: { label: '提案就绪', enLabel: 'Proposal Ready', tone: 'warning' },
  completed_no_improvement: { label: '无更优候选', enLabel: 'No Improvement', tone: 'neutral' },
  budget_exhausted: { label: '预算已用尽', enLabel: 'Budget Exhausted', tone: 'warning' },
  stale_base: { label: '基线已过期', enLabel: 'Stale Base', tone: 'danger' },
  applied: { label: '已发布', enLabel: 'Applied', tone: 'success' },
  failed: { label: '运行失败', enLabel: 'Failed', tone: 'danger' },
  cancelled: { label: '已取消', enLabel: 'Cancelled', tone: 'neutral' },
};

const GOAL_BY_ID = new Map(EVOLVE_GOAL_KINDS.map((g) => [g.id, g]));

export function formatEvolveStatus(status) {
  const key = String(status ?? '').trim().toLowerCase();
  return EVOLVE_RUN_STATUS_META[key] ?? { label: key || '未知', enLabel: key || 'Unknown', tone: 'neutral' };
}

export function formatDeltaMetric(baseline, candidate, options = {}) {
  const { unit = '', lowerIsBetter = false, precision = 1 } = options;
  if (typeof baseline !== 'number' || !Number.isFinite(baseline) || typeof candidate !== 'number' || !Number.isFinite(candidate)) {
    return { text: '—', tone: 'neutral', pct: null };
  }
  const diff = candidate - baseline;
  const pct = baseline !== 0 ? (diff / Math.abs(baseline)) * 100 : null;
  const sign = diff > 0 ? '+' : '';
  const pctStr = pct !== null && Number.isFinite(pct) ? ` (${pct > 0 ? '+' : ''}${pct.toFixed(1)}%)` : '';
  const text = `${sign}${diff.toFixed(precision)}${unit}${pctStr}`;
  if (Math.abs(diff) < 1e-9) return { text: '0', tone: 'neutral', pct: 0 };
  const improved = lowerIsBetter ? diff < 0 : diff > 0;
  return { text, tone: improved ? 'success' : 'danger', pct };
}

export function computeLineDiff(beforeText, afterText) {
  const left = String(beforeText ?? '').split('\n');
  const right = String(afterText ?? '').split('\n');
  const rows = [];
  let i = 0;
  let j = 0;
  while (i < left.length || j < right.length) {
    if (i < left.length && j < right.length && left[i] === right[j]) {
      rows.push({ kind: 'context', text: left[i] });
      i += 1;
      j += 1;
    } else if (j < right.length && (i >= left.length || left[i] !== right[j])) {
      // Look ahead one line to minimize noise.
      if (i < left.length && j + 1 < right.length && left[i] === right[j + 1]) {
        rows.push({ kind: 'added', text: right[j] });
        j += 1;
      } else if (j < right.length && i + 1 < left.length && left[i + 1] === right[j]) {
        rows.push({ kind: 'removed', text: left[i] });
        i += 1;
      } else {
        if (i < left.length) {
          rows.push({ kind: 'removed', text: left[i] });
          i += 1;
        }
        if (j < right.length) {
          rows.push({ kind: 'added', text: right[j] });
          j += 1;
        }
      }
    } else if (i < left.length) {
      rows.push({ kind: 'removed', text: left[i] });
      i += 1;
    }
  }
  return rows;
}

export function computeEvolveBriefPreview(draft) {
  const goalMeta = GOAL_BY_ID.get(draft.goalKind) ?? EVOLVE_GOAL_KINDS[0];
  const wfLabel = draft.workflowName || draft.workflowId || '目标工作流';
  const baseRev = draft.baseRevision != null ? `rev ${draft.baseRevision}` : 'published revision';
  const valDesc =
    draft.validationKind === 'suite'
      ? `Evaluation dataset (${draft.datasetId || 'selected dataset'})`
      : `${draft.representativeCount || 10} representative fixture cases${draft.objectSetId ? ` from set ${draft.objectSetId}` : ''}`;
  const modelList =
    Array.isArray(draft.allowedModels) && draft.allowedModels.length > 0
      ? draft.allowedModels.map((m) => `${m.provider}/${m.model ?? m.name}`).join(', ')
      : '(no cleared driver-supported models selected)';
  const promptFields =
    Array.isArray(draft.allowedPromptFields) && draft.allowedPromptFields.length > 0
      ? draft.allowedPromptFields.join(', ')
      : 'systemPrompt, goal';
  return [
    `Evolve Foundry workflow "${wfLabel}" (${baseRev}) with goal: ${goalMeta.enLabel} (${goalMeta.objective}).`,
    draft.goalText ? `Instructions: ${draft.goalText}` : null,
    draft.goalKind === 'migrate_model' && draft.targetModel
      ? `Target model: ${draft.targetModel.provider}/${draft.targetModel.name}.`
      : null,
    `Validation strategy: ${valDesc}. Always compare side by side against baseline (${baseRev}) via ontology_trial_workflow_step in isolated trial Scenarios.`,
    `Allowed cleared models: ${modelList}.`,
    `Editable prompt fields: ${promptFields}. Keep all actions, functions, validation, reviewers, and mergeAction structurally immutable.`,
    `Limits: max ${draft.maxIterations || 5} iterations, max ${draft.maxCases || 10} cases, max spend $${Number(draft.maxSpendUsd || 5).toFixed(2)}.`,
    `End with a four-eyes workflow_revision proposal carrying baseline vs candidate evidence, confidence assessment, and limitations.`,
  ]
    .filter(Boolean)
    .join('\n');
}

export const EVOLVE_ALLOWED_PROMPT_FIELDS = Object.freeze(['systemPrompt', 'goal']);

export function buildEvolveRunPayload(draft, defaults = {}) {
  const { evolveMcpServerId = defaults.mcpServerId } = defaults;
  if (defaults.evolveAccess === 'forbidden') throw new Error('当前客户端未获授权使用演进。');
  if (defaults.evolveAccess === 'invalid') throw new Error('演进专用配置无效。');
  if (defaults.evolveMcpServerId === null) {
    throw new Error('请修正 FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID。');
  }
  const allowedModels = (Array.isArray(draft.allowedModels) ? draft.allowedModels : []).map((m) => ({
    provider: m.provider,
    name: m.name ?? m.model,
  }));
  const specialist = draft.specialistModel;
  const selected = specialist && allowedModels.find((m) =>
    m.provider === specialist.provider && m.name === specialist.name);
  if (specialist && !selected) throw new Error('六专家模型必须在本次允许使用的模型中。');
  const filteredPromptFields = (Array.isArray(draft.allowedPromptFields) ? draft.allowedPromptFields : []).filter((f) =>
    EVOLVE_ALLOWED_PROMPT_FIELDS.includes(f),
  );
  const goal = {
    kind: draft.goalKind || 'improve_eval_score',
    text: String(draft.goalText || '').trim() || (GOAL_BY_ID.get(draft.goalKind)?.description ?? ''),
    ...(draft.goalKind === 'migrate_model' && draft.targetModel
      ? { target_model: { provider: draft.targetModel.provider, name: draft.targetModel.name ?? draft.targetModel.model } }
      : {}),
  };
  const validation =
    draft.validationKind === 'suite'
      ? { kind: 'suite', dataset_id: draft.datasetId }
      : {
          kind: 'representative_cases',
          ...(draft.objectSetId ? { object_set: draft.objectSetId } : {}),
          count: Math.max(1, Math.min(50, Number(draft.representativeCount) || 10)),
        };
  return {
    title: String(draft.title || '').trim() || `${draft.workflowName || 'Workflow'} · ${GOAL_BY_ID.get(draft.goalKind)?.label ?? '演进'}`,
    target: {
      ...(evolveMcpServerId ? { mcp_server_id: evolveMcpServerId } : {}),
      workflow_id: draft.workflowId,
      base_revision: String(draft.baseRevision),
      ...(draft.stepId ? { step_id: draft.stepId } : {}),
      ...(draft.ontology || defaults.ontology ? { target_ontology: draft.ontology || defaults.ontology } : {}),
    },
    goal,
    validation,
    limits: {
      allowed_models: allowedModels,
      ...(selected ? { specialist_model: selected } : {}),
      allowed_prompt_fields:
        filteredPromptFields.length > 0 ? filteredPromptFields : [...EVOLVE_ALLOWED_PROMPT_FIELDS],
      max_iterations: Math.max(1, Math.min(20, Number(draft.maxIterations) || 5)),
      max_cases: Math.max(1, Math.min(50, Number(draft.maxCases) || 10)),
      max_spend_usd: Math.max(0.1, Math.min(100, Number(draft.maxSpendUsd) || 5)),
    },
    brief: String(draft.brief || '').trim() || computeEvolveBriefPreview(draft),
  };
}

/**
 * Strict UI role gating for AIP Evolve proposals (server-side still enforces fail-closed):
 * - Approve / Reject: ONLY for an independent Approver distinct from requester (`created_by`).
 * - Apply (publish): ONLY after `approved` AND caller holds `manage_definition` (`canPublishWorkflows`).
 * - Resume: available for non-applied / non-cancelled proposals or stale_base runs.
 */
export function computeProposalPermissions({
  proposal,
  run,
  currentOwner,
  membership,
  reviewerTokenProvided = false,
  reviewerTokenConfigured = false,
}) {
  const status = String(proposal?.status ?? '').trim().toLowerCase();
  const createdBy = String(proposal?.created_by ?? proposal?.createdBy ?? proposal?.creator_id ?? '').trim();
  const viewer = String(currentOwner ?? '').trim();
  const serverCanApprove = proposal?.viewer_can_approve ?? proposal?.viewerCanApprove;
  const isSelf = Boolean(createdBy && viewer && createdBy.toLowerCase() === viewer.toLowerCase());
  const hasDistinctReviewerCredential = Boolean(reviewerTokenProvided || reviewerTokenConfigured);
  const canActAsIndependentReviewer =
    hasDistinctReviewerCredential ||
    serverCanApprove === true ||
    (serverCanApprove !== false && !isSelf);

  const pendingReview = status === 'awaiting_human_approval' || status === 'requires_action' || status === 'draft';
  const canApprove = Boolean(proposal && pendingReview && canActAsIndependentReviewer);
  const canReject = Boolean(proposal && pendingReview && canActAsIndependentReviewer);
  const canPublish = Boolean(membership?.canPublishWorkflows === true);
  const canApply = Boolean(proposal && status === 'approved' && canPublish);
  const runStatus = String(run?.status ?? '').trim().toLowerCase();
  const canResume = Boolean(
    run &&
      runStatus !== 'applied' &&
      runStatus !== 'cancelled' &&
      status !== 'applied',
  );

  let approveDisabledReason = null;
  if (!proposal) approveDisabledReason = '尚未生成提案';
  else if (!pendingReview) approveDisabledReason = `当前提案状态为 ${status}`;
  else if (!hasDistinctReviewerCredential && isSelf) {
    approveDisabledReason = '四眼原则：发起人不可自行批准，请切换独立审阅人身份或提供审阅人令牌';
  } else if (!hasDistinctReviewerCredential && serverCanApprove === false) {
    approveDisabledReason = proposal?.viewer_approval_block_reason ?? '当前身份无审阅批准权限，请提供独立审阅人令牌';
  }

  let applyDisabledReason = null;
  if (!proposal) applyDisabledReason = '尚未生成提案';
  else if (status !== 'approved') applyDisabledReason = '必须先由独立审阅人批准（Approved）后才能发布';
  else if (!canPublish) applyDisabledReason = '需要 manage_definition 与 ontology:write 权限才能发布工作流候选版本';

  return {
    canApprove,
    canReject,
    canApply,
    canResume,
    isSelf,
    approveDisabledReason,
    applyDisabledReason,
  };
}

function normalizeArrayResponse(data, keys = ['items', 'runs', 'datasets', 'packs']) {
  const rows = Array.isArray(data) ? data : keys.map((key) => data?.[key]).find(Array.isArray);
  return rows?.every((row) => row && typeof row === 'object' && !Array.isArray(row)) ? rows : null;
}

function extractModelLabel(llmOrModel) {
  if (!llmOrModel || typeof llmOrModel !== 'object') return '默认模型（未配置）';
  const m = llmOrModel.model && typeof llmOrModel.model === 'object' ? llmOrModel.model : llmOrModel;
  if (m.provider && (m.name || m.model)) return `${m.provider}/${m.name ?? m.model}`;
  return '默认模型';
}

// workflows returns the mutable draft. Only the exact published snapshot can attest the baseline.
function inspectBaseline(wf, ontology, history) {
  const revision = wf.publication?.revision;
  const snapshot = history?.snapshot;
  const proposal = snapshot?.body?.proposal;
  const digest = (value) => typeof value === 'string' && digestPattern.test(value);
  const generation = wf.publicationGeneration;
  const revisions = history?.revisions;
  if (!Number.isSafeInteger(revision) || revision < 1 || !uuidPattern.test(wf.id) || history?.workflowId !== wf.id ||
      !ontology || history.ontology !== ontology || !wf.publication.targetType ||
      history.publishedTarget !== wf.publication.targetType || history.publishedRevision !== revision ||
      typeof generation !== 'string' || !/^[1-9][0-9]{0,18}$/.test(generation) || BigInt(generation) > 9223372036854775807n ||
      history.publicationGeneration !== generation ||
      snapshot?.revision !== revision || !digest(snapshot.bodyDigest) || !digest(snapshot.configDigest) ||
      snapshot.configDigest !== history.publishedConfigDigest || !digest(history.release) ||
      !digest(history.publishedRelease) || !Array.isArray(revisions) ||
      revisions.some((r) => !Number.isSafeInteger(r?.revision) || r.revision < 1 ||
        (r.revision === revision && (r.bodyDigest !== snapshot.bodyDigest || r.configDigest !== snapshot.configDigest))) ||
      new Set(revisions.map((r) => r.revision)).size !== revisions.length ||
      typeof proposal?.name !== 'string' || !proposal.name.trim() || proposal.name !== wf.proposal?.name) {
    return { message: '无法核对已发布版本、认知步骤或发布记录。请返回列表刷新后重试。' };
  }
  const model = proposal.llm?.model;
  // Foundry workflowModelRefSchema, bounded by the Fleet's identifier length.
  const identifier = (part) => typeof part === 'string' && /^[A-Za-z0-9_.:/-]{1,128}$/.test(part);
  if (!identifier(model?.provider) || !identifier(model?.name)) {
    const candidates = revisions
      .filter((r) => r.source === 'evolve_candidate' && r.baseRevision === revision && r.revision > revision)
      .map((r) => 'rev ' + r.revision);
    return { message: '已发布步骤缺少有效的 llm.model。请由工作流负责人配置模型，经独立审核发布后刷新。' +
      (candidates.length ? ' 可供核对的未发布候选版本：' + candidates.join('、') + '。' : '') };
  }
  return {
    message: '已发布模型：' + model.provider + '/' + model.name,
    key: JSON.stringify([wf.id, revision, generation, proposal.name, model.provider, model.name,
      snapshot.bodyDigest, snapshot.configDigest, history.release, history.publishedRelease]),
  };
}

function statusPill(element, text, tone = 'neutral') {
  return element('span', { class: `evolve-pill evolve-pill-${tone}` }, text);
}

// A lost execute response may conceal an accepted run. Only read back the same ID.
export async function executeEvolveOnce(request, runId) {
  const path = '/evolve/runs/' + encodeURIComponent(runId);
  try {
    await request(path + '/execute', { method: 'POST', body: {} });
    return { confirmed: true };
  } catch (error) {
    if (error.status && error.status < 500 && error.status !== 408) throw error;
  }
  for (const delay of [0, 500, 1500]) {
    if (delay) await new Promise((resolve) => setTimeout(resolve, delay));
    const detail = await request(path, { signal: AbortSignal.timeout(4000) }).catch(() => null);
    const run = detail?.run ?? detail;
    if (run?.id === runId && run.status && run.status !== 'created') {
      return { confirmed: false, detail };
    }
  }
  return { confirmed: false, detail: { run: { id: runId, status: 'unconfirmed' } } };
}

const uuidPattern = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const digestPattern = /^[0-9a-f]{64}$/;

// Agents verifies the publication against the applied proposal. Only a readback of
// both adjacent publications can identify the exact comparison to monitor.
function monitorTarget(report) {
  const { workflowId, baseRevision, candidateRevision, publicationGeneration, baseline, candidate } = report;
  if (!['published', 'consumed', 'regression', 'insufficient_evidence'].includes(report.status)
      || !Number.isSafeInteger(candidateRevision) || candidateRevision <= 0 || candidateRevision === baseRevision
      || candidateRevision !== report.publishedRevision || candidate?.revision !== candidateRevision
      || baseline?.revision !== baseRevision || typeof publicationGeneration !== 'string'
      || !/^[1-9][0-9]{0,18}$/.test(publicationGeneration) || BigInt(publicationGeneration) > 9223372036854775807n
      || candidate.generation !== publicationGeneration || baseline.generation !== String(BigInt(publicationGeneration) - 1n)) {
    return null;
  }
  return { workflowId, baseRevision, candidateRevision, expectedGeneration: publicationGeneration };
}

function renderMonitor(ctx, target, assertCurrent) {
  const { element, field, button, modal, service } = ctx;
  const { workflowId, baseRevision, candidateRevision, expectedGeneration } = target;
  const scope = `工作流 ${workflowId} · rev ${baseRevision} → ${candidateRevision} · 发布代次 ${expectedGeneration}`;
  const receipt = element('div', { 'aria-live': 'polite' });
  const send = async (operation, input, label) => {
    assertCurrent();
    if (!receipt.isConnected) throw new Error('当前发布记录已变更，请重新核对。');
    receipt.replaceChildren();
    const result = await service(operation, input, { bypassCache: true });
    if (!result || Object.entries(input).some(([key, value]) => result[key] !== value)
        || (operation === 'adjudicate_workflow_outcome' ? !result.reviewer : typeof result.enabled !== 'boolean')) {
      throw new Error('操作回执不一致，请核对工作流、发布代次或执行记录。');
    }
    receipt.replaceChildren(element('strong', {}, label), element('pre', {}, JSON.stringify(result, null, 2)));
  };
  const confirm = (title, message, submit) => modal(title, element('div', {},
    element('p', {}, scope), element('p', {}, message),
    button('确认' + title, async event => {
      const dialog = event.currentTarget.closest('dialog');
      await submit();
      dialog?.close();
    }, 'primary'),
  ));
  const configure = enabled => confirm(enabled ? '启用监控' : '停用监控',
    enabled ? '后台将定期检查此代次的指标，记录内部告警，不会自动回滚。' : '停止此代次的后台检查，保留历史告警。',
    () => send('configure_workflow_monitor', { ...target, enabled }, enabled ? '监控已启用' : '监控已停用'));
  const input = element('input', { placeholder: '已完成的工作流执行 UUID' });
  const judge = accepted => {
    const runId = input.value.trim().toLowerCase();
    if (!uuidPattern.test(runId)) throw new Error('请输入工作流执行 UUID。');
    const label = accepted ? '验收通过' : '验收未通过';
    confirm(label, `将为该工作流的执行 ${runId} 永久记录“${label}”。请核对执行结果，登记后不可修改。`,
      () => send('adjudicate_workflow_outcome', { ...target, runId, accepted }, '已登记业务判断 · ' + label));
  };
  return element('div', {},
    element('p', {}, scope),
    element('div', { class: 'evolve-row-actions' },
      button('查看监控与告警', () => send('inspect_workflow_monitor', target, '监控状态与历史告警')),
      button('启用监控', () => configure(true)), button('停用监控', () => configure(false))),
    field('人工业务验收', input, '仅限当前对比的两次发布中已完成的工作流执行 ID，不能使用 Evolve 试验 ID。每次执行只能登记一次。'),
    element('div', { class: 'evolve-row-actions' },
      button('验收通过', () => judge(true)), button('验收未通过', () => judge(false))),
    receipt,
  );
}

export function renderEvolveRecommendations(run, ctx, ui, aifdeFetch) {
  const { element, field, button, surface, state, modal } = ctx;
  const advice = run.evidence_summary?.specialist_recommendation;
  const change = advice?.ontology_change;
  const applied = run.status === 'applied';
  if (!advice && !applied) return null;
  const owner = () => state.identity?.owner ?? state.membership?.owner;
  const organization = state.organization;
  const canAct = Boolean(owner() && owner() === run.created_by);
  const canReview = canAct && ['proposal_ready', 'completed_no_improvement'].includes(run.status);
  const readback = element('div', { 'aria-live': 'polite' });
  const assertCurrent = () => {
    if (!run.id || run.id !== ui.activeRunId || !readback.isConnected || owner() !== run.created_by
        || state.organization !== organization || state.ontology !== run.target?.target_ontology) {
      throw new Error('运行或本体范围已变更，请刷新。');
    }
  };
  const matchesTarget = result => result.workflowId === run.target.workflow_id
    && result.baseRevision === Number(run.target.base_revision);
  const invoke = async (action, body = {}, impact) => {
    assertCurrent();
    if (action === 'inspect-adoption') readback.replaceChildren();
    const reply = await aifdeFetch(`/evolve/runs/${encodeURIComponent(run.id)}/recommendations/${action}`, {
      method: 'POST', body,
    });
    assertCurrent();
    const result = reply?.result;
    if (reply?.run_id !== run.id || reply?.action !== action || !result ||
        (action === 'handoff-ontology' && (result.status !== 'submitted' || result.session_id !== body.session_id || !result.event_id)) ||
        (action === 'prepare-ontology' && (!matchesTarget(result) || result.runId !== run.id || result.requestedBy !== run.created_by
          || result.ontology !== state.ontology
          || result.status !== 'submitted' || result.requiresIndependentApproval !== true || !uuidPattern.test(result.branchId)
          || result.branchRevision !== 2 || !digestPattern.test(result.candidateDigest) || result.candidateDigest === result.ontologyRelease
          || result.ontologyRelease !== impact.ontologyRelease || result.impactDigest !== impact.impactDigest
          || result.trialReceiptId !== run.foundry_receipt_id || result.trialReceiptDigest !== run.foundry_receipt_digest
          || Object.keys(change).some(key => result.change?.[key] !== change[key]))) ||
        (action === 'inspect-adoption' && !matchesTarget(result)) ||
        (action === 'preview-structure' && (result.validation?.mode !== 'static' || !result.structureDigest))) {
      throw new Error('建议回执与当前请求不一致，请重新核对。');
    }
    let label;
    let controls;
    if (action === 'handoff-ontology') {
      label = '建议已转交，仍需分支验证和独立审批。';
      if (change.kind === 'property' && ['number', 'string', 'boolean'].includes(change.value_type)
          && result.impact?.status === 'analyzed' && digestPattern.test(result.impact.impactDigest)) {
        controls = button('准备本体分支', () => modal('提交本体分支供独立审批', element('div', {},
          element('p', {}, '将在原会话 ' + body.session_id + ' 下提交一个新增可选属性的隔离分支。不会自动审批、合并或发布。'),
          element('pre', {}, JSON.stringify(change, null, 2)),
          button('确认提交分支', async event => {
            const dialog = event.currentTarget.closest('dialog');
            await invoke('prepare-ontology', body, result.impact);
            dialog?.close();
          }, 'primary'),
        )));
      }
    } else if (action === 'prepare-ontology') {
      label = `分支 ${result.branchId} 已提交，等待独立审批。当前本体未切换。`;
    } else if (action === 'preview-structure') {
      label = '静态预览完成。修改 Action 步骤后仍需在 Scenario 验证。';
    } else {
      label = '发布效果 · ' + (new Map([
        ['published', '已发布，尚未观察到执行'],
        ['consumed', '已观察到执行，未触发运行指标告警'],
        ['regression', '指标退化，请人工复核回滚建议'],
        ['stale_publication', '发布版本已变化，请重新核对'],
        ['insufficient_evidence', '运行证据不足'],
      ]).get(result.status) ?? '状态待核实');
      const target = monitorTarget(result);
      if (target) controls = renderMonitor(ctx, target, assertCurrent);
    }
    readback.replaceChildren(element('strong', {}, label), element('pre', {}, JSON.stringify(result, null, 2)));
    if (controls) readback.append(controls);
  };
  const handoff = () => {
    const session = element('input', { placeholder: '输入已有会话的 UUID' });
    modal('转交本体变更建议', element('div', {},
      field('同一团队、MCP 服务和本体下的 ontology_editing 会话', session),
      element('p', {}, '确认后会向该会话发送建议及评测证据，可能产生模型费用。不会自动合并分支。'),
      element('pre', {}, JSON.stringify(advice.ontology_change, null, 2)),
      button('确认转交', async event => {
        const dialog = event.currentTarget.closest('dialog');
        const id = session.value.trim().toLowerCase();
        if (!uuidPattern.test(id)) throw new Error('请指定接收建议的会话 UUID。');
        await invoke('handoff-ontology', { session_id: id });
        dialog?.close();
      }, 'primary'),
    ));
  };
  return surface(
    element('h3', {}, '专家建议与发布验证'),
    advice?.summary ? element('p', {}, advice.summary) : null,
    advice?.workflow_structure ? element('details', {}, element('summary', {}, '流程结构建议'),
      element('pre', {}, JSON.stringify(advice.workflow_structure, null, 2))) : null,
    advice?.ontology_change ? element('details', {}, element('summary', {}, '本体变更建议'),
      element('pre', {}, JSON.stringify(advice.ontology_change, null, 2))) : null,
    element('p', { class: 'subtle' }, canAct
      ? '这些操作不会发布工作流或执行回滚。运行指标不能证明业务判断正确。'
      : '仅运行发起人可以处理建议。'),
    element('div', { class: 'evolve-row-actions' },
      canReview && advice?.workflow_structure ? button('预览流程结构', () => invoke('preview-structure')) : null,
      canReview && advice?.ontology_change ? button('转交本体建议', handoff) : null,
      canAct && applied ? button('查询发布效果', () => invoke('inspect-adoption')) : null,
    ),
    readback,
  );
}

// A new mount can reuse #main even when the workbench scope is unchanged.
const evolveMounts = new WeakMap();

export async function renderAipEvolvePage(container, ctx) {
  const { element, field, button, heading, surface, table, empty, notice, modal, select, request, service, state } = ctx;

  if (state.page !== 'aipEvolve') return;
  const { ontology, organization } = state;
  const mount = Symbol();
  evolveMounts.set(container, mount);
  const isCurrentPage = () => container.isConnected !== false && evolveMounts.get(container) === mount && state.page === 'aipEvolve'
    && state.ontology === ontology && state.organization === organization;
  let refreshGeneration = 0;
  let selection;
  // A navigation request also invalidates reads from the outgoing view before its replacement loads.
  let viewGeneration = 0;
  const viewGuard = () => {
    const generation = viewGeneration;
    return () => generation === viewGeneration && isCurrentPage();
  };

  const ui = {
    view: 'list', // 'list' | 'new' | 'review' | 'run' | 'proposal'
    readErrors: {},
    aifdeStatus: null,
    evolvePackState: null,
    runsDenied: false,
    workflows: [],
    clearedModels: null,
    evalDatasets: [],
    objectSets: [],
    runs: [],
    activeRunId: null,
    activeRunDetail: null,
    activeGraph: null,
    activeReceipt: null,
    activeBaseSnapshot: null,
    activeCandidateSnapshot: null,
    reviewerToken: '',
    reviewComment: '',
    resumeInstructions: '',
    resumeRebaseRevision: '',
    lastApplyOutcome: null,
    draft: {
      workflowId: '',
      workflowName: '',
      baseRevision: null,
      stepId: '',
      targetType: '',
      ontology: state.ontology || '',
      title: '',
      goalKind: 'improve_eval_score',
      goalText: '',
      targetModel: null,
      specialistModel: null,
      validationKind: 'representative_cases',
      datasetId: '',
      objectSetId: '',
      representativeCount: 10,
      allowedModels: [],
      allowedPromptFields: ['systemPrompt', 'goal'],
      maxIterations: 5,
      maxCases: 10,
      maxSpendUsd: 5,
      brief: '',
    },
  };

  const aifdeFetch = async (path, options = {}) => {
    const { method = 'GET', body, headers = {} } = options;
    const authHdrs = state.authHeaders ? state.authHeaders(method) : (state.token ? { Authorization: 'Bearer ' + state.token } : {});
    const response = await fetch('/workbench/aifde' + path, {
      method,
      credentials: 'same-origin',
      signal: options.signal,
      headers: {
        ...authHdrs,
        Accept: 'application/json',
        ...(body !== undefined ? { 'Content-Type': 'application/json' } : {}),
        ...headers,
      },
      ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
    });
    const text = await response.text();
    let data = {};
    try {
      data = text ? JSON.parse(text) : {};
    } catch {
      data = { error: text };
    }
    if (!response.ok) {
      const err = new Error(data?.error || `请求失败（HTTP ${response.status}）`);
      err.status = response.status;
      err.code = data?.code;
      err.data = data;
      throw err;
    }
    return data;
  };

  const safeService = async (op, input = {}, fallback = null) => {
    try {
      return await service(op, input);
    } catch {
      return fallback;
    }
  };

  const loadBootstrapData = async () => {
    if (!isCurrentPage()) return false;
    const generation = ++refreshGeneration;
    const sameView = viewGuard();
    const current = () => generation === refreshGeneration && sameView();
    const errors = {};
    let runsDenied = false;
    // Never display raw upstream errors (which can include server or customer data).
    const read = async (label, fetchValue, parse) => {
      try {
        const value = parse(await fetchValue());
        if (value != null) return value;
        errors[label] = label + '读取失败（响应格式异常）';
      } catch (error) {
        if (label === '运行记录' && [401, 403].includes(error?.status)) runsDenied = true;
        const http = Number.isInteger(error?.status) ? `（HTTP ${error.status}）` : '';
        errors[label] = label + '读取失败' + http;
      }
      return null;
    };
    const readService = (label, op, parse) =>
      read(label, () => service(op, {}, { bypassCache: true }), parse);
    const items = (data) => normalizeArrayResponse(data, ['items']);
    const [status, workflows, models, sets] = await Promise.all([
      read('AI FDE 桥接状态', () => aifdeFetch('/status'), (data) =>
        typeof data?.configured === 'boolean' && typeof data.healthy === 'boolean' ? data : null),
      readService('工作流', 'workflows', items),
      readService('模型清单', 'list_cleared_models', (data) => Array.isArray(data?.allowedModels) &&
        data.allowedModels.every((m) => m?.provider && m.model) ? data : null),
      readService('对象集合', 'list_sets', items),
    ]);
    if (!current()) return false;
    const readList = (label, path, keys) => read(label, () => aifdeFetch(path),
      (data) => normalizeArrayResponse(data, keys));
    const available = status?.configured && status.healthy && status.defaults?.evolveMcpServerId !== null;
    const catalog = available && status.defaults?.evolveCatalog ? aifdeFetch('/evolve/catalog') : null;
    const parsePacks = (data) => {
      const rows = catalog ? data?.packs : normalizeArrayResponse(data, ['items', 'installations', 'packs']);
      return Array.isArray(rows) && rows.every((p) => typeof p?.pack_id === 'string' && p.pack_id.trim() &&
        typeof p.status === 'string' && p.status.trim()) ? rows : null;
    };
    const [runs, datasets, packs] = available ? await Promise.all([
      readList('运行记录', '/evolve/runs', ['items', 'runs']),
      catalog ? read('评估数据集', () => catalog, (data) => Array.isArray(data?.datasets) ? data.datasets : null)
        : readList('评估数据集', '/eval/datasets', ['items', 'datasets']),
      read('技能包', () => catalog ?? aifdeFetch('/packs'), parsePacks),
    ]) : [null, null, null];

    if (!current()) return false;
    ui.readErrors = errors;
    ui.aifdeStatus = status;
    ui.workflows = workflows ?? [];
    ui.clearedModels = models;
    ui.objectSets = sets ?? [];
    ui.runs = runs;
    ui.runsDenied = runsDenied;
    ui.evalDatasets = datasets ?? [];
    const installations = packs?.filter((p) =>
      p?.pack_id === 'aip-evolve' && !p.archived_at && p.status !== 'archived');
    ui.evolvePackState = !installations ? null
      : installations.some((p) => ['staged', 'released'].includes(p.status)) ? 'available'
      : installations.some((p) => p.status === 'installed') ? 'installed' : 'unavailable';

    // Reconcile draft selections against this refresh, including revoked model grants.
    const draft = ui.draft;
    const allowed = models?.allowedModels ?? [];
    const stillAllowed = (m) => allowed.some((a) => a.provider === m.provider && a.model === m.name);
    draft.allowedModels = draft.allowedModels.length
      ? draft.allowedModels.filter(stillAllowed)
      : allowed.map((m) => ({ provider: m.provider, name: m.model }));
    if (draft.targetModel && !stillAllowed(draft.targetModel)) draft.targetModel = null;
    if (!ui.evalDatasets.some((d) => d.id === draft.datasetId)) draft.datasetId = '';
    if (!ui.objectSets.some((s) => s.id === draft.objectSetId)) draft.objectSetId = '';
    const eligible = ui.workflows.filter((w) => w?.proposal && w.publication?.revision);
    selectDraftWorkflow(eligible.find((w) => w.id === draft.workflowId) ?? eligible[0]);
    return true;
  };

  const selectDraftWorkflow = (wf) => {
    if (!wf) return;
    ui.draft.workflowId = wf.id;
    ui.draft.workflowName = wf.name || wf.id;
    ui.draft.baseRevision = wf.publication?.revision ?? wf.revision ?? null;
    ui.draft.stepId = wf.proposal?.name ?? '';
    ui.draft.targetType = wf.publication?.targetType ?? '';
    ui.draft.ontology = ontology || '';
  };

  const readBaseline = async (wf) => {
    if (!wf?.publication?.revision) return { message: '尚未发布，请先发布工作流。' };
    try {
      const history = await service('inspect_workflow_revisions',
        { workflowId: wf.id, revision: wf.publication.revision }, { bypassCache: true });
      return inspectBaseline(wf, ontology, history);
    } catch (error) {
      const status = Number.isInteger(error?.status) ? '（HTTP ' + error.status + '）' : '';
      return { message: '已发布基线读取失败' + status + '，请检查访问权限与连接后重试。' };
    }
  };

  // targetType is Foundry publication metadata, not a field of the Fleet target.
  const matchesTarget = (wf, target) => {
    const defaults = ui.aifdeStatus?.defaults;
    const mcp = defaults?.evolveMcpServerId ?? defaults?.mcpServerId;
    const revision = target?.base_revision;
    return Boolean(wf?.publication?.revision && target?.workflow_id === wf.id &&
      (typeof revision === 'string' || Number.isSafeInteger(revision)) && String(revision) === String(wf.publication.revision) &&
      target.target_ontology === ontology && target.step_id === wf.proposal?.name && wf.proposal?.name &&
      mcp && target.mcp_server_id === mcp);
  };

  const openWorkflow = async (wf) => {
    if (!isCurrentPage() || !wf) return;
    selectDraftWorkflow(wf);
    const current = { wf, baseline: null };
    selection = current;
    ui.view = 'new';
    render();
    const baseline = await readBaseline(wf);
    if (!isCurrentPage() || selection !== current) return;
    current.baseline = baseline;
    current.syncBaseline();
  };

  // Leave partially typed fields, focus and the cursor intact when the snapshot arrives.
  const baselineNote = (launchBtn) => {
    const current = selection;
    const note = element('p', { role: 'status', class: 'subtle' });
    current.syncBaseline = () => {
      const baseline = current.baseline;
      note.textContent = (baseline?.message ?? '正在核对已发布基线…') +
        (!baseline?.key && current.wf.publication?.revision ? ' 可免费预览六专家 Brief，暂不能启动运行。' : '');
      if (launchBtn) launchBtn.disabled = !baseline?.key || Boolean(current.launching) || launchBlockers().length > 0;
    };
    current.syncBaseline();
    return note;
  };

  // Re-arm the outgoing view's controls if navigation fails after invalidating its handlers.
  const recoverView = (current) => (error) => {
    if (!current()) return;
    render();
    throw error;
  };

  const loadRunContext = async (runId, targetView = 'run') => {
    if (!isCurrentPage()) return;
    ++viewGeneration;
    const current = viewGuard();
    const next = { activeRunId: runId, lastApplyOutcome: null, activeReceipt: null,
      activeBaseSnapshot: null, activeCandidateSnapshot: null };
    const loaded = await Promise.all([
      aifdeFetch(`/evolve/runs/${encodeURIComponent(runId)}`),
      aifdeFetch(`/evolve/runs/${encodeURIComponent(runId)}/graph`).catch(() => null),
    ]).catch(recoverView(current));
    if (!current()) return;
    const [detail, graph] = loaded;
    next.activeRunDetail = detail;
    next.activeGraph = graph;

    // Load full proposal if backend returned fde_proposal_id without inlining the proposal body.
    const runObj = detail?.run ?? (detail?.id ? detail : null);
    let proposal = detail?.proposal ?? null;
    const linkedProposalId =
      proposal?.id ??
      runObj?.fde_proposal_id ??
      runObj?.proposal_id ??
      graph?.proposal_id ??
      graph?.fde_proposal_id ??
      null;
    if (!proposal && linkedProposalId) {
      proposal = await aifdeFetch(`/proposals/${encodeURIComponent(linkedProposalId)}`).catch(() => null);
      if (!current()) return;
      if (proposal && detail && typeof detail === 'object') next.activeRunDetail = { ...detail, proposal };
    }

    // Load full trial receipt directly from Foundry using viewer's own Foundry credentials (Section 7.7).
    const receiptId =
      proposal?.verification_receipt?.trial_receipt_id ??
      proposal?.verification_receipt?.receiptId ??
      proposal?.evolve_result?.trial_receipt_id ??
      proposal?.evolve_result?.receiptId ??
      detail?.artifacts?.find?.((a) => a?.receipt_id || a?.receiptId)?.receipt_id ??
      detail?.artifacts?.find?.((a) => a?.receipt_id || a?.receiptId)?.receiptId ??
      null;
    if (receiptId && /^[0-9a-f-]{36}$/i.test(String(receiptId))) {
      next.activeReceipt = await safeService('get_trial_workflow_receipt', { receiptId: String(receiptId) }, null);
      if (!current()) return;
    }

    const wfId = proposal?.artifact?.workflowId ?? proposal?.artifact?.workflow_id ?? runObj?.target?.workflow_id;
    const baseRevRaw = proposal?.artifact?.baseRevision ?? proposal?.artifact?.base_revision ?? runObj?.target?.base_revision;
    const candRevRaw = proposal?.artifact?.candidateRevision ?? proposal?.artifact?.candidate_revision;
    if (wfId && baseRevRaw) {
      const baseNum = Number(baseRevRaw);
      if (Number.isInteger(baseNum) && baseNum > 0) {
        const revInfo = await safeService('inspect_workflow_revisions', { workflowId: wfId, revision: baseNum }, null);
        if (!current()) return;
        next.activeBaseSnapshot = revInfo?.snapshot ?? null;
      }
    }
    if (wfId && candRevRaw) {
      const candNum = Number(candRevRaw);
      if (Number.isInteger(candNum) && candNum > 0) {
        const candInfo = await safeService('inspect_workflow_revisions', { workflowId: wfId, revision: candNum }, null);
        if (!current()) return;
        next.activeCandidateSnapshot = candInfo?.snapshot ?? null;
      }
    }

    Object.assign(ui, next);
    ui.view = targetView;
    render();
  };

  const executeAndRefresh = async (runId) => {
    const current = viewGuard();
    const outcome = await executeEvolveOnce(aifdeFetch, runId);
    if (!current()) return;
    if (outcome.confirmed) {
      if (await loadBootstrapData()) await loadRunContext(runId, 'run');
      return;
    }
    ui.activeRunId = runId;
    ui.activeRunDetail = outcome.detail;
    ui.activeGraph = ui.activeReceipt = ui.activeBaseSnapshot = ui.activeCandidateSnapshot = null;
    ui.lastApplyOutcome = null;
    ui.view = 'run';
    render();
    const run = outcome.detail.run ?? outcome.detail;
    notice('执行响应中断。原运行 ' + runId + ' 当前状态为' + formatEvolveStatus(run.status).label + '，请刷新进度。');
  };

  const launchBlockers = () => {
    const status = ui.aifdeStatus;
    if (!status) return [ui.readErrors['AI FDE 桥接状态'] + '，请检查登录状态与连接后刷新。'];
    if (!status.configured) return [status.configError
      ? 'AI FDE 桥接配置无效，请检查 FOUNDRY_AIFDE_URL。'
      : 'AI FDE 桥接未配置，请设置 FOUNDRY_AIFDE_URL 并连接 MDN-Agents。'];
    if (!status.healthy) return ['MDN-Agents 服务不可达，请检查上游服务后刷新。'];
    const blockers = [];
    if (ui.runsDenied) blockers.push(ui.readErrors['运行记录'] + '，请检查 MDN-Agents 身份与访问权限。');
    if (status.defaults?.evolveAccess === 'forbidden') blockers.push('当前客户端未获授权使用演进。');
    else if (status.defaults?.evolveAccess === 'invalid') blockers.push('演进专用配置无效，请检查 MCP、客户端和凭据。');
    else if (status.defaults?.evolveMcpServerId === null) blockers.push('请修正 FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID。');
    else if (!status.defaults?.evolveMcpServerId && !status.defaults?.mcpServerId) {
      blockers.push('请配置 FOUNDRY_AIFDE_EVOLVE_MCP_SERVER_ID 或 FOUNDRY_AIFDE_DEFAULT_MCP_SERVER_ID 以指定目标 MCP 服务。');
    }
    if (!ui.workflows.some((w) => w?.proposal && w.publication?.revision)) {
      blockers.push(ui.readErrors['工作流'] ?? '当前列表中没有已发布且包含认知步骤的工作流。');
    }
    if (!ui.clearedModels?.allowedModels.length) {
      blockers.push(ui.readErrors['模型清单'] ?? '没有已核准且驱动支持的模型。');
    }
    return blockers;
  };

  const renderConnectionBanner = () => {
    const blockers = launchBlockers();
    const warnings = Object.values(ui.readErrors).filter((error) => !blockers.some((msg) => msg.startsWith(error)));
    // MDN-Agents can resolve fleet agents without a workflow pack.
    const packNote = ui.evolvePackState === 'installed' ? 'aip-evolve 技能包已安装，尚未进入暂存或发布状态。'
      : ui.evolvePackState === 'unavailable' ? '未发现可用的 aip-evolve 技能包。' : '';
    const issues = [...blockers, ...warnings];
    const tone = issues.length ? 'warning' : 'info';
    return element(
      'div',
      { class: 'evolve-banner evolve-banner-' + tone, role: issues.length ? 'alert' : 'status' },
      blockers.length ? element('strong', {}, '暂时无法新建演进') : null,
      issues.map((message) => element('span', {}, message)),
      packNote ? element('span', { class: 'subtle' }, packNote + '该包为可选项，内置六专家流程无需此包。') : null,
      ui.evolvePackState === 'available' ? statusPill(element, 'aip-evolve 技能包已安装', 'success') : null,
      element('span', { class: 'subtle' }, `本体：${state.ontology || '—'}`),
    );
  };

  const renderRunsListView = () => {
    const current = viewGuard();
    const create = button('+ 新建演进', () => {
      if (!current() || launchBlockers().length) return;
      ui.draft.specialistModel = null;
      return openWorkflow(ui.workflows.find((w) => w.id === ui.draft.workflowId));
    }, 'primary');
    create.disabled = launchBlockers().length > 0;
    const header = heading(
      'AIP Evolve',
      '协调多专家 AI FDE 团队在隔离 Scenario 中真实试验并演进已发布工作流的模型与提示词（New → Review → Evolve → Approve → Apply）。',
      button('刷新', async () => {
        if (!current()) return;
        create.disabled = true;
        if (await loadBootstrapData()) render();
      }),
      create,
    );

    const rows = (ui.runs ?? []).map((run) => {
      const st = formatEvolveStatus(run.status);
      const goalMeta = GOAL_BY_ID.get(run.goal?.kind);
      const wfName =
        ui.workflows.find((w) => w.id === run.target?.workflow_id)?.name ??
        run.target?.workflow_id ??
        '—';
      const iterStr = `it ${run.current_iteration ?? 0}/${run.limits?.max_iterations ?? run.max_iterations ?? '?'}`;
      const resultLabel =
        run.summary_delta ??
        (run.status === 'proposal_ready' ? '待审阅提案' : run.status === 'applied' ? '已发布' : iterStr);
      const actions = element(
        'div',
        { class: 'evolve-row-actions' },
        button('运行图谱', () => current() && loadRunContext(run.id, 'run')),
        run.fde_proposal_id || run.proposal_id || run.status === 'proposal_ready' || run.status === 'applied' || run.status === 'stale_base'
          ? button('查看提案', () => current() && loadRunContext(run.id, 'proposal'), 'primary')
          : null,
      );
      return [
        element('strong', {}, run.title || run.id),
        `${wfName} (r${run.target?.base_revision ?? '?'})`,
        goalMeta ? `${goalMeta.label} (${goalMeta.enLabel})` : (run.goal?.kind || '—'),
        statusPill(element, st.label, st.tone),
        resultLabel,
        actions,
      ];
    });

    const clearedSummary = surface(
      element('h3', {}, '当前已核准且驱动支持的模型（Model Egress 交集）'),
      (ui.clearedModels?.allowedModels ?? []).length > 0
        ? element(
            'div',
            { class: 'evolve-chip-row' },
            ui.clearedModels.allowedModels.map((m) =>
              statusPill(element, `${m.provider}/${m.model}`, 'success'),
            ),
          )
        : empty(ui.readErrors['模型清单'] ?? '当前账户没有同时通过 model_clearances 核准且受已安装驱动支持的模型。'),
    );

    const listBody =
      rows.length > 0
        ? surface(table(['演进运行', '目标工作流', '目标', '状态', '进度 / 结果', '操作'], rows))
        : surface(empty(ui.runs === null ? '当前无法查看运行记录。' : '暂无 AIP Evolve 运行记录。'));

    return element('div', { class: 'evolve-page', 'data-testid': 'aip-evolve-list' }, header, renderConnectionBanner(), listBody, clearedSummary);
  };

  const renderNewStepView = () => {
    const cognitiveWorkflows = ui.workflows.filter((w) => Boolean(w?.proposal));
    const current = selection;
    const selectedWf = current.wf;
    const sameView = viewGuard();

    const wfSelect = select(
      cognitiveWorkflows.map((w) => [
        w.id,
        `${w.name} · ${w.publication?.revision ? `已发布 rev ${w.publication.revision}` : `未发布（草稿 rev ${w.revision}）`}`,
      ]),
      ui.draft.workflowId,
      (val) => sameView() && openWorkflow(cognitiveWorkflows.find((w) => w.id === val)),
    );

    const titleInput = element('input', {
      value: ui.draft.title,
      placeholder: '例如：Outreach 成本优化 / Flash 模型迁移验证',
      oninput: (ev) => {
        ui.draft.title = ev.target.value;
      },
    });

    const goalRadios = element(
      'div',
      { class: 'evolve-goal-grid', role: 'radiogroup', 'aria-label': '演进目标' },
      EVOLVE_GOAL_KINDS.map((g) => {
        const checked = ui.draft.goalKind === g.id;
        return element(
          'label',
          { class: `evolve-goal-card ${checked ? 'selected' : ''}` },
          element('input', {
            type: 'radio',
            name: 'evolve-goal',
            value: g.id,
            checked,
            onchange: () => {
              ui.draft.goalKind = g.id;
              render();
            },
          }),
          element('div', {}, element('strong', {}, `${g.label} · ${g.enLabel}`), element('small', {}, g.description)),
        );
      }),
    );

    const allowedModels = ui.clearedModels?.allowedModels ?? [];
    const targetModelSection =
      ui.draft.goalKind === 'migrate_model'
        ? field(
            '目标模型（仅限已核准且驱动支持模型）',
            allowedModels.length > 0
              ? select(
                  [['', '— 请选择目标模型 —'], ...allowedModels.map((m) => [`${m.provider}::${m.model}`, `${m.provider}/${m.model}`])],
                  ui.draft.targetModel ? `${ui.draft.targetModel.provider}::${ui.draft.targetModel.name}` : '',
                  (val) => {
                    if (!val) {
                      ui.draft.targetModel = null;
                    } else {
                      const [provider, name] = val.split('::');
                      ui.draft.targetModel = { provider, name };
                    }
                  },
                )
              : empty('当前无可用目标模型'),
          )
        : null;

    const goalTextArea = element('textarea', {
      rows: 3,
      placeholder: '补充具体演进诉求或业务约束（可选；自定义目标必填）',
      oninput: (ev) => {
        ui.draft.goalText = ev.target.value;
      },
    });
    goalTextArea.value = ui.draft.goalText;

    const currentConfigNote = selectedWf
      ? element(
          'div',
          { class: 'evolve-meta-grid' },
          element('span', {}, `认知步骤：${selectedWf.proposal?.name || '—'}`),
          element('span', {}, `已发布基线：${selectedWf.publication?.revision ? `rev ${selectedWf.publication.revision}` : '尚未发布（请先发布工作流）'}`),
          element('span', {}, `目标对象类型：${selectedWf.publication?.targetType || '—'}`),
        )
      : empty('当前本体没有包含认知提议步骤（proposal）的工作流。');

    const header = heading(
      'AIP Evolve · 步骤 1 / 2：选择目标与演进方向',
      '选择要演进的已发布认知工作流及优化目标（New → Review → Evolve）。',
      button('← 返回列表', () => {
        selection = null;
        ui.view = 'list';
        render();
      }),
    );

    const nextBtn = button(
      '下一步：审阅限制与 Brief →',
      async () => {
        if (!sameView() || selection !== current) return;
        if (!selectedWf) throw new Error('请先选择目标工作流');
        if (!selectedWf.publication?.revision) {
          throw new Error('目标工作流尚未发布，请先在工作流管理中发布一个基线版本后再执行 Evolve');
        }
        if (ui.draft.goalKind === 'custom' && !String(ui.draft.goalText).trim()) {
          throw new Error('自定义目标请填写具体说明');
        }
        let brief = computeEvolveBriefPreview(ui.draft);
        // Best-effort fetch generated brief from MDN-Agents preview-brief endpoint.
        if (ui.aifdeStatus?.configured && ui.aifdeStatus?.healthy) {
          try {
            const payload = buildEvolveRunPayload(ui.draft, ui.aifdeStatus?.defaults ?? {});
            const preview = await aifdeFetch('/evolve/runs/preview-brief', { method: 'POST', body: payload });
            if (typeof preview?.brief === 'string' && preview.brief.trim()) {
              brief = preview.brief;
            }
          } catch {
            // Keep locally generated brief preview if upstream preview-brief is unavailable.
          }
        }
        if (!sameView() || selection !== current) return;
        ui.draft.brief = brief;
        ui.view = 'review';
        render();
      },
      'primary',
    );

    return element(
      'div',
      { class: 'evolve-page', 'data-testid': 'aip-evolve-new' },
      header,
      renderConnectionBanner(),
      surface(
        field('运行名称（可选）', titleInput),
        field('目标工作流', cognitiveWorkflows.length > 0 ? wfSelect : empty('暂无可演进的认知工作流')),
        currentConfigNote,
        baselineNote(),
        field('演进目标（Goal）', goalRadios),
        targetModelSection,
        field('目标说明与业务约束', goalTextArea),
        element('div', { class: 'evolve-form-footer' }, nextBtn),
      ),
    );
  };

  const renderReviewStepView = () => {
    const current = selection;
    const reviewing = viewGuard();
    const header = heading(
      'AIP Evolve · 步骤 2 / 2：审阅验证策略、安全边界与 Brief',
      '确认评估策略、允许的已核准模型、可编辑提示词字段与预算上限，并可按需编辑编排器 Brief。',
      button('← 上一步', () => {
        ui.view = 'new';
        render();
      }),
    );

    // Validation strategy selector
    const valKindSelect = select(
      [
        ['representative_cases', '代表性测试用例（与基线并排对比）'],
        ['suite', '已保存的评估数据集（Eval Suite）'],
      ],
      ui.draft.validationKind,
      (val) => {
        ui.draft.validationKind = val;
        ui.draft.brief = computeEvolveBriefPreview(ui.draft);
        render();
      },
    );

    const valDetailControls =
      ui.draft.validationKind === 'suite'
        ? field(
            '选择评估数据集',
            ui.evalDatasets.length > 0
              ? select(
                  [['', '— 请选择数据集 —'], ...ui.evalDatasets.map((d) => [d.id, `${d.name || d.id}`])],
                  ui.draft.datasetId,
                  (val) => {
                    ui.draft.datasetId = val;
                    ui.draft.brief = computeEvolveBriefPreview(ui.draft);
                  },
                )
              : empty(ui.readErrors['评估数据集'] ?? '当前无可用评估数据集，可切换为「代表性测试用例」由 Test Creation 专家自动构建。'),
          )
        : element(
            'div',
            { class: 'evolve-grid-2' },
            field(
              '对象集合来源（可选）',
              select(
                [['', '自动从近期运行轨迹与对象抽样'], ...ui.objectSets.map((s) => [s.id, s.name || s.id])],
                ui.draft.objectSetId,
                (val) => {
                  ui.draft.objectSetId = val;
                },
              ),
            ),
            field(
              '代表性用例数（默认 10）',
              element('input', {
                type: 'number',
                min: 1,
                max: 50,
                value: String(ui.draft.representativeCount),
                oninput: (ev) => {
                  ui.draft.representativeCount = Math.max(1, Math.min(50, Number(ev.target.value) || 10));
                },
              }),
            ),
          );

    // Allowed cleared models checkboxes
    const allCleared = ui.clearedModels?.clearedModels ?? [];
    const modelCheckboxes =
      allCleared.length > 0
        ? element(
            'div',
            { class: 'evolve-checkbox-list' },
            allCleared.map((item) => {
              const checked = ui.draft.allowedModels.some((m) => m.provider === item.provider && m.name === item.model);
              const disabled = !item.allowed;
              return element(
                'label',
                { class: `evolve-check-item ${disabled ? 'disabled' : ''}` },
                element('input', {
                  type: 'checkbox',
                  checked: checked && !disabled,
                  disabled,
                  onchange: (ev) => {
                    if (ev.target.checked) {
                      if (!ui.draft.allowedModels.some((m) => m.provider === item.provider && m.name === item.model)) {
                        ui.draft.allowedModels.push({ provider: item.provider, name: item.model });
                      }
                    } else {
                      ui.draft.allowedModels = ui.draft.allowedModels.filter(
                        (m) => !(m.provider === item.provider && m.name === item.model),
                      );
                      if (ui.draft.specialistModel?.provider === item.provider && ui.draft.specialistModel.name === item.model)
                        ui.draft.specialistModel = null;
                    }
                    render();
                  },
                }),
                element('span', {}, `${item.provider}/${item.model}`),
                disabled
                  ? statusPill(
                      element,
                      !item.coversRequiredClassification ? '密级不足' : '驱动不支持',
                      'danger',
                    )
                  : statusPill(element, '已核准', 'success'),
              );
            }),
          )
        : empty('未查询到已核准模型，请先为当前账户配置 model_clearances。');

    const modelKey = (m) => JSON.stringify([m.provider, m.name]);
    const specialistChoices = ui.draft.allowedModels.filter((m) =>
      ui.clearedModels?.allowedModels?.some((it) => it.provider === m.provider && it.model === m.name));
    const specialistSelect = select(
      [['', '关闭额外模型调用'], ...specialistChoices.map((m) => [modelKey(m), m.provider + '/' + m.name])],
      ui.draft.specialistModel ? modelKey(ui.draft.specialistModel) : '',
      (key) => { ui.draft.specialistModel = specialistChoices.find((m) => modelKey(m) === key) ?? null; },
    );

    // Allowed prompt fields checkboxes (strictly aligned with EVOLVE_FLEET_ALLOWED_PROMPT_FIELDS)
    const promptFieldChoices = [
      ['systemPrompt', 'System Prompt（系统提示词）'],
      ['goal', 'Goal（步骤任务提示词）'],
    ];
    const promptCheckboxes = element(
      'div',
      { class: 'evolve-checkbox-list' },
      promptFieldChoices.map(([key, label]) =>
        element(
          'label',
          { class: 'evolve-check-item' },
          element('input', {
            type: 'checkbox',
            checked: ui.draft.allowedPromptFields.includes(key),
            onchange: (ev) => {
              if (ev.target.checked) {
                if (!ui.draft.allowedPromptFields.includes(key)) ui.draft.allowedPromptFields.push(key);
              } else {
                ui.draft.allowedPromptFields = ui.draft.allowedPromptFields.filter((f) => f !== key);
              }
            },
          }),
          element('span', {}, label),
        ),
      ),
    );

    const limitsGrid = element(
      'div',
      { class: 'evolve-grid-3' },
      field(
        '最大迭代轮次',
        element('input', {
          type: 'number',
          min: 1,
          max: 20,
          value: String(ui.draft.maxIterations),
          oninput: (ev) => {
            ui.draft.maxIterations = Math.max(1, Math.min(20, Number(ev.target.value) || 5));
          },
        }),
      ),
      field(
        '最大用例数',
        element('input', {
          type: 'number',
          min: 1,
          max: 50,
          value: String(ui.draft.maxCases),
          oninput: (ev) => {
            ui.draft.maxCases = Math.max(1, Math.min(50, Number(ev.target.value) || 10));
          },
        }),
      ),
      field(
        '最大预算（USD）',
        element('input', {
          type: 'number',
          min: 0.1,
          max: 100,
          step: '0.5',
          value: String(ui.draft.maxSpendUsd),
          oninput: (ev) => {
            ui.draft.maxSpendUsd = Math.max(0.1, Math.min(100, Number(ev.target.value) || 5));
          },
        }),
      ),
    );

    const briefArea = element('textarea', {
      rows: 7,
      class: 'evolve-brief-textarea',
      oninput: (ev) => {
        ui.draft.brief = ev.target.value;
      },
    });
    briefArea.value = ui.draft.brief || computeEvolveBriefPreview(ui.draft);

    const launchLabel = '启动 Evolve（打开多专家运行图谱）';
    const launchBtn = button(
      launchLabel,
      async () => {
        if (!reviewing() || !current.baseline?.key || current.launching) return;
        const blockers = launchBlockers();
        if (blockers.length) throw new Error(blockers.join(' '));
        if (ui.draft.allowedModels.length === 0) {
          throw new Error('请至少选择一个已核准且受驱动支持的模型');
        }
        if (ui.draft.validationKind === 'suite' && !ui.draft.datasetId) {
          throw new Error('请选择一个评估数据集，或切换为代表性测试用例');
        }
        if (ui.draft.specialistModel && !specialistChoices.some((m) => modelKey(m) === modelKey(ui.draft.specialistModel))) {
          throw new Error('请选择当前已核准的六专家模型或关闭额外调用。');
        }
        const payload = buildEvolveRunPayload(ui.draft, ui.aifdeStatus?.defaults ?? {});
        current.launching = true;
        try {
          const fresh = await readBaseline(current.wf);
          if (!reviewing()) return;
          if (fresh.key !== current.baseline.key || !matchesTarget(current.wf, payload.target) ||
              ui.draft.targetType !== current.wf.publication.targetType) {
            current.baseline = fresh.key ? { message: '基线已变化，请返回列表刷新后重新审阅。' } : fresh;
            return;
          }
          if (JSON.stringify(payload) !== JSON.stringify(buildEvolveRunPayload(ui.draft, ui.aifdeStatus.defaults))) {
            throw new Error('审阅期间参数已变化，请确认后重新启动。');
          }
          const created = await aifdeFetch('/evolve/runs', { method: 'POST', body: payload });
          if (!reviewing()) return;
          const stored = created?.run ?? created;
          const runId = stored?.id;
          if (!runId) throw new Error('创建 AIP Evolve 运行未返回 run id');
          if (!matchesTarget(current.wf, stored.target)) throw new Error('无法核对已创建的运行目标，已停止执行。');
          ui.draft.specialistModel = null;
          await executeAndRefresh(runId);
        } finally {
          current.launching = false;
          if (current === selection && ui.view === 'review' && isCurrentPage()) {
            current.syncBaseline();
            if (reviewing() && !current.baseline?.key) {
              // The shared button wrapper re-enables the clicked node in its finally block.
              const disabled = button(launchLabel, () => {}, 'primary');
              disabled.disabled = true;
              launchBtn.replaceWith?.(disabled);
            }
          }
        }
      },
      'primary',
    );

    return element(
      'div',
      { class: 'evolve-page', 'data-testid': 'aip-evolve-review' },
      header,
      renderConnectionBanner(),
      surface(
        element('h3', {}, `目标：${ui.draft.workflowName}（基线 rev ${ui.draft.baseRevision}）`),
        baselineNote(launchBtn),
        field('验证策略', valKindSelect),
        valDetailControls,
        field('允许使用的已核准模型', modelCheckboxes),
        field('六专家协作模型（可选）', specialistSelect, '开启后六个专家将调用所选模型，费用计入本次预算。'),
        field('允许修改的提示词字段', promptCheckboxes),
        limitsGrid,
        field('编排器 Brief（可自由编辑）', briefArea, '启动后编排器将按此 Brief 协调 6 位专家 Agent，所有试验在隔离 Scenario 执行。'),
        element(
          'div',
          { class: 'evolve-form-footer' },
          button('重新生成默认 Brief', () => {
            ui.draft.brief = computeEvolveBriefPreview(ui.draft);
            render();
          }),
          launchBtn,
        ),
      ),
    );
  };

  // A stale baseline can stop the run before a proposal is created.
  const resumeState = (run, proposal) => {
    const paired = ui.aifdeStatus?.defaults?.evolveCatalog === true;
    const staleBase = ui.lastApplyOutcome?.code === 'stale_base' || run.status === 'stale_base'
      || (paired && ui.activeGraph?.status === 'stale_base');
    const maxIterations = run.limits?.max_iterations ?? run.max_iterations ?? ui.activeGraph?.max_iterations;
    const currentIteration = Math.max(run.current_iteration ?? 0, ui.activeGraph?.current_iteration ?? 0);
    const exhausted = maxIterations > 0 && currentIteration >= maxIterations;
    const finished = [run.status, ui.activeGraph?.status, proposal?.status].some(status =>
      ['completed', 'completed_no_improvement', 'cancelled', 'applied'].includes(status));
    if (paired && finished) return { paired, blocked: true, resumeAlert: null };
    const blocked = paired && (staleBase || exhausted);
    const showAlert = paired ? blocked : ui.view === 'proposal' && proposal && staleBase;
    const resumeAlert = showAlert
      ? element(
          'div',
          { class: 'evolve-banner evolve-banner-danger', role: 'alert' },
          element('strong', {}, staleBase ? '基线版本已过期（stale_base）' : '已达到迭代次数上限'),
          element('span', {}, paired ? '请基于工作流的最新已发布版本新建演进。'
            : '：工作流已发布的基线版本已发生变化，发布已安全中止。请点击「Resume with instructions…」重新基于最新已发布版本验证。'),
        )
      : null;
    return { paired, blocked, resumeAlert };
  };

  const runGuard = (run) => {
    const sameView = viewGuard();
    return () => sameView() && run.id === ui.activeRunId;
  };

  // Created/imported runs and auto-executing resumes must pass the same published model gate.
  // A legacy rebase may legitimately point at a newer publication than the cached list.
  const canExecuteRun = async (run, current, rebase) => {
    if (!current() || resumeState(run, ui.activeRunDetail?.proposal).blocked) return false;
    const blockers = launchBlockers();
    if (blockers.length) throw new Error(blockers.join(' '));
    const target = rebase ? { ...run.target, base_revision: rebase } : run.target;
    const workflows = await service('workflows', {}, { bypassCache: true })
      .then((data) => normalizeArrayResponse(data, ['items'])).catch(() => null);
    if (!current()) return false;
    if (!workflows) throw new Error('工作流读取失败，无法核对运行目标。请检查访问权限与连接后重试。');
    const matches = workflows.filter((wf) => wf.id === target?.workflow_id);
    if (matches.length !== 1 || !matchesTarget(matches[0], target)) {
      throw new Error('运行目标与当前已发布工作流、版本或认知步骤不一致，请刷新后核对。');
    }
    const baseline = await readBaseline(matches[0]);
    if (!current()) return false;
    if (!baseline.key) throw new Error(baseline.message);
    return true;
  };

  const renderRunGraphView = () => {
    const detail = ui.activeRunDetail;
    const run = detail?.run ?? (detail?.id ? detail : {});
    const current = runGuard(run);
    const graph = ui.activeGraph ?? {};
    const { blocked, resumeAlert } = resumeState(run, detail?.proposal);
    const status = formatEvolveStatus(run.status ?? graph.status);
    const nodesRaw = Array.isArray(graph.nodes) ? graph.nodes : Array.isArray(detail?.nodes) ? detail.nodes : [];
    const insights = Array.isArray(graph.insights) ? graph.insights : Array.isArray(detail?.insights) ? detail.insights : [];
    const artifacts = Array.isArray(graph.artifacts) ? graph.artifacts : Array.isArray(detail?.artifacts) ? detail.artifacts : [];
    const hasProposal = Boolean(
      detail?.proposal || run.fde_proposal_id || run.proposal_id || graph.proposal_id || graph.fde_proposal_id,
    );

    const header = heading(
      run.title || `AIP Evolve 运行 ${String(ui.activeRunId ?? '').slice(0, 8)}`,
      `工作流 ${run.target?.workflow_id || '—'} · 基线 rev ${run.target?.base_revision ?? '?'} · 目标 ${run.goal?.kind || '—'}`,
      button('← 运行列表', () => {
        ui.view = 'list';
        render();
      }),
      button('刷新进度', () => loadRunContext(ui.activeRunId, 'run')),
      run.status === 'created' && !blocked
        ? button('执行下一轮迭代', async () => {
            if (await canExecuteRun(run, current) && current()) await executeAndRefresh(run.id);
          })
        : null,
      hasProposal
        ? button('查看演进提案与证据 →', () => loadRunContext(ui.activeRunId, 'proposal'), 'primary')
        : null,
      run.status === 'running' || run.status === 'created'
        ? button('取消运行', async () => {
            if (!current()) return;
            ++viewGeneration;
            const cancelling = viewGuard();
            await aifdeFetch(`/evolve/runs/${encodeURIComponent(run.id)}/cancel`, {
              method: 'POST',
              body: { reason: 'operator_cancelled_from_workbench' },
            }).catch(recoverView(cancelling));
            if (!cancelling()) return;
            await loadRunContext(run.id, 'run');
            notice('已取消演进运行');
          })
        : null,
    );

    const progressStrip = surface(
      element(
        'div',
        { class: 'evolve-kpi-strip' },
        element('div', { class: 'evolve-kpi' }, element('span', { class: 'subtle' }, '状态'), statusPill(element, status.label, status.tone)),
        element(
          'div',
          { class: 'evolve-kpi' },
          element('span', { class: 'subtle' }, '迭代进度'),
          element('strong', {}, `${graph.current_iteration ?? run.current_iteration ?? 0} / ${graph.max_iterations ?? run.limits?.max_iterations ?? 5}`),
        ),
        element(
          'div',
          { class: 'evolve-kpi' },
          element('span', { class: 'subtle' }, '累计花费'),
          element('strong', {}, `$${Number(graph.total_spend_usd ?? run.total_spend_usd ?? 0).toFixed(4)} / $${Number(graph.max_spend_usd ?? run.limits?.max_spend_usd ?? 5).toFixed(2)}`),
        ),
        element(
          'div',
          { class: 'evolve-kpi' },
          element('span', { class: 'subtle' }, '洞察 / 产物'),
          element('strong', {}, `${insights.length} 洞察 · ${artifacts.length} 产物`),
        ),
      ),
    );

    // Agent Graph: Orchestrator -> 6 Specialists
    const nodeByRole = new Map(nodesRaw.map((n) => [String(n.role ?? n.specialist_role ?? n.kind ?? '').toLowerCase(), n]));
    const nodeById = new Map(nodesRaw.filter((n) => n?.id).map((n) => [String(n.id), n]));
    const resolveLinkedNodeRole = (item, fallback) => {
      if (item?.specialist_role) return String(item.specialist_role);
      if (item?.role) return String(item.role);
      const linked = item?.node_id ? nodeById.get(String(item.node_id)) : null;
      if (linked) return String(linked.role ?? linked.specialist_role ?? linked.kind ?? fallback);
      return fallback;
    };
    const rootRole = EVOLVE_SPECIALIST_ROLES[0];
    const rootNode = nodeByRole.get(rootRole.id) ?? {};
    const specialistRoles = EVOLVE_SPECIALIST_ROLES.slice(1);

    const renderNodeCard = (roleDef, nodeData) => {
      const nStatus = formatEvolveStatus(nodeData?.status || 'created');
      const threadRef =
        nodeData?.session_thread_id ||
        nodeData?.specialist_session_id ||
        nodeData?.thread_id ||
        nodeData?.child_session_id ||
        null;
      return element(
        'div',
        { class: `evolve-agent-node ${roleDef.isRoot ? 'evolve-agent-root' : ''}`, 'data-role': roleDef.id },
        element(
          'div',
          { class: 'evolve-agent-node-head' },
          element('strong', {}, `${roleDef.label} (${roleDef.enLabel})`),
          statusPill(element, nodeData?.status ? nStatus.label : '待调度', nodeData?.status ? nStatus.tone : 'neutral'),
        ),
        element('p', { class: 'subtle' }, nodeData?.goal || nodeData?.summary || '等待编排器分派任务'),
        threadRef
          ? element('small', { class: 'mono' }, `thread: ${String(threadRef).slice(0, 12)}`)
          : null,
      );
    };

    const agentGraphSection = surface(
      element('h3', {}, 'Agent Graph（编排器 → 6 位专家 Agent）'),
      element(
        'div',
        { class: 'evolve-agent-graph', 'data-testid': 'evolve-agent-graph' },
        renderNodeCard(rootRole, rootNode),
        element(
          'div',
          { class: 'evolve-specialists-grid' },
          specialistRoles.map((role) => renderNodeCard(role, nodeByRole.get(role.id) ?? {})),
        ),
      ),
    );

    // Goals, Insights & Artifacts panels
    const insightsPanel = surface(
      element('h3', {}, `洞察（Insights · ${insights.length}）`),
      insights.length > 0
        ? element(
            'ul',
            { class: 'evolve-item-list' },
            insights.map((ins) => {
              const roleBadge = resolveLinkedNodeRole(ins, ins.category || 'analysis');
              return element(
                'li',
                {},
                statusPill(element, roleBadge, 'info'),
                ins.category && ins.category !== roleBadge ? statusPill(element, ins.category, 'neutral') : null,
                element('strong', {}, ins.title || ins.category || '洞察'),
                element('span', {}, `：${ins.summary || ins.content || ins.detail || ''}`),
              );
            }),
          )
        : empty('尚无专家分析洞察。'),
    );

    const artifactsPanel = surface(
      element('h3', {}, `产物与试验凭证（Artifacts · ${artifacts.length}）`),
      artifacts.length > 0
        ? element(
            'ul',
            { class: 'evolve-item-list' },
            artifacts.map((art) => {
              const roleBadge = resolveLinkedNodeRole(art, '');
              return element(
                'li',
                {},
                statusPill(element, art.artifact_kind || art.kind || 'artifact', 'neutral'),
                roleBadge ? statusPill(element, roleBadge, 'info') : null,
                element('strong', {}, art.title || art.name || art.id || '产物'),
                art.digest ? element('code', { class: 'mono' }, ` ${String(art.digest).slice(0, 14)}…`) : null,
              );
            }),
          )
        : empty('尚无已记录产物。'),
    );

    return element(
      'div',
      { class: 'evolve-page', 'data-testid': 'aip-evolve-run' },
      header,
      resumeAlert,
      progressStrip,
      renderEvolveRecommendations(run, ctx, ui, aifdeFetch),
      agentGraphSection,
      element('div', { class: 'evolve-grid-2' }, insightsPanel, artifactsPanel),
    );
  };

  const renderProposalView = () => {
    const detail = ui.activeRunDetail;
    const run = detail?.run ?? (detail?.id ? detail : {});
    const proposal = detail?.proposal ?? null;
    const current = runGuard(run);
    const { paired, blocked, resumeAlert } = resumeState(run, proposal);
    const artifact = proposal?.artifact ?? {};
    const evolveResult = proposal?.evolve_result ?? {};
    const receipt = ui.activeReceipt;
    const perms = computeProposalPermissions({
      proposal,
      run,
      currentOwner: state.identity?.owner,
      membership: state.membership,
      reviewerTokenProvided: Boolean(ui.reviewerToken.trim()),
      reviewerTokenConfigured: Boolean(ui.aifdeStatus?.reviewerTokenConfigured),
    });

    const baseProposal = ui.activeBaseSnapshot?.body?.proposal ?? {};
    const candStepCfg = artifact.candidateStepConfig ?? artifact.candidate_step_config ?? {};
    const candProposal = ui.activeCandidateSnapshot?.body?.proposal ?? {
      ...baseProposal,
      ...(candStepCfg.goal !== undefined ? { goal: candStepCfg.goal } : {}),
      llm: { ...(baseProposal.llm ?? {}), ...(candStepCfg.llm ?? {}) },
    };

    const header = heading(
      `演进提案 · ${proposal?.title || run.title || 'Proposal'}`,
      `提案 ID：${proposal?.id || '—'} · 基线 rev ${artifact.baseRevision ?? artifact.base_revision ?? run.target?.base_revision ?? '?'} → 候选 ${artifact.candidateRevision ?? artifact.candidate_revision ?? '待生成'}`,
      button('← 返回图谱', () => {
        ui.view = 'run';
        render();
      }),
      artifact.workflowId || artifact.workflow_id
        ? button('查看候选版本详情', async () => {
            const wfId = artifact.workflowId ?? artifact.workflow_id;
            const baseRev = Number(artifact.baseRevision ?? artifact.base_revision);
            const candRev = Number(artifact.candidateRevision ?? artifact.candidate_revision);
            const reqInput = {
              workflowId: wfId,
              ...(Number.isInteger(candRev) && candRev > 0
                ? { revision: candRev, ...(Number.isInteger(baseRev) && baseRev > 0 ? { fromRevision: baseRev, toRevision: candRev } : {}) }
                : Number.isInteger(baseRev) && baseRev > 0
                  ? { revision: baseRev }
                  : {}),
            };
            const revData = await safeService('inspect_workflow_revisions', reqInput, { error: '无法读取修订版本' });
            modal(
              '候选版本与修订差异',
              element('pre', { class: 'evolve-code-block' }, JSON.stringify(revData, null, 2)),
            );
          })
        : null,
    );

    if (!proposal) {
      return element(
        'div',
        { class: 'evolve-page', 'data-testid': 'aip-evolve-proposal' },
        header,
        resumeAlert,
        surface(empty('本次演进运行尚未生成 workflow_revision 提案。')),
      );
    }

    // 1. Model & Prompt Diff vs baseRevision
    const baseModelStr = extractModelLabel(baseProposal.llm);
    const candModelStr = extractModelLabel(candProposal.llm);
    const promptDiffRows = computeLineDiff(baseProposal.llm?.systemPrompt ?? '', candProposal.llm?.systemPrompt ?? '');
    const goalDiffRows = computeLineDiff(baseProposal.goal ?? '', candProposal.goal ?? '');

    const renderDiffLines = (diffRows) =>
      element(
        'div',
        { class: 'evolve-diff-box' },
        diffRows.length > 0
          ? diffRows.map((row) =>
              element(
                'div',
                { class: `evolve-diff-line evolve-diff-${row.kind}` },
                `${row.kind === 'added' ? '+ ' : row.kind === 'removed' ? '- ' : '  '}${row.text}`,
              ),
            )
          : element('div', { class: 'subtle' }, '无文本差异'),
      );

    const diffSection = surface(
      element('h3', {}, `变更内容（对比基线 rev ${artifact.baseRevision ?? artifact.base_revision ?? '?'}）`),
      element(
        'div',
        { class: 'evolve-model-diff' },
        element('span', { class: 'subtle' }, '模型变更：'),
        statusPill(element, baseModelStr, 'neutral'),
        element('span', {}, ' → '),
        statusPill(element, candModelStr, baseModelStr === candModelStr ? 'neutral' : 'info'),
      ),
      element('h4', {}, 'System Prompt 差异'),
      renderDiffLines(promptDiffRows),
      element('h4', {}, 'Goal 提示词差异'),
      renderDiffLines(goalDiffRows),
    );

    // 2. Baseline vs Candidate Metrics Table
    const receiptBaseline = receipt?.variants?.find?.((v) => v.isBaseline) ?? evolveResult?.baseline ?? null;
    const receiptCandidate = receipt?.variants?.find?.((v) => !v.isBaseline) ?? evolveResult?.candidate ?? null;
    const passDelta = formatDeltaMetric(
      receiptBaseline ? Number(receiptBaseline.validationPassRate ?? receiptBaseline.pass_rate ?? 0) * 100 : null,
      receiptCandidate ? Number(receiptCandidate.validationPassRate ?? receiptCandidate.pass_rate ?? 0) * 100 : null,
      { unit: '%', lowerIsBetter: false, precision: 1 },
    );
    const evalDelta = formatDeltaMetric(
      receiptBaseline?.meanEvalScore ?? receiptBaseline?.quality_median ?? null,
      receiptCandidate?.meanEvalScore ?? receiptCandidate?.quality_median ?? null,
      { unit: '', lowerIsBetter: false, precision: 3 },
    );
    const latencyDelta = formatDeltaMetric(
      receiptBaseline?.medianLatencyMs ?? receiptBaseline?.latency_median_ms ?? null,
      receiptCandidate?.medianLatencyMs ?? receiptCandidate?.latency_median_ms ?? null,
      { unit: 'ms', lowerIsBetter: true, precision: 0 },
    );
    const costDelta = formatDeltaMetric(
      receiptBaseline?.medianCostUsd ?? receiptBaseline?.cost_median_usd ?? null,
      receiptCandidate?.medianCostUsd ?? receiptCandidate?.cost_median_usd ?? null,
      { unit: ' USD', lowerIsBetter: true, precision: 4 },
    );

    const metricsTable = surface(
      element('h3', {}, '基线 vs 候选指标证据表（Production-Faithful Trial）'),
      table(
        ['指标', '基线（Baseline）', '候选（Candidate）', '变化（Delta）'],
        [
          [
            '校验通过率',
            receiptBaseline ? `${(Number(receiptBaseline.validationPassRate ?? receiptBaseline.pass_rate ?? 0) * 100).toFixed(1)}%` : '—',
            receiptCandidate ? `${(Number(receiptCandidate.validationPassRate ?? receiptCandidate.pass_rate ?? 0) * 100).toFixed(1)}%` : '—',
            statusPill(element, passDelta.text, passDelta.tone),
          ],
          [
            'Ontology Edits 评估均分',
            receiptBaseline?.meanEvalScore != null ? String(receiptBaseline.meanEvalScore) : (receiptBaseline?.quality_median ?? '—'),
            receiptCandidate?.meanEvalScore != null ? String(receiptCandidate.meanEvalScore) : (receiptCandidate?.quality_median ?? '—'),
            statusPill(element, evalDelta.text, evalDelta.tone),
          ],
          [
            '中位延迟（ms）',
            receiptBaseline?.medianLatencyMs != null ? `${receiptBaseline.medianLatencyMs} ms` : (receiptBaseline?.latency_median_ms ?? '—'),
            receiptCandidate?.medianLatencyMs != null ? `${receiptCandidate.medianLatencyMs} ms` : (receiptCandidate?.latency_median_ms ?? '—'),
            statusPill(element, latencyDelta.text, latencyDelta.tone),
          ],
          [
            '中位成本（USD）',
            receiptBaseline?.medianCostUsd != null ? `$${receiptBaseline.medianCostUsd}` : (receiptBaseline?.cost_median_usd ?? '—'),
            receiptCandidate?.medianCostUsd != null ? `$${receiptCandidate.medianCostUsd}` : (receiptCandidate?.cost_median_usd ?? '—'),
            statusPill(element, costDelta.text, costDelta.tone),
          ],
          [
            'Egress / 预算拦截用例数',
            String(receiptBaseline?.blockedCases ?? 0),
            String(receiptCandidate?.blockedCases ?? 0),
            statusPill(
              element,
              `${receipt?.blockedCounts?.total ?? evolveResult?.blocked_cases ?? 0} 拦截`,
              (receipt?.blockedCounts?.total ?? evolveResult?.blocked_cases ?? 0) > 0 ? 'warning' : 'success',
            ),
          ],
        ],
      ),
    );

    // 3. Per-Case Side-by-Side Outputs & Scenario Diff
    const casesMap = new Map();
    const receiptResults = Array.isArray(receipt?.results)
      ? receipt.results
      : Array.isArray(evolveResult?.cases)
        ? evolveResult.cases
        : [];
    for (const cell of receiptResults) {
      const key = cell.caseName || cell.case_name || 'case';
      if (!casesMap.has(key)) casesMap.set(key, { baseline: null, candidate: null });
      const pair = casesMap.get(key);
      if (cell.isBaseline || cell.variantName === 'baseline') pair.baseline = cell;
      else pair.candidate = cell;
    }

    const formatCaseOutput = (value) => {
      if (value === undefined || value === null) return null;
      if (typeof value === 'string') return value;
      try {
        return JSON.stringify(value, null, 2);
      } catch {
        return String(value);
      }
    };

    const renderCaseCell = (label, cell) => {
      if (!cell) return element('div', { class: 'evolve-case-col' }, element('strong', {}, label), element('p', { class: 'subtle' }, '无记录'));
      const valPassed = Boolean(cell.validation?.passed ?? cell.validation_passed);
      const diffSummary = cell.stepDiff?.summary ?? cell.scenarioDiff?.summary ?? null;
      const finalOutputText = formatCaseOutput(cell.finalOutput ?? cell.final_output);
      return element(
        'div',
        { class: 'evolve-case-col' },
        element(
          'div',
          { class: 'evolve-case-col-head' },
          element('strong', {}, label),
          cell.status === 'blocked'
            ? statusPill(element, `已拦截：${cell.blockedReason || 'blocked'}`, 'danger')
            : statusPill(element, valPassed ? '校验通过' : '校验未通过', valPassed ? 'success' : 'danger'),
        ),
        element(
          'div',
          { class: 'subtle' },
          `延迟 ${cell.latencyMs ?? cell.latency_ms ?? '—'}ms · 成本 $${cell.costUsd ?? cell.cost_usd ?? 0} · 工具调用 ${(cell.toolTrace ?? []).length} 次`,
        ),
        finalOutputText !== null
          ? element(
              'div',
              { class: 'evolve-case-output-wrap' },
              element('div', { class: 'subtle' }, '最终输出（Final Output）'),
              element('pre', { class: 'mono evolve-case-output' }, finalOutputText),
            )
          : null,
        diffSummary
          ? element(
              'div',
              { class: 'mono evolve-diff-summary' },
              `Scenario Diff: +${diffSummary.objectsCreated} ~${diffSummary.objectsEdited} -${diffSummary.objectsDeleted} objects, +${diffSummary.linksAdded} -${diffSummary.linksRemoved} links`,
            )
          : null,
        Array.isArray(cell.evalFunctions) && cell.evalFunctions.length > 0
          ? element(
              'div',
              { class: 'evolve-chip-row' },
              cell.evalFunctions.map((ef) =>
                statusPill(
                  element,
                  `${ef.functionName}: ${ef.score ?? ef.output}`,
                  ef.passed === true ? 'success' : ef.passed === false ? 'danger' : 'neutral',
                ),
              ),
            )
          : null,
        cell.error ? element('p', { class: 'evolve-error-text' }, cell.error) : null,
      );
    };

    const perCaseSection = surface(
      element('h3', {}, `逐用例并排对比与 Scenario Diff（${casesMap.size} 用例）`),
      casesMap.size > 0
        ? element(
            'div',
            { class: 'evolve-case-list' },
            [...casesMap.entries()].map(([caseName, pair]) =>
              element(
                'div',
                { class: 'evolve-case-card' },
                element('div', { class: 'evolve-case-title' }, caseName),
                element('div', { class: 'evolve-grid-2' }, renderCaseCell('Baseline', pair.baseline), renderCaseCell('Candidate', pair.candidate)),
              ),
            ),
          )
        : empty('尚无逐用例试验输出记录。'),
    );

    // 4. Confidence & Limitations
    const confidence = evolveResult?.confidence ?? {};
    const limitations = Array.isArray(evolveResult?.limitations)
      ? evolveResult.limitations
      : typeof evolveResult?.limitations === 'string'
        ? [evolveResult.limitations]
        : [];
    const assessmentSection = surface(
      element('h3', {}, '置信度评估与局限性（Confidence & Limitations）'),
      element(
        'div',
        { class: 'evolve-grid-2' },
        element(
          'div',
          {},
          element('h4', {}, '置信度评估'),
          element(
            'p',
            {},
            confidence.assessment ||
              `样本量：${confidence.sample_size ?? casesMap.size} · 状态：${confidence.level ?? 'pending'}`,
          ),
        ),
        element(
          'div',
          {},
          element('h4', {}, '局限性（Limitations）'),
          limitations.length > 0
            ? element('ul', {}, limitations.map((item) => element('li', {}, String(item))))
            : element('p', { class: 'subtle' }, '暂无额外局限性提示（所有 Egress 与预算拦截已在上方显式计数）。'),
        ),
      ),
    );

    // 5. Role-gated Governance Actions (Approve / Reject / Resume / Apply: publish)
    const reviewerTokenInput = element('input', {
      type: 'password',
      value: ui.reviewerToken,
      placeholder: '独立审阅人令牌（仅需以不同审阅人身份批准时填写）',
    });
    const commentInput = element('input', {
      value: ui.reviewComment,
      placeholder: '审阅意见 / 驳回原因（驳回时必填）',
      oninput: (ev) => {
        ui.reviewComment = ev.target.value;
      },
    });

    const approveBtn = button(
      'Approve（四眼批准）',
      async () => {
        const comment = ui.reviewComment.trim();
        await aifdeFetch(`/proposals/${encodeURIComponent(proposal.id)}/approve`, {
          method: 'POST',
          body: comment ? { comment } : {},
          headers: ui.reviewerToken.trim() ? { 'X-Reviewer-Authorization': ui.reviewerToken.trim() } : {},
        });
        notice('提案已通过独立审阅人批准');
        await loadRunContext(ui.activeRunId, 'proposal');
      },
      'primary',
    );

    const rejectBtn = button('Reject（驳回）', async () => {
      const reason = ui.reviewComment.trim();
      if (!reason) {
        notice('驳回提案时请填写驳回原因。', true);
        return;
      }
      await aifdeFetch(`/proposals/${encodeURIComponent(proposal.id)}/reject`, {
        method: 'POST',
        body: { reason },
        headers: ui.reviewerToken.trim() ? { 'X-Reviewer-Authorization': ui.reviewerToken.trim() } : {},
      });
      notice('提案已驳回');
      await loadRunContext(ui.activeRunId, 'proposal');
    });

    const syncReviewButtons = () => {
      const nextPerms = computeProposalPermissions({
        proposal,
        run,
        currentOwner: state.identity?.owner ?? state.membership?.owner ?? '',
        membership: state.membership,
        reviewerTokenProvided: Boolean(ui.reviewerToken.trim()),
        reviewerTokenConfigured: Boolean(ui.aifdeStatus?.reviewerTokenConfigured),
      });
      approveBtn.disabled = !nextPerms.canApprove;
      rejectBtn.disabled = !nextPerms.canReject;
      approveBtn.title = nextPerms.approveDisabledReason ?? '';
      rejectBtn.title = nextPerms.approveDisabledReason ?? '';
    };
    reviewerTokenInput.addEventListener('input', (ev) => {
      ui.reviewerToken = ev.target.value;
      syncReviewButtons();
    });
    syncReviewButtons();

    const applyBtn = button(
      'Apply: publish（发布候选版本）',
      async () => {
        const expectedArtifactDigest =
          (typeof proposal.artifact_digest === 'string' && proposal.artifact_digest.trim()) ||
          (await computeArtifactDigestHex(artifact));
        try {
          const result = await aifdeFetch(`/proposals/${encodeURIComponent(proposal.id)}/apply`, {
            method: 'POST',
            body: {
              expectedArtifactDigest,
              ...(ui.reviewComment ? { note: ui.reviewComment } : {}),
            },
          });
          ui.lastApplyOutcome = { ok: true, result };
          notice(`候选工作流版本已发布（rev ${result?.result?.publishedRevision ?? result?.result?.candidateRevision ?? ''}）`);
          if (await loadBootstrapData()) await loadRunContext(ui.activeRunId, 'proposal');
        } catch (err) {
          ui.lastApplyOutcome = { ok: false, code: err.code || err.data?.code, error: err.message };
          render();
          throw err;
        }
      },
      'primary',
    );
    applyBtn.disabled = !perms.canApply;
    if (perms.applyDisabledReason) applyBtn.title = perms.applyDisabledReason;

    const resumeBtn = button('Resume with instructions…（补充指令继续）', () => {
      if (!current() || !perms.canResume || blocked) return;
      const instrInput = element('textarea', {
        rows: 4,
        placeholder: paired ? '输入补充指导意见（例如：缩短系统提示词或修复边界用例）'
          : '输入补充指导意见（例如：降低 systemPrompt 长度、修复边界 case 或基于新已发布版本重做评估）',
      });
      instrInput.value = ui.resumeInstructions;
      const rebaseInput = paired ? null : element('input', {
        type: 'number',
        min: 1,
        placeholder: '若发生 stale_base，可指定新的已发布基线版本号（可选）',
        value: ui.resumeRebaseRevision,
      });
      modal(
        '继续演进运行（Resume）',
        element(
          'div',
          {},
          field('补充指令', instrInput),
          rebaseInput ? field('重新基于已发布版本（Rebase Revision，可选）', rebaseInput) : null,
          button(
            '提交并继续演进',
            async () => {
              const instructions = instrInput.value.trim();
              if (!instructions) throw new Error('请填写补充演进指令');
              const rebase = rebaseInput?.value.trim() ?? '';
              if (rebase && !/^[1-9][0-9]{0,9}$/.test(rebase)) throw new Error('请输入有效的已发布版本号。');
              const editing = () => current() && instrInput.isConnected !== false &&
                instrInput.closest?.('dialog')?.open !== false && instrInput.value.trim() === instructions &&
                (rebaseInput?.value.trim() ?? '') === rebase;
              if (!await canExecuteRun(run, editing, rebase) || !editing()) return;
              await aifdeFetch(`/evolve/runs/${encodeURIComponent(run.id)}/resume`, {
                method: 'POST',
                body: {
                  instructions,
                  ...(rebase ? { rebase_base_revision: rebase } : {}),
                  auto_execute: true,
                },
              });
              if (!current()) return;
              ui.resumeInstructions = '';
              ui.resumeRebaseRevision = '';
              document.querySelector('#editor')?.close?.();
              notice('已提交补充指令并恢复演进');
              await loadRunContext(run.id, 'run');
            },
            'primary',
          ),
        ),
      );
    });
    resumeBtn.disabled = !perms.canResume || blocked;

    const governanceBar = surface(
      element('h3', {}, '四眼审批与受控发布（Approve → Apply: publish）'),
      element(
        'div',
        { class: 'evolve-meta-grid' },
        element('span', {}, `提案状态：${proposal.status || '—'}`),
        element('span', {}, `发起人：${proposal.created_by || '—'}`),
        element('span', {}, `批准人：${proposal.approved_by || '尚未批准'}`),
        element('span', {}, `产物摘要 (mdn-jcs-v1)：${String(proposal.artifact_digest || canonicalizeArtifactJson(artifact)).slice(0, 16)}…`),
      ),
      resumeAlert,
      element('div', { class: 'evolve-grid-2' }, field('独立审阅人令牌（可选）', reviewerTokenInput), field('审阅 / 发布备注', commentInput)),
      element(
        'div',
        { class: 'evolve-action-bar', 'data-testid': 'evolve-proposal-actions' },
        approveBtn,
        rejectBtn,
        resumeBtn,
        applyBtn,
      ),
      perms.approveDisabledReason
        ? element('small', { class: 'subtle' }, `审批门禁提示：${perms.approveDisabledReason}`)
        : null,
      perms.applyDisabledReason
        ? element('small', { class: 'subtle' }, `发布门禁提示：${perms.applyDisabledReason}`)
        : null,
    );

    return element(
      'div',
      { class: 'evolve-page', 'data-testid': 'aip-evolve-proposal' },
      header,
      governanceBar,
      diffSection,
      metricsTable,
      perCaseSection,
      assessmentSection,
    );
  };

  const render = () => {
    if (!isCurrentPage()) return;
    ++viewGeneration;
    let viewNode;
    if (ui.view === 'new') viewNode = renderNewStepView();
    else if (ui.view === 'review') viewNode = renderReviewStepView();
    else if (ui.view === 'run') viewNode = renderRunGraphView();
    else if (ui.view === 'proposal') viewNode = renderProposalView();
    else viewNode = renderRunsListView();
    container.replaceChildren(viewNode);
  };

  if (await loadBootstrapData()) render();
}
