import { autoMatchColumns } from './import-wizard.js';

export const MAX_TEXT_ATTACHMENT_BYTES = 256 * 1024;
const DRAWER_WIDTH_STORAGE_KEY = 'foundry_workbench_aifde_width';
const DRAWER_DEFAULT_WIDTH = 408;
const DRAWER_MIN_WIDTH = 320;
const DRAWER_MAX_WIDTH = 640;

const STRUCTURED_EXTENSIONS = new Set(['csv', 'tsv', 'jsonl', 'ndjson']);
const TEXT_EXTENSIONS = new Set(['md', 'markdown', 'txt', 'yaml', 'yml', 'sql']);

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
  organizations: '组织与协作',
};

const PROPOSAL_STATUS_META = {
  draft: { label: '草稿', tone: 'neutral' },
  awaiting_human_approval: { label: '待人工审批', tone: 'warning' },
  approved: { label: '已批准', tone: 'success' },
  rejected: { label: '已驳回', tone: 'danger' },
  continued: { label: '已继续执行', tone: 'info' },
  completed: { label: '已完成', tone: 'success' },
  cancelled: { label: '已取消', tone: 'neutral' },
  blocked: { label: '门禁阻塞', tone: 'danger' },
  failed: { label: '执行失败', tone: 'danger' },
};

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
    lastError,
    chips,
  };
}

export function formatContextPromptPrefix(liveContext, dismissedIds, attachments) {
  const lines = [];
  const activeChips = (liveContext?.chips ?? []).filter((c) => !dismissedIds?.has(c.id));
  if (activeChips.length) {
    lines.push('[Workbench 实时上下文]');
    for (const chip of activeChips) {
      lines.push(`- ${chip.label}`);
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
          lines.push(`  样本行(前2行): ${JSON.stringify(att.sampleRows.slice(0, 2)).slice(0, 800)}`);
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

function extractAssistantReplyFromEvents(events, afterSeq = -1) {
  if (!Array.isArray(events)) return null;
  const relevant = events.filter((e) => (e?.seq ?? 0) > afterSeq);
  for (let i = relevant.length - 1; i >= 0; i--) {
    const ev = relevant[i];
    const type = String(ev?.event_type ?? ev?.type ?? '');
    if (
      type === 'assistant.message' ||
      type === 'agent.message' ||
      type === 'session.assistant_message' ||
      type === 'message.assistant'
    ) {
      const payload = ev?.payload ?? ev;
      const text = payload?.message ?? payload?.content ?? payload?.text;
      if (typeof text === 'string' && text.trim()) {
        return { text: text.trim(), seq: ev?.seq ?? afterSeq };
      }
    }
  }
  return null;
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
  } = ctx;

  const drawerState = {
    open: false,
    tab: 'chat', // 'chat' | 'proposals' | 'actions'
    width: Math.max(
      DRAWER_MIN_WIDTH,
      Math.min(DRAWER_MAX_WIDTH, Number(sessionStorage.getItem(DRAWER_WIDTH_STORAGE_KEY)) || DRAWER_DEFAULT_WIDTH),
    ),
    status: {
      configured: false,
      healthy: false,
      mode: 'local_foundry_only',
      providersCount: undefined,
      capabilities: ['local_impact_analysis', 'local_pipeline_preview', 'local_upload_staging', 'local_context_assist'],
      defaults: { mcpServerId: null, projectId: null, agentId: null },
    },
    statusLoading: false,
    dismissedContextIds: new Set(),
    attachments: [], // [{ id, kind: 'structured'|'text', filename, size, stagedUpload?, columns?, rowCount?, sampleRows?, text?, lineCount? }]
    uploading: false,
    dragDepth: 0,
    // Chat state
    sessionId: null,
    lastEventSeq: -1,
    messages: [],
    sending: false,
    composerText: '',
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
  };

  let mounted = false;
  let toggleBtn = null;
  let toggleDot = null;
  let drawerEl = null;
  let dropOverlay = null;
  let fileInput = null;
  let headerStatusEl = null;
  let contextChipsEl = null;
  let tabButtons = {};
  let bodyEl = null;
  let attachmentsEl = null;
  let composerEl = null;
  let composerWrapEl = null;

  const isMac = /Mac|iPhone|iPad|iPod/i.test(navigator.platform ?? navigator.userAgent ?? '');

  const getLiveContext = () => buildLiveContextSnapshot(state, currentType, titleOf);

  const applyWidth = (px) => {
    const clamped = Math.max(DRAWER_MIN_WIDTH, Math.min(DRAWER_MAX_WIDTH, Math.round(px)));
    drawerState.width = clamped;
    sessionStorage.setItem(DRAWER_WIDTH_STORAGE_KEY, String(clamped));
    document.documentElement.style.setProperty('--aifde-width', `${clamped}px`);
  };

  const syncToggleVisual = () => {
    if (!toggleBtn || !toggleDot) return;
    toggleBtn.hidden = !state.token;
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
    const workspace = document.querySelector('.workspace');
    if (workspace) {
      workspace.classList.toggle('ai-fde-open', drawerState.open && Boolean(state.token));
    }
    if (drawerEl) {
      drawerEl.hidden = !drawerState.open || !state.token;
    }
    syncToggleVisual();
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
      role: msg.role, // 'user' | 'assistant' | 'system'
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
                    renderAttachments();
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
                '让 AI FDE 分析并起草导入/变更方案',
                () => draftPlanFromAttachment(att),
                'primary aifde-btn-sm',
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
    const token = state.token;
    const response = await fetch(`/ontology/pipeline-uploads?${params.toString()}`, {
      method: 'POST',
      headers: {
        ...(token ? { Authorization: 'Bearer ' + token } : {}),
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
        handleAuthExpired?.(token);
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
    if (!state.token) {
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
            drawerState.attachments.push({
              id: `att-${staged.uploadId ?? Date.now()}`,
              kind: 'structured',
              filename: staged.filename ?? file.name,
              format: staged.format ?? fileExtension(file.name),
              size: staged.bytes ?? file.size,
              rowCount: staged.rowCount ?? 0,
              columns: staged.schema?.columns ?? [],
              sampleRows: staged.sampleRows ?? [],
              stagedUpload: staged,
            });
            notice(`已暂存数据文件「${file.name}」（${staged.rowCount ?? 0} 行）。`);
          } catch (uploadError) {
            // If a .json file is a schema/spec document rather than tabular rows, gracefully attach as bounded UTF-8 text.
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
    }
  };

  const refreshStatus = async () => {
    if (!state.token) return;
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

  const refreshProposals = async () => {
    if (!state.token) return;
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
      const qs = drawerState.proposalFilterStatus
        ? `?status=${encodeURIComponent(drawerState.proposalFilterStatus)}`
        : '';
      const list = await request(`/workbench/aifde/proposals${qs}`);
      drawerState.proposals = Array.isArray(list) ? list : Array.isArray(list?.items) ? list.items : [];
    } catch (error) {
      drawerState.proposalsError = error.message || '读取 FDE 提案失败';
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

  const submitDraftProposal = async ({ title, goal, mcpServerId, attachments = drawerState.attachments } = {}) => {
    const live = getLiveContext();
    const finalTitle = (title ?? drawerState.draftTitle).trim() || `${live.ontology ?? 'Ontology'} 变更与导入提案`;
    const finalGoal = (goal ?? drawerState.draftGoal).trim() || '基于当前工作台上下文与附加样本生成只读 FDE 变更方案。';
    const finalMcpServerId = (mcpServerId ?? drawerState.draftMcpServerId ?? drawerState.status.defaults?.mcpServerId ?? '').trim();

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
      ...(finalMcpServerId ? { mcp_server_id: finalMcpServerId } : {}),
      ...(drawerState.status.defaults?.projectId ? { project_id: drawerState.status.defaults.projectId } : {}),
      ...(live.release ? { ontology_release: live.release } : {}),
      changed_properties: changedProperties,
      source_fields: sourceFields,
      input_samples: inputSamples,
      generated_changes: {
        summary: `围绕 ${live.objectType ?? live.ontology ?? '当前本体'} 与 ${attachments.length} 份附件生成的只读草案`,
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
      notice(`已生成只读 FDE 提案「${created?.title ?? finalTitle}」。`);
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
      ['关联 RID', impacted.rids?.length ?? report?.affectedRids?.length ?? 0],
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
    // Score every data source by auto-matched column coverage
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
          label: '一键带入数据导入向导',
          primary: true,
          onClick: async () => {
            if (openImportWizardWithUpload) {
              await openImportWizardWithUpload(structured.stagedUpload);
            }
          },
        },
        ...(drawerState.status.configured && drawerState.status.healthy
          ? [
              {
                label: '提交 AI FDE 导入提案',
                onClick: async () => {
                  setTab('proposals');
                  await submitDraftProposal({
                    title: `导入 ${structured.filename} 至 ${best.ds.apiName}`,
                    goal: `将暂存数据文件 ${structured.filename}（${structured.rowCount} 行）映射为 ${best.ds.apiName} / ${best.ds.objectType} 的 D1 管道草案。`,
                    attachments: [structured],
                  });
                },
              },
            ]
          : []),
      ],
    });
  };

  const runLocalAlertsTriage = async () => {
    const safeList = async (name, input = {}) => {
      try {
        const res = await service(name, input);
        return Array.isArray(res?.items) ? res.items : [];
      } catch {
        return [];
      }
    };
    const [connections, pipelines, builds] = await Promise.all([
      safeList('list_data_connections'),
      safeList('list_pipelines'),
      safeList('list_pipeline_builds', { limit: 20 }),
    ]);
    const failedBuilds = builds.filter((b) => b.status === 'failed' || (b.quarantinedCount ?? 0) > 0);
    let pendingProposalsCount = 0;
    if (drawerState.status.configured && drawerState.status.healthy) {
      try {
        const props = await request('/workbench/aifde/proposals?status=awaiting_human_approval');
        pendingProposalsCount = Array.isArray(props) ? props.length : 0;
      } catch {
        // ignore best-effort proposal count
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
      ? `需关注构建：${failedBuilds.slice(0, 3).map((b) => `${b.pipelineName ?? b.pipelineId} (${b.status}, 隔离 ${b.quarantinedCount ?? 0} 行)`).join('；')}`
      : '当前数据管道构建状态健康，未发现阻塞性告警。';
    pushMessage({
      role: 'assistant',
      meta: `告警巡检 · ${state.ontology}`,
      text: `已完成当前本体只读巡检：${summaryParts.join(' · ')}。`,
      details: detail,
      actions: [
        ...(failedBuilds.length ? [{ label: '前往数据管道排查', onClick: () => navigate?.('pipelines') }] : []),
        ...(pendingProposalsCount > 0 ? [{ label: '查看待审批提案', primary: true, onClick: () => setTab('proposals') }] : []),
      ],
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
    if (!state.token) {
      notice('请先连接账户后再与 AI FDE 协作。', true);
      return;
    }
    const activeAttachments = attachmentsOverride ?? drawerState.attachments;
    const live = getLiveContext();
    const contextPrefix = formatContextPromptPrefix(live, drawerState.dismissedContextIds, activeAttachments);
    const composedMessage = contextPrefix ? `${contextPrefix}\n\n[用户指令]\n${text}` : text;

    drawerState.composerText = '';
    if (composerEl) composerEl.value = '';
    drawerState.sending = true;
    pushMessage({ role: 'user', text });
    renderComposerState();

    try {
      if (drawerState.status.configured && drawerState.status.healthy) {
        if (!drawerState.sessionId) {
          const createdSession = await request('/workbench/aifde/sessions', {
            title: `Foundry Workbench · ${live.ontology ?? 'Ontology'}`,
            ...(drawerState.status.defaults?.agentId ? { agent_id: drawerState.status.defaults.agentId } : {}),
            message: composedMessage,
          });
          drawerState.sessionId = createdSession?.id ?? createdSession?.session_id ?? null;
          const inlineReply =
            createdSession?.reply ??
            createdSession?.assistant_message ??
            createdSession?.message_reply;
          if (typeof inlineReply === 'string' && inlineReply.trim()) {
            pushMessage({
              role: 'assistant',
              meta: `MDN-Agents 会话 · ${String(drawerState.sessionId ?? '').slice(0, 8)}`,
              text: inlineReply.trim(),
            });
          } else if (drawerState.sessionId) {
            // Try reading events once immediately for synchronous/fast worker replies
            let replyText = null;
            try {
              const events = await request(`/workbench/aifde/sessions/${encodeURIComponent(drawerState.sessionId)}/events`);
              const found = extractAssistantReplyFromEvents(events, drawerState.lastEventSeq);
              if (found) {
                drawerState.lastEventSeq = found.seq;
                replyText = found.text;
              }
            } catch {
              // ignore event poll failure
            }
            pushMessage({
              role: 'assistant',
              meta: `MDN-Agents 受治理会话 · ${String(drawerState.sessionId).slice(0, 8)}`,
              text: replyText ?? '已通过 MDN-Agents 创建受治理会话并提交上下文。如需生成可审计的四眼变更方案，可点击下方「生成只读提案」。',
              actions: [
                {
                  label: '生成只读 FDE 提案',
                  primary: true,
                  onClick: async () => {
                    setTab('proposals');
                    await submitDraftProposal({ title: text.slice(0, 64), goal: text, attachments: activeAttachments });
                  },
                },
              ],
            });
          }
        } else {
          const msgRes = await request(
            `/workbench/aifde/sessions/${encodeURIComponent(drawerState.sessionId)}/messages`,
            {
              message: composedMessage,
              context: {
                ontology: live.ontology,
                page: live.page,
                objectType: live.objectType,
                selectedObjectRef: live.selectedObjectRef,
              },
              attachments: activeAttachments.map((a) => ({
                kind: a.kind,
                filename: a.filename,
                uploadPath: a.stagedUpload?.path,
                rowCount: a.rowCount,
              })),
            },
          );
          let replyText =
            (typeof msgRes?.reply === 'string' && msgRes.reply.trim()) ||
            (typeof msgRes?.assistant_message === 'string' && msgRes.assistant_message.trim()) ||
            null;
          if (!replyText) {
            try {
              const events = await request(`/workbench/aifde/sessions/${encodeURIComponent(drawerState.sessionId)}/events`);
              const found = extractAssistantReplyFromEvents(events, drawerState.lastEventSeq);
              if (found) {
                drawerState.lastEventSeq = found.seq;
                replyText = found.text;
              }
            } catch {
              // best-effort poll
            }
          }
          pushMessage({
            role: 'assistant',
            meta: `MDN-Agents 受治理会话 · ${String(drawerState.sessionId).slice(0, 8)}`,
            text: replyText ?? '消息已提交至 MDN-Agents 受治理会话。',
          });
        }
      } else {
        // Deterministic local Foundry read-only assistant (strictly zero embedded LLM!)
        const lowered = text.toLowerCase();
        if (lowered.includes('影响') || lowered.includes('impact')) {
          await runLocalImpactAnalysis();
        } else if (lowered.includes('导入') || lowered.includes('映射') || lowered.includes('管道') || activeAttachments.some((a) => a.kind === 'structured')) {
          await runLocalPipelineMappingAssist();
        } else if (lowered.includes('告警') || lowered.includes('排查') || lowered.includes('错误') || lowered.includes('隔离')) {
          await runLocalAlertsTriage();
        } else {
          const objectTypesCount = state.model?.objectTypes?.length ?? 0;
          const linkTypesCount = state.model?.linkTypes?.length ?? 0;
          const dsCount = state.model?.dataSources?.length ?? 0;
          pushMessage({
            role: 'assistant',
            meta: '本地 Foundry 只读辅助（未配置 MDN-Agents）',
            text: `当前处于本地 Foundry 辅助模式（遵循单一 AIP 治理，未内嵌直连大模型）。本体「${live.ontology ?? '未加载'}」包含 ${objectTypesCount} 个对象类型、${linkTypesCount} 个关系类型与 ${dsCount} 个数据源；当前位于「${live.pageLabel}」${live.objectType ? `（类型：${live.objectType}）` : ''}。`,
            details: activeAttachments.length
              ? `已捕获 ${activeAttachments.length} 份附件上下文，可直接执行本地只读分析或一键导入。`
              : '可点击下方快速动作执行真实只读影响分析、管道映射草案或告警巡检。',
            actions: [
              { label: '分析当前类型影响', primary: true, onClick: () => runLocalImpactAnalysis() },
              { label: '排查待处理告警', onClick: () => runLocalAlertsTriage() },
            ],
          });
        }
      }
    } catch (error) {
      pushMessage({
        role: 'system',
        text: `请求失败：${error.message || '未知错误'}`,
      });
    } finally {
      drawerState.sending = false;
      renderComposerState();
    }
  };

  const renderComposerState = () => {
    if (!composerWrapEl) return;
    composerWrapEl.hidden = drawerState.tab !== 'chat';
    const sendBtn = composerWrapEl.querySelector('.aifde-send-btn');
    if (sendBtn) sendBtn.disabled = drawerState.sending;
  };

  const renderChatTab = () => {
    const items = [];
    if (!drawerState.messages.length) {
      items.push(
        element(
          'div',
          { class: 'aifde-welcome-card' },
          element('strong', {}, 'AI FDE 受治理协作工作区'),
          element(
            'p',
            {},
            drawerState.status.configured && drawerState.status.healthy
              ? '已通过同源网关联通 MDN-Agents。可直接对话分析当前画布、拖入 CSV/JSON/文档，或一键生成受四眼审批保护的 FDE 变更提案。'
              : '当前运行在本地 Foundry 辅助模式（未配置 FOUNDRY_AIFDE_URL）。支持拖入文件自动暂存探查、执行只读变更影响分析、生成 D1 导入映射并一键进入导入向导。',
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
                msg.actions.map((act) =>
                  button(act.label, () => act.onClick(), act.primary ? 'primary aifde-btn-sm' : 'aifde-btn-sm'),
                ),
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
          button(
            drawerState.draftSubmitting ? '提交中…' : '生成只读提案',
            () => submitDraftProposal(),
            'primary aifde-btn-sm',
          ),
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

    const listNodes = [];
    if (drawerState.proposalsLoading) {
      listNodes.push(element('div', { class: 'subtle aifde-loading' }, '正在加载 FDE 提案列表…'));
    } else if (drawerState.proposalsError) {
      listNodes.push(element('div', { class: 'error' }, drawerState.proposalsError));
    } else if (!drawerState.proposals.length) {
      listNodes.push(empty('当前筛选条件下暂无 FDE 提案，可点击上方「新建只读提案」起草。'));
    } else {
      for (const p of drawerState.proposals) {
        const pid = p.id ?? p.proposal_id;
        const st = formatProposalStatus(p.status);
        const targets = extractMatchedTargets(p);
        const blockers = Array.isArray(p.blocking_reasons) ? p.blocking_reasons : [];
        const canApprove = p.viewer_can_approve === true;
        const blockReason = p.viewer_approval_block_reason;
        const reviewerVal = drawerState.reviewerTokenByProposal.get(pid) ?? '';
        const commentVal = drawerState.reviewCommentByProposal.get(pid) ?? '';
        const isSelected = drawerState.selectedProposalId === pid;
        const detail = isSelected ? drawerState.selectedProposalDetail : null;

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
        // Disable approve if viewer_can_approve is explicitly false and no independent reviewer token was supplied yet.
        const syncApproveDisabled = () => {
          const hasExplicitReviewer = Boolean((drawerState.reviewerTokenByProposal.get(pid) ?? '').trim());
          approveBtn.disabled =
            drawerState.actionBusyId !== null ||
            p.status !== 'awaiting_human_approval' ||
            (p.viewer_can_approve === false && !hasExplicitReviewer);
        };
        reviewerInput.addEventListener('input', syncApproveDisabled);
        syncApproveDisabled();

        listNodes.push(
          element(
            'article',
            { class: `aifde-proposal-card ${isSelected ? 'selected' : ''}`, 'data-proposal-id': pid },
            element(
              'div',
              { class: 'aifde-proposal-head' },
              element('strong', { class: 'aifde-proposal-title' }, p.title || pid),
              element('span', { class: `aifde-badge ${st.tone}` }, st.label),
            ),
            element(
              'div',
              { class: 'aifde-proposal-meta subtle' },
              `发起人: ${p.created_by ?? '—'}`,
              p.viewer_subject_id ? ` · 当前视角: ${p.viewer_subject_id}` : '',
              blockers.length ? ` · 阻塞项 ${blockers.length}` : '',
            ),
            p.goal && element('div', { class: 'aifde-proposal-goal' }, p.goal),
            targets.length > 0 &&
              element(
                'div',
                { class: 'aifde-target-chips' },
                targets.slice(0, 6).map((t) =>
                  element(
                    'span',
                    { class: 'aifde-target-chip' },
                    typeof t === 'string' ? t : `${t.target_kind ?? t.kind ?? 'target'}:${t.target_name ?? t.name ?? t.target_id ?? ''}`,
                  ),
                ),
              ),
            element('div', { class: 'aifde-proposal-changes subtle' }, `变更摘要：${summarizeGeneratedChanges(p.generated_changes)}`),
            p.status === 'awaiting_human_approval' &&
              element(
                'div',
                { class: `aifde-four-eyes ${canApprove ? 'allowed' : 'blocked'}` },
                element('strong', {}, canApprove ? '四眼校验通过：当前身份可审阅' : '四眼审批保护：禁止发起人自审'),
                blockReason && element('span', {}, blockReason),
              ),
            (p.status === 'awaiting_human_approval' || p.status === 'approved') &&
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
                    button('继续执行', () => submitProposalAction(pid, 'continue'), 'primary aifde-btn-sm'),
                  button('取消提案', () => submitProposalAction(pid, 'cancel'), 'aifde-btn-sm'),
                  button('审计详情', () => inspectProposalDetail(pid), 'ghost aifde-btn-sm'),
                ),
              ),
            p.status !== 'awaiting_human_approval' &&
              p.status !== 'approved' &&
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
                  : detail?.audit_history?.length
                    ? element(
                        'div',
                        { class: 'aifde-audit-list' },
                        element('div', { class: 'aifde-audit-heading' }, `审计历史 (${detail.audit_history.length})`),
                        ...detail.audit_history.slice(-5).map((entry) =>
                          element(
                            'div',
                            { class: 'aifde-audit-row' },
                            element('span', { class: 'code' }, entry.action),
                            element('span', { class: 'subtle' }, entry.actor_type ?? ''),
                          ),
                        ),
                      )
                    : element('span', { class: 'subtle' }, '暂无额外审计记录。'),
              ),
          ),
        );
      }
    }

    return element('div', { class: 'aifde-proposals-pane' }, toolbar, draftCard, ...listNodes);
  };

  const renderActionsTab = () => {
    const live = getLiveContext();
    const cards = [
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

    return element(
      'div',
      { class: 'aifde-actions-pane' },
      ...cards.map((card) =>
        element(
          'button',
          {
            type: 'button',
            class: 'aifde-action-card',
            onclick: () => Promise.resolve(card.run()).catch((err) => notice(err.message, true)),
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
    if (drawerState.tab === 'chat') {
      bodyEl.replaceChildren(renderChatTab());
    } else if (drawerState.tab === 'proposals') {
      bodyEl.replaceChildren(renderProposalsTab());
    } else {
      bodyEl.replaceChildren(renderActionsTab());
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

  const setOpen = (nextOpen) => {
    if (!state.token && nextOpen) return;
    drawerState.open = Boolean(nextOpen);
    syncOpenClass();
    if (drawerState.open) {
      renderContextBar();
      renderAttachments();
      renderBody();
      refreshStatus();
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
        hidden: !state.token,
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

    // 2. Hidden file input for file picker button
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
            onclick: () => refreshStatus(),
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
      placeholder: '向 AI FDE 提问、粘贴文档，或将 CSV/JSON/MD 拖入抽屉…',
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

    // Global keyboard shortcuts: Cmd+K / Ctrl+K toggles drawer; Esc collapses drawer when no dialog is open
    window.addEventListener('keydown', (e) => {
      if (!state.token) return;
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
    refreshStatus,
    notifyContextChange: () => {
      syncOpenClass();
      if (drawerState.open) {
        renderContextBar();
        if (drawerState.tab === 'actions') renderBody();
      }
    },
    onConnected: () => {
      syncToggleVisual();
      refreshStatus();
      renderContextBar();
    },
    onDisconnected: () => {
      drawerState.open = false;
      drawerState.sessionId = null;
      drawerState.lastEventSeq = -1;
      drawerState.attachments = [];
      drawerState.proposals = [];
      drawerState.selectedProposalId = null;
      drawerState.selectedProposalDetail = null;
      syncOpenClass();
    },
  };
}
