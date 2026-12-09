const ISO_DATETIME_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:Z|[+-]\d{2}:?\d{2})$/;

const STATUS_FIELD_RE =
  /(?:^|_)(status|state|stage|phase|health|severity|priority|outcome|verdict|syncmode|mode|approval)$/i;

const STATUS_MAP = {
  // Success
  done: { tone: 'success', label: '已完成' },
  completed: { tone: 'success', label: '已完成' },
  fulfilled: { tone: 'success', label: '已履约' },
  approved: { tone: 'success', label: '已批准' },
  healthy: { tone: 'success', label: '健康' },
  ok: { tone: 'success', label: '正常' },
  succeeded: { tone: 'success', label: '成功' },
  applied: { tone: 'success', label: '已可查' },
  merged: { tone: 'success', label: '已合并' },
  resolved: { tone: 'success', label: '已解决' },
  contacted: { tone: 'success', label: '已跟进' },
  closed: { tone: 'success', label: '已关闭' },
  enabled: { tone: 'success', label: '已启用' },
  matched: { tone: 'success', label: '已匹配' },

  // Info / Active
  active: { tone: 'info', label: '进行中' },
  open: { tone: 'info', label: '开放中' },
  in_progress: { tone: 'info', label: '处理中' },
  'in-progress': { tone: 'info', label: '处理中' },
  running: { tone: 'info', label: '运行中' },
  working: { tone: 'info', label: '执行中' },
  confirmed: { tone: 'info', label: '已确认' },
  submitted: { tone: 'info', label: '已提交' },
  scheduled: { tone: 'info', label: '已排程' },
  incremental: { tone: 'info', label: '增量同步' },
  full: { tone: 'info', label: '全量同步' },

  // Warning / Pending
  pending: { tone: 'warning', label: '待处理' },
  pending_approval: { tone: 'warning', label: '待审批' },
  'pending-approval': { tone: 'warning', label: '待审批' },
  todo: { tone: 'warning', label: '待办' },
  follow_up_due: { tone: 'warning', label: '待跟进' },
  'follow-up-due': { tone: 'warning', label: '待跟进' },
  proposed: { tone: 'warning', label: '待确认' },
  waiting: { tone: 'warning', label: '等待中' },
  'waiting-approval': { tone: 'warning', label: '待审批' },
  'waiting-proposal': { tone: 'warning', label: '等待提案' },
  'input-required': { tone: 'warning', label: '待补充' },
  degraded: { tone: 'warning', label: '降级' },
  partial: { tone: 'warning', label: '部分可查' },
  paused: { tone: 'warning', label: '已暂停' },
  high: { tone: 'warning', label: '高' },
  urgent: { tone: 'warning', label: '紧急' },
  medium: { tone: 'warning', label: '中' },

  // Danger / Failed
  failed: { tone: 'danger', label: '失败' },
  build_failed: { tone: 'danger', label: '构建失败' },
  rejected: { tone: 'danger', label: '已拒绝' },
  cancelled: { tone: 'danger', label: '已取消' },
  canceled: { tone: 'danger', label: '已取消' },
  aborted: { tone: 'danger', label: '已中止' },
  dropped: { tone: 'danger', label: '已放弃' },
  error: { tone: 'danger', label: '异常' },
  blocked: { tone: 'danger', label: '已阻塞' },
  overdue: { tone: 'danger', label: '已逾期' },
  critical: { tone: 'danger', label: '严重' },

  // Neutral
  archived: { tone: 'neutral', label: '已归档' },
  draft: { tone: 'neutral', label: '草稿' },
  inactive: { tone: 'neutral', label: '未启用' },
  manual: { tone: 'neutral', label: '手动' },
  unknown: { tone: 'neutral', label: '未知' },
  superseded: { tone: 'neutral', label: '已取代' },
  no_change: { tone: 'neutral', label: '无变更' },
  unavailable: { tone: 'neutral', label: '未确认' },
  low: { tone: 'neutral', label: '低' },
};

const SYNC_TONES = {
  applied: 'success',
  no_change: 'neutral',
  waiting: 'warning',
  partial: 'warning',
  failed: 'danger',
  build_failed: 'danger',
  aborted: 'danger',
  canceled: 'danger',
  superseded: 'neutral',
  unknown: 'neutral',
  unavailable: 'neutral',
};

const TITLE_KEYS = ['title', 'name', 'displayName', 'subject', 'customerName', 'label', 'summary'];

function pad2(n) {
  return String(n).padStart(2, '0');
}

export function isIsoTimestamp(value) {
  return typeof value === 'string' && ISO_DATETIME_RE.test(value.trim());
}

export function formatTimestamp(value) {
  if (!value) return '—';
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return String(value);
  return `${date.getFullYear()}-${pad2(date.getMonth() + 1)}-${pad2(date.getDate())} ${pad2(date.getHours())}:${pad2(date.getMinutes())}`;
}

export function renderTime(element, value) {
  if (!value) return element('span', { class: 'val-null' }, '—');
  const text = formatTimestamp(value);
  return element('time', { class: 'val-time', datetime: String(value), title: String(value) }, text);
}

export function isStatusField(key) {
  if (!key) return false;
  const normalized = String(key).replace(/([a-z])([A-Z])/g, '$1_$2').toLowerCase();
  return STATUS_FIELD_RE.test(normalized) || normalized.endsWith('_state') || normalized.endsWith('_status');
}

export function resolveStatusMeta(value, { key } = {}) {
  if (typeof value !== 'string') return null;
  const trimmed = value.trim();
  if (!trimmed || trimmed.length > 40) return null;
  const lower = trimmed.toLowerCase();
  if (Object.hasOwn(STATUS_MAP, lower)) {
    const entry = STATUS_MAP[lower];
    // Only auto-pill generic words like 'full'/'low'/'high'/'ok' when in a status-like column
    const genericKeys = new Set(['full', 'low', 'medium', 'high', 'ok', 'manual', 'open', 'closed']);
    if (genericKeys.has(lower) && key && !isStatusField(key)) return null;
    return { tone: entry.tone, label: entry.label, raw: trimmed };
  }
  if (key && isStatusField(key)) {
    return { tone: 'neutral', label: trimmed.replaceAll('_', ' '), raw: trimmed };
  }
  return null;
}

export function renderStatusPill(element, label, tone = 'neutral', rawTitle = '') {
  return element(
    'span',
    {
      class: `status-pill tone-${tone}`,
      ...(rawTitle && rawTitle !== label ? { title: rawTitle } : {}),
    },
    element('span', { class: 'status-dot', 'aria-hidden': 'true' }),
    label,
  );
}

export function renderSyncPill(element, state, label) {
  const tone = SYNC_TONES[state] ?? 'neutral';
  return renderStatusPill(element, label, tone);
}

export function extractObjectTitle(object, preferredKey) {
  if (!object?.properties || typeof object.properties !== 'object') return null;
  const props = object.properties;
  const keys = preferredKey ? [preferredKey, ...TITLE_KEYS] : TITLE_KEYS;
  for (const key of keys) {
    if (!key) continue;
    const val = props[key];
    if (typeof val === 'string' && val.trim() && val.trim() !== object.ref?.id) {
      return { key, text: val.trim() };
    }
  }
  return null;
}

export function renderObjectIdentity(element, button, object, onInspect, { preferredKey, primaryText } = {}) {
  const titleInfo = primaryText ? { text: primaryText, key: preferredKey } : extractObjectTitle(object, preferredKey);
  const idBtn = button(object.ref.id, () => onInspect(object.ref), 'obj-id-btn');
  idBtn.type = 'button';
  idBtn.addEventListener('click', (event) => event.stopPropagation());
  if (titleInfo && titleInfo.text !== object.ref.id) {
    return element(
      'div',
      { class: 'obj-cell' },
      element('span', { class: 'obj-title' }, titleInfo.text),
      idBtn,
    );
  }
  return element('div', { class: 'obj-cell obj-cell-id-only' }, idBtn);
}

export function formatCellValue(element, value, { key, rawStatus = false } = {}) {
  if (value === null || value === undefined || value === '') {
    return element('span', { class: 'val-null' }, '—');
  }
  if (typeof value === 'boolean') {
    return renderStatusPill(element, value ? '是' : '否', value ? 'success' : 'neutral', String(value));
  }
  if (typeof value === 'number') {
    return element('span', { class: 'val-num' }, Number.isInteger(value) ? value.toLocaleString('zh-CN') : value.toLocaleString('zh-CN', { maximumFractionDigits: 4 }));
  }
  if (typeof value === 'string') {
    if (isIsoTimestamp(value)) {
      return renderTime(element, value);
    }
    if (!rawStatus) {
      const status = resolveStatusMeta(value, { key });
      if (status) {
        return renderStatusPill(element, status.label, status.tone, status.raw);
      }
    }
    return value;
  }
  if (Array.isArray(value)) {
    if (!value.length) return element('span', { class: 'val-null' }, '—');
    const allPrimitive = value.every((item) => item == null || ['string', 'number', 'boolean'].includes(typeof item));
    if (allPrimitive && value.length <= 4) {
      return element(
        'span',
        { class: 'val-chips' },
        value.map((item) => element('span', { class: 'val-chip' }, item == null ? '—' : String(item))),
      );
    }
    let serialized = '';
    try {
      serialized = JSON.stringify(value) ?? '';
    } catch {
      serialized = String(value);
    }
    return element('span', { class: 'val-chip', title: serialized }, `${value.length} 项`);
  }
  if (typeof value === 'object') {
    if (typeof value.type === 'string' && typeof value.id === 'string' && Object.keys(value).length <= 3) {
      return element('span', { class: 'val-ref', title: `${value.type}:${value.id}` }, `${value.type} · ${value.id}`);
    }
    let serialized = '';
    try {
      serialized = JSON.stringify(value) ?? '';
    } catch {
      serialized = String(value);
    }
    const preview = serialized.length > 64 ? `${serialized.slice(0, 61)}…` : serialized;
    return element('code', { class: 'val-json', title: serialized }, preview);
  }
  return String(value);
}
