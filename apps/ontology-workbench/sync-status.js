import { formatHumanTimestamp, toExactUtcIso } from './format.js';

const labels = {
  unknown: '暂无可确认的同步记录',
  waiting: '等待索引',
  applied: '已可查',
  failed: '索引失败',
  aborted: '构建已中止',
  build_failed: '构建失败',
  canceled: '索引已取消',
  superseded: '已由更新批次取代',
  partial: '部分可查',
  no_change: '无索引变更',
  unavailable: '可查状态未确认',
};

export function syncStateLabel(state) {
  return labels[state] ?? labels.unavailable;
}

export function syncTime(element, value) {
  if (!value) return '—';
  const utc = toExactUtcIso(value) || value;
  return element('time', { class: 'val-time col-nowrap', datetime: utc, title: utc }, formatHumanTimestamp(value));
}
