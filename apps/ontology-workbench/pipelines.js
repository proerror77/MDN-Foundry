import { syncStateLabel, syncTime } from './sync-status.js';
import { openFdeImportWizard, openNewConnectionModal } from './import-wizard.js';
import { renderPipelineBuilder } from './pipeline-builder.js';
import {
  renderDigestChip,
  renderHumanTime,
  renderOverflowMenu,
  renderStatusPill,
  renderSyncPill,
} from './format.js';

export async function loadDraftIntoPipelineBuilder(container, ctx, draftSpec, previewResult = null, stagedInputs = null) {
  return renderPipelines(container, ctx, {
    mode: 'builder',
    createNew: true,
    initialDraft: draftSpec,
    initialPreviewResult: previewResult,
    initialStagedInputs: stagedInputs,
  });
}

export async function renderPipelines(container, ctx, viewState = {}) {
  const { element, field, button, heading, surface, table, empty, notice, modal, select, service, state } = ctx;
  if (container._pbActiveInstance) {
    container._pbActiveInstance.destroy();
    container._pbActiveInstance = null;
  }

  const safeList = async (op, args = {}) => {
    try {
      const res = await service(op, args);
      return { items: res.items ?? [], error: null };
    } catch (error) {
      return { items: [], error: error.message };
    }
  };

  const [connRes, snapRes, pipeRes, buildRes, schedRes] = await Promise.all([
    safeList('list_data_connections'),
    safeList('list_input_snapshots'),
    safeList('list_pipelines'),
    safeList('list_pipeline_builds', { limit: 30 }),
    safeList('list_pipeline_sync_schedules'),
  ]);

  const scheduleByPipeline = new Map(schedRes.items.map((s) => [s.pipelineId, s]));
  const scopeBanner = state.organization ? `当前作用域：org:${state.organization}` : '当前作用域：个人私有空间';

  const buildLabels = {
    running: { label: '构建中', tone: 'info' },
    succeeded: { label: '构建成功', tone: 'success' },
    aborted: { label: '构建已中止', tone: 'danger' },
    failed: { label: '构建失败', tone: 'danger' },
  };

  const enabledSchedules = schedRes.items.filter((s) => s.enabled).length;
  const totalQuarantined = buildRes.items.reduce((acc, b) => acc + (Number(b.quarantinedRows) || 0), 0);

  const retryFailedIndex = async (id) => {
    await service('retry_index', { id });
    notice('已重新排队，等待索引。');
    await renderPipelines(container, ctx);
  };

  const buildActions = (build) => {
    const buttons = [];
    const failed = build.visibility?.retryableTransactionIds ?? [];
    for (const id of failed) {
      buttons.push(button(failed.length === 1 ? '重试索引' : '重试索引 ' + String(id ?? '').slice(0, 8), () => retryFailedIndex(id)));
    }
    if (build.quarantinedRows > 0)
      buttons.push(
        button(`处理隔离行 (${build.quarantinedRows})`, () => openQuarantineModal(build), 'primary'),
      );
    return buttons.length ? element('div', { class: 'actions-row' }, buttons) : element('span', { class: 'val-null' }, '—');
  };

  const openQuarantineModal = async (build) => {
    const res = await service('list_quarantined_rows', { buildId: build.id });
    const rows = res.items ?? [];
    const openReplayEditor = (qRow) => {
      const patchArea = element('textarea', {
        rows: '8',
        value: JSON.stringify(qRow.rawRow ?? {}, null, 2),
      });
      patchArea.value = JSON.stringify(qRow.rawRow ?? {}, null, 2);
      const noteInput = element('input', { placeholder: '修补说明（例如：补齐缺失字段）' });
      modal(
        `修补并重放隔离行 · ${qRow.rowLocator}`,
        element(
          'div',
          {},
          element('p', { class: 'subtle' }, `原因：${qRow.reasonCode} — ${qRow.reasonDetail}`),
          field('修补后的行字段（JSON 对象）', patchArea),
          field('处理说明', noteInput),
          button(
            '执行单行重放',
            async () => {
              const patch = JSON.parse(patchArea.value);
              const replayed = await service('replay_quarantined_rows', {
                quarantinedRowIds: [qRow.id],
                patches: { [qRow.id]: patch },
                ...(noteInput.value.trim() ? { resolutionNote: noteInput.value.trim() } : {}),
              });
              notice(`重放完成：写出 ${replayed.emittedRows} 行，剩余隔离 ${replayed.quarantinedRows} 行。`);
              document.querySelector('#editor')?.close();
              await renderPipelines(container, ctx);
            },
            'primary',
          ),
        ),
      );
    };
    modal(
      `隔离行检查 · 构建 ${String(build?.id ?? '').slice(0, 8)}`,
      element(
        'div',
        {},
        rows.length
          ? table(
              ['行定位', '状态', '错误码', '详情', '操作'],
              rows.map((r) => [
                element('span', { class: 'code' }, r.rowLocator),
                renderStatusPill(element, r.state === 'open' ? '待处理' : '已解决', r.state === 'open' ? 'warning' : 'success', r.state),
                element('span', { class: 'code' }, r.reasonCode),
                r.reasonDetail,
                r.state === 'open' ? button('修补并重放', () => openReplayEditor(r), 'primary') : (r.resolutionNote ?? '已处理'),
              ]),
            )
          : empty('该次构建没有隔离行。'),
      ),
    );
  };

  const openScheduleModal = (pipe) => {
    const existing = scheduleByPipeline.get(pipe.id);
    const intervalInput = element('input', { type: 'number', min: '10', value: String(existing?.intervalSeconds ?? 300) });
    const modeSelect = select([['incremental', 'incremental（增量水位）'], ['full', 'full（全量）']], existing?.mode ?? 'incremental');
    modal(
      `自动同步排程 · ${pipe.name}@${pipe.version}`,
      element(
        'div',
        {},
        field('间隔秒数（>= 10）', intervalInput),
        field('同步模式', modeSelect),
        button(
          '保存并启用排程',
          async () => {
            await service('configure_pipeline_sync_schedule', {
              pipelineId: pipe.id,
              intervalSeconds: Number(intervalInput.value),
              mode: modeSelect.value,
              enabled: true,
              startImmediately: false,
            });
            document.querySelector('#editor')?.close();
            notice('自动同步排程已保存。');
            await renderPipelines(container, ctx);
          },
          'primary',
        ),
      ),
    );
  };

  const openRunModal = (pipe) => {
    const inputsJson = Object.fromEntries(
      (pipe.definition?.inputs ?? []).map((inp) => {
        const latest = snapRes.items.find((s) => s.connectionName === inp.connectionName);
        return [inp.alias, latest?.id ?? ''];
      }),
    );
    const snapArea = element('textarea', { rows: '5' });
    snapArea.value = JSON.stringify(inputsJson, null, 2);
    const modeSelect = select([['full', 'full'], ['incremental', 'incremental']], 'full');
    modal(
      `运行管道 · ${pipe.name}@${pipe.version}`,
      element(
        'div',
        {},
        field('输入快照映射（alias -> snapshotId）', snapArea),
        field('运行模式', modeSelect),
        button(
          '立即运行',
          async () => {
            const build = await service('run_pipeline', {
              pipelineId: pipe.id,
              inputSnapshots: JSON.parse(snapArea.value),
              mode: modeSelect.value,
            });
            document.querySelector('#editor')?.close();
            notice(`${buildLabels[build.state]?.label ?? build.state}，写出 ${build.emittedRows} 行，隔离 ${build.quarantinedRows} 行。`);
            await renderPipelines(container, ctx);
          },
          'primary',
        ),
      ),
    );
  };

  const openLineageModal = () => {
    const objectTypes = (state.model?.objectTypes ?? []).map((t) => t.apiName);
    const typeSelect = select(objectTypes.length ? objectTypes : ['Object'], objectTypes[0] ?? 'Object');
    const firstModelType = state.model?.objectTypes?.[0];
    const firstProp = Object.keys(firstModelType?.properties ?? {}).find((k) => k !== firstModelType?.primaryKey);
    const propInput = element('input', {
      placeholder: firstProp ? `属性名，例如：${firstProp}` : '输入要追溯的属性名称',
    });
    const out = element('div', { class: 'section' });
    modal(
      '属性血缘追溯（Lineage）',
      element(
        'div',
        {},
        field('对象类型', typeSelect),
        field('属性名称', propInput),
        button(
          '查询血缘',
          async () => {
            const res = await service('trace_property_lineage', {
              objectType: typeSelect.value,
              property: propInput.value.trim(),
            });
            const edges = res.edges ?? [];
            out.replaceChildren(
              edges.length
                ? table(
                    ['来源类型', '来源字段', '目标类型', '目标字段', '版本'],
                    edges.map((e) => [e.sourceKind, e.sourceRef, e.targetKind, e.targetRef, e.transformVersion]),
                  )
                : empty('未找到该属性的上游管道血缘边。'),
            );
          },
          'primary',
        ),
        out,
      ),
    );
  };

  const unavailableBanner = [connRes, snapRes, pipeRes, buildRes].map((r) => r.error).find(Boolean);

  const sectionHeader = (title, count) =>
    element('div', { class: 'section-header' }, element('h2', {}, title, element('span', { class: 'badge' }, String(count))));

  const activeMode = viewState.mode === 'builder' ? 'builder' : 'overview';
  const switchToOverview = () => renderPipelines(container, ctx, { mode: 'overview' });
  const switchToBuilder = (opts = {}) =>
    renderPipelines(container, ctx, {
      mode: 'builder',
      pipelineId: opts.pipelineId ?? null,
      createNew: Boolean(opts.createNew),
    });

  const modeSwitcher = element(
    'div',
    { class: 'pb-mode-bar', role: 'tablist', 'aria-label': '数据管道视图模式' },
    element(
      'button',
      {
        type: 'button',
        role: 'tab',
        'aria-selected': String(activeMode === 'overview'),
        class: `pb-mode-tab${activeMode === 'overview' ? ' active' : ''}`,
        onclick: switchToOverview,
      },
      '管道总览',
    ),
    element(
      'button',
      {
        type: 'button',
        role: 'tab',
        'aria-selected': String(activeMode === 'builder'),
        class: `pb-mode-tab${activeMode === 'builder' ? ' active' : ''}`,
        onclick: () => switchToBuilder({ pipelineId: pipeRes.items[0]?.id ?? null, createNew: pipeRes.items.length === 0 }),
      },
      '可视化编排器 (Pipeline Builder)',
    ),
  );

  if (activeMode === 'builder') {
    const selectedPipe = viewState.createNew
      ? null
      : pipeRes.items.find((p) => p.id === viewState.pipelineId) ?? pipeRes.items[0] ?? null;
    const builderMount = element('div', { class: 'pb-mount' });
    container.replaceChildren(
      ...[
        heading(
          'D1 数据连接、管道与隔离行',
          `${scopeBanner} · 可视化管道编排器（Canvas DAG）`,
          button('新建可视化管道', () => switchToBuilder({ createNew: true })),
          button('新建数据连接', () =>
            openNewConnectionModal(ctx, {
              onCreated: () => switchToBuilder({ pipelineId: selectedPipe?.id ?? null, createNew: viewState.createNew }),
            }),
          ),
          button('返回管道总览', switchToOverview),
        ),
        modeSwitcher,
        unavailableBanner && element('p', { class: 'subtle' }, `提示：部分管道服务尚未启用或无权限（${unavailableBanner}）`),
        builderMount,
      ].filter(Boolean),
    );
    container._pbActiveInstance = await renderPipelineBuilder(builderMount, ctx, {
      connections: connRes.items,
      snapshots: snapRes.items,
      pipelines: pipeRes.items,
      builds: buildRes.items,
      schedules: schedRes.items,
      initialPipeline: viewState.initialDraft ? null : selectedPipe,
      initialDraft: viewState.initialDraft ?? null,
      initialPreviewResult: viewState.initialPreviewResult ?? null,
      initialStagedInputs: viewState.initialStagedInputs ?? null,
      createNew: Boolean(viewState.createNew),
      onBackToOverview: switchToOverview,
      onDataChanged: async (saved) => {
        await switchToBuilder({ pipelineId: saved?.id ?? selectedPipe?.id ?? null, createNew: false });
      },
    });
    return;
  }

  container.replaceChildren(
    ...[
      heading(
        'D1 数据连接、管道与隔离行',
        `${scopeBanner} · 统一管理外部数据源接入、可视化管道编排、增量自动同步排程与隔离行修补重放。`,
        button(
          '一键导入数据',
          () =>
            openFdeImportWizard(ctx, {
              connections: connRes.items,
              pipelines: pipeRes.items,
              onComplete: () => renderPipelines(container, ctx),
              openQuarantineModal,
              retryFailedIndex,
            }),
          'primary',
        ),
        button('新建可视化管道', () => switchToBuilder({ createNew: true })),
        button('新建数据连接', () =>
          openNewConnectionModal(ctx, {
            onCreated: () => renderPipelines(container, ctx),
          }),
        ),
        button('属性血缘追溯', openLineageModal),
        button('刷新', () => renderPipelines(container, ctx)),
      ),
      modeSwitcher,
      element(
        'section',
        { class: 'overview-strip', 'aria-label': '数据管道总览' },
        element('div', { class: 'overview-card' }, element('small', {}, '数据连接'), element('strong', {}, String(connRes.items.length))),
        element('div', { class: 'overview-card' }, element('small', {}, '已注册管道'), element('strong', {}, String(pipeRes.items.length))),
        element('div', { class: 'overview-card' }, element('small', {}, '运行中自动排程'), element('strong', {}, String(enabledSchedules))),
        element(
          'div',
          { class: `overview-card ${totalQuarantined > 0 ? 'warn' : 'ok'}` },
          element('small', {}, '近期隔离行'),
          element('strong', {}, String(totalQuarantined)),
        ),
      ),
      unavailableBanner && element('p', { class: 'subtle' }, `提示：部分管道服务尚未启用或无权限（${unavailableBanner}）`),
    element(
      'div',
      { class: 'section' },
      sectionHeader('数据连接（Data Connections）', connRes.items.length),
      surface(
        connRes.items.length
          ? table(
              ['连接名', '类型', '目标数据源', '同步模式', '水位列', '操作'],
              connRes.items.map((c) => [
                element('span', { class: 'obj-title' }, c.name),
                element('span', { class: 'val-chip code' }, c.kind),
                c.datasource ? element('span', { class: 'code' }, c.datasource) : element('span', { class: 'val-null' }, '—'),
                renderStatusPill(
                  element,
                  c.syncMode === 'incremental' ? '增量同步' : c.syncMode === 'full' ? '全量同步' : c.syncMode,
                  c.syncMode === 'incremental' ? 'info' : 'neutral',
                  c.syncMode,
                ),
                c.watermarkColumn ? element('span', { class: 'code' }, c.watermarkColumn) : element('span', { class: 'val-null' }, '—'),
                element(
                  'div',
                  { class: 'actions-row' },
                  button(
                    '探测 Schema',
                    async () => {
                      const probed = await service('probe_data_connection', { connectionName: c.name });
                      const cols = probed.schema?.columns ?? [];
                      const sampleRows = (probed.sampleRows ?? []).slice(0, 10);
                      modal(
                        `Schema 探测 · ${c.name}`,
                        element(
                          'div',
                          {},
                          element('p', { class: 'subtle' }, `格式：${probed.schema?.format ?? '-'} · 总行数：${probed.rowCount ?? 0}`),
                          table(
                            ['列名', '推断类型', '可空'],
                            cols.map((col) => [col.name, col.type, col.nullable ? '是' : '否']),
                          ),
                          sampleRows.length > 0 &&
                            element(
                              'div',
                              { class: 'section' },
                              element('h3', {}, `样本预览（前 ${sampleRows.length} 行）`),
                              table(
                                cols.map((col) => col.name),
                                sampleRows.map((row) =>
                                  cols.map((col) => {
                                    const v = row[col.name];
                                    return v == null ? '—' : typeof v === 'object' ? JSON.stringify(v) : String(v);
                                  }),
                                ),
                              ),
                            ),
                        ),
                        { wide: sampleRows.length > 0 },
                      );
                    },
                    'btn-compact',
                  ),
                  renderOverflowMenu(
                    element,
                    [
                      {
                        label: '抓取快照',
                        onClick: async () => {
                          const snap = await service('capture_input_snapshot', { connectionName: c.name });
                          notice(`快照已抓取：${snap.rowCount} 行（${String(snap?.id ?? '').slice(0, 8)}）。`);
                          await renderPipelines(container, ctx);
                        },
                      },
                    ],
                    { ariaLabel: `连接 ${c.name} 更多操作` },
                  ),
                ),
              ]),
            )
          : empty('当前作用域下暂无数据连接。'),
      ),
    ),
    element(
      'div',
      { class: 'section' },
      sectionHeader('数据管道与自动同步（Pipelines & Schedules）', pipeRes.items.length),
      surface(
        pipeRes.items.length
          ? table(
              ['管道', '版本', '目标数据源', '自动同步', '采集水位', '已确认可查批次', '操作'],
              pipeRes.items.map((p) => {
                const s = scheduleByPipeline.get(p.id);
                const checkpoints = Object.entries(s?.checkpoints ?? {})
                  .map(([key, value]) => key + ' · ' + value)
                  .join(' / ');
                return [
                  element('span', { class: 'obj-title' }, p.name),
                  element('span', { class: 'badge' }, `v${p.version}`),
                  element('span', { class: 'code' }, p.targetDatasource),
                  s
                    ? renderStatusPill(
                        element,
                        `${s.enabled ? '启用' : '暂停'} · ${s.dailyAt ? `每日 ${s.dailyAt} (${s.timezone ?? 'UTC'})` : `每 ${s.intervalSeconds}s`} (${s.mode})`,
                        s.enabled ? 'success' : 'warning',
                      )
                    : renderStatusPill(element, '手动', 'neutral'),
                  checkpoints ? element('span', { class: 'code' }, checkpoints) : element('span', { class: 'val-null' }, '—'),
                  syncTime(element, s?.visibility?.visibleAsOf),
                  element(
                    'div',
                    { class: 'actions-row' },
                    button('可视化编辑', () => switchToBuilder({ pipelineId: p.id }), 'primary btn-compact'),
                    renderOverflowMenu(
                      element,
                      [
                        { label: '立即运行', onClick: () => openRunModal(p) },
                        { label: '配置同步排程', onClick: () => openScheduleModal(p) },
                        s && {
                          label: s.enabled ? '暂停排程' : '恢复排程',
                          onClick: async () => {
                            await service('set_pipeline_sync_schedule_enabled', { pipelineId: p.id, enabled: !s.enabled });
                            notice(s.enabled ? '已暂停排程。' : '已恢复排程。');
                            await renderPipelines(container, ctx);
                          },
                        },
                      ],
                      { ariaLabel: `管道 ${p.name} 更多操作` },
                    ),
                  ),
                ];
              }),
            )
          : empty('当前作用域下暂无已注册的数据管道。'),
      ),
    ),
    element(
      'div',
      { class: 'section' },
      sectionHeader('构建记录与隔离行（Builds & Quarantine）', buildRes.items.length),
      surface(
        buildRes.items.length
          ? table(
              ['构建 ID', '模式', '构建状态', '对象索引', '来源观测时间', '索引完成时间', '输入 / 写出 / 合并 / 隔离', '操作'],
              buildRes.items.map((b) => {
                const bInfo = buildLabels[b.state] ?? { label: b.state, tone: 'neutral' };
                const syncLabel = syncStateLabel(b.visibility?.state);
                return [
                  renderDigestChip(element, b?.id, {
                    length: 8,
                    onCopied: (_v, failed) => notice(failed ? '无法访问剪贴板' : `已复制构建 ID`, Boolean(failed)),
                  }),
                  renderStatusPill(element, b.mode === 'incremental' ? '增量' : b.mode === 'full' ? '全量' : b.mode, 'neutral', b.mode),
                  renderStatusPill(element, bInfo.label, bInfo.tone, b.state),
                  renderSyncPill(element, b.visibility?.state, syncLabel),
                  syncTime(element, b.visibility?.capturedAt),
                  syncTime(element, b.visibility?.appliedAt),
                  element('span', { class: 'val-num' }, `${b.inputRows} / ${b.emittedRows} / ${b.mergedRows} / ${b.quarantinedRows}`),
                  buildActions(b),
                ];
              }),
            )
          : empty('暂无管道构建记录。'),
      ),
    ),
    element(
      'div',
      { class: 'section' },
      sectionHeader('不可变输入快照（Input Snapshots）', snapRes.items.length),
      surface(
        snapRes.items.length
          ? table(
              ['快照 ID', '连接名', '行数', '水位范围', '观测时间'],
              snapRes.items.slice(0, 20).map((s) => [
                renderDigestChip(element, s?.id, {
                  length: 8,
                  onCopied: (_v, failed) => notice(failed ? '无法访问剪贴板' : `已复制快照 ID`, Boolean(failed)),
                }),
                element('span', { class: 'obj-title' }, s.connectionName),
                element('span', { class: 'val-num' }, String(s.rowCount)),
                s.watermarkFrom || s.watermarkTo
                  ? element('span', { class: 'code' }, `${s.watermarkFrom ?? '*'} → ${s.watermarkTo ?? '*'}`)
                  : element('span', { class: 'val-null' }, '—'),
                renderHumanTime(element, s.observedAt),
              ]),
            )
          : empty('暂无输入快照。'),
      ),
    ),
    ].filter(Boolean),
  );
}
