import {
  formatEvaluatorKind,
  renderChineseStatusPill,
  renderDigestChip,
  renderHumanTime,
  renderOverflowMenu,
} from './format.js';

const BUNDLE_STATUS_OVERRIDES = {
  approved: { tone: 'success', label: '已通过' },
  active: { tone: 'success', label: '运行中' },
  installed: { tone: 'success', label: '已安装' },
  draft: { tone: 'neutral', label: '草稿' },
  pending: { tone: 'warning', label: '待审批' },
  awaiting_human_approval: { tone: 'warning', label: '待审批' },
  rejected: { tone: 'danger', label: '已驳回' },
  failed: { tone: 'danger', label: '异常' },
  superseded: { tone: 'neutral', label: '已作废' },
  deprecated: { tone: 'neutral', label: '已作废' },
};

function computeDynamicImpactPlaceholders(model) {
  const objectTypes = Array.isArray(model?.objectTypes) ? model.objectTypes : [];
  const typeExamples = objectTypes
    .map((t) => t?.apiName)
    .filter((name) => typeof name === 'string' && name.trim())
    .slice(0, 3);

  const firstType = objectTypes[0];
  const allPropNames = Object.keys(firstType?.properties ?? {});
  const nonPkProps = allPropNames.filter((key) => key !== firstType?.primaryKey);
  const propExamples = (nonPkProps.length ? nonPkProps : allPropNames).slice(0, 2);

  const sourceCols = [];
  for (const ds of Array.isArray(model?.dataSources) ? model.dataSources : []) {
    for (const val of Object.values(ds?.properties ?? {})) {
      if (typeof val === 'string' && val.trim() && !sourceCols.includes(val.trim())) {
        sourceCols.push(val.trim());
        if (sourceCols.length >= 2) break;
      }
    }
    if (sourceCols.length >= 2) break;
  }

  return {
    sourceFields: sourceCols.length
      ? `例如：${sourceCols.join(', ')}`
      : '上游源字段名，逗号分隔（可选）',
    objectType: typeExamples.length
      ? `例如：${typeExamples.join('、')}`
      : '输入当前本体对象类型（可选）',
    propertyName: propExamples.length
      ? `例如：${propExamples.join('、')}`
      : '输入对象属性名（可选）',
  };
}

function renderDataTable(element, columns, rows, testId) {
  return element(
    'div',
    { class: 'scroll', ...(testId ? { 'data-testid': testId } : {}) },
    element(
      'table',
      { class: 'data-table' },
      element(
        'thead',
        {},
        element(
          'tr',
          {},
          columns.map((col) =>
            element('th', { class: col.nowrap ? 'col-nowrap' : '' }, col.label),
          ),
        ),
      ),
      element(
        'tbody',
        {},
        rows.map((cells) =>
          element(
            'tr',
            {},
            cells.map((cell, idx) =>
              element('td', { class: columns[idx]?.nowrap ? 'col-nowrap' : '' }, cell ?? '—'),
            ),
          ),
        ),
      ),
    ),
  );
}

export async function renderGovernanceBundles(container, ctx) {
  const { element, field, button, heading, surface, table, empty, notice, modal, select, service, state } = ctx;

  const safeCall = async (op, args = {}, fallback = {}) => {
    try {
      return await service(op, args);
    } catch {
      return fallback;
    }
  };

  const [policyRes, bundlesRes, installsRes] = await Promise.all([
    safeCall('get_bundle_policy', {}, { requiredPolicies: [] }),
    safeCall('list_candidate_bundles', { limit: 30 }, { items: [] }),
    safeCall('list_solution_installations', {}, { items: [] }),
  ]);

  const requiredPolicies = policyRes.requiredPolicies ?? [];
  const bundles = bundlesRes.items ?? [];
  const installations = installsRes.items ?? [];
  const placeholders = computeDynamicImpactPlaceholders(state.model);

  const impactResultBox = element('div', { class: 'section', hidden: true });
  const sourceFieldsInput = element('input', {
    placeholder: placeholders.sourceFields,
    'data-testid': 'impact-source-fields-input',
  });
  const propTypeInput = element('input', {
    placeholder: placeholders.objectType,
    'data-testid': 'impact-object-type-input',
  });
  const propNameInput = element('input', {
    placeholder: placeholders.propertyName,
    'data-testid': 'impact-property-name-input',
  });

  const runImpact = async () => {
    const sourceFields = sourceFieldsInput.value
      .split(',')
      .map((s) => s.trim())
      .filter(Boolean);
    const changedProperties =
      propTypeInput.value.trim() && propNameInput.value.trim()
        ? [{ objectType: propTypeInput.value.trim(), property: propNameInput.value.trim() }]
        : [];
    if (!sourceFields.length && !changedProperties.length) {
      notice('请至少填写一个源字段或对象属性。', true);
      return;
    }
    const report = await service('analyze_change_impact', {
      ...(sourceFields.length ? { sourceFields } : {}),
      ...(changedProperties.length ? { changedProperties } : {}),
    });
    impactResultBox.hidden = false;
    impactResultBox.replaceChildren(
      surface(
        table(
          ['影响层级', '命中项'],
          [
            ['对象类型', (report.affectedObjectTypes ?? []).join(', ') || '—'],
            ['派生属性', (report.affectedDerivedProperties ?? []).map((p) => `${p.objectType}.${p.property}`).join(', ') || '—'],
            ['接口', (report.affectedInterfaces ?? []).join(', ') || '—'],
            ['函数', (report.affectedFunctions ?? []).join(', ') || '—'],
            ['操作（Actions）', (report.affectedActions ?? []).join(', ') || '—'],
            ['Agent Profiles', (report.affectedAgentProfiles ?? []).join(', ') || '—'],
            ['Machinery 流程', (report.affectedProcesses ?? []).join(', ') || '—'],
            ['决策策略', (report.affectedDecisionPolicies ?? []).join(', ') || '—'],
            ['自动化规则', (report.affectedAutomationRules ?? []).map((r) => `${r.name} (${r.enabled ? '启用' : '停用'})`).join(', ') || '—'],
          ],
        ),
      ),
    );
  };

  const openPolicyEditor = () => {
    const area = element('textarea', { rows: '6' });
    area.value = JSON.stringify(requiredPolicies, null, 2);
    modal(
      '编辑激活门禁策略（Bundle Evaluation Policy）',
      element(
        'div',
        {},
        field('requiredPolicies（JSON 数组）', area, '每项形如 {"policy":"semantic_signoff","evaluatorKind":"human_signoff"}'),
        button(
          '保存策略',
          async () => {
            await service('set_bundle_policy', { requiredPolicies: JSON.parse(area.value) });
            document.querySelector('#editor')?.close();
            notice('门禁策略已更新。');
            await renderGovernanceBundles(container, ctx);
          },
          'primary',
        ),
      ),
    );
  };

  const openSignoffModal = (bundle) => {
    const policyInput = element('input', { value: requiredPolicies[0]?.policy ?? 'semantic_signoff' });
    const kindSelect = select(
      [
        ['human_signoff', '人工签核 (human_signoff)'],
        ['pipeline_diff', '管道差异校验 (pipeline_diff)'],
        ['agent_eval', '评测套件 (agent_eval)'],
        ['static_check', '静态校验 (static_check)'],
      ],
      'human_signoff',
    );
    const passedSelect = select([['true', '通过'], ['false', '驳回']], 'true');
    const noteInput = element('input', { placeholder: '审批说明或检查名称', value: 'workbench-review' });
    modal(
      `记录评估回执 · ${bundle.name}`,
      element(
        'div',
        {},
        field('策略名称', policyInput),
        field('评估器类型', kindSelect),
        field('结论', passedSelect),
        field('检查项名称', noteInput),
        button(
          '提交评估回执',
          async () => {
            await service('record_bundle_evaluation', {
              bundleDigest: bundle.bundleDigest ?? bundle.bundle_digest,
              policy: policyInput.value.trim(),
              evaluatorKind: kindSelect.value,
              passed: passedSelect.value === 'true',
              checks: [{ name: noteInput.value.trim() || 'review', passed: passedSelect.value === 'true' }],
            });
            document.querySelector('#editor')?.close();
            notice('评估回执已记录。');
            await renderGovernanceBundles(container, ctx);
          },
          'primary',
        ),
      ),
    );
  };

  const inspectBundleGate = async (bundle) => {
    const digest = bundle.bundleDigest ?? bundle.bundle_digest;
    const gate = await service('evaluate_bundle_gate', { bundleDigest: digest });
    modal(
      `门禁检查 · ${bundle.name}`,
      element('pre', { class: 'code' }, JSON.stringify(gate, null, 2)),
    );
  };

  const supersedeBundle = async (bundle) => {
    const digest = bundle.bundleDigest ?? bundle.bundle_digest;
    await service('supersede_candidate_bundle', { bundleDigest: digest });
    notice('候选包已标记为已作废。');
    await renderGovernanceBundles(container, ctx);
  };

  // Collapsible 1-row Cross-Layer Impact Analysis bar (collapsed by default)
  const impactToggleLabel = element('span', { class: 'gov-accordion-toggle-label' }, '展开分析 ▾');
  const impactBody = element(
    'div',
    { class: 'gov-accordion-body', 'data-testid': 'impact-analysis-body', hidden: true },
    element(
      'div',
      { class: 'impact-grid' },
      field('上游源字段（可选）', sourceFieldsInput),
      field('变更对象类型（可选）', propTypeInput),
      field('变更属性名（可选）', propNameInput),
      button('计算影响半径', runImpact, 'primary'),
    ),
    impactResultBox,
  );
  const impactAccordion = element('section', {
    class: 'gov-accordion',
    'data-testid': 'impact-analysis-accordion',
    'data-expanded': 'false',
  });
  const impactTrigger = element(
    'button',
    {
      type: 'button',
      class: 'gov-accordion-trigger',
      'data-testid': 'impact-analysis-toggle',
      'aria-expanded': 'false',
      onclick: () => {
        const nextOpen = impactBody.hidden;
        impactBody.hidden = !nextOpen;
        impactAccordion.dataset.expanded = String(nextOpen);
        impactTrigger.setAttribute('aria-expanded', String(nextOpen));
        impactToggleLabel.textContent = nextOpen ? '收起分析 ▴' : '展开分析 ▾';
      },
    },
    element(
      'span',
      { class: 'gov-accordion-left' },
      element('span', { class: 'gov-accordion-title' }, '跨层影响分析'),
      element(
        'span',
        { class: 'gov-accordion-desc' },
        '按需展开，输入源字段或对象属性，实时追踪对派生属性、函数、业务视图与规则的影响半径',
      ),
    ),
    impactToggleLabel,
  );
  impactAccordion.append(impactTrigger, impactBody);

  // Compact single-row Active Gate Policies chip strip
  const policyStrip = element(
    'section',
    { class: 'policy-strip', 'data-testid': 'active-policy-strip', 'aria-label': '当前激活门禁策略' },
    element(
      'div',
      { class: 'policy-chips-wrap' },
      element('span', { class: 'policy-strip-label' }, '当前激活门禁策略'),
      ...(requiredPolicies.length
        ? requiredPolicies.map((p) =>
            element(
              'span',
              { class: 'policy-chip', title: `${p.policy} (${p.evaluatorKind ?? 'any'})` },
              element('span', { class: 'policy-chip-check', 'aria-hidden': 'true' }, '✓'),
              element('span', { class: 'policy-chip-name' }, p.policy),
              element('span', { class: 'policy-chip-kind' }, `· ${formatEvaluatorKind(p.evaluatorKind)}`),
            ),
          )
        : [element('span', { class: 'subtle' }, '未配置强制门禁策略（可直接激活候选发布包）')]),
    ),
    button('配置激活策略', openPolicyEditor, 'btn-compact'),
  );

  // Candidate Bundles panel
  const bundlesPanel = surface(
    element(
      'div',
      { class: 'panel-head' },
      element(
        'div',
        { class: 'panel-title-wrap' },
        element('h2', { class: 'panel-title' }, '候选发布包'),
        element('span', { class: 'panel-count' }, `${bundles.length} 个版本`),
      ),
      element('span', { class: 'panel-hint' }, '悬停更新时间可查看精确 UTC 时间戳'),
    ),
    bundles.length
      ? renderDataTable(
          element,
          [
            { label: '发布包标识与变更说明' },
            { label: '版本摘要', nowrap: true },
            { label: '状态', nowrap: true },
            { label: '本体 Release', nowrap: true },
            { label: '更新时间', nowrap: true },
            { label: '操作', nowrap: true },
          ],
          bundles.map((b) => {
            const digest = b.bundleDigest ?? b.bundle_digest ?? '';
            const release = b.ontologyRelease ?? b.ontology_release ?? '';
            const stateKey = String(b.state ?? '').toLowerCase();
            const isActionable = stateKey !== 'superseded' && stateKey !== 'deprecated';
            const needsSignoff = stateKey === 'draft' || stateKey === 'pending' || stateKey === 'awaiting_human_approval';
            const subNote = b.summary || b.description || (b.baseBundleDigest ? `基线 ${String(b.baseBundleDigest).slice(0, 8)}` : '');
            const primaryBtn = needsSignoff
              ? button('记录审批', () => openSignoffModal(b), 'primary btn-compact')
              : button('检查门禁', () => inspectBundleGate(b), 'btn-compact');
            const overflowItems = [
              needsSignoff
                ? { label: '检查门禁结果', onClick: () => inspectBundleGate(b) }
                : isActionable
                  ? { label: '记录审批回执', onClick: () => openSignoffModal(b) }
                  : null,
              isActionable
                ? { label: '作废候选包', danger: true, onClick: () => supersedeBundle(b) }
                : null,
            ].filter(Boolean);
            return [
              element(
                'div',
                {},
                element('span', { class: 'cell-title' }, b.name || String(digest).slice(0, 12) || '未命名发布包'),
                subNote ? element('span', { class: 'cell-sub' }, subNote) : null,
              ),
              renderDigestChip(element, digest, {
                length: 8,
                onCopied: (_val, failed) =>
                  notice(failed ? '无法访问剪贴板' : `已复制发布包摘要 ${String(digest).slice(0, 12)}…`, Boolean(failed)),
              }),
              renderChineseStatusPill(element, b.state, { overrides: BUNDLE_STATUS_OVERRIDES }),
              renderDigestChip(element, release, {
                length: 8,
                onCopied: (_val, failed) =>
                  notice(failed ? '无法访问剪贴板' : `已复制 Release 摘要 ${String(release).slice(0, 12)}…`, Boolean(failed)),
              }),
              renderHumanTime(element, b.updatedAt ?? b.createdAt),
              element(
                'div',
                { class: 'actions-row' },
                primaryBtn,
                renderOverflowMenu(element, overflowItems, { ariaLabel: `候选包 ${b.name ?? ''} 更多操作` }),
              ),
            ];
          }),
          'candidate-bundles-table',
        )
      : empty('当前作用域下暂无候选发布包。'),
  );

  // Solution Installations panel
  const installsPanel = surface(
    element(
      'div',
      { class: 'panel-head' },
      element(
        'div',
        { class: 'panel-title-wrap' },
        element('h2', { class: 'panel-title' }, '行业方案安装记录'),
        element('span', { class: 'panel-count' }, `${installations.length} 个已安装`),
      ),
      element('span', { class: 'panel-hint' }, '已挂载至当前本体的 Workshop 应用包'),
    ),
    installations.length
      ? renderDataTable(
          element,
          [
            { label: '作用域', nowrap: true },
            { label: '方案名称' },
            { label: '版本', nowrap: true },
            { label: '绑定本体', nowrap: true },
            { label: '状态', nowrap: true },
            { label: '安装时间', nowrap: true },
            { label: '操作', nowrap: true },
          ],
          installations.map((inst) => [
            element('span', { class: 'val-chip code' }, inst.customerId || '—'),
            element('span', { class: 'cell-title' }, inst.details?.title || inst.solutionId),
            element('span', { class: 'code' }, inst.solutionVersion ? `v${inst.solutionVersion}` : '—'),
            inst.ontology || '—',
            renderChineseStatusPill(element, inst.state, { overrides: BUNDLE_STATUS_OVERRIDES }),
            renderHumanTime(element, inst.installedAt),
            inst.state === 'installed' && inst.ontology === state.ontology && inst.details?.views?.length
              ? button('打开应用', () => ctx.openInstallation(inst.id), 'btn-compact')
              : element('span', { class: 'val-null' }, '—'),
          ]),
          'solution-installations-table',
        )
      : empty('当前作用域下暂无方案安装记录。'),
  );

  const ontVersionTag = state.ontology
    ? `${state.ontology}${state.membership?.version ? ` v${state.membership.version}` : ''}`
    : '';
  const scopeDesc = state.organization ? `当前作用域：org:${state.organization}` : '当前作用域：个人私有空间';

  const headerBlock = heading(
    '变更与发布门禁',
    `统一管理当前本体的跨层变更影响分析、激活门禁策略、候选发布包签核与行业方案安装记录 · ${scopeDesc}`,
    button('刷新', () => renderGovernanceBundles(container, ctx)),
  );
  if (ontVersionTag) {
    const h1 = headerBlock.querySelector('h1');
    if (h1) h1.append(element('span', { class: 'badge' }, ontVersionTag));
  }

  container.replaceChildren(
    headerBlock,
    impactAccordion,
    policyStrip,
    element('div', { class: 'section' }, bundlesPanel),
    element('div', { class: 'section' }, installsPanel),
  );
}
