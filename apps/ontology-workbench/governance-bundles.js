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

  const impactResultBox = element('div', { class: 'section' });
  const sourceFieldsInput = element('input', { placeholder: '上游源字段名，逗号分隔（可选）' });
  const propTypeInput = element('input', { placeholder: '对象类型（可选），例如：FlightWatch' });
  const propNameInput = element('input', { placeholder: '属性名（可选），例如：state' });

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
    impactResultBox.replaceChildren(
      surface(
        table(
          ['影响层级', '命中项'],
          [
            ['对象类型', (report.affectedObjectTypes ?? []).join(', ') || '-'],
            ['派生属性', (report.affectedDerivedProperties ?? []).map((p) => `${p.objectType}.${p.property}`).join(', ') || '-'],
            ['接口', (report.affectedInterfaces ?? []).join(', ') || '-'],
            ['函数', (report.affectedFunctions ?? []).join(', ') || '-'],
            ['操作（Actions）', (report.affectedActions ?? []).join(', ') || '-'],
            ['Agent Profiles', (report.affectedAgentProfiles ?? []).join(', ') || '-'],
            ['Machinery 流程', (report.affectedProcesses ?? []).join(', ') || '-'],
            ['决策策略', (report.affectedDecisionPolicies ?? []).join(', ') || '-'],
            ['自动化规则', (report.affectedAutomationRules ?? []).map((r) => `${r.name} (${r.enabled ? '启用' : '停用'})`).join(', ') || '-'],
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
        ['human_signoff', 'human_signoff'],
        ['pipeline_diff', 'pipeline_diff'],
        ['agent_eval', 'agent_eval'],
        ['static_check', 'static_check'],
      ],
      'human_signoff',
    );
    const passedSelect = select([['true', '通过'], ['false', '拒绝']], 'true');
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
              bundleDigest: bundle.bundleDigest,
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

  container.replaceChildren(
    heading(
      'D2 变更影响、候选包门禁与 Solution 交付',
      state.organization ? `当前作用域：org:${state.organization}` : '当前作用域：个人私有空间',
      button('配置激活策略', openPolicyEditor),
      button('刷新', () => renderGovernanceBundles(container, ctx)),
    ),
    element(
      'div',
      { class: 'section' },
      element('h2', {}, '跨层影响分析（Cross-Layer Impact Analysis）'),
      surface(
        field('上游源字段（可选）', sourceFieldsInput),
        field('变更对象类型（可选）', propTypeInput),
        field('变更属性名（可选）', propNameInput),
        button('计算影响半径', runImpact, 'primary'),
      ),
      impactResultBox,
    ),
    element(
      'div',
      { class: 'section' },
      element('h2', {}, '当前激活门禁策略（Required Policies）'),
      surface(
        requiredPolicies.length
          ? table(
              ['策略名', '要求评估器类型'],
              requiredPolicies.map((p) => [p.policy, p.evaluatorKind ?? '任意']),
            )
          : empty('未配置强制 CandidateBundle 激活门禁策略。'),
      ),
    ),
    element(
      'div',
      { class: 'section' },
      element('h2', {}, '候选发布包（Candidate Bundles）'),
      surface(
        bundles.length
          ? table(
              ['名称', '摘要', '状态', '本体 Release', '创建时间', '操作'],
              bundles.map((b) => [
                b.name,
                String(b.bundleDigest ?? b.bundle_digest ?? '').slice(0, 12),
                b.state,
                String(b.ontologyRelease ?? b.ontology_release ?? '').slice(0, 12),
                b.createdAt,
                element(
                  'div',
                  { class: 'actions-row' },
                  button('检查门禁', async () => {
                    const gate = await service('evaluate_bundle_gate', { bundleDigest: b.bundleDigest });
                    modal(
                      `门禁检查 · ${b.name}`,
                      element('pre', {}, JSON.stringify(gate, null, 2)),
                    );
                  }),
                  b.state !== 'superseded' && button('记录审批', () => openSignoffModal(b), 'primary'),
                  b.state !== 'superseded' &&
                    button('作废', async () => {
                      await service('supersede_candidate_bundle', { bundleDigest: b.bundleDigest });
                      notice('候选包已标记为 superseded。');
                      await renderGovernanceBundles(container, ctx);
                    }),
                ),
              ]),
            )
          : empty('当前作用域下暂无 CandidateBundle。'),
      ),
    ),
    element(
      'div',
      { class: 'section' },
      element('h2', {}, 'D4a 行业方案安装记录（Solution Installations）'),
      surface(
        installations.length
          ? table(
              ['客户 ID', 'Solution', '版本', '本体', '状态', '安装时间', '业务应用'],
              installations.map((inst) => [
                inst.customerId,
                inst.solutionId,
                inst.solutionVersion,
                inst.ontology,
                inst.state,
                inst.installedAt,
                inst.state === 'installed' && inst.ontology === state.ontology && inst.details?.views?.length
                  ? button('打开应用', () => ctx.openInstallation(inst.id)) : '—',
              ]),
            )
          : empty('当前作用域下暂无 Solution 安装回执。'),
      ),
    ),
  );
}
