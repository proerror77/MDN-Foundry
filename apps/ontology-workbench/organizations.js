import { renderChineseStatusPill, renderOverflowMenu, renderStatusPill } from './format.js';

const ROLE_LABELS = {
  admin: { label: '管理员', tone: 'info' },
  editor: { label: '协作成员', tone: 'success' },
  viewer: { label: '只读成员', tone: 'neutral' },
};

export async function renderOrganizations(container, ctx) {
  const { element, field, button, heading, surface, table, empty, notice, modal, select, service, state, setOrganization } = ctx;

  const orgs = await service('list_organizations', { includeSuspended: true, _organization: undefined });
  const activeScope = state.organization ?? '';

  const openCreateModal = () => {
    const idInput = element('input', { placeholder: '例如：acme-ops（小写字母/数字/连字符）' });
    const nameInput = element('input', { placeholder: '例如：Acme 运营团队' });
    const descInput = element('textarea', { rows: '3', placeholder: '组织用途说明（可选）' });
    modal(
      '创建组织',
      element(
        'div',
        {},
        field('组织 ID', idInput),
        field('显示名称', nameInput),
        field('说明', descInput),
        button(
          '创建组织',
          async () => {
            await service('create_organization', {
              id: idInput.value.trim(),
              displayName: nameInput.value.trim(),
              ...(descInput.value.trim() ? { description: descInput.value.trim() } : {}),
              _organization: undefined,
            });
            document.querySelector('#editor')?.close();
            notice('已创建组织。');
            await ctx.refreshOrganizations();
            await renderOrganizations(container, ctx);
          },
          'primary',
        ),
      ),
    );
  };

  const openMembersModal = async (org) => {
    const members = await service('list_organization_members', { organizationId: org.id, _organization: undefined });
    const ownerInput = element('input', { placeholder: '成员 owner 身份' });
    const roleSelect = select(
      [
        ['viewer', 'viewer（只读）'],
        ['editor', 'editor（协作写入）'],
        ['admin', 'admin（管理成员）'],
      ],
      'editor',
    );
    const body = element(
      'div',
      {},
      element('p', { class: 'subtle' }, `组织：${org.displayName}（${org.id}） · 状态：${org.status}`),
      members.length
        ? table(
            ['成员身份', '角色', '添加人', '操作'],
            members.map((m) => [
              m.memberOwner,
              m.role,
              m.addedBy,
              org.role === 'admin'
                ? button('移除', async () => {
                    await service('remove_organization_member', {
                      organizationId: org.id,
                      memberOwner: m.memberOwner,
                      _organization: undefined,
                    });
                    notice('已移除成员。');
                    await openMembersModal(org);
                  })
                : '',
            ]),
          )
        : empty('暂无成员记录。'),
      org.role === 'admin' &&
        element(
          'div',
          { class: 'section' },
          element('h3', {}, '添加或调整成员角色'),
          field('成员身份', ownerInput),
          field('角色', roleSelect),
          button(
            '保存成员',
            async () => {
              await service('set_organization_member', {
                organizationId: org.id,
                memberOwner: ownerInput.value.trim(),
                role: roleSelect.value,
                _organization: undefined,
              });
              notice('成员角色已更新。');
              await openMembersModal(org);
            },
            'primary',
          ),
        ),
    );
    modal(`成员管理 · ${org.id}`, body);
  };

  container.replaceChildren(
    heading(
      '组织与共享图谱作用域',
      activeScope
        ? `当前作用域：org:${activeScope}（工作台服务调用自动携带 _organization）`
        : '当前作用域：个人私有空间（未选中组织）',
      activeScope &&
        button('切回个人空间', async () => {
          await setOrganization(null);
          notice('已切换至个人私有空间。');
          await renderOrganizations(container, ctx);
        }),
      button('新建组织', openCreateModal, 'primary'),
    ),
    surface(
      orgs.length
        ? table(
            ['组织 ID', '名称', '我的角色', '状态', '说明', '操作'],
            orgs.map((org) => {
              const roleMeta = ROLE_LABELS[org.role] ?? { label: org.role, tone: 'neutral' };
              const overflowItems = [
                { label: '成员管理', onClick: () => openMembersModal(org) },
                org.role === 'admin' && {
                  label: org.status === 'active' ? '停用组织' : '恢复组织',
                  danger: org.status === 'active',
                  onClick: async () => {
                    await service('set_organization_status', {
                      organizationId: org.id,
                      status: org.status === 'active' ? 'suspended' : 'active',
                      _organization: undefined,
                    });
                    if (org.status === 'active' && activeScope === org.id) {
                      await setOrganization(null);
                    }
                    notice('组织状态已更新。');
                    await ctx.refreshOrganizations();
                    await renderOrganizations(container, ctx);
                  },
                },
              ].filter(Boolean);
              return [
                element('span', { class: 'val-chip code' }, org.id),
                element('span', { class: 'cell-title' }, org.displayName),
                renderStatusPill(element, roleMeta.label, roleMeta.tone, org.role),
                renderChineseStatusPill(element, org.status),
                org.description || element('span', { class: 'val-null' }, '—'),
                element(
                  'div',
                  { class: 'actions-row' },
                  org.status === 'active' &&
                    button(
                      activeScope === org.id ? '当前作用域' : '切换作用域',
                      async () => {
                        await setOrganization(org.id);
                        notice(`已切换至组织作用域：org:${org.id}`);
                        await renderOrganizations(container, ctx);
                      },
                      activeScope === org.id ? 'primary btn-compact' : 'btn-compact',
                    ),
                  renderOverflowMenu(element, overflowItems, { ariaLabel: `组织 ${org.id} 更多操作` }),
                ),
              ];
            }),
          )
        : empty('当前账户尚未加入任何组织，可点击右上角“新建组织”开始团队协作。'),
    ),
  );
}
