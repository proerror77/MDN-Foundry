// Installed applications always operate on the selected live owner/organization.
export async function renderSolutionViews(container, ctx) {
  const { element, field, button, heading, surface, table, empty, service, request, jsonSchemaForm,
    stringify, ontology, organization, installationId } = ctx;
  const { items } = await service('installed_solution_views');
  const home = () => {
    container.replaceChildren(heading('业务应用'), items.length
      ? surface(table(['已安装方案', '版本', ''], items.map(item => [
        item.solution, item.version, button('打开应用', () => open(item)),
      ])))
      : empty('当前作用域没有可用的业务应用。'));
  };

  const scope = { ontology, ...(organization ? { organization } : {}) };
  const liveQuery = query => request('/ontology/query', { ...scope, query });
  async function open(installation) {
    const nav = element('div', { class: 'toolbar' });
    const content = element('div');
    const receipt = element('div', { role: 'status' });
    container.replaceChildren(heading(installation.solution, installation.version, button('应用列表', home)),
      nav, receipt, content);
    const authorizedActions = (view, object) => installation.views.filter(other =>
      other.action && other.objectType === view.objectType &&
      Object.entries(other.where ?? {}).every(([name, value]) => Object.hasOwn(object.properties, name) && object.properties[name] === value));
    function actionForm(view, object, target, refresh) {
      const action = view.action;
      const initial = Object.fromEntries(object ? action.objectInputs.map(name => [name, object.ref]) : []);
      const form = jsonSchemaForm(action.parameters, initial);
      let requestId = crypto.randomUUID();
      let previousInput;
      const submit = button('提交操作', async () => {
        if (!target.isConnected) return;
        const input = form.read();
        const fingerprint = JSON.stringify(input);
        if (previousInput !== undefined && previousInput !== fingerprint) requestId = crypto.randomUUID();
        previousInput = fingerprint;
        const result = await request('/ontology/actions', { ...scope, action: action.name, input, requestId });
        target.replaceChildren();
        receipt.replaceChildren(surface(element('p', {}, '操作已提交 · ' + action.name),
          element('small', {}, '回执 ' + requestId),
          result?.type && result?.id && element('p', {}, result.type + ' · ' + result.id)));
        if (receipt.isConnected) await refresh();
      }, 'primary');
      target.replaceChildren(surface(element('h3', {}, view.title), form.node, submit));
    }

    async function show(view) {
      for (const item of nav.children) item.setAttribute('aria-pressed', String(item.dataset.id === view.id));
      const section = element('section', { class: 'section' });
      content.replaceChildren(section);
      const query = { type: view.objectType, where: view.where ?? {} };
      if (view.kind === 'metric') {
        const metric = await service('aggregate_set', { set: { op: 'query', query }, metrics: { total: { op: 'count' } } });
        section.replaceChildren(surface(element('h2', {}, view.title), element('p', {}, String(metric.count))));
        return;
      }
      const results = element('div');
      const detail = element('div');
      let selection = 0;
      const matches = (object, where) => Object.entries(where ?? {}).every(([name, value]) =>
        Object.hasOwn(object.properties, name) && object.properties[name] === value);
      const actions = element('div');
      section.append(element('h2', {}, view.title), results, detail, actions);
      async function inspect(ref) {
        const generation = ++selection;
        const object = await service('read_object', { object: ref });
        if (!detail.isConnected || generation !== selection) return;
        if (!matches(object, view.where)) { await refresh(); return; }
        const related = installation.views.find(other => other.kind === 'detail' &&
          other.objectType === view.objectType && Object.entries(other.where ?? {}).every(
            ([name, value]) => Object.hasOwn(object.properties, name) && object.properties[name] === value));
        const display = view.kind === 'list' || view.kind === 'approval_queue' ? (related ?? view) : view;
        const fields = display.columns.map(column => [column, stringify(object.properties[column])]);
        const commands = authorizedActions(view, object);
        detail.replaceChildren(surface(element('h3', {}, display.title + ' · ' + object.ref.id),
          table(['属性', '值'], fields),
          commands.map(candidate => button(candidate.title, () =>
            actionForm(candidate, object, actions, refresh)))));
        actions.replaceChildren();
        if (view.action && (view.kind === 'action_form' || view.kind === 'approval_queue')) {
          actionForm(view, object, actions, refresh);
        }
      }
      let pageToken;
      async function refresh(cursor) {
        selection++;
        if (!section.isConnected) return;
        const page = await liveQuery({ ...query, limit: 50, ...(cursor ? { cursor } : {}) });
        if (!section.isConnected) return;
        pageToken = page.cursor;
        results.replaceChildren(page.items.length
          ? surface(table(['对象', ...view.columns], page.items.map(object => [
            button(object.ref.id, () => inspect(object.ref)),
            ...view.columns.map(column => stringify(object.properties[column])),
          ])))
          : empty('没有符合条件的对象。'));
        detail.replaceChildren();
        actions.replaceChildren();
        if (cursor) results.append(button('首页', () => refresh()));
        if (pageToken) results.append(button('下一页', () => refresh(pageToken)));
        if (view.kind === 'action_form' && view.action && !view.action.objectInputs.length) {
          actionForm(view, undefined, actions, refresh);
        }
      }
      await refresh();
    }
    for (const view of installation.views) {
      const tab = button(view.title, () => show(view));
      tab.dataset.id = view.id;
      nav.append(tab);
    }
    if (installation.views[0]) await show(installation.views[0]);
  }
  const selected = items.find(item => item.id === installationId);
  if (selected) await open(selected);
  else home();
}
