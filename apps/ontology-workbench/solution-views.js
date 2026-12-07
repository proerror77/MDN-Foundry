import { syncStateLabel, syncTime } from './sync-status.js';

export function schemaHasProperty(schema, name) {
  if (!schema || typeof schema !== 'object') return false;
  if (schema.properties && typeof schema.properties === 'object' && Object.hasOwn(schema.properties, name)) {
    return true;
  }
  const variants = schema.oneOf ?? schema.anyOf;
  return Array.isArray(variants) && variants.some(choice => schemaHasProperty(choice, name));
}

export function buildActionInitial(action, object) {
  if (!object || !action) return {};
  const objectInputs = Array.isArray(action.objectInputs) ? action.objectInputs : [];
  const initial = Object.fromEntries(objectInputs.map(name => [name, object.ref]));
  if (objectInputs.length > 0 && object.revision != null && schemaHasProperty(action.parameters, 'expectedRevision') &&
      !Object.hasOwn(initial, 'expectedRevision')) {
    initial.expectedRevision = object.revision;
  }
  return initial;
}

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
    const matches = (object, view) => object.ref.type === view.objectType &&
      Object.entries(view.where ?? {}).every(([name, value]) =>
        Object.hasOwn(object.properties, name) && object.properties[name] === value);
    function actionForm(view, object, target, refresh) {
      const action = view.action;
      const initial = buildActionInitial(action, object);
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
      const freshness = element('span', { role: 'status', 'aria-live': 'polite' });
      const freshnessBar = element('div', { class: 'toolbar' }, freshness,
        button('刷新数据', () => updateFreshness(true)));
      const results = element('div');
      const detail = element('div');
      let selection = 0;
      const actions = element('div');
      section.append(element('h2', {}, view.title), freshnessBar, results, detail, actions);
      async function inspect(ref) {
        const generation = ++selection;
        const object = await service('read_object', { object: ref });
        if (!detail.isConnected || generation !== selection) return;
        if (!matches(object, view)) { await refresh(); return; }
        const related = installation.views.find(other => other.kind === 'detail' && matches(object, other));
        const display = view.kind === 'list' || view.kind === 'approval_queue' ? (related ?? view) : view;
        const fields = display.columns.map(column => [column, stringify(object.properties[column])]);
        const commands = installation.views.filter(other => other.action && matches(object, other) &&
          !(other.id === view.id && ['action_form', 'approval_queue'].includes(view.kind)));
        detail.replaceChildren(surface(element('h3', {}, display.title + ' · ' + object.ref.id),
          object.revision != null && element('p', { class: 'subtle' }, `${object.ref.type} · 修订 ${object.revision}`),
          table(['属性', '值'], fields),
          commands.map(candidate => button(candidate.title, () =>
            actionForm(candidate, object, actions, refresh)))));
        actions.replaceChildren();
        if (view.action && (view.kind === 'action_form' || view.kind === 'approval_queue')) {
          actionForm(view, object, actions, refresh);
        }
      }
      let pageToken;
      let currentCursor;
      let dataGeneration = 0;
      async function refresh(cursor, keepForm = false) {
        if (!keepForm) selection++;
        if (!section.isConnected) return;
        const generation = ++dataGeneration;
        if (view.kind === 'metric') {
          const metric = await service('aggregate_set', { set: { op: 'query', query }, metrics: { total: { op: 'count' } } });
          if (section.isConnected && generation === dataGeneration) results.replaceChildren(surface(element('p', {}, String(metric.count))));
          return;
        }
        const page = await liveQuery({ ...query, limit: 50, ...(cursor ? { cursor } : {}) });
        if (!section.isConnected || generation !== dataGeneration) return;
        currentCursor = cursor;
        pageToken = page.cursor;
        results.replaceChildren(page.items.length
          ? surface(table(['对象', ...view.columns], page.items.map(object => [
            button(object.ref.id, () => inspect(object.ref)),
            ...view.columns.map(column => stringify(object.properties[column])),
          ])))
          : empty('没有符合条件的对象。'));
        if (!keepForm) {
          detail.replaceChildren();
          actions.replaceChildren();
        }
        if (cursor) results.append(button('首页', () => refresh()));
        if (pageToken) results.append(button('下一页', () => refresh(pageToken)));
        if (view.kind === 'action_form' && view.action && !view.action.objectInputs.length && !actions.childElementCount) {
          actionForm(view, undefined, actions, refresh);
        }
      }
      let previousStatus;
      let lastDataRead = 0;
      const refreshInterval = 30000;
      let pending = false;
      let queuedForce = false;
      let timer;
      async function updateFreshness(force = false) {
        if (!section.isConnected) return;
        if (pending) {
          if (force) queuedForce = true;
          return;
        }
        pending = true;
        clearTimeout(timer);
        let status;
        let runForce = force;
        try {
          for (;;) {
            queuedForce = false;
            try {
              status = await service('get_object_sync_status', { installationId: installation.id, objectType: view.objectType });
            } catch (error) {
              if (error.status === 403 || error.status === 404) {
                if (section.isConnected) container.replaceChildren(heading('业务应用'),
                  empty('此视图已不可用。'), button('重新读取应用列表', () => renderSolutionViews(container, ctx)));
                return;
              }
              status = { state: 'unavailable', capturedAt: null, visibleAsOf: null };
            }
            if (!section.isConnected) return;
            const fingerprint = JSON.stringify([status.state, status.capturedAt, status.visibleAsOf]);
            // A slower input can hold the displayed timestamps fixed while newer rows become visible.
            if (runForce || fingerprint !== previousStatus || Date.now() - lastDataRead >= refreshInterval) {
              const cursor = runForce ? undefined : currentCursor;
              try {
                await refresh(cursor, !runForce && previousStatus !== undefined);
              } catch (error) {
                if (!cursor || ![400, 409].includes(error.status)) throw error;
                await refresh(undefined, true);
              }
              if (!section.isConnected) return;
              lastDataRead = Date.now();
            }
            if (fingerprint !== previousStatus) {
              freshness.replaceChildren(
                element('span', {}, syncStateLabel(status.state)),
                ...(status.capturedAt ? [' · 最近采集批次 ', syncTime(element, status.capturedAt)] : []),
                ...(status.visibleAsOf ? [' · 已确认可查批次 ', syncTime(element, status.visibleAsOf)] : []),
              );
              previousStatus = fingerprint;
            }
            if (!queuedForce || !section.isConnected) break;
            runForce = true;
          }
        } catch (error) {
          freshness.textContent = '数据刷新失败，请重试。';
          previousStatus = undefined;
          if (force) throw error;
        } finally {
          pending = false;
          queuedForce = false;
          const delay = status?.state === 'waiting' || status?.state === 'partial' ? 3000 : refreshInterval;
          if (section.isConnected) timer = setTimeout(poll, delay);
        }
      }
      function poll() {
        if (!section.isConnected) return;
        if (document.hidden) timer = setTimeout(poll, refreshInterval);
        else void updateFreshness();
      }
      await updateFreshness(true);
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
