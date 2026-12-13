// A trusted renderer is registered by the host. Installed packages contain data bindings only.
export function widgetRows(view, objects) {
  return objects.filter(({ref}) => ref?.type === view.objectType).map(({ref, revision, properties}) => ({
    ref: { type: ref.type, id: ref.id }, revision,
    fields: Object.fromEntries(Object.entries(view.widget.bindings)
      .filter(([,name]) => view.columns.includes(name) && Object.hasOwn(properties, name))
      .map(([key,name]) => [key, structuredClone(properties[name])])),
  }));
}

export function mountWorkshopWidget(results, registry, view, inspect) {
  const host = document.createElement('section');
  host.className = 'workshop-widget';
  host.setAttribute('aria-label', view.title);
  results.before(host);
  const controller = new AbortController();
  let allowed = new Map();
  let renderer;
  const observer = new MutationObserver(() => {
    if (!host.isConnected) {
      observer.disconnect();
      controller.abort();
      allowed.clear();
    }
  });
  observer.observe(document.body, {subtree: true, childList: true});
  function unavailable() {
    controller.abort();
    observer.disconnect();
    host.textContent = '组件不可用，可继续使用对象列表。';
  }
  const mount = registry instanceof Map && registry.get(view.widget.name);
  try {
    if (!mount) unavailable();
    else renderer = mount(host, {
      signal: controller.signal,
      select(id) {
        if (host.isConnected && !controller.signal.aborted && allowed.has(id)) inspect(allowed.get(id));
      },
    });
  } catch { unavailable(); }
  return {
    update(objects) {
      if (controller.signal.aborted) return;
      allowed = new Map(objects.filter(o => o.ref.type === view.objectType).map(o => [o.ref.id, {...o.ref}]));
      try { renderer.update(widgetRows(view, objects)); } catch { unavailable(); }
    },
    select(ref) {
      if (!controller.signal.aborted) {
        try { renderer.select?.(ref.id); } catch { unavailable(); }
      }
    },
  };
}
