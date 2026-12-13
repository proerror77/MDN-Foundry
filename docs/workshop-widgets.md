# Workshop widget contract

A solution declares a widget name and column bindings. Only a trusted host can register executable code. Supply `workbench.mountAssets` to createHostApp to serve the host entry and static assets, then call `startWorkbench({widgets: new Map([['map', mount]])})`. Ship the assets with the release and use versioned URLs. A package or overlay may never supply a script URL. The registry runs with application privileges and is unsuitable for untrusted third-party scripts.

A widget view specifies kind `widget`, an objectType, columns and `widget: {name, bindings, refreshSeconds}`. Bindings map local names to authorized columns. A hidden binding suppresses the view. The refresh interval is optional, 5–300 seconds. Rows are the filtered current page, not a complete Object Set. Preview stays read-only. The standard inspector handles related actions.

The synchronous mount function receives a host element and `{signal, select(id)}`. It returns `{update(rows), select?(id)}`. Rows contain ref, revision and cloned fields. Dispose asynchronous work, subscriptions, canvases and GPU resources on abort. Check the signal before rendering asynchronous results. A selection must belong to the current page. Renderer failure falls back to the table. Do not fetch with service credentials, store private rows across views, or change the Workbench CSP.
