import assert from 'node:assert/strict';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { test } from 'node:test';
import express from 'express';
import { mountOntologyWorkbench } from '../apps/gateway/ontology-workbench.js';
import { readConfig } from '../packages/core/config.js';

const sqlStudioDiskPath = join(process.cwd(), 'apps/ontology-workbench/sql-studio.js');

// Minimal DOM shim for headless end-to-end verification of renderSqlStudio without external browser deps.
class MiniNode {
  textContent = '';
}
class MiniText extends MiniNode {
  constructor(text: string) {
    super();
    this.textContent = text;
  }
}
class MiniElement extends MiniNode {
  tagName: string;
  attributes: Record<string, string> = {};
  children: MiniNode[] = [];
  listeners: Record<string, Array<(ev: unknown) => unknown>> = {};
  className = '';
  id = '';
  value = '';
  hidden = false;
  disabled = false;
  selectionStart = 0;
  selectionEnd = 0;

  constructor(tag: string) {
    super();
    this.tagName = tag.toUpperCase();
  }
  setAttribute(k: string, v: string) {
    this.attributes[k] = v;
    if (k === 'id') this.id = v;
    if (k === 'value') this.value = v;
    if (k === 'hidden') this.hidden = true;
  }
  getAttribute(k: string) {
    return this.attributes[k] ?? null;
  }
  matches(selector: string) {
    return selector.split(',').map((s) => s.trim().toUpperCase()).includes(this.tagName);
  }
  addEventListener(type: string, fn: (ev: unknown) => unknown) {
    (this.listeners[type] ??= []).push(fn);
  }
  async dispatch(type: string, event: Record<string, unknown> = {}) {
    const ev = { currentTarget: this, preventDefault() {}, stopPropagation() {}, ...event };
    for (const fn of this.listeners[type] ?? []) {
      await fn(ev);
    }
  }
  append(...nodes: MiniNode[]) {
    this.children.push(...nodes);
  }
  replaceChildren(...nodes: MiniNode[]) {
    this.children = [];
    this.children.push(...nodes);
  }
  focus() {}
  collectText(): string {
    if (this.children.length === 0) return this.textContent;
    return this.children
      .map((c) => (c instanceof MiniElement ? c.collectText() : c.textContent))
      .join(' ');
  }
  findAll(predicate: (el: MiniElement) => boolean): MiniElement[] {
    const out: MiniElement[] = [];
    if (predicate(this)) out.push(this);
    for (const child of this.children) {
      if (child instanceof MiniElement) out.push(...child.findAll(predicate));
    }
    return out;
  }
  findById(id: string): MiniElement | undefined {
    return this.findAll((el) => el.id === id)[0];
  }
}

function createWorkbenchCtx(baseUrl: string, overrides: Record<string, unknown> = {}) {
  const notices: Array<{ message: string; error: boolean }> = [];
  let lastModal: { title: string; content: MiniElement } | null = null;
  let lastDownload: { name: string; data: unknown } | null = null;

  const element = (tag: string, attrs: Record<string, unknown> = {}, ...children: unknown[]) => {
    const node = new MiniElement(tag);
    for (const [key, value] of Object.entries(attrs)) {
      if (key.startsWith('on') && typeof value === 'function') {
        node.addEventListener(key.slice(2), value as (ev: unknown) => unknown);
      } else if (key === 'class') {
        node.className = String(value);
      } else if (key === 'text') {
        node.textContent = String(value);
      } else if (key === 'hidden') {
        node.hidden = Boolean(value);
      } else if (value !== undefined && value !== false) {
        node.setAttribute(key, value === true ? '' : String(value));
      }
    }
    const flat = (items: unknown[]): unknown[] =>
      items.flatMap((x) => (Array.isArray(x) ? flat(x) : [x]));
    for (const child of flat(children)) {
      if (child !== undefined && child !== null && child !== false && child !== true) {
        node.append(child instanceof MiniNode ? child : new MiniText(String(child)));
      }
    }
    return node;
  };

  const button = (label: string, action: (ev: unknown) => unknown, className = '') =>
    element('button', {
      class: className,
      onclick: async (ev: unknown) => {
        await action(ev);
      },
    }, label);

  const select = (options: Array<string | [string, string]>, value: string) => {
    const node = element(
      'select',
      {},
      options.map((opt) => {
        const [k, l] = Array.isArray(opt) ? opt : [opt, opt];
        return element('option', { value: k, selected: String(k) === String(value) }, l);
      }),
    );
    node.value = String(value ?? '');
    return node;
  };

  const field = (label: string, input: MiniElement, hint?: string) =>
    element('div', { class: 'field' }, element('label', {}, label), input, hint && element('small', {}, hint));

  const heading = (title: string, desc?: string, ...actions: unknown[]) =>
    element('div', { class: 'page-heading' }, element('h1', {}, title), desc && element('p', {}, desc), ...actions);

  const surface = (...children: unknown[]) => element('section', { class: 'surface' }, ...children);
  const empty = (text: string) => element('div', { class: 'empty' }, text);
  const notice = (message: string, error = false) => notices.push({ message, error });
  const modal = (title: string, content: MiniElement) => {
    lastModal = { title, content };
  };
  const download = (name: string, data: unknown) => {
    lastDownload = { name, data };
  };
  const fetchImpl = (path: string, init?: RequestInit) => fetch(`${baseUrl}${path}`, init);
  const request = async (path: string) => {
    const res = await fetch(`${baseUrl}${path}`);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return res.json();
  };

  return {
    ctx: {
      element,
      field,
      button,
      heading,
      surface,
      empty,
      notice,
      modal,
      select,
      request,
      download,
      fetchImpl,
      state: {
        token: 'test-bearer-token',
        ontology: 'CommerceOps',
        scenario: null as string | null,
        model: {
          objectTypes: [
            {
              apiName: 'Order',
              displayName: 'Order',
              description: 'Customer order',
              primaryKey: 'id',
              properties: {
                status: { schema: { type: 'string' } },
                amount: { schema: { type: 'number' } },
              },
            },
          ],
          interfaceTypes: [
            {
              apiName: 'Auditable',
              description: 'Auditable entity',
              properties: {
                updatedAt: { schema: { type: 'string' } },
              },
            },
          ],
          linkTypes: [
            {
              apiName: 'OrderToItem',
              description: 'Order contains items',
              from: { type: 'Order', name: 'items', cardinality: 'many' },
              to: { type: 'LineItem', name: 'order', cardinality: 'one' },
              properties: {
                quantity: { schema: { type: 'integer' } },
              },
            },
          ],
        },
      },
      ...overrides,
    },
    getNotices: () => notices,
    getLastModal: () => lastModal,
    getLastDownload: () => lastDownload,
  };
}

test('Ontology Workbench serves SQL Studio assets cleanly and never uses unsafe innerHTML', async (t) => {
  const app = express();
  const config = readConfig({
    DATABASE_URL: 'postgresql://postgres:postgres@127.0.0.1:5432/postgres',
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'dev-workbench-token-'.repeat(2),
  });
  mountOntologyWorkbench(
    app,
    config,
    async () => ({ owner: 'user:wb', scopes: ['ontology:read', 'ontology:write'] }),
    'CommerceOps',
  );
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const htmlRes = await fetch(`${baseUrl}/workbench/`);
  assert.equal(htmlRes.status, 200);
  const html = await htmlRes.text();
  assert.ok(html.includes('data-page="sqlStudio"'), 'HTML must include sqlStudio nav button');

  const jsRes = await fetch(`${baseUrl}/workbench/sql-studio.js`);
  assert.equal(jsRes.status, 200);
  const jsSource = await jsRes.text();
  assert.equal(jsSource, readFileSync(sqlStudioDiskPath, 'utf8'));
  assert.ok(jsSource.includes('export async function renderSqlStudio'), 'sql-studio.js must export renderSqlStudio');
  assert.ok(!/\.innerHTML\b|\.outerHTML\b|insertAdjacentHTML\b/.test(jsSource), 'sql-studio.js must never use innerHTML');

  const coreRes = await fetch(`${baseUrl}/workbench/core.js`);
  assert.equal(coreRes.status, 200);
  const coreSource = await coreRes.text();
  assert.ok(coreSource.includes("import('./sql-studio.js')"), 'core.js must lazy-import sql-studio.js');
  assert.ok(coreSource.includes('sqlStudio: renderSqlStudioPage'), 'core.js must register sqlStudio page');
  assert.ok(coreSource.includes('function ontologyDescribePath()'), 'core.js must build org-scoped /ontology describe paths');
  assert.ok(coreSource.includes("params.set('organization', state.organization)"), 'core.js must forward organization to GET /ontology');
  assert.ok(
    !/request\('\/ontology\/functions',\s*\{\s*ontology:\s*state\.ontology,\s*function:\s*[^,]+,\s*input\s*\}\)/.test(coreSource),
    'core.js /ontology/functions calls must forward state.organization',
  );

  const cssRes = await fetch(`${baseUrl}/workbench/workbench.css`);
  assert.equal(cssRes.status, 200);
  const cssSource = await cssRes.text();
  assert.ok(cssSource.includes('.sql-studio-layout'), 'workbench.css must include SQL Studio styles');
});

test('SQL Studio helpers quote identifiers, build starter queries, infer parameters, and export FunctionType spec', async () => {
  const mod = await import(sqlStudioDiskPath);

  assert.equal(mod.quoteSqlIdentifier('Order'), '"Order"');
  assert.equal(mod.quoteSqlIdentifier('Weird"Col'), '"Weird""Col"');
  assert.equal(mod.formatTableRef('objectType', 'Order'), '"Order"');
  assert.equal(mod.formatTableRef('interface', 'Auditable'), '"Auditable"');
  assert.equal(mod.formatTableRef('linkType', 'OrderToItem'), '"links"."OrderToItem"');

  const objQuery = mod.buildStarterQuery('objectType', {
    apiName: 'Order',
    primaryKey: 'id',
    properties: { status: { schema: { type: 'string' } }, amount: { schema: { type: 'number' } } },
  });
  assert.ok(objQuery.includes('FROM "Order"'));
  assert.ok(objQuery.includes('"id", "status", "amount"'));

  const ifaceQuery = mod.buildStarterQuery('interface', {
    apiName: 'Auditable',
    properties: { updatedAt: { schema: { type: 'string' } } },
  });
  assert.ok(ifaceQuery.includes('"$objectType"'));
  assert.ok(ifaceQuery.includes('FROM "Auditable"'));

  const linkQuery = mod.buildStarterQuery('linkType', {
    apiName: 'OrderToItem',
    properties: { quantity: { schema: { type: 'integer' } } },
  });
  assert.ok(linkQuery.includes('"from_id", "to_id", "quantity"'));
  assert.ok(linkQuery.includes('FROM "links"."OrderToItem"'));

  const sql = `
    -- ignore $commentParam and @commentAt
    /* ignore $blockParam */
    DECLARE @limit INT = 25;
    DECLARE @active BOOLEAN = true;
    DECLARE @minAmount NUMERIC;
    SELECT "$objectType", "id", '$literalParam' AS "tag"
    FROM "Order"
    WHERE "status" = $status AND "amount" >= @minAmount AND "active" = @active
    LIMIT @limit;
  `;
  const inferred = mod.inferSqlParameters(sql);
  assert.deepEqual(inferred.schema.properties.limit, { type: 'integer', default: 25 });
  assert.deepEqual(inferred.schema.properties.active, { type: 'boolean', default: true });
  assert.deepEqual(inferred.schema.properties.minAmount, { type: 'number' });
  assert.deepEqual(inferred.schema.properties.status, { type: 'string' });
  assert.equal(inferred.schema.properties.commentParam, undefined);
  assert.equal(inferred.schema.properties.blockParam, undefined);
  assert.equal(inferred.schema.properties.literalParam, undefined);
  assert.equal(inferred.schema.properties.objectType, undefined);
  assert.deepEqual(new Set(inferred.schema.required), new Set(['minAmount', 'status']));

  const spec = mod.buildOntologySqlFunctionSpec({
    apiName: 'listHighValueOrders',
    description: 'Returns high value orders',
    version: '1.2.0',
    sql,
    maxRows: 100,
    columns: [
      { name: 'id', dataType: 'TEXT' },
      { name: 'amount', dataType: 'NUMERIC' },
    ],
  });
  assert.equal(spec.apiName, 'listHighValueOrders');
  assert.equal(spec.version, '1.2.0');
  assert.deepEqual(spec.implementation, {
    kind: 'ontology_sql',
    sql: sql.trim(),
    maxRows: 100,
  });
  assert.deepEqual(spec.returns, {
    type: 'array',
    items: {
      type: 'object',
      properties: {
        id: { type: ['string', 'null'] },
        amount: { type: ['number', 'null'] },
      },
    },
  });

  const unavailable = mod.formatSqlError(503, { error: 'Native kernel disabled' });
  assert.equal(unavailable.isUnavailable, true);
  assert.ok(unavailable.title.includes('503'));
  assert.equal(mod.formatCellValue(null), '—');
  assert.equal(mod.formatCellValue({ a: 1 }), '{"a":1}');
});

test('SQL Studio end-to-end UI flow executes SQL, renders telemetry/explain/XSS-safe rows, exports FunctionType, and handles 503', async (t) => {
  const mod = await import(sqlStudioDiskPath);
  const app = express();
  app.use(express.json());

  const receivedRequests: Array<{ ontology: string; auth: string | undefined; body: Record<string, unknown> }> = [];
  let failWith503 = false;

  app.get('/ontology/scenarios', (_req, res) => {
    res.json({ items: [{ id: 'scn-1', name: 'Q4 What-If', revision: 3 }] });
  });

  app.post('/api/v2/ontologies/:ontology/sql/query', (req, res) => {
    receivedRequests.push({
      ontology: req.params.ontology,
      auth: req.headers.authorization,
      body: req.body as Record<string, unknown>,
    });
    if (failWith503) {
      res.status(503).json({ error: 'Native kernel SQL engine is disabled' });
      return;
    }
    const isExplain = Boolean((req.body as Record<string, unknown>).explain);
    res.json({
      columns: [
        { name: 'id', dataType: 'TEXT' },
        { name: 'note', dataType: 'TEXT' },
      ],
      rows: [
        { id: 'ord-1', note: '<script>alert("xss")</script>' },
        { id: 'ord-2', note: null },
      ],
      rowCount: 2,
      truncated: true,
      executionMs: 14,
      ...(isExplain ? { explainPlan: 'Seq Scan on "Order" (cost=0.00..12.50 rows=2)' } : {}),
      readEvidence: {
        ontology: req.params.ontology,
        release: 'rel-1234567890',
        objectTypes: ['Order'],
        interfaces: [],
        linkTypes: ['OrderToItem'],
        scenarioId: (req.body as Record<string, unknown>).scenarioId ?? null,
      },
    });
  });

  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const container = new MiniElement('main');
  const { ctx, getLastModal } = createWorkbenchCtx(baseUrl);
  await mod.renderSqlStudio(container, ctx);

  // Verify Schema Explorer populated ObjectTypes, Interfaces, LinkTypes
  const fullText = container.collectText();
  assert.ok(fullText.includes('"Order"'));
  assert.ok(fullText.includes('"Auditable"'));
  assert.ok(fullText.includes('"links"."OrderToItem"'));

  // Select scenario, set parameters, and click Run SQL
  const editor = container.findById('sql-studio-editor')!;
  const params = container.findById('sql-studio-params')!;
  const scenario = container.findById('sql-studio-scenario')!;
  const maxRows = container.findById('sql-studio-max-rows')!;
  const runBtn = container.findById('sql-studio-run')!;
  const explainBtn = container.findById('sql-studio-explain-btn')!;
  const exportBtn = container.findById('sql-studio-export-btn')!;

  editor.value = 'SELECT "id", "note" FROM "Order" WHERE "status" = $status LIMIT 10;';
  params.value = '{"status":"ACTIVE"}';
  scenario.value = 'scn-1';
  maxRows.value = '50';

  await runBtn.dispatch('click');
  assert.equal(receivedRequests.length, 1);
  assert.equal(receivedRequests[0]!.ontology, 'CommerceOps');
  assert.equal(receivedRequests[0]!.auth, 'Bearer test-bearer-token');
  assert.deepEqual(receivedRequests[0]!.body.parameters, { status: 'ACTIVE' });
  assert.equal(receivedRequests[0]!.body.scenarioId, 'scn-1');
  assert.equal(receivedRequests[0]!.body.maxRows, 50);
  assert.equal(receivedRequests[0]!.body.explain, false);

  // Verify telemetry & readEvidence
  const telemetry = container.findById('sql-studio-telemetry')!;
  assert.equal(telemetry.hidden, false);
  const telemetryText = telemetry.collectText();
  assert.ok(telemetryText.includes('2 行'));
  assert.ok(telemetryText.includes('14 ms'));
  assert.ok(telemetryText.includes('结果已截断'));
  assert.ok(telemetryText.includes('ObjectTypes: Order'));
  assert.ok(telemetryText.includes('LinkTypes: OrderToItem'));
  assert.ok(telemetryText.includes('Scenario: scn-1'));

  // Verify XSS payload is rendered strictly as a MiniText node inside <td>, never parsed as a <script> element
  const results = container.findById('sql-studio-results')!;
  const scriptTags = results.findAll((el) => el.tagName === 'SCRIPT');
  assert.equal(scriptTags.length, 0, 'XSS string must never create a <script> element');
  assert.ok(results.collectText().includes('<script>alert("xss")</script>'));

  // Click Explain Plan
  await explainBtn.dispatch('click');
  assert.equal(receivedRequests.length, 2);
  assert.equal(receivedRequests[1]!.body.explain, true);
  const explainHolder = container.findById('sql-studio-explain')!;
  assert.equal(explainHolder.hidden, false);
  assert.ok(explainHolder.collectText().includes('Seq Scan on "Order"'));

  // Click Export as Ontology SQL Function
  await exportBtn.dispatch('click');
  const modalState = getLastModal();
  assert.ok(modalState, 'Export modal must open');
  const pre = modalState!.content.findAll((el) => el.tagName === 'PRE')[0]!;
  const exported = JSON.parse(pre.textContent);
  assert.equal(exported.implementation.kind, 'ontology_sql');
  assert.equal(exported.implementation.maxRows, 50);
  assert.deepEqual(exported.parameters.properties.status, { type: 'string' });
  assert.ok(exported.returns.items.properties.id, 'Exported returns schema should reflect last query columns');

  // Verify graceful 503 error banner when native Kernel is disabled
  failWith503 = true;
  await runBtn.dispatch('click');
  const errorBanner = container.findById('sql-studio-error')!;
  assert.equal(errorBanner.hidden, false);
  assert.ok(errorBanner.className.includes('unavailable'));
  assert.ok(errorBanner.collectText().includes('503'));
});

test('SQL Studio paginates /ontology/scenarios across cursors and always preserves active state.scenario', async (t) => {
  const mod = await import(sqlStudioDiskPath);
  const app = express();
  app.use(express.json());

  const cursorsSeen: Array<string | undefined> = [];
  app.get('/ontology/scenarios', (req, res) => {
    const cursor = typeof req.query.cursor === 'string' ? req.query.cursor : undefined;
    cursorsSeen.push(cursor);
    if (!cursor) {
      res.json({
        items: [{ id: 'scn-page-1', name: 'Page 1 Scenario', revision: 1 }],
        cursor: 'page-2-token',
      });
      return;
    }
    res.json({
      items: [{ id: 'scn-page-2', name: 'Page 2 Scenario', revision: 4 }],
    });
  });

  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // Case 1: Active state.scenario lives on page 2
  const container1 = new MiniElement('main');
  const { ctx: ctx1 } = createWorkbenchCtx(baseUrl);
  ctx1.state.scenario = 'scn-page-2';
  await mod.renderSqlStudio(container1, ctx1);

  assert.deepEqual(cursorsSeen, [undefined, 'page-2-token']);
  const select1 = container1.findById('sql-studio-scenario')!;
  const optionValues1 = select1.findAll((el) => el.tagName === 'OPTION').map((o) => o.getAttribute('value'));
  assert.deepEqual(optionValues1, ['', 'scn-page-1', 'scn-page-2']);
  assert.equal(select1.value, 'scn-page-2');

  // Case 2: Active state.scenario is not returned by /ontology/scenarios (e.g. beyond page cap or fetch error)
  const container2 = new MiniElement('main');
  const { ctx: ctx2 } = createWorkbenchCtx(baseUrl, {
    request: async () => {
      throw new Error('scenarios temporarily unavailable');
    },
  });
  ctx2.state.scenario = 'scn-overflow-999';
  await mod.renderSqlStudio(container2, ctx2);

  const select2 = container2.findById('sql-studio-scenario')!;
  const optionValues2 = select2.findAll((el) => el.tagName === 'OPTION').map((o) => o.getAttribute('value'));
  assert.deepEqual(optionValues2, ['', 'scn-overflow-999']);
  assert.equal(select2.value, 'scn-overflow-999');
});

test('SQL Studio forwards active state.organization on SQL query execution and omits it in private scope', async (t) => {
  const mod = await import(sqlStudioDiskPath);
  const app = express();
  app.use(express.json());

  const seenBodies: Array<Record<string, unknown>> = [];
  app.get('/ontology/scenarios', (_req, res) => res.json({ items: [] }));
  app.post('/api/v2/ontologies/:ontology/sql/query', (req, res) => {
    seenBodies.push(req.body as Record<string, unknown>);
    res.json({
      columns: [{ name: 'ok', dataType: 'INT4' }],
      rows: [{ ok: 1 }],
      rowCount: 1,
      truncated: false,
      executionMs: 2,
      readEvidence: { ontology: req.params.ontology, release: 'rel-org', objectTypes: [], interfaces: [], linkTypes: [], scenarioId: null },
    });
  });

  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  const container = new MiniElement('main');
  const { ctx } = createWorkbenchCtx(baseUrl);
  (ctx.state as Record<string, unknown>).organization = 'org-sql-scope';
  await mod.renderSqlStudio(container, ctx);

  const runBtn = container.findById('sql-studio-run')!;
  await runBtn.dispatch('click');
  assert.equal(seenBodies.length, 1);
  assert.equal(seenBodies[0]!.organization, 'org-sql-scope');

  // Clearing organization scope omits `organization` from subsequent requests.
  (ctx.state as Record<string, unknown>).organization = null;
  await runBtn.dispatch('click');
  assert.equal(seenBodies.length, 2);
  assert.equal(Object.hasOwn(seenBodies[1]!, 'organization'), false);
});
