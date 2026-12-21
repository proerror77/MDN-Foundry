import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, type IncomingMessage, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';
import { join } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import { createHostApp } from '../apps/gateway/host.js';
import {
  computeHostFingerprint,
  createLicenseGate,
  generateLicenseKeyPair,
  issueLicense,
} from '../apps/gateway/license-gate.js';
import { WORKBENCH_MODULES } from '../apps/gateway/ontology-workbench.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import {
  buildAuthorizeUrl,
  createOAuthState,
  createPkceChallenge,
  exchangeAuthorizationCode,
  OAuthError,
  TokenManager,
} from '../packages/sdk/auth.js';
import { OntologyClient, type ObjectSetSubscriptionEvent } from '../packages/sdk/client.js';
import { TypedOntologyClient } from '../packages/sdk/typed-client.js';
import { fixture } from './platform-fixture.js';

function dealOntology(id = 'ReactiveOps'): OntologyDocument {
  return {
    id,
    version: '1.0.0',
    interfaceTypes: [],
    functionTypes: [],
    objectTypes: [
      {
        apiName: 'Deal',
        displayName: 'Deal',
        description: 'Sales deal with classification and cell-masked internal margin',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'dataClassification',
        interfaces: {},
        properties: {
          id: { description: 'Deal ID', required: true, schema: { type: 'string' } },
          title: { description: 'Deal Title', required: true, schema: { type: 'string' } },
          region: { description: 'Sales Region', required: true, schema: { type: 'string' } },
          amount: { description: 'Deal Amount', required: true, schema: { type: 'number' } },
          internalMargin: {
            description: 'Confidential internal margin',
            required: false,
            schema: { type: 'number' },
            classification: { sensitivity: 'RESTRICTED', compartments: ['FINANCE'] },
          },
          dataClassification: {
            description: 'Row classification',
            required: false,
            schema: {
              type: 'object',
              properties: {
                sensitivity: { type: 'string' },
                compartments: { type: 'array', items: { type: 'string' } },
              },
            },
          },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'UpsertDeal',
        description: 'Create a deal',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
            region: { type: 'string' },
            amount: { type: 'number' },
          },
          required: ['id', 'title', 'region', 'amount'],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'Deal', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              title: { parameter: 'title' },
              region: { parameter: 'region' },
              amount: { parameter: 'amount' },
            },
          },
        ],
        result: { type: 'Deal', id: { parameter: 'id' } },
      },
    ],
    linkTypes: [],
    dataSources: [],
  };
}

async function waitForCondition(check: () => boolean, timeoutMs = 6000, intervalMs = 40): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (check()) return;
    await new Promise(resolve => setTimeout(resolve, intervalMs));
  }
  assert.fail(`Condition not met within ${timeoutMs}ms`);
}

test('W2.3 — Reactive Workshop engine: topological propagation, cycle rejection, 10 derived ops, race safety, chart series & static CSP hygiene', async () => {
  const runtimePath = join(process.cwd(), 'apps/ontology-workbench/workshop-runtime.js');
  const widgetHostPath = join(process.cwd(), 'apps/ontology-workbench/widget-host.js');
  const solutionViewsPath = join(process.cwd(), 'apps/ontology-workbench/solution-views.js');

  // 1. Static CSP / zero-innerHTML / zero-SVG / zero-eval audit
  assert.ok(WORKBENCH_MODULES.includes('workshop-runtime.js'), 'WORKBENCH_MODULES must register workshop-runtime.js');
  for (const filePath of [runtimePath, widgetHostPath, solutionViewsPath]) {
    const src = readFileSync(filePath, 'utf8');
    assert.equal(/\binnerHTML\b/.test(src), false, `${filePath} must contain ZERO innerHTML`);
    assert.equal(/\bouterHTML\b/.test(src), false, `${filePath} must contain ZERO outerHTML`);
    assert.equal(/\binsertAdjacentHTML\b/.test(src), false, `${filePath} must contain ZERO insertAdjacentHTML`);
    assert.equal(/\bdocument\.write\b/.test(src), false, `${filePath} must contain ZERO document.write`);
    assert.equal(/<svg\b/i.test(src), false, `${filePath} must contain ZERO inline <svg>`);
    assert.equal(/\beval\s*\(/.test(src), false, `${filePath} must contain ZERO eval()`);
    assert.equal(/\bnew\s+Function\s*\(/.test(src), false, `${filePath} must contain ZERO new Function()`);
  }

  const mod = (await import(pathToFileURL(runtimePath).href)) as {
    validateWorkshopApp: (app: unknown) => { app: unknown; order: string[] };
    topologicalVariableOrder: (variables: unknown[]) => string[];
    evaluateDerivedExpression: (expr: unknown, getVal: (k: string) => unknown) => unknown;
    createReactiveStore: (
      app: unknown,
      opts: {
        queryObjects: (q: Record<string, unknown>) => Promise<{ items: Array<Record<string, unknown>> }>;
        applyAction: (name: string, input: Record<string, unknown>) => Promise<unknown>;
      },
    ) => {
      get: (name: string) => unknown;
      set: (name: string, value: unknown) => Promise<void>;
      snapshot: () => Record<string, unknown>;
      subscribe: (name: string, fn: (val: unknown) => void) => () => void;
      refresh: (vars?: string[]) => Promise<void>;
      executeAction: (widgetId: string, overrides?: Record<string, unknown>) => Promise<{ action: string; input: Record<string, unknown>; result: unknown }>;
    };
    buildChartSeries: (
      objects: unknown[],
      cfg: { chartType?: string; xField?: string; yField?: string; aggOp?: string },
    ) => { chartType: string; points: Array<{ label: string; x: number; y: number; count: number }> };
  };

  // 2. Strict cycle rejection & unknown variable rejection
  assert.throws(
    () =>
      mod.topologicalVariableOrder([
        { name: 'a', kind: 'derived', dependsOn: ['b'], expression: { op: 'coalesce', args: ['b'] } },
        { name: 'b', kind: 'derived', dependsOn: ['a'], expression: { op: 'coalesce', args: ['a'] } },
      ]),
    /cycle|circular/i,
  );
  assert.throws(
    () =>
      mod.topologicalVariableOrder([
        { name: 'self', kind: 'derived', dependsOn: ['self'], expression: { op: 'not', source: 'self' } },
      ]),
    /cycle|circular/i,
  );
  assert.throws(
    () =>
      mod.validateWorkshopApp({
        id: 'bad-ref-app',
        title: 'Bad Ref App',
        variables: [],
        widgets: [
          {
            id: 'm1',
            title: 'Total',
            kind: 'metric-card',
            bindings: { value: 'doesNotExist' },
          },
        ],
      }),
    /unknown|doesNotExist/i,
  );

  // 3. All 10 declarative derived expression ops + prototype pollution safety
  const sampleItems = [
    { ref: { type: 'Deal', id: 'd1' }, properties: { title: 'Alpha', region: 'APAC', amount: 100 } },
    { ref: { type: 'Deal', id: 'd2' }, properties: { title: 'Beta', region: 'APAC', amount: 300 } },
    { ref: { type: 'Deal', id: 'd3' }, properties: { title: 'Gamma', region: 'EMEA', amount: 200 } },
  ];
  const env = new Map<string, unknown>([
    ['deals', sampleItems],
    ['selected', sampleItems[0]],
    ['prefix', 'Deal: '],
    ['empty', null],
    ['flag', false],
    ['targetRegion', 'APAC'],
  ]);
  const getVal = (k: string) => env.get(k);
  assert.equal(mod.evaluateDerivedExpression({ op: 'count', source: 'deals' }, getVal), 3);
  assert.equal(mod.evaluateDerivedExpression({ op: 'sum', source: 'deals', property: 'amount' }, getVal), 600);
  assert.equal(mod.evaluateDerivedExpression({ op: 'avg', source: 'deals', property: 'amount' }, getVal), 200);
  assert.equal(mod.evaluateDerivedExpression({ op: 'min', source: 'deals', property: 'amount' }, getVal), 100);
  assert.equal(mod.evaluateDerivedExpression({ op: 'max', source: 'deals', property: 'amount' }, getVal), 300);
  assert.equal(mod.evaluateDerivedExpression({ op: 'field', source: 'selected', property: 'title' }, getVal), 'Alpha');
  assert.equal(mod.evaluateDerivedExpression({ op: 'field', source: 'selected', property: '__proto__' }, getVal), undefined);
  assert.equal(mod.evaluateDerivedExpression({ op: 'concat', args: ['prefix'], value: 'OK' }, getVal), 'Deal: OK');
  assert.equal(mod.evaluateDerivedExpression({ op: 'coalesce', args: ['empty', 'targetRegion'] }, getVal), 'APAC');
  assert.equal(mod.evaluateDerivedExpression({ op: 'not', source: 'flag' }, getVal), true);
  const filtered = mod.evaluateDerivedExpression(
    { op: 'filterEquals', source: 'deals', property: 'region', value: 'APAC' },
    getVal,
  ) as unknown[];
  assert.equal(filtered.length, 2);

  // 4. Reactive store cascade + race-safe generation tokens + action execution & refreshVars
  const appSpec = {
    id: 'deals-command',
    title: 'Deals Command Center',
    version: '1.0.0',
    variables: [
      { name: 'dealFilter', kind: 'filter', objectType: 'Deal', defaultValue: {} },
      { name: 'deals', kind: 'objectSet', objectType: 'Deal', filterVar: 'dealFilter', limit: 100 },
      { name: 'dealCount', kind: 'derived', dependsOn: ['deals'], expression: { op: 'count', source: 'deals' } },
      { name: 'totalRevenue', kind: 'derived', dependsOn: ['deals'], expression: { op: 'sum', source: 'deals', property: 'amount' } },
      { name: 'selectedDeal', kind: 'objectRef', objectType: 'Deal', defaultValue: null },
      { name: 'selectedTitle', kind: 'derived', dependsOn: ['selectedDeal'], expression: { op: 'field', source: 'selectedDeal', property: 'title' } },
    ],
    widgets: [
      {
        id: 'filters',
        title: 'Filter Deals',
        kind: 'filter-bar',
        objectType: 'Deal',
        bindings: {},
        outputs: { filter: 'dealFilter' },
        config: { filterFields: ['region'] },
      },
      {
        id: 'tbl',
        title: 'Deals Table',
        kind: 'table',
        objectType: 'Deal',
        columns: ['title', 'region', 'amount'],
        bindings: { objects: 'deals' },
        outputs: { selected: 'selectedDeal' },
      },
      {
        id: 'kpi',
        title: 'Total Revenue',
        kind: 'metric-card',
        bindings: { value: 'totalRevenue' },
        config: { format: 'currency', unit: 'USD' },
      },
      {
        id: 'rev-chart',
        title: 'By Region',
        kind: 'chart',
        bindings: { objects: 'deals' },
        config: { chartType: 'bar', xField: 'region', yField: 'amount', aggOp: 'sum' },
      },
      {
        id: 'inspector',
        title: 'Selected Deal',
        kind: 'object-view',
        objectType: 'Deal',
        bindings: { object: 'selectedDeal' },
      },
      {
        id: 'approve-btn',
        title: 'Approve Deal',
        kind: 'action-button',
        action: 'ApproveDeal',
        bindings: { object: 'selectedDeal' },
        config: {
          label: 'Approve Selected',
          actionParamBindings: { dealTitle: 'selectedTitle', dealRef: 'selectedDeal' },
          refreshVars: ['deals'],
        },
      },
    ],
  };

  let queryCount = 0;
  let releaseFirstQuery: (() => void) | null = null;
  const actionCalls: Array<{ action: string; input: Record<string, unknown> }> = [];
  const store = mod.createReactiveStore(appSpec, {
    queryObjects: async (q) => {
      queryCount += 1;
      const where = (q.where ?? {}) as Record<string, unknown>;
      if (where.region === 'SLOW_OLD') {
        await new Promise<void>(resolve => { releaseFirstQuery = resolve; });
        return { items: [sampleItems[2]!] };
      }
      if (where.region === 'APAC') {
        return { items: sampleItems.filter(d => d.properties.region === 'APAC') };
      }
      return { items: sampleItems };
    },
    applyAction: async (action, input) => {
      actionCalls.push({ action, input });
      return { ok: true };
    },
  });

  const observedTotals: unknown[] = [];
  store.subscribe('totalRevenue', (val) => observedTotals.push(val));

  // Trigger a slow filter change followed immediately by a newer filter change (race safety!)
  const slowPromise = store.set('dealFilter', { region: 'SLOW_OLD' });
  await store.set('dealFilter', { region: 'APAC' });
  assert.equal(store.get('dealCount'), 2);
  assert.equal(store.get('totalRevenue'), 400);
  // Release the stale slow query — it MUST NOT clobber the newer APAC state!
  if (releaseFirstQuery) (releaseFirstQuery as () => void)();
  await slowPromise;
  assert.equal(store.get('dealCount'), 2);
  assert.equal(store.get('totalRevenue'), 400);
  assert.ok(observedTotals.includes(400));

  // Selecting a row updates selectedTitle & executes action with resolved bindings + refreshes deals
  await store.set('selectedDeal', sampleItems[1]);
  assert.equal(store.get('selectedTitle'), 'Beta');
  const beforeActionQueries = queryCount;
  await store.executeAction('approve-btn');
  assert.equal(actionCalls.length, 1);
  assert.equal(actionCalls[0]!.action, 'ApproveDeal');
  assert.equal(actionCalls[0]!.input.dealTitle, 'Beta');
  assert.ok(queryCount > beforeActionQueries, 'Action execution must refresh configured refreshVars');

  // 5. Chart series aggregation across bar, line, scatter
  const barSeries = mod.buildChartSeries(sampleItems, { chartType: 'bar', xField: 'region', yField: 'amount', aggOp: 'sum' });
  assert.equal(barSeries.chartType, 'bar');
  const apacBar = barSeries.points.find(p => p.label === 'APAC');
  assert.equal(apacBar?.y, 400);
  assert.equal(apacBar?.count, 2);

  const scatterSeries = mod.buildChartSeries(sampleItems, { chartType: 'scatter', xField: 'amount', yField: 'amount' });
  assert.equal(scatterSeries.chartType, 'scatter');
  assert.equal(scatterSeries.points.length, 3);
});

test('W2.4a — OSDK OAuth2 PKCE (S256), Authorize URL validation, Code Exchange & TokenManager Single-Flight Auto-Refresh', async t => {
  // 1. PKCE S256 verifier/challenge & state generation
  const pkce = await createPkceChallenge();
  assert.equal(pkce.codeChallengeMethod, 'S256');
  assert.match(pkce.codeVerifier, /^[A-Za-z0-9._~-]{43,128}$/);
  const expectedChallenge = createHash('sha256')
    .update(pkce.codeVerifier, 'utf8')
    .digest('base64')
    .replaceAll('+', '-')
    .replaceAll('/', '_')
    .replace(/=+$/, '');
  assert.equal(pkce.codeChallenge, expectedChallenge);
  const state = createOAuthState();
  assert.ok(state.length >= 20);

  // 2. buildAuthorizeUrl validation & encoding
  const authUrl = new URL(
    buildAuthorizeUrl({
      authorizeEndpoint: 'https://auth.example.com/oauth2/authorize',
      clientId: 'osdk-app-1',
      redirectUri: 'https://app.example.com/callback',
      codeChallenge: pkce.codeChallenge,
      scope: ['ontology:read', 'ontology:write'],
      state,
      extraParams: { prompt_hint: 'work', response_type: 'token' }, // core params cannot be overridden!
    }),
  );
  assert.equal(authUrl.searchParams.get('response_type'), 'code');
  assert.equal(authUrl.searchParams.get('client_id'), 'osdk-app-1');
  assert.equal(authUrl.searchParams.get('code_challenge'), pkce.codeChallenge);
  assert.equal(authUrl.searchParams.get('code_challenge_method'), 'S256');
  assert.equal(authUrl.searchParams.get('scope'), 'ontology:read ontology:write');
  assert.equal(authUrl.searchParams.get('state'), state);
  assert.equal(authUrl.searchParams.get('prompt_hint'), 'work');

  assert.throws(
    () =>
      buildAuthorizeUrl({
        authorizeEndpoint: 'http://remote.example.com/authorize',
        clientId: 'c1',
        redirectUri: 'https://app.example.com/cb',
        codeChallenge: pkce.codeChallenge,
      }),
    /https/i,
  );

  // 3. Real local HTTP OAuth token server: authorization_code exchange + single-flight refresh_token
  let refreshCalls = 0;
  const oauthServer = createServer(async (req: IncomingMessage, res: ServerResponse) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk));
    const form = new URLSearchParams(Buffer.concat(chunks).toString('utf8'));
    const grantType = form.get('grant_type');
    if (grantType === 'authorization_code') {
      if (form.get('code') !== 'auth-code-123' || form.get('code_verifier') !== pkce.codeVerifier) {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'invalid_grant', error_description: 'PKCE verifier mismatch' }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(
        JSON.stringify({
          access_token: 'access-v1',
          token_type: 'Bearer',
          expires_in: 60,
          refresh_token: 'refresh-v1',
          scope: 'ontology:read',
        }),
      );
      return;
    }
    if (grantType === 'refresh_token') {
      refreshCalls += 1;
      await new Promise(resolve => setTimeout(resolve, 40));
      if (form.get('refresh_token') !== 'refresh-v1') {
        res.writeHead(400, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ error: 'invalid_grant' }));
        return;
      }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(
        JSON.stringify({
          access_token: `access-v${refreshCalls + 1}`,
          token_type: 'Bearer',
          expires_in: 3600,
          refresh_token: `refresh-v${refreshCalls + 1}`,
        }),
      );
      return;
    }
    res.writeHead(400, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ error: 'unsupported_grant_type' }));
  });
  oauthServer.listen(0, '127.0.0.1');
  await once(oauthServer, 'listening');
  t.after(() => new Promise<void>(resolve => { oauthServer.closeAllConnections(); oauthServer.close(() => resolve()); }));
  const tokenEndpoint = `http://127.0.0.1:${(oauthServer.address() as AddressInfo).port}/oauth/token`;

  let fakeNow = 1_700_000_000_000;
  await assert.rejects(
    () =>
      exchangeAuthorizationCode({
        tokenEndpoint,
        clientId: 'osdk-app-1',
        code: 'wrong-code',
        redirectUri: 'https://app.example.com/callback',
        codeVerifier: pkce.codeVerifier,
        now: () => fakeNow,
      }),
    (err: unknown) => err instanceof OAuthError && err.status === 400 && err.oauthError === 'invalid_grant',
  );

  const initialToken = await exchangeAuthorizationCode({
    tokenEndpoint,
    clientId: 'osdk-app-1',
    code: 'auth-code-123',
    redirectUri: 'https://app.example.com/callback',
    codeVerifier: pkce.codeVerifier,
    now: () => fakeNow,
  });
  assert.equal(initialToken.accessToken, 'access-v1');
  assert.equal(initialToken.refreshToken, 'refresh-v1');
  assert.equal(initialToken.expiresAt, fakeNow + 60_000);

  const updates: string[] = [];
  const manager = new TokenManager({
    tokenEndpoint,
    clientId: 'osdk-app-1',
    initialToken,
    refreshLeewayMs: 15_000,
    now: () => fakeNow,
    onTokenUpdate: tok => updates.push(tok.accessToken),
  });

  // Never leaks raw secrets on JSON.stringify
  const serialized = JSON.stringify(manager);
  assert.equal(serialized.includes('access-v1'), false);
  assert.equal(serialized.includes('refresh-v1'), false);

  // Valid token returns cached without refresh
  assert.equal(await manager.getAccessToken(), 'access-v1');
  assert.equal(refreshCalls, 0);

  // Advance clock into refresh leeway -> 10 concurrent callers execute ONLY 1 refresh!
  fakeNow += 50_000;
  const provider = manager.asTokenProvider();
  const results = await Promise.all(Array.from({ length: 10 }, () => provider()));
  assert.equal(refreshCalls, 1, 'Single-flight TokenManager must deduplicate concurrent refreshes');
  assert.ok(results.every(tok => tok === 'access-v2'));
  assert.deepEqual(updates, ['access-v2']);
});

test('W2.4b — Real-Time ObjectSet SSE Subscriptions (PG LISTEN + per-event CBAC/row/cell masking + zero forbidden ID leaks + OSDK subscribe)', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = dealOntology('SubOps');
  const modelDef = new Ontology(doc);
  const runtime = assembleRuntime(f.db, doc.functionTypes, new Map());
  const metadata = new Metadata(f.db, doc.id);

  const alice: Principal = { owner: 'user:sub-alice', scopes: ['ontology:read', 'ontology:write'] };
  const bob: Principal = { owner: 'user:sub-bob', scopes: ['ontology:read', 'ontology:write'] };

  const adminAccessGrants = [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ];
  // Mask `internalMargin` via property_security BEFORE granting/loading Access so caches observe it!
  await f.db.query(
    `INSERT INTO ${f.schema}.property_security(ontology, type, property)
     VALUES ($1, 'Deal', 'internalMargin')
     ON CONFLICT (ontology, type, property) DO NOTHING`,
    [doc.id],
  );
  // Bob holds SECRET and FINANCE markings; Alice holds NEITHER!
  await f.db.query(
    `INSERT INTO ${f.schema}.security_memberships(subject, kind, name)
     VALUES ($1, 'marking', 'SECRET'), ($1, 'marking', 'FINANCE')
     ON CONFLICT DO NOTHING`,
    [bob.owner],
  );
  await setGrants(f.db, alice.owner, adminAccessGrants);
  await setGrants(f.db, bob.owner, [
    ...adminAccessGrants,
    { resource: resource(doc.id, 'property', 'Deal/internalMargin'), permission: 'view_property' as const },
  ]);

  const published = await metadata.publish(doc, runtime, await Access.load(f.db, alice));

  // Seed initial APAC deal for Alice (with internalMargin that MUST be cell-masked for Alice!)
  const aliceObjects = new Objects(f.db, published, await Access.load(f.db, alice));
  await aliceObjects.create(
    { type: 'Deal', id: 'deal-init-1' },
    { id: 'deal-init-1', title: 'Initial APAC', region: 'APAC', amount: 120, internalMargin: 42 },
  );

  // Seed a SECRET deal owned by Alice (Alice cannot see SECRET compartment!) and a private deal owned by Bob
  await f.db.query(
    `INSERT INTO ${f.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'SECRET') ON CONFLICT DO NOTHING`,
    [alice.owner],
  );
  await f.db.query(`UPDATE ${f.schema}.security_epoch SET epoch = epoch + 1 WHERE singleton = true`);
  const aliceSecretWriter = new Objects(f.db, published, await Access.load(f.db, alice));
  await aliceSecretWriter.create(
    { type: 'Deal', id: 'deal-secret-1' },
    {
      id: 'deal-secret-1',
      title: 'Classified APAC',
      region: 'APAC',
      amount: 9999,
      internalMargin: 99,
      dataClassification: { sensitivity: 'RESTRICTED', compartments: ['SECRET'] },
    },
  );
  // Remove Alice's SECRET marking before she subscribes (bump grants to flush Access cache cleanly)
  await f.db.query(
    `DELETE FROM ${f.schema}.security_memberships WHERE subject = $1 AND kind = 'marking' AND name = 'SECRET'`,
    [alice.owner],
  );
  await setGrants(f.db, alice.owner, adminAccessGrants);

  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>(resolve => probe.close(() => resolve()));

  const publicUrl = `http://127.0.0.1:${port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_PG_SCHEMA: f.schema,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'sub-dev-token-0123456789abcdef0123456789',
    HOST: '127.0.0.1',
    PORT: String(port),
    PUBLIC_URL: publicUrl,
  });
  const host = createHostApp(
    config,
    f.db,
    { ...runtime, projectTaskResult: v => v },
    doc.id,
    async tok => {
      if (tok === 'alice') return alice;
      if (tok === 'bob') return bob;
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(port, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    host.closeSubscriptions();
    await new Promise<void>(resolve => {
      server.closeAllConnections();
      server.close(() => resolve());
    });
  });

  const client = new OntologyClient({ baseUrl: publicUrl, token: 'alice', ontology: doc.id });
  const events: ObjectSetSubscriptionEvent[] = [];
  const sub = client
    .objectSet('Deal')
    .where({ region: 'APAC' })
    .subscribe(
      {
        onEvent: ev => {
          events.push(ev);
        },
      },
      { heartbeatMs: 250, pollIntervalMs: 150 },
    );

  await sub.ready;
  assert.equal(host.activeSubscriptions(), 1);

  // 1. Initial event contains ONLY deal-init-1 (NOT deal-secret-1) and internalMargin is cell-masked!
  const initialEv = events.find(e => e.type === 'initial');
  assert.ok(initialEv && initialEv.type === 'initial');
  assert.equal(initialEv.items.length, 1);
  assert.equal(initialEv.items[0]!.ref.id, 'deal-init-1');
  assert.equal(initialEv.items[0]!.properties.internalMargin, null, 'Cell-masked property MUST be masked to null in SSE initial');

  // 2. Adding an authorized APAC deal emits `added` (still cell-masked!)
  const aliceLive = new Objects(f.db, published, await Access.load(f.db, alice));
  await aliceLive.create(
    { type: 'Deal', id: 'deal-live-2' },
    { id: 'deal-live-2', title: 'Live Added APAC', region: 'APAC', amount: 550, internalMargin: 88 },
  );
  await waitForCondition(() => events.some(e => e.type === 'added' && e.object.ref.id === 'deal-live-2'));
  const addedEv = events.find(e => e.type === 'added' && e.object.ref.id === 'deal-live-2');
  assert.ok(addedEv && addedEv.type === 'added');
  assert.equal(addedEv.object.properties.amount, 550);
  assert.equal(addedEv.object.properties.internalMargin, null, 'Cell-masked property MUST be masked to null in SSE added');

  // 3. Modifying the authorized deal emits `modified`
  await aliceLive.edit({ type: 'Deal', id: 'deal-live-2' }, 1, { amount: 775 });
  await waitForCondition(() => events.some(e => e.type === 'modified' && e.object.ref.id === 'deal-live-2'));
  const modEv = events.find(e => e.type === 'modified' && e.object.ref.id === 'deal-live-2');
  assert.ok(modEv && modEv.type === 'modified');
  assert.equal(modEv.object.properties.amount, 775);

  // 4. Bob creating/editing/deleting his private APAC deal MUST NOT leak ANY event to Alice!
  const bobLive = new Objects(f.db, published, await Access.load(f.db, bob));
  await bobLive.create(
    { type: 'Deal', id: 'deal-bob-private' },
    { id: 'deal-bob-private', title: 'Bob Secret Deal', region: 'APAC', amount: 12345, internalMargin: 50 },
  );
  await bobLive.edit({ type: 'Deal', id: 'deal-bob-private' }, 1, { amount: 54321 });
  await bobLive.remove({ type: 'Deal', id: 'deal-bob-private' }, 2);

  // 5. Updating deal-live-2 out of APAC region emits `removed`
  await aliceLive.edit({ type: 'Deal', id: 'deal-live-2' }, 2, { region: 'EMEA' });
  await waitForCondition(() => events.some(e => e.type === 'removed' && e.ref.id === 'deal-live-2'));

  // 6. Heartbeat arrives cleanly
  await waitForCondition(() => events.some(e => e.type === 'heartbeat'));

  // Verify ZERO forbidden IDs (deal-secret-1 or deal-bob-private) EVER appeared in any event!
  const serializedEvents = JSON.stringify(events);
  assert.equal(serializedEvents.includes('deal-secret-1'), false, 'Forbidden SECRET object ID must never leak');
  assert.equal(serializedEvents.includes('deal-bob-private'), false, 'Other-owner object ID must never leak');

  sub.close();
  await sub.done;
  await waitForCondition(() => host.activeSubscriptions() === 0);

  // 7. TypedObjectSet.subscribe + live permission revocation closes stream with error
  type DealBindings = {
    objects: {
      Deal: { id: string; title: string; region: string; amount: number };
    };
    functions: Record<string, never>;
    actions: Record<string, never>;
  };
  const typedClient = new TypedOntologyClient<DealBindings>(client);
  let revokedError: Error | null = null;
  const sub2 = typedClient
    .objectSet('Deal')
    .where({ region: 'APAC' })
    .subscribe(
      {
        onError: err => {
          revokedError = err;
        },
      },
      { heartbeatMs: 1000, pollIntervalMs: 120 },
    );
  await sub2.ready;
  // Revoke Alice's view_objects grant on Deal while subscription is open!
  await setGrants(f.db, alice.owner, [{ resource: doc.id, permission: 'view_definition' }]);
  await assert.rejects(() => sub2.done, /PERMISSION_DENIED|revoked/i);
  assert.ok(revokedError !== null);
  await waitForCondition(() => host.activeSubscriptions() === 0);

  // 8. Re-subscribing after `view_objects` revocation fails closed upfront with HTTP 403
  const subDenied = client.objectSet('Deal').subscribe({});
  await assert.rejects(() => subDenied.ready, (err: unknown) => (err as { status?: number })?.status === 403);
  await assert.rejects(() => subDenied.done, (err: unknown) => (err as { status?: number })?.status === 403);
  assert.equal(host.activeSubscriptions(), 0);
});

test('W2.1-REST — Gateway /api/v2/datasets/* full CRUD/branch/tx/view/diff REST + CBAC + LicenseGate pipelineBuilder entitlement', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = dealOntology('DatasetRestOps');
  const modelDef = new Ontology(doc);
  const runtime = assembleRuntime(f.db, doc.functionTypes, new Map());
  const metadata = new Metadata(f.db, doc.id);

  const owner: Principal = { owner: 'user:ds-owner', scopes: ['ontology:read', 'ontology:write'] };
  const outsider: Principal = { owner: 'user:ds-outsider', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, owner.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await setGrants(f.db, outsider.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'view_definition' },
  ]);
  await metadata.publish(doc, runtime, await Access.load(f.db, owner));

  const keys = generateLicenseKeyPair();
  const fp = computeHostFingerprint();
  const now = new Date();
  const exp = new Date(now.getTime() + 86_400_000);

  const startHostWithModules = async (modules: string[]) => {
    const license = issueLicense(
      {
        customer: 'acme',
        tenantId: 'tenant-acme',
        product: 'mdn-foundry',
        edition: 'enterprise',
        issuedAt: now.toISOString(),
        notBefore: now.toISOString(),
        expiresAt: exp.toISOString(),
        gracePeriodHours: 24,
        entitlements: Object.fromEntries(modules.map(m => [m, true])),
        binding: { mode: 'strict', machineFingerprint: fp },
      },
      keys.privateKeyPem,
      keys.keyId,
    );
    const gate = createLicenseGate({
      required: true,
      strictEntitlements: true,
      license,
      publicKey: keys.publicKeyPem,
    });
    const probe = createServer();
    probe.listen(0, '127.0.0.1');
    await once(probe, 'listening');
    const { port } = probe.address() as AddressInfo;
    await new Promise<void>(resolve => probe.close(() => resolve()));
    const publicUrl = `http://127.0.0.1:${port}`;
    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
      EIGOS_PG_SCHEMA: f.schema,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: 'ds-rest-token-0123456789abcdef0123456789',
      HOST: '127.0.0.1',
      PORT: String(port),
      PUBLIC_URL: publicUrl,
    });
    const host = createHostApp(
      config,
      f.db,
      { ...runtime, projectTaskResult: v => v },
      doc.id,
      async tok => {
        if (tok === 'owner') return owner;
        if (tok === 'outsider') return outsider;
        throw new Error('Unauthorized');
      },
      undefined,
      { licenseGate: gate },
    );
    const server = host.app.listen(port, '127.0.0.1');
    await once(server, 'listening');
    t.after(async () => {
      host.closeSubscriptions();
      await new Promise<void>(resolve => {
        server.closeAllConnections();
        server.close(() => resolve());
      });
    });
    return { publicUrl };
  };

  // 1. Without pipelineBuilder module -> LicenseGate denies /api/v2/datasets with 403!
  const deniedHost = await startHostWithModules([]);
  const deniedRes = await fetch(`${deniedHost.publicUrl}/api/v2/datasets`, {
    headers: { Authorization: 'Bearer owner' },
  });
  assert.equal(deniedRes.status, 403);
  const deniedBody = (await deniedRes.json()) as { code?: string; module?: string };
  assert.equal(deniedBody.code, 'license_entitlement_denied');

  // 2. With pipelineBuilder module -> full REST lifecycle works!
  const okHost = await startHostWithModules(['pipelineBuilder']);
  const createRes = await fetch(`${okHost.publicUrl}/api/v2/datasets`, {
    method: 'POST',
    headers: { Authorization: 'Bearer owner', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      name: 'sales_staging',
      primaryKey: ['id'],
      schema: {
        columns: [
          { name: 'id', type: 'string', nullable: false },
          { name: 'amount', type: 'number', nullable: false },
        ],
      },
    }),
  });
  assert.equal(createRes.status, 201);
  const ds = (await createRes.json()) as { id: string; name: string };
  assert.equal(ds.name, 'sales_staging');

  // Commit SNAPSHOT on master
  const snapTxRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}/transactions`, {
    method: 'POST',
    headers: { Authorization: 'Bearer owner', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      branch: 'master',
      kind: 'SNAPSHOT',
      rows: [
        { id: 'r1', amount: 100.5 },
        { id: 'r2', amount: 200.5 },
      ],
    }),
  });
  assert.equal(snapTxRes.status, 201);

  // Open + abort a transaction cleanly
  const openTxRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}/transactions`, {
    method: 'POST',
    headers: { Authorization: 'Bearer owner', 'Content-Type': 'application/json' },
    body: JSON.stringify({ branch: 'master', kind: 'APPEND', commit: false }),
  });
  assert.equal(openTxRes.status, 201);
  const openTx = (await openTxRes.json()) as { id: string; state: string };
  assert.equal(openTx.state, 'open');

  const abortRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}/transactions/${openTx.id}/abort`, {
    method: 'POST',
    headers: { Authorization: 'Bearer owner', 'Content-Type': 'application/json' },
    body: '{}',
  });
  assert.equal(abortRes.status, 200);
  assert.equal(((await abortRes.json()) as { state: string }).state, 'aborted');

  // Create branch, UPDATE + APPEND on branch, merge back into master, read view & schema diff
  const brRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}/branches`, {
    method: 'POST',
    headers: { Authorization: 'Bearer owner', 'Content-Type': 'application/json' },
    body: JSON.stringify({ branch: 'feature-v2', fromBranch: 'master' }),
  });
  assert.equal(brRes.status, 201);

  const updRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}/transactions`, {
    method: 'POST',
    headers: { Authorization: 'Bearer owner', 'Content-Type': 'application/json' },
    body: JSON.stringify({
      branch: 'feature-v2',
      kind: 'UPDATE',
      rows: [
        { id: 'r2', amount: 250, region: 'APAC' },
        { id: 'r3', amount: 300, region: 'EMEA' },
      ],
      schema: {
        columns: [
          { name: 'id', type: 'string', nullable: false },
          { name: 'amount', type: 'number', nullable: false },
          { name: 'region', type: 'string', nullable: true },
        ],
      },
    }),
  });
  assert.equal(updRes.status, 201);

  const diffRes = await fetch(
    `${okHost.publicUrl}/api/v2/datasets/${ds.id}/schema-diff?fromBranch=master&toBranch=feature-v2`,
    { headers: { Authorization: 'Bearer owner' } },
  );
  assert.equal(diffRes.status, 200);
  const diff = (await diffRes.json()) as { added: Array<{ name: string }>; compatible: boolean };
  assert.equal(diff.compatible, true);
  assert.deepEqual(diff.added.map(c => c.name), ['region']);

  const mergeRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}/branches/merge`, {
    method: 'POST',
    headers: { Authorization: 'Bearer owner', 'Content-Type': 'application/json' },
    body: JSON.stringify({ sourceBranch: 'feature-v2', targetBranch: 'master' }),
  });
  assert.equal(mergeRes.status, 200);

  const viewRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}/branches/master/view`, {
    headers: { Authorization: 'Bearer owner' },
  });
  assert.equal(viewRes.status, 200);
  const view = (await viewRes.json()) as { totalRows: number; rows: Array<Record<string, unknown>> };
  assert.equal(view.totalRows, 3);
  assert.equal(view.rows.find(r => r.id === 'r2')?.amount, 250);

  // Outsider cannot read owner's private dataset -> 404
  const outsiderRes = await fetch(`${okHost.publicUrl}/api/v2/datasets/${ds.id}`, {
    headers: { Authorization: 'Bearer outsider' },
  });
  assert.equal(outsiderRes.status, 404);
});

test('W2.5 — Review regressions: multi-owner NOTIFY wake isolation under FORCE ROW LEVEL SECURITY + Workshop Builder layout/blank-field/400 schema parity', async t => {
  // --- Part A (Finding #3): Workshop Builder default template & normalizeWidgetLayouts match strict server schema ---
  const runtimeUrl = pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/workshop-runtime.js')).href;
  const solutionViewsUrl = pathToFileURL(join(process.cwd(), 'apps/ontology-workbench/solution-views.js')).href;
  const runtimeMod = await import(runtimeUrl);
  const solutionViewsMod = await import(solutionViewsUrl);

  const sampleModel = {
    objectTypes: [
      {
        apiName: 'Deal',
        properties: {
          id: { type: 'string' },
          title: { type: 'string' },
          region: { type: 'string' },
          amount: { type: 'number' },
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'ApproveDeal',
        objectParameters: { deal: 'Deal' },
      },
    ],
  };

  const draft = solutionViewsMod.createDefaultWorkshopAppDraft(sampleModel);
  const validatedDraft = runtimeMod.validateWorkshopApp(draft);
  assert.equal(validatedDraft.valid, true);
  assert.ok(validatedDraft.app.widgets.length >= 4);
  for (const w of validatedDraft.app.widgets) {
    assert.ok(w.layout && typeof w.layout === 'object', `Widget ${w.id} must have complete layout`);
    assert.deepEqual(Object.keys(w.layout).sort(), ['col', 'colSpan', 'row', 'rowSpan']);
    assert.ok(Number.isInteger(w.layout.col) && w.layout.col >= 1 && w.layout.col <= 12);
    assert.ok(Number.isInteger(w.layout.row) && w.layout.row >= 1 && w.layout.row <= 128);
    assert.ok(Number.isInteger(w.layout.colSpan) && w.layout.colSpan >= 1 && w.layout.colSpan <= 12);
    assert.ok(Number.isInteger(w.layout.rowSpan) && w.layout.rowSpan >= 1 && w.layout.rowSpan <= 12);
    assert.notEqual(w.objectType, '');
    assert.notEqual(w.action, '');
  }

  // Partial layout & blank optional fields are normalized cleanly to match strict server Zod schema
  const partialApp = {
    id: 'partial-norm-app',
    title: 'Partial App',
    version: '1.0.0',
    variables: [
      { name: 'noteVar', label: '', kind: 'string' },
      { name: 'refVar', label: '  ', kind: 'objectRef', objectType: '' },
    ],
    widgets: [
      {
        id: 'w-one',
        title: 'One',
        kind: 'metric-card',
        objectType: '',
        bindings: { value: 'noteVar' },
        layout: { colSpan: 8 },
      },
      {
        id: 'w-two',
        title: 'Two',
        kind: 'action-button',
        action: '',
        bindings: {},
        config: { actionParamBindings: { good: 'noteVar', empty: '   ' } },
        layout: { colSpan: 6 },
      },
    ],
  };
  const norm = runtimeMod.validateWorkshopApp(partialApp).app;
  assert.equal('label' in norm.variables[0], false);
  assert.equal('objectType' in norm.variables[1], false);
  assert.equal('objectType' in norm.widgets[0], false);
  assert.equal('action' in norm.widgets[1], false);
  assert.deepEqual(norm.widgets[0].layout, { col: 1, row: 1, colSpan: 8, rowSpan: 1 });
  assert.deepEqual(norm.widgets[1].layout, { col: 1, row: 2, colSpan: 6, rowSpan: 1 });
  assert.deepEqual(norm.widgets[1].config.actionParamBindings, { good: 'noteVar' });

  // Verify solution-views.js no longer swallows HTTP 400 validation errors as missing-service fallback
  const solutionViewsSrc = readFileSync(join(process.cwd(), 'apps/ontology-workbench/solution-views.js'), 'utf8');
  assert.equal(solutionViewsSrc.includes('err?.status === 404 || err?.status === 400'), false);

  // --- Part B (Finding #1): Concurrent multi-owner NOTIFY wake isolation under real FORCE ROW LEVEL SECURITY ---
  const f = await fixture();
  t.after(f.close);

  const doc = dealOntology('SubRlsMultiOwner');
  const modelDef = new Ontology(doc);
  const runtime = assembleRuntime(f.db, doc.functionTypes, new Map());
  const metadata = new Metadata(f.db, doc.id);

  const ownerA: Principal = { owner: 'user:rls-owner-a', scopes: ['ontology:read', 'ontology:write'] };
  const ownerB: Principal = { owner: 'user:rls-owner-b', scopes: ['ontology:read', 'ontology:write'] };
  const grants = [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' as const },
    { resource: doc.id, permission: 'manage_definition' as const },
  ];
  await setGrants(f.db, ownerA.owner, grants);
  await setGrants(f.db, ownerB.owner, grants);
  const published = await metadata.publish(doc, runtime, await Access.load(f.db, ownerA));

  // Enable full Owner Isolation + FORCE ROW LEVEL SECURITY + NOSUPERUSER NOBYPASSRLS database role!
  await installOwnerIsolation(f.db);
  await f.db.query(`
    ALTER TABLE ${f.schema}.objects FORCE ROW LEVEL SECURITY;
    ALTER TABLE ${f.schema}.change_commits FORCE ROW LEVEL SECURITY;
  `);

  const roleName = 'rls_sub_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await f.db.query(`
    CREATE ROLE "${roleName}" LOGIN PASSWORD 'rls-sub-secret' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${f.schema} TO "${roleName}";
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.schema} TO "${roleName}";
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.schema} TO "${roleName}";
  `);
  const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  rlsUrl.username = roleName;
  rlsUrl.password = 'rls-sub-secret';
  const rlsDb = new Database(rlsUrl.toString(), f.schema, f.db.runtimeId, undefined, true);
  t.after(async () => {
    await rlsDb.close();
    await f.db.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${f.schema} FROM "${roleName}"`).catch(() => {});
    await f.db.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${f.schema} FROM "${roleName}"`).catch(() => {});
    await f.db.query(`REVOKE USAGE ON SCHEMA ${f.schema} FROM "${roleName}"`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
  });
  await assertOwnerIsolation(rlsDb);

  // Seed one private deal per owner under strict RLS
  const rlsRuntime = assembleRuntime(rlsDb, doc.functionTypes, new Map());
  await rlsDb.withOwner(ownerA.owner, async () => {
    const aObjs = new Objects(rlsDb, published, await Access.load(rlsDb, ownerA, undefined, [doc.id]));
    await aObjs.create(
      { type: 'Deal', id: 'deal-a-init' },
      { id: 'deal-a-init', title: 'Owner A Initial', region: 'APAC', amount: 100 },
    );
  }, { ontology: doc.id });
  await rlsDb.withOwner(ownerB.owner, async () => {
    const bObjs = new Objects(rlsDb, published, await Access.load(rlsDb, ownerB, undefined, [doc.id]));
    await bObjs.create(
      { type: 'Deal', id: 'deal-b-init' },
      { id: 'deal-b-init', title: 'Owner B Initial', region: 'APAC', amount: 200 },
    );
  }, { ontology: doc.id });

  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>(resolve => probe.close(() => resolve()));
  const publicUrl = `http://127.0.0.1:${port}`;
  const config = readConfig({
    DATABASE_URL: rlsUrl.toString(),
    EIGOS_PG_SCHEMA: f.schema,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'rls-sub-token-0123456789abcdef0123456789',
    HOST: '127.0.0.1',
    PORT: String(port),
    PUBLIC_URL: publicUrl,
  });
  const host = createHostApp(
    config,
    rlsDb,
    { ...rlsRuntime, projectTaskResult: v => v },
    doc.id,
    async tok => {
      if (tok === 'ownerA') return ownerA;
      if (tok === 'ownerB') return ownerB;
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(port, '127.0.0.1');
  await once(server, 'listening');
  t.after(async () => {
    host.closeSubscriptions();
    await new Promise<void>(resolve => {
      server.closeAllConnections();
      server.close(() => resolve());
    });
  });

  const clientA = new OntologyClient({ baseUrl: publicUrl, token: 'ownerA', ontology: doc.id });
  const clientB = new OntologyClient({ baseUrl: publicUrl, token: 'ownerB', ontology: doc.id });
  const eventsA: ObjectSetSubscriptionEvent[] = [];
  const eventsB: ObjectSetSubscriptionEvent[] = [];

  // Owner A subscribes FIRST (initializing the shared PG LISTEN PoolClient inside Owner A's ALS context!).
  // Use a long pollIntervalMs (10s) so refreshes MUST be driven by PG NOTIFY wake, not polling!
  const subA = clientA
    .objectSet('Deal')
    .where({ region: 'APAC' })
    .subscribe({ onEvent: ev => { eventsA.push(ev); } }, { heartbeatMs: 10_000, pollIntervalMs: 10_000 });
  await subA.ready;

  const subB = clientB
    .objectSet('Deal')
    .where({ region: 'APAC' })
    .subscribe({ onEvent: ev => { eventsB.push(ev); } }, { heartbeatMs: 10_000, pollIntervalMs: 10_000 });
  await subB.ready;
  assert.equal(host.activeSubscriptions(), 2);

  // Brief pause so shared PG LISTEN is guaranteed attached before live mutations
  await new Promise(resolve => setTimeout(resolve, 150));

  // Owner B writes a new Deal -> PG NOTIFY wakes Owner B via shared PoolClient opened during Owner A's request!
  await rlsDb.withOwner(ownerB.owner, async () => {
    const bObjs = new Objects(rlsDb, published, await Access.load(rlsDb, ownerB, undefined, [doc.id]));
    await bObjs.create(
      { type: 'Deal', id: 'deal-b-notify-live' },
      { id: 'deal-b-notify-live', title: 'Owner B Live Notify', region: 'APAC', amount: 777 },
    );
  }, { ontology: doc.id });

  // Owner A also writes a new Deal
  await rlsDb.withOwner(ownerA.owner, async () => {
    const aObjs = new Objects(rlsDb, published, await Access.load(rlsDb, ownerA, undefined, [doc.id]));
    await aObjs.create(
      { type: 'Deal', id: 'deal-a-notify-live' },
      { id: 'deal-a-notify-live', title: 'Owner A Live Notify', region: 'APAC', amount: 333 },
    );
  }, { ontology: doc.id });

  // Both owners receive their own NOTIFY-driven live events well under the 10s pollIntervalMs!
  await waitForCondition(() => eventsB.some(e => e.type === 'added' && e.object.ref.id === 'deal-b-notify-live'), 4000);
  await waitForCondition(() => eventsA.some(e => e.type === 'added' && e.object.ref.id === 'deal-a-notify-live'), 4000);

  const jsonA = JSON.stringify(eventsA);
  const jsonB = JSON.stringify(eventsB);
  assert.equal(jsonA.includes('deal-a-init'), true);
  assert.equal(jsonA.includes('deal-a-notify-live'), true);
  assert.equal(jsonA.includes('deal-b-'), false, 'Owner A must NEVER receive Owner B rows under FORCE RLS');
  assert.equal(jsonB.includes('deal-b-init'), true);
  assert.equal(jsonB.includes('deal-b-notify-live'), true);
  assert.equal(jsonB.includes('deal-a-'), false, 'Owner B NOTIFY wake must NEVER read Owner A RLS context');

  subA.close();
  subB.close();
  await Promise.all([subA.done, subB.done]);
  await waitForCondition(() => host.activeSubscriptions() === 0);
});
