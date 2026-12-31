import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { A2A_GATEWAY_ERROR_CODE, A2A, AgentUser, agentCard } from '../apps/gateway/a2a.js';
import { CodeMode } from '../apps/gateway/code-mode.js';
import { createHostApp, type BusinessAdapter } from '../apps/gateway/host.js';
import { Worker } from '../apps/worker/worker.js';
import { readConfig } from '../packages/core/config.js';
import {
  Conflict,
  FunctionFailed,
  InvalidInput,
  PermissionDenied,
  ServiceUnavailable,
  SourceReadFailure,
  Unauthorized,
  type Principal,
} from '../packages/core/identity.js';
import { FunctionHostClient } from '../packages/function-host/client.js';
import { runFunction } from '../packages/function-test/index.js';
import { Ontology } from '../packages/ontology/model.js';
import {
  decisionInterfaces,
  decisionOutcomeObservationInterfaceName,
  decisionRecordInterfaceName,
} from '../packages/ontology/decision-definition.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { expandImports, remapResources } from '../packages/ontology/resource-mapping.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, TaskResult, businessGrants, setGrants } from '../packages/runtime/access.js';
import {
  Accounts,
  accountActionsGroup,
  accountGroup,
  emailDigest,
  hasBetaReadAccess,
  initializeAccounts,
} from '../packages/runtime/accounts.js';
import { Actions } from '../packages/runtime/actions.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ComponentFunctions } from '../packages/runtime/component-functions.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { ExternalOperations, UnknownExternalOperation } from '../packages/runtime/external-operations.js';
import { functionCallbacks } from '../packages/runtime/function-callbacks.js';
import { Functions } from '../packages/runtime/functions.js';
import { HotEdits } from '../packages/runtime/hot-edits.js';
import { Indexing, initializeIndexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { ProviderBudgetExceeded, ProviderResilience } from '../packages/runtime/provider-budgets.js';
import { ResourceReservations } from '../packages/runtime/resource-reservations.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { OntologyClient, OntologyHttpError } from '../packages/sdk/client.js';
import { generateOntologyModulePair, generateOntologyTypes } from '../packages/sdk/generate.js';
import { TypedOntologyClient, type OntologyBindings } from '../packages/sdk/typed-client.js';

const fhBinary = process.env.EIGOS_FUNCTION_HOST_BIN
  ?? [
    resolve('function-host/target/release/eigos-function-host'),
    resolve('function-host/target/debug/eigos-function-host'),
  ].find(existsSync);

const fhFixtures = process.env.EIGOS_FUNCTION_HOST_FIXTURES
  ?? [resolve('function-host/target/fixtures')].find(dir => existsSync(join(dir, 'echo_rust.wasm')));

const skipWasm = !fhBinary || !fhFixtures;

function deferred<T = void>() {
  let resolvePromise!: (value: T | PromiseLike<T>) => void;
  let rejectPromise!: (reason?: unknown) => void;
  const promise = new Promise<T>((res, rej) => {
    resolvePromise = res;
    rejectPromise = rej;
  });
  return { promise, resolve: resolvePromise, reject: rejectPromise };
}

async function openSchema() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_sw_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
    }
  };
  await initializeDatabase(db);
  return { db, schema, close };
}

function withTaskProjection<T extends object>(runtime: T) {
  return { ...runtime, projectTaskResult: (value: unknown) => value };
}

function sdkSampleDoc(): OntologyDocument {
  return {
    id: 'SdkFixture',
    version: '1.2.0',
    objectTypes: [
      {
        apiName: 'Item',
        displayName: 'Item',
        description: 'Catalog item',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {
          Named: {
            properties: { title: 'name' },
            links: {},
            actions: { rename: { action: 'RenameItem', parameters: { item: 'item', name: 'name' } } },
          },
        },
      },
      {
        apiName: 'Category',
        displayName: 'Category',
        description: 'Item category',
        primaryKey: 'id',
        titleProperty: 'label',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          label: { description: 'Label', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'InternalSecret',
        displayName: 'Secret',
        description: 'Unselected object',
        primaryKey: 'id',
        titleProperty: 'code',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          code: { description: 'Code', schema: { type: 'string' }, required: true },
        },
        interfaces: {
          Classified: {
            properties: { code: 'code' },
            links: {},
            actions: {},
          },
        },
      },
    ],
    interfaceTypes: [
      {
        apiName: 'BaseEntity',
        description: 'Root entity interface',
        properties: {},
        optionalProperties: [],
        links: {},
        actions: {},
      },
      {
        apiName: 'Named',
        description: 'Named resource',
        extends: ['BaseEntity'],
        properties: {
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {
          rename: {
            parameters: {
              type: 'object',
              properties: {
                item: {
                  type: 'object',
                  properties: { type: { type: 'string' }, id: { type: 'string' } },
                  required: ['type', 'id'],
                },
                name: { type: 'string' },
              },
              required: ['item', 'name'],
              additionalProperties: false,
            },
            objectParameters: { item: 'Named' },
            required: true,
          },
        },
      },
      {
        apiName: 'Classified',
        description: 'Classified resource (not selected)',
        properties: {
          code: { description: 'Code', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'ItemCategory',
        description: 'Item to category',
        from: { type: 'Item', name: 'category', cardinality: 'one' },
        to: { type: 'Category', name: 'items', cardinality: 'many' },
      },
    ],
    actionTypes: [
      {
        apiName: 'RenameItem',
        description: 'Rename item',
        parameters: {
          type: 'object',
          properties: {
            item: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
            },
            name: { type: 'string' },
          },
          required: ['item', 'name'],
          additionalProperties: false,
        },
        objectParameters: { item: 'Item' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'item' },
            expectedRevision: { literal: 1 },
            properties: { name: { parameter: 'name' } },
          },
        ],
        result: { type: 'Item', id: { parameter: 'item', path: ['id'] } },
      },
    ],
    functionTypes: [],
    dataSources: [],
  };
}

test('SDK: generateOntologyModulePair emits frozen JS bindings, strict ambient .d.ts (zero skipLibCheck), selection-filtered interfaces, and TypedOntologyClient follow overloads', async () => {
  const doc = sdkSampleDoc();
  const selection = { objects: ['Item', 'Category'], actions: ['RenameItem'], functions: [] };
  const pair = generateOntologyModulePair(doc, selection);

  // Selection filters out Classified & InternalSecret while retaining Named + its BaseEntity ancestor.
  assert.doesNotMatch(pair.dts, /\bClassified\b/);
  assert.doesNotMatch(pair.dts, /\bInternalSecret\b/);
  assert.match(pair.dts, /\bNamed\b/);
  assert.match(pair.dts, /\bBaseEntity\b/);
  assert.match(pair.dts, /export declare const publication:/);
  assert.match(pair.dts, /export declare const linkTargets:/);

  // Backward-compatible generateOntologyTypes also filters unselected interfaces.
  const legacyTypes = generateOntologyTypes(doc, selection);
  assert.doesNotMatch(legacyTypes, /\bClassified\b/);
  assert.match(legacyTypes, /export const publication = \{/);

  const dir = await mkdtemp(join(tmpdir(), 'eigos-sdk-pair-'));
  try {
    await writeFile(join(dir, 'bindings.js'), pair.js, 'utf8');
    await writeFile(join(dir, 'bindings.d.ts'), pair.dts, 'utf8');

    // Runtime JS module exports deeply frozen publication and linkTargets.
    const runtimeMod = await import(join(dir, 'bindings.js')) as {
      publication: { id: string; version: string };
      linkTargets: Record<string, Record<string, string>>;
    };
    assert.equal(Object.isFrozen(runtimeMod.publication), true);
    assert.equal(Object.isFrozen(runtimeMod.linkTargets), true);
    assert.equal(Object.isFrozen(runtimeMod.linkTargets.Item), true);
    assert.equal(runtimeMod.linkTargets.Item?.category, 'Category');
    assert.equal(runtimeMod.linkTargets.Category?.items, 'Item');

    // Verify strict ambient .d.ts + TypedOntologyClient overloads compile cleanly WITHOUT --skipLibCheck!
    const sdkClientEntry = resolve('packages/sdk/client.ts');
    const sdkTypedEntry = resolve('packages/sdk/typed-client.ts');
    await writeFile(
      join(dir, 'consumer.ts'),
      [
        `import { OntologyClient } from ${JSON.stringify(sdkClientEntry)};`,
        `import { TypedOntologyClient } from ${JSON.stringify(sdkTypedEntry)};`,
        `import { publication, linkTargets, type Bindings } from './bindings.js';`,
        `export async function check(raw: OntologyClient) {`,
        `  const _id: 'SdkFixture' = publication.id;`,
        `  const withMap = new TypedOntologyClient<Bindings>(raw, linkTargets);`,
        `  const pageA = await withMap.follow({ type: 'Item', id: 'i1' }, 'category');`,
        `  const _catA: string | null | undefined = pageA.items[0]?.properties.label;`,
        `  const withBindings = new TypedOntologyClient<Bindings>(raw, { linkTargets });`,
        `  const pageB = await withBindings.follow({ type: 'Item', id: 'i1' }, 'category');`,
        `  const _catB: string | null | undefined = pageB.items[0]?.properties.label;`,
        `  const withoutTargets = new TypedOntologyClient<Bindings>(raw);`,
        `  const pageExplicit = await withoutTargets.follow({ type: 'Item', id: 'i1' }, 'category', { type: 'Category' });`,
        `  const _catC: string | null | undefined = pageExplicit.items[0]?.properties.label;`,
        `  // @ts-expect-error 1-arg TypedOntologyClient requires { type } in follow() when linkTargets was not supplied`,
        `  await withoutTargets.follow({ type: 'Item', id: 'i1' }, 'category');`,
        `  return [_id, _catA, _catB, _catC];`,
      ].concat('}').join('\n'),
      'utf8',
    );
    await writeFile(
      join(dir, 'tsconfig.json'),
      JSON.stringify({
        compilerOptions: {
          target: 'ES2023',
          module: 'NodeNext',
          moduleResolution: 'NodeNext',
          allowImportingTsExtensions: true,
          typeRoots: [resolve('node_modules/@types')],
          types: ['node'],
          strict: true,
          skipLibCheck: false,
          noEmit: true,
        },
        files: [join(dir, 'consumer.ts')],
      }),
      'utf8',
    );
    execFileSync(process.execPath, [resolve('node_modules/typescript/bin/tsc'), '-p', join(dir, 'tsconfig.json')], {
      stdio: 'pipe',
    });
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

test('SDK: OntologyHttpError surfaces requestId and retryAfter from JSON body or HTTP headers', async () => {
  type TestBindings = OntologyBindings & {
    objects: { Item: { id: string }; Category: { id: string } };
    links: { Item: { category: { link: 'ItemCategory'; target: 'Category'; cardinality: 'one'; direction: 'forward' } } };
    where: { Item: Record<string, never>; Category: Record<string, never> };
    actions: Record<string, never>;
    functions: Record<string, never>;
  };

  let mode: 'rate-limit-header' | 'server-error-body' = 'rate-limit-header';
  const server = createServer((_req, res) => {
    if (mode === 'rate-limit-header') {
      res.writeHead(429, {
        'content-type': 'application/json',
        'x-request-id': 'req-hdr-429',
        'retry-after': '12',
      });
      res.end(JSON.stringify({ error: 'Rate limit exceeded' }));
      return;
    }
    res.writeHead(503, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ error: 'Provider busy', requestId: 'req-body-503', retryAfter: '2026-12-01T00:00:30.000Z' }));
  });
  await new Promise<void>(r => server.listen(0, '127.0.0.1', r));
  const port = (server.address() as AddressInfo).port;
  try {
    const raw = new OntologyClient({ baseUrl: `http://127.0.0.1:${port}`, token: 'test-token' });
    const typed = new TypedOntologyClient<TestBindings>(raw, {
      linkTargets: { Item: { category: 'Category' } },
    });

    await assert.rejects(
      () => raw.query({ type: 'Item' }),
      (err: unknown) => {
        assert.ok(err instanceof OntologyHttpError);
        assert.equal(err.status, 429);
        assert.equal(err.requestId, 'req-hdr-429');
        assert.ok(err.retryAfter && !Number.isNaN(Date.parse(err.retryAfter)));
        return true;
      },
    );

    mode = 'server-error-body';
    await assert.rejects(
      () => typed.follow({ type: 'Item', id: '1' }, 'category'),
      (err: unknown) => {
        assert.ok(err instanceof OntologyHttpError);
        assert.equal(err.status, 503);
        assert.equal(err.requestId, 'req-body-503');
        assert.equal(err.retryAfter, '2026-12-01T00:00:30.000Z');
        return true;
      },
    );
  } finally {
    await new Promise<void>(r => server.close(() => r()));
  }
});

test('CodeMode: 0ms deadlocked promise detection, per-owner concurrency isolation, frozen API without global sendRequest, and warm worker reuse', async () => {
  const codeMode = new CodeMode();
  try {
    // 1. Wrapper isolation & frozen API: no global sendRequest, wrapper-breakout syntax rejected cleanly.
    const check = await codeMode.execute(
      `async (api) => ({
        hasGlobalSend: typeof globalThis.sendRequest !== 'undefined',
        apiFrozen: Object.isFrozen(api),
        items: (await api.query({ type: 'Item' })).items.length,
      })`,
      async () => ({ items: [{ ref: { type: 'Item', id: '1' }, properties: { id: '1', name: 'A' } }] }),
      AbortSignal.timeout(5_000),
      undefined,
      { owner: 'owner-a' },
    );
    assert.deepEqual(check, { hasGlobalSend: false, apiFrozen: true, items: 1 });

    await assert.rejects(
      () => codeMode.execute(
        `async () => 1); return '{"bypass":true}'; //`,
        async () => ({ items: [] }),
        AbortSignal.timeout(5_000),
      ),
      InvalidInput,
    );

    // 2. Deadlocked guest promise fails in <500ms (0ms after pending jobs drain) instead of holding slot for 8,000ms.
    const t0 = performance.now();
    await assert.rejects(
      () => codeMode.execute(
        `async ({ query }) => {
          await query({ type: 'Item' });
          await new Promise(() => {});
          return { unreachable: true };
        }`,
        async () => ({ items: [] }),
        AbortSignal.timeout(8_000),
        undefined,
        { owner: 'owner-a' },
      ),
      (err: unknown) => err instanceof InvalidInput && /never settled/i.test(err.message),
    );
    const elapsed = performance.now() - t0;
    assert.ok(elapsed < 1_000, `Expected 0ms deadlock detection, took ${elapsed.toFixed(1)}ms`);

    // 3. Per-owner concurrency cap (2 per owner): noisy-tenant's 3rd concurrent run gets 503 while quiet-tenant succeeds!
    const hold1 = deferred<void>();
    const hold2 = deferred<void>();
    const entered1 = deferred<void>();
    const entered2 = deferred<void>();
    let seenQueries = 0;

    const slowQuery = async () => {
      seenQueries++;
      if (seenQueries === 1) {
        entered1.resolve();
        await hold1.promise;
      } else if (seenQueries === 2) {
        entered2.resolve();
        await hold2.promise;
      }
      return { items: [] };
    };

    const runA1 = codeMode.execute(
      `async ({ query }) => (await query({ type: 'Item' })).items.length`,
      slowQuery,
      AbortSignal.timeout(5_000),
      undefined,
      { owner: 'noisy-tenant' },
    );
    const runA2 = codeMode.execute(
      `async ({ query }) => (await query({ type: 'Item' })).items.length`,
      slowQuery,
      AbortSignal.timeout(5_000),
      undefined,
      { owner: 'noisy-tenant' },
    );
    try {
      await Promise.all([entered1.promise, entered2.promise]);

      await assert.rejects(
        () => codeMode.execute(
          `async ({ query }) => (await query({ type: 'Item' })).items.length`,
          async () => ({ items: [] }),
          AbortSignal.timeout(5_000),
          undefined,
          { owner: 'noisy-tenant' },
        ),
        ServiceUnavailable,
      );

      const otherTenant = await codeMode.execute(
        `async ({ query }) => ({ tenant: 'quiet-tenant', count: (await query({ type: 'Item' })).items.length })`,
        async () => ({ items: [{ ref: { type: 'Item', id: 'q1' }, properties: { id: 'q1', name: 'Quiet' } }] }),
        AbortSignal.timeout(5_000),
        undefined,
        { owner: 'quiet-tenant' },
      );
      assert.deepEqual(otherTenant, { tenant: 'quiet-tenant', count: 1 });
    } finally {
      hold1.resolve();
      hold2.resolve();
    }
    assert.deepEqual(await Promise.all([runA1, runA2]), [0, 0]);
  } finally {
    await codeMode.close();
  }
});

test('Gateway: execute_ontology_action idempotent retries skip sandbox re-execution after mutation, reject mismatched code, and enforce authorizeMemberSubmission on member execute_ontology/query_ontology', async () => {
  const { db, close } = await openSchema();
  const doc = sdkSampleDoc();
  doc.id = 'Eigos';
  doc.objectTypes.push({
    apiName: 'RestaurantSourceVenue',
    displayName: 'Venue',
    description: 'Member-queryable venue',
    primaryKey: 'id',
    titleProperty: 'name',
    properties: {
      id: { description: 'ID', schema: { type: 'string' }, required: true },
      name: { description: 'Name', schema: { type: 'string' }, required: true },
    },
    interfaces: {},
  });
  let server: ReturnType<ReturnType<typeof createHostApp>['app']['listen']> | undefined;
  const mcpClients: Client[] = [];
  try {
    await initializeAccounts(db);
    const metadata = new Metadata(db, 'Eigos');
    const runtime = withTaskProjection(assembleRuntime(db, [], new Map(), new Map()));
    await setGrants(db, 'publisher', [{ resource: 'Eigos', permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, runtime, publisher);

    const operatorPrincipal: Principal = {
      owner: 'operator-1',
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    await setGrants(db, operatorPrincipal.owner, [
      ...businessGrants(model),
      { resource: 'Eigos', permission: 'view_definition' },
    ]);
    const opAccess = await Access.load(db, operatorPrincipal);
    const opObjects = new Objects(db, model, opAccess);
    await opObjects.create({ type: 'Item', id: 'item-1' }, { id: 'item-1', name: 'BeforeRename' });

    // Configure member account grants + BusinessAdapter (provision before group grants so isOperator stays false).
    const accounts = new Accounts(db, 'open');
    const memberOwner = 'member-owner-1';
    const provisionedMember = await accounts.provision(memberOwner, emailDigest('member1@example.test'));
    assert.equal(typeof provisionedMember, 'object');
    const memberAgentToken = (await accounts.issueAgentToken(memberOwner))!;
    assert.ok(memberAgentToken.startsWith('eigos_agent_'));

    const allGrants = [
      ...businessGrants(model),
      { resource: 'Eigos', permission: 'view_definition' as const },
    ];
    await setGrants(db, `group:${accountGroup}`, allGrants);
    await setGrants(db, `group:${accountActionsGroup}`, allGrants);
    await setGrants(db, memberOwner, allGrants);
    await db.query(
      `INSERT INTO ${db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'group', $2), ($1, 'group', $3) ON CONFLICT DO NOTHING`,
      [memberOwner, accountGroup, accountActionsGroup],
    );

    const memberAccess = await Access.load(db, {
      owner: memberOwner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    });
    await new Objects(db, model, memberAccess).create(
      { type: 'RestaurantSourceVenue', id: 'v-1' },
      { id: 'v-1', name: 'MemberVenue' },
    );

    const business: BusinessAdapter = {
      card: agentCard('http://127.0.0.1'),
      profile() {},
      mountPortal() {},
      mountWorkbench() {},
      instructions: () => 'Synthetic test adapter',
      submitDescription: 'Submit task',
      taskRead: () => false,
      validateQuote() {},
      mountTasks() {},
      registerTools() {},
    };

    const config = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      PUBLIC_URL: 'https://127.0.0.1',
      EIGOS_AUTH_MODE: 'jwt',
      OAUTH_ISSUER: 'https://issuer.example.test/',
      OAUTH_AUDIENCE: 'https://127.0.0.1',
      OAUTH_JWKS_URL: 'https://issuer.example.test/.well-known/jwks.json',
      OAUTH_MEMBER_CLIENT_ID: 'member-portal-client',
      OAUTH_MEMBER_CLIENT_SECRET: 'synthetic-member-portal-secret-1234567890',
      OAUTH_MEMBER_MCP_CLIENT_ID: 'member-mcp-client',
      OAUTH_EXISTING_CLIENT_IDS: 'operator-client',
      EIGOS_PORTAL_SECRET: 'synthetic-portal-secret-1234567890abcdef',
      EIGOS_ACCOUNT_LINK_SECRET: 'synthetic-link-secret-1234567890abcdef',
      EIGOS_ENFORCE_OWNER_RLS: 'true',
      EIGOS_SIGNUP: 'open',
    });

    const host = createHostApp(
      config,
      db,
      runtime,
      'Eigos',
      async token => {
        if (token === 'operator-token') return { ...operatorPrincipal, clientId: 'operator-client' };
        if (token === 'member-oauth') {
          return {
            owner: memberOwner,
            clientId: 'member-mcp-client',
            memberAudience: true,
            issuedAt: Math.floor(Date.now() / 1000) + 5,
            scopes: ['tasks:read', 'tasks:write'],
          };
        }
        throw new Error('invalid token');
      },
      business,
    );
    server = host.app.listen(0, '127.0.0.1');
    await new Promise<void>(r => server!.once('listening', r));
    const port = (server.address() as AddressInfo).port;
    const baseUrl = `http://127.0.0.1:${port}`;

    const connectMcp = async (bearer: string) => {
      const client = new Client({ name: 'test-client', version: '1.0.0' });
      const transport = new StreamableHTTPClientTransport(new URL(`${baseUrl}/mcp`), {
        requestInit: { headers: { authorization: `Bearer ${bearer}`, host: 'gateway.example.test' } },
      });
      await client.connect(transport);
      mcpClients.push(client);
      return client;
    };

    const opMcp = await connectMcp('operator-token');
    const code = `async ({ query, applyAction }) => {
      const page = await query({ type: 'Item' });
      const item = page.items.find(entry => entry.ref.id === 'item-1');
      if (!item || item.properties.name !== 'BeforeRename') {
        throw new Error('Expected pre-mutation state BeforeRename');
      }
      await applyAction({
        action: 'RenameItem',
        input: { item: { type: 'Item', id: 'item-1' }, name: 'AfterRename' },
      });
      return { seenBefore: item.properties.name };
    }`;

    // First submission runs CodeMode and queues task.
    const firstCall = await opMcp.callTool({
      name: 'execute_ontology_action',
      arguments: { requestId: 'idem-req-1', code },
    });
    assert.notEqual(firstCall.isError, true);
    const firstPayload = JSON.parse((firstCall.content[0] as { text: string }).text) as {
      value: { seenBefore: string };
      task: { id: string; state: string };
    };
    assert.deepEqual(firstPayload.value, { seenBefore: 'BeforeRename' });

    // Execute the queued Action on Worker so Item is now 'AfterRename' at revision 2 (re-running code would throw!).
    const worker = new Worker(host.tasks, {
      async run(task, signal) {
        const access = await Access.load(db, { owner: task.owner, scopes: task.scopes });
        const call = task.input.actionInvocation!.action;
        const applied = await runtime.actions.apply(
          access,
          await metadata.get(task.release),
          call.action!,
          call.input,
          task.request_id,
          undefined,
          undefined,
          signal,
        );
        return new TaskResult(applied, access.dataRequirements());
      },
    });
    assert.equal(await worker.runOne(), true);
    const mutated = await opObjects.read({ type: 'Item', id: 'item-1' });
    assert.equal(mutated.properties.name, 'AfterRename');
    assert.equal(mutated.revision, 2);

    // Retry with SAME requestId + SAME code returns cached { value, task } (now completed!) without re-running sandbox!
    const retrySame = await opMcp.callTool({
      name: 'execute_ontology_action',
      arguments: { requestId: 'idem-req-1', code },
    });
    assert.notEqual(retrySame.isError, true);
    const retryPayload = JSON.parse((retrySame.content[0] as { text: string }).text) as {
      value: { seenBefore: string };
      task: { id: string; state: string };
    };
    assert.deepEqual(retryPayload.value, { seenBefore: 'BeforeRename' });
    assert.equal(retryPayload.task.id, firstPayload.task.id);
    assert.equal(retryPayload.task.state, 'completed');

    // Retry with SAME requestId + DIFFERENT code fails with 409 Conflict!
    const retryDiff = await opMcp.callTool({
      name: 'execute_ontology_action',
      arguments: {
        requestId: 'idem-req-1',
        code: `async ({ applyAction }) => { await applyAction({ action: 'RenameItem', input: { item: { type: 'Item', id: 'item-1' }, name: 'Other' } }); return 2; }`,
      },
    });
    assert.equal(retryDiff.isError, true);
    assert.equal((retryDiff.structuredContent as { status?: number })?.status, 409);

    // Regression (PR #343 Finding 7): Concurrent execute_ontology_action calls that both pass findByRequestId()
    // before either submits MUST BOTH return the winning task's persisted codeResult.value (with permission checks),
    // never combining the first task with the losing execution's local value!
    await opObjects.edit({ type: 'Item', id: 'item-1' }, 2, { name: 'RaceValueA' });
    const raceCode = `async ({ query, applyAction }) => {
      const page = await query({ type: 'Item', where: { id: 'item-1' } });
      const item = page.items[0];
      await applyAction({ action: 'RenameItem', input: { item: item.ref, name: 'AfterRace' } });
      return { observedName: item.properties.name };
    }`;
    const origFind = host.tasks.findByRequestId.bind(host.tasks);
    const origSubmit = host.tasks.submit.bind(host.tasks);
    let releaseSecondAfterFirstReads!: () => void;
    const waitFirstReads = new Promise<void>(r => { releaseSecondAfterFirstReads = r; });
    let releaseFirstSubmit!: () => void;
    const waitBothPassedFind = new Promise<void>(r => { releaseFirstSubmit = r; });
    let releaseSecondSubmit!: () => void;
    const waitFirstSubmitted = new Promise<void>(r => { releaseSecondSubmit = r; });
    let findCalls = 0;
    let submitCalls = 0;
    host.tasks.findByRequestId = (async (...args: Parameters<typeof origFind>) => {
      const res = await origFind(...args);
      if (args[1] === 'concurrent-race-req') {
        const myIndex = ++findCalls;
        if (myIndex === 2) {
          // Wait until Request 1 has already queried RaceValueA and reached Tasks.submit(),
          // then mutate item-1 to RaceValueB before Request 2 runs its sandbox query!
          await waitFirstReads;
          await opObjects.edit({ type: 'Item', id: 'item-1' }, 3, { name: 'RaceValueB' });
          releaseFirstSubmit();
        }
      }
      return res;
    }) as typeof origFind;
    host.tasks.submit = (async (...args: Parameters<typeof origSubmit>) => {
      const rawInput = args[1] as { requestId?: string };
      if (rawInput?.requestId === 'concurrent-race-req') {
        const val = (args[2]?.codeExecution?.value as { observedName?: string } | undefined)?.observedName;
        if (val === 'RaceValueA') {
          // Request 1 has observed RaceValueA; let Request 2 pass findByRequestId (seeing no task yet!) and mutate to RaceValueB.
          releaseSecondAfterFirstReads();
          await waitBothPassedFind;
          const task = await origSubmit(...args);
          submitCalls++;
          releaseSecondSubmit();
          return task;
        }
        // Request 2 observed RaceValueB; wait until Request 1 commits so Request 2 hits the concurrent duplicate path!
        await waitFirstSubmitted;
        const task = await origSubmit(...args);
        submitCalls++;
        return task;
      }
      return origSubmit(...args);
    }) as typeof origSubmit;
    try {
      const [race1, race2] = await Promise.all([
        opMcp.callTool({ name: 'execute_ontology_action', arguments: { requestId: 'concurrent-race-req', code: raceCode } }),
        opMcp.callTool({ name: 'execute_ontology_action', arguments: { requestId: 'concurrent-race-req', code: raceCode } }),
      ]);
      assert.equal(submitCalls, 2, 'Both concurrent calls must reach Tasks.submit()');
      assert.notEqual(race1.isError, true);
      assert.notEqual(race2.isError, true);
      const p1 = JSON.parse((race1.content[0] as { text: string }).text) as { value: { observedName: string }; task: { id: string } };
      const p2 = JSON.parse((race2.content[0] as { text: string }).text) as { value: { observedName: string }; task: { id: string } };
      assert.equal(p1.task.id, p2.task.id, 'Both concurrent calls must receive the winning task ID');
      assert.deepEqual(p1.value, { observedName: 'RaceValueA' });
      assert.deepEqual(
        p2.value,
        { observedName: 'RaceValueA' },
        'Losing concurrent call must return winning task persisted codeResult.value, not local RaceValueB',
      );
    } finally {
      host.tasks.findByRequestId = origFind;
      host.tasks.submit = origSubmit;
    }

    // Verify Tasks.submit() duplicate codeExecution path also enforces codeResult.requirements permission checks!
    const winningTaskRow = (
      await db.query<{ code_digest: string; pa_client: string | null }>(
        `SELECT input->>'codeDigest' AS code_digest, input->>'paClient' AS pa_client FROM ${db.schema}.tasks WHERE owner=$1 AND request_id='concurrent-race-req'`,
        [operatorPrincipal.owner],
      )
    ).rows[0]!;
    const submitPrincipal: Principal = {
      ...operatorPrincipal,
      ...(winningTaskRow.pa_client ? { clientId: winningTaskRow.pa_client } : {}),
    };
    await setGrants(db, operatorPrincipal.owner, [{ resource: 'Eigos', permission: 'view_definition' }]);
    await assert.rejects(
      () =>
        host.tasks.submit(
          submitPrincipal,
          { requestId: 'concurrent-race-req', message: 'Execute the selected published Action' },
          {
            codeExecution: {
              digest: 'mismatch-check',
              value: { observedName: 'ShouldBeDenied' },
              requirements: [],
            },
          },
        ),
      Conflict,
    );
    await assert.rejects(
      () =>
        host.tasks.submit(
          submitPrincipal,
          { requestId: 'concurrent-race-req', message: 'Execute the selected published Action' },
          {
            codeExecution: {
              digest: winningTaskRow.code_digest,
              value: { observedName: 'ShouldBeDenied' },
              requirements: [],
            },
          },
        ),
      PermissionDenied,
      'Duplicate codeExecution submit must reject when caller lost access to winning codeResult requirements',
    );
    await setGrants(db, operatorPrincipal.owner, [
      ...businessGrants(model),
      { resource: 'Eigos', permission: 'view_definition' },
    ]);

    // Member account MCP: active member can run execute_ontology & query_ontology; revoking mid-execution is caught by authorizeMemberSubmission!
    const memberMcp = await connectMcp(memberAgentToken);
    const okMemberQuery = await memberMcp.callTool({
      name: 'query_ontology',
      arguments: { query: { type: 'RestaurantSourceVenue' } },
    });
    assert.notEqual(okMemberQuery.isError, true);

    const okMemberExec = await memberMcp.callTool({
      name: 'execute_ontology',
      arguments: { code: `async ({ query }) => (await query({ type: 'RestaurantSourceVenue' })).items.length` },
    });
    assert.notEqual(okMemberExec.isError, true);
    assert.equal(JSON.parse((okMemberExec.content[0] as { text: string }).text), 1);

    await accounts.suspend(memberOwner, 'compliance hold');
    await assert.rejects(() =>
      memberMcp.callTool({ name: 'query_ontology', arguments: { query: { type: 'RestaurantSourceVenue' } } }),
    );
    await assert.rejects(() =>
      memberMcp.callTool({ name: 'execute_ontology', arguments: { code: `async ({ query }) => (await query({ type: 'RestaurantSourceVenue' })).items.length` } }),
    );
  } finally {
    await Promise.allSettled(mcpClients.map(c => c.close()));
    if (server) await new Promise<void>(r => server!.close(() => r()));
    await close();
  }
});

test('A2A: maps 401/403/409/422/429/503 to distinct JSON-RPC error codes and accepts multi-part text + data.action messages', async () => {
  const { db, close } = await openSchema();
  let server: ReturnType<ReturnType<typeof createHostApp>['app']['listen']> | undefined;
  try {
    const doc = sdkSampleDoc();
    const metadata = new Metadata(db, doc.id);
    const runtime = withTaskProjection(assembleRuntime(db, [], new Map(), new Map()));
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, runtime, publisher);

    const principal: Principal = {
      owner: 'a2a-owner',
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    await setGrants(db, principal.owner, businessGrants(model));

    // Direct unit check on A2A error mapping for 401, 403, 409, 422, 429 (with retryAfter), 503.
    const cases: Array<{ err: Error; expectedCode: number; retryAfter?: string }> = [
      { err: new Unauthorized('bad auth'), expectedCode: A2A_GATEWAY_ERROR_CODE.UNAUTHENTICATED },
      { err: new PermissionDenied('denied'), expectedCode: A2A_GATEWAY_ERROR_CODE.PERMISSION_DENIED },
      { err: new Conflict('revision conflict'), expectedCode: A2A_GATEWAY_ERROR_CODE.CONFLICT },
      { err: new FunctionFailed('schema mismatch', 'invalid_schema'), expectedCode: A2A_GATEWAY_ERROR_CODE.UNPROCESSABLE_ENTITY },
      {
        err: new ProviderBudgetExceeded('ProviderX', '2026-12-01T12:00:00.000Z'),
        expectedCode: A2A_GATEWAY_ERROR_CODE.RATE_LIMITED,
        retryAfter: '2026-12-01T12:00:00.000Z',
      },
      { err: new ServiceUnavailable('busy'), expectedCode: A2A_GATEWAY_ERROR_CODE.SERVICE_UNAVAILABLE },
    ];

    for (const c of cases) {
      const fakeTasks = {
        get: async () => { throw c.err; },
      } as unknown as Tasks;
      const handler = new A2A(fakeTasks, agentCard('http://127.0.0.1'), v => v, metadata);
      await assert.rejects(
        () => handler.getTask({ id: randomUUID(), tenant: '' }, { user: new AgentUser(principal) } as never),
        (thrown: unknown) => {
          const rpc = thrown as { envelopeCode?: number; data?: Record<string, unknown> };
          assert.equal(rpc.envelopeCode, c.expectedCode);
          assert.notEqual(rpc.envelopeCode, -32602);
          if (c.retryAfter) {
            assert.equal(rpc.data?.retryAfter, c.retryAfter);
          }
          return true;
        },
      );
    }

    // End-to-end JSON-RPC HTTP check for multi-part SendMessage (text + data.action) AND 409 conflict code!
    const token = 'synthetic-a2a-dev-token-1234567890abcdef';
    const host = createHostApp(
      readConfig({
        DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
        PUBLIC_URL: 'http://127.0.0.1',
        EIGOS_AUTH_MODE: 'development',
        EIGOS_DEV_TOKEN: token,
      }),
      db,
      runtime,
      doc.id,
      async () => principal,
    );
    server = host.app.listen(0, '127.0.0.1');
    await new Promise<void>(r => server!.once('listening', r));
    const port = (server.address() as AddressInfo).port;

    const postA2a = async (body: unknown) => {
      const res = await fetch(`http://127.0.0.1:${port}/a2a`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${token}`,
          'a2a-version': '1.0',
          host: '127.0.0.1',
        },
        body: JSON.stringify(body),
      });
      return res.json() as Promise<{
        result?: { task?: { id: string } };
        error?: { code: number; message: string; data?: { status?: number } };
      }>;
    };

    const multiPartRes = await postA2a({
      jsonrpc: '2.0',
      id: 'mp-1',
      method: 'SendMessage',
      params: {
        message: {
          messageId: 'msg-multipart-1',
          role: 'ROLE_USER',
          parts: [
            { text: 'Rename item-1 with user note' },
            {
              data: {
                action: {
                  action: 'RenameItem',
                  input: { item: { type: 'Item', id: 'item-1' }, name: 'UpdatedViaA2A' },
                },
              },
            },
          ],
        },
      },
    });
    assert.equal(multiPartRes.error, undefined);
    const createdTaskId = multiPartRes.result?.task?.id;
    assert.ok(createdTaskId);
    const storedTask = await host.tasks.get(principal, createdTaskId);
    assert.equal(storedTask.input.message, 'Rename item-1 with user note');
    assert.equal(storedTask.input.actionInvocation?.action.action, 'RenameItem');

    // Reusing the same messageId with different action payload produces 409 (-32019), NOT -32602!
    const conflictRes = await postA2a({
      jsonrpc: '2.0',
      id: 'mp-2',
      method: 'SendMessage',
      params: {
        message: {
          messageId: 'msg-multipart-1',
          role: 'ROLE_USER',
          parts: [
            { text: 'Conflicting payload' },
            {
              data: {
                action: {
                  action: 'RenameItem',
                  input: { item: { type: 'Item', id: 'item-1' }, name: 'ConflictingName' },
                },
              },
            },
          ],
        },
      },
    });
    assert.equal(conflictRes.error?.code, A2A_GATEWAY_ERROR_CODE.CONFLICT);
  } finally {
    if (server) await new Promise<void>(r => server!.close(() => r()));
    await close();
  }
});

test('FunctionHostClient.stop escalates to SIGKILL when child ignores SIGTERM', async () => {
  const wrapper = join(tmpdir(), `eigos-sigterm-ignore-${randomUUID()}.mjs`);
  await writeFile(
    wrapper,
    [
      `process.on('SIGTERM', () => {});`,
      `console.log(JSON.stringify({ event: 'function_host_listening', port: 65530, protocol: 2 }));`,
      `setInterval(() => {}, 10_000);`,
    ].join('\n'),
    'utf8',
  );
  const shim = join(tmpdir(), `eigos-fh-shim-${randomUUID()}.sh`);
  await writeFile(shim, `#!/bin/sh\nexec "${process.execPath}" "${wrapper}"\n`, { mode: 0o755 });
  try {
    const client = await FunctionHostClient.start(shim);
    const started = performance.now();
    await client.stop(120);
    const elapsed = performance.now() - started;
    assert.ok(elapsed < 2_000, `Expected SIGKILL escalation within ~120ms, took ${elapsed.toFixed(1)}ms`);
  } finally {
    await rm(wrapper, { force: true });
    await rm(shim, { force: true });
  }
});

test('function-test & function-callbacks: streamOperation exempt from 1000-call cap, outgoing HTTP stub, 8-model-call limit, and declared fn.dependencies enforcement', { skip: skipWasm }, async () => {
  const rawWasm = await readFile(join(fhFixtures!, 'echo_rust.wasm'));
  const component = new Uint8Array(rawWasm);

  // 1. Streaming 1,050 chunks (>1,000 emit + modelNext callbacks) succeeds without hitting Ontology 1,000-call cap.
  const manyChunks = Array.from({ length: 1_050 }, () => 'x');
  const streamed = await runFunction({
    binary: fhBinary!,
    component,
    input: { ontology: { op: 'generate', args: ['Writer', [{ role: 'user', content: 'hi' }]] } },
    streaming: true,
    models: { Writer: () => manyChunks },
    limits: { fuel: 500_000_000, memoryMb: 64, deadlineMs: 10_000 },
  });
  assert.equal(streamed.error, undefined);
  assert.equal(streamed.chunks.length, 1_050);

  // 2. Outgoing HTTP stub works via options.outgoing and options.stubs.outgoing.
  const outDirect = await runFunction({
    binary: fhBinary!,
    component,
    input: { ontology: { op: 'outgoing', args: [{ method: 'GET', path: '/ping' }] } },
    outgoing: req => ({ status: 200, echoed: req }),
  });
  assert.deepEqual(outDirect.value, { result: { status: 200, echoed: { method: 'GET', path: '/ping' } } });

  const outStub = await runFunction({
    binary: fhBinary!,
    component,
    input: { ontology: { op: 'outgoing', args: [{ method: 'POST', path: '/items' }] } },
    stubs: { outgoing: args => ({ status: 201, viaStub: args.request }) },
  });
  assert.deepEqual(outStub.value, { result: { status: 201, viaStub: { method: 'POST', path: '/items' } } });

  // 3. 8-model-call limit: 8 calls succeed, 9th call fails with code 'conflict'.
  const eightCalls = await runFunction({
    binary: fhBinary!,
    component,
    input: { ontology: { op: 'generate', args: ['Writer', []], times: 8 } },
    streaming: true,
    models: { Writer: () => ['ok'] },
    limits: { fuel: 500_000_000, memoryMb: 64, deadlineMs: 10_000 },
  });
  assert.equal(eightCalls.error, undefined);

  const nineCalls = await runFunction({
    binary: fhBinary!,
    component,
    input: { ontology: { op: 'generate', args: ['Writer', []], times: 9 } },
    streaming: true,
    models: { Writer: () => ['ok'] },
    limits: { fuel: 500_000_000, memoryMb: 64, deadlineMs: 10_000 },
  });
  assert.equal(nineCalls.error?.kind, 'failure');
  assert.equal(nineCalls.error?.code, 'conflict');

  // 4. ComponentFunctions / functionCallbacks enforces declared fn.dependencies!
  const { db, close } = await openSchema();
  const prevBin = process.env.EIGOS_FUNCTION_HOST_BIN;
  process.env.EIGOS_FUNCTION_HOST_BIN = fhBinary!;
  let hostClient: FunctionHostClient | undefined;
  try {
    hostClient = await FunctionHostClient.start(fhBinary!, { EIGOS_FUNCTION_HOST_SLOTS: '2' });
    const components = new ComponentFunctions(db, async () => hostClient!);
    const principal: Principal = {
      owner: 'wasm-owner',
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    const { sha256 } = await components.upload(rawWasm, principal);
    const doc = sdkSampleDoc();
    doc.functionTypes = [
      {
        apiName: 'ScopedReader',
        version: '1.0.0',
        description: 'Only declares Item dependency',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        dependencies: { objectTypes: ['Item'] },
        implementation: {
          kind: 'component',
          sha256,
          limits: { fuel: 100_000_000, memoryMb: 64, deadlineMs: 5_000 },
        },
      },
    ];
    const fns = new Functions(new Map(), doc.functionTypes, [], components);
    const runtime = assembleRuntime(db, doc.functionTypes, new Map(), new Map());
    const metadata = new Metadata(db, doc.id);
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, runtime, publisher);
    await setGrants(db, principal.owner, businessGrants(model));
    const access = await Access.load(db, principal);
    const objects = new Objects(db, model, access);
    await objects.create({ type: 'Item', id: 'i-1' }, { id: 'i-1', name: 'AllowedItem' });
    await objects.create({ type: 'Category', id: 'c-1' }, { id: 'c-1', label: 'BlockedCat' });

    const ctx = () => ({ principal, objects, signal: AbortSignal.timeout(5_000) });

    // Declared Item read succeeds.
    const allowed = await fns.invoke(
      model,
      'ScopedReader',
      { ontology: { op: 'get', args: ['Item', 'i-1'] } },
      ctx(),
    ) as { result: { properties: { name: string } } };
    assert.equal(allowed.result.properties.name, 'AllowedItem');

    // Undeclared Category read is blocked (surface error as FunctionFailed wrapping permission-denied)!
    await assert.rejects(
      () => fns.invoke(
        model,
        'ScopedReader',
        { ontology: { op: 'get', args: ['Category', 'c-1'] } },
        ctx(),
      ),
      (err: unknown) => err instanceof PermissionDenied || (err instanceof FunctionFailed && /not declared|permission/i.test(err.message)),
    );

    // Undeclared Interface Named query is blocked!
    await assert.rejects(
      () => fns.invoke(
        model,
        'ScopedReader',
        { ontology: { op: 'query', args: [{ type: 'Named' }] } },
        ctx(),
      ),
      (err: unknown) => err instanceof PermissionDenied || (err instanceof FunctionFailed && /not declared|permission/i.test(err.message)),
    );
  } finally {
    await hostClient?.stop();
    if (prevBin === undefined) delete process.env.EIGOS_FUNCTION_HOST_BIN;
    else process.env.EIGOS_FUNCTION_HOST_BIN = prevBin;
    await close();
  }
});

test('Machinery & remapResources: [from, to, action] transition uniqueness, self-transitions, post-commit target state verification, and expandImports/remapResources coverage', async () => {
  // 1. Self-transition without action is rejected by Ontology compilation.
  assert.throws(() => {
    const badDoc: OntologyDocument = {
      id: 'BadSelfEdge',
      version: '1',
      objectTypes: [{
        apiName: 'Order',
        displayName: 'Order',
        description: 'Order',
        primaryKey: 'id',
        titleProperty: 'status',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string', enum: ['open'] }, required: true },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [],
      actionTypes: [],
      functionTypes: [],
      dataSources: [],
    };
    addProcessLogs(badDoc, [{ type: 'Order', property: 'status' }]);
    const orderLog = badDoc.objectTypes.find(t => t.apiName === 'OrderStatusLog')!;
    orderLog.machinery = {
      states: [{ name: 'open' }],
      transitions: [{ from: 'open', to: 'open' }],
    };
    new Ontology(badDoc);
  }, /self-transitions/i);

  // 2. Multiple actions on same [from, to], self-transition [from === to] with action, and post-commit target state check!
  const { db, close } = await openSchema();
  try {
    const rawDoc: OntologyDocument = {
      id: 'MachineryCheck',
      version: '1',
      objectTypes: [{
        apiName: 'Ticket',
        displayName: 'Ticket',
        description: 'Support ticket',
        primaryKey: 'id',
        titleProperty: 'status',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string', enum: ['draft', 'approved', 'rogue'] }, required: true },
          note: { description: 'Note', schema: { type: 'string' }, required: false },
        },
        interfaces: {},
      }],
      interfaceTypes: [],
      linkTypes: [],
      functionTypes: [],
      dataSources: [],
      actionTypes: [
        {
          apiName: 'FastApprove',
          description: 'Approve fast',
          parameters: {
            type: 'object',
            properties: {
              ticket: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
            },
            required: ['ticket'],
            additionalProperties: false,
          },
          objectParameters: { ticket: 'Ticket' },
          submissionCriteria: [],
          rules: [{ op: 'editObject', object: { parameter: 'ticket' }, expectedRevision: { literal: 1 }, properties: { status: { literal: 'approved' } } }],
          result: { type: 'Ticket', id: { parameter: 'ticket', path: ['id'] } },
        },
        {
          apiName: 'ManualApprove',
          description: 'Approve manually (same [draft, approved] pair, distinct action)',
          parameters: {
            type: 'object',
            properties: {
              ticket: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
              targetStatus: { type: 'string' },
            },
            required: ['ticket', 'targetStatus'],
            additionalProperties: false,
          },
          objectParameters: { ticket: 'Ticket' },
          submissionCriteria: [],
          rules: [{ op: 'editObject', object: { parameter: 'ticket' }, expectedRevision: { literal: 1 }, properties: { status: { parameter: 'targetStatus' } } }],
          result: { type: 'Ticket', id: { parameter: 'ticket', path: ['id'] } },
        },
        {
          apiName: 'AddTicketNote',
          description: 'Self-transition on approved state',
          parameters: {
            type: 'object',
            properties: {
              ticket: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
              note: { type: 'string' },
            },
            required: ['ticket', 'note'],
            additionalProperties: false,
          },
          objectParameters: { ticket: 'Ticket' },
          submissionCriteria: [],
          rules: [{ op: 'editObject', object: { parameter: 'ticket' }, expectedRevision: { literal: 2 }, properties: { note: { parameter: 'note' } } }],
          result: { type: 'Ticket', id: { parameter: 'ticket', path: ['id'] } },
        },
      ],
    };
    addProcessLogs(rawDoc, [{ type: 'Ticket', property: 'status' }]);
    const ticketLog = rawDoc.objectTypes.find(t => t.apiName === 'TicketStatusLog')!;
    ticketLog.machinery = {
      states: [{ name: 'draft' }, { name: 'approved' }, { name: 'rogue' }],
      transitions: [
        { from: null, to: 'draft' },
        { from: 'draft', to: 'approved', action: 'FastApprove', execution: { subject: 'ticket' } },
        { from: 'draft', to: 'approved', action: 'ManualApprove', execution: { subject: 'ticket' } },
        { from: 'approved', to: 'approved', action: 'AddTicketNote', execution: { subject: 'ticket' } },
      ],
    };

    const runtime = assembleRuntime(db, [], new Map(), new Map());
    const metadata = new Metadata(db, rawDoc.id);
    await setGrants(db, 'publisher', [{ resource: rawDoc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(rawDoc, runtime, publisher);

    const principal: Principal = {
      owner: 'machinery-owner',
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    await setGrants(db, principal.owner, businessGrants(model));
    const access = await Access.load(db, principal);
    const objects = new Objects(db, model, access);
    const actions = new Actions(db, runtime.functions);
    await objects.create({ type: 'Ticket', id: 't-1' }, { id: 't-1', status: 'draft' });

    // ManualApprove writing 'rogue' instead of declared edge.to ('approved') rolls back with Conflict!
    await assert.rejects(
      () => actions.apply(
        access,
        model,
        'ManualApprove',
        { ticket: { type: 'Ticket', id: 't-1' }, targetStatus: 'rogue' },
        'req-m-1',
      ),
      (err: unknown) => err instanceof Conflict && /target state was not reached/i.test(err.message),
    );
    assert.equal((await objects.read({ type: 'Ticket', id: 't-1' })).properties.status, 'draft');

    // ManualApprove writing 'approved' succeeds!
    await actions.apply(
      access,
      model,
      'ManualApprove',
      { ticket: { type: 'Ticket', id: 't-1' }, targetStatus: 'approved' },
      'req-m-2',
    );
    assert.equal((await objects.read({ type: 'Ticket', id: 't-1' })).properties.status, 'approved');

    // Self-transition [approved -> approved] via AddTicketNote succeeds!
    await actions.apply(
      access,
      model,
      'AddTicketNote',
      { ticket: { type: 'Ticket', id: 't-1' }, note: 'checked' },
      'req-m-3',
    );
    const afterSelf = await objects.read({ type: 'Ticket', id: 't-1' });
    assert.equal(afterSelf.properties.status, 'approved');
    assert.equal(afterSelf.properties.note, 'checked');
  } finally {
    await close();
  }

  // 3. expandImports & remapResources cover decisionPolicies, machinery.parallel, execution.requires[].process, and reservation.sharedSource!
  const [obsIface, recIface] = structuredClone(decisionInterfaces);
  const importedChild: OntologyDocument = {
    id: 'SubDomain',
    version: '1',
    objectTypes: [
      {
        apiName: 'DecisionRec',
        displayName: 'Decision',
        description: 'Decision record',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          ...structuredClone(recIface!.properties),
          docState: { description: 'Tracked state', schema: { type: 'string', enum: ['open', 'done'] }, required: true },
          auditState: { description: 'Audit', schema: { type: 'string', enum: ['open', 'done'] }, required: true },
        },
        interfaces: {
          [decisionRecordInterfaceName]: {
            properties: Object.fromEntries(Object.keys(recIface!.properties).map(k => [k, k])),
            links: { observation: 'observation', adoptedFrom: 'adoptedFrom' },
            actions: {},
          },
        },
      },
      {
        apiName: 'OutcomeObs',
        displayName: 'Observation',
        description: 'Outcome observation',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: structuredClone(obsIface!.properties),
        interfaces: {
          [decisionOutcomeObservationInterfaceName]: {
            properties: Object.fromEntries(Object.keys(obsIface!.properties).map(k => [k, k])),
            links: {},
            actions: {},
          },
        },
      },
    ],
    interfaceTypes: structuredClone(decisionInterfaces),
    linkTypes: [
      {
        apiName: 'DecisionObservation',
        description: 'Links decision to outcome observation',
        from: { type: 'DecisionRec', name: 'observation', cardinality: 'one' },
        to: { type: 'OutcomeObs', name: 'decisions', cardinality: 'many' },
      },
      {
        apiName: 'DecisionAdoptedFrom',
        description: 'Links decision to prior adopted decision',
        from: { type: 'DecisionRec', name: 'adoptedFrom', cardinality: 'one' },
        to: { type: 'DecisionRec', name: 'adoptions', cardinality: 'many' },
      },
    ],
    functionTypes: [
      { apiName: 'ReadObs', description: 'Read obs', parameters: { type: 'object' }, returns: { type: 'object' }, source: 'ExtSupplier' },
      { apiName: 'MatchObs', description: 'Match obs', parameters: { type: 'object' }, returns: { type: 'object' } },
      { apiName: 'EvalObs', description: 'Eval obs', parameters: { type: 'object' }, returns: { type: 'object' } },
    ],
    dataSources: [
      {
        apiName: 'ObsSource',
        objectType: 'OutcomeObs',
        function: 'ReadObs',
        properties: { id: 'id', decisionId: 'decisionId', observedAt: 'observedAt', evidence: 'evidence' },
      },
    ],
    actionTypes: [
      {
        apiName: 'FinishDecision',
        description: 'Finish decision',
        parameters: {
          type: 'object',
          properties: {
            rec: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
            slots: { type: 'array', items: { type: 'object' } },
          },
          required: ['rec', 'slots'],
          additionalProperties: false,
        },
        objectParameters: { rec: 'DecisionRec' },
        submissionCriteria: [],
        reservation: {
          holderParameter: 'rec',
          allocationsParameter: 'slots',
          state: 'committed',
          sharedSource: 'ObsSource',
        },
        rules: [{ op: 'editObject', object: { parameter: 'rec' }, expectedRevision: { literal: 1 }, properties: { docState: { literal: 'done' } } }],
        result: { type: 'DecisionRec', id: { parameter: 'rec', path: ['id'] } },
      },
    ],
    decisionPolicies: [
      {
        apiName: 'QualityLoop',
        description: 'Closed-loop feedback policy',
        decisionType: 'DecisionRec',
        observationType: 'OutcomeObs',
        observationSource: 'ObsSource',
        observationLink: 'observation',
        matchFunction: 'MatchObs',
        evaluateOutcomeFunction: 'EvalObs',
        maxPriorLessons: 3,
        verifyWindowSeconds: 3600,
        autoObserve: { process: 'DecisionRecDocStateLog', complete: ['done'], stop: [], maxSilenceSeconds: 3600 },
        sandboxOnly: false,
      },
    ],
  };
  addProcessLogs(importedChild, [
    { type: 'DecisionRec', property: 'docState' },
    { type: 'DecisionRec', property: 'auditState' },
  ]);
  const stateLog = importedChild.objectTypes.find(t => t.apiName === 'DecisionRecDocStateLog')!;
  const auditLog = importedChild.objectTypes.find(t => t.apiName === 'DecisionRecAuditStateLog')!;
  auditLog.machinery = {
    states: [{ name: 'open' }, { name: 'done' }],
    transitions: [{ from: null, to: 'open' }, { from: 'open', to: 'done' }],
  };
  stateLog.machinery = {
    states: [{ name: 'open' }, { name: 'done' }],
    parallel: ['DecisionRecAuditStateLog'],
    transitions: [
      { from: null, to: 'open' },
      {
        from: 'open',
        to: 'done',
        action: 'FinishDecision',
        execution: {
          subject: 'rec',
          requires: [{ process: 'DecisionRecAuditStateLog', states: ['open', 'done'], match: 'all' }],
        },
      },
    ],
  };

  const childModel = new Ontology(importedChild);
  const hostDoc: OntologyDocument = {
    id: 'HostRoot',
    version: '1',
    imports: [{ ontology: 'SubDomain', version: '1', digest: childModel.digest, namespace: 'Sub', document: importedChild }],
    objectTypes: [],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
  const expanded = expandImports(hostDoc);
  assert.equal(expanded.decisionPolicies?.[0]?.apiName, 'SubQualityLoop');
  assert.equal(expanded.decisionPolicies?.[0]?.decisionType, 'SubDecisionRec');
  assert.equal(expanded.decisionPolicies?.[0]?.observationSource, 'SubObsSource');
  assert.equal(expanded.decisionPolicies?.[0]?.autoObserve?.process, 'SubDecisionRecDocStateLog');
  assert.equal(expanded.actionTypes[0]?.reservation?.sharedSource, 'SubObsSource');
  const expandedMain = expanded.objectTypes.find(t => t.apiName === 'SubDecisionRecDocStateLog')?.machinery;
  assert.deepEqual(expandedMain?.parallel, ['SubDecisionRecAuditStateLog']);
  assert.equal(expandedMain?.transitions[1]?.execution?.requires?.[0]?.process, 'SubDecisionRecAuditStateLog');

  const remapped = remapResources(expanded, 'RemappedRoot', {
    decisionPolicy: { SubQualityLoop: 'RenamedPolicy' },
    interface: {
      SubDecisionRecord: decisionRecordInterfaceName,
      SubDecisionOutcomeObservation: decisionOutcomeObservationInterfaceName,
    },
    object: {
      SubDecisionRecDocStateLog: 'RenamedMainLog',
      SubDecisionRecAuditStateLog: 'RenamedAuditLog',
    },
    datasource: { SubObsSource: 'RenamedObsSource' },
  });
  assert.equal(remapped.decisionPolicies?.[0]?.apiName, 'RenamedPolicy');
  assert.equal(remapped.decisionPolicies?.[0]?.autoObserve?.process, 'RenamedMainLog');
  assert.equal(remapped.actionTypes[0]?.reservation?.sharedSource, 'RenamedObsSource');
  const remappedMain = remapped.objectTypes.find(t => t.apiName === 'RenamedMainLog')?.machinery;
  assert.deepEqual(remappedMain?.parallel, ['RenamedAuditLog']);
  assert.equal(remappedMain?.transitions[1]?.execution?.requires?.[0]?.process, 'RenamedAuditLog');
  assert.ok(new Ontology(remapped));
});

test('ProviderResilience: source-tagged Functions.invoke and ExternalOperations.run/reconcile enforce circuit breaker & bulkhead without orphaning dispatched rows', async () => {
  const { db, close } = await openSchema();
  try {
    const now = 1_700_000_000_000;
    const resilience = new ProviderResilience(
      {
        SupplierA: {
          maxConcurrent: 1,
          circuitBreaker: {
            failureThreshold: 2,
            cooldownMs: 30_000,
            allowReadReconcile: true,
          },
        },
      },
      { now: () => now, emitEvents: false },
    );

    const doc = sdkSampleDoc();
    doc.functionTypes = [{
      apiName: 'QuoteSupplier',
      description: 'Supplier quote',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'SupplierA',
    }];

    let shouldFail = true;
    const handler = async () => {
      if (shouldFail) throw Object.assign(new SourceReadFailure('upstream 503'), { status: 503 });
      return { price: 42 };
    };
    const fns = new Functions(
      new Map([['QuoteSupplier', handler]]),
      doc.functionTypes,
      [],
      undefined,
      undefined,
      undefined,
      resilience,
    );
    const runtime = assembleRuntime(db, doc.functionTypes, new Map([['QuoteSupplier', handler]]), new Map());
    const metadata = new Metadata(db, doc.id);
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, runtime, publisher);

    const principal: Principal = {
      owner: 'resilience-owner',
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    await setGrants(db, principal.owner, businessGrants(model));
    const access = await Access.load(db, principal);
    const objects = new Objects(db, model, access);
    const ctx = () => ({ principal, objects, signal: AbortSignal.timeout(5_000) });

    // Prepare an unresolved ('dispatched') operation BEFORE tripping the circuit so we can test reconcile while open!
    const ext = new ExternalOperations(db, { provider: 'SupplierA', resilience });
    await assert.rejects(
      () => ext.run(
        principal.owner,
        'existing-op',
        { order: 1 },
        async () => {},
        async () => { throw new UnknownExternalOperation('network dropped after send'); },
      ),
      UnknownExternalOperation,
    );
    assert.equal((await ext.inspect(principal.owner, 'existing-op'))?.state, 'unknown');

    // Two 503 failures in source-tagged Functions.invoke trip SupplierA's circuit breaker!
    await assert.rejects(() => fns.invoke(model, 'QuoteSupplier', {}, ctx()), SourceReadFailure);
    await assert.rejects(() => fns.invoke(model, 'QuoteSupplier', {}, ctx()), SourceReadFailure);
    assert.equal(resilience.snapshot('SupplierA').providerCircuit?.state, 'open');

    // Subsequent Functions.invoke is fast-rejected with ProviderBudgetExceeded (circuit_open).
    shouldFail = false;
    await assert.rejects(() => fns.invoke(model, 'QuoteSupplier', {}, ctx()), ProviderBudgetExceeded);

    // ExternalOperations.run on a NEW key rejects BEFORE writing a 'dispatched' row!
    await assert.rejects(
      () => ext.run(principal.owner, 'new-op-while-open', { order: 2 }, async () => {}, async () => ({ ok: true })),
      ProviderBudgetExceeded,
    );
    assert.equal(await ext.inspect(principal.owner, 'new-op-while-open'), null);

    // ExternalOperations.reconcile on 'existing-op' uses allowReadReconcile: true and succeeds while circuit is open!
    const reconciled = await ext.reconcile(
      principal.owner,
      'existing-op',
      { order: 1 },
      async () => {},
      async () => ({ receipt: 'confirmed-1' }),
    );
    assert.deepEqual(reconciled, { receipt: 'confirmed-1' });
    assert.equal((await ext.inspect(principal.owner, 'existing-op'))?.state, 'confirmed');
  } finally {
    await close();
  }
});

test('Accounts, Tasks.claimOnce, HotEdits, ResourceReservations, Worker.run & Indexing.run resilience', async () => {
  const { db, close } = await openSchema();
  try {
    await initializeAccounts(db);
    await initializeIndexing(db);

    // 1. Accounts.hasBetaReadAccess: open-mode verified approved accounts work without member_invitations row!
    const openAccounts = new Accounts(db, 'open');
    const openOwner = 'open-beta-user';
    await openAccounts.provision(openOwner, emailDigest('open@example.test'));
    assert.equal(await hasBetaReadAccess(db, openOwner, 'open'), false, 'Not approved yet');
    await openAccounts.approve(openOwner);
    assert.equal(await hasBetaReadAccess(db, openOwner, 'open'), true);
    assert.equal(await hasBetaReadAccess(db, openOwner, 'invite'), true, 'Persisted signup_mode=open remains valid');

    await openAccounts.suspend(openOwner, 'paused');
    assert.equal(await hasBetaReadAccess(db, openOwner, 'open'), false);
    await openAccounts.restore(openOwner);
    assert.equal(await hasBetaReadAccess(db, openOwner, 'open'), true);

    // Invite-mode account without member_invitations row does NOT get beta read access when signup='invite'.
    await db.query(
      `INSERT INTO ${db.schema}.accounts(owner, email_hash, approved_at) VALUES($1, $2, now())`,
      ['uninvited-user', emailDigest('uninvited@example.test')],
    );
    assert.equal(await hasBetaReadAccess(db, 'uninvited-user', 'invite'), false);

    // 2. ResourceReservations: owner-namespaced by default, cross-owner conflict only when sharedSource: true!
    const ledger = new ResourceReservations(db);
    const windowItem = {
      allocation: 'slot-1',
      resource: 'bay-7',
      start: '2026-12-01T10:00:00.000Z',
      end: '2026-12-01T11:00:00.000Z',
    };
    await db.transaction(c => ledger.replace('tenant-1', 'res-1', [windowItem], 'committed', c));
    await db.transaction(c => ledger.replace('tenant-2', 'res-2', [windowItem], 'committed', c));

    // Same tenant on overlapping window DOES conflict.
    await assert.rejects(
      () => db.transaction(c => ledger.replace('tenant-1', 'res-1-overlap', [windowItem], 'committed', c)),
      Conflict,
    );

    // Shared source reservation conflicts across distinct tenants!
    await db.transaction(c => ledger.replace('tenant-1', 'shared-1', [windowItem], 'committed', c, undefined, { sharedSource: true }));
    await assert.rejects(
      () => db.transaction(c => ledger.replace('tenant-2', 'shared-2', [windowItem], 'committed', c, undefined, { sharedSource: true })),
      Conflict,
    );

    // 3. HotEdits: colliding expectedRevision breaks batch instead of rolling back first edit, and aborted first caller uses surviving caller's batch!
    const hot = new HotEdits();
    const dummyAccess = {} as Access;
    const batchSizes: number[] = [];
    let currentRev = 1;
    const makeEdit = (id: string, rev: number, field: string, signal = new AbortController().signal) => ({
      requestId: id,
      access: dummyAccess,
      signal,
      fields: [field],
      revision: rev,
      buffered: false,
      async verify() {},
      async run() {
        if (currentRev !== rev) throw new Conflict(`Expected rev ${rev}, got ${currentRev}`);
        currentRev++;
        return { type: 'Item', id: 'hot-1', revision: currentRev };
      },
    });
    const trackBatch = async (items: readonly { revision: number }[]) => {
      batchSizes.push(items.length);
      throw new Error('Should not batch colliding revisions');
    };
    const [r1, r2] = await Promise.allSettled([
      hot.submit('Item:hot-1', makeEdit('req-a', 1, 'fieldA'), trackBatch),
      hot.submit('Item:hot-1', makeEdit('req-b', 1, 'fieldB'), trackBatch),
    ]);
    assert.equal(batchSizes.length, 0, 'Colliding expectedRevision must break into separate groups');
    assert.equal(r1.status, 'fulfilled');
    assert.equal(r2.status, 'rejected');

    // Aborting first queued caller still runs remaining sequential group with their own batch callback!
    const abortFirst = new AbortController();
    let survivorBatchCalled = false;
    const pAborted = hot.submit('Item:hot-2', makeEdit('req-abort', 1, 'a', abortFirst.signal), async () => {
      throw new Error('stale aborted caller batch should never be invoked');
    });
    const pSurv1 = hot.submit('Item:hot-2', makeEdit('req-s1', 1, 'a'), async items => {
      survivorBatchCalled = true;
      return items.map((_, idx) => ({ type: 'Item', id: 'hot-2', revision: idx + 2 }));
    });
    const pSurv2 = hot.submit('Item:hot-2', makeEdit('req-s2', 2, 'b'), async items =>
      items.map((_, idx) => ({ type: 'Item', id: 'hot-2', revision: idx + 2 })),
    );
    abortFirst.abort(new Error('canceled'));
    await assert.rejects(() => pAborted, /canceled/);
    const survResults = await Promise.all([pSurv1, pSurv2]);
    assert.equal(survivorBatchCalled, true);
    assert.equal(survResults.length, 2);

    // 4. Publish Ontology with DataSource so we can test Tasks.claimOnce contention + Worker.run & Indexing.run LISTEN reconnect!
    const doc = sdkSampleDoc();
    doc.functionTypes = [{
      apiName: 'ReadItems',
      description: 'Read items',
      parameters: { type: 'object' },
      returns: { type: 'object' },
    }];
    doc.dataSources = [{
      apiName: 'ItemStream',
      objectType: 'Item',
      function: 'ReadItems',
      properties: { id: 'id', name: 'name' },
    }];
    const runtime = assembleRuntime(
      db,
      doc.functionTypes,
      new Map([['ReadItems', async () => ({})]]),
      new Map([['ItemStream', { async assertCurrent() {}, async apply() { throw new Error('unexpected projection'); } }]]),
    );
    const metadata = new Metadata(db, doc.id);
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, runtime, publisher);

    const principal: Principal = {
      owner: 'worker-owner',
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    await setGrants(db, principal.owner, [
      ...businessGrants(model),
      { resource: `${doc.id}/datasource/ItemStream`, permission: 'ingest_source' },
    ]);
    const access = await Access.load(db, principal);

    // Tasks.claimOnce conversation advisory lock contention: hold lock on conv-A, verify claim() skips conv-A and claims conv-B!
    const tasks = new Tasks(db, metadata);
    const taskA = await tasks.submit(principal, {
      requestId: 'conv-a-1',
      message: 'First in conv A',
      conversationId: 'conv-a',
    });
    const taskB = await tasks.submit(principal, {
      requestId: 'conv-b-1',
      message: 'First in conv B',
      conversationId: 'conv-b',
    });
    await db.query(`UPDATE ${db.schema}.tasks SET available_at = now() - interval '1 second'`);

    const lockClient = await db.pool.connect();
    try {
      await lockClient.query('BEGIN');
      await lockClient.query(
        'SELECT pg_advisory_xact_lock(hashtextextended($1, 0))',
        [db.lockKey('task-inbox-claim', principal.owner, 'conv-a')],
      );
      const claimedWhileContended = await tasks.claim();
      assert.equal(claimedWhileContended?.id, taskB.id, 'Contended conv-a should be skipped so conv-b claims immediately');
      await tasks.finish(claimedWhileContended!, 'completed', { ok: 'b' });
    } finally {
      await lockClient.query('ROLLBACK').catch(() => {});
      lockClient.release();
    }
    const claimedAfterRelease = await tasks.claim();
    assert.equal(claimedAfterRelease?.id, taskA.id);
    await tasks.finish(claimedAfterRelease!, 'completed', { ok: 'a' });

    // 5. Worker.run & Indexing.run PG LISTEN auto-reconnect on transient connection errors!
    let workerListenCount = 0;
    let indexListenCount = 0;
    let activeWorkerListener: { emit: (event: string, err?: Error) => boolean } | undefined;
    let activeIndexListener: { emit: (event: string, err?: Error) => boolean } | undefined;
    const wrappedClients = new WeakSet<object>();
    const origConnect = db.pool.connect.bind(db.pool);
    db.pool.connect = ((cb?: unknown) => {
      if (typeof cb === 'function') return (origConnect as (fn: unknown) => unknown)(cb);
      return origConnect().then(client => {
        if (!wrappedClients.has(client)) {
          wrappedClients.add(client);
          const origQuery = client.query.bind(client);
          client.query = ((...args: unknown[]) => {
            const res = (origQuery as (...a: unknown[]) => unknown)(...args);
            if (typeof args[0] === 'string' && res && typeof (res as Promise<unknown>).then === 'function') {
              const sql = args[0];
              return (res as Promise<unknown>).then(val => {
                if (sql.includes('LISTEN eigos_tasks') && !sql.includes('UNLISTEN')) {
                  workerListenCount++;
                  activeWorkerListener = client;
                }
                if (sql.includes('LISTEN eigos_indexing') && !sql.includes('UNLISTEN')) {
                  indexListenCount++;
                  activeIndexListener = client;
                }
                return val;
              });
            }
            return res;
          }) as typeof client.query;
        }
        return client;
      });
    }) as typeof db.pool.connect;

    try {
      const doneAfterReconnect = deferred<string>();
      const worker = new Worker(
        tasks,
        {
          async run(task) {
            doneAfterReconnect.resolve(task.id);
            return { processed: task.id };
          },
        },
        undefined,
        undefined,
        200,
      );
      const workerLoop = worker.run();
      try {
        const deadline1 = Date.now() + 5_000;
        while (workerListenCount < 1) {
          if (Date.now() > deadline1) throw new Error('Timed out waiting for Worker initial LISTEN');
          await delay(20);
        }
        activeWorkerListener!.emit('error', new Error('simulated transient PG socket drop'));

        const deadline2 = Date.now() + 5_000;
        while (workerListenCount < 2) {
          if (Date.now() > deadline2) throw new Error('Timed out waiting for Worker LISTEN reconnect');
          await delay(20);
        }

        const postReconnectTask = await tasks.submit(principal, { requestId: 'after-drop-1', message: 'Run after reconnect' });
        assert.equal(await Promise.race([doneAfterReconnect.promise, delay(5_000).then(() => 'timeout')]), postReconnectTask.id);
      } finally {
        worker.stop();
        await workerLoop;
      }

      // Indexing.run LISTEN eigos_indexing auto-reconnect!
      const indexing = new Indexing(db, metadata);
      const indexStop = new AbortController();
      const indexLoop = indexing.run(indexStop.signal);
      try {
        const deadline3 = Date.now() + 5_000;
        while (indexListenCount < 1) {
          if (Date.now() > deadline3) throw new Error('Timed out waiting for Indexing initial LISTEN');
          await delay(20);
        }
        activeIndexListener!.emit('error', new Error('simulated transient indexing listener drop'));

        const deadline4 = Date.now() + 5_000;
        while (indexListenCount < 2) {
          if (Date.now() > deadline4) throw new Error('Timed out waiting for Indexing LISTEN reconnect');
          await delay(20);
        }

        const submittedIdx = await indexing.submit(access, model, {
          source: 'ItemStream',
          stream: 'items',
          offset: 1,
          mode: 'stream',
          observedAt: '2026-12-01T10:00:00.000Z',
          rows: [{ id: 'idx-1', name: 'IndexedAfterReconnect' }],
        });

        const deadline5 = Date.now() + 5_000;
        while ((await indexing.inspect(access, model, submittedIdx.id)).state !== 'applied') {
          if (Date.now() > deadline5) throw new Error('Timed out waiting for Indexing transaction to apply after reconnect');
          await delay(20);
        }
      } finally {
        indexStop.abort();
        await indexLoop;
      }
    } finally {
      db.pool.connect = origConnect;
    }
  } finally {
    await close();
  }
});

test('Regression (PR #17 Finding 5): function-callbacks resolves query.from.as and traverse hop.as interface relationship aliases under declared dependencies', async () => {
  const { db, close } = await openSchema();
  try {
    const doc = sdkSampleDoc();
    doc.interfaceTypes.push({
      apiName: 'Categorizable',
      description: 'Interface exposing an aliased relationship name to Category',
      properties: {
        label: { description: 'Label', schema: { type: 'string' }, required: true },
      },
      optionalProperties: [],
      links: {
        aliasedCategories: { cardinality: 'one', target: 'Category', required: false },
      },
      actions: {},
    });
    const itemType = doc.objectTypes.find(t => t.apiName === 'Item')!;
    itemType.interfaces.Categorizable = {
      properties: { label: 'name' },
      links: { aliasedCategories: 'category' },
      actions: {},
    };

    const metadata = new Metadata(db, doc.id);
    const runtime = assembleRuntime(db, [], new Map(), new Map());
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, runtime, publisher);

    const principal: Principal = {
      owner: 'cb-owner',
      scopes: ['ontology:read', 'ontology:write'],
    };
    await setGrants(db, principal.owner, businessGrants(model));
    const access = await Access.load(db, principal);
    const objects = new Objects(db, model, access);
    await objects.create({ type: 'Item', id: 'item-1' }, { id: 'item-1', name: 'Widget' });
    await objects.create({ type: 'Category', id: 'cat-1' }, { id: 'cat-1', label: 'Hardware' });
    await objects.link({
      type: 'ItemCategory',
      from: { type: 'Item', id: 'item-1' },
      to: { type: 'Category', id: 'cat-1' },
    });

    const session = await functionCallbacks.open(
      db,
      { principal, objects, signal: AbortSignal.timeout(5_000) },
      undefined,
      {
        dependencies: {
          objectTypes: ['Item', 'Category'],
          interfaceTypes: ['Categorizable'],
          linkTypes: ['ItemCategory'],
        },
      },
    );
    try {
      const invokeCb = async (operation: string, args: Record<string, unknown>) => {
        const resp = await fetch(session.callback.url, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ token: session.callback.token, operation, arguments: args }),
        });
        assert.equal(resp.status, 200);
        return (await resp.json()) as { result?: unknown; error?: { code: string; message: string } };
      };

      // 1. query with `from.as = 'Categorizable'` and interface alias `aliasedCategories` must resolve & succeed!
      const queryResp = await invokeCb('query', {
        query: {
          type: 'Category',
          from: {
            object: { type: 'Item', id: 'item-1' },
            link: 'aliasedCategories',
            as: 'Categorizable',
          },
        },
      });
      assert.equal(queryResp.error, undefined, `Unexpected callback error: ${JSON.stringify(queryResp.error)}`);
      const queryPage = queryResp.result as { items: { ref: { id: string } }[] };
      assert.deepEqual(queryPage.items.map(i => i.ref.id), ['cat-1']);

      // 2. evaluate with traverse hop using `as: 'Categorizable'` and `link: 'aliasedCategories'` must also succeed!
      const evalResp = await invokeCb('evaluate', {
        set: {
          op: 'traverse',
          set: { op: 'refs', objects: [{ type: 'Item', id: 'item-1' }] },
          path: [{ link: 'aliasedCategories', as: 'Categorizable' }],
        },
        limit: 10,
      });
      assert.equal(evalResp.error, undefined, `Unexpected evaluate error: ${JSON.stringify(evalResp.error)}`);
      const evalPage = evalResp.result as { items: { ref: { id: string } }[] };
      assert.deepEqual(evalPage.items.map(i => i.ref.id), ['cat-1']);
    } finally {
      session.close();
    }

    // 3. When ItemCategory is NOT in declared linkTypes, the interface-aliased query must still be denied!
    const restrictedSession = await functionCallbacks.open(
      db,
      { principal, objects, signal: AbortSignal.timeout(5_000) },
      undefined,
      {
        dependencies: {
          objectTypes: ['Item', 'Category'],
          interfaceTypes: ['Categorizable'],
          linkTypes: [],
        },
      },
    );
    try {
      const resp = await fetch(restrictedSession.callback.url, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          token: restrictedSession.callback.token,
          operation: 'query',
          arguments: {
            query: {
              type: 'Category',
              from: {
                object: { type: 'Item', id: 'item-1' },
                link: 'aliasedCategories',
                as: 'Categorizable',
              },
            },
          },
        }),
      });
      const body = (await resp.json()) as { error?: { code: string; message: string } };
      assert.equal(body.error?.code, 'permission-denied');
    } finally {
      restrictedSession.close();
    }
  } finally {
    await close();
  }
});
