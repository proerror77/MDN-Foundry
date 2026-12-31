import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { readFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import test from 'node:test';
import { Client as McpClient, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { readConfig } from '../packages/core/config.js';
import {
  BudgetExceededError,
  Conflict,
  InvalidInput,
  LimitExceededError,
  NotFound,
  OptimisticLockConflict,
  PermissionDenied,
  RateLimitedError,
  ServiceUnavailable,
  SolutionActivationConflict,
  TimeoutError,
  Unauthorized,
  normalizeRetryAfterSeconds,
  type Principal,
} from '../packages/core/identity.js';
import { foundryEngineVersion } from '../packages/core/version.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import type { InstalledRuntime } from '../packages/runtime/installation.js';
import { Access, businessGrants, setGrants, TaskResult } from '../packages/runtime/access.js';
import { Accounts, emailDigest, initializeAccounts } from '../packages/runtime/accounts.js';
import { OntologyAgent, type AgentDriver } from '../packages/runtime/agent.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation, initializeAutomation } from '../packages/runtime/automation.js';
import { followLinksAsOfPage } from '../packages/runtime/bitemporal.js';
import { Database } from '../packages/runtime/database.js';
import { decodeFollowCursor, encodeFollowCursor, MAX_FOLLOW_CURSOR_BYTES } from '../packages/runtime/follow-cursor.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations, orgScopeOwner } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { PARequests } from '../packages/runtime/pa.js';
import { ProviderBudgetExceeded } from '../packages/runtime/provider-budgets.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { OntologyHttpError } from '../packages/sdk/client.js';
import { agentCard } from '../apps/gateway/a2a.js';
import { createHostApp, type BusinessAdapter } from '../apps/gateway/host.js';
import { isMcpPath, MCP_AGENT_CORE_TOOLS, MCP_INGEST_TOOLS } from '../apps/gateway/mcp-profiles.js';
import { publicError } from '../apps/gateway/public-error.js';
import { Worker } from '../apps/worker/worker.js';
import { fixture } from './platform-fixture.js';

const PACKAGE_VERSION = (JSON.parse(readFileSync('package.json', 'utf8')) as { version: string }).version;

function buildWave1Ontology(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'WaveOne',
    version: '1',
    objectTypes: [
      {
        apiName: 'Hub',
        displayName: 'Hub',
        description: 'High-degree hub object for link pagination and machinery tests',
        scope: 'organization',
        bitemporal: true,
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          status: {
            description: 'Lifecycle state',
            schema: { type: 'string', enum: ['draft', 'active', 'escalated'] },
            required: false,
          },
          tags: { description: 'Non-scalar tags', schema: { type: 'array', items: { type: 'string' } }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'HubItem',
        displayName: 'Hub Item',
        description: 'Linked target item under a Hub',
        scope: 'organization',
        bitemporal: true,
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          priority: { description: 'Priority', schema: { type: ['integer', 'null'] }, required: false },
          visibility: { description: 'Visibility level', schema: { type: 'string' }, required: false },
          allowedGroup: { description: 'Security group', schema: { type: 'string' }, required: false },
          processed: { description: 'Processed flag', schema: { type: 'boolean' }, required: false },
          tags: { description: 'Non-scalar tags', schema: { type: 'array', items: { type: 'string' } }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'PrivateNote',
        displayName: 'Private Note',
        description: 'Owner-isolated private note linked to a Hub',
        scope: 'owner',
        primaryKey: 'id',
        titleProperty: 'summary',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          summary: { description: 'Summary', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'SecretVault',
        displayName: 'Secret Vault',
        description: 'Unauthorized target type for pre-authorization orderBy oracle regression tests',
        scope: 'organization',
        bitemporal: true,
        primaryKey: 'id',
        titleProperty: 'secretCode',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          secretCode: { description: 'Comparable scalar secret code', schema: { type: 'string' }, required: true },
          secretTags: { description: 'Non-scalar tags', schema: { type: 'array', items: { type: 'string' } }, required: false },
        },
        interfaces: {},
      },
      {
        apiName: 'ClassifiedVault',
        displayName: 'Classified Vault',
        description: 'Restricted-classification target type for clearance-hidden oracle regression tests',
        scope: 'organization',
        bitemporal: true,
        classification: { sensitivity: 'RESTRICTED', compartments: [] },
        primaryKey: 'id',
        titleProperty: 'classifiedCode',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          classifiedCode: { description: 'Comparable scalar classified code', schema: { type: 'string' }, required: true },
          classifiedTags: { description: 'Non-scalar tags', schema: { type: 'array', items: { type: 'string' } }, required: false },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'HubItems',
        description: 'Links a Hub to its HubItems',
        from: { type: 'Hub', name: 'items', cardinality: 'many' },
        to: { type: 'HubItem', name: 'hub', cardinality: 'many' },
      },
      {
        apiName: 'HubPrivateNotes',
        description: 'Links a PrivateNote to a Hub',
        from: { type: 'PrivateNote', name: 'hubs', cardinality: 'many' },
        to: { type: 'Hub', name: 'privateNotes', cardinality: 'many' },
      },
      {
        apiName: 'HubVaults',
        description: 'Links a Hub to its SecretVaults',
        from: { type: 'Hub', name: 'vaults', cardinality: 'many' },
        to: { type: 'SecretVault', name: 'hub', cardinality: 'many' },
      },
      {
        apiName: 'HubClassifiedVaults',
        description: 'Links a Hub to its ClassifiedVaults',
        from: { type: 'Hub', name: 'classifiedVaults', cardinality: 'many' },
        to: { type: 'ClassifiedVault', name: 'hub', cardinality: 'many' },
      },
    ],
    actionTypes: [
      {
        apiName: 'UpdatePrivateNote',
        description: 'Update a private note after confirmation',
        parameters: {
          type: 'object',
          properties: {
            note: { type: 'object', properties: { type: { const: 'PrivateNote' }, id: { type: 'string' } }, required: ['type', 'id'] },
            summary: { type: 'string' },
          },
          required: ['note', 'summary'],
          additionalProperties: false,
        },
        objectParameters: { note: 'PrivateNote' },
        submissionCriteria: [],
        rules: [{
          op: 'editObject',
          object: { parameter: 'note' },
          expectedRevision: { literal: 1 },
          properties: { summary: { parameter: 'summary' } },
        }],
        result: { type: 'PrivateNote', id: { parameter: 'note', path: ['id'] } },
      },
      {
        apiName: 'CreateHub',
        description: 'Create a Hub',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
            status: { type: 'string', enum: ['draft', 'active', 'escalated'] },
          },
          required: ['id', 'title'],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'Hub', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              title: { parameter: 'title' },
              status: { parameter: 'status' },
            },
          },
        ],
        result: { type: 'Hub', id: { parameter: 'id' } },
      },
      {
        apiName: 'UpdateHubTitle',
        description: 'Update Hub title with optimistic concurrency revision check',
        parameters: {
          type: 'object',
          properties: {
            hub: { type: 'object', properties: { type: { const: 'Hub' }, id: { type: 'string' } }, required: ['type', 'id'] },
            expectedRevision: { type: 'integer', minimum: 1 },
            title: { type: 'string' },
          },
          required: ['hub', 'expectedRevision', 'title'],
          additionalProperties: false,
        },
        objectParameters: { hub: 'Hub' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'hub' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { title: { parameter: 'title' } },
          },
        ],
        result: { type: 'Hub', id: { parameter: 'hub', path: ['id'] } },
      },
      {
        apiName: 'TransitionHubStatus',
        description: 'Transition Hub status',
        parameters: {
          type: 'object',
          properties: {
            hub: { type: 'object', properties: { type: { const: 'Hub' }, id: { type: 'string' } }, required: ['type', 'id'] },
            expectedRevision: { type: 'integer', minimum: 1 },
            status: { type: 'string', enum: ['draft', 'active', 'escalated'] },
          },
          required: ['hub', 'expectedRevision', 'status'],
          additionalProperties: false,
        },
        objectParameters: { hub: 'Hub' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'hub' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { status: { parameter: 'status' } },
          },
        ],
        result: { type: 'Hub', id: { parameter: 'hub', path: ['id'] } },
      },
      {
        apiName: 'MarkHubItemProcessed',
        description: 'Mark a HubItem as processed for a Hub transition',
        parameters: {
          type: 'object',
          properties: {
            source: { type: 'object', properties: { type: { const: 'Hub' }, id: { type: 'string' } }, required: ['type', 'id'] },
            transition: { type: 'object', properties: { type: { const: 'HubStatusLog' }, id: { type: 'string' } }, required: ['type', 'id'] },
            target: { type: 'object', properties: { type: { const: 'HubItem' }, id: { type: 'string' } }, required: ['type', 'id'] },
          },
          required: ['source', 'transition', 'target'],
          additionalProperties: false,
        },
        objectParameters: { source: 'Hub', transition: 'HubStatusLog', target: 'HubItem' },
        submissionCriteria: [],
        function: 'MarkHubItemProcessedFn',
      },
      {
        apiName: 'MarkHubWatched',
        description: 'No-op marker action for field-watch rule',
        parameters: {
          type: 'object',
          properties: {
            hub: { type: 'object', properties: { type: { const: 'Hub' }, id: { type: 'string' } }, required: ['type', 'id'] },
          },
          required: ['hub'],
          additionalProperties: false,
        },
        objectParameters: { hub: 'Hub' },
        submissionCriteria: [],
        function: 'MarkHubWatchedFn',
      },
    ],
    functionTypes: [
      {
        apiName: 'MarkHubItemProcessedFn',
        description: 'Sets processed=true on a target HubItem',
        version: '1',
        edits: true,
        parameters: {
          type: 'object',
          properties: {
            source: { type: 'object', properties: { type: { const: 'Hub' }, id: { type: 'string' } }, required: ['type', 'id'] },
            transition: { type: 'object', properties: { type: { const: 'HubStatusLog' }, id: { type: 'string' } }, required: ['type', 'id'] },
            target: { type: 'object', properties: { type: { const: 'HubItem' }, id: { type: 'string' } }, required: ['type', 'id'] },
          },
          required: ['source', 'transition', 'target'],
          additionalProperties: false,
        },
        returns: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
      },
      {
        apiName: 'MarkHubWatchedFn',
        description: 'Touches a watched Hub without mutating status',
        version: '1',
        edits: true,
        parameters: {
          type: 'object',
          properties: {
            hub: { type: 'object', properties: { type: { const: 'Hub' }, id: { type: 'string' } }, required: ['type', 'id'] },
          },
          required: ['hub'],
          additionalProperties: false,
        },
        returns: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
      },
      {
        apiName: 'RateLimitedProbe',
        description: 'Deterministic read function throwing ProviderBudgetExceeded for MCP retryAfter verification',
        version: '1',
        parameters: {
          type: 'object',
          properties: {
            mode: { type: 'string', enum: ['rate', 'budget'] },
          },
          required: ['mode'],
          additionalProperties: false,
        },
        returns: { type: 'object', properties: { ok: { type: 'boolean' } }, required: ['ok'] },
      },
      {
        apiName: 'ReadHubTitle',
        description: 'Read the visible title of the requested hub',
        version: '1',
        parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
        returns: { type: 'object', properties: { title: { type: 'string' } }, required: ['title'] },
        dependencies: { objectTypes: ['Hub'] },
      },
    ],
    agentProfiles: [{ apiName: 'HubReader', terms: ['hubs'], functions: ['ReadHubTitle', 'MarkHubWatchedFn'] }],
    dataSources: [],
  };
  addProcessLogs(doc, [{ type: 'Hub', property: 'status' }]);
  return doc;
}

const wave1Ontology = buildWave1Ontology();

function makeWave1Runtime(db: Database): InstalledRuntime {
  const assembled = assembleRuntime(db, [], new Map(), new Map(), {
    functions: [
      {
        definition: { ...wave1Ontology.functionTypes[0]!, version: '1' },
        implementationId: 'wave1-mark-item-processed-v1',
        async handler(input, context) {
          const target = input.target as { type: string; id: string };
          const current = await context.objects.read(target);
          return context.edit!(target, async graph => {
            await graph.edit(target, current.revision, { processed: true });
          });
        },
      },
      {
        definition: { ...wave1Ontology.functionTypes[1]!, version: '1' },
        implementationId: 'wave1-mark-hub-watched-v1',
        async handler(input, context) {
          const hub = input.hub as { type: string; id: string };
          const current = await context.objects.read(hub);
          return context.edit!(hub, async graph => {
            await graph.edit(hub, current.revision, { title: String(current.properties.title) });
          });
        },
      },
      {
        definition: { ...wave1Ontology.functionTypes[2]!, version: '1' },
        implementationId: 'wave1-rate-limit-probe-v1',
        async handler(input) {
          const mode = String(input.mode);
          const until = new Date(Date.now() + 25_000).toISOString();
          if (mode === 'budget') {
            throw new ProviderBudgetExceeded('DeepSeekProbe', until, 'budget');
          }
          throw new ProviderBudgetExceeded('DeepSeekProbe', until, 'rate');
        },
      },
      {
        definition: { ...wave1Ontology.functionTypes[3]!, version: '1' },
        implementationId: 'wave1-read-hub-title-v1',
        async handler(input, context) {
          assert.equal(context.compute, undefined);
          const hub = await context.objects.read({ type: 'Hub', id: String(input.id) });
          return { title: hub.properties.title };
        },
      },
    ],
  });
  return {
    ...assembled,
    projectTaskResult: result => result,
  };
}

async function callMcpJsonRpc(
  url: string,
  token: string,
  body: Record<string, unknown>,
  extraHeaders: Record<string, string> = {},
) {
  const res = await fetch(url, {
    method: 'POST',
    headers: {
      Authorization: `Bearer ${token}`,
      'Content-Type': 'application/json',
      Accept: 'application/json, text/event-stream',
      ...extraHeaders,
    },
    body: JSON.stringify(body),
  });
  const text = await res.text();
  let json: Record<string, unknown> | undefined;
  try {
    json = JSON.parse(text) as Record<string, unknown>;
  } catch {
    json = undefined;
  }
  return { status: res.status, headers: res.headers, text, json };
}

async function assertTaskReads(url: string, token: string, taskId: string, expected: 'submitted' | 'input-required' | 'denied', pendingId?: string) {
  for (const method of ['tools/call', 'tasks/get', 'tasks/result']) {
    const params = method === 'tools/call' ? { name: 'get_task', arguments: { taskId } } : { taskId };
    const res = await callMcpJsonRpc(url, token, { jsonrpc: '2.0', id: 1, method, params });
    assert.equal(res.status, 200);
    const { result, error } = res.json as {
      result?: { taskId?: string; status?: string; isError?: boolean; structuredContent?: Record<string, unknown>; content?: { text: string }[] };
      error?: { data?: Record<string, unknown> };
    };
    if (expected === 'denied') {
      const denial = method === 'tools/call' ? result?.structuredContent : error?.data;
      assert.equal(denial?.status, 404, method);
      assert.equal(denial?.code, 'NOT_FOUND');
      if (pendingId) assert.ok(!res.text.includes(pendingId) && !res.text.includes('synthetic.confirm'));
    } else if (method === 'tasks/get') {
      assert.equal(result?.taskId, taskId);
      assert.equal(result?.status, expected === 'submitted' ? 'working' : 'input_required');
    } else {
      assert.equal(error, undefined);
      // Pending PA clarification text can set isError on the tasks/result payload.
      if (method === 'tools/call') assert.ok(!result?.isError);
      const task = method === 'tools/call' ? JSON.parse(result!.content![0]!.text) : result?.structuredContent;
      assert.equal(task.id, taskId);
      assert.equal(task.state, expected);
      if (pendingId) assert.equal(task.result.requestId, pendingId);
    }
  }
}

function corruptUtf8(token: string) {
  const bytes = Buffer.from(token, 'base64url');
  const i = bytes.indexOf('!');
  assert.ok(i >= 0);
  bytes[i] = 0xff;
  return bytes.toString('base64url');
}

test('follow cursor preserves Unicode pairs and rejects malformed UTF-8 and lone surrogates', () => {
  const binding = 'a'.repeat(64);
  const keys = [{ property: 'title', direction: 'asc', kind: 'string', derived: false }] as const;
  const decode = (id: string, value: string, corrupt = false) => {
    const token = encodeFollowCursor(binding, id, [value]);
    return decodeFollowCursor(corrupt ? corruptUtf8(token) : token, binding, keys);
  };
  assert.deepEqual(decode('🪐', '🌊'), { id: '🪐', vals: ['🌊'] });
  for (const bad of ['\ud800', '\udfff', '!']) {
    assert.throws(() => decode(bad, 'valid', bad === '!'), InvalidInput);
    assert.throws(() => decode('valid', bad, bad === '!'), InvalidInput);
  }
});

test('Part B: publicError maps all structured error codes, retryable flags, retryAfter seconds, and sanitizes details', () => {
  const limitErr = publicError(
    new LimitExceededError('Relationship exceeds limit', {
      details: { limit: 100, returned: 100, truncated: true, sql: 'SELECT * FROM secret', apiKey: 'sk-leak' },
    }),
  );
  assert.equal(limitErr.status, 409);
  assert.equal(limitErr.code, 'LIMIT_EXCEEDED');
  assert.equal(limitErr.retryable, false);
  assert.deepEqual(limitErr.details, { limit: 100, returned: 100, truncated: true });

  const lockErr = publicError(new OptimisticLockConflict('Object revision changed'));
  assert.equal(lockErr.status, 409);
  assert.equal(lockErr.code, 'OPTIMISTIC_LOCK_CONFLICT');
  assert.equal(lockErr.retryable, true);

  const plainConflict = publicError(new Conflict('Duplicate key'));
  assert.equal(plainConflict.status, 409);
  assert.equal(plainConflict.code, 'CONFLICT');
  assert.equal(plainConflict.retryable, false);

  const activationConflict = publicError(
    new SolutionActivationConflict('SOLUTION_EVALUATION_STALE', 'Evaluation evidence expired'),
  );
  assert.equal(activationConflict.status, 409);
  assert.equal(activationConflict.code, 'CONFLICT');
  assert.equal(activationConflict.retryable, false);
  assert.equal(activationConflict.reason, 'SOLUTION_EVALUATION_STALE');

  const budgetErr = publicError(new BudgetExceededError('Daily token budget exhausted', { details: { window: '24h' } }));
  assert.equal(budgetErr.status, 429);
  assert.equal(budgetErr.code, 'BUDGET_EXCEEDED');
  assert.equal(budgetErr.retryable, false);
  assert.deepEqual(budgetErr.details, { window: '24h' });

  const providerBudgetErr = publicError(
    new ProviderBudgetExceeded('DeepSeek', new Date(Date.now() + 30_000).toISOString(), 'budget'),
  );
  assert.equal(providerBudgetErr.status, 429);
  assert.equal(providerBudgetErr.code, 'BUDGET_EXCEEDED');
  assert.equal(providerBudgetErr.retryable, false);
  assert.equal(typeof providerBudgetErr.retryAfter, 'number');
  assert.ok(providerBudgetErr.retryAfter! >= 1 && providerBudgetErr.retryAfter! <= 35);

  const rateErr = publicError(new RateLimitedError('Too many requests', { retryAfter: 17 }));
  assert.equal(rateErr.status, 429);
  assert.equal(rateErr.code, 'RATE_LIMITED');
  assert.equal(rateErr.retryable, true);
  assert.equal(rateErr.retryAfter, 17);

  const providerRateErr = publicError(
    new ProviderBudgetExceeded('DeepSeek', new Date(Date.now() + 20_000).toISOString(), 'rate'),
  );
  assert.equal(providerRateErr.status, 429);
  assert.equal(providerRateErr.code, 'RATE_LIMITED');
  assert.equal(providerRateErr.retryable, true);
  assert.equal(typeof providerRateErr.retryAfter, 'number');
  assert.ok(providerRateErr.retryAfter! >= 1 && providerRateErr.retryAfter! <= 25);

  assert.deepEqual(
    { status: publicError(new InvalidInput('bad')).status, code: publicError(new InvalidInput('bad')).code, retryable: publicError(new InvalidInput('bad')).retryable },
    { status: 400, code: 'INVALID_INPUT', retryable: false },
  );
  assert.deepEqual(
    { status: publicError(new Unauthorized('auth')).status, code: publicError(new Unauthorized('auth')).code, retryable: publicError(new Unauthorized('auth')).retryable },
    { status: 401, code: 'UNAUTHORIZED', retryable: false },
  );
  assert.deepEqual(
    { status: publicError(new PermissionDenied('no')).status, code: publicError(new PermissionDenied('no')).code, retryable: publicError(new PermissionDenied('no')).retryable },
    { status: 403, code: 'FORBIDDEN', retryable: false },
  );
  assert.deepEqual(
    { status: publicError(new NotFound('missing')).status, code: publicError(new NotFound('missing')).code, retryable: publicError(new NotFound('missing')).retryable },
    { status: 404, code: 'NOT_FOUND', retryable: false },
  );
  assert.deepEqual(
    { status: publicError(new ServiceUnavailable('busy')).status, code: publicError(new ServiceUnavailable('busy')).code, retryable: publicError(new ServiceUnavailable('busy')).retryable },
    { status: 503, code: 'UNAVAILABLE', retryable: true },
  );
  assert.deepEqual(
    { status: publicError(new TimeoutError('slow')).status, code: publicError(new TimeoutError('slow')).code, retryable: publicError(new TimeoutError('slow')).retryable },
    { status: 504, code: 'TIMEOUT', retryable: true },
  );
  const internal = publicError(new Error('unexpected db detail'));
  assert.equal(internal.status, 500);
  assert.equal(internal.code, 'INTERNAL_ERROR');
  assert.equal(internal.retryable, false);
  assert.equal(internal.details, undefined);
  assert.ok(internal.requestId);

  // P2-1: SDK OntologyHttpError guards against out-of-range Date timestamps and -0
  const hugeRetry = new OntologyHttpError(429, { error: 'rate', retryAfter: 1e20 });
  assert.equal(hugeRetry.retryAfterSeconds, 1e20);
  assert.equal(hugeRetry.retryAfter, undefined);
  const negZeroRetry = new OntologyHttpError(429, { error: 'rate', retryAfter: -0 });
  assert.equal(Object.is(negZeroRetry.retryAfterSeconds, 0), true);
  assert.equal(typeof negZeroRetry.retryAfter, 'string');
  const hugeHeaderRetry = new OntologyHttpError(
    429,
    { error: 'rate' },
    { headers: new Headers({ 'retry-after': '99999999999999999999' }) },
  );
  assert.equal(hugeHeaderRetry.retryAfter, undefined);

  // P2-2: normalizeRetryAfterSeconds rejects negative numeric strings and normalizes -0 to +0
  assert.equal(normalizeRetryAfterSeconds('-.5'), undefined);
  assert.equal(normalizeRetryAfterSeconds(' -5. '), undefined);
  assert.equal(normalizeRetryAfterSeconds('-5'), undefined);
  assert.equal(normalizeRetryAfterSeconds('-0'), undefined);
  assert.equal(normalizeRetryAfterSeconds('-12.5'), undefined);
  assert.equal(normalizeRetryAfterSeconds(-5), undefined);
  assert.equal(Object.is(normalizeRetryAfterSeconds(-0), 0), true);
  assert.equal(Object.is(normalizeRetryAfterSeconds(0), 0), true);
  assert.equal(normalizeRetryAfterSeconds('12.1'), 13);

  // P2-3: isMcpPath aligns trailing-slash handling with Express /mcp and /mcp/:profile routing
  assert.equal(isMcpPath('/mcp'), true);
  assert.equal(isMcpPath('/mcp/'), true);
  assert.equal(isMcpPath('/mcp/agent-core'), true);
  assert.equal(isMcpPath('/mcp/agent-core/'), true);
  assert.equal(isMcpPath('/mcp/ingest/'), true);
  assert.equal(isMcpPath('/mcp/agent-core/extra'), false);
  assert.equal(isMcpPath('/mcp//'), false);
  assert.equal(isMcpPath('/ontology/query'), false);
});

test('Part A + B + C: follow_links 175-link pagination, orderBy, cursor validation, NOSUPERUSER NOBYPASSRLS Owner+Org RLS, follow_as_of, Agent tool, Machinery maxFanOut, structured errors, and /mcp profiles', async t => {
  const f = await fixture();
  const rlsRole = `wave1_rls_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  let rlsDb: Database | undefined;
  let server: ReturnType<ReturnType<typeof createHostApp>['app']['listen']> | undefined;

  try {
    const metadata = new Metadata(f.db, wave1Ontology.id);
    const runtime = makeWave1Runtime(f.db);
    await initializeAutomation(f.db);
    await initializeAccounts(f.db);
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: wave1Ontology.id, permission: 'manage_definition' },
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    const wavePublisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(wave1Ontology, runtime, wavePublisher);

    await new Metadata(f.db, 'Eigos').publish({
      id: 'Eigos', version: '1', objectTypes: [wave1Ontology.objectTypes[0]!],
      interfaceTypes: [], linkTypes: [], actionTypes: [], functionTypes: [], dataSources: [],
    }, runtime, wavePublisher);

    const alice = 'wave1-alice-owner';
    const carol = 'wave1-carol-viewer';
    const bob = 'wave1-bob-other-org';
    const alicePrincipal: Principal = {
      owner: alice,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    const carolPrincipal: Principal = {
      owner: carol,
      scopes: ['ontology:read', 'tasks:read'],
    };
    const bobPrincipal: Principal = {
      owner: bob,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    const restrictedAgentPrincipal: Principal = {
      owner: alice,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
      clientId: 'original-agent-client',
      mcpProfile: 'agent-core',
    };
    const scopeRestrictedPrincipal: Principal = {
      owner: alice,
      scopes: ['ontology:read', 'ontology:write', 'mcp:profile:ingest'],
    };

    const grants = businessGrants(model);
    for (const owner of [alice, bob]) {
      await setGrants(f.db, owner, grants);
    }
    // Carol has NO grants on SecretVault or HubVaults (verifying P1-2 zero schema metadata oracle!).
    const carolGrants = grants.filter(
      g => !g.resource.endsWith('/SecretVault') && !g.resource.endsWith('/HubVaults') && !g.resource.endsWith('/ReadHubTitle'),
    );
    await setGrants(f.db, carol, carolGrants);

    // Create two organizations: org-alpha (Alice=admin, Carol=viewer) and org-beta (Bob=admin)
    const orgs = new Organizations(f.db);
    await orgs.create(await Access.load(f.db, alicePrincipal), {
      id: 'org-alpha',
      displayName: 'Org Alpha',
      members: [{ memberOwner: carol, role: 'viewer' }],
    });
    await orgs.create(await Access.load(f.db, bobPrincipal), { id: 'org-beta', displayName: 'Org Beta' });

    // Row policy on HubItem: Carol (viewer) can only see visibility='public' items, while Alice (in group 'alpha-elevated') sees all.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES($1, 'group', 'alpha-elevated') ON CONFLICT DO NOTHING`,
      [alice],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
       VALUES ('WaveOne', 'HubItem', $1::jsonb)
       ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy`,
      [
        JSON.stringify({
          read: {
            all: [],
            any: [
              { op: 'equals', property: 'visibility', value: 'public' },
              { op: 'member', property: 'allowedGroup' },
            ],
          },
          properties: {},
        }),
      ],
    );

    // Install real Owner & Organization RLS + FORCE ROW LEVEL SECURITY + NOSUPERUSER NOBYPASSRLS role!
    await installOwnerIsolation(f.db);
    for (const table of ['objects', 'links', 'actions', 'action_changes', 'edit_history', 'link_history', 'change_commits']) {
      await f.db.query(`ALTER TABLE ${f.db.schema}.${table} FORCE ROW LEVEL SECURITY`);
    }
    await f.db.query(`
      CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
    `);
    const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    rlsUrl.username = rlsRole;
    rlsUrl.password = 'synthetic-only';
    rlsDb = new Database(rlsUrl.href, f.schema, f.db.runtimeId, undefined, true);
    await assertOwnerIsolation(rlsDb);

    const rlsRuntime = makeWave1Runtime(rlsDb);
    const rlsMetadata = new Metadata(rlsDb, wave1Ontology.id);
    const hubRef = { type: 'Hub', id: 'hub-main' };
    const hubOtherRef = { type: 'Hub', id: 'hub-secondary' };
    const btHubRef = { type: 'Hub', id: 'hub-bt' };

    // Seed 175 HubItems in org-alpha (125 public, 50 secret, mix of null & numeric priorities), plus 10 Alice private notes, plus 25 Bob org-beta items.
    let k1Timestamp = '';
    await rlsDb.withOwner(alice, async () => {
      const aliceOrgAccess = (await Access.load(rlsDb!, alicePrincipal)).forOrganization('org-alpha');
      const orgGraph = new Objects(rlsDb!, model, aliceOrgAccess);
      await orgGraph.create(hubRef, { id: 'hub-main', title: 'Main Hub', status: 'draft' });
      await orgGraph.create(hubOtherRef, { id: 'hub-secondary', title: 'Secondary Hub', status: 'draft' });

      const itemBatch = [];
      const linkBatch = [];
      for (let i = 1; i <= 175; i++) {
        const id = `item-${String(i).padStart(3, '0')}`;
        const visibility = i <= 125 ? 'public' : 'secret';
        const priority = i % 15 === 0 ? null : ((i * 7) % 50);
        itemBatch.push({
          ref: { type: 'HubItem', id },
          properties: {
            id,
            title: i === 1 ? `A${'é'.repeat(1200)}` : i === 2 ? `B${'é'.repeat(650)}`
              : `Title-${String((i * 13) % 100).padStart(2, '0')}-${id}`,
            priority,
            visibility,
            ...(visibility === 'secret' ? { allowedGroup: 'alpha-elevated' } : {}),
            processed: false,
          },
        });
        linkBatch.push({
          type: 'HubItems',
          from: hubRef,
          to: { type: 'HubItem', id },
        });
      }
      await orgGraph.createBatch(itemBatch);
      await orgGraph.linkBatch(linkBatch);

      // Alice also creates 10 strictly owner-isolated PrivateNotes linked to hub-main
      const alicePrivateAccess = await Access.load(rlsDb!, alicePrincipal);
      const privateGraph = new Objects(rlsDb!, model, alicePrivateAccess);
      for (let i = 1; i <= 10; i++) {
        const id = `priv-${String(i).padStart(2, '0')}`;
        await privateGraph.create({ type: 'PrivateNote', id }, { id, summary: `Private ${i}` });
        await privateGraph.link({ type: 'HubPrivateNotes', from: { type: 'PrivateNote', id }, to: hubRef });
      }

      // Seed SecretVault & ClassifiedVault linked to hub-main and hub-bt for P1-2 oracle regression tests
      const vaultRef = { type: 'SecretVault', id: 'vault-001' };
      const classifiedRef = { type: 'ClassifiedVault', id: 'classified-001' };
      await orgGraph.create(vaultRef, { id: 'vault-001', secretCode: 'TOP-001', secretTags: ['restricted'] });
      await orgGraph.create(classifiedRef, { id: 'classified-001', classifiedCode: 'CLS-001', classifiedTags: ['secret'] });
      await orgGraph.link({ type: 'HubVaults', from: hubRef, to: vaultRef });
      await orgGraph.link({ type: 'HubClassifiedVaults', from: hubRef, to: classifiedRef });

      // Record K1 timestamp right after all 175 items are linked!
      const { rows: [nowRow] } = await rlsDb!.query<{ ts: string }>('SELECT (clock_timestamp() + interval \'5 milliseconds\')::text AS ts');
      k1Timestamp = new Date(Date.parse(nowRow!.ts) + 10).toISOString();
      await new Promise(resolve => setTimeout(resolve, 25));

      // Unlink 25 items in a secondary historical hub? Keep hub-main at 175 for live tests and also create a dedicated bitemporal hub with 120->100 unlinks!
      await orgGraph.create(btHubRef, { id: 'hub-bt', title: 'Bitemporal Hub', status: 'draft' });
      const btLinks = [];
      for (let i = 1; i <= 120; i++) {
        const id = `item-${String(i).padStart(3, '0')}`;
        btLinks.push({ type: 'HubItems', from: btHubRef, to: { type: 'HubItem', id } });
      }
      await orgGraph.linkBatch(btLinks);
      await orgGraph.link({ type: 'HubVaults', from: btHubRef, to: vaultRef });
      await orgGraph.link({ type: 'HubClassifiedVaults', from: btHubRef, to: classifiedRef });
      const { rows: [btNow] } = await rlsDb!.query<{ ts: string }>('SELECT clock_timestamp()::text AS ts');
      k1Timestamp = new Date(Date.parse(btNow!.ts) + 15).toISOString();
      await new Promise(resolve => setTimeout(resolve, 35));
      for (let i = 101; i <= 120; i++) {
        await orgGraph.unlink({
          type: 'HubItems',
          from: btHubRef,
          to: { type: 'HubItem', id: `item-${String(i).padStart(3, '0')}` },
        });
      }
    });

    // Bob seeds 25 items in org-beta (completely isolated org!)
    await rlsDb.withOwner(bob, async () => {
      const bobOrgAccess = (await Access.load(rlsDb!, bobPrincipal)).forOrganization('org-beta');
      const bobGraph = new Objects(rlsDb!, model, bobOrgAccess);
      await bobGraph.create({ type: 'Hub', id: 'bob-hub' }, { id: 'bob-hub', title: 'Bob Hub', status: 'draft' });
      const bobItems = Array.from({ length: 25 }, (_, idx) => {
        const id = `bob-item-${String(idx + 1).padStart(2, '0')}`;
        return {
          ref: { type: 'HubItem', id },
          properties: { id, title: `Bob ${idx + 1}`, priority: idx, visibility: 'public', processed: false },
        };
      });
      await bobGraph.createBatch(bobItems);
      await bobGraph.linkBatch(bobItems.map(i => ({ type: 'HubItems', from: { type: 'Hub', id: 'bob-hub' }, to: i.ref })));
    });

    // Boot real Gateway HTTP/MCP server backed by the NOSUPERUSER NOBYPASSRLS database!
    const tokens = new Map<string, Principal>([
      ['tok-alice', alicePrincipal],
      ['tok-carol', carolPrincipal],
      ['tok-bob', bobPrincipal],
      ['tok-agent-core', restrictedAgentPrincipal],
      ['tok-agent-core-no-tasks', { ...restrictedAgentPrincipal, scopes: ['ontology:read'] }],
      ['tok-scope-ingest', scopeRestrictedPrincipal],
      ['tok-admin-client', { ...alicePrincipal, clientId: 'admin-client' }],
      ['tok-other-admin-client', { ...alicePrincipal, clientId: 'other-admin-client' }],
      ['tok-ingest-client', { ...alicePrincipal, clientId: 'ingest-client', mcpProfile: 'ingest' }],
      ['tok-agent-client', { ...alicePrincipal, clientId: 'agent-client', mcpProfile: 'agent-core' }],
    ]);
    const host = createHostApp(
      readConfig({
        DATABASE_URL: rlsUrl.href,
        PUBLIC_URL: 'http://127.0.0.1',
        EIGOS_AUTH_MODE: 'development',
        EIGOS_DEV_TOKEN: 'dev-placeholder-token-1234567890abcdef',
      }),
      rlsDb,
      rlsRuntime,
      wave1Ontology.id,
      async token => {
        const found = tokens.get(token);
        if (!found) throw new Unauthorized('Invalid token');
        return found;
      },
    );
    server = host.app.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as AddressInfo).port;
    const baseUrl = `http://127.0.0.1:${port}`;

    const postService = async (token: string, operation: string, body: Record<string, unknown>) => {
      const res = await fetch(`${baseUrl}/ontology/services/${operation}`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${token}`,
          'Content-Type': 'application/json',
        },
        body: JSON.stringify(body),
      });
      return { status: res.status, headers: res.headers, body: (await res.json()) as Record<string, unknown> };
    };

    const connectMcp = async (token: string, profile = '') => {
      const client = new McpClient({ name: 'wave1-regression-test', version: '1.0.0' });
      await client.connect(new StreamableHTTPClientTransport(new URL(`${baseUrl}/mcp${profile}`), {
        requestInit: { headers: { Authorization: `Bearer ${token}` } },
      }));
      return client;
    };
    const callTool = async (client: McpClient, name: string, input: Record<string, unknown>) => {
      const result = await client.callTool({ name, arguments: input });
      if (result.isError) {
        const error = result.structuredContent as Record<string, unknown>;
        return { status: error.status, body: error };
      }
      const [content] = result.content as Array<{ type: string; text: string }>;
      assert.equal(content?.type, 'text');
      return { status: 200, body: JSON.parse(content!.text) as Record<string, unknown> };
    };
    const http = async (operation: string, input: Record<string, unknown>) => {
      const result = await postService('tok-alice', operation, input);
      return { status: result.status, body: result.body };
    };
    const mcpService = (client: McpClient) => (operation: string, input: Record<string, unknown>) =>
      callTool(client, `ontology_${operation}`, input);

    await t.test('HTTP and MCP preserve legacy arrays and support explicit pagination', async () => {
      const client = await connectMcp('tok-alice', '/admin');
      const mcp = mcpService(client);
      const live = { _organization: 'org-alpha', object: btHubRef, link: 'items' };
      const historical = { ...live, as: 'Hub', asOf: { knowledgeAt: k1Timestamp } };
      type RelatedObject = { ref: { id: string } };
      const ids = (items: RelatedObject[]) => items.map(item => item.ref.id);
      try {
        for (const call of [http, mcp]) {
          const overflow = await call('follow_links', { ...live, object: hubRef });
          assert.equal(overflow.status, 409);
          assert.equal(overflow.body.code, 'LIMIT_EXCEEDED');
          for (const { operation, input, count } of [
            { operation: 'follow_links', input: live, count: 100 },
            { operation: 'follow_as_of', input: historical, count: 120 },
          ]) {
            const legacy = await call(operation, input);
            assert.equal(legacy.status, 200);
            assert.ok(Array.isArray(legacy.body));
            const expected = Array.from({ length: count }, (_, i) => `item-${String(i + 1).padStart(3, '0')}`);
            assert.deepEqual([...ids(legacy.body)].sort(), expected);

            const first = await call(operation, { ...input, truncate: true });
            assert.equal(first.status, 200);
            assert.equal(first.body.limit, 50);
            assert.equal(first.body.truncated, true);
            assert.equal(typeof first.body.cursor, 'string');
            assert.deepEqual(ids(first.body.items as RelatedObject[]), expected.slice(0, 50));

            // The continuation field alone also opts in, with the existing default page size.
            const next = await call(operation, { ...input, cursor: first.body.cursor });
            assert.equal(next.status, 200);
            assert.deepEqual(ids(next.body.items as RelatedObject[]), expected.slice(50, 100));
            assert.equal(next.body.truncated, count > 100);

            const orderBy = [{ property: 'title', direction: 'asc' }];
            const oversized = await call(operation, { ...input, orderBy, limit: 1 });
            assert.equal(oversized.status, 400);
            assert.equal(oversized.body.code, 'INVALID_INPUT');
            assert.equal(oversized.body.cursor, undefined);
            assert.equal(oversized.body.items, undefined);

            const bounded = await call(operation, { ...input, orderBy, limit: 2 });
            assert.equal(bounded.status, 200);
            assert.deepEqual(ids(bounded.body.items as RelatedObject[]), expected.slice(0, 2));
            assert.equal(typeof bounded.body.cursor, 'string');
            assert.ok(Buffer.byteLength(String(bounded.body.cursor)) <= MAX_FOLLOW_CURSOR_BYTES);
            const resumed = await call(operation, { ...input, orderBy, limit: 2, cursor: bounded.body.cursor });
            assert.equal(resumed.status, 200);
            assert.equal((resumed.body.items as RelatedObject[]).length, 2);
            assert.ok(ids(resumed.body.items as RelatedObject[]).every(id => !expected.slice(0, 2).includes(id)));
          }
        }
      } finally {
        await client.close();
      }
    });

    // ------------------------------------------------------------------
    // 1. ontology_follow_links: 175 links default pagination, full walk, orderBy, cursor rejection, complete:true 409 LIMIT_EXCEEDED
    // ------------------------------------------------------------------
    await t.test('ontology_follow_links paginates 175 links cleanly with 0 duplicates/drops, orderBy, cursor validation, and complete:true LIMIT_EXCEEDED', async () => {
      // Default limit=50, truncate=true -> 200 OK (no 409 cliff!)
      const first = await postService('tok-alice', 'follow_links', {
        _organization: 'org-alpha',
        object: hubRef,
        link: 'items',
        truncate: true,
      });
      assert.equal(first.status, 200);
      const firstItems = first.body.items as Array<{ ref: { id: string } }>;
      assert.equal(firstItems.length, 50);
      assert.equal(first.body.limit, 50);
      assert.equal(first.body.truncated, true);
      assert.equal(typeof first.body.cursor, 'string');

      // Full cursor walk visits all 175 items with 0 duplicates and 0 skipped rows
      const seenIds: string[] = [];
      let cursor: string | undefined;
      let pageCount = 0;
      for (;;) {
        const page = await postService('tok-alice', 'follow_links', {
          _organization: 'org-alpha',
          object: hubRef,
          link: 'items',
          truncate: true,
          ...(cursor ? { cursor } : {}),
        });
        assert.equal(page.status, 200);
        const items = page.body.items as Array<{ ref: { id: string } }>;
        seenIds.push(...items.map(i => i.ref.id));
        pageCount++;
        if (page.body.cursor) {
          assert.equal(page.body.truncated, true);
          cursor = String(page.body.cursor);
        } else {
          assert.equal(page.body.truncated, false);
          break;
        }
      }
      assert.equal(pageCount, 4, '175 items at limit 50 takes 4 pages (50+50+50+25)');
      assert.equal(seenIds.length, 175);
      assert.equal(new Set(seenIds).size, 175, 'Zero duplicates across paginated walk');
      assert.deepEqual(
        seenIds,
        Array.from({ length: 175 }, (_, i) => `item-${String(i + 1).padStart(3, '0')}`),
      );

      // Multi-column orderBy with NULLS LAST + deterministic id ASC tie-breaker across all 175 items
      const orderedIds: string[] = [];
      const orderedPriorities: Array<number | null> = [];
      let ordCursor: string | undefined;
      for (;;) {
        const page = await postService('tok-alice', 'follow_links', {
          _organization: 'org-alpha',
          object: hubRef,
          link: 'items',
          limit: 37,
          orderBy: [
            { property: 'priority', direction: 'desc' },
            { property: 'title', direction: 'asc' },
          ],
          ...(ordCursor ? { cursor: ordCursor } : {}),
        });
        assert.equal(page.status, 200);
        const items = page.body.items as Array<{ ref: { id: string }; properties: { priority: number | null; title: string } }>;
        for (const item of items) {
          orderedIds.push(item.ref.id);
          orderedPriorities.push(item.properties.priority ?? null);
        }
        if (page.body.cursor) {
          ordCursor = String(page.body.cursor);
        } else {
          assert.equal(page.body.truncated, false);
          break;
        }
      }
      assert.equal(orderedIds.length, 175);
      assert.equal(new Set(orderedIds).size, 175, 'Zero duplicates under multi-column orderBy keyset walk');
      // Verify priority descending with NULLS LAST
      let seenNull = false;
      let prevPrio = Number.POSITIVE_INFINITY;
      for (const p of orderedPriorities) {
        if (p === null) {
          seenNull = true;
        } else {
          assert.equal(seenNull, false, 'Non-null priority must never appear after null (NULLS LAST)');
          assert.ok(p <= prevPrio, `Expected descending priority, got ${p} after ${prevPrio}`);
          prevPrio = p;
        }
      }
      assert.equal(seenNull, true, 'Test dataset must include null priorities to verify NULLS LAST');

      // Descending id orderBy
      const descIdPage = await postService('tok-alice', 'follow_links', {
        _organization: 'org-alpha',
        object: hubRef,
        link: 'items',
        limit: 5,
        orderBy: [{ property: 'id', direction: 'desc' }],
      });
      assert.equal(descIdPage.status, 200);
      assert.deepEqual(
        (descIdPage.body.items as Array<{ ref: { id: string } }>).map(i => i.ref.id),
        ['item-175', 'item-174', 'item-173', 'item-172', 'item-171'],
      );

      // Malformed or mismatched query cursors are rejected with 400 INVALID_INPUT.
      const firstCursor = String(first.body.cursor);
      for (const badReq of [
        { _organization: 'org-alpha', object: hubRef, link: 'items', cursor: 'not-valid-base64!!!' },
        { _organization: 'org-alpha', object: hubRef, link: 'items', cursor: Buffer.from('{"v":1}').toString('base64url') },
        { _organization: 'org-alpha', object: hubOtherRef, link: 'items', cursor: firstCursor },
        { _organization: 'org-alpha', object: hubRef, link: 'privateNotes', cursor: firstCursor },
        { _organization: 'org-alpha', object: hubRef, link: 'items', orderBy: [{ property: 'id', direction: 'desc' }], cursor: firstCursor },
        { _organization: 'org-alpha', object: hubRef, link: 'items', orderBy: [{ property: 'nonexistentProp', direction: 'asc' }] },
        { _organization: 'org-alpha', object: hubRef, link: 'items', orderBy: [{ property: 'tags', direction: 'asc' }] },
        { _organization: 'org-alpha', object: hubRef, link: 'items', complete: true, truncate: true },
        { _organization: 'org-alpha', object: hubRef, link: 'items', complete: true, cursor: firstCursor },
        { _organization: 'org-alpha', object: hubRef, link: 'items', extraForbiddenField: true },
      ]) {
        const res = await postService('tok-alice', 'follow_links', badReq);
        assert.equal(res.status, 400, `Expected 400 for ${JSON.stringify(badReq)}, got ${res.status}: ${JSON.stringify(res.body)}`);
        assert.equal(res.body.code, 'INVALID_INPUT');
        assert.equal(res.body.retryable, false);
      }

      // complete: true (default limit 100) and truncate: false fail closed with 409 LIMIT_EXCEEDED, retryable: false
      for (const completeReq of [
        { _organization: 'org-alpha', object: hubRef, link: 'items', complete: true },
        { _organization: 'org-alpha', object: hubRef, link: 'items', truncate: false },
        { _organization: 'org-alpha', object: hubRef, link: 'items', complete: true, limit: 150 },
      ]) {
        const res = await postService('tok-alice', 'follow_links', completeReq);
        assert.equal(res.status, 409);
        assert.equal(res.body.code, 'LIMIT_EXCEEDED');
        assert.equal(res.body.retryable, false);
        const details = res.body.details as Record<string, unknown>;
        assert.equal(details.truncated, true);
        assert.equal(typeof details.limit, 'number');
      }

      // complete: true with sufficient limit (200 >= 175) succeeds with all 175 items and totalHint
      const completeOk = await postService('tok-alice', 'follow_links', {
        _organization: 'org-alpha',
        object: hubRef,
        link: 'items',
        complete: true,
        limit: 200,
      });
      assert.equal(completeOk.status, 200);
      assert.equal((completeOk.body.items as unknown[]).length, 175);
      assert.equal(completeOk.body.truncated, false);
      assert.equal(completeOk.body.totalHint, 175);

      // Scenario cursor binding: cursor issued inside a Scenario cannot be replayed on live (and vice versa)
      const scnCreateRes = await fetch(`${baseUrl}/ontology/scenarios`, {
        method: 'POST',
        headers: { Authorization: 'Bearer tok-alice', 'Content-Type': 'application/json' },
        body: JSON.stringify({ requestId: `scn-cursor-${randomUUID()}`, name: 'Cursor Binding Check' }),
      });
      assert.equal(scnCreateRes.status, 200);
      const scn = (await scnCreateRes.json()) as { id: string };
      const scnPage = await postService('tok-alice', 'follow_links', {
        object: hubRef,
        link: 'items',
        scenarioId: scn.id,
        limit: 25,
      });
      assert.equal(scnPage.status, 200);
      assert.equal((scnPage.body.items as unknown[]).length, 25);
      assert.equal(scnPage.body.truncated, true);
      const scnCursor = String(scnPage.body.cursor);
      const replayOnLive = await postService('tok-alice', 'follow_links', {
        object: hubRef,
        link: 'items',
        limit: 25,
        cursor: scnCursor,
      });
      assert.equal(replayOnLive.status, 400);
      assert.equal(replayOnLive.body.code, 'INVALID_INPUT');
    });

    // ------------------------------------------------------------------
    // 2. Real NOSUPERUSER NOBYPASSRLS Owner + Organization RLS isolation across paginated pages
    // ------------------------------------------------------------------
    await t.test('follow_links enforces NOSUPERUSER NOBYPASSRLS Owner, Organization, and Row-Policy isolation across paginated pages', async () => {
      // Carol (viewer in org-alpha) sees ONLY 125 public HubItems (50 secret items hidden BEFORE limit/truncated!),
      // sees 0 of Alice's private notes, sees 0 of Bob's org-beta items, and cannot replay Alice's cursor!
      const carolSeen: string[] = [];
      let cursor: string | undefined;
      for (;;) {
        const page = await postService('tok-carol', 'follow_links', {
          _organization: 'org-alpha',
          object: hubRef,
          link: 'items',
          limit: 40,
          ...(cursor ? { cursor } : {}),
        });
        assert.equal(page.status, 200);
        const items = page.body.items as Array<{ ref: { id: string }; properties: { visibility: string } }>;
        for (const item of items) {
          assert.equal(item.properties.visibility, 'public', 'Row-policy hidden items must never leak to Carol');
          carolSeen.push(item.ref.id);
        }
        if (page.body.cursor) {
          assert.equal(page.body.truncated, true);
          cursor = String(page.body.cursor);
        } else {
          assert.equal(page.body.truncated, false);
          break;
        }
      }
      assert.equal(carolSeen.length, 125, 'Carol sees exactly 125 public items (50 secret hidden pre-pagination)');
      assert.equal(new Set(carolSeen).size, 125);

      // Carol sees 0 of Alice's private notes under FORCE RLS
      const carolPriv = await postService('tok-carol', 'follow_links', {
        _organization: 'org-alpha',
        object: hubRef,
        link: 'privateNotes',
        truncate: true,
      });
      assert.equal(carolPriv.status, 200);
      assert.deepEqual(carolPriv.body.items, []);
      assert.equal(carolPriv.body.truncated, false);

      // Replaying Alice's cursor as Carol fails closed with 400 INVALID_INPUT (owner binding mismatch!)
      const aliceFirst = await postService('tok-alice', 'follow_links', {
        _organization: 'org-alpha',
        object: hubRef,
        link: 'items',
        limit: 40,
      });
      const crossOwnerReplay = await postService('tok-carol', 'follow_links', {
        _organization: 'org-alpha',
        object: hubRef,
        link: 'items',
        limit: 40,
        cursor: String(aliceFirst.body.cursor),
      });
      assert.equal(crossOwnerReplay.status, 400);
      assert.equal(crossOwnerReplay.body.code, 'INVALID_INPUT');

      // Bob (org-beta) cannot read org-alpha hub-main at all under FORCE RLS!
      const bobCrossOrg = await postService('tok-bob', 'follow_links', {
        _organization: 'org-beta',
        object: hubRef,
        link: 'items',
      });
      assert.equal(bobCrossOrg.status, 404);
      assert.equal(bobCrossOrg.body.code, 'NOT_FOUND');
    });

    // ------------------------------------------------------------------
    // 3. ontology_follow_as_of: batched pagination, orderBy, cursor validation, complete: true LIMIT_EXCEEDED
    // ------------------------------------------------------------------
    await t.test('ontology_follow_as_of supports batched pagination, orderBy, cursor validation, RLS/policy filtering, and complete:true LIMIT_EXCEEDED', async () => {
      // Live hub-bt currently has 100 items, but at k1Timestamp it had 120 items!
      const liveCheck = await postService('tok-alice', 'follow_links', {
        _organization: 'org-alpha',
        object: btHubRef,
        link: 'items',
        complete: true,
        limit: 150,
      });
      assert.equal(liveCheck.status, 200);
      assert.equal((liveCheck.body.items as unknown[]).length, 100);

      // Walk follow_as_of at k1Timestamp with default limit=50 -> 50 + 50 + 20 = 120 items!
      const btSeen: string[] = [];
      let cursor: string | undefined;
      for (;;) {
        const page = await postService('tok-alice', 'follow_as_of', {
          _organization: 'org-alpha',
          object: btHubRef,
          link: 'items',
          asOf: { knowledgeAt: k1Timestamp },
          truncate: true,
          ...(cursor ? { cursor } : {}),
        });
        assert.equal(page.status, 200);
        const items = page.body.items as Array<{ ref: { id: string } }>;
        btSeen.push(...items.map(i => i.ref.id));
        if (page.body.cursor) {
          assert.equal(page.body.truncated, true);
          cursor = String(page.body.cursor);
        } else {
          assert.equal(page.body.truncated, false);
          break;
        }
      }
      assert.equal(btSeen.length, 120);
      assert.equal(new Set(btSeen).size, 120);

      // complete: true (default limit 100) on 120 historical links throws 409 LIMIT_EXCEEDED!
      const btOverflow = await postService('tok-alice', 'follow_as_of', {
        _organization: 'org-alpha',
        object: btHubRef,
        link: 'items',
        asOf: { knowledgeAt: k1Timestamp },
        complete: true,
      });
      assert.equal(btOverflow.status, 409);
      assert.equal(btOverflow.body.code, 'LIMIT_EXCEEDED');
      assert.equal(btOverflow.body.retryable, false);

      // Ordered follow_as_of with cursor walk
      const btOrdSeen: string[] = [];
      let ordCursor: string | undefined;
      for (;;) {
        const page = await postService('tok-alice', 'follow_as_of', {
          _organization: 'org-alpha',
          object: btHubRef,
          link: 'items',
          asOf: { knowledgeAt: k1Timestamp },
          limit: 45,
          orderBy: [{ property: 'priority', direction: 'desc' }],
          ...(ordCursor ? { cursor: ordCursor } : {}),
        });
        assert.equal(page.status, 200);
        btOrdSeen.push(...(page.body.items as Array<{ ref: { id: string } }>).map(i => i.ref.id));
        if (page.body.cursor) ordCursor = String(page.body.cursor);
        else break;
      }
      assert.equal(btOrdSeen.length, 120);
      assert.equal(new Set(btOrdSeen).size, 120);

      // Cross-asOf cursor replay rejected 400 INVALID_INPUT
      const btPage1 = await postService('tok-alice', 'follow_as_of', {
        _organization: 'org-alpha',
        object: btHubRef,
        link: 'items',
        asOf: { knowledgeAt: k1Timestamp },
        limit: 20,
      });
      assert.equal(btPage1.status, 200);
      const crossAsOf = await postService('tok-alice', 'follow_as_of', {
        _organization: 'org-alpha',
        object: btHubRef,
        link: 'items',
        asOf: { knowledgeAt: new Date(Date.now() + 60_000).toISOString() },
        limit: 20,
        cursor: String(btPage1.body.cursor),
      });
      assert.equal(crossAsOf.status, 400);
      assert.equal(crossAsOf.body.code, 'INVALID_INPUT');
    });

    // ------------------------------------------------------------------
    // 4. Built-in Agent follow_links tool: paginated 200 OK on >50 links (175 links!)
    // ------------------------------------------------------------------
    await t.test('Built-in Agent follow_links tool returns paginated pages cleanly on 175 links without throwing 409', async () => {
      // Seed 120 private-owner HubItems? Hub is org-scoped, so use Alice's org-alpha Hub (Alice's Access.load includes org-alpha in readableScopes!).
      const tasks = new Tasks(rlsDb!, rlsMetadata);
      const collectedViaAgent: string[] = [];
      let observedFirstTruncated = false;

      const driver: AgentDriver = {
        model: 'synthetic-wave1-driver',
        async run(_prompt, tools) {
          const followTool = tools.get('follow_links');
          assert.ok(followTool, 'Agent must register follow_links tool');
          // First call with default limit (50) on 175-link hub — previously crashed with 409!
          let cursor: string | undefined;
          let calls = 0;
          for (;;) {
            const res = (await followTool.invoke({
              links: [{ object: hubRef, link: 'items', ...(cursor ? { cursor, limit: 80 } : {}) }],
            })) as Array<{ items: Array<{ ref: { id: string } }>; cursor?: string; truncated: boolean; limit: number }>;
            assert.equal(res.length, 1);
            const page = res[0]!;
            if (calls === 0) {
              assert.equal(page.items.length, 50);
              assert.equal(page.limit, 50);
              assert.equal(page.truncated, true);
              observedFirstTruncated = true;
            }
            collectedViaAgent.push(...page.items.map(i => i.ref.id));
            calls++;
            if (page.cursor) cursor = page.cursor;
            else {
              assert.equal(page.truncated, false);
              break;
            }
          }
          // Complete the task with the collected count
          const completeTool = tools.get('request_clarification')!;
          await completeTool.invoke({ message: `Collected ${collectedViaAgent.length} linked items cleanly` });
        },
      };

      const agent = new OntologyAgent(rlsDb!, rlsMetadata, tasks, rlsRuntime, driver);
      const task = await rlsDb!.withOwner(alice, () =>
        tasks.submit(alicePrincipal, { requestId: `agent-follow-${randomUUID()}`, message: 'Inspect all hub items' }),
      );
      try {
        const claimed = await tasks.claim('interactive');
        assert.ok(claimed && claimed.id === task.id);
        await assert.rejects(
          () => rlsDb!.withOwner(alice, () => agent.run(claimed, AbortSignal.timeout(60_000))),
          /Collected 175 linked items cleanly/,
        );
      } finally {
        await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='canceled', token=NULL, lease_until=NULL WHERE id=$1`, [task.id]);
      }
      assert.equal(observedFirstTruncated, true);
      assert.equal(collectedViaAgent.length, 175);
      assert.equal(new Set(collectedViaAgent).size, 175);
    });

    // ------------------------------------------------------------------
    // 5. Machinery relatedProcessObjects on >100 links obeys maxFanOut cleanly without 409 or disabling object_rules
    // ------------------------------------------------------------------
    await t.test('Machinery relatedProcessObjects processes up to maxFanOut deterministically on 175 links without throwing 409 or disabling the rule', async () => {
      const automation = new Automation(f.db, metadata, runtime.actions);
      const aliceOrgAccess = (await Access.load(f.db, alicePrincipal)).forOrganization('org-alpha');

      // Save process rule #1 with default maxFanOut (100)
      const ruleDefault = await automation.rule(aliceOrgAccess, model, {
        name: 'Default FanOut Process Rule',
        enabled: true,
        process: { type: 'HubStatusLog', to: 'active' },
        effect: {
          action: 'MarkHubItemProcessed',
          input: {},
          related: {
            path: ['items'],
            sourceParameter: 'source',
            transitionParameter: 'transition',
            targetParameter: 'target',
          },
        },
      });

      // Save process rule #2 with explicit maxFanOut: 120
      const ruleCustom = await automation.rule(aliceOrgAccess, model, {
        name: 'Custom FanOut 120 Process Rule',
        enabled: true,
        process: { type: 'HubStatusLog', to: 'active' },
        effect: {
          action: 'MarkHubItemProcessed',
          input: {},
          related: {
            path: ['items'],
            sourceParameter: 'source',
            transitionParameter: 'transition',
            targetParameter: 'target',
            maxFanOut: 120,
          },
        },
      });

      // Save an onModified field-watch rule traversing the 175-link `items` path with maxFanOut: 30
      const watchWorkflow = await automation.workflow(aliceOrgAccess, model, {
        name: 'Hub Watch Workflow',
        description: 'No-op watch handler',
        steps: [{ name: 'Touch', action: 'MarkHubWatched', input: { hub: { object: true } } }],
      });
      const ruleWatch = await automation.rule(aliceOrgAccess, model, {
        name: 'Field Watch Over 175 Links',
        workflow: watchWorkflow.id,
        enabled: true,
        query: { type: 'Hub', where: { id: 'hub-main' } },
        onModified: {
          watch: [{ path: ['items'], properties: ['title'], maxFanOut: 30 }],
          includeAdded: false,
        },
      });

      // Transition hub-main from draft -> active (triggers both process rules on a 175-link hub!)
      const currentHub = await new Objects(f.db, model, aliceOrgAccess).read(hubRef);
      await runtime.actions.apply(
        aliceOrgAccess,
        model,
        'TransitionHubStatus',
        { hub: hubRef, expectedRevision: currentHub.revision, status: 'active' },
        `transition-hub-${randomUUID()}`,
      );

      // Capture structured truncation warning telemetry
      const warnings: string[] = [];
      const origWarn = console.warn;
      console.warn = (...args: unknown[]) => {
        warnings.push(args.map(String).join(' '));
      };
      try {
        // Scan both process rules and object rules multiple times until idle
        for (let i = 0; i < 6; i++) {
          const didProc = await automation.scanProcessRules(true);
          const didObj = await automation.scanObjectRules(true);
          if (!didProc && !didObj) break;
        }
      } finally {
        console.warn = origWarn;
      }

      // Verify ALL THREE rules remained enabled with 0 consecutive_failures and null error!
      const { rows: ruleStates } = await f.db.query<{ id: string; enabled: boolean; consecutive_failures: number; error: string | null }>(
        `SELECT id, enabled, consecutive_failures, error FROM ${f.db.schema}.object_rules WHERE id = ANY($1::uuid[])`,
        [[ruleDefault.id, ruleCustom.id, ruleWatch.id]],
      );
      assert.equal(ruleStates.length, 3);
      for (const rs of ruleStates) {
        assert.equal(rs.enabled, true, `Rule ${rs.id} must remain enabled (error=${rs.error})`);
        assert.equal(rs.consecutive_failures, 0);
        assert.equal(rs.error, null);
      }

      // Verify truncation telemetry warnings were emitted cleanly
      assert.ok(
        warnings.some(w => w.includes('automation_related_fanout_truncated') && w.includes('"maxFanOut":100')),
        `Expected truncation warning for default maxFanOut=100, got: ${warnings.join(' | ')}`,
      );
      assert.ok(
        warnings.some(w => w.includes('automation_related_fanout_truncated') && w.includes('"maxFanOut":120')),
        `Expected truncation warning for custom maxFanOut=120, got: ${warnings.join(' | ')}`,
      );
      assert.ok(
        warnings.some(w => w.includes('automation_related_fanout_truncated') && w.includes('"scope":"field_watch"') && w.includes('"maxFanOut":30')),
        `Expected truncation warning for field_watch maxFanOut=30, got: ${warnings.join(' | ')}`,
      );

      // Verify exact deterministic fan-out counts queued in workflow_runs: 100 for ruleDefault, 120 for ruleCustom!
      const { rows: runCounts } = await f.db.query<{ rule_id: string; count: string }>(
        `SELECT process_trigger->>'ruleId' AS rule_id, count(*)::text AS count
         FROM ${f.db.schema}.workflow_runs
         WHERE process_trigger->>'ruleId' = ANY($1::text[])
         GROUP BY 1`,
        [[ruleDefault.id, ruleCustom.id]],
      );
      const countByRule = new Map(runCounts.map(r => [r.rule_id, Number(r.count)]));
      assert.equal(countByRule.get(ruleDefault.id), 100, 'Default process rule queues exactly 100 bounded targets');
      assert.equal(countByRule.get(ruleCustom.id), 120, 'Custom maxFanOut=120 process rule queues exactly 120 bounded targets');

      // Execute one run targeting item-115 (index > 100!) from ruleCustom to verify verifyProcessTrigger honors trigger.maxFanOut=120!
      await f.db.query(
        `UPDATE ${f.db.schema}.workflow_runs SET state='canceled'
         WHERE process_trigger->>'ruleId'=$1 AND object_ref->>'id' <> 'item-115'`,
        [ruleCustom.id],
      );
      await f.db.query(
        `UPDATE ${f.db.schema}.workflow_runs SET state='canceled'
         WHERE process_trigger->>'ruleId'=$1`,
        [ruleDefault.id],
      );
      assert.equal(await automation.runOne(), true);
      const { rows: [run115] } = await f.db.query<{ state: string; error: string | null }>(
        `SELECT state, error FROM ${f.db.schema}.workflow_runs WHERE process_trigger->>'ruleId'=$1 AND object_ref->>'id'='item-115'`,
        [ruleCustom.id],
      );
      assert.equal(run115?.state, 'completed', `Run for item-115 must complete cleanly (error=${run115?.error})`);
      const item115 = await new Objects(f.db, model, aliceOrgAccess).read({ type: 'HubItem', id: 'item-115' });
      assert.equal(item115.properties.processed, true);
    });

    // ------------------------------------------------------------------
    // 6. Structured Error Protocol via Live Gateway HTTP + MCP (OPTIMISTIC_LOCK_CONFLICT vs LIMIT_EXCEEDED vs RATE_LIMITED with retryAfter vs BUDGET_EXCEEDED)
    // ------------------------------------------------------------------
    await t.test('Gateway HTTP and MCP structuredContent propagate code, retryable, details, and retryAfter (fixing host.ts:880)', async () => {
      // 6a. Stale-revision optimistic lock conflict via HTTP /ontology/actions and MCP apply_ontology_action
      const httpLockRes = await fetch(`${baseUrl}/ontology/actions`, {
        method: 'POST',
        headers: { Authorization: 'Bearer tok-alice', 'Content-Type': 'application/json' },
        body: JSON.stringify({
          organization: 'org-alpha',
          action: 'UpdateHubTitle',
          requestId: `lock-http-${randomUUID()}`,
          input: { hub: hubRef, expectedRevision: 9999, title: 'Stale Write' },
        }),
      });
      const httpLockBody = (await httpLockRes.json()) as Record<string, unknown>;
      assert.equal(httpLockRes.status, 409);
      assert.equal(httpLockBody.code, 'OPTIMISTIC_LOCK_CONFLICT');
      assert.equal(httpLockBody.retryable, true);

      const mcpLockRes = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-alice', {
        jsonrpc: '2.0',
        id: 101,
        method: 'tools/call',
        params: {
          name: 'apply_ontology_action',
          arguments: {
            organization: 'org-alpha',
            action: 'UpdateHubTitle',
            requestId: `lock-mcp-${randomUUID()}`,
            input: { hub: hubRef, expectedRevision: 9999, title: 'Stale MCP Write' },
          },
        },
      });
      assert.equal(mcpLockRes.status, 200);
      const mcpLockResult = (mcpLockRes.json as { result: { isError: boolean; structuredContent: Record<string, unknown> } }).result;
      assert.equal(mcpLockResult.isError, true);
      assert.equal(mcpLockResult.structuredContent.status, 409);
      assert.equal(mcpLockResult.structuredContent.code, 'OPTIMISTIC_LOCK_CONFLICT');
      assert.equal(mcpLockResult.structuredContent.retryable, true);

      // 6b. LIMIT_EXCEEDED via MCP ontology_follow_links with complete: true
      const mcpLimitRes = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-alice', {
        jsonrpc: '2.0',
        id: 102,
        method: 'tools/call',
        params: {
          name: 'ontology_follow_links',
          arguments: {
            _organization: 'org-alpha',
            object: hubRef,
            link: 'items',
            complete: true,
          },
        },
      });
      assert.equal(mcpLimitRes.status, 200);
      const mcpLimitResult = (mcpLimitRes.json as { result: { isError: boolean; structuredContent: Record<string, unknown> } }).result;
      assert.equal(mcpLimitResult.isError, true);
      assert.equal(mcpLimitResult.structuredContent.status, 409);
      assert.equal(mcpLimitResult.structuredContent.code, 'LIMIT_EXCEEDED');
      assert.equal(mcpLimitResult.structuredContent.retryable, false);
      assert.deepEqual(mcpLimitResult.structuredContent.details, { limit: 100, returned: 100, truncated: true });

      // 6c. 429 RATE_LIMITED with retryAfter preserved in HTTP Retry-After header, HTTP JSON body, AND MCP structuredContent!
      const httpRateRes = await fetch(`${baseUrl}/ontology/functions`, {
        method: 'POST',
        headers: { Authorization: 'Bearer tok-alice', 'Content-Type': 'application/json' },
        body: JSON.stringify({ function: 'RateLimitedProbe', input: { mode: 'rate' } }),
      });
      const httpRateBody = (await httpRateRes.json()) as Record<string, unknown>;
      assert.equal(httpRateRes.status, 429);
      assert.equal(httpRateBody.code, 'RATE_LIMITED');
      assert.equal(httpRateBody.retryable, true);
      assert.equal(typeof httpRateBody.retryAfter, 'number');
      assert.ok((httpRateBody.retryAfter as number) >= 1 && (httpRateBody.retryAfter as number) <= 30);
      assert.equal(httpRateRes.headers.get('retry-after'), String(httpRateBody.retryAfter));

      const mcpRateRes = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-alice', {
        jsonrpc: '2.0',
        id: 103,
        method: 'tools/call',
        params: {
          name: 'evaluate_ontology',
          arguments: { function: 'RateLimitedProbe', input: { mode: 'rate' } },
        },
      });
      assert.equal(mcpRateRes.status, 200);
      const mcpRateResult = (mcpRateRes.json as { result: { isError: boolean; structuredContent: Record<string, unknown> } }).result;
      assert.equal(mcpRateResult.isError, true);
      assert.equal(mcpRateResult.structuredContent.status, 429);
      assert.equal(mcpRateResult.structuredContent.code, 'RATE_LIMITED');
      assert.equal(mcpRateResult.structuredContent.retryable, true);
      assert.equal(typeof mcpRateResult.structuredContent.retryAfter, 'number');
      assert.ok((mcpRateResult.structuredContent.retryAfter as number) >= 1 && (mcpRateResult.structuredContent.retryAfter as number) <= 30);

      // 6d. 429 BUDGET_EXCEEDED (non-retryable) in MCP structuredContent
      const mcpBudgetRes = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-alice', {
        jsonrpc: '2.0',
        id: 104,
        method: 'tools/call',
        params: {
          name: 'evaluate_ontology',
          arguments: { function: 'RateLimitedProbe', input: { mode: 'budget' } },
        },
      });
      assert.equal(mcpBudgetRes.status, 200);
      const mcpBudgetResult = (mcpBudgetRes.json as { result: { isError: boolean; structuredContent: Record<string, unknown> } }).result;
      assert.equal(mcpBudgetResult.isError, true);
      assert.equal(mcpBudgetResult.structuredContent.status, 429);
      assert.equal(mcpBudgetResult.structuredContent.code, 'BUDGET_EXCEEDED');
      assert.equal(mcpBudgetResult.structuredContent.retryable, false);
    });

    await t.test('agent-core limits direct Function reads to a visible profile and the caller grants', async () => {
      const args = { ontology: 'WaveOne', organization: 'org-alpha', function: 'ReadHubTitle', input: { id: hubRef.id } };
      const call = async (token: string, changes: Record<string, unknown> = {}) => {
        const res = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, token, {
          jsonrpc: '2.0', id: 106, method: 'tools/call',
          params: { name: 'evaluate_ontology', arguments: { ...args, ...changes } },
        });
        assert.equal(res.status, 200, res.text);
        return res.json?.result as { isError?: boolean; content: { text: string }[]; structuredContent?: { status: number } };
      };
      const read = await call('tok-agent-core-no-tasks');
      assert.notEqual(read.isError, true);
      assert.deepEqual(JSON.parse(read.content[0]!.text), { title: 'Main Hub' });
      for (const changes of [
        { organization: 'org-beta' }, { organization: undefined }, { ontology: undefined },
        { function: 'MarkHubWatchedFn' }, { function: 'RateLimitedProbe', input: { mode: 'rate' } },
        { taskId: randomUUID() }, { scenarioId: randomUUID() },
      ]) {
        assert.equal((await call('tok-agent-core', changes)).structuredContent?.status, 403, JSON.stringify(changes));
      }
      assert.equal((await call('tok-carol')).structuredContent?.status, 403);
    });

    await t.test('agent-core can submit, follow and answer its original Action task, with task scopes and ownership enforced', async () => {
      const client = await connectMcp('tok-agent-core', '/agent-core');
      const otherOwner = await connectMcp('tok-bob', '/agent-core');
      const missingScopes = await connectMcp('tok-agent-core-no-tasks', '/agent-core');
      try {
        const listed = new Set((await client.listTools()).tools.map(tool => tool.name));
        assert.ok(listed.has('get_task') && listed.has('respond_to_task'));
        assert.ok(!listed.has('submit_task') && !listed.has('list_pa_requests'));

        const note = { type: 'PrivateNote', id: 'priv-01' };
        const action = { action: 'UpdatePrivateNote', input: { note, summary: 'Approved agent-core summary' } };
        const queued = await callTool(client, 'execute_ontology_action', {
          requestId: 'agent-core-task-lifecycle',
          code: `async ({ applyAction }) => { await applyAction(${JSON.stringify(action)}); return null; }`,
        });
        assert.equal(queued.status, 200, JSON.stringify(queued.body));
        const taskId = (queued.body.task as { id: string }).id;
        const submitted = await callTool(client, 'get_task', { taskId });
        assert.equal(submitted.status, 200);
        assert.equal(submitted.body.id, taskId);
        assert.equal(submitted.body.state, 'submitted');

        const pa = new PARequests(host.tasks);
        const worker = new Worker(host.tasks, {
          async run(task, signal) {
            assert.equal(task.id, taskId);
            const answer = await pa.request(task, 'approve-note', 'synthetic.confirm', {}, {
              type: 'object', properties: { approved: { const: true } }, required: ['approved'], additionalProperties: false,
            });
            assert.deepEqual(answer, { approved: true });
            const access = await Access.load(host.tasks.db, { owner: task.owner, scopes: task.scopes });
            const invocation = task.input.actionInvocation!.action;
            const result = await rlsRuntime.actions.apply(
              access, await rlsMetadata.get(task.release), invocation.action!, invocation.input,
              task.request_id, undefined, undefined, signal,
            );
            return new TaskResult(result, access.dataRequirements());
          },
        });
        assert.equal(await worker.runOne('interactive'), true);
        const pending = await callTool(client, 'get_task', { taskId });
        assert.equal(pending.status, 200);
        assert.equal(pending.body.state, 'input-required');
        const request = pending.body.result as { kind: string; requestId: string };
        assert.equal(request.kind, 'pa-request');
        const response = { taskId, requestId: request.requestId, response: { approved: true } };
        const agentUrl = `${baseUrl}/mcp/agent-core`;
        await assertTaskReads(agentUrl, 'tok-agent-core', taskId, 'input-required', request.requestId);
        await assertTaskReads(agentUrl, 'tok-agent-client', taskId, 'denied', request.requestId);
        await assertTaskReads(`${baseUrl}/mcp/admin`, 'tok-admin-client', taskId, 'input-required', request.requestId);
        const otherClient = await connectMcp('tok-agent-client', '/agent-core');
        try {
          const denied = await callTool(otherClient, 'respond_to_task', response);
          assert.equal(denied.status, 404);
          assert.equal(denied.body.code, 'NOT_FOUND');
        } finally {
          await otherClient.close();
        }
        for (const [blocked, status, code] of [[otherOwner, 404, 'NOT_FOUND'], [missingScopes, 403, 'FORBIDDEN']] as const) {
          for (const [tool, input] of [['get_task', { taskId }], ['respond_to_task', response]] as const) {
            const denied = await callTool(blocked, tool, input);
            assert.equal(denied.status, status);
            assert.equal(denied.body.code, code);
          }
        }
        const resumed = await callTool(client, 'respond_to_task', response);
        assert.equal(resumed.status, 200, JSON.stringify(resumed.body));
        assert.equal(resumed.body.id, taskId);
        assert.equal(resumed.body.state, 'submitted');
        assert.equal(await worker.runOne('interactive'), true);
        const completed = await callTool(client, 'get_task', { taskId });
        assert.equal(completed.status, 200);
        assert.equal(completed.body.id, taskId);
        assert.equal(completed.body.state, 'completed', JSON.stringify(completed.body));
        const edited = await http('read_object', { object: note });
        assert.equal(edited.status, 200);
        assert.equal((edited.body.properties as { summary: string }).summary, action.input.summary);
      } finally {
        await Promise.all([client.close(), otherOwner.close(), missingScopes.close()]);
      }
    });

    // ------------------------------------------------------------------
    await t.test('unbound tasks remain owner-readable by admin and fail closed on every restricted read', async () => {
      const task = await host.tasks.submit(alicePrincipal, { requestId: randomUUID(), message: 'Legacy unbound task' });
      try {
        assert.equal(task.input.paClient, undefined);
        await assertTaskReads(`${baseUrl}/mcp/admin`, 'tok-alice', task.id, 'submitted');
        await assertTaskReads(`${baseUrl}/mcp`, 'tok-alice', task.id, 'denied');
        await assertTaskReads(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', task.id, 'denied');
        await assertTaskReads(`${baseUrl}/mcp/agent-core`, 'tok-alice', task.id, 'denied');
      } finally {
        await host.tasks.cancel(alicePrincipal, task.id);
      }
    });

    await t.test('member token respects agent-core task limits, while the same account’s operator client retains admin access', async () => {
      const owner = 'wave1-member';
      const accounts = new Accounts(f.db, 'open');
      await accounts.provision(owner, emailDigest('member@example.test'));
      const token = await accounts.issueAgentToken(owner);
      assert.ok(token);
      await setGrants(f.db, owner, [{ resource: 'Eigos', permission: 'view_definition' }]);
      const business: BusinessAdapter = {
        card: agentCard('http://127.0.0.1'), profile() {}, mountPortal() {}, mountWorkbench() {},
        instructions: () => 'Synthetic member test', submitDescription: 'Submit task', taskRead: () => false,
        validateQuote() {}, mountTasks() {}, registerTools() {},
      };
      const memberHost = createHostApp(readConfig({
        DATABASE_URL: rlsUrl.href, PUBLIC_URL: 'https://127.0.0.1', EIGOS_AUTH_MODE: 'jwt',
        OAUTH_ISSUER: 'https://issuer.example.test/', OAUTH_AUDIENCE: 'https://127.0.0.1',
        OAUTH_JWKS_URL: 'https://issuer.example.test/jwks', OAUTH_MEMBER_CLIENT_ID: 'member-portal',
        OAUTH_MEMBER_CLIENT_SECRET: randomUUID(), OAUTH_MEMBER_MCP_CLIENT_ID: 'member-mcp',
        OAUTH_EXISTING_CLIENT_IDS: 'operator', EIGOS_PORTAL_SECRET: randomUUID(), EIGOS_ACCOUNT_LINK_SECRET: randomUUID(),
        EIGOS_ENFORCE_OWNER_RLS: 'true', EIGOS_SIGNUP: 'open',
      }), rlsDb!, rlsRuntime, 'Eigos', async bearer => {
        if (bearer !== 'operator-token') throw new Unauthorized('Invalid token');
        return { ...alicePrincipal, owner, clientId: 'operator' };
      }, business);
      const listener = memberHost.app.listen(0, '127.0.0.1');
      try {
        await once(listener, 'listening');
        const url = `http://127.0.0.1:${(listener.address() as AddressInfo).port}/mcp`;
        const rpc = (path: string, bearer: string, method: string, params: Record<string, unknown>) =>
          callMcpJsonRpc(url + path, bearer, { jsonrpc: '2.0', id: 1, method, params });
        const submit = async (bearer: string, path = '') => {
          const res = await rpc(path, bearer, 'tools/call', {
            name: 'submit_task', arguments: { requestId: randomUUID(), message: 'Test task management' },
          });
          const result = res.json?.result as { content: { text: string }[]; isError?: boolean };
          assert.ok(result && !result.isError, res.text);
          return (JSON.parse(result.content[0]!.text) as { id: string }).id;
        };
        const taskId = await submit(token);
        const operatorId = await submit('operator-token', '/admin');
        const init = { protocolVersion: '2025-11-25', capabilities: { tasks: {} }, clientInfo: { name: 'member', version: '1' } };
        for (const path of ['/agent-core', '']) {
          const res = await rpc(path, token, 'initialize', init);
          const caps = (res.json?.result as { capabilities: { tasks: Record<string, unknown> } }).capabilities.tasks;
          assert.ok(caps.requests);
          assert.equal(caps.list, undefined);
          assert.equal(caps.cancel, undefined);
          for (const method of ['tasks/list', 'tasks/cancel']) {
            const denied = await rpc(path, token, method, method === 'tasks/list' ? {} : { taskId });
            const error = denied.json?.error as { data: { status: number; code: string } };
            assert.equal(error.data.status, 403);
            assert.equal(error.data.code, 'FORBIDDEN');
          }
          await assertTaskReads(url + path, token, taskId, 'submitted');
          await assertTaskReads(url + path, token, operatorId, 'denied');
        }
        const row = (await f.db.query(`SELECT state, input->>'paClient' AS binding FROM ${f.db.schema}.tasks WHERE owner=$1 AND id=$2`, [owner, taskId])).rows[0];
        assert.deepEqual(row, { state: 'submitted', binding: 'account-token' });
        assert.equal((await rpc('/admin', token, 'initialize', init)).status, 403);
        // Bare /mcp defaults to agent-core even for operator tokens; explicit /admin grants admin access.
        const opDefaultDenied = await rpc('', 'operator-token', 'tasks/list', {});
        assert.equal((opDefaultDenied.json?.error as { data: { status: number; code: string } }).data.status, 403);
        await assertTaskReads(url + '/admin', 'operator-token', taskId, 'submitted');
        const listed = await rpc('/admin', 'operator-token', 'tasks/list', {});
        assert.ok((listed.json?.result as { tasks: { taskId: string }[] }).tasks.some(t => t.taskId === operatorId));
        const canceled = await rpc('/admin', 'operator-token', 'tasks/cancel', { taskId: operatorId });
        assert.equal((canceled.json?.result as { status: string }).status, 'cancelled');
      } finally {
        await new Promise<void>(resolve => listener.close(() => resolve()));
        await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='canceled' WHERE owner=$1 AND state='submitted'`, [owner]);
      }
    });

    // 7. /mcp Role-Based Profile Tool Pruning, Fail-Closed tools/call Enforcement, Principal Restriction, & Version Sync
    // ------------------------------------------------------------------
    await t.test('/mcp profiles prune tools/list, enforce fail-closed FORBIDDEN on tools/call, prevent principal escalation, reject invalid/conflicting profiles, and report synced package.json version', async () => {
      assert.equal(foundryEngineVersion(), PACKAGE_VERSION);

      // 7a. MCP SDK Client initialize reports exact engine version from package.json (NOT hardcoded 0.2.0!)
      const client = new McpClient({ name: 'wave1-test-client', version: '1.0.0' });
      const transport = new StreamableHTTPClientTransport(new URL(`${baseUrl}/mcp/agent-core`), {
        requestInit: { headers: { Authorization: 'Bearer tok-alice' } },
      });
      await client.connect(transport);
      try {
        assert.equal(client.getServerVersion()?.version, PACKAGE_VERSION);
        const listed = await client.listTools();
        const names = new Set(listed.tools.map(tool => tool.name));
        for (const name of ['query_ontology', 'evaluate_ontology', 'ontology_check_model_clearance']) {
          const annotations = listed.tools.find(tool => tool.name === name)?.annotations;
          assert.equal(annotations?.readOnlyHint, true, name);
          assert.equal(annotations?.openWorldHint, false, name);
        }
        assert.equal(names.size, MCP_AGENT_CORE_TOOLS.size, `agent-core must expose exactly ${MCP_AGENT_CORE_TOOLS.size} tools, got ${names.size}`);
        for (const expected of MCP_AGENT_CORE_TOOLS) {
          assert.ok(names.has(expected), `agent-core missing expected tool ${expected}`);
        }
        assert.equal(names.has('ontology_migrate_data'), false);
        assert.equal(names.has('ontology_register_compute_endpoint'), false);
        assert.equal(names.has('ontology_list_cleared_models'), false);

        // Calling allowed tool (ontology_follow_links) on agent-core succeeds with 200 paginated result!
        const allowedCall = await client.callTool({
          name: 'ontology_follow_links',
          arguments: { _organization: 'org-alpha', object: hubRef, link: 'items', limit: 10 },
        });
        assert.notEqual(allowedCall.isError, true);
        const textBlock = (allowedCall.content as Array<{ type: string; text?: string }>)[0]!;
        const parsedPage = JSON.parse(textBlock.text!) as { items: unknown[]; truncated: boolean; cursor?: string; limit: number };
        assert.equal(parsedPage.items.length, 10);
        assert.equal(parsedPage.truncated, true);
        assert.equal(typeof parsedPage.cursor, 'string');

        // CRITICAL SECURITY: Calling admin-only tools on agent-core MUST fail closed with FORBIDDEN (code: 'FORBIDDEN', retryable: false)!
        for (const forbiddenTool of ['ontology_migrate_data', 'ontology_register_compute_endpoint', 'ontology_save_rule', 'ontology_list_cleared_models']) {
          const blocked = await client.callTool({ name: forbiddenTool, arguments: {} });
          assert.equal(blocked.isError, true, `${forbiddenTool} must fail on agent-core`);
          const sc = blocked.structuredContent as Record<string, unknown>;
          assert.equal(sc.status, 403);
          assert.equal(sc.code, 'FORBIDDEN');
          assert.equal(sc.retryable, false);
        }
      } finally {
        await client.close();
      }

      // 7b. Query param (?profile=ingest) and header (x-foundry-mcp-profile: ingest) expose ONLY ingest tools (~30) and block non-ingest tools
      for (const [url, headers] of [
        [`${baseUrl}/mcp?profile=ingest`, {}],
        [`${baseUrl}/mcp`, { 'x-foundry-mcp-profile': 'ingest' }],
        [`${baseUrl}/mcp/ingest`, {}],
      ] as Array<[string, Record<string, string>]>) {
        const listRes = await callMcpJsonRpc(url, 'tok-alice', { jsonrpc: '2.0', id: 201, method: 'tools/list', params: {} }, headers);
        assert.equal(listRes.status, 200);
        const tools = ((listRes.json as { result: { tools: Array<{ name: string }> } }).result.tools).map(x => x.name);
        assert.equal(tools.length, MCP_INGEST_TOOLS.size, `ingest profile must expose ${MCP_INGEST_TOOLS.size} tools, got ${tools.length}`);
        for (const toolName of tools) {
          assert.ok(MCP_INGEST_TOOLS.has(toolName), `Unexpected tool in ingest profile: ${toolName}`);
        }
        assert.ok(tools.includes('ontology_submit_stream_batch'));
        assert.ok(tools.includes('ontology_create_inbound_listener'));
        assert.ok(tools.includes('ontology_change_consumer_lag'));
        assert.equal(tools.includes('ontology_migrate_data'), false);

        const blockedCall = await callMcpJsonRpc(
          url,
          'tok-alice',
          { jsonrpc: '2.0', id: 202, method: 'tools/call', params: { name: 'ontology_register_compute_endpoint', arguments: {} } },
          headers,
        );
        assert.equal(blockedCall.status, 200);
        const sc = (blockedCall.json as { result: { isError: boolean; structuredContent: Record<string, unknown> } }).result.structuredContent;
        assert.equal(sc.status, 403);
        assert.equal(sc.code, 'FORBIDDEN');
        assert.equal(sc.retryable, false);
      }

      // 7c. Bare /mcp defaults to least-privilege agent-core; explicit /mcp/admin, /mcp/full, ?profile=full expose full ~220+ tool surface
      const bareDefaultRes = await callMcpJsonRpc(`${baseUrl}/mcp`, 'tok-alice', { jsonrpc: '2.0', id: 2029, method: 'tools/list', params: {} });
      assert.equal(bareDefaultRes.status, 200);
      const bareDefaultTools = ((bareDefaultRes.json as { result: { tools: Array<{ name: string }> } }).result.tools).map(x => x.name);
      assert.equal(bareDefaultTools.length, MCP_AGENT_CORE_TOOLS.size, `Bare /mcp must default to agent-core (${MCP_AGENT_CORE_TOOLS.size} tools), got ${bareDefaultTools.length}`);
      assert.equal(bareDefaultTools.includes('ontology_migrate_data'), false);
      assert.equal(bareDefaultTools.includes('ontology_register_compute_endpoint'), false);

      for (const url of [`${baseUrl}/mcp/admin`, `${baseUrl}/mcp/full`, `${baseUrl}/mcp?profile=full`]) {
        const listRes = await callMcpJsonRpc(url, 'tok-alice', { jsonrpc: '2.0', id: 203, method: 'tools/list', params: {} });
        assert.equal(listRes.status, 200);
        const tools = ((listRes.json as { result: { tools: Array<{ name: string }> } }).result.tools).map(x => x.name);
        assert.ok(tools.length > 200, `Expected full admin toolset (>200), got ${tools.length}`);
        assert.ok(tools.includes('ontology_migrate_data'));
        assert.ok(tools.includes('ontology_register_compute_endpoint'));
      }

      // 7d. Invalid profile & conflicting profile specifications fail closed with HTTP 400 INVALID_INPUT
      for (const [url, headers] of [
        [`${baseUrl}/mcp/unknown-profile`, {}],
        [`${baseUrl}/mcp?profile=unknown-profile`, {}],
        [`${baseUrl}/mcp`, { 'x-foundry-mcp-profile': 'unknown-profile' }],
        [`${baseUrl}/mcp/agent-core`, { 'x-foundry-mcp-profile': 'admin' }],
        [`${baseUrl}/mcp/agent-core?profile=ingest`, {}],
        [`${baseUrl}/mcp?profile=ingest`, { 'x-foundry-mcp-profile': 'admin' }],
      ] as Array<[string, Record<string, string>]>) {
        const res = await callMcpJsonRpc(url, 'tok-alice', { jsonrpc: '2.0', id: 204, method: 'tools/list', params: {} }, headers);
        assert.equal(res.status, 400, `Expected 400 for ${url} + ${JSON.stringify(headers)}, got ${res.status}`);
        assert.equal(res.json?.code, 'INVALID_INPUT');
        assert.equal(res.json?.retryable, false);
      }

      // 7e. Principal profile restrictions cannot be bypassed or escalated via ?profile=admin, /mcp/admin, or headers!
      const restrictedDefault = await callMcpJsonRpc(`${baseUrl}/mcp`, 'tok-agent-core', { jsonrpc: '2.0', id: 205, method: 'tools/list', params: {} });
      assert.equal(restrictedDefault.status, 200);
      assert.equal(
        ((restrictedDefault.json as { result: { tools: unknown[] } }).result.tools).length,
        MCP_AGENT_CORE_TOOLS.size,
        'Principal restricted to agent-core must default to agent-core on bare /mcp',
      );
      for (const [url, headers] of [
        [`${baseUrl}/mcp?profile=admin`, {}],
        [`${baseUrl}/mcp/admin`, {}],
        [`${baseUrl}/mcp`, { 'x-foundry-mcp-profile': 'admin' }],
        [`${baseUrl}/mcp/ingest`, {}],
      ] as Array<[string, Record<string, string>]>) {
        const esc = await callMcpJsonRpc(url, 'tok-agent-core', { jsonrpc: '2.0', id: 206, method: 'tools/list', params: {} }, headers);
        assert.equal(esc.status, 403, `Expected 403 FORBIDDEN on escalation attempt ${url}`);
        assert.equal(esc.json?.code, 'FORBIDDEN');
        assert.equal(esc.json?.retryable, false);
      }

      // Scope-based restriction (mcp:profile:ingest) also prevents escalating to admin
      const scopeDefault = await callMcpJsonRpc(`${baseUrl}/mcp`, 'tok-scope-ingest', { jsonrpc: '2.0', id: 207, method: 'tools/list', params: {} });
      assert.equal(scopeDefault.status, 200);
      assert.equal(((scopeDefault.json as { result: { tools: unknown[] } }).result.tools).length, MCP_INGEST_TOOLS.size);
      const scopeEsc = await callMcpJsonRpc(`${baseUrl}/mcp?profile=admin`, 'tok-scope-ingest', { jsonrpc: '2.0', id: 208, method: 'tools/list', params: {} });
      assert.equal(scopeEsc.status, 403);
      assert.equal(scopeEsc.json?.code, 'FORBIDDEN');

      // 7f. Explicit FOUNDRY_MCP_DEFAULT_PROFILE=admin opts bare /mcp back into the full admin profile
      const hostAdminDefault = createHostApp(
        readConfig({
          DATABASE_URL: rlsUrl.href,
          PUBLIC_URL: 'http://127.0.0.1',
          EIGOS_AUTH_MODE: 'development',
          EIGOS_DEV_TOKEN: 'dev-placeholder-token-1234567890abcdef',
          FOUNDRY_MCP_DEFAULT_PROFILE: 'admin',
        }),
        rlsDb!,
        rlsRuntime,
        wave1Ontology.id,
        async () => alicePrincipal,
      );
      const serverDefault = hostAdminDefault.app.listen(0, '127.0.0.1');
      await once(serverDefault, 'listening');
      try {
        const defaultPort = (serverDefault.address() as AddressInfo).port;
        const listRes = await callMcpJsonRpc(`http://127.0.0.1:${defaultPort}/mcp`, 'tok-alice', {
          jsonrpc: '2.0',
          id: 209,
          method: 'tools/list',
          params: {},
        });
        assert.equal(listRes.status, 200);
        const adminTools = ((listRes.json as { result: { tools: unknown[] } }).result.tools).length;
        assert.ok(adminTools > 200, `Expected FOUNDRY_MCP_DEFAULT_PROFILE=admin to expose >200 tools, got ${adminTools}`);
      } finally {
        await new Promise<void>(resolve => serverDefault.close(() => resolve()));
      }
    });

    // ------------------------------------------------------------------
    // 8. Fix Round 1 Regression Tests (P1-1 MCP Tasks gating & paClient ownership, P1-2 pre-auth schema oracle, P1-3 cursor NUL byte)
    // ------------------------------------------------------------------
    await t.test('P1-1: MCP Tasks protocol methods enforce profile allowlists and OAuth client ownership fail-closed', async () => {
      // 8a. Verify initialize capability advertisement matches each profile
      const initParams = {
        protocolVersion: '2025-11-25',
        capabilities: { tasks: {} },
        clientInfo: { name: 'p1-1-probe', version: '1.0.0' },
      };
      const adminInit = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-admin-client', {
        jsonrpc: '2.0', id: 301, method: 'initialize', params: initParams,
      });
      assert.equal(adminInit.status, 200);
      const adminCaps = (adminInit.json as { result: { capabilities: { tasks?: { list?: unknown; cancel?: unknown } } } }).result.capabilities;
      assert.ok(adminCaps.tasks?.list, '/mcp/admin must advertise tasks.list');
      assert.ok(adminCaps.tasks?.cancel, '/mcp/admin must advertise tasks.cancel');

      const agentInit = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', {
        jsonrpc: '2.0', id: 302, method: 'initialize', params: initParams,
      });
      assert.equal(agentInit.status, 200);
      const agentCaps = (agentInit.json as { result: { capabilities: { tasks?: { list?: unknown; cancel?: unknown } } } }).result.capabilities;
      assert.ok(agentCaps.tasks, '/mcp/agent-core advertises tasks read capability');
      assert.equal(agentCaps.tasks?.list, undefined, '/mcp/agent-core must NOT advertise tasks.list');
      assert.equal(agentCaps.tasks?.cancel, undefined, '/mcp/agent-core must NOT advertise tasks.cancel');

      const ingestInit = await callMcpJsonRpc(`${baseUrl}/mcp/ingest`, 'tok-ingest-client', {
        jsonrpc: '2.0', id: 303, method: 'initialize', params: initParams,
      });
      assert.equal(ingestInit.status, 200);
      const ingestCaps = (ingestInit.json as { result: { capabilities: { tasks?: unknown } } }).result.capabilities;
      assert.equal(ingestCaps.tasks, undefined, '/mcp/ingest must NOT advertise tasks capability');

      // 8b. Admin submits a task owned by clientId='admin-client'
      const submitAdmin = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-admin-client', {
        jsonrpc: '2.0',
        id: 304,
        method: 'tools/call',
        params: {
          name: 'submit_task',
          arguments: { requestId: `p1-1-admin-${randomUUID()}`, message: 'Admin task protected from restricted profiles' },
        },
      });
      assert.equal(submitAdmin.status, 200);
      const adminTask = JSON.parse(
        ((submitAdmin.json as { result: { content: Array<{ text: string }> } }).result.content[0]!).text,
      ) as { id: string; state: string };
      assert.equal(adminTask.state, 'submitted');

      let agentTaskId: string | undefined;
      try {
        // 8c. Restricted ingest principal gets 403 FORBIDDEN on ALL 4 MCP Tasks methods
        for (const [method, params] of [
          ['tasks/list', {}],
          ['tasks/get', { taskId: adminTask.id }],
          ['tasks/result', { taskId: adminTask.id }],
          ['tasks/cancel', { taskId: adminTask.id }],
          ['tasks/get', { taskId: 'not-a-uuid' }],
        ] as Array<[string, Record<string, unknown>]>) {
          const denied = await callMcpJsonRpc(`${baseUrl}/mcp/ingest`, 'tok-ingest-client', {
            jsonrpc: '2.0', id: 310, method, params,
          });
          assert.equal(denied.status, 200);
          const err = (denied.json as { error?: { data?: { status?: number; code?: string; retryable?: boolean } } }).error;
          assert.ok(err, `Expected MCP error on /mcp/ingest ${method}`);
          assert.equal(err.data?.status, 403, `Expected 403 on /mcp/ingest ${method}, got ${JSON.stringify(err)}`);
          assert.equal(err.data?.code, 'FORBIDDEN');
          assert.equal(err.data?.retryable, false);
        }

        // 8d. Restricted agent-core principal gets 403 FORBIDDEN on tasks/list & tasks/cancel, and 404 on admin-client's tasks/get & tasks/result
        for (const [method, params] of [
          ['tasks/list', {}],
          ['tasks/cancel', { taskId: adminTask.id }],
        ] as Array<[string, Record<string, unknown>]>) {
          const denied = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', {
            jsonrpc: '2.0', id: 320, method, params,
          });
          assert.equal(denied.status, 200);
          const err = (denied.json as { error?: { data?: { status?: number; code?: string; retryable?: boolean } } }).error;
          assert.ok(err, `Expected MCP error on /mcp/agent-core ${method}`);
          assert.equal(err.data?.status, 403, `Expected 403 on /mcp/agent-core ${method}, got ${JSON.stringify(err)}`);
          assert.equal(err.data?.code, 'FORBIDDEN');
          assert.equal(err.data?.retryable, false);
        }
        for (const method of ['tasks/get', 'tasks/result'] as const) {
          const crossClientRead = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', {
            jsonrpc: '2.0', id: 325, method, params: { taskId: adminTask.id },
          });
          assert.equal(crossClientRead.status, 200);
          const err = (crossClientRead.json as { error?: { data?: { status?: number; code?: string } } }).error;
          assert.ok(err, `Expected cross-client denial on /mcp/agent-core ${method}`);
          assert.equal(err.data?.status, 404);
          assert.equal(err.data?.code, 'NOT_FOUND');
        }

        // 8e. agent-core CAN read its own execute_ontology_action task via tasks/get & tasks/result, but still cannot cancel via tasks/cancel
        const agentExec = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', {
          jsonrpc: '2.0',
          id: 328,
          method: 'tools/call',
          params: {
            name: 'execute_ontology_action',
            arguments: {
              requestId: `p1-1-agent-own-${randomUUID()}`,
              code: `async ({ applyAction }) => { await applyAction(${JSON.stringify({
                action: 'CreateHub',
                input: { id: `p1-1-hub-${randomUUID()}`, title: 'Agent Own Hub' },
              })}); return { ok: true }; }`,
            },
          },
        });
        assert.equal(agentExec.status, 200);
        const agentExecBody = JSON.parse(
          ((agentExec.json as { result: { content: Array<{ text: string }> } }).result.content[0]!).text,
        ) as { task: { id: string } };
        agentTaskId = agentExecBody.task.id;

        const ownGet = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', {
          jsonrpc: '2.0', id: 329, method: 'tasks/get', params: { taskId: agentTaskId },
        });
        assert.equal((ownGet.json as { result?: { taskId: string; status: string } }).result?.taskId, agentTaskId);
        const ownResult = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', {
          jsonrpc: '2.0', id: 330, method: 'tasks/result', params: { taskId: agentTaskId },
        });
        assert.equal(
          (ownResult.json as { result?: { structuredContent?: { id: string } } }).result?.structuredContent?.id,
          agentTaskId,
        );
        const ownCancelDenied = await callMcpJsonRpc(`${baseUrl}/mcp/agent-core`, 'tok-agent-client', {
          jsonrpc: '2.0', id: 331, method: 'tasks/cancel', params: { taskId: agentTaskId },
        });
        assert.equal((ownCancelDenied.json as { error?: { data?: { status?: number; code?: string } } }).error?.data?.status, 403);
        assert.equal((ownCancelDenied.json as { error?: { data?: { code?: string } } }).error?.data?.code, 'FORBIDDEN');

        // 8f. Another OAuth client on /mcp/admin (clientId='other-admin-client') CANNOT cancel admin-client's task!
        const crossClientCancel = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-other-admin-client', {
          jsonrpc: '2.0', id: 332, method: 'tasks/cancel', params: { taskId: adminTask.id },
        });
        assert.equal(crossClientCancel.status, 200);
        const crossErr = (crossClientCancel.json as { error?: { data?: { status?: number; code?: string } } }).error;
        assert.equal(crossErr?.data?.status, 404);
        assert.equal(crossErr?.data?.code, 'NOT_FOUND');

        const httpCrossCancel = await fetch(`${baseUrl}/tasks/${adminTask.id}/cancel`, {
          method: 'POST',
          headers: { Authorization: 'Bearer tok-other-admin-client' },
        });
        assert.equal(httpCrossCancel.status, 404);

        // 8g. Original admin-client on /mcp/admin keeps full tasks/list, tasks/get, tasks/result, tasks/cancel parity!
        const adminList = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-admin-client', {
          jsonrpc: '2.0', id: 333, method: 'tasks/list', params: { limit: 20 },
        });
        const listedIds = ((adminList.json as { result?: { tasks: Array<{ taskId: string }> } }).result?.tasks ?? []).map(x => x.taskId);
        assert.ok(listedIds.includes(adminTask.id), 'admin tasks/list must include adminTask');

        const adminGet = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-admin-client', {
          jsonrpc: '2.0', id: 334, method: 'tasks/get', params: { taskId: adminTask.id },
        });
        assert.equal((adminGet.json as { result?: { status: string } }).result?.status, 'working');

        const adminCancel = await callMcpJsonRpc(`${baseUrl}/mcp/admin`, 'tok-admin-client', {
          jsonrpc: '2.0', id: 335, method: 'tasks/cancel', params: { taskId: adminTask.id },
        });
        assert.equal((adminCancel.json as { result?: { taskId: string; status: string } }).result?.status, 'cancelled');
      } finally {
        for (const id of [adminTask.id, agentTaskId]) {
          if (id) {
            await f.db.query(`UPDATE ${f.db.schema}.tasks SET state='canceled', token=NULL, lease_until=NULL WHERE id=$1`, [id]);
          }
        }
      }
    });

    await t.test('P1-2: follow_links and follow_as_of enforce authorization and classification before orderBy/cursor validation (zero schema oracle)', async () => {
      const orderByProbes = [
        [{ property: 'nonExistentProp', direction: 'asc' }],
        [{ property: 'secretTags', direction: 'asc' }],
        [{ property: 'secretCode', direction: 'asc' }],
      ] as const;

      // 8h. Unauthorized Carol (zero grants on SecretVault / HubVaults) receives identical 403 FORBIDDEN for all 3 orderBy probes and bad cursor on BOTH follow_links & follow_as_of!
      for (const [operation, baseInput] of [
        ['follow_links', { _organization: 'org-alpha', object: hubRef, link: 'vaults', limit: 5 }],
        ['follow_as_of', { _organization: 'org-alpha', object: btHubRef, link: 'vaults', asOf: { knowledgeAt: k1Timestamp }, limit: 5 }],
      ] as Array<[string, Record<string, unknown>]>) {
        const observedErrors: string[] = [];
        for (const orderBy of orderByProbes) {
          const res = await postService('tok-carol', operation, { ...baseInput, orderBy });
          assert.equal(res.status, 403, `Expected 403 on ${operation} with ${JSON.stringify(orderBy)}, got ${res.status}: ${JSON.stringify(res.body)}`);
          assert.equal(res.body.code, 'FORBIDDEN');
          assert.equal(res.body.retryable, false);
          assert.ok(!String(res.body.error).includes('SecretVault'), `Error must never leak target type name: ${res.body.error}`);
          observedErrors.push(String(res.body.error));
        }
        assert.equal(new Set(observedErrors).size, 1, `All 3 orderBy probes on ${operation} must return identical 403 error message`);

        const cursorProbe = await postService('tok-carol', operation, { ...baseInput, cursor: 'malformed-cursor!!!' });
        assert.equal(cursorProbe.status, 403, `Expected 403 before cursor validation on ${operation}, got ${cursorProbe.status}`);
        assert.equal(cursorProbe.body.code, 'FORBIDDEN');
      }

      // 8i. Classification-hidden target (ClassifiedVault sensitivity=RESTRICTED under clearance=INTERNAL) returns identical empty page regardless of orderBy on BOTH followPage & followLinksAsOfPage!
      await rlsDb!.withOwner(alice, async () => {
        const aliceOrgAccess = (await Access.load(rlsDb!, alicePrincipal)).forOrganization('org-alpha');
        const graph = new Objects(rlsDb!, model, aliceOrgAccess);
        const classifiedProbes = [
          [{ property: 'nonExistentProp', direction: 'asc' as const }],
          [{ property: 'classifiedTags', direction: 'asc' as const }],
          [{ property: 'classifiedCode', direction: 'asc' as const }],
        ];
        for (const orderBy of classifiedProbes) {
          const liveHidden = await aliceOrgAccess.measureEgress(
            () => graph.followPage(hubRef, 'classifiedVaults', 'Hub', { limit: 5, orderBy }),
            { sensitivity: 'INTERNAL', compartments: [] },
          );
          assert.deepEqual(liveHidden.result, { items: [], truncated: false, limit: 5, totalHint: 0 });

          const btHidden = await aliceOrgAccess.measureEgress(
            () => followLinksAsOfPage(graph, btHubRef, 'classifiedVaults', 'Hub', { knowledgeAt: k1Timestamp }, { limit: 5, orderBy }),
            { sensitivity: 'INTERNAL', compartments: [] },
          );
          assert.deepEqual(btHidden.result, { items: [], truncated: false, limit: 5, totalHint: 0 });
        }
      });
    });

    await t.test('live and historical cursors reject NUL, lone surrogates and invalid UTF-8 in IDs and sort values', async () => {
      for (const [operation, baseInput] of [
        ['follow_links', { _organization: 'org-alpha', object: hubRef, link: 'items', limit: 5 }],
        ['follow_as_of', { _organization: 'org-alpha', object: btHubRef, link: 'items', asOf: { knowledgeAt: k1Timestamp }, limit: 5 }],
      ] as const) {
        for (const ordered of [false, true]) {
          const input = ordered ? { ...baseInput, orderBy: [{ property: 'title', direction: 'asc' }] } : baseInput;
          const page = await postService('tok-alice', operation, input);
          assert.equal(page.status, 200);
          const payload = JSON.parse(Buffer.from(String(page.body.cursor), 'base64url').toString('utf8'));
          for (const bad of ['\u0000', '\ud800', '\udfff', '!']) {
            const mutated = ordered ? { ...payload, vals: [bad] } : { ...payload, id: bad };
            const token = Buffer.from(JSON.stringify(mutated)).toString('base64url');
            const cursor = bad === '!' ? corruptUtf8(token) : token;
            const res = await postService('tok-alice', operation, { ...input, cursor });
            assert.equal(res.status, 400, `${operation} ordered=${ordered} invalid=${JSON.stringify(bad)}`);
            assert.equal(res.body.code, 'INVALID_INPUT');
            assert.equal(res.body.retryable, false);
          }
        }
      }
    });

    await t.test('historical HTTP and MCP enforce replay and ordering caps and preserve the per-target event allowance', async () => {
      const s = f.db.schema;
      const seed = [model.projection, model.release, orgScopeOwner('org-alpha'), alice];
      // Insert compact histories at fixed coordinates to exercise the production caps under real PostgreSQL RLS.
      await f.db.transaction(async client => {
        // Imported snapshots use fixed knowledge times and do not need per-row commit journal entries.
        await f.db.query('SET LOCAL session_replication_role = replica', [], client);
        await f.db.query("SET LOCAL statement_timeout = '90s'", [], client);
        await f.db.query(
          `INSERT INTO ${s}.edit_history (projection,release,owner,type,id,operation,actor,happened_at,after_values)
           SELECT $1,$2,$3,'Hub',id,'create',$4,'2020-01-01 00:00:00Z'::timestamptz,jsonb_build_object('id',id,'title',id)
           FROM unnest(ARRAY['cap-replay','cap-order','cap-batch']) AS hubs(id)
           UNION ALL
           SELECT $1,$2,$3,'HubItem',id,'create',$4,'2020-01-01 00:00:00Z'::timestamptz,
             jsonb_build_object('id',id,'title',id,'visibility','public','priority',priority)
           FROM (
             SELECT 'cap-item-' || lpad(i::text,5,'0') AS id, i AS priority FROM generate_series(1,10001) AS i
             UNION ALL SELECT 'cap-item-heavy', 0 FROM generate_series(1,50000)
           ) AS targets`, seed, client);
        await f.db.query(
          `INSERT INTO ${s}.link_history (projection,release,owner,type,from_type,from_id,to_type,to_id,operation,actor,happened_at)
           SELECT $1,$2,$3,'HubItems','Hub',source,'HubItem',target,'link',$4,event_at::timestamptz
           FROM (
             SELECT 'cap-replay' AS source,'cap-item-00001' AS target,'2020-01-01 00:00:00Z' AS event_at FROM generate_series(1,250000)
             UNION ALL SELECT 'cap-order','cap-item-' || lpad(i::text,5,'0'),
               CASE WHEN i=10001 THEN '2020-01-02 00:00:00Z' ELSE '2020-01-01 00:00:00Z' END FROM generate_series(1,10001) AS i
             UNION ALL SELECT 'cap-batch','cap-item-00001','2020-01-01 00:00:00Z'
             UNION ALL SELECT 'cap-batch','cap-item-heavy','2020-01-01 00:00:00Z'
           ) AS links`, seed, client);
        await f.db.query(
          `INSERT INTO ${s}.link_history (projection,release,owner,type,from_type,from_id,to_type,to_id,operation,actor,happened_at)
           VALUES ($1,$2,$3,'HubItems','Hub','cap-replay','HubItem','cap-item-00001','unlink',$4,'2020-01-02 00:00:00Z')`, seed, client);
        await f.db.query(
          `INSERT INTO ${s}.edit_history (projection,release,owner,type,id,operation,actor,happened_at,after_values)
           VALUES ($1,$2,$3,'HubItem','cap-item-heavy','edit',$4,'2020-01-02 00:00:00Z',
             '{"id":"cap-item-heavy","title":"cap-item-heavy","visibility":"public","priority":0}')`, seed, client);
      });

      const at = (id: string, day: 1 | 2) => ({
        object: { type: 'Hub', id }, link: 'items', _organization: 'org-alpha',
        asOf: { knowledgeAt: `2020-01-0${day}T12:00:00Z` },
      });
      type Snapshot = { ref: { id: string }; revision: number };
      const atReplayCap = await http('follow_as_of', { ...at('cap-replay', 1), limit: 1 });
      assert.equal(atReplayCap.status, 200);
      assert.equal((atReplayCap.body.items as Snapshot[])[0]?.ref.id, 'cap-item-00001');
      assert.equal(atReplayCap.body.truncated, false);
      const orderBy = [{ property: 'priority', direction: 'desc' }];
      const ordered = { ...at('cap-order', 1), limit: 1, orderBy };
      const first = await http('follow_as_of', ordered);
      assert.equal(first.status, 200);
      assert.equal((first.body.items as Snapshot[])[0]?.ref.id, 'cap-item-10000');
      assert.equal(first.body.totalHint, 10000);
      assert.equal(typeof first.body.cursor, 'string');
      const next = await http('follow_as_of', { ...ordered, cursor: first.body.cursor });
      assert.equal(next.status, 200);
      assert.equal((next.body.items as Snapshot[])[0]?.ref.id, 'cap-item-09999');

      const client = await connectMcp('tok-alice', '/admin');
      try {
        for (const call of [http, mcpService(client)]) {
          for (const { input, limit, status } of [
            { input: { ...at('cap-replay', 2), limit: 1 }, limit: 250000, status: 409 },
            { input: { ...at('cap-order', 2), limit: 1, orderBy }, limit: 10000, status: 409 },
            { input: at('cap-batch', 2), limit: 50000, status: 400 },
            { input: { ...at('cap-batch', 2), limit: 2 }, limit: 50000, status: 400 },
          ]) {
            const rejected = await call('follow_as_of', input);
            assert.equal(rejected.status, status, JSON.stringify(rejected.body));
            assert.equal(rejected.body.code, 'LIMIT_EXCEEDED');
            assert.equal(rejected.body.retryable, false);
            assert.equal((rejected.body.details as { limit: number }).limit, limit);
            assert.equal(rejected.body.items, undefined);
            assert.equal(rejected.body.cursor, undefined);
          }
          const legacy = await call('follow_as_of', at('cap-batch', 1));
          assert.equal(legacy.status, 200);
          assert.ok(Array.isArray(legacy.body));
          assert.deepEqual((legacy.body as Snapshot[]).map(item => [item.ref.id, item.revision]), [
            ['cap-item-00001', 1], ['cap-item-heavy', 50000],
          ]);
          const page = await call('follow_as_of', { ...at('cap-batch', 1), limit: 2 });
          assert.equal(page.status, 200);
          assert.deepEqual(page.body.items, legacy.body);
          assert.equal(page.body.truncated, false);
        }
      } finally {
        await client.close();
      }
    });
  } finally {
    if (server) await new Promise<void>(resolve => server!.close(() => resolve()));
    if (rlsDb) await rlsDb.close();
    await f.db.query(`DROP OWNED BY "${rlsRole}"`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    await f.close();
  }
});
