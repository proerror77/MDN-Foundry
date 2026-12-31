import assert from 'node:assert/strict';
import { createHmac, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { digest } from '../packages/core/identity.js';
import {
  decisionInterfaces,
  decisionOutcomeObservationInterfaceName,
  decisionRecordInterfaceName,
} from '../packages/ontology/decision-definition.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import type { GenericDecisionMemory } from '../packages/runtime/decision-loop.js';
import { InboundListeners, initializeInboundListeners } from '../packages/runtime/inbound-listeners.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { ObservationInterests } from '../packages/runtime/observation-interests.js';
import { Organizations, orgScopeOwner } from '../packages/runtime/organizations.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { principal } from './platform-fixture.js';

const text = { type: 'string' };
const timestamp = { type: 'string', format: 'date-time' };
const refJson = {
  type: 'object',
  properties: { type: text, id: text },
  required: ['type', 'id'],
  additionalProperties: false,
};

function signHmac(secret: string, ts: string, deliveryId: string, rawBody: string) {
  return 'sha256=' + createHmac('sha256', secret).update(`${ts}.${deliveryId}.${rawBody}`).digest('hex');
}

function wave2Document(): OntologyDocument {
  const base: OntologyDocument = {
    id: 'WaveTwo',
    version: '1',
    interfaceTypes: [scenarioInterface, ...decisionInterfaces],
    objectTypes: [
      scenarioObjectType,
      {
        apiName: 'SensorReading',
        displayName: 'Sensor Reading',
        description: 'Telemetry reading ingested via webhook or stream proxy.',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          status: { description: 'status', schema: text, required: true },
          value: { description: 'value', schema: { type: 'number' }, required: true },
        },
      },
      {
        apiName: 'RoutePlan',
        displayName: 'Route Plan',
        description: 'Target object edited in a Scenario review.',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          corridor: { description: 'corridor', schema: text, required: true },
          plannedMinutes: { description: 'plannedMinutes', schema: { type: 'number' }, required: true },
          date: { description: 'date', schema: { type: 'string', format: 'date' }, required: true },
        },
      },
      {
        apiName: 'RouteDecision',
        displayName: 'Route Decision',
        description: 'Declarative DecisionRecord implementation.',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {
          [decisionRecordInterfaceName]: {
            properties: {
              id: 'id',
              name: 'name',
              decisionKind: 'decisionKind',
              matchKey: 'matchKey',
              date: 'date',
              release: 'release',
              scenarioId: 'scenarioId',
              scenarioRevision: 'scenarioRevision',
              snapshot: 'snapshot',
              reviewer: 'reviewer',
              approvedAt: 'approvedAt',
              verifyBy: 'verifyBy',
              state: 'state',
              judgment: 'judgment',
              adoptedLesson: 'adoptedLesson',
              outcome: 'outcome',
            },
            links: { observation: 'observation', adoptedFrom: 'adoptedFrom' },
            actions: {},
          },
        },
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          decisionKind: { description: 'decisionKind', schema: text, required: true },
          matchKey: { description: 'matchKey', schema: text, required: true },
          date: { description: 'date', schema: { type: 'string', format: 'date' }, required: false },
          release: { description: 'release', schema: text, required: true },
          scenarioId: { description: 'scenarioId', schema: { type: 'string', format: 'uuid' }, required: true },
          scenarioRevision: { description: 'scenarioRevision', schema: { type: 'integer', minimum: 1 }, required: true },
          snapshot: { description: 'snapshot', schema: text, required: true },
          reviewer: { description: 'reviewer', schema: text, required: true },
          approvedAt: { description: 'approvedAt', schema: timestamp, required: true },
          verifyBy: { description: 'verifyBy', schema: timestamp, required: true },
          state: {
            description: 'state',
            schema: { type: 'string', enum: ['pending_observation', 'ready_for_review', 'verified', 'expired'] },
            required: true,
          },
          judgment: {
            description: 'judgment',
            schema: {
              type: 'object',
              properties: {
                reason: text,
                alternative: text,
                rejectedBecause: text,
                assumption: text,
                assumptions: { type: 'array', items: text },
                expectedMetrics: { type: 'object' },
              },
              required: ['reason', 'alternative', 'rejectedBecause'],
            },
            required: true,
          },
          adoptedLesson: {
            description: 'adoptedLesson',
            schema: {
              type: 'object',
              properties: { decision: refJson, version: { type: 'string', pattern: '^[a-f0-9]{64}$' } },
              required: ['decision', 'version'],
              additionalProperties: false,
            },
            required: false,
          },
          outcome: {
            description: 'outcome',
            schema: {
              type: 'object',
              properties: {
                assessment: { type: 'string', enum: ['supported', 'refuted', 'insufficient'] },
                lesson: text,
                appliesWhen: text,
                actualMetrics: { type: 'object' },
                observationRevision: { type: 'integer', minimum: 1 },
                observationDigest: { type: 'string', pattern: '^[a-f0-9]{64}$' },
                reviewer: text,
                reviewedAt: timestamp,
              },
              required: ['assessment', 'lesson', 'appliesWhen', 'observationRevision', 'observationDigest', 'reviewer', 'reviewedAt'],
            },
            required: false,
          },
        },
      },
      {
        apiName: 'RouteObservation',
        displayName: 'Route Observation',
        description: 'Independent telemetry observation for a RouteDecision.',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {
          [decisionOutcomeObservationInterfaceName]: {
            properties: {
              id: 'id',
              decisionId: 'decisionId',
              observedAt: 'observedAt',
              evidence: 'evidence',
              metrics: 'metrics',
            },
            links: {},
            actions: {},
          },
        },
        properties: {
          id: { description: 'id', schema: text, required: true },
          decisionId: { description: 'decisionId', schema: text, required: true },
          observedAt: { description: 'observedAt', schema: timestamp, required: true },
          evidence: {
            description: 'evidence',
            schema: { type: 'string', enum: ['live_readonly', 'provider_webhook', 'pa_reported', 'synthetic'] },
            required: true,
          },
          metrics: { description: 'metrics', schema: { type: 'object' }, required: false },
          actualMinutes: { description: 'actualMinutes', schema: { type: 'number' }, required: true },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'RouteDecisionPlan',
        description: 'Links a RouteDecision to its RoutePlan.',
        from: { type: 'RouteDecision', name: 'plan', cardinality: 'one' },
        to: { type: 'RoutePlan', name: 'decisions', cardinality: 'many' },
      },
      {
        apiName: 'RouteDecisionObservation',
        description: 'Links a RouteDecision to its independent RouteObservation.',
        from: { type: 'RouteDecision', name: 'observation', cardinality: 'one' },
        to: { type: 'RouteObservation', name: 'decision', cardinality: 'one' },
      },
      {
        apiName: 'RouteDecisionAdoptedFrom',
        description: 'Links a RouteDecision to the prior verified decision whose lesson it adopted.',
        from: { type: 'RouteDecision', name: 'adoptedFrom', cardinality: 'one' },
        to: { type: 'RouteDecision', name: 'adoptions', cardinality: 'many' },
      },
    ],
    functionTypes: [
      {
        apiName: 'readSensor',
        description: 'Read sensor row.',
        parameters: { type: 'object', properties: { id: text }, required: ['id'], additionalProperties: false },
        returns: { type: 'object' },
      },
      {
        apiName: 'normalizeSensorWebhook',
        description: 'Normalize custom vendor webhook JSON into SensorReading rows.',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
      {
        apiName: 'readRouteObservation',
        description: 'Read route observation.',
        parameters: { type: 'object', properties: { id: text }, required: ['id'], additionalProperties: false },
        returns: { type: 'object' },
      },
      {
        apiName: 'matchRouteDecision',
        description: 'Match a RoutePlan Scenario review for the declarative DecisionLoopEngine.',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
      {
        apiName: 'evaluateRouteOutcome',
        description: 'Compute delta metrics comparing planned and observed minutes.',
        parameters: { type: 'object' },
        returns: { type: 'object' },
      },
    ],
    actionTypes: [
      ...scenarioReviewDefinitions,
      {
        apiName: 'UpdateRoutePlan',
        description: 'Update planned minutes on a RoutePlan.',
        parameters: {
          type: 'object',
          properties: {
            plan: refJson,
            revision: { type: 'integer', minimum: 1 },
            plannedMinutes: { type: 'number', minimum: 1 },
          },
          required: ['plan', 'revision', 'plannedMinutes'],
          additionalProperties: false,
        },
        objectParameters: { plan: 'RoutePlan' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'plan' },
            expectedRevision: { parameter: 'revision' },
            properties: { plannedMinutes: { parameter: 'plannedMinutes' } },
          },
        ],
        result: { type: 'RoutePlan', id: { parameter: 'plan', path: ['id'] } },
      },
      {
        apiName: 'MergeRoutePlan',
        description: 'Merge reviewed RoutePlan changes.',
        parameters: {
          type: 'object',
          properties: {
            scenario: { type: 'string', format: 'uuid' },
            revision: { type: 'integer', minimum: 1 },
            plan: refJson,
          },
          required: ['scenario', 'revision', 'plan'],
          additionalProperties: false,
        },
        objectParameters: { plan: 'RoutePlan' },
        submissionCriteria: [],
        rules: [
          {
            op: 'applyScenario',
            scenario: { parameter: 'scenario' },
            expectedRevision: { parameter: 'revision' },
            objectTypes: ['RoutePlan'],
            linkTypes: [],
          },
        ],
        result: { type: 'RoutePlan', id: { parameter: 'plan', path: ['id'] } },
      },
    ],
    dataSources: [
      {
        apiName: 'SensorFeed',
        objectType: 'SensorReading',
        function: 'readSensor',
        properties: { id: 'id', name: 'name', status: 'status', value: 'value' },
      },
      {
        apiName: 'RouteObservationFeed',
        objectType: 'RouteObservation',
        function: 'readRouteObservation',
        properties: {
          id: 'id',
          decisionId: 'decisionId',
          observedAt: 'observedAt',
          evidence: 'evidence',
          metrics: 'metrics',
          actualMinutes: 'actualMinutes',
        },
      },
    ],
    decisionPolicies: [
      {
        apiName: 'RouteTimingPolicy',
        description: 'Declarative route timing decision loop.',
        decisionType: 'RouteDecision',
        observationType: 'RouteObservation',
        observationSource: 'RouteObservationFeed',
        observationLink: 'observation',
        adoptedFromLink: 'adoptedFrom',
        matchFunction: 'matchRouteDecision',
        evaluateOutcomeFunction: 'evaluateRouteOutcome',
        maxPriorLessons: 3,
        verifyWindowSeconds: 7200,
        autoObserve: {
          process: 'RouteDecisionStateLog',
          complete: ['ready_for_review', 'verified'],
          stop: ['expired'],
          maxSilenceSeconds: 3600,
        },
        sandboxOnly: false,
      },
    ],
  };
  addProcessLogs(base, [{ type: 'RouteDecision', property: 'state' }]);
  const stateLog = base.objectTypes.find(t => t.apiName === 'RouteDecisionStateLog')!;
  stateLog.machinery = {
    states: [
      { name: 'pending_observation' },
      { name: 'ready_for_review' },
      { name: 'verified', terminal: true },
      { name: 'expired', terminal: true },
    ],
    transitions: [
      { from: null, to: 'pending_observation' },
      { from: 'pending_observation', to: 'ready_for_review' },
      { from: 'pending_observation', to: 'verified' },
      { from: 'ready_for_review', to: 'verified' },
      { from: 'pending_observation', to: 'expired' },
    ],
  };
  return base;
}

async function wave2Fixture(handlers = wave2Handlers()) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  const schema = 'eigos_wave2_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); } finally { await db.close(); }
  };
  try {
    await initializeDatabase(db);
    const doc = wave2Document();
    const metadata = new Metadata(db, doc.id);
    const producerOnly = {
      async assertCurrent() { throw new Error('Producer-fed datasource'); },
      async apply() { throw new Error('Producer-fed datasource'); },
    };
    const capabilities = {
      ...assembleRuntime(
        db,
        doc.functionTypes,
        handlers,
        new Map([
          ['SensorFeed', producerOnly],
          ['RouteObservationFeed', producerOnly],
        ]),
      ),
      projectTaskResult: (x: unknown) => x,
    };
    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, capabilities, publisher);
    await setGrants(db, principal.owner, businessGrants(model));
    const access = await Access.load(db, principal);
    return { db, schema, metadata, capabilities, publisher, model, access, close };
  } catch (error) {
    await close();
    throw error;
  }
}

async function withWave2Isolation(f: Awaited<ReturnType<typeof wave2Fixture>>, run: (db: Database) => Promise<void>) {
  await installOwnerIsolation(f.db);
  const role = 'rls_wave2_' + f.schema.replace(/[^a-z0-9]/g, '').slice(-12);
  await f.db.query(`CREATE ROLE "${role}" LOGIN PASSWORD 'secret' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
    GRANT SELECT,INSERT,UPDATE,DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${role}";
    GRANT USAGE ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${role}"`);
  const url = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
  url.username = role;
  url.password = 'secret';
  const isolatedDb = new Database(url.toString(), f.schema, f.db.runtimeId, undefined, true);
  try {
    await run(isolatedDb);
  } finally {
    await isolatedDb.close();
    await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE "${role}"`);
  }
}

function wave2Handlers() {
  return new Map<string, (input: Record<string, unknown>, context: { objects: Pick<Objects, 'read'> }) => unknown>([
    ['readSensor', async input => input],
    ['readRouteObservation', async input => input],
    ['normalizeSensorWebhook', async input => {
      if (input.poison === true) throw new Error('Simulated normalizer failure on poison payload');
      const events = input.events as { id: string; label: string; reading: number }[];
      if (!Array.isArray(events)) throw new Error('Expected events array');
      return {
        observedAt: typeof input.sentAt === 'string' ? input.sentAt : new Date().toISOString(),
        rows: events.map(e => ({ id: e.id, name: e.label, status: 'live', value: e.reading })),
        deleted: Array.isArray(input.removed) ? input.removed : [],
      };
    }],
    ['matchRouteDecision', async (input, { objects }) => {
      const review = input.review as { objects: { ref: { type: string; id: string }; after: Record<string, unknown> | null }[] };
      const change = review.objects.find(item => item.ref.type === 'RoutePlan' && item.after);
      if (!change) return { matched: false };
      const plan = await objects.read(change.ref);
      const corridor = String(plan.properties.corridor);
      const date = String(plan.properties.date);
      return {
        matched: true,
        matchKey: `corridor:${corridor}`,
        name: `Route timing ${corridor} ${date}`,
        date,
        evidence: 'provider_webhook',
        extraLinks: [{ type: 'RouteDecisionPlan', to: plan.ref }],
        context: { corridor, plannedMinutes: change.after?.plannedMinutes ?? plan.properties.plannedMinutes },
      };
    }],
    ['evaluateRouteOutcome', async input => {
      const decision = input.decision as { judgment?: { expectedMetrics?: { expectedMinutes?: number } } };
      const observation = input.observation as { actualMinutes: number };
      const expected = Number(decision.judgment?.expectedMetrics?.expectedMinutes ?? 0);
      return { actualMinutes: observation.actualMinutes, deltaMinutes: observation.actualMinutes - expected };
    }],
  ]);
}

test('P1.1: HMAC-SHA256 webhook listener enforces auth, replay window, idempotency, rate limit, revocation and feeds Indexing', async () => {
  const f = await wave2Fixture();
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'wave2-test-token-'.repeat(3),
  });
  const capabilities = f.capabilities;
  const { app } = createHostApp(config, f.db, capabilities, 'WaveTwo', async token => {
    if (token === 'owner-tok') return principal;
    throw new Error('Unknown token');
  });
  const server = app.listen(0, '127.0.0.1');
  try {
    await once(server, 'listening');
    const addr = server.address();
    assert.ok(addr && typeof addr !== 'string');
    const baseUrl = `http://127.0.0.1:${addr.port}`;
    const baseGrants = businessGrants(f.model, true);
    const ingestGrant = { resource: 'WaveTwo/datasource/SensorFeed', permission: 'ingest_source' as const };
    const listenerGrant = { resource: 'WaveTwo/listener/SensorFeed', permission: 'ingest_listener' as const };

    // Creating a listener WITHOUT ingest_listener is denied even when ingest_source is granted.
    await setGrants(f.db, principal.owner, [...baseGrants, ingestGrant]);
    const services = ontologyServices(f.db, new Metadata(f.db, 'WaveTwo'), capabilities, capabilities.functions, capabilities.effects, capabilities.actions, 'WaveTwo');
    const expiresAt = new Date(Date.now() + 3600_000).toISOString();
    await assert.rejects(
      services.get('create_inbound_listener')!.invoke(principal, {
        datasource: 'SensorFeed',
        stream: 'webhook-sensors',
        authKind: 'hmac_sha256',
        rateLimit: { perMinute: 60, burst: 3 },
        expiresAt,
      }),
      /Permission required: ingest_listener/,
    );

    // Grant ingest_listener and reject expired listener registration.
    await setGrants(f.db, principal.owner, [...baseGrants, ingestGrant, listenerGrant]);
    await assert.rejects(
      services.get('create_inbound_listener')!.invoke(principal, {
        datasource: 'SensorFeed',
        stream: 'webhook-sensors',
        authKind: 'hmac_sha256',
        rateLimit: { perMinute: 60, burst: 3 },
        expiresAt: new Date(Date.now() - 10_000).toISOString(),
      }),
      /expiresAt must be in the future/,
    );

    const created = (await services.get('create_inbound_listener')!.invoke(principal, {
      datasource: 'SensorFeed',
      stream: 'webhook-sensors',
      authKind: 'hmac_sha256',
      rateLimit: { perMinute: 1, burst: 3 },
      expiresAt,
    })) as { id: string; secret: string; endpoint: string };
    assert.ok(created.secret && created.secret.length === 64);

    // List never leaks secret material.
    const listed = (await services.get('list_inbound_listeners')!.invoke(principal, {})) as { items: Record<string, unknown>[] };
    assert.equal(listed.items.length, 1);
    assert.equal(Object.hasOwn(listed.items[0]!, 'secret'), false);

    const payload = JSON.stringify({
      observedAt: new Date().toISOString(),
      rows: [{ id: 's-1', name: 'Temp 1', status: 'ok', value: 23.5 }],
    });
    const nowSec = String(Math.floor(Date.now() / 1000));

    // Invalid signature -> 401
    const badSig = await fetch(`${baseUrl}${created.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-eigos-delivery-id': 'del-bad-sig',
        'x-eigos-timestamp': nowSec,
        'x-eigos-signature': 'sha256=' + '0'.repeat(64),
      },
      body: payload,
    });
    assert.equal(badSig.status, 401);

    // Expired replay timestamp (> 5 minutes old) -> 401
    const oldTs = String(Math.floor((Date.now() - 400_000) / 1000));
    const replayed = await fetch(`${baseUrl}${created.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-eigos-delivery-id': 'del-replay',
        'x-eigos-timestamp': oldTs,
        'x-eigos-signature': signHmac(created.secret, oldTs, 'del-replay', payload),
      },
      body: payload,
    });
    assert.equal(replayed.status, 401);

    // Mismatched delivery ID vs signed delivery ID -> 401 (prevents replay-ID swap)
    const swappedIdRes = await fetch(`${baseUrl}${created.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-eigos-delivery-id': 'del-swapped',
        'x-eigos-timestamp': nowSec,
        'x-eigos-signature': signHmac(created.secret, nowSec, 'del-1', payload),
      },
      body: payload,
    });
    assert.equal(swappedIdRes.status, 401);

    // Valid signed webhook -> 202 enqueued
    const okRes = await fetch(`${baseUrl}${created.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-eigos-delivery-id': 'del-1',
        'x-eigos-timestamp': nowSec,
        'x-eigos-signature': signHmac(created.secret, nowSec, 'del-1', payload),
      },
      body: payload,
    });
    assert.equal(okRes.status, 202);
    const okBody = (await okRes.json()) as { state: string; duplicate: boolean; offset: number; indexTransactionId: string };
    assert.equal(okBody.state, 'enqueued');
    assert.equal(okBody.duplicate, false);
    assert.equal(okBody.offset, 1);

    // Duplicate delivery with identical payload -> 202 duplicate: true with same transaction
    const dupRes = await fetch(`${baseUrl}${created.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-eigos-delivery-id': 'del-1',
        'x-eigos-timestamp': nowSec,
        'x-eigos-signature': signHmac(created.secret, nowSec, 'del-1', payload),
      },
      body: payload,
    });
    assert.equal(dupRes.status, 202);
    const dupBody = (await dupRes.json()) as { duplicate: boolean; indexTransactionId: string; offset: number };
    assert.equal(dupBody.duplicate, true);
    assert.equal(dupBody.indexTransactionId, okBody.indexTransactionId);
    assert.equal(dupBody.offset, 1);

    // Same delivery ID with DIFFERENT payload -> 409 Conflict
    const conflictPayload = JSON.stringify({
      observedAt: new Date().toISOString(),
      rows: [{ id: 's-1', name: 'Tampered', status: 'bad', value: 99 }],
    });
    const conflictRes = await fetch(`${baseUrl}${created.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-eigos-delivery-id': 'del-1',
        'x-eigos-timestamp': nowSec,
        'x-eigos-signature': signHmac(created.secret, nowSec, 'del-1', conflictPayload),
      },
      body: conflictPayload,
    });
    assert.equal(conflictRes.status, 409);

    // 4th request exceeds burst=3 -> 429 with Retry-After header
    const limitedRes = await fetch(`${baseUrl}${created.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        'x-eigos-delivery-id': 'del-rate-limit',
        'x-eigos-timestamp': nowSec,
        'x-eigos-signature': signHmac(created.secret, nowSec, 'del-rate-limit', payload),
      },
      body: payload,
    });
    assert.equal(limitedRes.status, 429);
    assert.ok(limitedRes.headers.get('retry-after'));

    // Indexer applies the enqueued transaction into the single authoritative objects table + change_commits.
    assert.equal(await new Indexing(f.db, new Metadata(f.db, 'WaveTwo')).runOne(), true);
    const graph = new Objects(f.db, f.model, await Access.load(f.db, principal));
    const reading = await graph.read({ type: 'SensorReading', id: 's-1' });
    assert.equal(reading.properties.value, 23.5);

    // Revoking ingest_listener permission immediately rejects deliveries with 403.
    const listener2 = (await services.get('create_inbound_listener')!.invoke(principal, {
      datasource: 'SensorFeed',
      stream: 'webhook-sensors-2',
      authKind: 'bearer_token',
      rateLimit: { perMinute: 600, burst: 20 },
      expiresAt,
    })) as { id: string; secret: string; endpoint: string };
    await setGrants(f.db, principal.owner, [...baseGrants, ingestGrant]);
    const revokedGrantRes = await fetch(`${baseUrl}${listener2.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${listener2.secret}`,
        'x-eigos-delivery-id': 'del-after-grant-revoke',
      },
      body: payload,
    });
    assert.equal(revokedGrantRes.status, 403);

    // Restore grant, then revoke the listener itself -> immediately 401.
    await setGrants(f.db, principal.owner, [...baseGrants, ingestGrant, listenerGrant]);
    await services.get('revoke_inbound_listener')!.invoke(principal, { id: listener2.id });
    const revokedListenerRes = await fetch(`${baseUrl}${listener2.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${listener2.secret}`,
        'x-eigos-delivery-id': 'del-after-listener-revoke',
      },
      body: payload,
    });
    assert.equal(revokedListenerRes.status, 401);
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close(err => err ? reject(err) : resolve()));
    await f.close();
  }
});

test('P1.2: Normalizer dead-letters poison payloads without blocking stream, Stream Proxy assigns monotonic offsets, and RLS isolates owners', async () => {
  const f = await wave2Fixture();
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: 'wave2-test-token-'.repeat(3),
  });
  const capabilities = f.capabilities;
  const { app } = createHostApp(config, f.db, capabilities, 'WaveTwo', async token => {
    if (token === 'owner-tok') return principal;
    throw new Error('Unknown token');
  });
  const server = app.listen(0, '127.0.0.1');
  try {
    await once(server, 'listening');
    const addr = server.address();
    assert.ok(addr && typeof addr !== 'string');
    const baseUrl = `http://127.0.0.1:${addr.port}`;
    const grants = [
      ...businessGrants(f.model, true),
      { resource: 'WaveTwo/datasource/SensorFeed', permission: 'ingest_source' as const },
      { resource: 'WaveTwo/listener/SensorFeed', permission: 'ingest_listener' as const },
    ];
    await setGrants(f.db, principal.owner, grants);
    const services = ontologyServices(f.db, new Metadata(f.db, 'WaveTwo'), capabilities, capabilities.functions, capabilities.effects, capabilities.actions, 'WaveTwo');

    const listener = (await services.get('create_inbound_listener')!.invoke(principal, {
      datasource: 'SensorFeed',
      stream: 'normalized-stream',
      authKind: 'bearer_token',
      normalizerFunction: 'normalizeSensorWebhook',
      rateLimit: { perMinute: 600, burst: 20 },
      expiresAt: new Date(Date.now() + 3600_000).toISOString(),
    })) as { id: string; secret: string; endpoint: string };

    // 1. Poison payload dead-letters cleanly (422) without advancing stream offset.
    const poisonRes = await fetch(`${baseUrl}${listener.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${listener.secret}`,
        'x-eigos-delivery-id': 'norm-poison',
      },
      body: JSON.stringify({ poison: true }),
    });
    assert.equal(poisonRes.status, 422);
    const poisonBody = (await poisonRes.json()) as { state: string; error: string };
    assert.equal(poisonBody.state, 'dead_letter');
    assert.match(poisonBody.error, /poison/i);

    // 2. Subsequent valid payload normalizes and enqueues at offset 1 (unblocked!).
    const goodRes = await fetch(`${baseUrl}${listener.endpoint}`, {
      method: 'POST',
      headers: {
        'content-type': 'application/json',
        authorization: `Bearer ${listener.secret}`,
        'x-eigos-delivery-id': 'norm-good',
      },
      body: JSON.stringify({
        sentAt: new Date().toISOString(),
        events: [{ id: 's-norm-1', label: 'Normalized Sensor', reading: 42 }],
      }),
    });
    assert.equal(goodRes.status, 202);
    const goodBody = (await goodRes.json()) as { state: string; offset: number };
    assert.equal(goodBody.state, 'enqueued');
    assert.equal(goodBody.offset, 1);

    assert.equal(await new Indexing(f.db, new Metadata(f.db, 'WaveTwo')).runOne(), true);
    const graph = new Objects(f.db, f.model, await Access.load(f.db, principal));
    assert.equal((await graph.read({ type: 'SensorReading', id: 's-norm-1' })).properties.value, 42);

    // Deliveries log shows both dead_letter and enqueued entries.
    const deliveries = (await services.get('inbound_listener_deliveries')!.invoke(principal, {
      listenerId: listener.id,
    })) as { items: { deliveryId: string; state: string }[] };
    assert.equal(deliveries.items.length, 2);
    assert.ok(deliveries.items.some(d => d.deliveryId === 'norm-poison' && d.state === 'dead_letter'));
    assert.ok(deliveries.items.some(d => d.deliveryId === 'norm-good' && d.state === 'enqueued'));

    // 3. Authenticated Stream Proxy HTTP endpoint: auto-offset + batchId idempotency + conflict detection.
    const batch1Payload = {
      batchId: 'batch-1',
      observedAt: new Date().toISOString(),
      rows: [{ id: 's-stream-1', name: 'Stream 1', status: 'ok', value: 10 }],
    };
    const streamRes1 = await fetch(`${baseUrl}/ingest/streams/WaveTwo/SensorFeed/proxy-stream`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer owner-tok' },
      body: JSON.stringify(batch1Payload),
    });
    assert.equal(streamRes1.status, 202);
    const streamBody1 = (await streamRes1.json()) as { offset: number; duplicate: boolean; id: string };
    assert.equal(streamBody1.offset, 1);
    assert.equal(streamBody1.duplicate, false);

    // Retry same batchId with same payload -> duplicate: true, same offset
    const streamRetry = await fetch(`${baseUrl}/ingest/streams/WaveTwo/SensorFeed/proxy-stream`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer owner-tok' },
      body: JSON.stringify(batch1Payload),
    });
    assert.equal(streamRetry.status, 202);
    const retryBody = (await streamRetry.json()) as { offset: number; duplicate: boolean; id: string };
    assert.equal(retryBody.duplicate, true);
    assert.equal(retryBody.id, streamBody1.id);

    // Same batchId with different payload -> 409 Conflict
    const streamConflict = await fetch(`${baseUrl}/ingest/streams/WaveTwo/SensorFeed/proxy-stream`, {
      method: 'POST',
      headers: { 'content-type': 'application/json', authorization: 'Bearer owner-tok' },
      body: JSON.stringify({ ...batch1Payload, rows: [{ id: 's-stream-1', name: 'Changed', status: 'ok', value: 99 }] }),
    });
    assert.equal(streamConflict.status, 409);

    // 4. Owner RLS verification on inbound_deliveries and inbound_stream_batches.
    await withWave2Isolation(f, async isolatedDb => {
      const otherCount = await isolatedDb.withOwner('other-owner', async () => {
        const d = await isolatedDb.query(`SELECT count(*)::int AS c FROM ${isolatedDb.schema}.inbound_deliveries`);
        const b = await isolatedDb.query(`SELECT count(*)::int AS c FROM ${isolatedDb.schema}.inbound_stream_batches`);
        return Number(d.rows[0]!.c) + Number(b.rows[0]!.c);
      });
      assert.equal(otherCount, 0);
      const ownerCount = await isolatedDb.withOwner(principal.owner, async () => {
        const d = await isolatedDb.query(`SELECT count(*)::int AS c FROM ${isolatedDb.schema}.inbound_deliveries`);
        const b = await isolatedDb.query(`SELECT count(*)::int AS c FROM ${isolatedDb.schema}.inbound_stream_batches`);
        return Number(d.rows[0]!.c) + Number(b.rows[0]!.c);
      });
      assert.equal(ownerCount, 3);
    });
  } finally {
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close(err => err ? reject(err) : resolve()));
    await f.close();
  }
});

for (const identical of [true, false]) {
  test('Concurrent inbound retries recheck the winning receipt before dead-lettering: ' + (identical ? 'same payload' : 'different payload'), async t => {
    // Hold the first request after its fast-path read. The second request persists its
    // receipt before the first normalizer fails, without relying on scheduler timing.
    let enter!: () => void, resume!: () => void;
    const entered = new Promise<void>(resolve => { enter = resolve; });
    const resumed = new Promise<void>(resolve => { resume = resolve; });
    const handlers = wave2Handlers();
    const normalize = handlers.get('normalizeSensorWebhook')!;
    let first = true;
    handlers.set('normalizeSensorWebhook', async (input, context) => {
      if (first) {
        first = false;
        enter();
        await resumed;
      }
      return normalize(input, context);
    });
    const { db, metadata, capabilities, model, close } = await wave2Fixture(handlers);
    t.after(close);
    await setGrants(db, principal.owner, [
      ...businessGrants(model, true),
      { resource: 'WaveTwo/datasource/SensorFeed', permission: 'ingest_source' },
      { resource: 'WaveTwo/listener/SensorFeed', permission: 'ingest_listener' },
    ]);
    const access = await Access.load(db, principal);
    const listeners = new InboundListeners(db, metadata, capabilities.functions);
    const listener = await listeners.create(access, model, {
      datasource: 'SensorFeed', stream: 'concurrent', authKind: 'bearer_token', normalizerFunction: 'normalizeSensorWebhook',
      rateLimit: { perMinute: 600, burst: 20 }, expiresAt: new Date(Date.now() + 3600_000).toISOString(),
    });
    const deliver = (poison: boolean) => listeners.deliver(listener.id, {
      authorization: `Bearer ${listener.secret}`, 'x-foundry-delivery-id': 'same-id',
    }, Buffer.from(JSON.stringify(poison ? { poison: true } : { events: [{ id: 's', label: 'sensor', reading: 42 }] })));
    const pending = deliver(true);
    try {
      await Promise.race([entered, pending]);
      assert.equal(first, false);
      const winner = await deliver(identical);
      assert.equal(winner.status, identical ? 422 : 202);
      assert.equal(winner.body.duplicate, false);
      resume();
      if (identical) {
        assert.deepEqual(await pending, await deliver(true));
        assert.equal((await pending).body.duplicate, true);
      } else {
        await assert.rejects(pending, /Delivery ID already exists with a different payload/);
      }
      const page = await listeners.eventPage(access, model, { listenerId: listener.id, eventPage: { version: 1 } });
      assert.deepEqual(page.events.map(e => e.payload.state), [winner.body.state]);
    } finally {
      resume();
      await pending.catch(() => {});
    }
  });
}

test('Inbound event pages cover migrated receipts, concurrent writes, dead letters and exclusive replay', async t => {
  const f = await wave2Fixture();
  t.after(f.close);
  const { db, metadata, model, capabilities: runtime } = f;
  const services = ontologyServices(db, metadata, runtime, runtime.functions, runtime.effects, runtime.actions);
  const endpoint = services.get('inbound_listener_deliveries')!;
  const listeners = new InboundListeners(db, metadata, runtime.functions);
  const grants = [
    ...businessGrants(model, true),
    { resource: 'WaveTwo/datasource/SensorFeed', permission: 'ingest_source' as const },
    { resource: 'WaveTwo/listener/SensorFeed', permission: 'ingest_listener' as const },
  ];
  await setGrants(db, principal.owner, grants);
  const access = await Access.load(db, principal);
  const listener = await listeners.create(access, model, {
    datasource: 'SensorFeed', stream: 'event-page', authKind: 'bearer_token',
    rateLimit: { perMinute: 600, burst: 20 }, expiresAt: new Date(Date.now() + 3600_000).toISOString(),
  });
  const read = async (cursor?: string, limit = 1) => {
    const input = { listenerId: listener.id, limit, eventPage: { version: 1, ...(cursor !== undefined && { cursor }) } };
    endpoint.mcpInputSchema.parse({ ...input, _ontology: model.document.id });
    return await endpoint.invoke(principal, input) as Awaited<ReturnType<InboundListeners['eventPage']>>;
  };
  const deliver = (id: string, valid: boolean) => listeners.deliver(listener.id, {
    authorization: `Bearer ${listener.secret}`, 'x-foundry-delivery-id': id,
  }, Buffer.from(JSON.stringify(valid
    ? { rows: [{ id, name: 'Reading', status: 'live', value: 20 }] }
    : { invalid: true })));
  assert.deepEqual(await read(), {
    schemaVersion: 'foundry_event_page.v1', streamKind: 'inbound_listeners', streamKey: listener.id,
    events: [], nextCursor: '', hasMore: false,
  });
  await assert.rejects(endpoint.invoke(principal, { listenerId: listener.id, state: 'dead_letter', eventPage: { version: 1 } }));
  await assert.rejects(endpoint.invoke({ ...principal, owner: 'other' }, { listenerId: listener.id, eventPage: { version: 1 } }));
  await assert.rejects(read(undefined, 101));
  // A pre-migration database still supports diagnostics and both writers. Reading an
  // event cursor fails closed until maintenance assigns positions to all old records.
  await db.query(`ALTER TABLE ${db.schema}.inbound_deliveries DROP COLUMN delivery_seq`);
  assert.equal((await deliver('legacy-good', true)).status, 202);
  assert.equal((await deliver('legacy-bad', false)).status, 422);
  assert.equal((await listeners.deliveries(access, model, { listenerId: listener.id })).items.length, 2);
  await assert.rejects(read(), /maintenance/);
  await initializeInboundListeners(db);
  const first = await read();
  assert.equal(first.hasMore, true);
  assert.equal(first.events.length, 1);
  assert.equal(first.events[0]!.cursor, first.nextCursor);
  assert.equal(first.events[0]!.eventType, 'inbound_delivery');
  assert.equal(first.events[0]!.eventId, first.events[0]!.payload.deliveryId);
  await initializeInboundListeners(db);
  assert.deepEqual(await read(), first);
  const second = await read(first.nextCursor);
  assert.deepEqual(new Set([first.events[0]!.eventId, second.events[0]!.eventId]), new Set(['legacy-good', 'legacy-bad']));
  assert.equal(second.hasMore, false);
  assert.equal((await deliver('legacy-good', true)).body.duplicate, true);
  const results = await Promise.all([deliver('new-good', true), deliver('new-bad', false)]);
  assert.deepEqual(results.map(r => r.status), [202, 422]);
  await db.query(`UPDATE ${db.schema}.inbound_deliveries SET received_at='2026-01-01T00:00:00Z'`);
  const remaining = await read(second.nextCursor, 100);
  assert.equal(remaining.events.length, 2);
  assert.deepEqual(new Set(remaining.events.map(e => e.eventId)), new Set(['new-good', 'new-bad']));
  assert.equal(remaining.events.find(e => e.eventId === 'new-bad')!.payload.offset, null);
  assert.ok(remaining.events.every(e => !('error' in e.payload) && e.payload.listenerId === listener.id));
  assert.deepEqual(await read(second.nextCursor, 100), remaining);
  const drained = await read(remaining.nextCursor);
  assert.equal(drained.nextCursor, remaining.nextCursor);
  assert.equal(drained.events.length, 0);
  await assert.rejects(read(first.nextCursor.replace(listener.id, randomUUID())), /cursor/);
  await assert.rejects(read(`v1:inbound_listeners:${listener.id}:9999`), /anchor/);
  await setGrants(db, principal.owner, businessGrants(model, true));
  await assert.rejects(read());
  await setGrants(db, principal.owner, grants);
  await listeners.revoke(access, model, { id: listener.id });
  await assert.rejects(read(), /revoked/);
  assert.equal((await listeners.deliveries(access, model, { listenerId: listener.id })).items.length, 4);
});

test('P3.1: Declarative DecisionPolicy closes the 4-step feedback loop with P1 webhook, P2 ObservationInterest, live permission enforcement, and tamper rejection', async () => {
  // Model validation rejects policies whose decisionType does not implement DecisionRecord.
  const broken = structuredClone(wave2Document());
  broken.decisionPolicies![0]!.decisionType = 'SensorReading';
  assert.throws(() => new Ontology(broken), /implement DecisionRecord/);

  // Zero custom extensions.scenarioDecisions — purely declarative DecisionLoopEngine!
  const f = await wave2Fixture();
  const reviewer = { ...principal, owner: 'route-reviewer' };
  const capabilities = f.capabilities;
  const metadata = f.metadata;
  const services = ontologyServices(f.db, metadata, capabilities, capabilities.functions, capabilities.effects, capabilities.actions, 'WaveTwo');
  const scenarios = new Scenarios(f.db, capabilities.scenarioDecisions);
  const interests = new ObservationInterests(f.db, metadata);
  const listeners = new InboundListeners(f.db, metadata, capabilities.functions);

  try {
    const baseGrants = businessGrants(f.model, true);
    const ownerGrants = [
      ...baseGrants,
      { resource: 'WaveTwo/datasource/RouteObservationFeed', permission: 'ingest_source' as const },
      { resource: 'WaveTwo/listener/RouteObservationFeed', permission: 'ingest_listener' as const },
    ];
    await setGrants(f.db, principal.owner, ownerGrants);
    await setGrants(f.db, reviewer.owner, baseGrants);

    const ownerAccess = await Access.load(f.db, principal);
    const reviewerAccess = await Access.load(f.db, reviewer);
    const graph = new Objects(f.db, f.model, ownerAccess);

    // Create two dated RoutePlans for the same corridor.
    const plan1Ref = { type: 'RoutePlan', id: 'plan-day1' };
    await graph.create(plan1Ref, {
      id: 'plan-day1', name: 'Day 1 Airport Corridor', corridor: 'PVG-CBD', plannedMinutes: 30, date: '2026-12-01',
    });
    const plan1 = await graph.read(plan1Ref);
    const plan2Ref = { type: 'RoutePlan', id: 'plan-day2' };
    await graph.create(plan2Ref, {
      id: 'plan-day2', name: 'Day 2 Airport Corridor', corridor: 'PVG-CBD', plannedMinutes: 30, date: '2026-12-02',
    });
    const plan2 = await graph.read(plan2Ref);

    // Scenario 1: propose 25 minutes on Day 1.
    const sc1 = await scenarios.create(await Access.load(f.db, principal), f.model, { requestId: 'sc-day1', name: 'Day 1 proposal' });
    const view1 = await scenarios.view(await Access.load(f.db, principal), f.model, sc1.id);
    await capabilities.actions.apply(await Access.load(f.db, principal), view1, 'UpdateRoutePlan', {
      plan: plan1.ref, revision: plan1.revision, plannedMinutes: 25,
    }, 'edit-day1');
    const sc1Info = await scenarios.inspect(await Access.load(f.db, principal), f.model, sc1.id);
    await scenarios.inviteReviewers(await Access.load(f.db, principal), f.model, sc1.id, sc1Info.revision, [reviewer.owner]);

    const review1 = await scenarios.inspectReview(reviewerAccess, f.model, sc1.id) as {
      revision: number; snapshot: string; decisionMemory?: GenericDecisionMemory;
    };
    assert.ok(review1.decisionMemory);
    assert.equal(review1.decisionMemory.policy, 'RouteTimingPolicy');
    assert.equal(review1.decisionMemory.matchKey, 'corridor:PVG-CBD');
    assert.deepEqual(review1.decisionMemory.prior, []);

    const judgment1 = {
      reason: 'Expect light evening traffic on PVG-CBD.',
      alternative: 'Budget 40 minutes',
      rejectedBecause: 'Unnecessary waiting at destination',
      assumptions: ['Clear weather'],
      expectedMetrics: { expectedMinutes: 25 },
    };
    await scenarios.approveReview(reviewerAccess, f.model, sc1.id, review1.revision, review1.snapshot, judgment1);
    // Idempotent re-approval with identical decision succeeds; different reason rejects.
    await scenarios.approveReview(reviewerAccess, f.model, sc1.id, review1.revision, review1.snapshot, judgment1);
    await assert.rejects(
      scenarios.approveReview(reviewerAccess, f.model, sc1.id, review1.revision, review1.snapshot, { ...judgment1, reason: 'Changed' }),
      /original approval/,
    );

    const [decision1] = await graph.follow(plan1.ref, 'decisions');
    assert.ok(decision1);
    assert.equal(decision1.ref.type, 'RouteDecision');
    assert.equal(decision1.properties.state, 'pending_observation');
    assert.equal(decision1.properties.decisionKind, 'RouteTimingPolicy');

    // Auto-attached P2 ObservationInterest is actively waiting on the DecisionRecord!
    const activeInterests = await interests.list(ownerAccess, f.model, { object: decision1.ref });
    assert.equal(activeInterests.items.length, 1);
    assert.equal(activeInterests.items[0]!.status, 'waiting');

    // Merge Scenario 1 cleanly.
    await capabilities.actions.apply(await Access.load(f.db, principal), f.model, 'MergeRoutePlan', {
      scenario: sc1.id, revision: review1.revision, plan: plan1.ref,
    }, 'merge-day1');

    // Deliver independent RouteObservation via P1 Inbound Webhook Listener!
    const obsListener = await listeners.create(ownerAccess, f.model, {
      datasource: 'RouteObservationFeed',
      stream: 'route-telemetry',
      authKind: 'bearer_token',
      rateLimit: { perMinute: 600, burst: 20 },
      expiresAt: new Date(Date.now() + 3600_000).toISOString(),
    });
    const observedAt = new Date(Date.parse(String(decision1.properties.approvedAt)) + 30_000).toISOString();
    const obsPayload = Buffer.from(JSON.stringify({
      observedAt,
      rows: [{
        id: 'obs-day1',
        decisionId: decision1.ref.id,
        observedAt,
        evidence: 'provider_webhook',
        actualMinutes: 38,
      }],
    }));
    const webhookRes = await listeners.deliver(
      obsListener.id,
      { authorization: `Bearer ${obsListener.secret}`, 'x-eigos-delivery-id': 'obs-delivery-1' },
      obsPayload,
    );
    assert.equal(webhookRes.status, 202);
    assert.equal(await new Indexing(f.db, metadata).runOne(), true);

    // Transition DecisionRecord to ready_for_review -> wakes & completes the auto-mounted ObservationInterest!
    const readyDecision = (await services.get('mark_decision_ready')!.invoke(principal, {
      decision: decision1.ref,
      revision: decision1.revision,
      observation: { type: 'RouteObservation', id: 'obs-day1' },
    })) as { revision: number; properties: Record<string, unknown> };
    assert.equal(readyDecision.properties.state, 'ready_for_review');
    await interests.scanCommittedChanges(true);
    await interests.scanOne();
    const completedInterests = await interests.list(ownerAccess, f.model, { object: decision1.ref });
    assert.equal(completedInterests.items[0]!.status, 'completed');

    // Confirm retrospective outcome via generic confirm_decision_outcome service (invokes evaluateRouteOutcome).
    const verified = (await services.get('confirm_decision_outcome')!.invoke(principal, {
      decision: decision1.ref,
      revision: readyDecision.revision,
      observation: { type: 'RouteObservation', id: 'obs-day1' },
      assessment: 'refuted',
      lesson: 'PVG-CBD takes ~38 minutes in evening traffic; add 13 minutes buffer.',
      appliesWhen: 'Weekday evening corridor PVG-CBD',
    })) as { properties: { state: string; outcome: { actualMetrics: { deltaMinutes: number }; observationRevision: number; observationDigest: string } } };
    assert.equal(verified.properties.state, 'verified');
    assert.equal(verified.properties.outcome.actualMetrics.deltaMinutes, 13);

    // Scenario 2: Day 2 proposal automatically recalls the verified lesson!
    const sc2 = await scenarios.create(await Access.load(f.db, principal), f.model, { requestId: 'sc-day2', name: 'Day 2 proposal' });
    const view2 = await scenarios.view(await Access.load(f.db, principal), f.model, sc2.id);
    await capabilities.actions.apply(await Access.load(f.db, principal), view2, 'UpdateRoutePlan', {
      plan: plan2.ref, revision: plan2.revision, plannedMinutes: 38,
    }, 'edit-day2');
    const sc2Info = await scenarios.inspect(await Access.load(f.db, principal), f.model, sc2.id);
    await scenarios.inviteReviewers(await Access.load(f.db, principal), f.model, sc2.id, sc2Info.revision, [reviewer.owner]);

    const review2 = await scenarios.inspectReview(reviewerAccess, f.model, sc2.id) as {
      revision: number; snapshot: string; decisionMemory?: GenericDecisionMemory;
    };
    assert.equal(review2.decisionMemory?.prior.length, 1);
    const recalled = review2.decisionMemory!.prior[0]!;
    assert.deepEqual(recalled.decision, decision1.ref);
    assert.equal(recalled.assessment, 'refuted');
    assert.equal(recalled.version, digest(verified.properties.outcome));

    // Security check: revoking reviewer's RouteObservation grant hides the prior lesson immediately!
    await setGrants(f.db, reviewer.owner, baseGrants.filter(g => g.resource !== 'WaveTwo/object/RouteObservation'));
    const hiddenReview = await scenarios.inspectReview(await Access.load(f.db, reviewer), f.model, sc2.id) as {
      decisionMemory?: GenericDecisionMemory;
    };
    assert.deepEqual(hiddenReview.decisionMemory?.prior, []);

    // Restore grant, adopt the lesson, and verify adoptedFrom link!
    await setGrants(f.db, reviewer.owner, baseGrants);
    const freshReviewer = await Access.load(f.db, reviewer);
    await scenarios.approveReview(freshReviewer, f.model, sc2.id, review2.revision, review2.snapshot, {
      reason: 'Adopted prior observed evening travel time.',
      alternative: 'Keep 30 minutes',
      rejectedBecause: 'Prior verified observation showed 13 min overrun',
      expectedMetrics: { expectedMinutes: 38 },
      adoptedLesson: { decision: recalled.decision, version: recalled.version },
    });
    const [decision2] = await graph.follow(plan2.ref, 'decisions');
    assert.ok(decision2);
    const [adoptedParent] = await graph.follow(decision2.ref, 'adoptedFrom');
    assert.deepEqual(adoptedParent?.ref, decision1.ref);

    // Tamper check: revoking reviewer observation access blocks merge of Scenario 2!
    await setGrants(f.db, reviewer.owner, baseGrants.filter(g => g.resource !== 'WaveTwo/object/RouteObservation'));
    await assert.rejects(
      capabilities.actions.apply(await Access.load(f.db, principal), f.model, 'MergeRoutePlan', {
        scenario: sc2.id, revision: review2.revision, plan: plan2.ref,
      }, 'merge-day2-denied'),
      /requires approval/i,
    );

    // Restoring access allows merge; mutating the underlying observation later invalidates recall!
    await setGrants(f.db, reviewer.owner, baseGrants);
    await capabilities.actions.apply(await Access.load(f.db, principal), f.model, 'MergeRoutePlan', {
      scenario: sc2.id, revision: review2.revision, plan: plan2.ref,
    }, 'merge-day2-ok');
    assert.equal((await graph.read(plan2.ref)).properties.plannedMinutes, 38);

    // Mutate observation (revision changes) -> recall disappears automatically on a 3rd plan!
    const obsCurrent = await graph.read({ type: 'RouteObservation', id: 'obs-day1' });
    await graph.edit(obsCurrent.ref, obsCurrent.revision, { actualMinutes: 45 });
    const plan3Ref = { type: 'RoutePlan', id: 'plan-day3' };
    await graph.create(plan3Ref, {
      id: 'plan-day3', name: 'Day 3 Airport Corridor', corridor: 'PVG-CBD', plannedMinutes: 38, date: '2026-12-03',
    });
    const plan3 = await graph.read(plan3Ref);
    const sc3 = await scenarios.create(await Access.load(f.db, principal), f.model, { requestId: 'sc-day3', name: 'Day 3 proposal' });
    const view3 = await scenarios.view(await Access.load(f.db, principal), f.model, sc3.id);
    await capabilities.actions.apply(await Access.load(f.db, principal), view3, 'UpdateRoutePlan', {
      plan: plan3.ref, revision: plan3.revision, plannedMinutes: 40,
    }, 'edit-day3');
    const sc3Info = await scenarios.inspect(await Access.load(f.db, principal), f.model, sc3.id);
    await scenarios.inviteReviewers(await Access.load(f.db, principal), f.model, sc3.id, sc3Info.revision, [reviewer.owner]);
    const review3 = await scenarios.inspectReview(await Access.load(f.db, reviewer), f.model, sc3.id) as {
      decisionMemory?: GenericDecisionMemory;
    };
    assert.deepEqual(review3.decisionMemory?.prior, []);
  } finally {
    await f.close();
  }
});

test('P3.2: only the approving reviewer can confirm a source-bound decision and corrected sources invalidate reused lessons', async () => {
  const source = { type: 'SensorReading', id: 'telemetry' };
  const handlers = wave2Handlers();
  handlers.set('evaluateRouteOutcome', async (_, { objects }) => {
    const { ref, revision } = await objects.read(source);
    return { evidenceRefs: [{ ref, revision }] };
  });
  const f = await wave2Fixture(handlers);
  const reviewer = { ...principal, owner: 'route-reviewer' };
  const other = { ...principal, owner: 'other-invitee' };
  const { db, model, capabilities } = f;
  const grants = businessGrants(model, true);
  const graph = new Objects(db, model, f.access);
  const scenarios = new Scenarios(db, capabilities.scenarioDecisions);
  const judgment = { reason: 'Recent traffic', alternative: 'Long route', rejectedBecause: 'Higher cost' };
  try {
    await setGrants(db, reviewer.owner, grants);
    await setGrants(db, other.owner, grants);
    const inspect = async (id: string) => {
      const { revision, snapshot, decisionMemory } = await scenarios.inspectReview(await Access.load(db, reviewer), model, id) as {
        revision: number; snapshot: string; decisionMemory?: GenericDecisionMemory;
      };
      assert.ok(decisionMemory);
      return { revision, snapshot, prior: decisionMemory.prior };
    };
    const propose = async (day: number) => {
      const plan = { type: 'RoutePlan', id: 'plan-' + day };
      await graph.create(plan, {
        id: plan.id, name: plan.id, corridor: 'PVG-CBD', plannedMinutes: 30, date: '2026-12-0' + day,
      });
      const { id } = await scenarios.create(f.access, model, { requestId: plan.id, name: plan.id, ttlSeconds: 60 });
      const view = await scenarios.view(f.access, model, id);
      await capabilities.actions.apply(f.access, view, 'UpdateRoutePlan', {
        plan, revision: 1, plannedMinutes: 38,
      }, 'edit-' + day);
      const info = await scenarios.inspect(f.access, model, id);
      await scenarios.inviteReviewers(f.access, model, id, info.revision, [reviewer.owner, other.owner]);
      const { revision, snapshot, prior } = await inspect(id);
      return {
        id, plan, prior, inspect: () => inspect(id),
        approve: async (extra = {}) => scenarios.approveReview(
          await Access.load(db, reviewer), model, id, revision, snapshot, { ...judgment, ...extra }),
        merge: () => capabilities.actions.apply(f.access, model, 'MergeRoutePlan', {
          scenario: id, revision, plan,
        }, 'merge-' + day),
      };
    };
    const first = await propose(1);
    await first.approve();
    await first.merge();
    const [decision] = await graph.follow(first.plan, 'decisions');
    assert.ok(decision);
    // Advance beyond the proposal's one-minute TTL but remain inside its two-hour verification window.
    await db.query(`UPDATE ${db.schema}.scenarios SET expires_at=expires_at-interval '2 minutes' WHERE id=$1`, [first.id]);
    assert.equal((await scenarios.cleanup()).deleted, 0);
    const observation = { type: 'RouteObservation', id: 'summary' };
    const reading = { id: source.id, name: 'Traffic', status: 'live', value: 38 };
    await graph.create(source, reading);
    await graph.create(observation, {
      id: observation.id, decisionId: decision.ref.id, observedAt: new Date().toISOString(),
      actualMinutes: reading.value, evidence: 'synthetic',
    });
    const original = await graph.read(observation);
    const unrelated = { ...observation, id: 'wrong-summary' };
    await graph.create(unrelated, { ...original.properties, id: unrelated.id, decisionId: 'another-decision' });
    const withoutSource = grants.filter(g => g.resource !== 'WaveTwo/object/SensorReading');
    const withoutEvaluator = grants.filter(g => g.resource !== 'WaveTwo/function/evaluateRouteOutcome');
    await withWave2Isolation(f, async isolated => {
      const services = ontologyServices(isolated, new Metadata(isolated, model.document.id), capabilities,
        capabilities.functions, capabilities.effects, capabilities.actions, model.document.id);
      const ready = await services.get('mark_decision_ready')!.invoke(principal, {
        decision: decision.ref, revision: decision.revision, observation,
      }) as { revision: number };
      const confirm = (who: typeof reviewer, extra = {}) => services.get('confirm_decision_outcome')!.invoke(who, {
        decision: decision.ref, revision: ready.revision, observation, assessment: 'supported',
        lesson: 'Allow more time', appliesWhen: 'Evening traffic', ...extra,
      });
      await assert.rejects(confirm(other), { code: 'NOT_FOUND' });
      await assert.rejects(confirm(principal), { code: 'FORBIDDEN' });
      await assert.rejects(confirm(reviewer, { observation: unrelated }), { code: 'CONFLICT' });
      for (const limited of [withoutSource, withoutEvaluator]) {
        await setGrants(db, reviewer.owner, limited);
        await assert.rejects(confirm(reviewer), { code: 'FORBIDDEN' });
      }
      await setGrants(db, reviewer.owner, grants);
      assert.equal((await graph.read(decision.ref)).revision, ready.revision);
      assert.deepEqual(await graph.follow(decision.ref, 'observation'), []);
      await confirm(reviewer);

      // The approval permits this confirmation only. The reviewer never gains general reads of the author's rows.
      const reviewerGraph = new Objects(isolated, model, await Access.load(isolated, reviewer));
      await assert.rejects(isolated.withOwner(reviewer.owner, () => reviewerGraph.read(source)), { code: 'NOT_FOUND' });
    });
    const verified = await graph.read(decision.ref);
    assert.equal(verified.properties.state, 'verified');
    assert.equal((verified.properties.outcome as { reviewer: string }).reviewer, reviewer.owner);
    const audit = await db.query(
      `SELECT owner, executor_id FROM ${db.schema}.edit_history WHERE projection=$1 AND type=$2 AND id=$3 ORDER BY sequence DESC LIMIT 1`,
      [model.projection, decision.ref.type, decision.ref.id],
    );
    assert.deepEqual(audit.rows, [{ owner: principal.owner, executor_id: reviewer.owner }]);

    // The merged proposal can still be collected after the verification window.
    await db.query(`UPDATE ${db.schema}.scenarios SET expires_at=expires_at-interval '2 hours' WHERE id=$1`, [first.id]);
    assert.equal((await scenarios.cleanup()).deleted, 1);

    // Independent new activity cannot invalidate the original evidence.
    await graph.create({ ...source, id: 'unrelated' }, { ...reading, id: 'unrelated' });
    const next = await propose(2);
    const [prior] = next.prior;
    assert.ok(prior);
    assert.deepEqual(prior.outcome.actualMetrics?.evidenceRefs, [{ ref: source, revision: 1 }]);
    const adoption = { adoptedLesson: { decision: prior.decision, version: prior.version } };
    await setGrants(db, reviewer.owner, withoutSource);
    assert.deepEqual((await next.inspect()).prior, []);
    await assert.rejects(next.approve(adoption), /no longer applicable or verified/);
    await setGrants(db, reviewer.owner, grants);
    assert.deepEqual((await next.inspect()).prior, [prior]);
    await next.approve(adoption);
    const assertStale = async () => {
      assert.deepEqual(await graph.read(observation), original);
      assert.deepEqual((await next.inspect()).prior, []);
      await assert.rejects(next.approve(adoption), /no longer applicable or verified/);
      await assert.rejects(next.merge(), /requires approval/i);
      assert.equal((await graph.read(next.plan)).properties.plannedMinutes, 30);
    };
    await graph.edit(source, 1, { value: 19 });
    await assertStale();
    await graph.remove(source, 2);
    await assertStale();
    // A replacement can reuse both the source ID and its original revision.
    await graph.create(source, { ...reading, value: 20 });
    assert.equal((await graph.read(source)).revision, 1);
    await assertStale();
  } finally {
    await f.close();
  }
});

test('Org-scoped InboundListeners deliver with verified creator actorOwner and revoke immediately on membership loss', async () => {
  process.env.EIGOS_LISTENER_SECRET_KEY = 'a'.repeat(64);
  const f = await wave2Fixture();
  const orgs = new Organizations(f.db);
  const listeners = new InboundListeners(f.db, f.metadata, f.capabilities.functions);
  const creator = { owner: 'org-listener-creator', scopes: ['ontology:read', 'ontology:write'] };
  const admin = { owner: 'org-listener-admin', scopes: ['ontology:read', 'ontology:write'] };

  try {
    await orgs.create(await Access.load(f.db, admin), {
      id: 'desk-alpha',
      displayName: 'Desk Alpha',
      members: [{ memberOwner: creator.owner, role: 'editor' }],
    });
    const orgPrincipal = {
      owner: orgScopeOwner('desk-alpha'),
      actorOwner: creator.owner,
      scopes: ['ontology:read', 'ontology:write'],
    };
    await setGrants(f.db, creator.owner, [
      ...businessGrants(f.model, true),
      { resource: 'WaveTwo/datasource/RouteObservationFeed', permission: 'ingest_source' },
      { resource: 'WaveTwo/listener/RouteObservationFeed', permission: 'ingest_listener' },
    ]);

    const created = await listeners.create(await Access.load(f.db, orgPrincipal), f.model, {
      datasource: 'RouteObservationFeed',
      stream: 'org-webhook-stream',
      authKind: 'hmac_sha256',
      rateLimit: { perMinute: 60, burst: 10 },
      expiresAt: new Date(Date.now() + 3600_000).toISOString(),
    });
    assert.ok(created.secret);

    const payload = JSON.stringify({
      observedAt: '2026-12-18T00:00:00Z',
      rows: [{
        id: 'obs-org-1',
        decisionId: 'dec-org-1',
        observedAt: '2026-12-18T00:00:00Z',
        evidence: 'provider_webhook',
        actualMinutes: 29,
      }],
    });
    const ts = new Date().toISOString();
    const okDelivery = await listeners.deliver(
      created.id,
      {
        'x-foundry-delivery-id': 'org-deliv-1',
        'x-foundry-timestamp': ts,
        'x-foundry-signature': signHmac(created.secret, ts, 'org-deliv-1', payload),
      },
      Buffer.from(payload, 'utf8'),
    );
    assert.equal(okDelivery.status, 202);
    assert.equal(okDelivery.body.state, 'enqueued');
    assert.ok(okDelivery.body.indexTransactionId);

    // Revoking creator membership immediately blocks subsequent org deliveries.
    await orgs.removeMember(await Access.load(f.db, admin), {
      organizationId: 'desk-alpha',
      memberOwner: creator.owner,
    });
    await assert.rejects(
      listeners.deliver(
        created.id,
        {
          'x-foundry-delivery-id': 'org-deliv-2',
          'x-foundry-timestamp': ts,
          'x-foundry-signature': signHmac(created.secret, ts, 'org-deliv-2', payload),
        },
        Buffer.from(payload, 'utf8'),
      ),
      /Organization|denied|Permission|member/i,
    );
  } finally {
    await f.close();
  }
});

test('Scenarios.discard allows authorized writer to discard an open Scenario from a superseded release while view stays fail-closed', async () => {
  const f = await wave2Fixture();
  const scenarios = new Scenarios(f.db, f.capabilities.scenarioDecisions);
  const outsider = { owner: 'scenario-outsider', scopes: ['ontology:read', 'ontology:write'] };

  try {
    await setGrants(f.db, principal.owner, businessGrants(f.model, true));
    await setGrants(f.db, outsider.owner, businessGrants(f.model, true));

    const sc = await scenarios.create(await Access.load(f.db, principal), f.model, {
      requestId: 'stale-discard-sc-1',
      name: 'Superseded release scenario',
    });

    // Publish a successor release of the same ontology.
    const nextDoc = structuredClone(wave2Document());
    nextDoc.version = '1.0.1';
    const nextModel = await f.metadata.publish(nextDoc, f.capabilities, f.publisher);
    assert.notEqual(nextModel.release, f.model.release);

    // Reading/viewing the superseded scenario still fails closed.
    await assert.rejects(
      scenarios.view(await Access.load(f.db, principal), nextModel, sc.id),
      /another publication/i,
    );

    // Unauthorized caller still cannot discard it.
    await assert.rejects(
      scenarios.discard(await Access.load(f.db, outsider), nextModel, sc.id, sc.revision),
      /unavailable/i,
    );

    // Authorized owner cleanly discards the superseded open scenario.
    const discarded = await scenarios.discard(await Access.load(f.db, principal), nextModel, sc.id, sc.revision);
    assert.equal(discarded.state, 'discarded');
    assert.equal(discarded.revision, sc.revision + 1);

    // Discarding an already discarded scenario fails closed.
    await assert.rejects(
      scenarios.discard(await Access.load(f.db, principal), nextModel, sc.id, discarded.revision),
      /closed, expired or belongs to another publication/i,
    );
  } finally {
    await f.close();
  }
});
