import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { Worker } from '../apps/worker/worker.js';
import { Conflict, ServiceUnavailable } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { timeSeriesRefFormat } from '../packages/ontology/time-series.js';
import { geotemporalSeriesRefFormat } from '../packages/ontology/geospatial.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { OntologyAgent } from '../packages/runtime/agent.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { CityConfirmationRequired } from '../packages/runtime/clarification.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Governance } from '../packages/runtime/governance.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { SemanticIndexer } from '../packages/runtime/semantic-indexer.js';
import { semanticFingerprint } from '../packages/runtime/semantic-publication.js';
import { SemanticSearch } from '../packages/runtime/semantic.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { TimeSeriesSync } from '../packages/runtime/time-series-sync.js';
import { classifyPublicationStorageUpgrade, upgradePublicationStorage } from '../packages/runtime/upgrade.js';

let startedContainer: string | undefined;

before(async () => {
  if (process.env.EIGOS_TEST_DATABASE_URL) return;
  const name = 'eigos-test-' + randomUUID();
  execFileSync(
    'docker',
    ['run', '--detach', '--rm', '--name', name, '--publish', '127.0.0.1::5432', '--env', 'POSTGRES_PASSWORD=synthetic-only', 'postgres:17'],
    { stdio: 'ignore' },
  );
  startedContainer = name;
  const address = execFileSync('docker', ['port', name, '5432/tcp'], { encoding: 'utf8' }).trim();
  const url = `postgres://postgres:synthetic-only@${address}/postgres`;
  const deadline = Date.now() + 60_000;
  for (;;) {
    const client = new pg.Client({ connectionString: url, connectionTimeoutMillis: 1000 });
    client.on('error', () => {});
    try {
      await client.connect();
      await client.end();
      break;
    } catch (error) {
      await client.end().catch(() => {});
      if (Date.now() >= deadline) throw error;
      await delay(100);
    }
  }
  process.env.EIGOS_TEST_DATABASE_URL = url;
});

after(() => {
  if (startedContainer) {
    execFileSync('docker', ['stop', startedContainer], { stdio: 'ignore' });
    startedContainer = undefined;
  }
});

const userPrincipal = {
  owner: 'alice',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};

function embedDeterministic(text: string): number[] {
  const clean = text.toLowerCase();
  const v = [
    clean.includes('airport') ? 4 : 0.05,
    clean.includes('downtown') ? 4 : 0.05,
    clean.includes('shuttle') ? 4 : 0.05,
    0.1,
  ];
  for (let i = 0; i < clean.length; i++) {
    v[3]! += (clean.charCodeAt(i) % 17) / 1000;
  }
  const norm = Math.hypot(...v) || 1;
  return v.map(n => n / norm);
}

function buildBaseDoc(id: string): OntologyDocument {
  return {
    id,
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'RideBooking',
        displayName: 'Ride Booking',
        description: 'Bi-temporal ride booking with telemetry references',
        primaryKey: 'id',
        titleProperty: 'summary',
        bitemporal: true,
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          summary: { description: 'Summary', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string', enum: ['requested', 'dispatched', 'completed', 'cancelled'] }, required: true },
          fareText: { description: 'Fare text', schema: { type: 'string' }, required: false },
          speedSeries: {
            description: 'Speed telemetry',
            schema: {
              type: 'object',
              format: timeSeriesRefFormat,
              properties: {
                sync: { type: 'string' },
                seriesId: { type: 'string' },
                valueKind: { type: 'string', enum: ['numeric', 'string'] },
                unit: { type: 'string' },
              },
              required: ['sync', 'seriesId'],
              additionalProperties: false,
            },
            required: false,
          },
          trackSeries: {
            description: 'GPS track telemetry',
            schema: {
              type: 'object',
              format: geotemporalSeriesRefFormat,
              properties: {
                sync: { type: 'string' },
                seriesId: { type: 'string' },
                crs: { type: 'string', enum: ['WGS84', 'GCJ-02'] },
              },
              required: ['sync', 'seriesId', 'crs'],
              additionalProperties: false,
            },
            required: false,
          },
        },
        interfaces: {},
      },
      {
        apiName: 'Passenger',
        displayName: 'Passenger',
        description: 'Non-bitemporal passenger profile',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'ActionConfirmation',
        displayName: 'Action Confirmation',
        description: 'Task action confirmation record',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Action name', schema: { type: 'string' }, required: true },
          taskId: { description: 'Task ID', schema: { type: 'string' }, required: true },
          state: {
            description: 'State',
            schema: { type: 'string', enum: ['awaiting-input', 'confirmed', 'completed', 'failed', 'canceled'] },
            required: true,
          },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'BookingPassenger',
        description: 'Booking passenger relationship',
        from: { type: 'RideBooking', name: 'passenger', cardinality: 'one' },
        to: { type: 'Passenger', name: 'bookings', cardinality: 'many' },
      },
    ],
    functionTypes: [
      {
        apiName: 'embedBookingText',
        version: '1.0.0',
        description: 'Deterministic 4-dim test embedder',
        parameters: {
          type: 'object',
          properties: { text: { type: 'string' } },
          required: ['text'],
          additionalProperties: false,
        },
        returns: { type: 'array', items: { type: 'number' } },
      },
      {
        apiName: 'prepareRideBooking',
        description: 'Edit function that requests city when missing',
        edits: true,
        parameters: {
          type: 'object',
          properties: {
            bookingId: { type: 'string' },
            summary: { type: 'string' },
            city: { type: 'string' },
          },
          required: ['bookingId', 'summary'],
          additionalProperties: false,
        },
        returns: {
          type: 'object',
          properties: { type: { type: 'string' }, id: { type: 'string' } },
          required: ['type', 'id'],
          additionalProperties: false,
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'UpdateBookingSummary',
        description: 'Single-object declarative edit eligible for HotEditBuffer',
        parameters: {
          type: 'object',
          properties: {
            booking: {
              type: 'object',
              properties: { type: { const: 'RideBooking' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            expectedRevision: { type: 'integer', minimum: 1 },
            summary: { type: 'string' },
          },
          required: ['booking', 'expectedRevision', 'summary'],
          additionalProperties: false,
        },
        objectParameters: { booking: 'RideBooking' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'booking' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { summary: { parameter: 'summary' } },
          },
        ],
        result: { type: 'RideBooking', id: { parameter: 'booking', path: ['id'] } },
      },
      {
        apiName: 'BookRide',
        description: 'Function-backed ride booking that pauses for city when omitted',
        parameters: {
          type: 'object',
          properties: {
            bookingId: { type: 'string' },
            summary: { type: 'string' },
            city: { type: 'string' },
          },
          required: ['bookingId', 'summary'],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        function: 'prepareRideBooking',
      },
      {
        apiName: 'MergeBookingScenario',
        description: 'Merge a RideBooking scenario',
        parameters: {
          type: 'object',
          properties: {
            booking: {
              type: 'object',
              properties: { type: { const: 'RideBooking' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            scenarioId: { type: 'string' },
            expectedRevision: { type: 'integer', minimum: 1 },
          },
          required: ['booking', 'scenarioId', 'expectedRevision'],
          additionalProperties: false,
        },
        objectParameters: { booking: 'RideBooking' },
        submissionCriteria: [],
        rules: [
          {
            op: 'applyScenario',
            scenario: { parameter: 'scenarioId' },
            expectedRevision: { parameter: 'expectedRevision' },
            objectTypes: ['RideBooking'],
            linkTypes: [],
          },
        ],
        result: { type: 'RideBooking', id: { parameter: 'booking', path: ['id'] } },
      },
    ],
    dataSources: [],
  };
}

async function createTestEnv(ontologyId: string, embedOverride?: (text: string) => Promise<number[]>) {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  const schema = 'eigos_proj_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  await initializeDatabase(db);
  const metadata = new Metadata(db, ontologyId);
  const makeRuntime = (doc: OntologyDocument) => {
    const embedDef = doc.functionTypes.find(f => f.apiName === 'embedBookingText')! as OntologyDocument['functionTypes'][number] & {
      version: string;
    };
    return assembleRuntime(
      db,
      doc.functionTypes.filter(f => f.apiName !== 'embedBookingText'),
      new Map([
        [
          'prepareRideBooking',
          async (rawInput, ctx) => {
            const input = rawInput as { bookingId: string; summary: string; city?: string };
            const resolvedCity = input.city ?? ctx.execution?.task.input.rideCity;
            if (!resolvedCity) throw new CityConfirmationRequired();
            const ref = { type: 'RideBooking', id: input.bookingId };
            return ctx.edit!(ref, async objects => {
              await objects.create(ref, {
                id: input.bookingId,
                summary: `${input.summary} (${resolvedCity})`,
                status: 'requested',
              });
            });
          },
        ],
      ]),
      new Map(),
      {
        functions: [
          {
            definition: embedDef,
            implementationId: 'embed-booking-v1',
            handler: async (raw: Record<string, unknown>) => {
              const { text } = raw as { text: string };
              return embedOverride ? embedOverride(text) : embedDeterministic(text);
            },
          },
        ],
      },
    );
  };

  await setGrants(db, 'publisher', [
    { resource: ontologyId, permission: 'edit_definition' },
    { resource: ontologyId, permission: 'manage_definition' },
  ]);
  await setGrants(db, 'reviewer', [
    { resource: ontologyId, permission: 'view_definition' },
    { resource: ontologyId, permission: 'edit_definition' },
    { resource: ontologyId, permission: 'manage_definition' },
  ]);
  const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
  const reviewer = await Access.load(db, { owner: 'reviewer', scopes: [] });

  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
    }
  };
  return { url, schema, db, metadata, makeRuntime, publisher, reviewer, close };
}

test('1. Compatible no-transform release reuses live projection in-place with zero row cloning, tolerates concurrent writes, repoints semantic vectors, and merges Governance branches', async () => {
  const env = await createTestEnv('InPlaceProj');
  try {
    const v1Doc = buildBaseDoc('InPlaceProj');
    const runtime1 = env.makeRuntime(v1Doc);
    const v1 = await env.metadata.publish(v1Doc, runtime1, env.publisher);

    await setGrants(env.db, userPrincipal.owner, [
      ...businessGrants(v1, true),
      { resource: 'InPlaceProj', permission: 'manage_definition' },
      { resource: 'InPlaceProj/function/embedBookingText', permission: 'execute_function' },
    ]);
    const access1 = await Access.load(env.db, userPrincipal);
    const graph1 = new Objects(env.db, v1, access1);
    const semantic1 = new SemanticSearch(env.db, runtime1.functions);
    const indexer1 = new SemanticIndexer(env.db, env.metadata, runtime1.functions);

    await graph1.create({ type: 'Passenger', id: 'p-1' }, { id: 'p-1', name: 'Alice Chen' });
    await graph1.create(
      { type: 'RideBooking', id: 'rb-1' },
      { id: 'rb-1', summary: 'Airport express ride', status: 'requested', fareText: '88' },
    );
    await graph1.link({
      type: 'BookingPassenger',
      from: { type: 'RideBooking', id: 'rb-1' },
      to: { type: 'Passenger', id: 'p-1' },
    });

    await semantic1.configure(access1, v1, {
      name: 'BookingSummary',
      type: 'RideBooking',
      property: 'summary',
      embeddingFunction: 'embedBookingText',
      dimensions: 4,
    });
    await semantic1.enableAutoIndex(access1, v1, { name: 'BookingSummary', backfill: true });
    assert.equal(await indexer1.scanOne(true), true);

    // Prepare additive v2: optional property, widened enum, new ObjectType — NO transform!
    const v2Doc = structuredClone(v1Doc);
    v2Doc.version = '2.0.0';
    v2Doc.objectTypes[0]!.properties.driverNote = {
      description: 'Optional driver note',
      schema: { type: 'string' },
      required: false,
    };
    v2Doc.objectTypes[0]!.properties.status = {
      description: 'Widened status',
      schema: { type: 'string', enum: ['requested', 'dispatched', 'enroute', 'completed', 'cancelled'] },
      required: true,
    };
    v2Doc.objectTypes.push({
      apiName: 'RideReceipt',
      displayName: 'Ride Receipt',
      description: 'Additive receipt type',
      primaryKey: 'id',
      titleProperty: 'code',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        code: { description: 'Code', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    });
    const runtime2 = env.makeRuntime(v2Doc);

    const capturedPrepareSql: string[] = [];
    const origQuery = env.db.query.bind(env.db);
    env.db.query = (async (text: string, values?: unknown[], client?: any) => {
      capturedPrepareSql.push(text);
      return origQuery(text, values, client);
    }) as typeof env.db.query;
    let v2Prepared: Awaited<ReturnType<Metadata['prepare']>>;
    try {
      v2Prepared = await env.metadata.prepare(v2Doc, runtime2, env.publisher);
    } finally {
      env.db.query = origQuery;
    }

    assert.equal(v2Prepared.projection, v1.projection, 'Additive release must reuse live projection in-place');
    const clonedTables = ['objects', 'links', 'source_values', 'object_edits', 'semantic_vectors'];
    for (const tbl of clonedTables) {
      const inserts = capturedPrepareSql.filter(
        sql => /\bINSERT\s+INTO\b/i.test(sql) && sql.includes(`${env.db.schema}.${tbl}`),
      );
      assert.equal(inserts.length, 0, `Expected 0 row-cloning INSERTs into ${tbl} during in-place prepare()`);
    }

    // Mutate live data AFTER prepare() and BEFORE activate()!
    await graph1.create(
      { type: 'RideBooking', id: 'rb-concurrent' },
      { id: 'rb-concurrent', summary: 'Concurrent downtown pickup', status: 'dispatched', fareText: '45' },
    );
    await graph1.link({
      type: 'BookingPassenger',
      from: { type: 'RideBooking', id: 'rb-concurrent' },
      to: { type: 'Passenger', id: 'p-1' },
    });
    await graph1.edit({ type: 'RideBooking', id: 'rb-1' }, 1, { status: 'dispatched' });

    // Activation must NOT fail despite live mutations between prepare() and activate()!
    const v2 = await env.metadata.activate(v2Prepared.release, runtime2, env.publisher);
    assert.equal(v2.projection, v1.projection);

    await setGrants(env.db, userPrincipal.owner, [
      ...businessGrants(v2, true),
      { resource: 'InPlaceProj', permission: 'manage_definition' },
      { resource: 'InPlaceProj/function/embedBookingText', permission: 'execute_function' },
    ]);
    const access2 = await Access.load(env.db, userPrincipal);
    const graph2 = new Objects(env.db, v2, access2);
    assert.equal((await graph2.read({ type: 'RideBooking', id: 'rb-1' })).properties.status, 'dispatched');
    assert.equal((await graph2.read({ type: 'RideBooking', id: 'rb-concurrent' })).properties.summary, 'Concurrent downtown pickup');

    // Verify zero duplicate object or semantic_vector rows, and active cursor repointed to v2.release!
    const totalObjects = (await env.db.query<{ c: number }>(`SELECT count(*)::int AS c FROM ${env.db.schema}.objects`)).rows[0]!.c;
    assert.equal(totalObjects, 3, 'In-place release must not duplicate object rows');

    const cursorRow = (
      await env.db.query<{ release: string; state: string }>(
        `SELECT release, state FROM ${env.db.schema}.semantic_index_cursors WHERE ontology='InPlaceProj' AND name='BookingSummary'`,
      )
    ).rows;
    assert.equal(cursorRow.length, 1);
    assert.equal(cursorRow[0]!.release, v2.release);
    assert.equal(cursorRow[0]!.state, 'active');

    assert.equal(await indexer1.scanOne(true), true, 'Repointed cursor indexes concurrent booking on v2');
    const searchHits = await semantic1.search(access2, v2, { name: 'BookingSummary', text: 'downtown', limit: 5 });
    assert.equal(searchHits.items[0]?.object.ref.id, 'rb-concurrent');
    const totalVectors = (await env.db.query<{ c: number }>(`SELECT count(*)::int AS c FROM ${env.db.schema}.semantic_vectors`)).rows[0]!.c;
    assert.equal(totalVectors, 2, 'Semantic vectors repointed in-place without doubling');

    // Verify Governance branch prepare -> review -> concurrent write -> merge also works seamlessly in-place!
    const v3Doc = structuredClone(v2Doc);
    v3Doc.version = '2.1.0';
    v3Doc.objectTypes[0]!.properties.flightNumber = {
      description: 'Optional flight number',
      schema: { type: 'string' },
      required: false,
    };
    const gov = new Governance(env.db, env.metadata, { ...env.makeRuntime(v3Doc), independentDefinitionReview: true });
    await env.publisher.refresh();
    await env.reviewer.refresh();
    const branch = await gov.create(env.publisher, { ontology: 'InPlaceProj', name: 'add-flight-no', body: v3Doc });
    const submitted = await gov.prepare(env.publisher, { id: branch.id, revision: branch.revision });
    assert.equal(submitted.projection, v2.projection);
    const approved = await gov.review(env.reviewer, { id: branch.id, revision: submitted.revision, release: submitted.release });
    await graph2.create(
      { type: 'RideBooking', id: 'rb-during-review' },
      { id: 'rb-during-review', summary: 'Booked while branch under review', status: 'enroute' },
    );
    const merged = await gov.merge(env.reviewer, { id: branch.id, revision: approved.revision, release: submitted.release });
    assert.equal(merged.state, 'merged');
    const v3Active = await env.metadata.active('InPlaceProj');
    assert.equal(v3Active.projection, v1.projection);
  } finally {
    await env.close();
  }
});

test('2. Compatible in-place activation allows input-required tasks and waiting-approval workflows to survive and resume while rejecting incompatible Action/Workflow changes', async t => {
  const env = await createTestEnv('TaskSurvival');
  try {
    const v1Doc = buildBaseDoc('TaskSurvival');
    const runtime1 = env.makeRuntime(v1Doc);
    const v1 = await env.metadata.publish(v1Doc, runtime1, env.publisher);

    await setGrants(env.db, userPrincipal.owner, businessGrants(v1, true));
    const tasks = new Tasks(env.db, env.metadata);
    const agentDriver = { model: 'synthetic-driver', async run() {} };

    // Submit BookRide without `city` -> pauses in `input-required` with ActionConfirmation = 'awaiting-input'.
    const submittedTask = await tasks.submit(
      userPrincipal,
      { requestId: 'req-ride-1', message: 'Book airport ride' },
      {
        actionInvocation: {
          action: { action: 'BookRide', input: { bookingId: 'ride-paused-1', summary: 'Pudong Airport Transfer' } },
        },
      },
    );
    const worker1 = new Worker(
      tasks,
      new OntologyAgent(env.db, env.metadata, tasks, runtime1, agentDriver, { sandbox: true }),
    );
    assert.equal(await worker1.runOne(), true);
    const pausedTask = await tasks.get(userPrincipal, submittedTask.id);
    assert.equal(pausedTask.state, 'input-required');

    // Also stage a `waiting-approval` workflow run + Scenario on v1.
    const access1 = await Access.load(env.db, userPrincipal);
    const graph1 = new Objects(env.db, v1, access1);
    await graph1.create({ type: 'RideBooking', id: 'wf-target-1' }, { id: 'wf-target-1', summary: 'Initial', status: 'requested' });
    const wfRunId = randomUUID();
    const proposalTaskId = randomUUID();
    const scenarios = new Scenarios(env.db);
    const proposalScenario = await env.db.transaction(async client => {
      await env.db.query(
        `INSERT INTO ${env.db.schema}.tasks(id,owner,request_id,input_digest,input,release,scopes,state)
         VALUES($1,$2,'wf-prop-task','d','{"requestId":"wf-prop-task","message":"propose"}',$3,$4,'completed')`,
        [proposalTaskId, userPrincipal.owner, v1.release, JSON.stringify(userPrincipal.scopes)],
        client,
      );
      await env.db.query(
        `INSERT INTO ${env.db.schema}.workflow_runs(id,owner,ontology,release,request_id,digest,body,object_ref,scopes,state,proposal_task,proposal_deadline)
         VALUES($1,$2,'TaskSurvival',$3,'wf-run-1','d',$4,$5,$6,'waiting-approval',$7,now()+interval '1 hour')`,
        [
          wfRunId,
          userPrincipal.owner,
          v1.release,
          {
            name: 'BookingReviewFlow',
            description: '',
            steps: [],
            proposal: {
              name: 'Approve Booking Change',
              goal: 'Propose summary update',
              objectTypes: ['RideBooking'],
              linkTypes: [],
              allowedActions: ['UpdateBookingSummary'],
              allowedFunctions: [],
              mergeAction: 'MergeBookingScenario',
              mergeObjectParameter: 'booking',
              reviewers: ['reviewer'],
              timeoutSeconds: 3600,
            },
          },
          { type: 'RideBooking', id: 'wf-target-1' },
          JSON.stringify(userPrincipal.scopes),
          proposalTaskId,
        ],
        client,
      );
      const scen = await scenarios.create(
        access1,
        v1,
        { requestId: 'wf-scen-1', name: 'Proposal Scenario', ttlSeconds: 3600 },
        undefined,
        { client, runId: wfRunId, reviewers: ['reviewer'] },
      );
      await env.db.query(
        `UPDATE ${env.db.schema}.workflow_runs SET proposal_scenario=$2 WHERE id=$1`,
        [wfRunId, scen.id],
        client,
      );
      return scen;
    });
    assert.ok(proposalScenario.id);

    // 2A. Incompatible change to paused `BookRide` (making a new required parameter `vehicleClass`) MUST fail activation!
    const incompatibleTaskDoc = structuredClone(v1Doc);
    incompatibleTaskDoc.version = '1.9.0';
    const bookRideDef = incompatibleTaskDoc.actionTypes.find(a => a.apiName === 'BookRide')!;
    (bookRideDef.parameters.properties as Record<string, unknown>).vehicleClass = { type: 'string' };
    bookRideDef.parameters.required = ['bookingId', 'summary', 'vehicleClass'];
    await assert.rejects(
      env.metadata.publish(incompatibleTaskDoc, env.makeRuntime(incompatibleTaskDoc), env.publisher),
      /Complete or cancel unfinished tasks before changing their publication/,
    );

    // 2B. Incompatible change to waiting-approval workflow's `MergeBookingScenario` MUST fail activation!
    const incompatibleWfDoc = structuredClone(v1Doc);
    incompatibleWfDoc.version = '1.9.1';
    incompatibleWfDoc.actionTypes = incompatibleWfDoc.actionTypes.filter(a => a.apiName !== 'MergeBookingScenario');
    await assert.rejects(
      env.metadata.publish(incompatibleWfDoc, env.makeRuntime(incompatibleWfDoc), env.publisher),
      /Complete or cancel unfinished workflows before changing their publication/,
    );

    // 2C. Compatible additive release (optional property on RideBooking + optional parameter on BookRide) SUCCEEDS!
    const compatibleV2Doc = structuredClone(v1Doc);
    compatibleV2Doc.version = '2.0.0';
    compatibleV2Doc.objectTypes[0]!.properties.driverNote = {
      description: 'Optional note',
      schema: { type: 'string' },
      required: false,
    };
    const compatBookRide = compatibleV2Doc.actionTypes.find(a => a.apiName === 'BookRide')!;
    (compatBookRide.parameters.properties as Record<string, unknown>).promoCode = { type: 'string' };
    const runtime2 = env.makeRuntime(compatibleV2Doc);

    const v2 = await env.metadata.publish(compatibleV2Doc, runtime2, env.publisher);
    assert.equal(v2.projection, v1.projection);

    await setGrants(env.db, userPrincipal.owner, businessGrants(v2, true));

    // Confirm paused task's release pointer advanced to v2.release and resumes to completion on v2!
    const taskAfterPublish = (
      await env.db.query<{ release: string; state: string }>(
        `SELECT release, state FROM ${env.db.schema}.tasks WHERE id=$1`,
        [submittedTask.id],
      )
    ).rows[0]!;
    assert.equal(taskAfterPublish.release, v2.release);
    assert.equal(taskAfterPublish.state, 'input-required');

    // Confirm compatible waiting-approval workflow run's release pointer also advanced to v2.release on non-online activation.
    const wfAfterPublish = (
      await env.db.query<{ release: string; state: string }>(
        `SELECT release, state FROM ${env.db.schema}.workflow_runs WHERE id=$1`,
        [wfRunId],
      )
    ).rows[0]!;
    assert.equal(wfAfterPublish.release, v2.release);
    assert.equal(wfAfterPublish.state, 'waiting-approval');

    await tasks.answerInput(userPrincipal, submittedTask.id, { kind: 'city', city: 'Shanghai' });
    const worker2 = new Worker(
      tasks,
      new OntologyAgent(env.db, env.metadata, tasks, runtime2, agentDriver, { sandbox: true }),
    );
    assert.equal(await worker2.runOne(), true);

    const completedTask = await tasks.get(userPrincipal, submittedTask.id);
    assert.equal(completedTask.state, 'completed');

    const access2 = await Access.load(env.db, userPrincipal);
    const graph2 = new Objects(env.db, v2, access2);
    const createdBooking = await graph2.read({ type: 'RideBooking', id: 'ride-paused-1' });
    assert.equal(createdBooking.properties.summary, 'Pudong Airport Transfer (Shanghai)');
    const confirmation = await graph2.read({ type: 'ActionConfirmation', id: pausedTask.input.placeContinuation!.requestId });
    assert.equal(confirmation.properties.state, 'completed');

    await t.test('online runtime switches keep historical approvals pinned and roll back pending work on dependency failure', async () => {
      const { db, metadata, publisher, schema } = env;
      // Pin the waiting-approval run back onto retired v1.release to test online engine-switch historical pinning.
      await db.query(`UPDATE ${schema}.workflow_runs SET release=$2 WHERE id=$1`, [wfRunId, v1.release]);
      const snapshot = async () => (await db.query(
        `SELECT to_jsonb(r) AS run, to_jsonb(s) AS scenario, to_jsonb(t) AS task
         FROM ${schema}.workflow_runs r JOIN ${schema}.scenarios s ON s.id=r.proposal_scenario
         JOIN ${schema}.tasks t ON t.id=r.proposal_task WHERE r.id=$1`, [wfRunId],
      )).rows[0]!;
      const before = await snapshot();
      assert.equal(before.run.release, v1.release);
      const online = { online: true };
      const id = compatibleV2Doc.id;
      db.setOntologyRuntimeId(id, 'b'.repeat(64));
      await assert.rejects(metadata.publish({ ...compatibleV2Doc, version: '2.0.1' }, runtime2, publisher, undefined, online),
        /unfinished workflows/);
      const changed = { describe: () => ({
        ...v2.bindings, functions: { ...v2.bindings.functions, prepareRideBooking: 'f'.repeat(64) },
      }) };
      await assert.rejects(metadata.publish(compatibleV2Doc, changed, publisher, undefined, online), /unfinished workflows/);
      // Only an approval is present. An engine-only change leaves all three records intact.
      const next = await metadata.publish(compatibleV2Doc, runtime2, publisher, undefined, online);
      assert.notEqual(next.runtimeId, v2.runtimeId);
      assert.deepEqual(await snapshot(), before);

      const pendingId = randomUUID();
      await db.query(`INSERT INTO ${schema}.workflow_runs
        (id,owner,ontology,release,request_id,digest,body,object_ref,scopes,state,available_at)
        SELECT $1,owner,ontology,$2,'pending','d',$3,object_ref,scopes,'pending',now()+interval '1 day'
        FROM ${schema}.workflow_runs WHERE id=$4`, [pendingId, next.release, {
          name: 'UpdateBooking', steps: [{ name: 'edit', action: 'UpdateBookingSummary',
            input: { booking: { object: true }, expectedRevision: { literal: 1 }, summary: { literal: 'new' } } }],
        }, wfRunId]);
      const pending = async () => (await db.query(
        `SELECT to_jsonb(r) AS run FROM ${schema}.workflow_runs r WHERE id=$1`, [pendingId],
      )).rows[0]!.run;
      const original = await pending();
      const currentScenario = await db.transaction(client => scenarios.create(
        access2, next, { requestId: 'wf-scen-current', name: 'Current Proposal', ttlSeconds: 3600 },
        undefined, { client, runId: wfRunId, reviewers: ['reviewer'] },
      ));
      db.setOntologyRuntimeId(id, 'c'.repeat(64));
      const candidate = await metadata.prepare(compatibleV2Doc, runtime2, publisher);
      const activate = () => metadata.activate(candidate.release, runtime2, publisher, undefined, online);
      await db.transaction(async client => {
        await db.query(`SELECT id FROM ${schema}.workflow_runs WHERE id=$1 FOR UPDATE`, [wfRunId], client);
        await assert.rejects(activate(), /busy Workflow claims/);
      });
      // A current approval is still reviewable. A switch must not strand it, or
      // allow a historical run to hide a current task or scenario.
      const pinApproval = async (run: string, scenario: string, task: string) => {
        await db.query(`UPDATE ${schema}.workflow_runs SET release=$2, proposal_scenario=$3 WHERE id=$1`, [wfRunId, run, scenario]);
        await db.query(`UPDATE ${schema}.tasks SET release=$2 WHERE id=$1`, [proposalTaskId, task]);
      };
      for (const [run, scenario, task] of [
        [next.release, currentScenario.id, next.release],
        [v1.release, currentScenario.id, v1.release],
        [v1.release, proposalScenario.id, next.release],
        [v1.release, proposalScenario.id, v2.release],
      ] as const) {
        await pinApproval(run, scenario, task);
        const pinned = await snapshot();
        await assert.rejects(activate(), /unfinished workflows/);
        assert.deepEqual(await snapshot(), pinned);
        assert.deepEqual(await pending(), original);
        assert.equal((await db.query(`SELECT release FROM ${schema}.ontology WHERE id=$1`, [id])).rows[0]!.release, next.release);
      }
      await pinApproval(v1.release, proposalScenario.id, v1.release);
      // Historical dependency checks run after pending repinning, inside the same transaction.
      await db.query(`UPDATE ${schema}.workflow_runs SET body=jsonb_set(body,'{proposal,mergeAction}','"UnknownAction"')
        WHERE id=$1`, [wfRunId]);
      await assert.rejects(activate(), /unfinished workflows/);
      assert.deepEqual(await pending(), original);
      await db.query(`UPDATE ${schema}.workflow_runs SET body=$2 WHERE id=$1`, [wfRunId, before.run.body]);
      await db.query(`UPDATE ${schema}.tasks SET state='failed' WHERE id=$1`, [proposalTaskId]);
      await assert.rejects(activate(), /unfinished workflows/);
      assert.deepEqual(await pending(), original);
      await db.query(`UPDATE ${schema}.tasks SET state='completed' WHERE id=$1`, [proposalTaskId]);
      await db.query(`UPDATE ${schema}.scenarios SET review_status='approved' WHERE id=$1`, [proposalScenario.id]);
      await assert.rejects(activate(), /unfinished workflows/);
      assert.deepEqual(await pending(), original);
      await db.query(`UPDATE ${schema}.scenarios SET review_status=NULL WHERE id=$1`, [proposalScenario.id]);
      await activate();
      assert.deepEqual(await snapshot(), before);
      assert.deepEqual(await pending(), { ...original, release: candidate.release });
    });
  } finally {
    await env.close();
  }
});

test('3. Transform releases stage untouched types in SQL, apply change_commits delta catchUp, and pruneRetiredProjections respects active pins', async () => {
  const env = await createTestEnv('IncrementalTransform');
  try {
    const v1Doc = buildBaseDoc('IncrementalTransform');
    const runtime1 = env.makeRuntime(v1Doc);
    const v1 = await env.metadata.publish(v1Doc, runtime1, env.publisher);

    await setGrants(env.db, userPrincipal.owner, businessGrants(v1, true));
    const access1 = await Access.load(env.db, userPrincipal);
    const graph1 = new Objects(env.db, v1, access1);

    for (let i = 1; i <= 5; i++) {
      await graph1.create({ type: 'Passenger', id: `p-${i}` }, { id: `p-${i}`, name: `Passenger ${i}` });
    }
    await graph1.ingestBatch(
      [
        { ref: { type: 'RideBooking', id: 'rb-1' }, properties: { id: 'rb-1', summary: 'Ride 1', status: 'requested', fareText: '120' } },
        { ref: { type: 'RideBooking', id: 'rb-2' }, properties: { id: 'rb-2', summary: 'Ride 2', status: 'requested', fareText: '250' } },
        { ref: { type: 'RideBooking', id: 'rb-del' }, properties: { id: 'rb-del', summary: 'To Delete', status: 'requested', fareText: '50' } },
      ],
      'RideFeed',
      '2026-12-01T10:00:00.000Z',
    );
    await graph1.edit({ type: 'RideBooking', id: 'rb-1' }, 1, { summary: 'Ride 1 User Edited' });
    await graph1.link({
      type: 'BookingPassenger',
      from: { type: 'RideBooking', id: 'rb-del' },
      to: { type: 'Passenger', id: 'p-1' },
    });

    // Breaking v2 schema: replace `fareText: string` with `fareCents: integer` on RideBooking; Passenger untouched!
    const v2Doc = structuredClone(v1Doc);
    v2Doc.version = '2.0.0';
    delete v2Doc.objectTypes[0]!.properties.fareText;
    v2Doc.objectTypes[0]!.properties.fareCents = {
      description: 'Fare in minor units',
      schema: { type: 'integer' },
      required: false,
    };
    const runtime2 = env.makeRuntime(v2Doc);

    const transformedRefs: string[] = [];
    const migrateFare = (ref: { type: string; id: string }, props: Record<string, unknown>) => {
      transformedRefs.push(`${ref.type}:${ref.id}`);
      if (ref.type !== 'RideBooking') return props;
      const { fareText, ...rest } = props;
      return {
        ...rest,
        ...(typeof fareText === 'string' && /^\d+$/.test(fareText) ? { fareCents: Number(fareText) * 100 } : {}),
      };
    };

    const v2Prepared = await env.metadata.prepare(v2Doc, runtime2, env.publisher, migrateFare, undefined, {
      affectedTypes: ['RideBooking'],
    });
    assert.notEqual(v2Prepared.projection, v1.projection, 'Transform release stages into an isolated candidate projection');
    assert.equal(
      transformedRefs.some(r => r.startsWith('Passenger:')),
      false,
      'Untouched Passenger rows must bulk-copy in SQL without invoking JS transform()',
    );

    // Mutate live v1 data AFTER prepare(v2): edit rb-2, create rb-3 + link, delete rb-del!
    transformedRefs.length = 0;
    await graph1.edit({ type: 'RideBooking', id: 'rb-2' }, 1, { fareText: '300' });
    await graph1.create(
      { type: 'RideBooking', id: 'rb-3' },
      { id: 'rb-3', summary: 'Ride 3 Delta', status: 'dispatched', fareText: '99' },
    );
    await graph1.link({
      type: 'BookingPassenger',
      from: { type: 'RideBooking', id: 'rb-3' },
      to: { type: 'Passenger', id: 'p-2' },
    });
    await graph1.unlink({
      type: 'BookingPassenger',
      from: { type: 'RideBooking', id: 'rb-del' },
      to: { type: 'Passenger', id: 'p-1' },
    });
    await graph1.remove({ type: 'RideBooking', id: 'rb-del' }, 1);

    // Activating before catchUp must fail because live diverged from staged snapshot.
    await assert.rejects(
      env.metadata.activate(v2Prepared.release, runtime2, env.publisher),
      /Source data changed; rebuild the candidate projection/,
    );

    // Incremental delta catchUp via `change_commits` only touches rb-2, rb-3, rb-del — NOT rb-1 or Passenger!
    const caughtUp = await env.metadata.catchUp(v2Prepared.release, runtime2, env.publisher);
    assert.equal(caughtUp.objectsUpdated, 2, 'Only rb-2 and rb-3 were upserted in delta catchUp');
    assert.equal(caughtUp.linksAdded, 1, 'Only rb-3 -> p-2 link was added in delta catchUp');
    assert.equal(
      transformedRefs.some(r => r === 'RideBooking:rb-1' || r.startsWith('Passenger:')),
      false,
      'Incremental catchUp must NOT re-transform untouched rb-1 or Passenger objects',
    );

    // Pin v1 with an open Scenario to verify pruneRetiredProjections() respects active pins!
    const scenarios = new Scenarios(env.db);
    const v1PinScenario = await scenarios.create(access1, v1, { requestId: 'pin-scen-1', name: 'Pinned v1 Scenario' });

    const v2 = await env.metadata.activate(v2Prepared.release, runtime2, env.publisher);
    await setGrants(env.db, userPrincipal.owner, businessGrants(v2, true));
    const access2 = await Access.load(env.db, userPrincipal);
    const graph2 = new Objects(env.db, v2, access2);

    assert.equal((await graph2.read({ type: 'RideBooking', id: 'rb-1' })).properties.fareCents, 12000);
    assert.equal((await graph2.read({ type: 'RideBooking', id: 'rb-1' })).properties.summary, 'Ride 1 User Edited');
    assert.equal((await graph2.read({ type: 'RideBooking', id: 'rb-2' })).properties.fareCents, 30000);
    assert.equal((await graph2.read({ type: 'RideBooking', id: 'rb-3' })).properties.fareCents, 9900);
    await assert.rejects(graph2.read({ type: 'RideBooking', id: 'rb-del' }), /unavailable/i);

    // While v1PinScenario is open on v1.release, v1.projection MUST NOT be pruned!
    const pruneWhilePinned = await env.metadata.pruneRetiredProjections(env.publisher, 'IncrementalTransform');
    assert.deepEqual(pruneWhilePinned.prunedProjections, [], 'Open Scenario on retired release must pin its projection');

    // Close the old Scenario -> now v1.projection is unpinned and garbage-collected cleanly!
    await env.db.query(`UPDATE ${env.db.schema}.scenarios SET state='discarded' WHERE id=$1`, [v1PinScenario.id]);
    const pruned = await env.metadata.pruneRetiredProjections(env.publisher, 'IncrementalTransform');
    assert.deepEqual(pruned.prunedProjections, [v1.projection]);
    assert(pruned.objectsDeleted >= 7, `Expected retired objects deleted, got ${pruned.objectsDeleted}`);

    // Active v2 objects and immutable edit_history remain 100% intact!
    assert.equal((await graph2.read({ type: 'Passenger', id: 'p-5' })).properties.name, 'Passenger 5');
    const historyCount = (
      await env.db.query<{ c: number }>(`SELECT count(*)::int AS c FROM ${env.db.schema}.edit_history WHERE projection=$1`, [v1.projection])
    ).rows[0]!.c;
    assert(historyCount > 0, 'pruneRetiredProjections must preserve edit_history for bi-temporal lineage');
  } finally {
    await env.close();
  }
});

test('4. Bi-temporal asOf survives in-place, transform, and pruned releases, rejects validAt without bitemporal: true, and HotEditBuffer populates valid_from', async () => {
  const env = await createTestEnv('BitemporalLineage');
  try {
    const v1Doc = buildBaseDoc('BitemporalLineage');
    const runtime1 = env.makeRuntime(v1Doc);
    const v1 = await env.metadata.publish(v1Doc, runtime1, env.publisher);
    await setGrants(env.db, userPrincipal.owner, businessGrants(v1, true));
    const access1 = await Access.load(env.db, userPrincipal);
    const graph1 = new Objects(env.db, v1, access1);

    const t1 = '2026-12-01T08:00:00.000Z';
    const t1Late = '2026-12-01T08:05:00.000Z';
    const t2 = '2026-12-01T09:00:00.000Z';

    await graph1.create({ type: 'Passenger', id: 'p-1' }, { id: 'p-1', name: 'Bob Li' });
    // Reject asOf.validAt on ObjectType Passenger (which does NOT declare bitemporal: true)!
    await assert.rejects(
      graph1.read({ type: 'Passenger', id: 'p-1' }, { validAt: '2026-12-09T00:00:00.000Z' }),
      (err: unknown) => err instanceof Conflict && /bitemporal: true/i.test(err.message),
    );
    await assert.rejects(
      graph1.query({ type: 'Passenger', asOf: { validAt: '2026-12-09T00:00:00.000Z' } }),
      (err: unknown) => err instanceof Conflict && /bitemporal: true/i.test(err.message),
    );

    // Record initial booking + link at T1, cancel at T2, then ingest late T1+5m receipt (bitemporal_backfill).
    await graph1.ingestBatch(
      [{ ref: { type: 'RideBooking', id: 'rb-bt' }, properties: { id: 'rb-bt', summary: 'Morning Ride', status: 'requested', fareText: '60' } }],
      'RideFeed',
      t1,
    );
    await graph1.link({
      type: 'BookingPassenger',
      from: { type: 'RideBooking', id: 'rb-bt' },
      to: { type: 'Passenger', id: 'p-1' },
    });
    const kAfterLink = (await env.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!.at.toISOString();

    await graph1.ingestBatch(
      [{ ref: { type: 'RideBooking', id: 'rb-bt' }, properties: { id: 'rb-bt', summary: 'Morning Ride', status: 'cancelled', fareText: '60' } }],
      'RideFeed',
      t2,
    );
    await graph1.unlink({
      type: 'BookingPassenger',
      from: { type: 'RideBooking', id: 'rb-bt' },
      to: { type: 'Passenger', id: 'p-1' },
    });
    await graph1.ingestBatch(
      [{ ref: { type: 'RideBooking', id: 'rb-bt' }, properties: { id: 'rb-bt', summary: 'Morning Ride', status: 'dispatched', fareText: '65' } }],
      'RideFeed',
      t1Late,
    );

    // Verify HotEditBuffer sets valid_from = clock_timestamp() when batch-flushing synchronous edits on bitemporal: true!
    await graph1.create(
      { type: 'RideBooking', id: 'rb-hot' },
      { id: 'rb-hot', summary: 'Hot v0', status: 'requested', fareText: '30' },
    );
    await Promise.all([
      runtime1.actions.apply(
        access1,
        v1,
        'UpdateBookingSummary',
        { booking: { type: 'RideBooking', id: 'rb-hot' }, expectedRevision: 1, summary: 'Hot v1' },
        'hot-req-1',
      ),
      runtime1.actions.apply(
        access1,
        v1,
        'UpdateBookingSummary',
        { booking: { type: 'RideBooking', id: 'rb-hot' }, expectedRevision: 2, summary: 'Hot v2' },
        'hot-req-2',
      ),
    ]);
    const hotHistory = (
      await env.db.query<{ request_id: string; valid_from: Date | null }>(
        `SELECT request_id, valid_from FROM ${env.db.schema}.edit_history
         WHERE type='RideBooking' AND id='rb-hot' AND operation='edit' ORDER BY sequence ASC`,
      )
    ).rows;
    assert.equal(hotHistory.length, 2);
    assert.ok(hotHistory[0]!.valid_from instanceof Date, 'HotEditBuffer step 1 must populate valid_from');
    assert.ok(hotHistory[1]!.valid_from instanceof Date, 'HotEditBuffer step 2 must populate valid_from');
    const afterHotTs = (await env.db.query<{ at: Date }>('SELECT clock_timestamp() AS at')).rows[0]!.at.toISOString();
    const hotAsOf = await graph1.read({ type: 'RideBooking', id: 'rb-hot' }, { validAt: afterHotTs });
    assert.equal(hotAsOf.properties.summary, 'Hot v2');

    // Publish additive v2 (in-place), then transform v3 (fareText -> fareCents), then prune retired projections!
    const v2Doc = structuredClone(v1Doc);
    v2Doc.version = '2.0.0';
    v2Doc.objectTypes[0]!.properties.driverNote = { description: 'Note', schema: { type: 'string' }, required: false };
    const v2 = await env.metadata.publish(v2Doc, env.makeRuntime(v2Doc), env.publisher);
    assert.equal(v2.projection, v1.projection);

    const v3Doc = structuredClone(v2Doc);
    v3Doc.version = '3.0.0';
    delete v3Doc.objectTypes[0]!.properties.fareText;
    v3Doc.objectTypes[0]!.properties.fareCents = { description: 'Fare cents', schema: { type: 'integer' }, required: false };
    const v3 = await env.metadata.publish(v3Doc, env.makeRuntime(v3Doc), env.publisher, (ref, props) => {
      if (ref.type !== 'RideBooking') return props;
      const { fareText, ...rest } = props;
      return {
        ...rest,
        ...(typeof fareText === 'string' && /^\d+$/.test(fareText) ? { fareCents: Number(fareText) * 100 } : {}),
      };
    });
    assert.notEqual(v3.projection, v2.projection);
    await env.metadata.pruneRetiredProjections(env.publisher, 'BitemporalLineage');

    await setGrants(env.db, userPrincipal.owner, businessGrants(v3, true));
    const access3 = await Access.load(env.db, userPrincipal);
    const graph3 = new Objects(env.db, v3, access3);

    // Bi-temporal validAt query on v3 resolves v1's late-arriving backfill AND forward-transforms fareText -> fareCents!
    const atT1Late = await graph3.read({ type: 'RideBooking', id: 'rb-bt' }, { validAt: t1Late });
    assert.equal(atT1Late.properties.status, 'dispatched');
    assert.equal(atT1Late.properties.fareCents, 6500);

    const queriedAtT2 = await graph3.query({
      type: 'RideBooking',
      where: { status: 'cancelled' },
      asOf: { validAt: '2026-12-01T09:30:00.000Z' },
    });
    assert.equal(queriedAtT2.items.length, 1);
    assert.equal(queriedAtT2.items[0]!.ref.id, 'rb-bt');
    assert.equal(queriedAtT2.items[0]!.properties.fareCents, 6000);

    // Historical link traversal across release lineage (knowledgeAt kAfterLink, before unlink)!
    assert.equal((await graph3.follow({ type: 'RideBooking', id: 'rb-bt' }, 'passenger')).length, 0);
    const passengerAtK1 = await graph3.follow(
      { type: 'RideBooking', id: 'rb-bt' },
      'passenger',
      undefined,
      undefined,
      { knowledgeAt: kAfterLink },
    );
    assert.equal(passengerAtK1.length, 1);
    assert.equal(passengerAtK1[0]!.ref.id, 'p-1');
  } finally {
    await env.close();
  }
});

test('5. TimeSeriesSync preserves numeric and geotemporal points across in-place, transform, and pruned releases', async () => {
  const env = await createTestEnv('TimeSeriesLineage');
  try {
    const v1Doc = buildBaseDoc('TimeSeriesLineage');
    const v1 = await env.metadata.publish(v1Doc, env.makeRuntime(v1Doc), env.publisher);
    await setGrants(env.db, userPrincipal.owner, [
      ...businessGrants(v1, true),
      { resource: 'TimeSeriesLineage/timeseries/ride-speed', permission: 'ingest_source' },
      { resource: 'TimeSeriesLineage/timeseries/ride-gps', permission: 'ingest_source' },
    ]);
    const access1 = await Access.load(env.db, userPrincipal);
    const graph1 = new Objects(env.db, v1, access1);
    const ts = new TimeSeriesSync(env.db);

    const bookingRef = { type: 'RideBooking', id: 'rb-ts-1' };
    await graph1.create(bookingRef, {
      id: 'rb-ts-1',
      summary: 'Telemetry Ride',
      status: 'dispatched',
      fareText: '100',
      speedSeries: { sync: 'ride-speed', seriesId: 'trip-1', valueKind: 'numeric', unit: 'km/h' },
      trackSeries: { sync: 'ride-gps', seriesId: 'trip-1-gps', crs: 'WGS84' },
    });

    // Ingest v1 points (10:00 and 10:01).
    await ts.ingest(access1, v1, {
      sync: 'ride-speed',
      seriesId: 'trip-1',
      points: [
        { ts: '2026-12-01T10:00:00.000Z', value: 40 },
        { ts: '2026-12-01T10:01:00.000Z', value: 50 },
      ],
    });
    await ts.ingest(access1, v1, {
      sync: 'ride-gps',
      seriesId: 'trip-1-gps',
      points: [{ ts: '2026-12-01T10:00:00.000Z', lat: 31.2304, lng: 121.4737, crs: 'WGS84', value: 40 }],
    });

    // In-place v2 release.
    const v2Doc = structuredClone(v1Doc);
    v2Doc.version = '2.0.0';
    v2Doc.objectTypes[0]!.properties.driverNote = { description: 'Note', schema: { type: 'string' }, required: false };
    const v2 = await env.metadata.publish(v2Doc, env.makeRuntime(v2Doc), env.publisher);
    assert.equal(v2.projection, v1.projection);

    // Ingesting against retired v1 release must be rejected under publication lock!
    await assert.rejects(
      ts.ingest(access1, v1, {
        sync: 'ride-speed',
        seriesId: 'trip-1',
        points: [{ ts: '2026-12-01T10:02:00.000Z', value: 999 }],
      }),
      /current active publication/i,
    );

    // Transform v3 release (new projection!) + prune retired v1/v2 projection.
    const v3Doc = structuredClone(v2Doc);
    v3Doc.version = '3.0.0';
    delete v3Doc.objectTypes[0]!.properties.fareText;
    v3Doc.objectTypes[0]!.properties.fareCents = { description: 'Fare cents', schema: { type: 'integer' }, required: false };
    const v3 = await env.metadata.publish(v3Doc, env.makeRuntime(v3Doc), env.publisher, (ref, props) => {
      if (ref.type !== 'RideBooking') return props;
      const { fareText, ...rest } = props;
      return { ...rest, ...(typeof fareText === 'string' ? { fareCents: Number(fareText) * 100 } : {}) };
    });
    assert.notEqual(v3.projection, v2.projection);
    await env.metadata.pruneRetiredProjections(env.publisher, 'TimeSeriesLineage');

    await setGrants(env.db, userPrincipal.owner, [
      ...businessGrants(v3, true),
      { resource: 'TimeSeriesLineage/timeseries/ride-speed', permission: 'ingest_source' },
      { resource: 'TimeSeriesLineage/timeseries/ride-gps', permission: 'ingest_source' },
    ]);
    const access3 = await Access.load(env.db, userPrincipal);

    // Cross-CRS check across projection lineage MUST reject GCJ-02 against v1's WGS84!
    await assert.rejects(
      ts.ingest(access3, v3, {
        sync: 'ride-gps',
        seriesId: 'trip-1-gps',
        points: [{ ts: '2026-12-01T10:03:00.000Z', lat: 31.23, lng: 121.47, crs: 'GCJ-02' }],
      }),
      /Cross-CRS/i,
    );

    // Overwrite 10:01:00 on v3 (60 overrides 50!) and append 10:03:00 (80, leaving 10:02 empty for linear interpolation).
    await ts.ingest(access3, v3, {
      sync: 'ride-speed',
      seriesId: 'trip-1',
      points: [
        { ts: '2026-12-01T10:01:00.000Z', value: 60 },
        { ts: '2026-12-01T10:03:00.000Z', value: 80 },
      ],
    });
    await ts.ingest(access3, v3, {
      sync: 'ride-gps',
      seriesId: 'trip-1-gps',
      points: [{ ts: '2026-12-01T10:03:00.000Z', lat: 31.2400, lng: 121.4800, crs: 'WGS84', value: 80 }],
    });

    const rawSpeed = await ts.read(access3, v3, { object: bookingRef, property: 'speedSeries' });
    assert.deepEqual(
      rawSpeed.points?.map(p => [p.ts, p.value]),
      [
        ['2026-12-01T10:00:00.000Z', 40],
        ['2026-12-01T10:01:00.000Z', 60],
        ['2026-12-01T10:03:00.000Z', 80],
      ],
    );

    const windowed = await ts.read(access3, v3, {
      object: bookingRef,
      property: 'speedSeries',
      from: '2026-12-01T10:00:00.000Z',
      to: '2026-12-01T10:04:00.000Z',
      window: { kind: 'tumbling', sizeMs: 60_000, aggregate: 'avg' },
      interpolation: 'linear',
    });
    assert.deepEqual(windowed.buckets?.map(b => b.value), [40, 60, 70, 80]);
    assert.equal(windowed.buckets?.[2]?.interpolated, true);

    const track = await ts.read(access3, v3, {
      object: bookingRef,
      property: 'trackSeries',
      spatialFilter: { op: 'withinDistanceMeters', crs: 'WGS84', lat: 31.2304, lng: 121.4737, meters: 5000 },
    });
    assert.equal(track.points?.length, 2, 'Both v1 and v3 geotemporal points survive release lineage');
  } finally {
    await env.close();
  }
});

test('6. RLS-safe catalog guard blocks 0-row / single-owner projection wipes while supporting in-place Owner RLS publish and catalogDb bypass', async () => {
  const env = await createTestEnv('RlsCatalogSafety');
  const roleName = 'eigos_rls_role_' + randomUUID().replaceAll('-', '').slice(0, 12);
  let restrictedDb: Database | undefined;
  try {
    const v1Doc = buildBaseDoc('RlsCatalogSafety');
    const runtime1 = env.makeRuntime(v1Doc);
    const v1 = await env.metadata.publish(v1Doc, runtime1, env.publisher);

    for (const owner of ['owner-alpha', 'owner-beta']) {
      await setGrants(env.db, owner, businessGrants(v1, true));
    }

    await installOwnerIsolation(env.db);
    await env.db.query(`CREATE ROLE "${roleName}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS NOCREATEDB NOCREATEROLE`);
    await env.db.query(`GRANT USAGE ON SCHEMA ${env.db.schema} TO "${roleName}"`);
    await env.db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${env.db.schema} TO "${roleName}"`);
    await env.db.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${env.db.schema} TO "${roleName}"`);

    const restrictedUrl = new URL(env.url);
    restrictedUrl.username = roleName;
    restrictedUrl.password = 'synthetic-only';
    restrictedDb = new Database(restrictedUrl.toString(), env.schema, env.db.runtimeId, undefined, true);

    // Seed private objects for both tenants under enforced PostgreSQL RLS!
    await restrictedDb.withOwner('owner-alpha', async () => {
      const accessA = await Access.load(restrictedDb!, { owner: 'owner-alpha', scopes: userPrincipal.scopes });
      await new Objects(restrictedDb!, v1, accessA).create({ type: 'Passenger', id: 'pa-alpha' }, { id: 'pa-alpha', name: 'Alpha Private' });
    });
    await restrictedDb.withOwner('owner-beta', async () => {
      const accessB = await Access.load(restrictedDb!, { owner: 'owner-beta', scopes: userPrincipal.scopes });
      await new Objects(restrictedDb!, v1, accessB).create({ type: 'Passenger', id: 'pa-beta' }, { id: 'pa-beta', name: 'Beta Private' });
    });

    const restrictedMeta = new Metadata(restrictedDb, 'RlsCatalogSafety');
    const restrictedPublisher = await restrictedDb.withOwner('publisher', () =>
      Access.load(restrictedDb!, { owner: 'publisher', scopes: [] }),
    );

    // 6A. Global fingerprint(), candidate transform prepare(), pruneRetiredProjections(), and upgradePublicationStorage()
    // MUST fail closed under restrictive RLS (both NULL owner and single-tenant owner)!
    await assert.rejects(
      restrictedMeta.fingerprint(v1.projection),
      (err: unknown) => err instanceof Conflict && /restrictive owner RLS/i.test(err.message),
    );
    await assert.rejects(
      restrictedDb.withOwner('owner-alpha', () => restrictedMeta.fingerprint(v1.projection)),
      (err: unknown) => err instanceof Conflict && /restrictive owner RLS/i.test(err.message),
    );

    const breakingDoc = structuredClone(v1Doc);
    breakingDoc.version = '2.0.0-breaking';
    await assert.rejects(
      restrictedDb.withOwner('publisher', () =>
        restrictedMeta.prepare(breakingDoc, env.makeRuntime(breakingDoc), restrictedPublisher, (_ref, props) => props),
      ),
      (err: unknown) => err instanceof Conflict && /restrictive owner RLS/i.test(err.message),
    );
    await assert.rejects(
      restrictedMeta.pruneRetiredProjections(restrictedPublisher, 'RlsCatalogSafety'),
      (err: unknown) => err instanceof Conflict && /restrictive owner RLS/i.test(err.message),
    );
    await assert.rejects(
      upgradePublicationStorage(restrictedDb),
      (err: unknown) => err instanceof Conflict && /restrictive owner RLS/i.test(err.message),
    );

    // 6B. Compatible in-place `publish()` under Owner RLS SUCCEEDS safely without touching or wiping either tenant's rows!
    const additiveV2Doc = structuredClone(v1Doc);
    additiveV2Doc.version = '2.0.0';
    additiveV2Doc.objectTypes[1]!.properties.vipTier = {
      description: 'Optional VIP tier',
      schema: { type: 'string' },
      required: false,
    };
    const v2 = await restrictedDb.withOwner('publisher', () =>
      restrictedMeta.publish(additiveV2Doc, env.makeRuntime(additiveV2Doc), restrictedPublisher),
    );
    assert.equal(v2.projection, v1.projection);

    // Both owner-alpha and owner-beta still see 100% of their isolated data!
    for (const owner of ['owner-alpha', 'owner-beta']) {
      await setGrants(env.db, owner, businessGrants(v2, true));
    }
    await restrictedDb.withOwner('owner-alpha', async () => {
      const accessA = await Access.load(restrictedDb!, { owner: 'owner-alpha', scopes: userPrincipal.scopes });
      const items = await new Objects(restrictedDb!, v2, accessA).query({ type: 'Passenger' });
      assert.deepEqual(items.items.map(i => i.ref.id), ['pa-alpha']);
    });
    await restrictedDb.withOwner('owner-beta', async () => {
      const accessB = await Access.load(restrictedDb!, { owner: 'owner-beta', scopes: userPrincipal.scopes });
      const items = await new Objects(restrictedDb!, v2, accessB).query({ type: 'Passenger' });
      assert.deepEqual(items.items.map(i => i.ref.id), ['pa-beta']);
    });

    // 6C. Catalog/Admin `catalogDb` bypass allows cross-tenant transform release while preserving both tenants' rows!
    const catalogBypassMeta = new Metadata(restrictedDb, 'RlsCatalogSafety', env.db);
    const transformV3Doc = structuredClone(additiveV2Doc);
    transformV3Doc.version = '3.0.0';
    const v3 = await restrictedDb.withOwner('publisher', () =>
      catalogBypassMeta.publish(transformV3Doc, env.makeRuntime(transformV3Doc), restrictedPublisher, (ref, props) =>
        ref.type === 'Passenger' ? { ...props, vipTier: 'gold' } : props,
      ),
    );
    assert.notEqual(v3.projection, v2.projection);
    for (const owner of ['owner-alpha', 'owner-beta']) {
      await setGrants(env.db, owner, businessGrants(v3, true));
    }
    await restrictedDb.withOwner('owner-alpha', async () => {
      const accessA = await Access.load(restrictedDb!, { owner: 'owner-alpha', scopes: userPrincipal.scopes });
      const p = await new Objects(restrictedDb!, v3, accessA).read({ type: 'Passenger', id: 'pa-alpha' });
      assert.equal(p.properties.vipTier, 'gold');
    });
    await restrictedDb.withOwner('owner-beta', async () => {
      const accessB = await Access.load(restrictedDb!, { owner: 'owner-beta', scopes: userPrincipal.scopes });
      const p = await new Objects(restrictedDb!, v3, accessB).read({ type: 'Passenger', id: 'pa-beta' });
      assert.equal(p.properties.vipTier, 'gold');
    });
  } finally {
    await restrictedDb?.close();
    await env.db.query(`DROP SCHEMA IF EXISTS ${env.db.schema} CASCADE`).catch(() => {});
    await env.db.query(`DROP ROLE IF EXISTS "${roleName}"`).catch(() => {});
    await env.close();
  }
});

test('7. semanticFingerprint streams keyset pages without string_agg and SemanticIndexer.scanOne backs off cleanly on ServiceUnavailable and TimeoutError', async () => {
  let attempt = 0;
  const env = await createTestEnv('SemanticResilience', async text => {
    attempt++;
    if (attempt === 1) {
      throw new ServiceUnavailable('Embedding worker queue saturated');
    }
    if (attempt === 2) {
      throw new DOMException('The operation was aborted due to timeout', 'TimeoutError');
    }
    return embedDeterministic(text);
  });
  try {
    const v1Doc = buildBaseDoc('SemanticResilience');
    const runtime = env.makeRuntime(v1Doc);
    const v1 = await env.metadata.publish(v1Doc, runtime, env.publisher);

    await setGrants(env.db, userPrincipal.owner, [
      ...businessGrants(v1, true),
      { resource: 'SemanticResilience', permission: 'manage_definition' },
      { resource: 'SemanticResilience/function/embedBookingText', permission: 'execute_function' },
    ]);
    const access = await Access.load(env.db, userPrincipal);
    const graph = new Objects(env.db, v1, access);
    const semantic = new SemanticSearch(env.db, runtime.functions);
    const indexer = new SemanticIndexer(env.db, env.metadata, runtime.functions);

    await semantic.configure(access, v1, {
      name: 'BookingSummary',
      type: 'RideBooking',
      property: 'summary',
      embeddingFunction: 'embedBookingText',
      dimensions: 4,
    });
    await semantic.enableAutoIndex(access, v1, { name: 'BookingSummary', backfill: false });

    await graph.create(
      { type: 'RideBooking', id: 'rb-sat-1' },
      { id: 'rb-sat-1', summary: 'Westbound shuttle under heavy load', status: 'requested' },
    );

    // Attempt 1: ServiceUnavailable -> must NOT throw, keeps state='active', records error, and backs off!
    assert.equal(await indexer.scanOne(true), false, 'Saturated scanOne must return false without throwing');
    let cursor = (
      await env.db.query<{ state: string; error: string | null; backed_off: boolean; position: string }>(
        `SELECT state, error, last_scan > now() AS backed_off, position::text
         FROM ${env.db.schema}.semantic_index_cursors WHERE ontology='SemanticResilience' AND name='BookingSummary'`,
      )
    ).rows[0]!;
    assert.equal(cursor.state, 'active', 'Transient ServiceUnavailable must keep cursor active');
    assert.match(cursor.error ?? '', /ServiceUnavailable.*saturated/i);
    assert.equal(cursor.backed_off, true, 'Cursor must set future backoff timestamp on last_scan');
    assert.equal(cursor.position, '0', 'Commit position must not advance past un-embedded commit');

    // Immediate non-forced scanOne() during backoff window must skip cursor without calling embedder!
    assert.equal(await indexer.scanOne(), false);
    assert.equal(attempt, 1, 'Backed-off cursor must not invoke embedder before backoff expires');

    // Attempt 2 (forced): TimeoutError -> also caught cleanly with active state + backoff!
    assert.equal(await indexer.scanOne(true), false);
    cursor = (
      await env.db.query<{ state: string; error: string | null; backed_off: boolean; position: string }>(
        `SELECT state, error, last_scan > now() AS backed_off, position::text
         FROM ${env.db.schema}.semantic_index_cursors WHERE ontology='SemanticResilience' AND name='BookingSummary'`,
      )
    ).rows[0]!;
    assert.equal(cursor.state, 'active', 'Transient TimeoutError must keep cursor active');
    assert.match(cursor.error ?? '', /TimeoutError/i);
    assert.equal(cursor.backed_off, true);
    assert.equal(cursor.position, '0');

    // Attempt 3 (forced): Embedder recovers -> advances position, clears error, indexes vector!
    assert.equal(await indexer.scanOne(true), true);
    cursor = (
      await env.db.query<{ state: string; error: string | null; backed_off: boolean; position: string }>(
        `SELECT state, error, last_scan > now() AS backed_off, position::text
         FROM ${env.db.schema}.semantic_index_cursors WHERE ontology='SemanticResilience' AND name='BookingSummary'`,
      )
    ).rows[0]!;
    assert.equal(cursor.state, 'active');
    assert.equal(cursor.error, null);
    assert(Number(cursor.position) >= 1);

    const hits = await semantic.search(access, v1, { name: 'BookingSummary', text: 'shuttle', limit: 5 });
    assert.equal(hits.items[0]?.object.ref.id, 'rb-sat-1');

    // Seed 10 more bookings & index them, then verify keyset-paged semanticFingerprint uses ZERO string_agg!
    const moreRefs = [];
    for (let i = 2; i <= 11; i++) {
      const ref = { type: 'RideBooking', id: `rb-sat-${i}` };
      await graph.create(ref, { id: ref.id, summary: `Booking item ${i}`, status: 'requested' });
      moreRefs.push(ref);
    }
    await semantic.index(access, v1, { name: 'BookingSummary', objects: moreRefs });

    const fpQueries: string[] = [];
    const origQuery = env.db.query.bind(env.db);
    env.db.query = (async (text: string, values?: unknown[], client?: any) => {
      fpQueries.push(text);
      return origQuery(text, values, client);
    }) as typeof env.db.query;
    let sfp1: Awaited<ReturnType<typeof semanticFingerprint>>;
    let sfp4: Awaited<ReturnType<typeof semanticFingerprint>>;
    let sfp500: Awaited<ReturnType<typeof semanticFingerprint>>;
    try {
      sfp1 = await semanticFingerprint(env.db, v1.projection, env.db.pool, 1);
      sfp4 = await semanticFingerprint(env.db, v1.projection, env.db.pool, 4);
      sfp500 = await semanticFingerprint(env.db, v1.projection, env.db.pool, 500);
    } finally {
      env.db.query = origQuery;
    }
    assert.equal(
      fpQueries.some(q => /string_agg/i.test(q)),
      false,
      'semanticFingerprint must never use PostgreSQL string_agg',
    );
    assert.deepEqual(sfp1, sfp4);
    assert.deepEqual(sfp4, sfp500);
  } finally {
    await env.close();
  }
});

test('Regression (PR #17 Finding 3): fallback catchUp() preserves affectedTypes when >=500 rows differ and across process restarts', async () => {
  const env = await createTestEnv('FallbackAffectedTypes');
  try {
    const v1Doc = buildBaseDoc('FallbackAffectedTypes');
    const runtime1 = env.makeRuntime(v1Doc);
    const v1 = await env.metadata.publish(v1Doc, runtime1, env.publisher);
    await setGrants(env.db, userPrincipal.owner, businessGrants(v1, true));
    const access1 = await Access.load(env.db, userPrincipal);
    const graph1 = new Objects(env.db, v1, access1);

    // Seed 505 RideBooking objects (triggering >= 500 differing transformed rows in fallback catchUp)
    // plus 5 Passenger objects with explicit source_values baselines that MUST NOT be passed to transform!
    const bookings = Array.from({ length: 505 }, (_, i) => ({
      ref: { type: 'RideBooking', id: `rb-bulk-${String(i).padStart(4, '0')}` },
      properties: { id: `rb-bulk-${String(i).padStart(4, '0')}`, summary: `Ride ${i}`, status: 'requested', fareText: String(10 + (i % 50)) },
    }));
    await graph1.createBatch(bookings);
    for (let i = 1; i <= 5; i++) {
      await graph1.create({ type: 'Passenger', id: `p-untouched-${i}` }, { id: `p-untouched-${i}`, name: `Passenger ${i}` });
      await env.db.query(
        `INSERT INTO ${env.db.schema}.source_values(projection,owner,type,id,source,properties,observed_at)
         VALUES($1,$2,'Passenger',$3,'PassengerFeed',$4::jsonb,now())
         ON CONFLICT(projection,owner,type,id,source) DO UPDATE SET properties=excluded.properties`,
        [v1.projection, userPrincipal.owner, `p-untouched-${i}`, JSON.stringify({ id: `p-untouched-${i}`, name: `Passenger ${i}` })],
      );
    }

    const v2Doc = buildBaseDoc('FallbackAffectedTypes');
    v2Doc.version = '2.0.0';
    const rbType = v2Doc.objectTypes.find(t => t.apiName === 'RideBooking')!;
    delete rbType.properties.fareText;
    rbType.properties.fareCents = { description: 'Fare in cents', schema: { type: 'integer' }, required: true };

    const runtime2 = env.makeRuntime(v2Doc);
    let transformInvocations = 0;
    const strictTransform = (ref: { type: string; id: string }, props: Record<string, unknown>) => {
      if (ref.type !== 'RideBooking') {
        throw new Error(`Transform MUST NOT be invoked on unaffected type ${ref.type}:${ref.id}`);
      }
      transformInvocations++;
      const { fareText, ...rest } = props;
      return { ...rest, fareCents: Math.round(Number(fareText ?? 0) * 100) };
    };

    const v2Prepared = await env.metadata.prepare(v2Doc, runtime2, env.publisher, strictTransform, undefined, {
      affectedTypes: ['RideBooking'],
    });
    assert.ok(transformInvocations >= 505, 'Initial prepare should transform RideBooking objects and edit state (never Passenger)');

    // Verify `affected_types` was persisted on the `releases` row!
    const storedAffected = (
      await env.db.query<{ affected_types: string[] | null }>(
        `SELECT affected_types FROM ${env.db.schema}.releases WHERE digest=$1`,
        [v2Prepared.release],
      )
    ).rows[0]!.affected_types;
    assert.deepEqual(storedAffected, ['RideBooking']);

    // 1. Call catchUp() with NO new commits (forces fallback keyset diff path with 505 >= 500 differing RideBooking rows).
    await env.metadata.catchUp(v2Prepared.release, runtime2, env.publisher);

    // 2. Simulate a process restart (fresh Metadata instance with empty syncWatermarks map) AND mutate an untouched Passenger + a RideBooking!
    await graph1.edit({ type: 'Passenger', id: 'p-untouched-1' }, 1, { name: 'Passenger 1 Live Edit' });
    await graph1.edit({ type: 'RideBooking', id: 'rb-bulk-0000' }, 1, { fareText: '77' });

    const restartedMetadata = new Metadata(env.db, 'FallbackAffectedTypes');
    await restartedMetadata.catchUp(v2Prepared.release, runtime2, env.publisher, undefined, undefined, strictTransform);

    // Activate and verify both transformed RideBooking and untouched Passenger (including Passenger's source_values)!
    const v2 = await restartedMetadata.activate(v2Prepared.release, runtime2, env.publisher);
    await setGrants(env.db, userPrincipal.owner, businessGrants(v2, true));
    const graph2 = new Objects(env.db, v2, await Access.load(env.db, userPrincipal));
    assert.equal((await graph2.read({ type: 'RideBooking', id: 'rb-bulk-0000' })).properties.fareCents, 7700);
    assert.equal((await graph2.read({ type: 'Passenger', id: 'p-untouched-1' })).properties.name, 'Passenger 1 Live Edit');
    const paxSource = (
      await env.db.query<{ properties: { name: string } }>(
        `SELECT properties FROM ${env.db.schema}.source_values WHERE projection=$1 AND type='Passenger' AND id='p-untouched-1'`,
        [v2.projection],
      )
    ).rows[0];
    assert.equal(paxSource?.properties.name, 'Passenger 1', 'Unaffected Passenger source_values must remain intact');
  } finally {
    await env.close();
  }
});

test('Zero-downtime online storage upgrade classification and fail-closed guard', async () => {
  const schema = `eigos_online_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}`;
  const rawDb = new Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  try {
    await rawDb.query(`CREATE SCHEMA IF NOT EXISTS "${schema}"`);

    // 1. Fresh uninitialized schema classifies as maintenance and refuses online upgrade fail-closed.
    const freshClass = await classifyPublicationStorageUpgrade(rawDb);
    assert.equal(freshClass.mode, 'maintenance');
    assert.equal(freshClass.freshDatabase, true);
    assert.deepEqual(freshClass.reasons, ['fresh_database_requires_install']);
    await assert.rejects(
      upgradePublicationStorage(rawDb, { mode: 'online' }),
      (err: unknown) => err instanceof Conflict && /fresh_database_requires_install/.test(err.message),
    );

    // 2. Once initialized (modern schema), classification becomes 'online' and online upgrade succeeds
    // WITHOUT acquiring ACCESS EXCLUSIVE locks — proven by holding active ACCESS SHARE locks on
    // objects, releases, links, and tasks concurrently on a second PG connection!
    await initializeDatabase(rawDb);
    const modernClass = await classifyPublicationStorageUpgrade(rawDb);
    assert.equal(modernClass.mode, 'online');
    assert.equal(modernClass.freshDatabase, false);
    assert.deepEqual(modernClass.missingCoreColumns, []);
    assert.deepEqual(modernClass.reasons, []);

    const reader = new pg.Client({ connectionString: process.env.EIGOS_TEST_DATABASE_URL! });
    await reader.connect();
    try {
      await reader.query('BEGIN');
      await reader.query(`SELECT 1 FROM ${rawDb.schema}.objects LIMIT 1`);
      await reader.query(`SELECT 1 FROM ${rawDb.schema}.releases LIMIT 1`);
      await reader.query(`SELECT 1 FROM ${rawDb.schema}.links LIMIT 1`);
      await reader.query(`SELECT 1 FROM ${rawDb.schema}.tasks LIMIT 1`);
      // If online upgrade issued ALTER TABLE on any of these tables, it would block and hit lock_timeout!
      const onlineResult = await upgradePublicationStorage(rawDb, { mode: 'online' });
      assert.equal(onlineResult.mode, 'online');
      await reader.query('ROLLBACK');
    } finally {
      await reader.end();
    }

    // 3. Simulated legacy unbackfilled release (projection IS NULL) forces maintenance and refuses online upgrade!
    await rawDb.query(
      `INSERT INTO ${rawDb.schema}.releases (digest, body, projection) VALUES ($1, $2::jsonb, NULL)`,
      ['legacy-release-digest-0001', JSON.stringify({ id: 'LegacyOnt', version: '0.1.0', objectTypes: [], linkTypes: [], actionTypes: [], functionTypes: [] })],
    );
    const legacyClass = await classifyPublicationStorageUpgrade(rawDb);
    assert.equal(legacyClass.mode, 'maintenance');
    assert.equal(legacyClass.legacyReleaseBackfill, true);
    assert.ok(legacyClass.reasons.includes('legacy_release_projection_backfill'));
    await assert.rejects(
      upgradePublicationStorage(rawDb, { mode: 'online' }),
      (err: unknown) => err instanceof Conflict && /legacy_release_projection_backfill/.test(err.message),
    );
  } finally {
    await rawDb.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`);
    await rawDb.close();
  }
});
