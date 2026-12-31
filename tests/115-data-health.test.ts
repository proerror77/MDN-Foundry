import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import pg from 'pg';
import { Conflict, InvalidInput, NotFound, PermissionDenied } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { timeSeriesRefJsonSchema } from '../packages/ontology/time-series.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ChangeSubscriptions } from '../packages/runtime/change-subscriptions.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import {
  DATA_HEALTH_DELIVERY_SEMANTICS,
  DATA_HEALTH_DELIVERY_WRITE_SCOPE,
  DATA_HEALTH_NOTIFY_CHANNEL,
  DATA_HEALTH_STATUS_CODE,
  DATA_HEALTH_TABLES,
  DATA_HEALTH_TIME_SERIES_SYNC,
  DATA_HEALTH_WAKE_PAYLOAD,
  DataHealthDeliveryConflictError,
  DataHealthDeliveryProofError,
  DataHealthEngine,
  UnresolvedDataHealthDeliveriesError,
  dataHealthDedupKey,
  dataHealthDeliveryId,
  dataHealthSeriesId,
} from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { MachineryExecution } from '../packages/runtime/machinery-execution.js';
import { MachineryWatchPlanner } from '../packages/runtime/machinery-watch.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ModelEgress } from '../packages/runtime/model-egress.js';
import { Objects } from '../packages/runtime/objects.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { ProcessNotifications } from '../packages/runtime/process-notifications.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { TimeSeriesSync } from '../packages/runtime/time-series-sync.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import type { WorkflowLlmDriver } from '../packages/runtime/workflow-llm.js';

const testPrincipal = {
  owner: 'dh-owner-a',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};

const secondPrincipal = {
  owner: 'dh-owner-b',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};

const healthOntology: OntologyDocument = {
  id: 'DataHealthFixture',
  version: '1',
  objectTypes: [
    {
      apiName: 'SensorAsset',
      displayName: 'Sensor Asset',
      description: 'Asset monitored by Data Health checks',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
        statusSeries: { description: 'Data Health status TimeSeriesRef', schema: timeSeriesRefJsonSchema, required: false },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  actionTypes: [
    {
      apiName: 'UpsertSensor',
      description: 'Create or update a sensor asset',
      objectParameters: {},
      submissionCriteria: [],
      parameters: {
        type: 'object',
        properties: {
          id: { type: 'string' },
          name: { type: 'string' },
          statusSeries: timeSeriesRefJsonSchema,
        },
        required: ['id', 'name'],
        additionalProperties: false,
      },
      rules: [
        {
          op: 'createObject',
          object: { type: 'SensorAsset', id: { parameter: 'id' } },
          properties: {
            id: { parameter: 'id' },
            name: { parameter: 'name' },
            statusSeries: { parameter: 'statusSeries' },
          },
        },
      ],
      result: { type: 'SensorAsset', id: { parameter: 'id' } },
    },
  ],
  functionTypes: [
    {
      apiName: 'ReadSensors',
      description: 'Synthetic sensor feed',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'SensorSource',
    },
  ],
  dataSources: [
    {
      apiName: 'SensorFeed',
      objectType: 'SensorAsset',
      function: 'ReadSensors',
      properties: { id: 'id', name: 'name' },
    },
  ],
};

function createFailOnCallLlmSpy() {
  let calls = 0;
  const driver: WorkflowLlmDriver = {
    model: 'spy-model',
    supportedModels: [{ provider: 'spy-provider', name: 'spy-model' }],
    async run() {
      calls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.run() MUST NEVER be called during Data Health evaluation or alerting');
    },
    async runConfigured() {
      calls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.runConfigured() MUST NEVER be called during Data Health evaluation or alerting');
    },
  };
  return {
    driver,
    get calls() {
      return calls;
    },
  };
}

function spyModelEgressDecide() {
  let calls = 0;
  const original = ModelEgress.prototype.decide;
  ModelEgress.prototype.decide = async function (...args: Parameters<typeof original>) {
    calls++;
    throw new Error('ZERO-LLM VIOLATION: ModelEgress.decide() MUST NEVER be called during Data Health evaluation or alerting');
  };
  return {
    get calls() {
      return calls;
    },
    restore() {
      ModelEgress.prototype.decide = original;
    },
  };
}

async function setupEnv() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_dh_' + randomUUID().replaceAll('-', '');
  const workDir = mkdtempSync(join(tmpdir(), 'foundry-dh-'));
  const inputDir = join(workDir, 'inputs');
  const snapshotDir = join(workDir, 'snapshots');
  mkdirSync(inputDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });

  const db = new Database(url, schema);
  const close = async () => {
    try {
      await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE');
    } finally {
      await db.close();
      rmSync(workDir, { recursive: true, force: true });
    }
  };

  try {
    await initializeDatabase(db);
    const capabilities = {
      ...assembleRuntime(
        db,
        healthOntology.functionTypes,
        new Map([['ReadSensors', async () => ({})]]),
        new Map([['SensorFeed', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('Unexpected Source projection'); } }]]),
      ),
      projectTaskResult: (result: unknown) => result,
    };
    const metadata = new Metadata(db, healthOntology.id);
    await setGrants(db, 'publisher', [{ resource: healthOntology.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(healthOntology, capabilities, publisher);

    const ownerGrants = [
      ...businessGrants(model),
      { resource: healthOntology.id, permission: 'edit_definition' as const },
      { resource: resource(healthOntology.id, 'datasource', 'SensorFeed'), permission: 'ingest_source' as const },
    ];
    await setGrants(db, testPrincipal.owner, ownerGrants);
    await setGrants(db, secondPrincipal.owner, ownerGrants);

    const access = await Access.load(db, testPrincipal);
    const accessB = await Access.load(db, secondPrincipal);
    const dataConnectionsOpts = {
      allowedInputRoots: [inputDir],
      snapshotStorageRoot: snapshotDir,
    };
    const connections = new DataConnections(db, dataConnectionsOpts);
    const snapshots = new InputSnapshots(db, dataConnectionsOpts);
    const pipelines = new Pipelines(db, { ...dataConnectionsOpts, functions: capabilities.functions });
    const indexing = new Indexing(db, metadata);
    const notifications = new ProcessNotifications(db, metadata);
    const timeSeries = new TimeSeriesSync(db);

    return {
      url,
      schema,
      db,
      metadata,
      capabilities,
      model,
      access,
      accessB,
      inputDir,
      snapshotDir,
      dataConnectionsOpts,
      connections,
      snapshots,
      pipelines,
      indexing,
      notifications,
      timeSeries,
      close,
    };
  } catch (error) {
    await close();
    throw error;
  }
}

async function createSamplePipeline(
  env: Awaited<ReturnType<typeof setupEnv>>,
  name: string,
  csvContent: string,
  expectations: Array<Record<string, unknown>> = [],
) {
  const csvPath = join(env.inputDir, `${name}.csv`);
  writeFileSync(csvPath, csvContent, 'utf8');
  await env.connections.register(env.access, env.model, {
    name: `${name}-conn`,
    kind: 'file_csv',
    datasource: 'SensorFeed',
    config: { path: csvPath, delimiter: ',', hasHeader: true },
  });
  const pipeline = await env.pipelines.register(env.access, env.model, {
    name,
    version: '1.0.0',
    targetDatasource: 'SensorFeed',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: `${name}-conn` }],
      steps: [],
      expectations,
    },
  });
  return { csvPath, connectionName: `${name}-conn`, pipeline };
}

test('1-2-4-5. Freshness healthy -> warning -> critical stall -> cooldown dedup -> recovery -> new outage with native TimeSeries & 0 LLM calls', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const llmSpy = createFailOnCallLlmSpy();
  const egressSpy = spyModelEgressDecide();
  t.after(() => egressSpy.restore());

  // Wire services with fail-on-call LLM driver spy to prove end-to-end service path never touches LLM.
  const services = ontologyServices(
    env.db,
    env.metadata,
    env.capabilities,
    env.capabilities.functions,
    env.capabilities.effects,
    env.capabilities.actions,
    healthOntology.id,
    { dataConnections: env.dataConnectionsOpts, workflowLlmDriver: llmSpy.driver },
  );

  const { pipeline } = await createSamplePipeline(env, 'sensor-ingest', 'id,name\ns-1,Alpha\n');
  const snap1 = await env.snapshots.capture(env.access, env.model, { connectionName: 'sensor-ingest-conn' });
  const build1 = await env.pipelines.run(env.access, env.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { src: snap1.id },
  });
  assert.equal(build1.state, 'succeeded');
  const persistedBuild1 = (
    await env.db.query<{ finished_at: Date | null; started_at: Date }>(
      `SELECT finished_at, started_at FROM ${env.db.schema}.pipeline_builds WHERE id = $1`,
      [build1.id],
    )
  ).rows[0]!;
  const build1FinishedAt = persistedBuild1.finished_at ?? persistedBuild1.started_at;

  // Register check through ontologyServices
  const check = (await services.get('register_data_health_check')!.invoke(testPrincipal, {
    name: 'sensor-ingest-freshness',
    description: 'Detects sensor ingest pipeline stalls',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: {
      warningStalenessSeconds: 180,
      maxStalenessSeconds: 300,
      stuckBuildTimeoutSeconds: 300,
      maxConsecutiveFailures: 1,
    },
    cooldownSeconds: 600,
  })) as { id: string; timeSeriesRefs: Record<string, { sync: string; seriesId: string }> };

  const health = new DataHealthEngine(env.db);

  // 1. Freshness HEALTHY path (build1 is 30s old <= 180s warning, <= 300s critical)
  const tHealthy = new Date(build1FinishedAt.getTime() + 30_000);
  const evalHealthy = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tHealthy });
  assert.equal(evalHealthy.status, 'healthy');
  assert.equal(evalHealthy.statusCode, DATA_HEALTH_STATUS_CODE.healthy);
  assert.equal(evalHealthy.reasonCode, 'OK');
  assert.equal(evalHealthy.measuredValue, 30);
  assert.equal(evalHealthy.threshold, 300);
  assert.equal(evalHealthy.recovered, false);
  assert.equal(evalHealthy.alert.action, 'none');
  assert.equal(evalHealthy.alert.notificationId, null);
  assert.ok(evalHealthy.timeSeriesWritten >= 2);
  assert.equal(llmSpy.calls, 0);
  assert.equal(egressSpy.calls, 0);

  // Verify 0 notifications on healthy path
  assert.equal((await env.notifications.list(env.access, {})).items.length, 0);
  assert.equal((await health.listAlerts(env.access, env.model, { checkId: check.id })).length, 0);

  // Verify native TimeSeries readback BOTH via readMetrics AND via native TimeSeriesSync.read on an Ontology object!
  const statusSeries = await health.readMetrics(env.access, env.model, { checkId: check.id, metric: 'status_code' });
  assert.equal(statusSeries.sync, DATA_HEALTH_TIME_SERIES_SYNC);
  assert.equal(statusSeries.seriesId, dataHealthSeriesId(healthOntology.id, check.id, 'status_code'));
  assert.equal(statusSeries.points?.length, 1);
  assert.equal(statusSeries.points![0]!.value, 0);
  assert.equal(statusSeries.points![0]!.valueStr, 'healthy:OK');

  const stalenessSeries1 = await health.readMetrics(env.access, env.model, {
    checkId: check.id,
    metric: 'staleness_seconds',
  });
  assert.equal(stalenessSeries1.points?.length, 1);
  assert.equal(stalenessSeries1.points![0]!.value, 30);

  // Attach TimeSeriesRef to a SensorAsset object and read via native TimeSeriesSync.read!
  await env.capabilities.actions.apply(env.access, env.model, 'UpsertSensor', {
    id: 'asset-ts-1',
    name: 'Sensor With Health TS',
    statusSeries: statusSeries.timeSeriesRef,
  }, 'req-ts-ref-1');
  const nativeTsRead = await env.timeSeries.read(env.access, env.model, {
    object: { type: 'SensorAsset', id: 'asset-ts-1' },
    property: 'statusSeries',
  });
  assert.equal(nativeTsRead.points?.length, 1);
  assert.equal(nativeTsRead.points![0]!.value, 0);

  // 2a. WARNING band (210s > 180s warning, <= 300s critical)
  const tWarn = new Date(build1FinishedAt.getTime() + 210_000);
  const evalWarn = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tWarn });
  assert.equal(evalWarn.status, 'warning');
  assert.equal(evalWarn.statusCode, 1);
  assert.equal(evalWarn.reasonCode, 'STALE_DATA');
  assert.equal(evalWarn.measuredValue, 210);
  assert.equal(evalWarn.threshold, 180);
  assert.equal(evalWarn.alert.action, 'emitted');
  assert.equal(evalWarn.alert.dedupKey, dataHealthDedupKey(healthOntology.id, check.id, 'warning'));
  assert.ok(evalWarn.alert.notificationId);

  // 2b. CRITICAL stall / 断流 (420s > 300s maxStalenessSeconds) -> escalates immediately despite warning cooldown!
  const tCrit1 = new Date(build1FinishedAt.getTime() + 420_000);
  const evalCrit1 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tCrit1 });
  assert.equal(evalCrit1.status, 'critical');
  assert.equal(evalCrit1.statusCode, 2);
  assert.equal(evalCrit1.reasonCode, 'STALE_DATA');
  assert.equal(evalCrit1.measuredValue, 420);
  assert.equal(evalCrit1.threshold, 300);
  assert.equal(evalCrit1.alert.action, 'emitted');
  const critDedupKey = dataHealthDedupKey(healthOntology.id, check.id, 'critical');
  assert.equal(evalCrit1.alert.dedupKey, critDedupKey);
  assert.ok(evalCrit1.alert.notificationId);
  assert.equal(llmSpy.calls, 0);
  assert.equal(egressSpy.calls, 0);

  // Verify process_notifications received both warning and critical notifications cleanly
  const inboxAfterCrit = await env.notifications.list(env.access, {});
  assert.equal(inboxAfterCrit.items.length, 2);
  assert.equal(inboxAfterCrit.items[0]!.id, evalCrit1.alert.notificationId);
  assert.equal(inboxAfterCrit.items[0]!.object.type, 'DataHealthCheck');
  assert.equal(inboxAfterCrit.items[0]!.object.id, check.id);
  assert.equal(inboxAfterCrit.items[0]!.process.from, 'warning');
  assert.equal(inboxAfterCrit.items[0]!.process.to, 'critical');
  assert.ok(inboxAfterCrit.items[0]!.message?.includes(critDedupKey));
  assert.ok(inboxAfterCrit.items[0]!.message?.includes('STALE_DATA'));

  // Marking delivered Data Health notification as read via native read_process_notification works!
  const readReceipt = await env.notifications.read(env.access, { id: evalCrit1.alert.notificationId! });
  assert.equal(readReceipt.read, true);

  // 4a. Cooldown / Alert-storm deduplication: 4 repeated evaluations within 600s cooldown collapse cleanly!
  for (let i = 1; i <= 4; i++) {
    const tWithinCooldown = new Date(tCrit1.getTime() + i * 60_000);
    const suppressed = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tWithinCooldown });
    assert.equal(suppressed.status, 'critical');
    assert.equal(suppressed.reasonCode, 'STALE_DATA');
    assert.equal(suppressed.alert.action, 'suppressed');
    assert.equal(suppressed.alert.dedupKey, critDedupKey);
    assert.equal(suppressed.alert.notificationId, null);
    assert.equal(suppressed.alert.suppressedCount, i);
  }
  // Inbox count MUST NOT grow during cooldown!
  assert.equal((await env.notifications.list(env.access, {})).items.length, 2);
  const alertsBeforeExpiry = await health.listAlerts(env.access, env.model, { checkId: check.id });
  assert.equal(alertsBeforeExpiry.length, 2);
  assert.equal(alertsBeforeExpiry[0]!.suppressedCount, 4);

  // 4b. After cooldown expires (601s after tCrit1) -> fresh alert emits cleanly!
  const tAfterCooldown = new Date(tCrit1.getTime() + 601_000);
  const evalCrit2 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tAfterCooldown });
  assert.equal(evalCrit2.status, 'critical');
  assert.equal(evalCrit2.alert.action, 'emitted');
  assert.equal(evalCrit2.alert.dedupKey, critDedupKey);
  assert.notEqual(evalCrit2.alert.notificationId, evalCrit1.alert.notificationId);
  assert.equal((await env.notifications.list(env.access, {})).items.length, 3);

  // 5. Recovery path: insert a fresh successful build at tRecover - 10s
  const tRecover = new Date(tAfterCooldown.getTime() + 120_000);
  const freshFinishedAt = new Date(tRecover.getTime() - 10_000);
  await env.db.query(
    `INSERT INTO ${env.db.schema}.pipeline_builds (
       id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state,
       input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows,
       expectation_report, index_tx_ids, output_classification, started_by, started_at, finished_at
     ) VALUES ($1,$2,$3,$4,$5,$6,'incremental','succeeded',1,0,0,0,1,'[]'::jsonb,'{}'::uuid[],$7,$8,$9,$10)`,
    [
      randomUUID(),
      testPrincipal.owner,
      healthOntology.id,
      env.model.release,
      pipeline.id,
      [snap1.id],
      JSON.stringify({ sensitivity: 'INTERNAL', compartments: [] }),
      testPrincipal.owner,
      new Date(freshFinishedAt.getTime() - 2_000),
      freshFinishedAt,
    ],
  );

  const evalRecovered = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tRecover });
  assert.equal(evalRecovered.status, 'healthy');
  assert.equal(evalRecovered.statusCode, 0);
  assert.equal(evalRecovered.reasonCode, 'OK');
  assert.equal(evalRecovered.measuredValue, 10);
  assert.equal(evalRecovered.recovered, true);
  assert.equal(evalRecovered.alert.action, 'none');
  assert.equal(evalRecovered.alert.cooldownUntil, null);

  // Check state cooldown is reset cleanly and prior open alerts are marked recovered!
  const checkAfterRecovery = await health.getCheck(env.access, env.model, { checkId: check.id });
  assert.equal(checkAfterRecovery.lastStatus, 'healthy');
  assert.equal(checkAfterRecovery.cooldownUntil, null);
  assert.equal(checkAfterRecovery.lastAlertedDedupKey, null);
  assert.equal(checkAfterRecovery.suppressedCount, 0);
  assert.equal(checkAfterRecovery.lastRecoveredAt, tRecover.toISOString());
  const activeAlertsAfterRecovery = await health.listAlerts(env.access, env.model, {
    checkId: check.id,
    activeOnly: true,
  });
  assert.equal(activeAlertsAfterRecovery.length, 0);

  // Subsequent NEW outage only 350s after freshFinishedAt (well within previous 600s cooldown if it hadn't reset)
  // alerts promptly!
  const tSecondOutage = new Date(freshFinishedAt.getTime() + 350_000);
  const evalNewOutage = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tSecondOutage });
  assert.equal(evalNewOutage.status, 'critical');
  assert.equal(evalNewOutage.reasonCode, 'STALE_DATA');
  assert.equal(evalNewOutage.alert.action, 'emitted');
  assert.equal((await env.notifications.list(env.access, {})).items.length, 4);

  // Verify full TimeSeries trend history in native time_series_points!
  const fullStatusHistory = await health.readMetrics(env.access, env.model, { checkId: check.id, metric: 'status_code' });
  assert.deepEqual(
    fullStatusHistory.points!.map(p => p.value),
    [0, 1, 2, 2, 2, 2, 2, 2, 0, 2],
  );
  // Windowed TimeSeries readback works too!
  const windowed = await health.readMetrics(env.access, env.model, {
    checkId: check.id,
    metric: 'status_code',
    window: { kind: 'tumbling', sizeMs: 600_000, aggregate: 'max' },
  });
  assert.ok((windowed.buckets?.length ?? 0) >= 2);

  assert.equal(llmSpy.calls, 0);
  assert.equal(egressSpy.calls, 0);
});

test('3. Never-synced, failed/aborted latest build, consecutive failures, and stuck running build detection (0 LLM calls)', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const egressSpy = spyModelEgressDecide();
  t.after(() => egressSpy.restore());

  const health = new DataHealthEngine(env.db);
  const { pipeline } = await createSamplePipeline(
    env,
    'unstable-pipeline',
    'id,name\n1,OnlyOne\n',
    [{ name: 'require-five-rows', kind: 'row_count_bounds', minRows: 5, onFailure: 'abort_build' }],
  );

  // Check with maxConsecutiveFailures = 2, stuckBuildTimeoutSeconds = 120
  const check = await health.registerCheck(env.access, env.model, {
    name: 'unstable-freshness',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: {
      maxStalenessSeconds: 300,
      stuckBuildTimeoutSeconds: 120,
      maxConsecutiveFailures: 2,
    },
    cooldownSeconds: 300,
  });

  // A. Never-synced (0 builds) -> NEVER_SYNCED (critical)
  const t0 = new Date('2026-12-14T10:00:00.000Z');
  const evalNever = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t0 });
  assert.equal(evalNever.status, 'critical');
  assert.equal(evalNever.statusCode, 2);
  assert.equal(evalNever.reasonCode, 'NEVER_SYNCED');
  assert.equal(evalNever.alert.action, 'emitted');
  assert.equal(evalNever.alert.dedupKey, dataHealthDedupKey(healthOntology.id, check.id, 'critical'));

  // B. Real aborted build with 0 prior successes -> LAST_BUILD_FAILED (critical)
  const snap = await env.snapshots.capture(env.access, env.model, { connectionName: 'unstable-pipeline-conn' });
  const abortedBuild = await env.pipelines.run(env.access, env.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { src: snap.id },
  });
  assert.equal(abortedBuild.state, 'aborted');
  const t1 = new Date(Date.now() + 5_000);
  const evalFailedNoSuccess = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t1 });
  assert.equal(evalFailedNoSuccess.status, 'critical');
  assert.equal(evalFailedNoSuccess.reasonCode, 'LAST_BUILD_FAILED');

  // C. Insert a succeeded build -> recovers to healthy
  const tSuccess = new Date(t1.getTime() + 10_000);
  await env.db.query(
    `INSERT INTO ${env.db.schema}.pipeline_builds (
       id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state,
       input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows,
       expectation_report, index_tx_ids, output_classification, started_by, started_at, finished_at
     ) VALUES ($1,$2,$3,$4,$5,$6,'full','succeeded',5,0,0,0,5,'[]'::jsonb,'{}'::uuid[],$7,$8,$9,$10)`,
    [
      randomUUID(),
      testPrincipal.owner,
      healthOntology.id,
      env.model.release,
      pipeline.id,
      [snap.id],
      JSON.stringify({ sensitivity: 'INTERNAL', compartments: [] }),
      testPrincipal.owner,
      new Date(tSuccess.getTime() - 1000),
      tSuccess,
    ],
  );
  const t2 = new Date(tSuccess.getTime() + 5_000);
  const evalHealthy = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t2 });
  assert.equal(evalHealthy.status, 'healthy');
  assert.equal(evalHealthy.recovered, true);

  // D. 1 failed build after fresh success (maxConsecutiveFailures = 2) -> warning (LAST_BUILD_FAILED)
  const insertBuild = async (state: 'failed' | 'running', startedAt: Date, finishedAt: Date | null) => {
    const id = randomUUID();
    await env.db.query(
      `INSERT INTO ${env.db.schema}.pipeline_builds (
         id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state,
         input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows,
         expectation_report, index_tx_ids, output_classification, started_by, started_at, finished_at
       ) VALUES ($1,$2,$3,$4,$5,$6,'incremental',$7,0,0,0,0,0,'[]'::jsonb,'{}'::uuid[],$8,$9,$10,$11)`,
      [
        id,
        testPrincipal.owner,
        healthOntology.id,
        env.model.release,
        pipeline.id,
        [snap.id],
        state,
        JSON.stringify({ sensitivity: 'INTERNAL', compartments: [] }),
        testPrincipal.owner,
        startedAt,
        finishedAt,
      ],
    );
    return id;
  };

  await insertBuild('failed', new Date(t2.getTime() + 1_000), new Date(t2.getTime() + 2_000));
  const t3 = new Date(t2.getTime() + 5_000);
  const evalOneFail = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t3 });
  assert.equal(evalOneFail.status, 'warning');
  assert.equal(evalOneFail.reasonCode, 'LAST_BUILD_FAILED');
  assert.equal(evalOneFail.measuredValue, 1);
  assert.equal(evalOneFail.alert.action, 'emitted');

  // E. 2nd consecutive failed build -> critical (LAST_BUILD_FAILED)
  await insertBuild('failed', new Date(t3.getTime() + 1_000), new Date(t3.getTime() + 2_000));
  const t4 = new Date(t3.getTime() + 5_000);
  const evalTwoFails = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t4 });
  assert.equal(evalTwoFails.status, 'critical');
  assert.equal(evalTwoFails.reasonCode, 'LAST_BUILD_FAILED');
  assert.equal(evalTwoFails.measuredValue, 2);
  assert.equal(evalTwoFails.alert.action, 'emitted');

  // F. Stuck running build past stuckBuildTimeoutSeconds (120s) -> STUCK_BUILD (critical)
  const stuckBuildId = await insertBuild('running', new Date(t4.getTime() + 1_000), null);
  const tStuck = new Date(t4.getTime() + 181_000); // running for 180s > 120s timeout
  const evalStuck = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tStuck });
  assert.equal(evalStuck.status, 'critical');
  assert.equal(evalStuck.reasonCode, 'STUCK_BUILD');
  assert.equal(evalStuck.measuredValue, 180);
  assert.equal(evalStuck.threshold, 120);
  assert.equal(evalStuck.details.runningBuildId, stuckBuildId);
  const runningMetric = await health.readMetrics(env.access, env.model, {
    checkId: check.id,
    metric: 'running_build_seconds',
  });
  assert.equal(runningMetric.points?.at(-1)?.value, 180);

  // G. Fresh running build (not stuck) after a fresh succeeded build stays healthy!
  const { pipeline: healthyRunningPipe } = await createSamplePipeline(env, 'healthy-running', 'id,name\n1,A\n');
  const snap2 = await env.snapshots.capture(env.access, env.model, { connectionName: 'healthy-running-conn' });
  const okBuild = await env.pipelines.run(env.access, env.model, {
    pipelineId: healthyRunningPipe.id,
    inputSnapshots: { src: snap2.id },
  });
  const okTime = new Date(okBuild.finishedAt ?? okBuild.startedAt);
  await env.db.query(
    `INSERT INTO ${env.db.schema}.pipeline_builds (
       id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state,
       input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows,
       expectation_report, index_tx_ids, output_classification, started_by, started_at, finished_at
     ) VALUES ($1,$2,$3,$4,$5,$6,'incremental','running',0,0,0,0,0,'[]'::jsonb,'{}'::uuid[],$7,$8,$9,NULL)`,
    [
      randomUUID(),
      testPrincipal.owner,
      healthOntology.id,
      env.model.release,
      healthyRunningPipe.id,
      [snap2.id],
      JSON.stringify({ sensitivity: 'INTERNAL', compartments: [] }),
      testPrincipal.owner,
      new Date(okTime.getTime() + 5_000),
    ],
  );
  const freshRunCheck = await health.registerCheck(env.access, env.model, {
    name: 'fresh-running-ok',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: healthyRunningPipe.id },
    config: { maxStalenessSeconds: 300, stuckBuildTimeoutSeconds: 120 },
  });
  const evalFreshRun = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: freshRunCheck.id },
    { now: new Date(okTime.getTime() + 20_000) },
  );
  assert.equal(evalFreshRun.status, 'healthy');
  assert.equal(evalFreshRun.reasonCode, 'OK');
  assert.equal(evalFreshRun.alert.action, 'none');

  // H. DataConnection and ObjectType freshness targets
  const connCheck = await health.registerCheck(env.access, env.model, {
    name: 'conn-freshness',
    kind: 'freshness',
    target: { kind: 'data_connection', connectionName: 'healthy-running-conn' },
    config: { maxStalenessSeconds: 60 },
  });
  const snapObserved = new Date(snap2.observedAt);
  const connHealthy = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: connCheck.id },
    { now: new Date(snapObserved.getTime() + 15_000) },
  );
  assert.equal(connHealthy.status, 'healthy');
  const connStale = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: connCheck.id },
    { now: new Date(snapObserved.getTime() + 120_000) },
  );
  assert.equal(connStale.status, 'critical');
  assert.equal(connStale.reasonCode, 'STALE_DATA');

  const objCheck = await health.registerCheck(env.access, env.model, {
    name: 'sensor-object-freshness',
    kind: 'freshness',
    target: { kind: 'object_type', objectType: 'SensorAsset' },
    config: { maxStalenessSeconds: 60 },
  });
  const objNever = await health.evaluateCheck(env.access, env.model, { checkId: objCheck.id });
  assert.equal(objNever.status, 'critical');
  assert.equal(objNever.reasonCode, 'NEVER_SYNCED');

  await env.capabilities.actions.apply(
    env.access,
    env.model,
    'UpsertSensor',
    { id: 'obj-fresh-1', name: 'Live Sensor' },
    'req-obj-fresh-1',
  );
  const objFresh = await health.evaluateCheck(env.access, env.model, { checkId: objCheck.id });
  assert.equal(objFresh.status, 'healthy');
  const objStale = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: objCheck.id },
    { now: new Date(Date.now() + 300_000) },
  );
  assert.equal(objStale.status, 'critical');
  assert.equal(objStale.reasonCode, 'STALE_DATA');

  assert.equal(egressSpy.calls, 0);
});

test('6. Quarantined rows spike & Change consumer lag threshold breaches with TimeSeries & 0 LLM calls', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const egressSpy = spyModelEgressDecide();
  t.after(() => egressSpy.restore());

  const health = new DataHealthEngine(env.db);

  // --- Part A: Quarantined rows spike detection ---
  const { csvPath, connectionName, pipeline } = await createSamplePipeline(
    env,
    'quarantine-pipe',
    'id,name\n1,ValidOne\n2,ValidTwo\n',
    [{ name: 'name-required', kind: 'not_null', field: 'name', onFailure: 'quarantine_row' }],
  );
  const qCheck = await health.registerCheck(env.access, env.model, {
    name: 'quarantine-spike-check',
    kind: 'quarantine_spike',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { warningThreshold: 1, criticalThreshold: 3 },
    cooldownSeconds: 300,
  });

  // Clean build (0 quarantined rows) -> healthy
  const snapClean = await env.snapshots.capture(env.access, env.model, { connectionName });
  const cleanBuild = await env.pipelines.run(env.access, env.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { src: snapClean.id },
  });
  assert.equal(cleanBuild.quarantinedRows, 0);
  const tQ0 = new Date(Date.now() + 1_000);
  const evalQ0 = await health.evaluateCheck(env.access, env.model, { checkId: qCheck.id }, { now: tQ0 });
  assert.equal(evalQ0.status, 'healthy');
  assert.equal(evalQ0.measuredValue, 0);
  assert.equal(evalQ0.alert.action, 'none');

  // 2 quarantined rows (> warningThreshold=1, <= criticalThreshold=3) -> warning
  writeFileSync(csvPath, 'id,name\n10,\n11,\n12,Good\n', 'utf8');
  const snapWarn = await env.snapshots.capture(env.access, env.model, { connectionName });
  const warnBuild = await env.pipelines.run(env.access, env.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { src: snapWarn.id },
  });
  assert.equal(warnBuild.quarantinedRows, 2);
  const tQ1 = new Date(tQ0.getTime() + 10_000);
  const evalQWarn = await health.evaluateCheck(env.access, env.model, { checkId: qCheck.id }, { now: tQ1 });
  assert.equal(evalQWarn.status, 'warning');
  assert.equal(evalQWarn.statusCode, 1);
  assert.equal(evalQWarn.reasonCode, 'QUARANTINE_THRESHOLD_EXCEEDED');
  assert.equal(evalQWarn.measuredValue, 2);
  assert.equal(evalQWarn.threshold, 1);
  assert.equal(evalQWarn.alert.action, 'emitted');
  assert.equal(evalQWarn.alert.dedupKey, dataHealthDedupKey(healthOntology.id, qCheck.id, 'warning'));

  // 2 more quarantined rows -> 4 total (> criticalThreshold=3) -> critical
  writeFileSync(csvPath, 'id,name\n20,\n21,\n22,Good2\n', 'utf8');
  const snapCrit = await env.snapshots.capture(env.access, env.model, { connectionName });
  const critBuild = await env.pipelines.run(env.access, env.model, {
    pipelineId: pipeline.id,
    inputSnapshots: { src: snapCrit.id },
  });
  assert.equal(critBuild.quarantinedRows, 2);
  const tQ2 = new Date(tQ1.getTime() + 10_000);
  const evalQCrit = await health.evaluateCheck(env.access, env.model, { checkId: qCheck.id }, { now: tQ2 });
  assert.equal(evalQCrit.status, 'critical');
  assert.equal(evalQCrit.statusCode, 2);
  assert.equal(evalQCrit.reasonCode, 'QUARANTINE_THRESHOLD_EXCEEDED');
  assert.equal(evalQCrit.measuredValue, 4);
  assert.equal(evalQCrit.threshold, 3);
  assert.equal(evalQCrit.alert.action, 'emitted');
  assert.equal(evalQCrit.alert.dedupKey, dataHealthDedupKey(healthOntology.id, qCheck.id, 'critical'));

  // Verify TimeSeries quarantined_rows trend readback
  const qMetrics = await health.readMetrics(env.access, env.model, { checkId: qCheck.id, metric: 'quarantined_rows' });
  assert.deepEqual(qMetrics.points!.map(p => p.value), [0, 2, 4]);

  // --- Part B: Change consumer lag detection ---
  const subscriptions = new ChangeSubscriptions(
    env.db,
    new Tasks(env.db, env.metadata),
    new MachineryWatchPlanner(env.db, env.metadata, new MachineryExecution(env.db, env.capabilities.actions)),
    env.metadata,
  );
  const sub = await subscriptions.subscribe(env.access, env.model, {
    requestId: 'sub-sensor-watch',
    conversationId: 'conv-sensor-watch',
    types: ['SensorAsset'],
  });

  const lagCheck = await health.registerCheck(env.access, env.model, {
    name: 'consumer-lag-check',
    kind: 'consumer_lag',
    target: { kind: 'consumer', consumerKind: 'subscription', consumerId: sub.id },
    config: {
      warningLagCommits: 1,
      criticalLagCommits: 3,
      warningLagAgeSeconds: 60,
      criticalLagAgeSeconds: 300,
    },
    cooldownSeconds: 300,
  });

  // 0 unconsumed commits -> healthy
  const tL0 = new Date(Date.now() + 2_000);
  const evalLag0 = await health.evaluateCheck(env.access, env.model, { checkId: lagCheck.id }, { now: tL0 });
  assert.equal(evalLag0.status, 'healthy');
  assert.equal(evalLag0.measuredValue, 0);
  assert.equal(evalLag0.alert.action, 'none');

  // Apply 2 mutations (without scanning subscription) -> 2 commits lag (> warningLagCommits=1, <= 3) -> warning
  for (let i = 1; i <= 2; i++) {
    await env.capabilities.actions.apply(
      env.access,
      env.model,
      'UpsertSensor',
      { id: `lag-${i}`, name: `Lag Sensor ${i}` },
      `req-lag-${i}`,
    );
  }
  const tL1 = new Date(tL0.getTime() + 10_000);
  const evalLagWarn = await health.evaluateCheck(env.access, env.model, { checkId: lagCheck.id }, { now: tL1 });
  assert.equal(evalLagWarn.status, 'warning');
  assert.equal(evalLagWarn.statusCode, 1);
  assert.equal(evalLagWarn.reasonCode, 'CONSUMER_LAG_EXCEEDED');
  assert.equal(evalLagWarn.measuredValue, 2);
  assert.equal(evalLagWarn.alert.action, 'emitted');

  // Apply 2 more mutations -> 4 commits lag (> criticalLagCommits=3) -> critical
  for (let i = 3; i <= 4; i++) {
    await env.capabilities.actions.apply(
      env.access,
      env.model,
      'UpsertSensor',
      { id: `lag-${i}`, name: `Lag Sensor ${i}` },
      `req-lag-${i}`,
    );
  }
  const tL2 = new Date(tL1.getTime() + 10_000);
  const evalLagCrit = await health.evaluateCheck(env.access, env.model, { checkId: lagCheck.id }, { now: tL2 });
  assert.equal(evalLagCrit.status, 'critical');
  assert.equal(evalLagCrit.statusCode, 2);
  assert.equal(evalLagCrit.reasonCode, 'CONSUMER_LAG_EXCEEDED');
  assert.equal(evalLagCrit.measuredValue, 4);
  assert.equal(evalLagCrit.threshold, 3);
  assert.equal(evalLagCrit.alert.action, 'emitted');
  assert.equal(evalLagCrit.alert.dedupKey, dataHealthDedupKey(healthOntology.id, lagCheck.id, 'critical'));

  // Lag age threshold check (only 1 commit lag, but 500s old > criticalLagAgeSeconds=300)
  const ageOnlyCheck = await health.registerCheck(env.access, env.model, {
    name: 'consumer-lag-age-check',
    kind: 'consumer_lag',
    target: { kind: 'all_consumers' },
    config: { criticalLagAgeSeconds: 300 },
  });
  const evalLagAge = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: ageOnlyCheck.id },
    { now: new Date(Date.now() + 500_000) },
  );
  assert.equal(evalLagAge.status, 'critical');
  assert.equal(evalLagAge.reasonCode, 'CONSUMER_LAG_EXCEEDED');
  assert.equal(evalLagAge.unit, 'seconds');
  assert.ok((evalLagAge.measuredValue ?? 0) > 300);

  // Verify TimeSeries consumer_lag_commits readback
  const lagMetrics = await health.readMetrics(env.access, env.model, {
    checkId: lagCheck.id,
    metric: 'consumer_lag_commits',
  });
  assert.deepEqual(lagMetrics.points!.map(p => p.value), [0, 2, 4]);

  assert.equal(egressSpy.calls, 0);
});

test('Consumer lag counts transactions once across edits and links, including beyond the recent window', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const { db, model, access, metadata } = env;
  const health = new DataHealthEngine(db);
  const check = await health.registerCheck(access, model, {
    name: 'consumer-lag-window',
    kind: 'consumer_lag',
    target: { kind: 'consumer_kind', consumerKind: 'subscription' },
    config: { criticalLagCommits: 32 },
  });
  const evaluate = (now = new Date()) => health.evaluateCheck(access, model, { checkId: check.id }, { now });
  const subscriptions = new ChangeSubscriptions(db, new Tasks(db, metadata), undefined, metadata);
  const subscribe = (id: string) => subscriptions.subscribe(access, model, {
    requestId: id, conversationId: id, types: ['SensorAsset'],
  });
  const links = `INSERT INTO ${db.schema}.link_history
    (projection, release, owner, type, from_type, from_id, to_type, to_id, operation, actor)
    SELECT 'test', $1, $2, 'Related', 'SensorAsset', 'a', 'SensorAsset', id, 'link', $2
    FROM (VALUES ('b'), ('c')) AS targets(id)`;
  const latest = async () => (await db.query(
    `SELECT max(commit_seq)::text AS seq FROM ${db.schema}.change_commits WHERE owner=$1`, [testPrincipal.owner],
  )).rows[0]!.seq;

  // The latest commit is still reported with no subscriptions.
  await db.query(links, [model.release, testPrincipal.owner]);
  const empty = await evaluate();
  assert.equal(empty.details.matchedConsumers, 0);
  assert.equal(empty.details.latestCommit, await latest());

  const first = await subscribe('first');
  await subscribe('same-position');
  await db.transaction(async client => {
    await db.query(links, [model.release, testPrincipal.owner], client);
    await db.query(
      `INSERT INTO ${db.schema}.edit_history (projection,release,owner,type,id,operation,actor)
       VALUES ('test',$1,$2,'SensorAsset','a','create',$2)`, [model.release, testPrincipal.owner], client,
    );
  });
  const caughtUp = await subscribe('caught-up');
  await db.query(links, [model.release, secondPrincipal.owner]);
  const nearby = await evaluate();
  assert.equal(nearby.details.latestCommit, await latest());
  assert.equal(nearby.details.matchedConsumers, 3);
  assert.equal(nearby.measuredValue, 1);
  const individual = await health.registerCheck(access, model, {
    name: 'consumer-lag-individual',
    kind: 'consumer_lag',
    target: { kind: 'consumer', consumerKind: 'subscription', consumerId: caughtUp.id },
    config: { criticalLagCommits: 32 },
  });
  assert.equal((await health.evaluateCheck(access, model, { checkId: individual.id })).measuredValue, 0);

  // The cursor commit plus 31 unconsumed commits just fits. The next one
  // forces the exact fallback, which must still count link-only commits.
  for (let i = 0; i < 30; i++) await db.query(links, [model.release, testPrincipal.owner]);
  assert.equal((await evaluate()).measuredValue, 31);
  await db.query(links, [model.release, testPrincipal.owner]);
  assert.equal((await evaluate()).measuredValue, 32);
  await db.query(links, [model.release, testPrincipal.owner]);
  // The newest commit can have the oldest clock time. The minimum must
  // include it for consumers at both distinct positions.
  const now = new Date();
  await db.query(
    `UPDATE ${db.schema}.change_commits SET committed_at=$1 WHERE owner=$2 AND commit_seq=$3`,
    [new Date(now.getTime() - 600_000), testPrincipal.owner, await latest()],
  );
  const deep = await evaluate(now);
  assert.equal(deep.details.maxLagAgeSeconds, 600);
  assert.equal(deep.measuredValue, 33);
  assert.equal(deep.status, 'critical');
  assert.equal(deep.details.latestCommit, await latest());
  const shorter = await health.evaluateCheck(access, model, { checkId: individual.id }, { now });
  assert.equal(shorter.measuredValue, 32);
  assert.equal(shorter.details.maxLagAgeSeconds, 600);

  // An ahead cursor cannot move the scoped tip. Ignore cancelled consumers.
  await db.query(`UPDATE ${db.schema}.change_subscriptions SET cancelled_at=now() WHERE id<>$1`, [first.id]);
  await db.query(`UPDATE ${db.schema}.change_subscriptions SET position=$2::bigint + 1 WHERE id=$1`, [first.id, await latest()]);
  const ahead = await evaluate();
  assert.equal(ahead.details.latestCommit, await latest());
  assert.equal(ahead.details.matchedConsumers, 1);
  assert.equal(ahead.measuredValue, 0);
});

test('7. Fail-closed evaluation: missing/deleted targets, corrupt stored configs, and invalid registrations NEVER report healthy', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const egressSpy = spyModelEgressDecide();
  t.after(() => egressSpy.restore());

  const health = new DataHealthEngine(env.db);

  // A. Invalid registration inputs rejected immediately
  await assert.rejects(
    () =>
      health.registerCheck(env.access, env.model, {
        name: 'bad-negative-staleness',
        kind: 'freshness',
        target: { kind: 'pipeline', pipelineId: randomUUID() },
        config: { maxStalenessSeconds: -10 },
      }),
    InvalidInput,
  );
  await assert.rejects(
    () =>
      health.registerCheck(env.access, env.model, {
        name: 'bad-inverted-warning',
        kind: 'freshness',
        target: { kind: 'pipeline', pipelineId: randomUUID() },
        config: { warningStalenessSeconds: 300, maxStalenessSeconds: 300 },
      }),
    InvalidInput,
  );
  await assert.rejects(
    () =>
      health.registerCheck(env.access, env.model, {
        name: 'bad-quarantine-thresholds',
        kind: 'quarantine_spike',
        target: { kind: 'ontology' },
        config: { warningThreshold: 10, criticalThreshold: 5 },
      }),
    InvalidInput,
  );
  await assert.rejects(
    () =>
      health.registerCheck(env.access, env.model, {
        name: 'bad-consumer-lag-empty',
        kind: 'consumer_lag',
        target: { kind: 'all_consumers' },
        config: {},
      }),
    InvalidInput,
  );

  // B. Missing / deleted pipeline -> deterministic error (CHECK_EVALUATION_ERROR), NEVER healthy
  const missingPipeCheck = await health.registerCheck(env.access, env.model, {
    name: 'missing-pipeline-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
  });
  const evalMissingPipe = await health.evaluateCheck(env.access, env.model, { checkId: missingPipeCheck.id });
  assert.equal(evalMissingPipe.status, 'error');
  assert.equal(evalMissingPipe.statusCode, 3);
  assert.equal(evalMissingPipe.reasonCode, 'CHECK_EVALUATION_ERROR');
  assert.equal(evalMissingPipe.alert.action, 'emitted');
  assert.equal(evalMissingPipe.alert.dedupKey, dataHealthDedupKey(healthOntology.id, missingPipeCheck.id, 'error'));
  const tsErr = await health.readMetrics(env.access, env.model, { checkId: missingPipeCheck.id, metric: 'status_code' });
  assert.equal(tsErr.points?.length, 1);
  assert.equal(tsErr.points![0]!.value, 3);
  assert.equal(tsErr.points![0]!.valueStr, 'error:CHECK_EVALUATION_ERROR');

  // C. Missing data connection, missing object type, missing datasource, missing consumerId -> ALL fail closed!
  const missingTargets = [
    await health.registerCheck(env.access, env.model, {
      name: 'missing-conn',
      kind: 'freshness',
      target: { kind: 'data_connection', connectionName: 'nonexistent-conn' },
      config: { maxStalenessSeconds: 60 },
    }),
    await health.registerCheck(env.access, env.model, {
      name: 'missing-obj-type',
      kind: 'freshness',
      target: { kind: 'object_type', objectType: 'GhostObjectType' },
      config: { maxStalenessSeconds: 60 },
    }),
    await health.registerCheck(env.access, env.model, {
      name: 'missing-datasource',
      kind: 'quarantine_spike',
      target: { kind: 'datasource', datasource: 'GhostDatasource' },
      config: { criticalThreshold: 0 },
    }),
    await health.registerCheck(env.access, env.model, {
      name: 'missing-consumer',
      kind: 'consumer_lag',
      target: { kind: 'consumer', consumerKind: 'subscription', consumerId: randomUUID() },
      config: { criticalLagCommits: 5 },
    }),
  ];
  for (const check of missingTargets) {
    const res = await health.evaluateCheck(env.access, env.model, { checkId: check.id });
    assert.equal(res.status, 'error', `${check.name} must fail closed as error`);
    assert.equal(res.statusCode, 3);
    assert.equal(res.reasonCode, 'CHECK_EVALUATION_ERROR');
    assert.equal(res.alert.action, 'emitted');
  }

  // D. Corrupt stored config in PostgreSQL -> fails closed as error (NEVER throws unhandled / NEVER healthy)!
  const corruptCheck = await health.registerCheck(env.access, env.model, {
    name: 'corrupt-config-check',
    kind: 'freshness',
    target: { kind: 'object_type', objectType: 'SensorAsset' },
    config: { maxStalenessSeconds: 60 },
  });
  await env.db.query(
    `UPDATE ${env.db.schema}.data_health_checks SET config = '{"maxStalenessSeconds": -999, "corrupt": true}'::jsonb WHERE id = $1`,
    [corruptCheck.id],
  );
  const evalCorrupt = await health.evaluateCheck(env.access, env.model, { checkId: corruptCheck.id });
  assert.equal(evalCorrupt.status, 'error');
  assert.equal(evalCorrupt.statusCode, 3);
  assert.equal(evalCorrupt.reasonCode, 'CHECK_EVALUATION_ERROR');
  assert.equal(evalCorrupt.alert.action, 'emitted');
  assert.ok(evalCorrupt.message.includes('Invalid or corrupt'));

  // Stored evaluation record exists safely in history!
  const hist = await health.listEvaluations(env.access, env.model, { checkId: corruptCheck.id });
  assert.equal(hist.length, 1);
  assert.equal(hist[0]!.status, 'error');
  assert.equal(hist[0]!.reasonCode, 'CHECK_EVALUATION_ERROR');

  assert.equal(egressSpy.calls, 0);
});

test('8. Owner RLS isolation (non-owner role + assertOwnerIsolation) and online upgrade parity', async t => {
  const env = await setupEnv();
  t.after(env.close);

  // Install owner isolation & verify non-owner runtime role satisfies assertOwnerIsolation!
  await installOwnerIsolation(env.db);
  const roleName = 'dh_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await env.db.query(`CREATE ROLE ${roleName} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
  await env.db.query(`GRANT USAGE ON SCHEMA ${env.db.schema} TO ${roleName}`);
  await env.db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${env.db.schema} TO ${roleName}`);
  await env.db.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${env.db.schema} TO ${roleName}`);

  const roleUrl = new URL(env.url);
  roleUrl.username = roleName;
  roleUrl.password = 'synthetic-only';
  const rlsDb = new Database(roleUrl.toString(), env.schema, undefined, undefined, true);
  t.after(async () => {
    await rlsDb.close();
    await env.db.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${env.db.schema} FROM ${roleName}`).catch(() => {});
    await env.db.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${env.db.schema} FROM ${roleName}`).catch(() => {});
    await env.db.query(`REVOKE USAGE ON SCHEMA ${env.db.schema} FROM ${roleName}`).catch(() => {});
    await env.db.query(`DROP ROLE IF EXISTS ${roleName}`).catch(() => {});
  });

  await assertOwnerIsolation(rlsDb);

  const healthRls = new DataHealthEngine(rlsDb);
  const accessA = await Access.load(rlsDb, testPrincipal);
  const accessB = await Access.load(rlsDb, secondPrincipal);
  const metaRls = new Metadata(rlsDb, healthOntology.id);
  const modelRls = await metaRls.active();

  const checkA = await healthRls.registerCheck(accessA, modelRls, {
    name: 'tenant-a-check',
    kind: 'quarantine_spike',
    target: { kind: 'ontology' },
    config: { criticalThreshold: 0 },
  });
  const evalA = await healthRls.evaluateCheck(accessA, modelRls, { checkId: checkA.id });
  assert.equal(evalA.status, 'healthy');

  // Tenant B MUST NOT see, evaluate, read metrics of, or delete Tenant A's check!
  assert.equal((await healthRls.listChecks(accessB, modelRls)).length, 0);
  await assert.rejects(() => healthRls.getCheck(accessB, modelRls, { checkId: checkA.id }), /not found/i);
  await assert.rejects(() => healthRls.evaluateCheck(accessB, modelRls, { checkId: checkA.id }), /not found/i);
  await assert.rejects(() => healthRls.readMetrics(accessB, modelRls, { checkId: checkA.id }), /not found/i);
  await assert.rejects(() => healthRls.deleteCheck(accessB, modelRls, { checkId: checkA.id }), /not found/i);

  // Verify online upgrade step 0.20.2-native-data-health applies cleanly from pre-step state and is idempotent!
  await env.db.query(`DROP TABLE IF EXISTS ${env.db.schema}.data_health_delivery_attempts CASCADE`);
  await env.db.query(`DROP TABLE IF EXISTS ${env.db.schema}.data_health_alerts CASCADE`);
  await env.db.query(`DROP TABLE IF EXISTS ${env.db.schema}.data_health_evaluations CASCADE`);
  await env.db.query(`DROP TABLE IF EXISTS ${env.db.schema}.data_health_checks CASCADE`);
  await env.db.query(`DELETE FROM ${env.db.schema}.schema_migrations WHERE id = '0.20.2-native-data-health'`);

  const up1 = await upgradePublicationStorage(env.db, { mode: 'online' });
  assert.ok(up1.applied.includes('0.20.2-native-data-health'));
  // Non-owner RLS role must STILL pass assertOwnerIsolation and create/evaluate checks after online upgrade!
  await assertOwnerIsolation(rlsDb);
  const afterUpgradeCheck = await healthRls.registerCheck(accessA, modelRls, {
    name: 'post-upgrade-check',
    kind: 'quarantine_spike',
    target: { kind: 'ontology' },
    config: { criticalThreshold: 2 },
  });
  assert.equal((await healthRls.evaluateCheck(accessA, modelRls, { checkId: afterUpgradeCheck.id })).status, 'healthy');

  const up2 = await upgradePublicationStorage(env.db, { mode: 'online' });
  assert.ok(up2.skipped.includes('0.20.2-native-data-health'));
});

test('9. Regression (High): NOTIFY eigos_data_health emits ONLY opaque sensitive-free wake signal to zero-grant LISTEN role', async t => {
  const env = await setupEnv();
  t.after(env.close);
  await installOwnerIsolation(env.db);

  // Create a brand-new LOGIN NOSUPERUSER NOBYPASSRLS role with ZERO business or schema grants.
  const listenerRole = 'dh_listen_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await env.db.query(`CREATE ROLE ${listenerRole} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
  const listenerUrl = new URL(env.url);
  listenerUrl.username = listenerRole;
  listenerUrl.password = 'synthetic-only';
  const listenerClient = new pg.Client({ connectionString: listenerUrl.toString() });
  await listenerClient.connect();
  t.after(async () => {
    await listenerClient.end().catch(() => {});
    await env.db.query(`DROP ROLE IF EXISTS ${listenerRole}`).catch(() => {});
  });

  const received: Array<{ channel: string; payload: string | undefined }> = [];
  let resolveNotify: (() => void) | null = null;
  const notifyPromise = new Promise<void>(resolve => {
    resolveNotify = resolve;
  });
  listenerClient.on('notification', msg => {
    received.push({ channel: msg.channel, payload: msg.payload });
    resolveNotify?.();
  });
  await listenerClient.query(`LISTEN ${DATA_HEALTH_NOTIFY_CHANNEL}`);

  const health = new DataHealthEngine(env.db);
  const sensitiveCheckName = 'secret-payroll-freshness';
  const check = await health.registerCheck(env.access, env.model, {
    name: sensitiveCheckName,
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 300,
  });

  const evaluation = await health.evaluateCheck(env.access, env.model, { checkId: check.id });
  assert.equal(evaluation.status, 'error');
  assert.equal(evaluation.alert.action, 'emitted');
  assert.ok(evaluation.alert.alertId);
  assert.ok(evaluation.alert.notificationId);
  assert.ok(evaluation.alert.dedupKey);
  assert.ok(evaluation.alert.deliveryId);

  // Wait up to 3s for the PG NOTIFY broadcast.
  let notifyTimer: ReturnType<typeof setTimeout> | undefined;
  try {
    await Promise.race([
      notifyPromise,
      new Promise<never>((_, reject) => {
        notifyTimer = setTimeout(() => reject(new Error('Timed out waiting for PG NOTIFY')), 3000);
      }),
    ]);
  } finally {
    if (notifyTimer) clearTimeout(notifyTimer);
  }

  assert.equal(received.length, 1);
  assert.equal(received[0]!.channel, DATA_HEALTH_NOTIFY_CHANNEL);
  const payload = received[0]!.payload ?? '';
  assert.equal(payload, DATA_HEALTH_WAKE_PAYLOAD);

  const parsed = JSON.parse(payload) as Record<string, unknown>;
  assert.deepEqual(Object.keys(parsed), ['type']);
  assert.equal(parsed.type, 'data_health_alert_wake');

  // Verify ZERO tenant/owner/ontology/checkName/IDs/dedupKey/status/reason metadata leaked!
  for (const forbidden of [
    testPrincipal.owner,
    healthOntology.id,
    check.id,
    sensitiveCheckName,
    evaluation.alert.alertId!,
    evaluation.alert.notificationId!,
    evaluation.alert.dedupKey!,
    evaluation.alert.deliveryId!,
    'owner',
    'ontology',
    'checkId',
    'checkName',
    'alertId',
    'notificationId',
    'dedupKey',
    'status',
    'reason',
    'CHECK_EVALUATION_ERROR',
    'error',
  ]) {
    assert.equal(payload.includes(forbidden), false, `NOTIFY payload must NOT leak "${forbidden}"`);
  }

  // Zero-grant listener role MUST be denied direct access to RLS-protected alert tables.
  for (const table of [...DATA_HEALTH_TABLES, 'process_notifications']) {
    await assert.rejects(
      () => listenerClient.query(`SELECT count(*) FROM ${env.db.schema}.${table}`),
      (err: { code?: string }) => err.code === '42501',
      `Zero-grant role must not read ${table}`,
    );
  }
});

test('10. Regression (Medium): Preserve full Date millisecond precision for 1s cooldown suppression and monotonic evaluations', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const check = await health.registerCheck(env.access, env.model, {
    name: 'ms-precision-cooldown-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 1,
  });

  // Exact sub-second timestamp reproducing the former String(date) truncation bug (.716 -> .000).
  const t0 = new Date('2026-12-13T19:31:10.716Z');
  const expectedCooldownUntil = '2026-12-13T19:31:11.716Z';

  // T: emits alert with cooldownUntil = T + 1000ms (.716Z)
  const ev0 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t0 });
  assert.equal(ev0.status, 'error');
  assert.equal(ev0.alert.action, 'emitted');
  assert.equal(ev0.alert.cooldownUntil, expectedCooldownUntil);
  assert.equal(ev0.evaluatedAt, '2026-12-13T19:31:10.716Z');

  // T + 480ms (19:31:11.196Z): MUST be suppressed (formerly bypassed cooldown when .716 truncated to .000!)
  const t480 = new Date(t0.getTime() + 480);
  const ev480 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t480 });
  assert.equal(ev480.alert.action, 'suppressed');
  assert.equal(ev480.alert.suppressedCount, 1);
  assert.equal(ev480.alert.cooldownUntil, expectedCooldownUntil);

  // Verify suppressed update back to data_health_checks preserved full millisecond precision!
  const checkAfter480 = await health.getCheck(env.access, env.model, { checkId: check.id });
  assert.equal(checkAfter480.lastAlertedAt, '2026-12-13T19:31:10.716Z');
  assert.equal(checkAfter480.cooldownUntil, expectedCooldownUntil);
  assert.equal(checkAfter480.lastEvaluatedAt, '2026-12-13T19:31:11.196Z');

  // T + 999ms (19:31:11.715Z): STILL suppressed (1ms before cooldown expiry)
  const t999 = new Date(t0.getTime() + 999);
  const ev999 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t999 });
  assert.equal(ev999.alert.action, 'suppressed');
  assert.equal(ev999.alert.suppressedCount, 2);
  assert.equal(ev999.alert.cooldownUntil, expectedCooldownUntil);

  // T + 1000ms (19:31:11.716Z): cooldown elapsed -> re-emission allowed!
  const t1000 = new Date(t0.getTime() + 1000);
  const ev1000 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t1000 });
  assert.equal(ev1000.alert.action, 'emitted');
  assert.equal(ev1000.alert.suppressedCount, 0);
  assert.equal(ev1000.alert.cooldownUntil, '2026-12-13T19:31:12.716Z');

  // Also verify line 1060 monotonic same-ms wall-clock path preserves exact milliseconds without overwriting TimeSeries points!
  const frozenClock = new Date('2026-12-13T19:35:00.716Z');
  const fixedClockHealth = new DataHealthEngine(env.db, { now: () => new Date(frozenClock.getTime()) });
  const monoCheck = await fixedClockHealth.registerCheck(env.access, env.model, {
    name: 'ms-monotonic-eval-check',
    kind: 'quarantine_spike',
    target: { kind: 'ontology' },
    config: { criticalThreshold: 5 },
  });
  const m1 = await fixedClockHealth.evaluateCheck(env.access, env.model, { checkId: monoCheck.id });
  const m2 = await fixedClockHealth.evaluateCheck(env.access, env.model, { checkId: monoCheck.id });
  const m3 = await fixedClockHealth.evaluateCheck(env.access, env.model, { checkId: monoCheck.id });
  assert.equal(m1.evaluatedAt, '2026-12-13T19:35:00.716Z');
  assert.equal(m2.evaluatedAt, '2026-12-13T19:35:00.717Z');
  assert.equal(m3.evaluatedAt, '2026-12-13T19:35:00.718Z');
  const monoMetrics = await fixedClockHealth.readMetrics(env.access, env.model, {
    checkId: monoCheck.id,
    metric: 'status_code',
  });
  assert.deepEqual(
    monoMetrics.points!.map(p => p.ts),
    ['2026-12-13T19:35:00.716Z', '2026-12-13T19:35:00.717Z', '2026-12-13T19:35:00.718Z'],
  );
});

test('11. Regression (Medium): Eliminate 200-row build history truncation — preserve lastSuccessAt, exact consecutiveFailures, and oldest stuck running build', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const { pipeline, connectionName } = await createSamplePipeline(env, 'high-volume-pipe', 'id,name\n1,RowA\n');
  const snap = await env.snapshots.capture(env.access, env.model, { connectionName });

  const check = await health.registerCheck(env.access, env.model, {
    name: 'high-volume-freshness',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: {
      maxStalenessSeconds: 3600,
      stuckBuildTimeoutSeconds: 3600,
      maxConsecutiveFailures: 250,
    },
    cooldownSeconds: 300,
  });

  const tEval = new Date('2026-12-14T12:00:00.000Z');
  const successStartedAt = new Date(tEval.getTime() - 120_000);
  const successFinishedAt = new Date(tEval.getTime() - 60_000); // 60s old <= 3600s maxStalenessSeconds
  const succeededBuildId = randomUUID();

  // 1 fresh succeeded build
  await env.db.query(
    `INSERT INTO ${env.db.schema}.pipeline_builds (
       id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state,
       input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows,
       expectation_report, index_tx_ids, output_classification, started_by, started_at, finished_at
     ) VALUES ($1,$2,$3,$4,$5,$6,'full','succeeded',1,0,0,0,1,'[]'::jsonb,'{}'::uuid[],$7,$8,$9::timestamptz,$10::timestamptz)`,
    [
      succeededBuildId,
      testPrincipal.owner,
      healthOntology.id,
      env.model.release,
      pipeline.id,
      [snap.id],
      JSON.stringify({ sensitivity: 'INTERNAL', compartments: [] }),
      testPrincipal.owner,
      successStartedAt.toISOString(),
      successFinishedAt.toISOString(),
    ],
  );

  // Bulk-insert 200 failed builds AFTER the fresh succeeded build
  const insertFailedBatch = async (count: number, startOffsetMs: number) => {
    await env.db.query(
      `INSERT INTO ${env.db.schema}.pipeline_builds (
         id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state,
         input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows,
         expectation_report, index_tx_ids, output_classification, started_by, started_at, finished_at
       )
       SELECT
         gen_random_uuid(),
         $1, $2, $3, $4, $5::uuid[], 'incremental', 'failed',
         0, 0, 0, 0, 0,
         '[]'::jsonb, '{}'::uuid[], $6::jsonb, $1,
         $7::timestamptz + (g * interval '10 milliseconds'),
         $7::timestamptz + (g * interval '10 milliseconds') + interval '5 milliseconds'
       FROM generate_series(1, $8::int) AS g`,
      [
        testPrincipal.owner,
        healthOntology.id,
        env.model.release,
        pipeline.id,
        [snap.id],
        JSON.stringify({ sensitivity: 'INTERNAL', compartments: [] }),
        new Date(successFinishedAt.getTime() + startOffsetMs).toISOString(),
        count,
      ],
    );
  };

  await insertFailedBatch(200, 1_000);

  // Expected: lastSuccessAt preserved (non-null), consecutiveFailures === 200 (< 250), status === 'warning' (NOT critical / NEVER_SYNCED)!
  const eval200 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: tEval });
  assert.equal(eval200.status, 'warning');
  assert.equal(eval200.statusCode, 1);
  assert.equal(eval200.reasonCode, 'LAST_BUILD_FAILED');
  assert.equal(eval200.measuredValue, 200);
  assert.equal(eval200.threshold, 250);
  assert.equal(eval200.details.lastSuccessAt, successFinishedAt.toISOString());
  assert.equal(eval200.details.latestSucceededBuildId, succeededBuildId);
  assert.equal(eval200.details.consecutiveFailures, 200);
  assert.equal(eval200.details.stalenessSeconds, 60);

  // Add 50 more failed builds (250 total == maxConsecutiveFailures) -> escalates cleanly to critical while preserving lastSuccessAt!
  await insertFailedBatch(50, 10_000);
  const eval250 = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: check.id },
    { now: new Date(tEval.getTime() + 1_000) },
  );
  assert.equal(eval250.status, 'critical');
  assert.equal(eval250.statusCode, 2);
  assert.equal(eval250.reasonCode, 'LAST_BUILD_FAILED');
  assert.equal(eval250.measuredValue, 250);
  assert.equal(eval250.threshold, 250);
  assert.equal(eval250.details.lastSuccessAt, successFinishedAt.toISOString());
  assert.equal(eval250.details.consecutiveFailures, 250);

  // Round-2 Fix #4: Add 70 more failed builds (320 total real consecutive failures > threshold 250) ->
  // MUST report exact 320 (NO 251 cap distortion!) in measuredValue, details, message, and TimeSeries!
  await insertFailedBatch(70, 15_000);
  const eval320 = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: check.id },
    { now: new Date(tEval.getTime() + 1_500) },
  );
  assert.equal(eval320.status, 'critical');
  assert.equal(eval320.statusCode, 2);
  assert.equal(eval320.reasonCode, 'LAST_BUILD_FAILED');
  assert.equal(eval320.measuredValue, 320);
  assert.equal(eval320.threshold, 250);
  assert.equal(eval320.details.consecutiveFailures, 320);
  assert.equal(eval320.details.lastSuccessAt, successFinishedAt.toISOString());
  assert.ok(eval320.message.includes('320'));
  const tsFailures320 = await health.readMetrics(env.access, env.model, {
    checkId: check.id,
    metric: 'consecutive_failures',
  });
  assert.equal(tsFailures320.points?.at(-1)?.value, 320);

  // Verify earliest still-running build older than 320+ failed builds is still detected as STUCK_BUILD!
  const stuckBuildId = randomUUID();
  const stuckStartedAt = new Date(tEval.getTime() - 5_000_000); // 5000s > 3600s timeout
  await env.db.query(
    `INSERT INTO ${env.db.schema}.pipeline_builds (
       id, owner, ontology, release, pipeline_id, input_snapshot_ids, mode, state,
       input_rows, dropped_rows, merged_rows, quarantined_rows, emitted_rows,
       expectation_report, index_tx_ids, output_classification, started_by, started_at, finished_at
     ) VALUES ($1,$2,$3,$4,$5,$6,'incremental','running',0,0,0,0,0,'[]'::jsonb,'{}'::uuid[],$7,$8,$9::timestamptz,NULL)`,
    [
      stuckBuildId,
      testPrincipal.owner,
      healthOntology.id,
      env.model.release,
      pipeline.id,
      [snap.id],
      JSON.stringify({ sensitivity: 'INTERNAL', compartments: [] }),
      testPrincipal.owner,
      stuckStartedAt.toISOString(),
    ],
  );
  const evalStuck = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: check.id },
    { now: new Date(tEval.getTime() + 2_000) },
  );
  assert.equal(evalStuck.status, 'critical');
  assert.equal(evalStuck.reasonCode, 'STUCK_BUILD');
  assert.equal(evalStuck.details.runningBuildId, stuckBuildId);
  assert.equal(evalStuck.details.lastSuccessAt, successFinishedAt.toISOString());

  // Also verify upper-bound maxConsecutiveFailures = 1000 works without truncation!
  await env.db.query(`DELETE FROM ${env.db.schema}.pipeline_builds WHERE id = $1`, [stuckBuildId]);
  const check1000 = await health.registerCheck(env.access, env.model, {
    name: 'high-volume-freshness-1000',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { maxStalenessSeconds: 3600, maxConsecutiveFailures: 1000 },
  });
  await insertFailedBatch(679, 25_000); // 320 + 679 = 999 failed builds after fresh success
  const eval999 = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: check1000.id },
    { now: new Date(tEval.getTime() + 3_000) },
  );
  assert.equal(eval999.status, 'warning');
  assert.equal(eval999.measuredValue, 999);
  assert.equal(eval999.details.lastSuccessAt, successFinishedAt.toISOString());
});

test('12. Trusted delivery authority (403), mandatory delivery proof (422) & bound deliveryId (409), external failure states, and offline RLS sweep', async t => {
  const env = await setupEnv();
  t.after(env.close);
  await installOwnerIsolation(env.db);

  const roleName = 'dh_egress_' + randomUUID().replaceAll('-', '').slice(0, 12);
  await env.db.query(`CREATE ROLE ${roleName} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS`);
  await env.db.query(`GRANT USAGE ON SCHEMA ${env.db.schema} TO ${roleName}`);
  await env.db.query(`GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${env.db.schema} TO ${roleName}`);
  await env.db.query(`GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${env.db.schema} TO ${roleName}`);
  const roleUrl = new URL(env.url);
  roleUrl.username = roleName;
  roleUrl.password = 'synthetic-only';
  const rlsDb = new Database(roleUrl.toString(), env.schema, undefined, undefined, true);
  t.after(async () => {
    await rlsDb.close();
    await env.db.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${env.db.schema} FROM ${roleName}`).catch(() => {});
    await env.db.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${env.db.schema} FROM ${roleName}`).catch(() => {});
    await env.db.query(`REVOKE USAGE ON SCHEMA ${env.db.schema} FROM ${roleName}`).catch(() => {});
    await env.db.query(`DROP ROLE IF EXISTS ${roleName}`).catch(() => {});
  });

  const healthRls = new DataHealthEngine(rlsDb);
  const accessA = await Access.load(rlsDb, testPrincipal);
  const accessB = await Access.load(rlsDb, secondPrincipal);
  const deliveryPrincipalA = {
    ...testPrincipal,
    scopes: [...testPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  };
  const deliveryPrincipalB = {
    ...secondPrincipal,
    scopes: [...secondPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  };
  const deliveryAccessA = await Access.load(rlsDb, deliveryPrincipalA);
  const deliveryAccessB = await Access.load(rlsDb, deliveryPrincipalB);
  const modelRls = await new Metadata(rlsDb, healthOntology.id).active();

  // Verify service-level gate: httpOnly + requires dedicated `data_health:delivery:write` scope!
  const services = ontologyServices(
    rlsDb,
    new Metadata(rlsDb, healthOntology.id),
    env.capabilities,
    env.capabilities.functions,
    env.capabilities.effects,
    env.capabilities.actions,
    healthOntology.id,
  );
  const deliverySvc = services.get('record_data_health_alert_delivery')!;
  assert.equal(deliverySvc.httpOnly, true);

  // A. Local in-app-only check (no egressTarget): `delivered` ONLY for local inbox persistence.
  const localCheck = await healthRls.registerCheck(accessA, modelRls, {
    name: 'local-inbox-only-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
  });
  assert.equal(localCheck.egressTarget, null);
  const evalLocal = await healthRls.evaluateCheck(accessA, modelRls, { checkId: localCheck.id });
  assert.equal(evalLocal.alert.action, 'emitted');
  assert.equal(evalLocal.alert.egressTarget, null);
  assert.equal(evalLocal.alert.deliveryState, 'delivered');
  assert.equal(
    evalLocal.alert.deliveryId,
    dataHealthDeliveryId(testPrincipal.owner, healthOntology.id, localCheck.id, evalLocal.alert.dedupKey!, 1),
  );
  // External delivery outcome recording is rejected for local-inbox-only alerts even by trusted delivery authority.
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, {
        alertId: evalLocal.alert.alertId!,
        deliveryId: evalLocal.alert.deliveryId!,
        attemptId: 'att-local-1',
        outcome: 'accepted',
        httpStatus: 200,
        receiptId: 'rcpt-local',
      }),
    Conflict,
  );

  // B. External egress check (reserved for F3) evaluated while ZERO LISTEN listener is connected!
  const externalCheck = await healthRls.registerCheck(accessA, modelRls, {
    name: 'feishu-egress-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:ops-webhook',
  });
  assert.equal(externalCheck.egressTarget, 'feishu:ops-webhook');

  const tEmit = new Date('2026-12-14T14:00:00.250Z');
  const evalExt = await healthRls.evaluateCheck(accessA, modelRls, { checkId: externalCheck.id }, { now: tEmit });
  assert.equal(evalExt.alert.action, 'emitted');
  assert.equal(evalExt.alert.egressTarget, 'feishu:ops-webhook');
  assert.equal(evalExt.alert.deliveryState, 'pending');
  const expectedDeliveryId = dataHealthDeliveryId(
    testPrincipal.owner,
    healthOntology.id,
    externalCheck.id,
    evalExt.alert.dedupKey!,
    1,
  );
  assert.equal(evalExt.alert.deliveryId, expectedDeliveryId);

  // Offline catch-up proof: ZERO PG LISTEN client was connected when NOTIFY fired.
  // A subsequent RLS-scoped startup/periodic sweep MUST pick up the persisted `pending` backlog cleanly!
  const sweptA = await healthRls.sweepPendingAlerts(accessA, modelRls, {
    egressTarget: 'feishu:ops-webhook',
  });
  assert.equal(sweptA.length, 1);
  assert.equal(sweptA[0]!.id, evalExt.alert.alertId);
  assert.equal(sweptA[0]!.deliveryId, expectedDeliveryId);
  assert.equal(sweptA[0]!.deliveryState, 'pending');
  assert.equal(sweptA[0]!.deliveryAttemptCount, 0);
  assert.equal(sweptA[0]!.deliverySemantics, DATA_HEALTH_DELIVERY_SEMANTICS);
  assert.equal(sweptA[0]!.deliveredAt, null);

  // Tenant B sweep MUST see zero rows of Tenant A under RLS!
  const sweptB = await healthRls.sweepPendingAlerts(accessB, modelRls, {
    states: ['pending', 'delivery_unknown', 'rejected'],
  });
  assert.equal(sweptB.length, 0);

  // B2. Security gate (403): ordinary business write operator MUST be rejected (service AND engine) and alert MUST stay `pending`!
  await assert.rejects(
    () => deliverySvc.invoke(testPrincipal, { alertId: evalExt.alert.alertId!, outcome: 'accepted' }),
    PermissionDenied,
  );
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(accessA, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: expectedDeliveryId,
        attemptId: 'att-unauthorized',
        outcome: 'accepted',
        httpStatus: 200,
        businessCode: 0,
        receiptId: 'om_fake',
      }),
    PermissionDenied,
  );
  assert.equal((await healthRls.sweepPendingAlerts(accessA, modelRls, { checkId: externalCheck.id })).length, 1);

  // B3. Mandatory proof validation (422) & bound deliveryId (409) for trusted delivery authority!
  // Bare `{ alertId, outcome: 'accepted' }` -> 422 DataHealthDeliveryProofError, alert stays `pending`!
  await assert.rejects(
    () => healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, { alertId: evalExt.alert.alertId!, outcome: 'accepted' }),
    DataHealthDeliveryProofError,
  );
  // Missing attemptId -> 422
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: expectedDeliveryId,
        outcome: 'accepted',
        httpStatus: 200,
        businessCode: 0,
        receiptId: 'om_missing_attempt',
      }),
    DataHealthDeliveryProofError,
  );
  // Missing httpStatus -> 422
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: expectedDeliveryId,
        attemptId: 'att-no-http',
        outcome: 'accepted',
        businessCode: 0,
        receiptId: 'om_missing_http',
      }),
    DataHealthDeliveryProofError,
  );
  // Missing provider receipt -> 422
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: expectedDeliveryId,
        attemptId: 'att-no-receipt',
        outcome: 'accepted',
        httpStatus: 200,
        businessCode: 0,
      }),
    DataHealthDeliveryProofError,
  );
  // Missing explicit businessCode === 0 on structured Feishu sink -> 422
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: expectedDeliveryId,
        attemptId: 'att-no-bizcode',
        outcome: 'accepted',
        httpStatus: 200,
        receiptId: 'om_no_bizcode',
      }),
    DataHealthDeliveryProofError,
  );
  // Wrong deliveryId -> 409 Conflict!
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: 'dh_del_00000000000000000000000000000000',
        attemptId: 'att-wrong-delivery-id',
        outcome: 'accepted',
        httpStatus: 200,
        businessCode: 0,
        receiptId: 'om_wrong_id',
      }),
    Conflict,
  );
  // Confirm ZERO state mutation after all rejected calls: alert is STILL `pending` with 0 attempts!
  const stillPending = await healthRls.sweepPendingAlerts(accessA, modelRls, { checkId: externalCheck.id });
  assert.equal(stillPending.length, 1);
  assert.equal(stillPending[0]!.deliveryState, 'pending');
  assert.equal(stillPending[0]!.deliveryAttemptCount, 0);

  // C. Attempt 1: HTTP 200 with explicit business rejection (e.g., Feishu code !== 0) is NEVER `delivered`!
  const attempt1 = await healthRls.recordAlertDeliveryOutcome(
    deliveryAccessA,
    modelRls,
    {
      alertId: evalExt.alert.alertId!,
      deliveryId: expectedDeliveryId,
      attemptId: 'att-1',
      outcome: 'accepted', // even if transport layer saw HTTP 200, non-zero businessCode forces `rejected`!
      httpStatus: 200,
      businessCode: 19024,
      error: 'Feishu webhook business error: Key Words Not Found',
    },
    { now: new Date('2026-12-14T14:00:01.100Z') },
  );
  assert.equal(attempt1.deliveryState, 'rejected');
  assert.equal(attempt1.deliveredAt, null);
  assert.equal(attempt1.deliveryAttemptCount, 1);
  assert.equal(attempt1.lastDeliveryAttemptId, 'att-1');
  assert.equal(attempt1.deliveryHttpStatus, 200);
  assert.equal(attempt1.deliveryBusinessCode, '19024');
  assert.equal(attempt1.deliveryId, expectedDeliveryId);

  // D. Attempt 2: Post-accept disconnect / lost receipt stays in reconcilable `delivery_unknown`!
  const attempt2 = await healthRls.recordAlertDeliveryOutcome(
    deliveryAccessA,
    modelRls,
    {
      alertId: evalExt.alert.alertId!,
      deliveryId: expectedDeliveryId,
      attemptId: 'att-2',
      outcome: 'disconnect_after_send',
      error: 'Socket closed before response receipt',
    },
    { now: new Date('2026-12-14T14:00:02.200Z') },
  );
  assert.equal(attempt2.deliveryState, 'delivery_unknown');
  assert.equal(attempt2.deliveredAt, null);
  assert.equal(attempt2.deliveryAttemptCount, 2);
  assert.equal(attempt2.lastDeliveryAttemptId, 'att-2');
  assert.equal(attempt2.deliveryId, expectedDeliveryId);

  // `delivery_unknown` remains queryable for reconciliation sweeps!
  const reconcileSweep = await healthRls.sweepPendingAlerts(accessA, modelRls, {
    states: ['pending', 'delivery_unknown'],
  });
  assert.equal(reconcileSweep.length, 1);
  assert.equal(reconcileSweep[0]!.id, evalExt.alert.alertId);
  assert.equal(reconcileSweep[0]!.deliveryState, 'delivery_unknown');

  // E. Attempt 3: HTTP 200 with unconfirmed receipt (`receiptConfirmed: false`) ALSO stays `delivery_unknown`!
  const attempt3 = await healthRls.recordAlertDeliveryOutcome(
    deliveryAccessA,
    modelRls,
    {
      alertId: evalExt.alert.alertId!,
      deliveryId: expectedDeliveryId,
      attemptId: 'att-3',
      outcome: 'accepted',
      httpStatus: 200,
      receiptConfirmed: false,
    },
    { now: new Date('2026-12-14T14:00:03.300Z') },
  );
  assert.equal(attempt3.deliveryState, 'delivery_unknown');
  assert.equal(attempt3.deliveredAt, null);
  assert.equal(attempt3.deliveryAttemptCount, 3);
  assert.equal(attempt3.lastDeliveryAttemptId, 'att-3');
  assert.equal(attempt3.deliveryId, expectedDeliveryId);

  // F. Attempt 4: Verified external receipt (`deliveryId`, `attemptId`, `httpStatus: 200`, `businessCode: 0`, `receiptId`) -> `delivered`!
  const attempt4 = await healthRls.recordAlertDeliveryOutcome(
    deliveryAccessA,
    modelRls,
    {
      alertId: evalExt.alert.alertId!,
      deliveryId: expectedDeliveryId,
      attemptId: 'att-4',
      outcome: 'accepted',
      httpStatus: 200,
      businessCode: 0,
      receiptId: 'om_feishu_receipt_004',
      receiptConfirmed: true,
    },
    { now: new Date('2026-12-14T14:00:04.400Z') },
  );
  assert.equal(attempt4.deliveryState, 'delivered');
  assert.equal(attempt4.deliveredAt, '2026-12-14T14:00:04.400Z');
  assert.equal(attempt4.deliveryAttemptCount, 4);
  assert.equal(attempt4.lastDeliveryAttemptId, 'att-4');
  assert.equal(attempt4.deliveryReceiptId, 'om_feishu_receipt_004');
  assert.equal(attempt4.deliveryId, expectedDeliveryId);
  assert.equal(attempt4.deliverySemantics, 'at_least_once');

  // Pending/unknown backlog is now drained!
  assert.equal(
    (await healthRls.sweepPendingAlerts(accessA, modelRls, { states: ['pending', 'delivery_unknown'] })).length,
    0,
  );
  // Finalized `delivered` alert cannot be overwritten or regressed.
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessA, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: expectedDeliveryId,
        attemptId: 'att-5',
        outcome: 'transport_rejected',
        httpStatus: 500,
      }),
    Conflict,
  );
  // Cross-tenant trusted delivery recording is blocked by RLS.
  await assert.rejects(
    () =>
      healthRls.recordAlertDeliveryOutcome(deliveryAccessB, modelRls, {
        alertId: evalExt.alert.alertId!,
        deliveryId: expectedDeliveryId,
        attemptId: 'att-cross-tenant',
        outcome: 'accepted',
        httpStatus: 200,
        businessCode: 0,
        receiptId: 'om_cross_tenant',
      }),
    NotFound,
  );
});

test('13. Upgrade GRANT SELECT parity matches releases read-only role under FORCE ROW LEVEL SECURITY with zero write privileges and zero cross-tenant leaks', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const s = env.db.schema;

  await installOwnerIsolation(env.db);
  // Enable FORCE ROW LEVEL SECURITY on peer tables to verify online upgrade propagates FORCE RLS too.
  await env.db.query(`ALTER TABLE ${s}.objects FORCE ROW LEVEL SECURITY`);
  await env.db.query(`ALTER TABLE ${s}.pipeline_definitions FORCE ROW LEVEL SECURITY`);

  const suffix = randomUUID().replaceAll('-', '').slice(0, 10);
  const appRole = `dh_app_${suffix}`;
  const roRole = `dh_ro_${suffix}`;
  await env.db.query(`
    CREATE ROLE ${appRole} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
    CREATE ROLE ${roRole} LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
    GRANT USAGE ON SCHEMA ${s} TO ${appRole}, ${roRole};
    GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${s} TO ${appRole};
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${s} TO ${appRole};
    GRANT SELECT ON TABLE ${s}.releases TO ${roRole};
  `);

  const makeClient = async (role: string) => {
    const u = new URL(env.url);
    u.username = role;
    u.password = 'synthetic-only';
    const c = new pg.Client({ connectionString: u.toString() });
    await c.connect();
    return c;
  };
  const appDbUrl = new URL(env.url);
  appDbUrl.username = appRole;
  appDbUrl.password = 'synthetic-only';
  const appDb = new Database(appDbUrl.toString(), env.schema, undefined, undefined, true);
  const roClient = await makeClient(roRole);

  t.after(async () => {
    await roClient.end().catch(() => {});
    await appDb.close().catch(() => {});
    for (const r of [appRole, roRole]) {
      await env.db.query(`REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA ${s} FROM ${r}`).catch(() => {});
      await env.db.query(`REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA ${s} FROM ${r}`).catch(() => {});
      await env.db.query(`REVOKE USAGE ON SCHEMA ${s} FROM ${r}`).catch(() => {});
      await env.db.query(`DROP ROLE IF EXISTS ${r}`).catch(() => {});
    }
  });

  // Simulate pre-step DB and apply online upgrade step `0.20.2-native-data-health`.
  await env.db.query(`DROP TABLE IF EXISTS ${s}.data_health_delivery_attempts CASCADE`);
  await env.db.query(`DROP TABLE IF EXISTS ${s}.data_health_alerts CASCADE`);
  await env.db.query(`DROP TABLE IF EXISTS ${s}.data_health_evaluations CASCADE`);
  await env.db.query(`DROP TABLE IF EXISTS ${s}.data_health_checks CASCADE`);
  await env.db.query(`DELETE FROM ${s}.schema_migrations WHERE id = '0.20.2-native-data-health'`);

  const up = await upgradePublicationStorage(env.db, { mode: 'online' });
  assert.ok(up.applied.includes('0.20.2-native-data-health'));
  await assertOwnerIsolation(appDb);

  // Verify RLS + FORCE RLS + exact privilege parity on all 4 Data Health tables (including data_health_delivery_attempts)!
  assert.ok(DATA_HEALTH_TABLES.includes('data_health_delivery_attempts'));
  for (const tbl of DATA_HEALTH_TABLES) {
    const meta = (
      await env.db.query<{
        relrowsecurity: boolean;
        relforcerowsecurity: boolean;
        app_crud: boolean;
        ro_select: boolean;
        ro_insert: boolean;
        ro_update: boolean;
        ro_delete: boolean;
      }>(
        `SELECT c.relrowsecurity,
                c.relforcerowsecurity,
                (has_table_privilege($2, c.oid, 'SELECT')
                 AND has_table_privilege($2, c.oid, 'INSERT')
                 AND has_table_privilege($2, c.oid, 'UPDATE')
                 AND has_table_privilege($2, c.oid, 'DELETE')) AS app_crud,
                has_table_privilege($3, c.oid, 'SELECT') AS ro_select,
                has_table_privilege($3, c.oid, 'INSERT') AS ro_insert,
                has_table_privilege($3, c.oid, 'UPDATE') AS ro_update,
                has_table_privilege($3, c.oid, 'DELETE') AS ro_delete
           FROM pg_class c
          WHERE c.oid = to_regclass($1)`,
        [`${s}.${tbl}`, appRole, roRole],
      )
    ).rows[0]!;
    assert.equal(meta.relrowsecurity, true, `${tbl} must have RLS enabled`);
    assert.equal(meta.relforcerowsecurity, true, `${tbl} must propagate FORCE ROW LEVEL SECURITY`);
    assert.equal(meta.app_crud, true, `${appRole} must receive CRUD on ${tbl}`);
    assert.equal(meta.ro_select, true, `${roRole} must match releases SELECT parity on ${tbl}`);
    assert.equal(meta.ro_insert, false, `${roRole} must have ZERO INSERT privilege on ${tbl}`);
    assert.equal(meta.ro_update, false, `${roRole} must have ZERO UPDATE privilege on ${tbl}`);
    assert.equal(meta.ro_delete, false, `${roRole} must have ZERO DELETE privilege on ${tbl}`);
  }

  // Seed data for both Tenant A and Tenant B via appDb (non-owner runtime role), including delivery attempts!
  const healthApp = new DataHealthEngine(appDb);
  const accessA = await Access.load(appDb, testPrincipal);
  const accessB = await Access.load(appDb, secondPrincipal);
  const deliveryAccessA = await Access.load(appDb, {
    ...testPrincipal,
    scopes: [...testPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  });
  const deliveryAccessB = await Access.load(appDb, {
    ...secondPrincipal,
    scopes: [...secondPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  });
  const modelApp = await new Metadata(appDb, healthOntology.id).active();

  const checkA = await healthApp.registerCheck(accessA, modelApp, {
    name: 'ro-parity-tenant-a',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:ro-a',
  });
  const evalA = await healthApp.evaluateCheck(accessA, modelApp, { checkId: checkA.id });
  await healthApp.recordAlertDeliveryOutcome(deliveryAccessA, modelApp, {
    alertId: evalA.alert.alertId!,
    deliveryId: evalA.alert.deliveryId!,
    attemptId: 'ro-att-a',
    outcome: 'accepted',
    httpStatus: 200,
    businessCode: 0,
    receiptId: 'om_ro_a',
  });

  const checkB = await healthApp.registerCheck(accessB, modelApp, {
    name: 'ro-parity-tenant-b',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:ro-b',
  });
  const evalB = await healthApp.evaluateCheck(accessB, modelApp, { checkId: checkB.id });
  await healthApp.recordAlertDeliveryOutcome(deliveryAccessB, modelApp, {
    alertId: evalB.alert.alertId!,
    deliveryId: evalB.alert.deliveryId!,
    attemptId: 'ro-att-b',
    outcome: 'accepted',
    httpStatus: 200,
    businessCode: 0,
    receiptId: 'om_ro_b',
  });

  // 1. Read-only role MUST fail closed with 42501 on ANY write attempt across all 4 tables.
  await assert.rejects(
    () =>
      roClient.query(
        `INSERT INTO ${s}.data_health_checks (id, owner, ontology, name, kind, target, config, created_by)
         VALUES ($1,$2,$3,'evil','freshness','{}'::jsonb,'{}'::jsonb,$2)`,
        [randomUUID(), testPrincipal.owner, healthOntology.id],
      ),
    (err: { code?: string }) => err.code === '42501',
  );
  await assert.rejects(
    () => roClient.query(`UPDATE ${s}.data_health_evaluations SET message = 'tampered'`),
    (err: { code?: string }) => err.code === '42501',
  );
  await assert.rejects(
    () => roClient.query(`DELETE FROM ${s}.data_health_alerts`),
    (err: { code?: string }) => err.code === '42501',
  );
  await assert.rejects(
    () => roClient.query(`DELETE FROM ${s}.data_health_delivery_attempts`),
    (err: { code?: string }) => err.code === '42501',
  );

  // 2. Under forced RLS: unset eigos.owner sees 0 rows across all 3 tables (zero leak).
  for (const tbl of DATA_HEALTH_TABLES) {
    const res = await roClient.query<{ cnt: string }>(`SELECT count(*)::text AS cnt FROM ${s}.${tbl}`);
    assert.equal(Number(res.rows[0]!.cnt), 0, `${roRole} with unset eigos.owner must see 0 rows in ${tbl}`);
  }

  // 3. Under forced RLS: scoped to Tenant B sees ONLY Tenant B rows and ZERO Tenant A rows (zero cross-tenant leak).
  await roClient.query('BEGIN');
  try {
    await roClient.query(`SELECT set_config('eigos.owner', $1, true)`, [secondPrincipal.owner]);
    for (const tbl of DATA_HEALTH_TABLES) {
      const owners = (await roClient.query<{ owner: string }>(`SELECT DISTINCT owner FROM ${s}.${tbl}`)).rows.map(
        r => r.owner,
      );
      assert.deepEqual(owners, [secondPrincipal.owner], `${roRole} scoped to Tenant B must only see Tenant B in ${tbl}`);
    }
  } finally {
    await roClient.query('ROLLBACK');
  }

  // 4. Scoped to Tenant A sees ONLY Tenant A rows and ZERO Tenant B rows.
  await roClient.query('BEGIN');
  try {
    await roClient.query(`SELECT set_config('eigos.owner', $1, true)`, [testPrincipal.owner]);
    for (const tbl of DATA_HEALTH_TABLES) {
      const owners = (await roClient.query<{ owner: string }>(`SELECT DISTINCT owner FROM ${s}.${tbl}`)).rows.map(
        r => r.owner,
      );
      assert.deepEqual(owners, [testPrincipal.owner], `${roRole} scoped to Tenant A must only see Tenant A in ${tbl}`);
    }
  } finally {
    await roClient.query('ROLLBACK');
  }
});

test('14. Regression (Round 2 #2): delete_data_health_check returns 409 on unresolved pending/delivery_unknown alerts and preserves historical audit rows (check_id IS NULL) once settled', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const deliveryAccess = await Access.load(env.db, {
    ...testPrincipal,
    scopes: [...testPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  });

  const check = await health.registerCheck(env.access, env.model, {
    name: 'delete-guard-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:delete-guard',
  });

  const emitted = await health.evaluateCheck(env.access, env.model, { checkId: check.id });
  assert.equal(emitted.alert.action, 'emitted');
  assert.equal(emitted.alert.deliveryState, 'pending');
  const alertId = emitted.alert.alertId!;
  const deliveryId = emitted.alert.deliveryId!;

  // 1. Delete while `pending` -> MUST fail with 409 UnresolvedDataHealthDeliveriesError (`unresolved_data_health_deliveries`)!
  await assert.rejects(
    () => health.deleteCheck(env.access, env.model, { checkId: check.id }),
    err => err instanceof UnresolvedDataHealthDeliveriesError && err.reason === 'unresolved_data_health_deliveries',
  );
  // Both check AND pending alert MUST remain intact in sweep!
  assert.equal((await health.getCheck(env.access, env.model, { checkId: check.id })).id, check.id);
  const sweptPending = await health.sweepPendingAlerts(env.access, env.model, { checkId: check.id });
  assert.equal(sweptPending.length, 1);
  assert.equal(sweptPending[0]!.id, alertId);

  // 2. Transition alert to `delivery_unknown` -> delete MUST STILL fail with 409!
  const unknownRec = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
    alertId,
    deliveryId,
    attemptId: 'att-del-unknown',
    outcome: 'disconnect_after_send',
  });
  assert.equal(unknownRec.deliveryState, 'delivery_unknown');
  await assert.rejects(
    () => health.deleteCheck(env.access, env.model, { checkId: check.id }),
    err => err instanceof UnresolvedDataHealthDeliveriesError && err.reason === 'unresolved_data_health_deliveries',
  );
  const sweptUnknown = await health.sweepPendingAlerts(env.access, env.model, {
    checkId: check.id,
    states: ['pending', 'delivery_unknown'],
  });
  assert.equal(sweptUnknown.length, 1);
  assert.equal(sweptUnknown[0]!.deliveryState, 'delivery_unknown');

  // 3. Settle alert to `delivered` with full delivery proof -> now deleteCheck succeeds AND preserves historical alert audit row!
  const delivered = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
    alertId,
    deliveryId,
    attemptId: 'att-del-settled',
    outcome: 'delivered',
    httpStatus: 200,
    businessCode: 0,
    providerMessageId: 'om_feishu_settled_99',
  });
  assert.equal(delivered.deliveryState, 'delivered');
  assert.equal(delivered.deliveryReceiptId, 'om_feishu_settled_99');

  const delRes = await health.deleteCheck(env.access, env.model, { checkId: check.id });
  assert.deepEqual(delRes, { checkId: check.id, deleted: true });
  await assert.rejects(() => health.getCheck(env.access, env.model, { checkId: check.id }), NotFound);

  // Historical alert audit row MUST be preserved with `checkId === null` (`ON DELETE SET NULL`) and preserved `checkName`!
  const historicalAlerts = await health.listAlerts(env.access, env.model, {});
  const preserved = historicalAlerts.find(a => a.id === alertId);
  assert.ok(preserved, 'Settled alert audit row must be preserved after check deletion');
  assert.equal(preserved!.checkId, null);
  assert.equal(preserved!.evaluationId, null);
  assert.equal(preserved!.checkName, 'delete-guard-check');
  assert.equal(preserved!.deliveryId, deliveryId);
  assert.equal(preserved!.deliveryState, 'delivered');
  assert.equal(preserved!.deliveryReceiptId, 'om_feishu_settled_99');
});

test('15. Regression (Round 2 #3): Route-scoped cooldown emits immediately when switching local -> feishu:new and suppresses repeats on same route', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const { pipeline } = await createSamplePipeline(env, 'route-switch-pipe', 'id,name\n1,A\n');

  // 1. Register local in-app check with 3600s cooldown and emit initial critical NEVER_SYNCED alert
  const localCheck = await health.registerCheck(env.access, env.model, {
    name: 'route-switch-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 3600,
    egressTarget: null,
  });
  const t0 = new Date('2026-12-14T15:00:00.000Z');
  const evLocal = await health.evaluateCheck(env.access, env.model, { checkId: localCheck.id }, { now: t0 });
  assert.equal(evLocal.status, 'critical');
  assert.equal(evLocal.alert.action, 'emitted');
  assert.equal(evLocal.alert.egressTarget, null);
  assert.equal(evLocal.alert.deliveryState, 'delivered');
  assert.equal(evLocal.alert.dedupKey, dataHealthDedupKey(healthOntology.id, localCheck.id, 'critical', null));
  assert.equal((await health.sweepPendingAlerts(env.access, env.model, { checkId: localCheck.id })).length, 0);

  // 2. Exact `add route` scenario: switch the SAME check to `feishu:new` during the 3600s local cooldown!
  const routedCheck = await health.registerCheck(env.access, env.model, {
    name: 'route-switch-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 3600,
    egressTarget: 'feishu:new',
  });
  assert.equal(routedCheck.id, localCheck.id);
  assert.equal(routedCheck.egressTarget, 'feishu:new');

  // Re-evaluate only 10s later (well inside 3600s local cooldown) -> MUST emit into `feishu:new` pending sweep!
  const t1 = new Date(t0.getTime() + 10_000);
  const evAddedRoute = await health.evaluateCheck(env.access, env.model, { checkId: routedCheck.id }, { now: t1 });
  assert.equal(evAddedRoute.status, 'critical');
  assert.equal(evAddedRoute.alert.action, 'emitted');
  assert.equal(evAddedRoute.alert.egressTarget, 'feishu:new');
  assert.equal(evAddedRoute.alert.deliveryState, 'pending');
  assert.equal(
    evAddedRoute.alert.dedupKey,
    dataHealthDedupKey(healthOntology.id, routedCheck.id, 'critical', 'feishu:new'),
  );
  assert.notEqual(evAddedRoute.alert.dedupKey, evLocal.alert.dedupKey);
  assert.notEqual(evAddedRoute.alert.deliveryId, evLocal.alert.deliveryId);

  const sweepAfterAdd = await health.sweepPendingAlerts(env.access, env.model, { checkId: routedCheck.id });
  assert.equal(sweepAfterAdd.length, 1);
  assert.equal(sweepAfterAdd[0]!.egressTarget, 'feishu:new');
  assert.equal(sweepAfterAdd[0]!.deliveryState, 'pending');
  assert.equal(sweepAfterAdd[0]!.deliveryId, evAddedRoute.alert.deliveryId);

  // 3. Repeated evaluations on the SAME `feishu:new` target within 3600s MUST still honor cooldown (`suppressed`)!
  const evSameRoute1 = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: routedCheck.id },
    { now: new Date(t1.getTime() + 10_000) },
  );
  const evSameRoute2 = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: routedCheck.id },
    { now: new Date(t1.getTime() + 20_000) },
  );
  assert.equal(evSameRoute1.alert.action, 'suppressed');
  assert.equal(evSameRoute1.alert.suppressedCount, 1);
  assert.equal(evSameRoute2.alert.action, 'suppressed');
  assert.equal(evSameRoute2.alert.suppressedCount, 2);
  assert.equal((await health.sweepPendingAlerts(env.access, env.model, { checkId: routedCheck.id })).length, 1);

  // 4. Switching to ANOTHER external route (`feishu:escalation`) during 3600s cooldown ALSO emits promptly!
  await health.registerCheck(env.access, env.model, {
    name: 'route-switch-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 3600,
    egressTarget: 'feishu:escalation',
  });
  const evSecondRoute = await health.evaluateCheck(
    env.access,
    env.model,
    { checkId: routedCheck.id },
    { now: new Date(t1.getTime() + 30_000) },
  );
  assert.equal(evSecondRoute.alert.action, 'emitted');
  assert.equal(evSecondRoute.alert.egressTarget, 'feishu:escalation');
  assert.equal(evSecondRoute.alert.deliveryState, 'pending');
  const sweepEscalation = await health.sweepPendingAlerts(env.access, env.model, {
    checkId: routedCheck.id,
    egressTarget: 'feishu:escalation',
  });
  assert.equal(sweepEscalation.length, 1);
  assert.equal(sweepEscalation[0]!.deliveryId, evSecondRoute.alert.deliveryId);
});

test('16. Regression (Round 3 #1 & #2): Immutable per-(deliveryId, attemptId) ledger, idempotent replay, conflict rejection, per-attempt receipt binding, monotonic delivery_unknown, and closed-check delete boundary', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const deliveryAccess = await Access.load(env.db, {
    ...testPrincipal,
    scopes: [...testPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  });

  const check = await health.registerCheck(env.access, env.model, {
    name: 'attempt-ledger-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:ledger-ops',
  });
  const ev = await health.evaluateCheck(env.access, env.model, { checkId: check.id });
  const alertId = ev.alert.alertId!;
  const deliveryId = ev.alert.deliveryId!;

  // 1. Two concurrent identical rejections for attemptId = 'A' with receiptId = 'old-rejection' ->
  //    BOTH succeed, exactly ONE is replayed: true, attempt_count === 1!
  const payloadA = {
    alertId,
    deliveryId,
    attemptId: 'A',
    outcome: 'accepted' as const,
    httpStatus: 200,
    businessCode: 19024,
    receiptId: 'old-rejection',
  };
  const [par1, par2] = await Promise.all([
    health.recordAlertDeliveryOutcome(deliveryAccess, env.model, payloadA),
    health.recordAlertDeliveryOutcome(deliveryAccess, env.model, payloadA),
  ]);
  assert.equal(par1.deliveryState, 'rejected');
  assert.equal(par2.deliveryState, 'rejected');
  assert.equal(par1.deliveryAttemptCount, 1);
  assert.equal(par2.deliveryAttemptCount, 1);
  assert.deepEqual([par1.replayed, par2.replayed].sort(), [false, true]);
  assert.equal(par1.deliveryReceiptId, 'old-rejection');
  assert.equal(par2.deliveryReceiptId, 'old-rejection');

  // 2. Attempt 'B' (disconnect_after_send, NO receipt) ->
  //    deliveryState === 'delivery_unknown', attemptCount === 2, lastDeliveryAttemptId === 'B',
  //    and deliveryReceiptId === null (ZERO receipt mixing from 'A'!).
  const recB = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
    alertId,
    deliveryId,
    attemptId: 'B',
    outcome: 'disconnect_after_send',
  });
  assert.equal(recB.replayed, false);
  assert.equal(recB.deliveryState, 'delivery_unknown');
  assert.equal(recB.deliveryAttemptCount, 2);
  assert.equal(recB.lastDeliveryAttemptId, 'B');
  assert.equal(recB.deliveryReceiptId, null);

  // Verify attempt ledger preserves A's 'old-rejection' AND B's null receipt independently!
  const ledgerAfterB = await health.listAlertDeliveryAttempts(env.access, env.model, { alertId });
  assert.equal(ledgerAfterB.length, 2);
  assert.equal(ledgerAfterB[0]!.attemptId, 'A');
  assert.equal(ledgerAfterB[0]!.attemptSequence, 1);
  assert.equal(ledgerAfterB[0]!.receiptId, 'old-rejection');
  assert.equal(ledgerAfterB[1]!.attemptId, 'B');
  assert.equal(ledgerAfterB[1]!.attemptSequence, 2);
  assert.equal(ledgerAfterB[1]!.receiptId, null);

  // 3. Stale replay of attempt 'A' (rejected) AFTER 'B' (delivery_unknown) ->
  //    returns 200 with replayed: true, ZERO attempt_count bump, ZERO overwrite of B's delivery_unknown,
  //    and delete_data_health_check STILL fails closed with 409!
  const staleReplayA = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, payloadA);
  assert.equal(staleReplayA.replayed, true);
  assert.equal(staleReplayA.deliveryState, 'delivery_unknown');
  assert.equal(staleReplayA.lastDeliveryAttemptId, 'B');
  assert.equal(staleReplayA.deliveryAttemptCount, 2);
  assert.equal(staleReplayA.deliveryReceiptId, null);
  assert.equal(staleReplayA.attempt.attemptId, 'A');
  assert.equal(staleReplayA.attempt.receiptId, 'old-rejection');
  await assert.rejects(
    () => health.deleteCheck(env.access, env.model, { checkId: check.id }),
    err => err instanceof UnresolvedDataHealthDeliveriesError && err.reason === 'unresolved_data_health_deliveries',
  );

  // 4. Brand-new rejected attempt 'C' while alert is delivery_unknown ->
  //    monotonic unresolved protection keeps alert in delivery_unknown (delete STILL 409)!
  const recC = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
    alertId,
    deliveryId,
    attemptId: 'C',
    outcome: 'transport_rejected',
    httpStatus: 503,
  });
  assert.equal(recC.replayed, false);
  assert.equal(recC.deliveryState, 'delivery_unknown');
  assert.equal(recC.deliveryAttemptCount, 3);
  assert.equal(recC.lastDeliveryAttemptId, 'C');
  assert.equal(recC.deliveryReceiptId, null);
  assert.equal(recC.attempt.resultingDeliveryState, 'rejected');
  await assert.rejects(
    () => health.deleteCheck(env.access, env.model, { checkId: check.id }),
    err => err instanceof UnresolvedDataHealthDeliveriesError && err.reason === 'unresolved_data_health_deliveries',
  );

  // 5. Same attemptId 'A' with contradictory accepted payload -> MUST fail closed with 409 delivery_attempt_conflict!
  await assert.rejects(
    () =>
      health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
        alertId,
        deliveryId,
        attemptId: 'A',
        outcome: 'accepted',
        httpStatus: 200,
        businessCode: 0,
        receiptId: 'om_contradictory_a',
      }),
    err => err instanceof DataHealthDeliveryConflictError && err.reason === 'delivery_attempt_conflict',
  );

  // 6. Winning attempt 'D' -> transitions to delivered; exact replay of 'D' returns 200 replayed: true (NOT 409!);
  //    brand-new attempt 'E' rejects with 409 alert_already_delivered!
  const payloadD = {
    alertId,
    deliveryId,
    attemptId: 'D',
    outcome: 'accepted' as const,
    httpStatus: 200,
    businessCode: 0,
    receiptId: 'om_feishu_win_d',
  };
  const winD = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, payloadD);
  assert.equal(winD.replayed, false);
  assert.equal(winD.deliveryState, 'delivered');
  assert.equal(winD.deliveryAttemptCount, 4);
  assert.equal(winD.deliveryReceiptId, 'om_feishu_win_d');

  const replayD = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, payloadD);
  assert.equal(replayD.replayed, true);
  assert.equal(replayD.deliveryState, 'delivered');
  assert.equal(replayD.deliveryAttemptCount, 4);
  assert.equal(replayD.deliveryReceiptId, 'om_feishu_win_d');

  await assert.rejects(
    () =>
      health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
        alertId,
        deliveryId,
        attemptId: 'E',
        outcome: 'transport_rejected',
        httpStatus: 500,
      }),
    err => err instanceof DataHealthDeliveryConflictError && err.reason === 'alert_already_delivered',
  );

  // 7. Deleted-check closed-alert boundary: after deleting a check whose alert is `rejected`,
  //    a brand-new `disconnect_after_send` attempt MUST fail with 409 `check_deleted_alert_closed`
  //    (zero orphaned `delivery_unknown` rows), while exact replay of recorded attempt still succeeds!
  const check2 = await health.registerCheck(env.access, env.model, {
    name: 'deleted-check-closed-alert',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:closed-check',
  });
  const ev2 = await health.evaluateCheck(env.access, env.model, { checkId: check2.id });
  const payloadR1 = {
    alertId: ev2.alert.alertId!,
    deliveryId: ev2.alert.deliveryId!,
    attemptId: 'R1',
    outcome: 'business_rejected' as const,
    httpStatus: 200,
    businessCode: 19024,
  };
  const rej2 = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, payloadR1);
  assert.equal(rej2.deliveryState, 'rejected');

  await health.deleteCheck(env.access, env.model, { checkId: check2.id });

  // Exact replay of R1 still returns 200 replayed: true cleanly!
  const replayR1 = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, payloadR1);
  assert.equal(replayR1.replayed, true);
  assert.equal(replayR1.checkId, null);
  assert.equal(replayR1.deliveryState, 'rejected');

  // Brand-new attempt R2 (disconnect_after_send) MUST reject with 409 check_deleted_alert_closed!
  await assert.rejects(
    () =>
      health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
        alertId: ev2.alert.alertId!,
        deliveryId: ev2.alert.deliveryId!,
        attemptId: 'R2',
        outcome: 'disconnect_after_send',
      }),
    err => err instanceof DataHealthDeliveryConflictError && err.reason === 'check_deleted_alert_closed',
  );
  const sweptOrphans = await health.sweepPendingAlerts(env.access, env.model, {
    states: ['pending', 'delivery_unknown'],
    egressTarget: 'feishu:closed-check',
  });
  assert.equal(sweptOrphans.length, 0);
});

test('17. Regression (Round 3 #3): Structured sinks (feishu:*) strictly require numeric businessCode === 0 and reject "OK"/"ok"/"0"/null/undefined with 422 INVALID_DELIVERY_PROOF', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const deliveryAccess = await Access.load(env.db, {
    ...testPrincipal,
    scopes: [...testPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  });

  const feishuCheck = await health.registerCheck(env.access, env.model, {
    name: 'strict-feishu-zero',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:test',
  });
  const evFeishu = await health.evaluateCheck(env.access, env.model, { checkId: feishuCheck.id });
  const alertId = evFeishu.alert.alertId!;
  const deliveryId = evFeishu.alert.deliveryId!;

  // All non-numeric / string / null / missing businessCode proofs MUST fail closed with 422 INVALID_DELIVERY_PROOF!
  for (const [idx, badCode] of ['OK', 'ok', '0', '', null, undefined].entries()) {
    await assert.rejects(
      () =>
        health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
          alertId,
          deliveryId,
          attemptId: `bad-code-${idx}`,
          outcome: 'accepted',
          httpStatus: 200,
          ...(badCode !== undefined ? { businessCode: badCode } : {}),
          receiptId: `om_bad_${idx}`,
        }),
      err => err instanceof DataHealthDeliveryProofError && err.reason === 'INVALID_DELIVERY_PROOF',
      `Structured sink feishu:test must reject businessCode=${JSON.stringify(badCode)} with 422`,
    );
  }
  // Alert MUST remain untouched in pending sweep with 0 attempts!
  const stillPending = await health.sweepPendingAlerts(env.access, env.model, { checkId: feishuCheck.id });
  assert.equal(stillPending.length, 1);
  assert.equal(stillPending[0]!.deliveryState, 'pending');
  assert.equal(stillPending[0]!.deliveryAttemptCount, 0);
  assert.equal((await health.listAlertDeliveryAttempts(env.access, env.model, { alertId })).length, 0);

  // Explicit numeric 19024 still records `rejected` cleanly.
  const numRej = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
    alertId,
    deliveryId,
    attemptId: 'num-rej-1',
    outcome: 'accepted',
    httpStatus: 200,
    businessCode: 19024,
  });
  assert.equal(numRej.deliveryState, 'rejected');

  // Explicit numeric 0 with 200 + receiptId transitions to `delivered`!
  const numOk = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
    alertId,
    deliveryId,
    attemptId: 'num-ok-2',
    outcome: 'accepted',
    httpStatus: 200,
    businessCode: 0,
    receiptId: 'om_numeric_zero_ok',
  });
  assert.equal(numOk.deliveryState, 'delivered');
  assert.equal(numOk.deliveryReceiptId, 'om_numeric_zero_ok');

  // Generic HTTP-only webhook (non-structured sink) still accepts 2xx + receiptId without businessCode!
  const webhookCheck = await health.registerCheck(env.access, env.model, {
    name: 'generic-http-webhook',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'webhook:ops-alert',
  });
  const evWebhook = await health.evaluateCheck(env.access, env.model, { checkId: webhookCheck.id });
  const whDelivered = await health.recordAlertDeliveryOutcome(deliveryAccess, env.model, {
    alertId: evWebhook.alert.alertId!,
    deliveryId: evWebhook.alert.deliveryId!,
    attemptId: 'wh-att-1',
    outcome: 'accepted',
    httpStatus: 202,
    receiptId: 'wh_receipt_1',
  });
  assert.equal(whDelivered.deliveryState, 'delivered');
});

test('18. Regression (Round 3 Static-1 & Static-2): Historical evaluation snapshots survive check kind mutation and suppressed readback matches immediate result 100%', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const { pipeline } = await createSamplePipeline(env, 'snap-pipe', 'id,name\n1,A\n');

  const check = await health.registerCheck(env.access, env.model, {
    name: 'snapshot-kind-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 3600,
    egressTarget: 'feishu:snapshot-route',
  });

  const t0 = new Date('2026-12-14T16:00:00.250Z');
  const t1 = new Date('2026-12-14T16:01:00.500Z');
  const t2 = new Date('2026-12-14T16:02:00.750Z');
  const ev1 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t0 });
  const ev2 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t1 });
  const ev3 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t2 });

  assert.equal(ev1.alert.action, 'emitted');
  assert.equal(ev1.alert.suppressedCount, 0);
  assert.equal(ev2.alert.action, 'suppressed');
  assert.equal(ev2.alert.suppressedCount, 1);
  assert.equal(ev3.alert.action, 'suppressed');
  assert.equal(ev3.alert.suppressedCount, 2);

  // Verify suppressed readback matches immediate evaluations 100% (including count, cooldownUntil ms, egressTarget)!
  const readBeforeMutate = await health.listEvaluations(env.access, env.model, { checkId: check.id });
  assert.equal(readBeforeMutate.length, 3);
  assert.deepEqual(readBeforeMutate.find(e => e.id === ev1.id), ev1);
  assert.deepEqual(readBeforeMutate.find(e => e.id === ev2.id), ev2);
  assert.deepEqual(readBeforeMutate.find(e => e.id === ev3.id), ev3);

  // Mutate the SAME check name from `freshness` -> `quarantine_spike`!
  const mutated = await health.registerCheck(env.access, env.model, {
    name: 'snapshot-kind-check',
    kind: 'quarantine_spike',
    target: { kind: 'ontology' },
    config: { criticalThreshold: 5 },
    cooldownSeconds: 300,
    egressTarget: null,
  });
  assert.equal(mutated.id, check.id);
  assert.equal(mutated.kind, 'quarantine_spike');

  const t3 = new Date('2026-12-14T16:03:00.000Z');
  const ev4 = await health.evaluateCheck(env.access, env.model, { checkId: check.id }, { now: t3 });
  assert.equal(ev4.kind, 'quarantine_spike');
  assert.equal(ev4.targetType, 'ontology');
  assert.ok(ev4.timeSeriesRefs.quarantined_rows);

  // Historical `ev1`/`ev2`/`ev3` MUST retain their original `freshness` kind, pipeline target snapshot,
  // config snapshot, freshness TimeSeries refs, and exact suppressed counts/cooldownUntil timestamps!
  const readAfterMutate = await health.listEvaluations(env.access, env.model, { checkId: check.id });
  assert.equal(readAfterMutate.length, 4);
  const h1 = readAfterMutate.find(e => e.id === ev1.id)!;
  const h2 = readAfterMutate.find(e => e.id === ev2.id)!;
  const h3 = readAfterMutate.find(e => e.id === ev3.id)!;
  const h4 = readAfterMutate.find(e => e.id === ev4.id)!;

  assert.deepEqual(h1, ev1);
  assert.deepEqual(h2, ev2);
  assert.deepEqual(h3, ev3);
  assert.deepEqual(h4, ev4);
  assert.equal(h1.kind, 'freshness');
  assert.equal(h1.targetType, 'pipeline');
  assert.equal(h1.targetId, pipeline.id);
  assert.equal(h1.configSnapshot.maxStalenessSeconds, 60);
  assert.ok(h1.timeSeriesRefs.staleness_seconds);
  assert.equal(h1.timeSeriesRefs.quarantined_rows, undefined);
  assert.equal(h2.alert.suppressedCount, 1);
  assert.equal(h2.alert.cooldownUntil, ev1.alert.cooldownUntil);
  assert.equal(h3.alert.suppressedCount, 2);
  assert.equal(h3.alert.cooldownUntil, ev1.alert.cooldownUntil);
});

test('19. Regression (Round 4 P2): Sweep excludes closed deleted-check rejected rows BEFORE LIMIT on small (limit=1) and full (200 closed rows) pages while preserving listAlerts history', async t => {
  const env = await setupEnv();
  t.after(env.close);

  const health = new DataHealthEngine(env.db);
  const deliveryAccess = await Access.load(env.db, {
    ...testPrincipal,
    scopes: [...testPrincipal.scopes, DATA_HEALTH_DELIVERY_WRITE_SCOPE],
  });

  const targetRoute = 'feishu:sweep-p2-filter';
  const tClosed = new Date('2026-12-14T17:00:00.000Z');
  const tActiveRej = new Date('2026-12-14T17:10:00.000Z');
  const tActivePend = new Date('2026-12-14T17:20:00.000Z');

  // 1. Real closed deleted-check rejected alert (older than active alerts!)
  const closedCheck = await health.registerCheck(env.access, env.model, {
    name: 'p2-closed-deleted-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: targetRoute,
  });
  const evClosed = await health.evaluateCheck(env.access, env.model, { checkId: closedCheck.id }, { now: tClosed });
  await health.recordAlertDeliveryOutcome(
    deliveryAccess,
    env.model,
    {
      alertId: evClosed.alert.alertId!,
      deliveryId: evClosed.alert.deliveryId!,
      attemptId: 'p2-closed-att',
      outcome: 'business_rejected',
      httpStatus: 200,
      businessCode: 19024,
    },
    { now: new Date(tClosed.getTime() + 1_000) },
  );
  await health.deleteCheck(env.access, env.model, { checkId: closedCheck.id });

  // 2. Active check #1 with a newer `rejected` alert, and Active check #2 with a newer `pending` alert.
  const activeRejCheck = await health.registerCheck(env.access, env.model, {
    name: 'p2-active-rejected-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: targetRoute,
  });
  const evActiveRej = await health.evaluateCheck(env.access, env.model, { checkId: activeRejCheck.id }, { now: tActiveRej });
  await health.recordAlertDeliveryOutcome(
    deliveryAccess,
    env.model,
    {
      alertId: evActiveRej.alert.alertId!,
      deliveryId: evActiveRej.alert.deliveryId!,
      attemptId: 'p2-active-rej-att',
      outcome: 'business_rejected',
      httpStatus: 200,
      businessCode: 19024,
    },
    { now: new Date(tActiveRej.getTime() + 1_000) },
  );

  const activePendingCheck = await health.registerCheck(env.access, env.model, {
    name: 'p2-active-pending-check',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: targetRoute,
  });
  const evActivePend = await health.evaluateCheck(env.access, env.model, { checkId: activePendingCheck.id }, { now: tActivePend });

  // 3. Small page (`limit=1`): BOTH `states=['rejected']` and mixed `states=['pending','rejected']`
  //    (with both `activeOnly: false` and `activeOnly: true`) MUST skip the older closed deleted-check row!
  for (const activeOnly of [false, true]) {
    const rej1 = await health.sweepPendingAlerts(env.access, env.model, {
      states: ['rejected'],
      egressTarget: targetRoute,
      activeOnly,
      limit: 1,
    });
    assert.deepEqual(
      rej1.map(a => a.id),
      [evActiveRej.alert.alertId!],
      `states=['rejected'] limit=1 activeOnly=${activeOnly} must return active rejected alert`,
    );

    const mixed1 = await health.sweepPendingAlerts(env.access, env.model, {
      states: ['pending', 'rejected'],
      egressTarget: targetRoute,
      activeOnly,
      limit: 1,
    });
    assert.deepEqual(
      mixed1.map(a => a.id),
      [evActiveRej.alert.alertId!],
      `mixed states limit=1 activeOnly=${activeOnly} must skip closed deleted-check alert`,
    );
  }

  // Historical closed row MUST remain 100% readable via listAlerts!
  const histSmall = await health.listAlerts(env.access, env.model, { egressTarget: targetRoute });
  assert.equal(histSmall.length, 3);
  const closedInHist = histSmall.find(a => a.id === evClosed.alert.alertId!);
  assert.ok(closedInHist);
  assert.equal(closedInHist!.checkId, null);
  assert.equal(closedInHist!.deliveryState, 'rejected');

  // 4. Full page (`200` older closed deleted-check rows = 1 real + 199 synthetic closed rows):
  //    MUST exclude all 200 closed rows BEFORE LIMIT so active alerts are never starved at limit=50 or limit=200!
  await env.db.query(
    `INSERT INTO ${env.db.schema}.data_health_alerts (
       id, owner, ontology, check_id, check_name, evaluation_id, notification_id,
       delivery_id, egress_target, delivery_state, delivery_attempt_count,
       last_delivery_attempt_id, delivery_http_status, delivery_business_code,
       last_delivery_attempt_at, delivered_at,
       dedup_key, alert_sequence, status, previous_status, reason_code,
       measured_value, threshold, message, suppressed_count, cooldown_until,
       details, emitted_at, last_seen_at
     )
     SELECT
       gen_random_uuid(), $1, $2, NULL, 'p2-closed-synth-' || gs, NULL, gen_random_uuid(),
       'dh_del_p2_closed_' || lpad(gs::text, 4, '0'), $3, 'rejected', 1,
       'p2-closed-synth-att-' || gs, 200, '19024',
       ($4::timestamptz + make_interval(secs => gs)), NULL,
       'data_health:' || $2 || ':deleted:' || gs, 1, 'error', NULL, 'CHECK_EVALUATION_ERROR',
       NULL, NULL, 'Synthetic closed deleted-check alert #' || gs, 0,
       ($4::timestamptz + make_interval(secs => gs + 300)),
       '{}'::jsonb,
       ($4::timestamptz + make_interval(secs => gs)),
       ($4::timestamptz + make_interval(secs => gs))
     FROM generate_series(1, 199) AS gs`,
    [testPrincipal.owner, healthOntology.id, targetRoute, tClosed.toISOString()],
  );

  for (const activeOnly of [false, true]) {
    const rej200 = await health.sweepPendingAlerts(env.access, env.model, {
      states: ['rejected'],
      egressTarget: targetRoute,
      activeOnly,
      limit: 200,
    });
    assert.deepEqual(
      rej200.map(a => a.id),
      [evActiveRej.alert.alertId!],
      `states=['rejected'] limit=200 activeOnly=${activeOnly} must filter all 200 closed rows before LIMIT`,
    );

    const mixed200 = await health.sweepPendingAlerts(env.access, env.model, {
      states: ['pending', 'delivery_unknown', 'rejected'],
      egressTarget: targetRoute,
      activeOnly,
      limit: 200,
    });
    assert.deepEqual(
      mixed200.map(a => a.id),
      [evActiveRej.alert.alertId!, evActivePend.alert.alertId!],
      `mixed sweep limit=200 activeOnly=${activeOnly} must return only active alerts`,
    );

    const mixedDefault = await health.sweepPendingAlerts(env.access, env.model, {
      states: ['pending', 'delivery_unknown', 'rejected'],
      egressTarget: targetRoute,
      activeOnly,
    });
    assert.deepEqual(
      mixedDefault.map(a => a.id),
      [evActiveRej.alert.alertId!, evActivePend.alert.alertId!],
    );
  }

  // listAlerts still surfaces historical closed deleted-check rows!
  const histFull = await health.listAlerts(env.access, env.model, {
    egressTarget: targetRoute,
    deliveryState: 'rejected',
    limit: 200,
  });
  assert.equal(histFull.length, 200);
  assert.ok(histFull.some(a => a.checkId === null && a.deliveryState === 'rejected'));
});

test('pipeline freshness uses the same indexed completion and running history on fresh and upgraded storage', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const { db, access, model } = env;
  const s = db.schema;
  const step = 'pipeline-builds-health-indexes-v1';
  const indexes = async () => (await db.query(
    `SELECT pg_get_indexdef(indexrelid) AS ddl FROM pg_index
     WHERE indrelid=to_regclass($1) AND indisvalid AND indisready
       AND indexrelid IN (to_regclass($2), to_regclass($3)) ORDER BY ddl`,
    [`${s}.pipeline_builds`, `${s}.pipeline_builds_health_completed`, `${s}.pipeline_builds_health_running`],
  )).rows;
  const fresh = await indexes();
  assert.equal(fresh.length, 2);
  await db.query(`DROP INDEX ${s}.pipeline_builds_health_completed, ${s}.pipeline_builds_health_running`);
  await db.query(`DELETE FROM ${s}.schema_migrations WHERE id=$1`, [step]);

  const { pipeline } = await createSamplePipeline(env, 'indexed-history', 'id,name\n1,RowA\n');
  const health = new DataHealthEngine(db);
  const check = await health.registerCheck(access, model, {
    name: 'indexed-freshness',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { maxStalenessSeconds: 3600, stuckBuildTimeoutSeconds: 600, maxConsecutiveFailures: 2 },
  });
  const now = new Date('2026-12-14T12:00:00Z');
  const success = randomUUID();
  const running = randomUUID();
  // A late completion overtakes newer starts. Failures straddle it by one microsecond.
  await db.query(
    `INSERT INTO ${s}.pipeline_builds (id, owner, ontology, release, pipeline_id, input_snapshot_ids,
       mode, state, expectation_report, output_classification, started_by, started_at, finished_at)
     SELECT id, $1, $2, $3, $4, '{}', mode, state, '[]', '{"sensitivity":"INTERNAL","compartments":[]}',
            $1, $5::timestamptz - age, $5::timestamptz - finish
     FROM (
       SELECT gen_random_uuid(), 'full', 'succeeded', n * interval '1 minute', n * interval '1 minute'
       FROM generate_series(1,4384) n
       UNION ALL VALUES
         ($6::uuid, 'full', 'succeeded', interval '1 hour', interval '5 seconds'),
         (gen_random_uuid(), 'full', 'failed', interval '7 seconds', interval '5.000001 seconds'),
         (gen_random_uuid(), 'full', 'aborted', interval '6 seconds', interval '4.999999 seconds'),
         (gen_random_uuid(), 'incremental', 'failed', interval '3 seconds', NULL),
         ($7::uuid, 'full', 'running', interval '1 day', NULL),
         (gen_random_uuid(), 'full', 'running', interval '1 second', NULL),
         (gen_random_uuid(), 'replay_quarantined', 'running', interval '2 days', NULL),
         (gen_random_uuid(), 'replay_quarantined', 'succeeded', interval '1 second', interval '0 seconds'),
         (gen_random_uuid(), 'replay_quarantined', 'failed', interval '2 seconds', interval '1 second')
     ) AS builds(id, mode, state, age, finish)`,
    [testPrincipal.owner, model.document.id, model.release, pipeline.id, now, success, running],
  );
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).applied.includes(step));
  assert.deepEqual(await indexes(), fresh);
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).skipped.includes(step));
  await db.query(`ANALYZE ${s}.pipeline_builds`);

  // Explain the probe, not the independent authorization query which needs all historical labels.
  const query = db.query.bind(db);
  const plans: string[] = [];
  t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
    if (/^\s*(SELECT id,|WITH anchor AS)/.test(sql) && sql.includes('.pipeline_builds') && sql.includes("mode <> 'replay_quarantined'")) {
      const result = await query(`EXPLAIN (ANALYZE, FORMAT JSON) ${sql}`, values, client);
      plans.push(JSON.stringify(result.rows[0]!['QUERY PLAN'][0].Plan));
    }
    return query(sql, values, client);
  });
  const evaluation = await health.evaluateCheck(access, model, { checkId: check.id }, { now });
  assert.equal(evaluation.reasonCode, 'STUCK_BUILD');
  assert.equal(evaluation.details.runningBuildId, running);
  assert.equal(evaluation.details.latestSucceededBuildId, success);
  assert.equal(evaluation.details.consecutiveFailures, 2);
  assert.equal(plans.length, 4);
  for (const plan of plans) assert.doesNotMatch(plan, /Seq Scan/);
  assert.equal(plans.filter(plan => plan.includes('pipeline_builds_health_completed')).length, 2);
  assert.equal(plans.filter(plan => plan.includes('pipeline_builds_health_running')).length, 1);
});

test('Data health pages preserve microsecond order, skip hidden targets and bind the cursor to its scope', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const { db, model, metadata, capabilities } = env;
  const s = db.schema;
  const step = 'data-health-check-pages-v1';
  const pageIndex = async () => (await db.query(
    'SELECT pg_get_indexdef(indexrelid) AS ddl FROM pg_index WHERE indexrelid=to_regclass($1) AND indisvalid AND indisready',
    [`${s}.data_health_checks_page`],
  )).rows;
  const fresh = await pageIndex();
  assert.equal(fresh.length, 1);
  await db.query(`DROP INDEX ${s}.data_health_checks_page`);
  await db.query(`DELETE FROM ${s}.schema_migrations WHERE id=$1`, [step]);
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).applied.includes(step));
  assert.deepEqual(await pageIndex(), fresh);
  assert.ok((await upgradePublicationStorage(db, { mode: 'online' })).skipped.includes(step));

  // One full batch is hidden, and hidden rows separate and follow the two full visible pages.
  await db.query(
    `INSERT INTO ${s}.data_health_checks
       (id, owner, ontology, name, kind, target, config, created_by, created_at, last_status)
     SELECT ('00000000-0000-4000-8000-' || lpad((1000-n)::text,12,'0'))::uuid, $1, $2, 'check-'||n,
       CASE WHEN hidden THEN 'freshness' ELSE 'consumer_lag' END,
       CASE WHEN hidden THEN '{"kind":"object_type","objectType":"SensorAsset"}' ELSE '{"kind":"all_consumers"}' END::jsonb,
       '{}', $1, '2026-12-01 01:02:03.123999+00'::timestamptz - (n/3) * interval '1 microsecond',
       CASE WHEN n=403 THEN 'critical' ELSE 'healthy' END
     FROM (SELECT n, n<=201 OR n IN (402,603) AS hidden FROM generate_series(1,603) n) checks`,
    [testPrincipal.owner, model.document.id],
  );
  await setGrants(db, testPrincipal.owner, businessGrants(model).filter(g => g.permission !== 'view_objects'));
  const service = ontologyServices(db, metadata, capabilities, capabilities.functions, capabilities.effects,
    capabilities.actions, healthOntology.id).get('list_data_health_checks')!;
  const request = { enabled: true, limit: 200 };
  type Page = { items: { name: string; lastStatus: string }[]; cursor: string | null };
  const first = await service.invoke(testPrincipal, request) as Page;
  assert.deepEqual(first.items.map(c => c.name), Array.from({ length: 200 }, (_, i) => 'check-' + (i + 202)));
  assert.ok(first.cursor);
  const next = { ...request, cursor: first.cursor };
  await assert.rejects(service.invoke(secondPrincipal, next), /cursor/i);
  await assert.rejects(service.invoke(testPrincipal, { ...next, status: 'healthy' }), /cursor/i);
  await assert.rejects(service.invoke(testPrincipal, { ...next, cursor: 'AAAA' }), /cursor/i);
  const second = await service.invoke(testPrincipal, next) as Page;
  assert.deepEqual(second.items.map(c => c.name), Array.from({ length: 200 }, (_, i) => 'check-' + (i + 403)));
  assert.equal(second.items[0]!.lastStatus, 'critical');
  assert.equal(second.cursor, null);
  const health = new DataHealthEngine(db);
  assert.deepEqual(await health.listChecks(await Access.load(db, testPrincipal), model, next), second.items);
});

test('Health history bounds reads, skips hidden batches and preserves timestamp, sequence and ID ties', async t => {
  const env = await setupEnv();
  t.after(env.close);
  const { db, model, access, accessB } = env;
  const health = new DataHealthEngine(db);
  const s = db.schema;
  // Each end has two hidden batches. Page boundaries fall inside a microsecond and bigint tie.
  await db.query(
    `WITH checks AS (
       INSERT INTO ${s}.data_health_checks (id, owner, ontology, name, kind, target, config, created_by)
       SELECT ('00000000-0000-4000-8000-' || lpad(n::text,12,'0'))::uuid,
              CASE WHEN n IN (1,1004) THEN $2 ELSE $1 END,
              CASE WHEN n IN (2,1003) THEN 'OtherOntology' ELSE $3 END, 'check-'||n,
              CASE WHEN hidden THEN 'freshness' ELSE 'consumer_lag' END,
              CASE WHEN hidden THEN '{"kind":"object_type","objectType":"SensorAsset"}' ELSE '{"kind":"all_consumers"}' END::jsonb,
              '{}', $1
       FROM (SELECT n, n BETWEEN 3 AND 204 OR n BETWEEN 797 AND 1002 OR n IN (206,795) AS hidden
             FROM generate_series(1,1004) n) input
       RETURNING *
     ), evaluations AS (
       INSERT INTO ${s}.data_health_evaluations
         (id, owner, ontology, check_id, check_kind, check_target, status, status_code, reason_code,
          message, alert_action, evaluated_by, evaluated_at)
       SELECT id, owner, ontology, id, kind, target, 'critical', 2, 'STUCK_BUILD', name, 'emitted', owner,
              '2026-12-01 01:02:03.123456+00'::timestamptz + (right(id::text, 4)::int / 300) * interval '1 microsecond'
       FROM checks RETURNING *
     )
     INSERT INTO ${s}.data_health_alerts
       (id, owner, ontology, check_id, evaluation_id, notification_id, delivery_id, egress_target, delivery_state,
        dedup_key, alert_sequence, status, reason_code, message, cooldown_until, emitted_at, last_seen_at)
     SELECT id, owner, ontology, check_id, id, gen_random_uuid(), message, 'feishu:history', 'pending',
            message, 9007199254740992 + (right(id::text, 4)::int / 143), status, reason_code, message,
            evaluated_at, evaluated_at, evaluated_at
     FROM evaluations`,
    [testPrincipal.owner, secondPrincipal.owner, model.document.id],
  );
  const query = db.query.bind(db);
  const reads: number[] = [];
  t.mock.method(db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
    const result = await query(sql, values, client);
    if (/\.data_health_(evaluations|alerts)\b/.test(sql)) reads.push(result.rows.length);
    return result;
  });

  const full = await health.listEvaluations(access, model, { limit: 50 });
  assert.equal(full[0]!.checkName, 'check-1002');
  assert.equal(full.length, 50);
  assert.deepEqual(reads, [50]);
  await setGrants(db, testPrincipal.owner, businessGrants(model).filter(g => g.permission !== 'view_objects'));
  const restricted = await Access.load(db, testPrincipal);
  const newest = ['check-796', 'check-794', 'check-793'];
  const options = { limit: 3, status: 'critical' };
  const evaluations = await health.listEvaluations(restricted, model, options);
  assert.deepEqual(evaluations.map(e => e.checkName), newest);
  assert.deepEqual(evaluations.map(e => e.alert.deliveryId), newest);
  assert.deepEqual((await health.listAlerts(restricted, model, {
    ...options, deliveryState: 'pending', activeOnly: true,
  })).map(a => a.checkName), newest);
  assert.deepEqual((await health.sweepPendingAlerts(restricted, model, {
    limit: 3, egressTarget: 'feishu:history',
  })).map(a => a.checkName), ['check-205', 'check-207', 'check-208']);
  assert.deepEqual((await health.listEvaluations(accessB, model)).map(e => e.checkName), ['check-1004', 'check-1']);
  assert.deepEqual((await health.listAlerts(accessB, model)).map(a => a.checkName), ['check-1004', 'check-1']);
  assert.deepEqual(await health.listEvaluations(restricted, model, { checkId: full[0]!.checkId }), []);
  assert.deepEqual(await health.listEvaluations(restricted, model, { checkId: evaluations[0]!.checkId }), [evaluations[0]]);

  // A historical snapshot can differ from the live target. Split its joined alerts across pages.
  await query(
    `UPDATE ${s}.data_health_evaluations SET check_kind='consumer_lag', check_target='{"kind":"all_consumers"}'
     WHERE id=$1`, [full[2]!.id],
  );
  await query(
    `UPDATE ${s}.data_health_alerts SET evaluation_id=$1 WHERE right(id::text, 4)::int BETWEEN 800 AND 999`,
    [full[2]!.id],
  );
  const split = await health.listEvaluations(restricted, model, options);
  assert.deepEqual(split.map(e => e.checkName), Array(3).fill('check-1000'));
  assert.deepEqual(split.map(e => e.alert.deliveryId), ['check-1000', 'check-999', 'check-998']);
  assert.ok(reads.every(n => n <= 200), JSON.stringify(reads));
});
