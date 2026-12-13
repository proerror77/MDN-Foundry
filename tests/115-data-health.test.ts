import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { InvalidInput } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { timeSeriesRefJsonSchema } from '../packages/ontology/time-series.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ChangeSubscriptions } from '../packages/runtime/change-subscriptions.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import {
  DATA_HEALTH_STATUS_CODE,
  DATA_HEALTH_TIME_SERIES_SYNC,
  DataHealthEngine,
  dataHealthDedupKey,
  dataHealthSeriesId,
} from '../packages/runtime/data-health.js';
import { Database } from '../packages/runtime/database.js';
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
    await db.initialize();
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
