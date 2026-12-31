import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdir, mkdtemp, rm, writeFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { test } from 'node:test';
import { pathToFileURL } from 'node:url';
import type { OntologyDocument } from '../../packages/ontology/schema.js';
import type { WorkflowLlmDriver } from '../../packages/runtime/workflow-llm.js';

const engineRoot = resolve('dist/engine');
const load = <T>(path: string): Promise<T> => import(pathToFileURL(join(engineRoot, path)).href);

const e2eOntology: OntologyDocument = {
  id: 'DataHealthE2E',
  version: '1',
  objectTypes: [
    {
      apiName: 'TelemetryDevice',
      displayName: 'Telemetry Device',
      description: 'Device monitored via compiled gateway Data Health E2E',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [],
  actionTypes: [],
  functionTypes: [
    {
      apiName: 'ReadTelemetry',
      description: 'Synthetic telemetry source',
      parameters: { type: 'object' },
      returns: { type: 'object' },
      source: 'TelemetrySrc',
    },
  ],
  dataSources: [
    {
      apiName: 'TelemetryFeed',
      objectType: 'TelemetryDevice',
      function: 'ReadTelemetry',
      properties: { id: 'id', name: 'name' },
    },
  ],
};

test('compiled dist/engine gateway HTTP loopback E2E: Data Health register, evaluate, stall, cooldown dedup, recovery, fail-closed, TimeSeries & 0 LLM calls', async t => {
  const [
    { Database },
    { initializeDatabase },
    { Metadata },
    { Access, businessGrants, resource, setGrants },
    { assembleRuntime },
    { createHostApp },
    { readConfig },
    { ModelEgress },
    { installOwnerIsolation },
  ] = await Promise.all([
    load<typeof import('../../packages/runtime/database.js')>('packages/runtime/database.js'),
    load<typeof import('../../packages/runtime/schema.js')>('packages/runtime/schema.js'),
    load<typeof import('../../packages/runtime/metadata.js')>('packages/runtime/metadata.js'),
    load<typeof import('../../packages/runtime/access.js')>('packages/runtime/access.js'),
    load<typeof import('../../packages/runtime/assembly.js')>('packages/runtime/assembly.js'),
    load<typeof import('../../apps/gateway/host.js')>('apps/gateway/host.js'),
    load<typeof import('../../packages/core/config.js')>('packages/core/config.js'),
    load<typeof import('../../packages/runtime/model-egress.js')>('packages/runtime/model-egress.js'),
    load<typeof import('../../packages/runtime/owner-isolation.js')>('packages/runtime/owner-isolation.js'),
  ]);

  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');

  const schema = 'eigos_dhe2e_' + randomUUID().replaceAll('-', '');
  const root = await mkdtemp(join(tmpdir(), 'foundry-dh-e2e-'));
  const inputDir = join(root, 'inputs');
  const snapshotDir = join(root, 'snapshots');
  await mkdir(inputDir, { recursive: true });
  await mkdir(snapshotDir, { recursive: true });

  const db = new Database(url, schema);
  let llmCalls = 0;
  let egressCalls = 0;
  const origDecide = ModelEgress.prototype.decide;
  ModelEgress.prototype.decide = async function (...args: Parameters<typeof origDecide>) {
    egressCalls++;
    throw new Error('ZERO-LLM VIOLATION: ModelEgress.decide invoked during compiled E2E Data Health');
  };
  const failOnCallDriver: WorkflowLlmDriver = {
    model: 'e2e-model',
    supportedModels: [{ provider: 'e2e-spy', name: 'e2e-model' }],
    async run() {
      llmCalls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.run invoked during compiled E2E Data Health');
    },
    async runConfigured() {
      llmCalls++;
      throw new Error('ZERO-LLM VIOLATION: WorkflowLlmDriver.runConfigured invoked during compiled E2E Data Health');
    },
  };

  t.after(async () => {
    ModelEgress.prototype.decide = origDecide;
    try {
      await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE');
    } finally {
      await db.close();
      await rm(root, { recursive: true, force: true });
    }
  });

  await initializeDatabase(db);
  await installOwnerIsolation(db);
  const capabilities = {
    ...assembleRuntime(
      db,
      e2eOntology.functionTypes,
      new Map([['ReadTelemetry', async () => ({})]]),
      new Map([['TelemetryFeed', { async assertCurrent() {}, async apply(): Promise<never> { throw new Error('Unexpected Source projection'); } }]]),
    ),
    projectTaskResult: (result: unknown) => result,
  };
  const metadata = new Metadata(db, e2eOntology.id);
  await setGrants(db, 'publisher', [{ resource: e2eOntology.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
  const model = await metadata.publish(e2eOntology, capabilities, publisher);

  const principal = { owner: 'e2e-operator', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
  const trustedDeliveryPrincipal = {
    owner: 'e2e-operator',
    scopes: ['ontology:read', 'ontology:write', 'data_health:delivery:write'],
  };
  await setGrants(db, principal.owner, [
    ...businessGrants(model),
    { resource: e2eOntology.id, permission: 'edit_definition' },
    { resource: resource(e2eOntology.id, 'datasource', 'TelemetryFeed'), permission: 'ingest_source' },
  ]);

  const token = 'dh-e2e-bearer-token-' + randomUUID();
  const deliveryToken = 'dh-e2e-delivery-token-' + randomUUID();
  const config = readConfig({
    DATABASE_URL: url,
    EIGOS_PG_SCHEMA: schema,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
    PUBLIC_URL: 'http://127.0.0.1:0',
  });
  const host = createHostApp(
    config,
    db,
    capabilities,
    e2eOntology.id,
    async rawToken => {
      if (rawToken === deliveryToken) return trustedDeliveryPrincipal;
      assert.equal(rawToken, token);
      return principal;
    },
    undefined,
    {
      dataConnections: { allowedInputRoots: [inputDir], snapshotStorageRoot: snapshotDir },
      workflowLlmDriver: failOnCallDriver,
      licenseGate: false,
      warmKernel: false,
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const addr = server.address() as AddressInfo;
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  const svcRaw = async (
    op: string,
    body: Record<string, unknown> = {},
    bearer: string = token,
  ): Promise<{ status: number; json: Record<string, unknown> }> => {
    const res = await fetch(`${baseUrl}/ontology/services/${op}`, {
      method: 'POST',
      headers: {
        Authorization: `Bearer ${bearer}`,
        'Content-Type': 'application/json',
      },
      body: JSON.stringify(body),
    });
    const text = await res.text();
    return { status: res.status, json: JSON.parse(text) as Record<string, unknown> };
  };

  const svc = async <T = Record<string, unknown>>(
    op: string,
    body: Record<string, unknown> = {},
    bearer: string = token,
  ): Promise<T> => {
    const { status, json } = await svcRaw(op, body, bearer);
    assert.ok(status >= 200 && status < 300, `POST /ontology/services/${op} failed (${status}): ${JSON.stringify(json)}`);
    return json as T;
  };

  // 1. Register data connection, pipeline, capture snapshot, and run initial healthy build via compiled HTTP gateway
  const csvPath = join(inputDir, 'telemetry.csv');
  await writeFile(csvPath, 'id,name\ndev-1,Turbine-1\ndev-2,Turbine-2\n', 'utf8');
  await svc('register_data_connection', {
    name: 'telemetry-csv',
    kind: 'file_csv',
    datasource: 'TelemetryFeed',
    config: { path: csvPath, delimiter: ',', hasHeader: true },
  });
  const pipeline = await svc<{ id: string }>('register_pipeline', {
    name: 'telemetry-sync',
    version: '1.0.0',
    targetDatasource: 'TelemetryFeed',
    definition: {
      primaryInput: 'src',
      inputs: [{ alias: 'src', connectionName: 'telemetry-csv' }],
      steps: [],
      expectations: [{ name: 'name-not-null', kind: 'not_null', field: 'name', onFailure: 'quarantine_row' }],
    },
  });
  const snap1 = await svc<{ id: string }>('capture_input_snapshot', { connectionName: 'telemetry-csv' });
  const build1 = await svc<{ id: string; state: string }>('run_pipeline', {
    pipelineId: pipeline.id,
    inputSnapshots: { src: snap1.id },
  });
  assert.equal(build1.state, 'succeeded');

  // 2. Register freshness check & fail-closed missing-pipeline check via HTTP gateway
  const freshCheck = await svc<{ id: string }>('register_data_health_check', {
    name: 'telemetry-freshness',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: pipeline.id },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 600,
  });
  const missingTargetCheck = await svc<{ id: string }>('register_data_health_check', {
    name: 'missing-pipeline-fail-closed',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    cooldownSeconds: 600,
  });

  // 3. Evaluate healthy freshness check via HTTP
  const evHealthy = await svc<{
    status: string;
    statusCode: number;
    reasonCode: string;
    alert: { action: string; notificationId: string | null };
  }>('evaluate_data_health_check', { checkId: freshCheck.id });
  assert.equal(evHealthy.status, 'healthy');
  assert.equal(evHealthy.statusCode, 0);
  assert.equal(evHealthy.reasonCode, 'OK');
  assert.equal(evHealthy.alert.action, 'none');

  // Verify 0 alerts on healthy path
  const alertsHealthy = await svc<{ items: unknown[] }>('list_data_health_alerts', { checkId: freshCheck.id });
  assert.equal(alertsHealthy.items.length, 0);

  // 4. Simulate stall by backdating build1 timestamps in isolated PG 17 -> evaluate -> critical STALE_DATA + alert
  await db.query(
    `UPDATE ${db.schema}.pipeline_builds
     SET started_at = now() - interval '10 minutes', finished_at = now() - interval '9 minutes'
     WHERE id = $1`,
    [build1.id],
  );
  const evStale = await svc<{
    status: string;
    statusCode: number;
    reasonCode: string;
    measuredValue: number;
    alert: { action: string; dedupKey: string; notificationId: string };
  }>('evaluate_data_health_check', { checkId: freshCheck.id });
  assert.equal(evStale.status, 'critical');
  assert.equal(evStale.statusCode, 2);
  assert.equal(evStale.reasonCode, 'STALE_DATA');
  assert.ok(evStale.measuredValue >= 500);
  assert.equal(evStale.alert.action, 'emitted');
  const expectedDedupKey = `data_health:${e2eOntology.id}:${freshCheck.id}:critical`;
  assert.equal(evStale.alert.dedupKey, expectedDedupKey);
  assert.ok(evStale.alert.notificationId);

  // Verify alert appears in BOTH list_data_health_alerts AND unified process_notifications HTTP service!
  const alertsAfterStall = await svc<{ items: Array<{ dedupKey: string; notificationId: string }> }>(
    'list_data_health_alerts',
    { checkId: freshCheck.id },
  );
  assert.equal(alertsAfterStall.items.length, 1);
  assert.equal(alertsAfterStall.items[0]!.dedupKey, expectedDedupKey);

  const notifInbox = await svc<{ items: Array<{ id: string; message: string; process: { to: string } }> }>(
    'process_notifications',
    {},
  );
  assert.equal(notifInbox.items.length, 1);
  assert.equal(notifInbox.items[0]!.id, evStale.alert.notificationId);
  assert.equal(notifInbox.items[0]!.process.to, 'critical');
  assert.ok(notifInbox.items[0]!.message.includes(expectedDedupKey));

  // 5. Re-evaluate immediately inside 600s cooldown -> suppressed (still 1 notification in inbox!)
  const evSuppressed = await svc<{
    id: string;
    status: string;
    alert: { action: string; suppressedCount: number; cooldownUntil: string | null; notificationId: string | null };
  }>('evaluate_data_health_check', { checkId: freshCheck.id });
  assert.equal(evSuppressed.status, 'critical');
  assert.equal(evSuppressed.alert.action, 'suppressed');
  assert.equal(evSuppressed.alert.suppressedCount, 1);
  assert.ok(evSuppressed.alert.cooldownUntil);
  assert.equal(evSuppressed.alert.notificationId, null);
  assert.equal((await svc<{ items: unknown[] }>('process_notifications', {})).items.length, 1);
  // Round-3 Static-2 E2E: list_data_health_evaluations readback MUST match suppressed count & cooldownUntil!
  const evalReadback = await svc<{
    items: Array<{ id: string; alert: { action: string; suppressedCount: number; cooldownUntil: string | null } }>;
  }>('list_data_health_evaluations', { checkId: freshCheck.id });
  const suppressedRow = evalReadback.items.find(e => e.id === evSuppressed.id);
  assert.ok(suppressedRow);
  assert.equal(suppressedRow!.alert.action, 'suppressed');
  assert.equal(suppressedRow!.alert.suppressedCount, 1);
  assert.equal(suppressedRow!.alert.cooldownUntil, evSuppressed.alert.cooldownUntil);

  // 6. Recovery: run a new fresh pipeline build -> evaluate -> healthy + recovered + TimeSeries trend [0, 2, 2, 0]
  const snap2 = await svc<{ id: string }>('capture_input_snapshot', { connectionName: 'telemetry-csv' });
  const build2 = await svc<{ state: string }>('run_pipeline', {
    pipelineId: pipeline.id,
    inputSnapshots: { src: snap2.id },
  });
  assert.equal(build2.state, 'succeeded');

  const evRecovered = await svc<{ status: string; statusCode: number; recovered: boolean; alert: { action: string } }>(
    'evaluate_data_health_check',
    { checkId: freshCheck.id },
  );
  assert.equal(evRecovered.status, 'healthy');
  assert.equal(evRecovered.statusCode, 0);
  assert.equal(evRecovered.recovered, true);
  assert.equal(evRecovered.alert.action, 'none');

  // TimeSeries readback via compiled HTTP gateway!
  const tsRead = await svc<{
    sync: string;
    seriesId: string;
    points: Array<{ value: number; valueStr: string }>;
  }>('read_data_health_metrics', { checkId: freshCheck.id, metric: 'status_code' });
  assert.equal(tsRead.sync, 'data_health');
  assert.deepEqual(tsRead.points.map(p => p.value), [0, 2, 2, 0]);

  // 7. Batch evaluation via evaluate_data_health_checks includes fail-closed missing-pipeline error check
  const batch = await svc<{
    overallStatus: string;
    counts: Record<string, number>;
    evaluatedCount: number;
    results: Array<{ checkId: string; status: string; reasonCode: string }>;
  }>('evaluate_data_health_checks', {});
  assert.equal(batch.evaluatedCount, 2);
  assert.equal(batch.overallStatus, 'error');
  assert.equal(batch.counts.healthy, 1);
  assert.equal(batch.counts.error, 1);
  const missingResult = batch.results.find(r => r.checkId === missingTargetCheck.id);
  assert.equal(missingResult?.status, 'error');
  assert.equal(missingResult?.reasonCode, 'CHECK_EVALUATION_ERROR');

  // 7b. External egress contract via compiled HTTP gateway:
  //     - ordinary operator gets 403;
  //     - trusted delivery caller passing bare `{ alertId, outcome: 'accepted' }` gets 422 (stays pending);
  //     - wrong deliveryId gets 409;
  //     - delete_data_health_check gets 409 (`unresolved_data_health_deliveries`) while pending/unknown;
  //     - valid trusted delivery proof settles cleanly and delete preserves historical audit row (`checkId: null`)!
  const extCheck = await svc<{ id: string; egressTarget: string | null }>('register_data_health_check', {
    name: 'telemetry-external-egress',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:e2e-ops',
  });
  assert.equal(extCheck.egressTarget, 'feishu:e2e-ops');
  const extEval = await svc<{
    status: string;
    alert: { action: string; alertId: string; deliveryId: string; deliveryState: string; egressTarget: string };
  }>('evaluate_data_health_check', { checkId: extCheck.id });
  assert.equal(extEval.status, 'error');
  assert.equal(extEval.alert.action, 'emitted');
  assert.equal(extEval.alert.deliveryState, 'pending');
  assert.equal(extEval.alert.egressTarget, 'feishu:e2e-ops');
  assert.ok(extEval.alert.deliveryId.startsWith('dh_del_'));

  const swept = await svc<{ items: Array<{ id: string; deliveryId: string; deliveryState: string }> }>(
    'sweep_data_health_alert_backlog',
    { egressTarget: 'feishu:e2e-ops' },
  );
  assert.equal(swept.items.length, 1);
  assert.equal(swept.items[0]!.id, extEval.alert.alertId);
  assert.equal(swept.items[0]!.deliveryId, extEval.alert.deliveryId);

  // Ordinary business operator MUST receive 403 and alert MUST remain pending in sweep!
  const unauthDelivery = await svcRaw(
    'record_data_health_alert_delivery',
    { alertId: extEval.alert.alertId, outcome: 'accepted' },
    token,
  );
  assert.equal(unauthDelivery.status, 403);
  assert.equal(
    (await svc<{ items: unknown[] }>('sweep_data_health_alert_backlog', { checkId: extCheck.id })).items.length,
    1,
  );

  // Trusted delivery caller with bare `{ alertId, outcome: 'accepted' }` (missing deliveryId/attemptId/httpStatus/receipt) MUST get 422!
  const bareAccepted = await svcRaw(
    'record_data_health_alert_delivery',
    { alertId: extEval.alert.alertId, outcome: 'accepted' },
    deliveryToken,
  );
  assert.equal(bareAccepted.status, 422);
  assert.equal(
    (await svc<{ items: unknown[] }>('sweep_data_health_alert_backlog', { checkId: extCheck.id })).items.length,
    1,
  );

  // Wrong deliveryId MUST get 409!
  const wrongDeliveryId = await svcRaw(
    'record_data_health_alert_delivery',
    {
      alertId: extEval.alert.alertId,
      deliveryId: 'dh_del_00000000000000000000000000000000',
      attemptId: 'e2e-att-wrong',
      outcome: 'accepted',
      httpStatus: 200,
      businessCode: 0,
      receiptId: 'om_e2e_wrong',
    },
    deliveryToken,
  );
  assert.equal(wrongDeliveryId.status, 409);

  // Delete check while pending MUST get 409 with `unresolved_data_health_deliveries`!
  const blockedDeletePending = await svcRaw('delete_data_health_check', { checkId: extCheck.id });
  assert.equal(blockedDeletePending.status, 409);
  assert.equal(blockedDeletePending.json.reason, 'unresolved_data_health_deliveries');

  // Round-3 #3: Structured Feishu sink MUST reject string businessCode: "OK" / "0" with 422 INVALID_DELIVERY_PROOF (stays pending!)
  for (const badCode of ['OK', 'ok', '0']) {
    const badCodeRes = await svcRaw(
      'record_data_health_alert_delivery',
      {
        alertId: extEval.alert.alertId,
        deliveryId: extEval.alert.deliveryId,
        attemptId: `e2e-bad-${badCode}`,
        outcome: 'accepted',
        httpStatus: 200,
        businessCode: badCode,
        receiptId: 'om_bad_code_str',
      },
      deliveryToken,
    );
    assert.equal(badCodeRes.status, 422);
    assert.equal(badCodeRes.json.code, 'INVALID_INPUT');
    assert.equal(badCodeRes.json.reason, 'INVALID_DELIVERY_PROOF');
    assert.equal(badCodeRes.json.retryable, false);
  }
  assert.equal(
    (await svc<{ items: unknown[] }>('sweep_data_health_alert_backlog', { checkId: extCheck.id })).items.length,
    1,
  );

  // Round-3 #1: Two parallel identical rejections for `e2e-att-1` (`receiptId: 'old-rejection'`) ->
  // BOTH 200, exactly one `replayed: true`, `deliveryAttemptCount === 1`!
  const att1Payload = {
    alertId: extEval.alert.alertId,
    deliveryId: extEval.alert.deliveryId,
    attemptId: 'e2e-att-1',
    outcome: 'accepted',
    httpStatus: 200,
    businessCode: 19024,
    receiptId: 'old-rejection',
  };
  const [parRej1, parRej2] = await Promise.all([
    svc<{ deliveryState: string; deliveryAttemptCount: number; deliveryId: string; deliveryReceiptId: string | null; replayed: boolean }>(
      'record_data_health_alert_delivery',
      att1Payload,
      deliveryToken,
    ),
    svc<{ deliveryState: string; deliveryAttemptCount: number; deliveryId: string; deliveryReceiptId: string | null; replayed: boolean }>(
      'record_data_health_alert_delivery',
      att1Payload,
      deliveryToken,
    ),
  ]);
  assert.equal(parRej1.deliveryState, 'rejected');
  assert.equal(parRej2.deliveryState, 'rejected');
  assert.equal(parRej1.deliveryAttemptCount, 1);
  assert.equal(parRej2.deliveryAttemptCount, 1);
  assert.equal(parRej1.deliveryId, extEval.alert.deliveryId);
  assert.equal(parRej1.deliveryReceiptId, 'old-rejection');
  assert.deepEqual([parRej1.replayed, parRej2.replayed].sort(), [false, true]);

  // Round-3 #2: Post-accept disconnect (`e2e-att-2`, NO receipt) -> `delivery_unknown` with `deliveryReceiptId === null`
  // (ZERO receipt inheritance from `e2e-att-1`!) and delete STILL blocked with 409!
  const lostReceipt = await svc<{
    deliveryState: string;
    deliveryAttemptCount: number;
    lastDeliveryAttemptId: string | null;
    deliveryReceiptId: string | null;
    deliveryId: string;
    replayed: boolean;
  }>(
    'record_data_health_alert_delivery',
    {
      alertId: extEval.alert.alertId,
      deliveryId: extEval.alert.deliveryId,
      attemptId: 'e2e-att-2',
      outcome: 'disconnect_after_send',
    },
    deliveryToken,
  );
  assert.equal(lostReceipt.replayed, false);
  assert.equal(lostReceipt.deliveryState, 'delivery_unknown');
  assert.equal(lostReceipt.deliveryAttemptCount, 2);
  assert.equal(lostReceipt.lastDeliveryAttemptId, 'e2e-att-2');
  assert.equal(lostReceipt.deliveryReceiptId, null);
  assert.equal(lostReceipt.deliveryId, extEval.alert.deliveryId);

  // Round-3 #1: Stale replay of `e2e-att-1` AFTER `e2e-att-2` -> 200 `replayed: true`,
  // alert stays `delivery_unknown`, `lastDeliveryAttemptId === 'e2e-att-2'`, `deliveryAttemptCount === 2`,
  // `deliveryReceiptId === null`, and delete STILL returns 409!
  const staleReplay = await svc<{
    deliveryState: string;
    deliveryAttemptCount: number;
    lastDeliveryAttemptId: string | null;
    deliveryReceiptId: string | null;
    replayed: boolean;
  }>('record_data_health_alert_delivery', att1Payload, deliveryToken);
  assert.equal(staleReplay.replayed, true);
  assert.equal(staleReplay.deliveryState, 'delivery_unknown');
  assert.equal(staleReplay.lastDeliveryAttemptId, 'e2e-att-2');
  assert.equal(staleReplay.deliveryAttemptCount, 2);
  assert.equal(staleReplay.deliveryReceiptId, null);

  // Contradictory payload for `e2e-att-1` -> 409 `delivery_attempt_conflict`!
  const contradictoryAtt1 = await svcRaw(
    'record_data_health_alert_delivery',
    {
      alertId: extEval.alert.alertId,
      deliveryId: extEval.alert.deliveryId,
      attemptId: 'e2e-att-1',
      outcome: 'accepted',
      httpStatus: 200,
      businessCode: 0,
      receiptId: 'om_conflict_1',
    },
    deliveryToken,
  );
  assert.equal(contradictoryAtt1.status, 409);
  assert.equal(contradictoryAtt1.json.reason, 'delivery_attempt_conflict');

  const blockedDeleteUnknown = await svcRaw('delete_data_health_check', { checkId: extCheck.id });
  assert.equal(blockedDeleteUnknown.status, 409);
  assert.equal(blockedDeleteUnknown.json.reason, 'unresolved_data_health_deliveries');

  // Valid trusted call with bound deliveryId, attemptId, HTTP 200, numeric businessCode 0, receiptId -> `delivered`!
  const att3Payload = {
    alertId: extEval.alert.alertId,
    deliveryId: extEval.alert.deliveryId,
    attemptId: 'e2e-att-3',
    outcome: 'accepted',
    httpStatus: 200,
    businessCode: 0,
    receiptId: 'om_e2e_feishu_receipt_3',
    receiptConfirmed: true,
  };
  const delivered = await svc<{
    deliveryState: string;
    deliveryAttemptCount: number;
    deliveryId: string;
    deliveryReceiptId: string | null;
    deliveredAt: string | null;
    replayed: boolean;
  }>('record_data_health_alert_delivery', att3Payload, deliveryToken);
  assert.equal(delivered.replayed, false);
  assert.equal(delivered.deliveryState, 'delivered');
  assert.equal(delivered.deliveryAttemptCount, 3);
  assert.equal(delivered.deliveryId, extEval.alert.deliveryId);
  assert.equal(delivered.deliveryReceiptId, 'om_e2e_feishu_receipt_3');
  assert.ok(delivered.deliveredAt);

  // Exact replay of winning `e2e-att-3` returns 200 `replayed: true` (NOT 409!), while brand-new `e2e-att-4` returns 409 `alert_already_delivered`!
  const replayWin = await svc<{
    deliveryState: string;
    deliveryAttemptCount: number;
    deliveryReceiptId: string | null;
    replayed: boolean;
  }>('record_data_health_alert_delivery', att3Payload, deliveryToken);
  assert.equal(replayWin.replayed, true);
  assert.equal(replayWin.deliveryState, 'delivered');
  assert.equal(replayWin.deliveryAttemptCount, 3);
  assert.equal(replayWin.deliveryReceiptId, 'om_e2e_feishu_receipt_3');

  const lateAfterDelivered = await svcRaw(
    'record_data_health_alert_delivery',
    {
      alertId: extEval.alert.alertId,
      deliveryId: extEval.alert.deliveryId,
      attemptId: 'e2e-att-4',
      outcome: 'transport_rejected',
      httpStatus: 500,
    },
    deliveryToken,
  );
  assert.equal(lateAfterDelivered.status, 409);
  assert.equal(lateAfterDelivered.json.reason, 'alert_already_delivered');
  assert.equal(
    (await svc<{ items: unknown[] }>('sweep_data_health_alert_backlog', { checkId: extCheck.id })).items.length,
    0,
  );

  // Now delete_data_health_check succeeds and historical alert audit row is preserved with checkId === null!
  const deletedExt = await svc<{ checkId: string; deleted: boolean }>('delete_data_health_check', {
    checkId: extCheck.id,
  });
  assert.equal(deletedExt.deleted, true);
  const allAlertsAfterDel = await svc<{
    items: Array<{ id: string; checkId: string | null; checkName: string; deliveryState: string; deliveryReceiptId: string | null }>;
  }>('list_data_health_alerts', {});
  const preservedAlert = allAlertsAfterDel.items.find(a => a.id === extEval.alert.alertId);
  assert.ok(preservedAlert);
  assert.equal(preservedAlert!.checkId, null);
  assert.equal(preservedAlert!.checkName, 'telemetry-external-egress');
  assert.equal(preservedAlert!.deliveryState, 'delivered');
  assert.equal(preservedAlert!.deliveryReceiptId, 'om_e2e_feishu_receipt_3');

  // Round-3 #1 deleted-check boundary: delete a check whose alert is `rejected`, then brand-new `disconnect_after_send` MUST get 409 `check_deleted_alert_closed`!
  const closedCheck = await svc<{ id: string }>('register_data_health_check', {
    name: 'telemetry-closed-after-reject',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:e2e-closed',
  });
  const closedEval = await svc<{ alert: { alertId: string; deliveryId: string } }>('evaluate_data_health_check', {
    checkId: closedCheck.id,
  });
  await svc(
    'record_data_health_alert_delivery',
    {
      alertId: closedEval.alert.alertId,
      deliveryId: closedEval.alert.deliveryId,
      attemptId: 'e2e-closed-rej',
      outcome: 'business_rejected',
      httpStatus: 200,
      businessCode: 19024,
    },
    deliveryToken,
  );
  await svc('delete_data_health_check', { checkId: closedCheck.id });
  const lateAfterDelete = await svcRaw(
    'record_data_health_alert_delivery',
    {
      alertId: closedEval.alert.alertId,
      deliveryId: closedEval.alert.deliveryId,
      attemptId: 'e2e-closed-late-unknown',
      outcome: 'disconnect_after_send',
    },
    deliveryToken,
  );
  assert.equal(lateAfterDelete.status, 409);
  assert.equal(lateAfterDelete.json.reason, 'check_deleted_alert_closed');

  // Round-4 P2 E2E: Closed deleted-check `rejected` rows MUST be excluded BEFORE LIMIT on BOTH
  // small pages (`limit=1`) and full 200-row closed backlog pages across `rejected` and mixed sweeps!
  const activeClosedRouteRejCheck = await svc<{ id: string }>('register_data_health_check', {
    name: 'telemetry-active-rejected-same-route',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:e2e-closed',
  });
  const activeClosedRouteRejEval = await svc<{ alert: { alertId: string; deliveryId: string } }>(
    'evaluate_data_health_check',
    { checkId: activeClosedRouteRejCheck.id },
  );
  await svc(
    'record_data_health_alert_delivery',
    {
      alertId: activeClosedRouteRejEval.alert.alertId,
      deliveryId: activeClosedRouteRejEval.alert.deliveryId,
      attemptId: 'e2e-active-rej-1',
      outcome: 'business_rejected',
      httpStatus: 200,
      businessCode: 19024,
    },
    deliveryToken,
  );

  const activeClosedRoutePendingCheck = await svc<{ id: string }>('register_data_health_check', {
    name: 'telemetry-active-pending-same-route',
    kind: 'freshness',
    target: { kind: 'pipeline', pipelineId: randomUUID() },
    config: { maxStalenessSeconds: 60 },
    egressTarget: 'feishu:e2e-closed',
  });
  const activeClosedRoutePendingEval = await svc<{ alert: { alertId: string; deliveryId: string } }>(
    'evaluate_data_health_check',
    { checkId: activeClosedRoutePendingCheck.id },
  );

  // Small-page (limit=1) HTTP sweeps MUST immediately skip older closed deleted-check alert!
  for (const activeOnly of [false, true]) {
    const httpRej1 = await svc<{ items: Array<{ id: string }> }>('sweep_data_health_alert_backlog', {
      states: ['rejected'],
      egressTarget: 'feishu:e2e-closed',
      activeOnly,
      limit: 1,
    });
    assert.deepEqual(
      httpRej1.items.map(i => i.id),
      [activeClosedRouteRejEval.alert.alertId],
    );
    const httpMixed1 = await svc<{ items: Array<{ id: string }> }>('sweep_data_health_alert_backlog', {
      states: ['pending', 'rejected'],
      egressTarget: 'feishu:e2e-closed',
      activeOnly,
      limit: 1,
    });
    assert.deepEqual(
      httpMixed1.items.map(i => i.id),
      [activeClosedRouteRejEval.alert.alertId],
    );
  }

  // Full-page (1 real + 199 synthetic older closed deleted-check rows = 200 closed rows):
  // HTTP sweeps MUST exclude all 200 closed rows BEFORE LIMIT!
  await db.query(
    `INSERT INTO ${schema}.data_health_alerts (
       id, owner, ontology, check_id, check_name, evaluation_id, notification_id,
       delivery_id, egress_target, delivery_state, delivery_attempt_count,
       last_delivery_attempt_id, delivery_http_status, delivery_business_code,
       last_delivery_attempt_at, delivered_at,
       dedup_key, alert_sequence, status, previous_status, reason_code,
       measured_value, threshold, message, suppressed_count, cooldown_until,
       details, emitted_at, last_seen_at
     )
     SELECT
       gen_random_uuid(), $1, $2, NULL, 'e2e-closed-synth-' || gs, NULL, gen_random_uuid(),
       'dh_del_e2e_closed_' || lpad(gs::text, 4, '0'), 'feishu:e2e-closed', 'rejected', 1,
       'e2e-closed-synth-att-' || gs, 200, '19024',
       ('2026-01-01T00:00:00.000Z'::timestamptz + make_interval(secs => gs)), NULL,
       'data_health:' || $2 || ':e2e-deleted:' || gs, 1, 'error', NULL, 'CHECK_EVALUATION_ERROR',
       NULL, NULL, 'Synthetic closed deleted-check alert #' || gs, 0,
       ('2026-01-01T00:05:00.000Z'::timestamptz + make_interval(secs => gs)),
       '{}'::jsonb,
       ('2026-01-01T00:00:00.000Z'::timestamptz + make_interval(secs => gs)),
       ('2026-01-01T00:00:00.000Z'::timestamptz + make_interval(secs => gs))
     FROM generate_series(1, 199) AS gs`,
    [principal.owner, e2eOntology.id],
  );

  for (const activeOnly of [false, true]) {
    const httpRej200 = await svc<{ items: Array<{ id: string }> }>('sweep_data_health_alert_backlog', {
      states: ['rejected'],
      egressTarget: 'feishu:e2e-closed',
      activeOnly,
      limit: 200,
    });
    assert.deepEqual(
      httpRej200.items.map(i => i.id),
      [activeClosedRouteRejEval.alert.alertId],
    );
    const httpMixed200 = await svc<{ items: Array<{ id: string }> }>('sweep_data_health_alert_backlog', {
      states: ['pending', 'delivery_unknown', 'rejected'],
      egressTarget: 'feishu:e2e-closed',
      activeOnly,
      limit: 200,
    });
    assert.deepEqual(
      httpMixed200.items.map(i => i.id),
      [activeClosedRouteRejEval.alert.alertId, activeClosedRoutePendingEval.alert.alertId],
    );
  }

  // Historical closed deleted-check alert STILL readable via `list_data_health_alerts`!
  const histClosedList = await svc<{ items: Array<{ id: string; checkId: string | null; deliveryState: string }> }>(
    'list_data_health_alerts',
    { egressTarget: 'feishu:e2e-closed', deliveryState: 'rejected', limit: 200 },
  );
  assert.equal(histClosedList.items.length, 200);
  assert.ok(histClosedList.items.some(a => a.id === closedEval.alert.alertId && a.checkId === null));

  // 8. Hard Zero-LLM invariant proof across entire compiled gateway E2E!
  assert.equal(llmCalls, 0);
  assert.equal(egressCalls, 0);
});
