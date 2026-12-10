import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test, type TestContext } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { digest } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Automation, initializeAutomation } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture, principal } from './platform-fixture.js';

const mode = 'FOUNDRY_RULE_WORKFLOW_RESOLUTION';
function setMode(t: TestContext, value: string) {
  const prior = process.env[mode];
  t.after(() => {
    if (prior === undefined) delete process.env[mode];
    else process.env[mode] = prior;
  });
  process.env[mode] = value;
}
const token = 'synthetic-rule-revision-token'.repeat(2);
const targetType = 'TestRecord';
const binding = (workflow: string) => ({
  name: 'Synthetic object trigger',
  workflow,
  query: { type: targetType, where: { name: 'trigger' } },
  enabled: true,
});
const body = (marker: string) => ({
  name: 'Synthetic workflow',
  steps: [{
    name: 'Write receipt', action: 'WriteRuleReceipt',
    input: { id: { property: 'id' }, marker: { literal: marker } },
  }],
});

async function installation(t: TestContext) {
  const f = await fixture();
  t.after(f.close);
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.objectTypes[0]!.properties.state = {
    description: 'Synthetic process state', schema: { type: 'string', enum: ['open', 'ready'] }, required: false,
  };
  document.objectTypes.push({
    apiName: 'RuleReceipt', displayName: 'Receipt', description: 'Isolated Rule effect',
    primaryKey: 'id', titleProperty: 'marker', interfaces: {},
    properties: {
      id: { description: 'ID', schema: { type: 'string' }, required: true },
      marker: { description: 'Marker', schema: { type: 'string' }, required: true },
    },
  });
  addProcessLogs(document, [{ type: targetType, property: 'state' }]);
  document.actionTypes.push({
    apiName: 'WriteRuleReceipt', description: 'Write one synthetic receipt',
    parameters: {
      type: 'object', properties: { id: { type: 'string' }, marker: { type: 'string' } },
      required: ['id', 'marker'], additionalProperties: false,
    },
    objectParameters: {}, submissionCriteria: [],
    rules: [{
      op: 'createObject', object: { type: 'RuleReceipt', id: { parameter: 'id' } },
      properties: { id: { parameter: 'id' }, marker: { parameter: 'marker' } },
    }],
    result: { type: 'RuleReceipt', id: { parameter: 'id' } },
  });
  const model = await f.metadata.publish(document, f.capabilities, f.publisher);
  const grants = [...businessGrants(model), { resource: document.id, permission: 'edit_definition' as const }];
  const reader = { ...principal, owner: 'other-tenant' };
  const member = { ...principal, owner: 'author-without-publish' };
  await setGrants(f.db, principal.owner, [...grants, { resource: document.id, permission: 'manage_definition' }]);
  await setGrants(f.db, reader.owner, grants);
  await setGrants(f.db, member.owner, grants);
  const access = await Access.load(f.db, principal);
  return { ...f, model, access, grants, reader, member, objects: new Objects(f.db, model, access) };
}

async function gateway(t: TestContext, f: Awaited<ReturnType<typeof installation>>) {
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token,
  });
  const identities = new Map([
    [token, principal], [token + '-reader', f.reader], [token + '-member', f.member],
    [token + '-read-only', { ...principal, scopes: ['ontology:read'] }],
  ]);
  const host = createHostApp(config, f.db, { ...f.capabilities, projectTaskResult: result => result },
    f.model.document.id, async supplied => {
      const identity = identities.get(supplied);
      if (!identity) throw new Error('Unauthorized');
      return identity;
    }, undefined, { licenseGate: false, warmKernel: false });
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  return async <T = any>(operation: string, input: unknown, expected = 200, credential = token): Promise<T> => {
    const endpoint = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
    const response = await fetch(endpoint + '/ontology/services/' + operation, {
      method: 'POST', headers: { authorization: 'Bearer ' + credential, 'content-type': 'application/json' },
      body: JSON.stringify(input),
    });
    const result = await response.json();
    assert.equal(response.status, expected, JSON.stringify(result));
    return result as T;
  };
}

type Fixture = Awaited<ReturnType<typeof installation>>;
const indexer = (f: Fixture) => new Automation(f.db, f.metadata, f.capabilities.actions);
const publish = (id: string, revision: number) => ({ id, revision, targetType });
const addTrigger = (f: Fixture, id: string, name = 'trigger', state?: 'open' | 'ready') =>
  f.objects.create({ type: targetType, id }, { id, name, ...(state ? { state } : {}) });
const receipt = (f: Fixture, id: string) => f.objects.read({ type: 'RuleReceipt', id });
const storedRuns = async (f: Fixture, id: string) => (await f.db.query(
  `SELECT id,owner,ontology,release,workflow_id,workflow_revision,body,scopes,state,step,available_at,
          process_trigger,object_ref FROM ${f.db.schema}.workflow_runs WHERE object_ref->>'id'=$1`, [id],
)).rows;
async function runAndInspect(f: Fixture, worker: Automation, objectId: string, workflowId: string,
  revision: number | null, marker: string) {
  assert.equal(await worker.runOne(), true);
  const [run, duplicate] = await storedRuns(f, objectId);
  assert.ok(run);
  assert.equal(duplicate, undefined);
  assert.equal(run.state, 'completed');
  assert.equal(run.step, 1);
  assert.deepEqual(
    [run.owner, run.ontology, run.release, run.workflow_id, run.workflow_revision, run.scopes],
    [principal.owner, f.model.document.id, f.model.release, workflowId, revision, principal.scopes],
  );
  if (revision !== null) {
    const { rows: [snapshot] } = await f.db.query(
      `SELECT body,body_digest FROM ${f.db.schema}.workflow_revisions
       WHERE workflow_id=$1 AND owner=$2 AND ontology=$3 AND revision=$4`,
      [workflowId, run.owner, run.ontology, revision],
    );
    assert.deepEqual(snapshot, { body: run.body, body_digest: digest(run.body) });
  }
  const { rows: steps } = await f.db.query(
    `SELECT s.action,s.input,a.result FROM ${f.db.schema}.workflow_steps s
     JOIN ${f.db.schema}.actions a ON a.owner=$2 AND a.request_id=s.request_id WHERE s.run_id=$1`,
    [run.id, principal.owner],
  );
  assert.deepEqual(steps, [{
    action: 'WriteRuleReceipt', input: { id: objectId, marker }, result: { type: 'RuleReceipt', id: objectId },
  }]);
  assert.equal((await receipt(f, objectId)).properties.marker, marker);
  return { bodyDigest: digest(run.body), definitionDigest: f.model.digest, trigger: run.object_ref, steps };
}

test('Gateway Rules preserve legacy effects, isolate drafts, block unpublished targets and recover by publication', async t => {
  t.mock.method(console, 'info', () => {});
  const legacy = await installation(t);
  const staged = await installation(t);
  setMode(t, 'legacy');
  const legacyCall = await gateway(t, legacy);
  const stagedLegacyCall = await gateway(t, staged);
  const legacyWorker = indexer(legacy);
  const pg = (await staged.db.query("SELECT current_setting('server_version_num')::int AS version")).rows[0]!;
  assert.equal(Math.floor(pg.version / 10000), 17);
  const old = await legacyCall('save_workflow', body('baseline'));
  const equivalent = await stagedLegacyCall('save_workflow', body('baseline'));
  const unpublished = await stagedLegacyCall('save_workflow', body('unpublished'));
  const legacyRule = await legacyCall('save_rule', binding(old.id));
  const stagedRule = await stagedLegacyCall('save_rule', binding(equivalent.id));
  const blockedRule = await stagedLegacyCall('save_rule', {
    ...binding(unpublished.id), query: { type: targetType, where: { name: 'blocked-trigger' } },
  });
  assert.deepEqual(legacyRule.query, stagedRule.query);
  assert.equal((await stagedLegacyCall('publish_workflow', publish(equivalent.id, 1))).revision, 1);

  // Recreate the pre-slice run table shape with the legacy bindings already present.
  await staged.db.query(`ALTER TABLE ${staged.db.schema}.workflow_runs DROP COLUMN workflow_revision`);
  await initializeAutomation(staged.db);
  await initializeAutomation(staged.db);
  assert.deepEqual((await staged.db.query(`SELECT data_type,is_nullable FROM information_schema.columns
    WHERE table_schema=$1 AND table_name='workflow_runs' AND column_name='workflow_revision'`, [staged.schema])).rows,
  [{ data_type: 'integer', is_nullable: 'YES' }]);

  process.env[mode] = 'published-v1';
  const call = await gateway(t, staged);
  const worker = indexer(staged);
  const blocked = await call('save_rule', binding(unpublished.id), 409);
  assert.match(JSON.stringify(blocked), /definition manager.*exact draft revision/i);
  const outside = await call('save_rule', binding(equivalent.id), 404, token + '-reader');
  assert.doesNotMatch(JSON.stringify(outside), /published revision/i);
  await call('save_rule', binding(equivalent.id), 403, token + '-read-only');
  const unauthorized = await call('save_workflow', body('unauthorized'), 200, token + '-member');
  await call('publish_workflow', publish(unauthorized.id, 1), 403, token + '-member');

  await addTrigger(legacy, 'paired');
  await addTrigger(staged, 'paired');
  assert.equal(await legacyWorker.scanObjectRules(true), true);
  assert.equal(await worker.scanObjectRules(true), true);
  const before = await runAndInspect(legacy, legacyWorker, 'paired', old.id, null, 'baseline');
  assert.equal(await worker.scanObjectRules(true), true);
  const after = await runAndInspect(staged, worker, 'paired', equivalent.id, 1, 'baseline');
  assert.deepEqual(after, before);

  await addTrigger(staged, 'blocked', 'blocked-trigger');
  assert.equal(await worker.scanObjectRules(true), true);
  const listed = (await call('rules', {})).items.find((rule: { id: string }) => rule.id === blockedRule.id);
  assert.equal(listed.status, 'blocked');
  assert.equal(listed.enabled, true);
  assert.match(listed.error, /publish an exact draft revision/i);
  assert.deepEqual(await storedRuns(staged, 'blocked'), []);
  assert.equal(await worker.runOne(), false);
  await assert.rejects(receipt(staged, 'blocked'));
  assert.deepEqual((await staged.db.query(
    `SELECT consecutive_failures,match_commit FROM ${staged.db.schema}.object_rules WHERE id=$1`, [blockedRule.id],
  )).rows, [{ consecutive_failures: 0, match_commit: null }]);

  const draft = await call('save_workflow', { ...body('edited'), id: equivalent.id, revision: 1 });
  assert.equal(draft.revision, 2);
  const stale = await call('publish_workflow', publish(equivalent.id, 1), 409);
  assert.match(JSON.stringify(stale), /draft changed/i);
  await assert.rejects(staged.db.transaction(async client => {
    await staged.db.query(`UPDATE ${staged.db.schema}.workflows SET published_revision=NULL WHERE id=$1`,
      [equivalent.id], client);
    await staged.db.query('SELECT 1/0', [], client);
  }), { code: '22012' });
  assert.deepEqual((await staged.db.query(`SELECT revision,published_revision FROM ${staged.db.schema}.workflows WHERE id=$1`,
    [equivalent.id])).rows, [{ revision: 2, published_revision: 1 }]);
  await addTrigger(staged, 'draft-isolated');
  // Avoid forcing the blocked binding past normal retry pacing.
  assert.equal(await worker.scanObjectRules(), true);
  await runAndInspect(staged, worker, 'draft-isolated', equivalent.id, 1, 'baseline');

  assert.equal((await call('publish_workflow', publish(equivalent.id, draft.revision))).revision, 2);
  await addTrigger(staged, 'published-edit');
  assert.equal(await worker.scanObjectRules(), true);
  await runAndInspect(staged, worker, 'published-edit', equivalent.id, 2, 'edited');

  const restore = await call('save_workflow', { ...body('baseline'), id: equivalent.id, revision: 2 });
  await call('publish_workflow', publish(equivalent.id, restore.revision));
  await addTrigger(staged, 'restored');
  assert.equal(await worker.scanObjectRules(), true);
  const restored = await runAndInspect(staged, worker, 'restored', equivalent.id, 3, 'baseline');
  assert.notEqual(restored.bodyDigest, after.bodyDigest);
  assert.deepEqual((await staged.db.query(
    `SELECT revision,body->'steps'->0->'input'->'marker'->>'literal' AS marker FROM ${staged.db.schema}.workflow_revisions
     WHERE workflow_id=$1 ORDER BY revision`, [equivalent.id])).rows, [
    { revision: 1, marker: 'baseline' }, { revision: 2, marker: 'edited' }, { revision: 3, marker: 'baseline' },
  ]);
  const runView = (await call('workflow_runs', {})).items.find((run: { object: { id: string } }) => run.object?.id === 'restored');
  assert.equal(runView.workflowRevision, 3);

  await call('publish_workflow', publish(unpublished.id, 1));
  for (let scan = 0; scan < 2 && !(await storedRuns(staged, 'blocked')).length; scan++) {
    assert.equal(await worker.scanObjectRules(true), true);
  }
  await runAndInspect(staged, worker, 'blocked', unpublished.id, 1, 'unpublished');
  const recovered = (await call('rules', {})).items.find((rule: { id: string }) => rule.id === blockedRule.id);
  assert.equal(recovered.status, undefined);
  assert.equal(recovered.error, null);
  assert.equal(await worker.runOne(), false);
  t.diagnostic(JSON.stringify({ pg: pg.version, bindings: { legacy: legacyRule.id, published: stagedRule.id, blocked: blockedRule.id },
    legacyRelease: legacy.model.release, stagedRelease: staged.model.release,
    definitionDigest: after.definitionDigest, pairedBodyDigest: after.bodyDigest,
    pairedEffect: after.steps, publishedRevisions: [1, 2, 3], unpublishedEffectsBeforeRecovery: 0 }));
});

test('publication drift during a process scan retries before queueing and a dwell run keeps its selected revision', async t => {
  t.mock.method(console, 'info', () => {});
  setMode(t, 'published-v1');
  const f = await installation(t);
  const call = await gateway(t, f);
  const worker = indexer(f);
  const initial = await call('save_workflow', body('initial'));
  await call('publish_workflow', publish(initial.id, 1));
  const rule = await call('save_rule', {
    name: 'Dwell binding', enabled: true, workflow: initial.id,
    process: { type: 'TestRecordStateLog', from: 'open', to: 'ready', dwellSeconds: 3600 },
  });
  const draft = await call('save_workflow', { ...body('selected'), id: initial.id, revision: 1 });
  await addTrigger(f, 'dwell', 'dwell', 'open');
  await f.objects.edit({ type: targetType, id: 'dwell' }, 1, { state: 'ready' });
  const query = f.db.query.bind(f.db);
  const pointer = async () => (await query(
    `SELECT process_commit,process_cursor FROM ${f.db.schema}.object_rules WHERE id=$1`, [rule.id],
  )).rows[0];
  const cursorBefore = await pointer();
  let injected = false;
  t.mock.method(f.db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
    if (!injected && sql.includes('.object_rules') && sql.includes('FOR UPDATE SKIP LOCKED')) {
      injected = true;
      await call('publish_workflow', publish(initial.id, draft.revision));
    }
    return query(sql, values, client);
  });
  assert.equal(await worker.scanProcessRules(true), true);
  assert.equal(injected, true);
  assert.deepEqual(await storedRuns(f, 'dwell'), []);
  assert.deepEqual(await pointer(), cursorBefore);
  assert.equal(await worker.scanProcessRules(true), true);
  const [queued] = await storedRuns(f, 'dwell');
  assert.equal(queued?.workflow_revision, 2);
  assert.equal(queued?.process_trigger.ruleId, rule.id);
  assert.ok(queued?.available_at.getTime() > Date.now());
  assert.equal(await worker.runOne(), false);

  const next = await call('save_workflow', { ...body('new-head'), id: initial.id, revision: 2 });
  await call('publish_workflow', publish(initial.id, next.revision));
  await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET available_at=now() WHERE id=$1`, [queued?.id]);
  await runAndInspect(f, worker, 'dwell', initial.id, 2, 'selected');
  assert.equal(await worker.runOne(), false);
  t.diagnostic(JSON.stringify({ rule: rule.id, queuedRevision: 2, currentPublication: 3, effect: 'selected' }));
});
