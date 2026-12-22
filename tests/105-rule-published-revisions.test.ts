import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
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
  const manager = { ...principal, owner: 'other-tenant-manager' };
  await setGrants(f.db, principal.owner, [...grants, { resource: document.id, permission: 'manage_definition' }]);
  await setGrants(f.db, reader.owner, grants);
  await setGrants(f.db, member.owner, grants);
  await setGrants(f.db, manager.owner, [...grants, { resource: document.id, permission: 'manage_definition' }]);
  const access = await Access.load(f.db, principal);
  return { ...f, model, access, grants, reader, member, manager, objects: new Objects(f.db, model, access) };
}

async function gateway(t: TestContext, f: Awaited<ReturnType<typeof installation>>) {
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token,
  });
  const identities = new Map([
    [token, principal], [token + '-reader', f.reader], [token + '-member', f.member],
    [token + '-manager', f.manager],
    [token + '-read-only', { ...principal, scopes: ['ontology:read'] }],
    [token + '-write-only', { ...principal, scopes: ['ontology:write'] }],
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
  const endpoint = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const call = async <T = any>(operation: string, input: unknown, expected = 200, credential = token): Promise<T> => {
    const response = await fetch(endpoint + '/ontology/services/' + operation, {
      method: 'POST', headers: { authorization: 'Bearer ' + credential, 'content-type': 'application/json' },
      body: JSON.stringify(input),
    });
    const result = await response.json();
    assert.equal(response.status, expected, JSON.stringify(result));
    if (expected === 200 && historyOperations.includes(operation)) {
      assert.equal(response.headers.get('cache-control'), 'private, no-store');
    }
    return result as T;
  };
  return Object.assign(call, { endpoint });
}

const historyOperations = [
  'list_workflow_revisions', 'get_workflow_revision', 'diff_workflow_revisions', 'list_workflow_publications',
];
type Fixture = Awaited<ReturnType<typeof installation>>;
const indexer = (f: Fixture) => new Automation(f.db, f.metadata, f.capabilities.actions);
const publish = (id: string, revision: number) => ({ id, revision, targetType });
const rollback = (id: string, revision: number, expectedGeneration: string) => ({
  ...publish(id, revision), expectedGeneration, requestId: randomUUID(),
});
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

  await call('save_workflow', { ...body('pending draft'), id: equivalent.id, revision: 2 });
  const rollbackRequest = rollback(equivalent.id, 1, '2');
  const restore = await call('rollback_workflow', rollbackRequest);
  assert.deepEqual(restore, { id: equivalent.id, revision: 1, previousRevision: 2, generation: '3',
    sourceGeneration: '1', requestId: rollbackRequest.requestId, targetType, release: staged.model.release,
    bodyDigest: after.bodyDigest });
  await addTrigger(staged, 'restored');
  assert.equal(await worker.scanObjectRules(), true);
  const restored = await runAndInspect(staged, worker, 'restored', equivalent.id, 1, 'baseline');
  assert.equal(restored.bodyDigest, after.bodyDigest);
  assert.deepEqual((await staged.db.query(
    `SELECT revision,body->'steps'->0->'input'->'marker'->>'literal' AS marker FROM ${staged.db.schema}.workflow_revisions
     WHERE workflow_id=$1 ORDER BY revision`, [equivalent.id])).rows, [
    { revision: 1, marker: 'baseline' }, { revision: 2, marker: 'edited' }, { revision: 3, marker: 'pending draft' },
  ]);
  const runView = (await call('workflow_runs', {})).items.find((run: { object: { id: string } }) => run.object?.id === 'restored');
  assert.equal(runView.workflowRevision, 1);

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
    pairedEffect: after.steps, publishedRevisions: [1, 2, 1], rollback: restore, unpublishedEffectsBeforeRecovery: 0 }));
});

test('scoped published Rules use the resolved Ontology and preserve a co-hosted legacy binding', async t => {
  t.mock.method(console, 'info', () => {});
  setMode(t, 'legacy');
  const f = await installation(t);
  const cohostDocument = { ...f.model.document, id: 'CoHostedFixture' };
  await setGrants(f.db, 'publisher', [f.model.document.id, cohostDocument.id].map(resource =>
    ({ resource, permission: 'manage_definition' as const })));
  const publisher = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const cohostModel = await f.metadata.publish(cohostDocument, f.capabilities, publisher);
  await setGrants(f.db, principal.owner, [...f.grants, ...businessGrants(cohostModel),
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: cohostModel.document.id, permission: 'edit_definition' }]);
  const access = await Access.load(f.db, principal);
  const cohost = { ...f, model: cohostModel, access, objects: new Objects(f.db, cohostModel, access) };
  const key = 'FOUNDRY_RULE_PUBLISHED_WORKFLOW_ONTOLOGIES';
  const prior = process.env[key];
  t.after(() => {
    if (prior === undefined) delete process.env[key];
    else process.env[key] = prior;
  });
  process.env[key] = f.model.document.id;
  const company = await gateway(t, f);
  const other = await gateway(t, cohost);
  const worker = indexer(f);
  const target = await company('save_workflow', body('published'));
  await company('save_rule', binding(target.id), 409);
  await company('publish_workflow', publish(target.id, 1));
  await company('save_workflow', { ...body('unpublished draft'), id: target.id, revision: 1 });
  await company('save_rule', binding(target.id));
  const legacy = await other('save_workflow', body('legacy'));
  await other('save_rule', binding(legacy.id));
  await addTrigger(f, 'scoped');
  await addTrigger(cohost, 'cohost');
  assert.equal(await worker.scanObjectRules(true), true);
  assert.equal(await worker.scanObjectRules(true), true);
  assert.equal(await worker.runOne(), true);
  assert.equal(await worker.runOne(), true);
  assert.equal(await worker.runOne(), false);
  const [selected] = await storedRuns(f, 'scoped');
  const [untouched] = await storedRuns(cohost, 'cohost');
  assert.ok(selected && untouched);
  assert.deepEqual([selected.ontology, selected.workflow_revision], [f.model.document.id, 1]);
  assert.deepEqual([untouched.ontology, untouched.workflow_revision], [cohostModel.document.id, null]);
  assert.equal((await receipt(f, 'scoped')).properties.marker, 'published');
  assert.equal((await receipt(cohost, 'cohost')).properties.marker, 'legacy');
  process.env[key] = f.model.document.id + ',';
  assert.throws(() => indexer(f));
  process.env[key] = f.model.document.id;
  process.env[mode] = 'published-v1';
  assert.throws(() => indexer(f), /requires legacy process-wide resolution/);
});

test('publication ABA during a process scan retries before queueing and a dwell run keeps its selected revision', async t => {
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
      await call('rollback_workflow', rollback(initial.id, 1, '2'));
    }
    return query(sql, values, client);
  });
  assert.equal(await worker.scanProcessRules(true), true);
  assert.equal(injected, true);
  assert.deepEqual(await storedRuns(f, 'dwell'), []);
  assert.deepEqual(await pointer(), cursorBefore);
  await call('publish_workflow', publish(initial.id, draft.revision));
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

test('Gateway rollback fences competing writes and preserves immutable receipts across aborts and retries', async t => {
  setMode(t, 'published-v1');
  const f = await installation(t);
  const call = await gateway(t, f);
  const { id } = await call('save_workflow', body('A'));
  const save = (marker: string, revision: number) => call('save_workflow', { ...body(marker), id, revision });
  await call('publish_workflow', publish(id, 1));
  await save('never published', 1);
  await save('B', 2);
  await call('publish_workflow', publish(id, 3));
  await save('current draft', 3);

  const head = async () => (await f.db.query(`SELECT revision,body,published_revision,published_body,publication_generation::text
    FROM ${f.db.schema}.workflows WHERE id=$1`, [id])).rows[0]!;
  const history = async () => (await f.db.query(`SELECT kind,generation::text,actor,previous_revision,revision,
    body_digest,source_generation::text FROM ${f.db.schema}.workflow_publications WHERE workflow_id=$1 ORDER BY generation`,
    [id])).rows;
  const before = await head();
  const baselineAudit = await history();
  const restoreA = rollback(id, 1, '2');
  await call('rollback_workflow', restoreA, 403, token + '-member');
  await call('rollback_workflow', restoreA, 403, token + '-read-only');
  await call('rollback_workflow', restoreA, 404, token + '-manager');
  await call('rollback_workflow', { ...restoreA, targetType: 'RuleReceipt' }, 409);
  await call('rollback_workflow', rollback(id, 2, '2'), 409);
  await call('publish_workflow', publish(id, 1), 409);
  assert.deepEqual(await head(), before);
  assert.deepEqual(await history(), baselineAudit);

  await f.db.query(`CREATE FUNCTION ${f.db.schema}.abort_rollback_receipt() RETURNS trigger LANGUAGE plpgsql AS $$
    BEGIN RAISE EXCEPTION 'synthetic receipt failure'; END $$;
    CREATE TRIGGER abort_rollback_receipt BEFORE INSERT ON ${f.db.schema}.workflow_publications
    FOR EACH ROW WHEN (NEW.kind='rollback') EXECUTE FUNCTION ${f.db.schema}.abort_rollback_receipt()`);
  await call('rollback_workflow', restoreA, 500);
  assert.deepEqual(await head(), before);
  assert.deepEqual(await history(), baselineAudit);
  await f.db.query(`DROP TRIGGER abort_rollback_receipt ON ${f.db.schema}.workflow_publications`);

  const query = f.db.query.bind(f.db);
  function barrier() {
    let release!: () => void;
    const reached = new Promise<void>(resolve => { release = resolve; });
    return { reached, release };
  }
  async function race(
    first: () => Promise<unknown>, second: () => Promise<unknown>,
  ) {
    const firstAuditing = barrier();
    const secondLocking = barrier();
    let auditing = false;
    let contenderReachedLock = false;
    const hook = t.mock.method(f.db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
      if (!auditing && sql.includes('INSERT INTO') && sql.includes('.workflow_publications')) {
        auditing = true;
        firstAuditing.release();
        await secondLocking.reached;
      } else if (auditing && sql.includes('.workflows') && sql.includes('FOR UPDATE')) {
        contenderReachedLock = true;
        secondLocking.release();
      }
      return query(sql, values, client);
    });
    try {
      const result = first();
      await Promise.race([firstAuditing.reached, result.then(() => assert.fail('First write finished without recording an event'))]);
      const both = await Promise.all([result, second().finally(secondLocking.release)]);
      assert.ok(contenderReachedLock);
      return both;
    } finally {
      secondLocking.release();
      hook.mock.restore();
    }
  }
  const [receipt] = await race(() => call('rollback_workflow', restoreA),
    () => call('rollback_workflow', rollback(id, 1, '2'), 409));
  // A -> B -> A restores the revision number while leaving its old generation stale.
  await call('rollback_workflow', rollback(id, 3, '1'), 409);
  await call('rollback_workflow', { ...restoreA, revision: 4 }, 409);
  const sibling = await call('save_workflow', body('other Workflow'));
  await call('publish_workflow', publish(sibling.id, 1));
  assert.match(JSON.stringify(await call('rollback_workflow', { ...restoreA, id: sibling.id }, 409)), /different request/);

  const forward = rollback(id, 3, '3');
  const [forwardReceipt, replay] = await race(() => call('rollback_workflow', forward), () => call('rollback_workflow', forward));
  assert.deepEqual(replay, forwardReceipt);
  // Replaying a lost response after a later commit returns the historical receipt.
  assert.deepEqual(await call('rollback_workflow', restoreA), receipt);
  assert.equal((await head()).published_revision, 3);

  await race(() => call('publish_workflow', publish(id, 4)),
    () => call('rollback_workflow', rollback(id, 1, '4'), 409));
  await race(() => call('withdraw_workflow', { id, revision: 4 }),
    () => call('rollback_workflow', rollback(id, 1, '5'), 409));
  assert.equal((await call('workflows', {})).items.find((item: { id: string }) => item.id === id).publicationGeneration, '6');
  const restoreFromWithdrawal = rollback(id, 1, '6');
  let receiptConnection: Parameters<typeof query>[2];
  const loseCommitAck = t.mock.method(f.db, 'query', async (sql: string, values?: unknown[], client?: Parameters<typeof query>[2]) => {
    if (sql.includes('INSERT INTO') && sql.includes('.workflow_publications') && values?.includes(restoreFromWithdrawal.requestId))
      receiptConnection = client;
    const result = await query(sql, values, client);
    if (client && client === receiptConnection && sql === 'COMMIT') throw new Error('synthetic lost commit acknowledgement');
    return result;
  });
  await call('rollback_workflow', restoreFromWithdrawal, 500);
  loseCommitAck.mock.restore();
  const final = await head();
  const recoveredReceipt = await call('rollback_workflow', restoreFromWithdrawal);
  assert.equal(recoveredReceipt.generation, '7');
  assert.equal(recoveredReceipt.requestId, restoreFromWithdrawal.requestId);
  assert.deepEqual(await head(), final);
  assert.equal(final.published_revision, 1);
  assert.equal(final.publication_generation, '7');
  assert.equal(final.revision, before.revision);
  assert.deepEqual(final.body, before.body);
  const audit = await history();
  assert.deepEqual(audit.map(row => [row.kind, row.generation, row.previous_revision, row.revision, row.source_generation]), [
    ['publish', '1', null, 1, null], ['publish', '2', 1, 3, null], ['rollback', '3', 3, 1, '1'],
    ['rollback', '4', 1, 3, '2'], ['publish', '5', 3, 4, null], ['withdraw', '6', 4, null, null],
    ['rollback', '7', null, 1, '1'],
  ]);
  assert.ok(audit.every(row => row.actor === principal.owner));
  await assert.rejects(f.db.query(`UPDATE ${f.db.schema}.workflow_publications SET actor='changed' WHERE workflow_id=$1`, [id]),
    /append-only/);
  t.diagnostic(JSON.stringify({ workflow: id, release: f.model.release, rollback: receipt, forward: forwardReceipt, audit }));
});

test('historical snapshots without publication events do not establish rollback eligibility', async t => {
  setMode(t, 'published-v1');
  const f = await installation(t);
  const call = await gateway(t, f);
  const id = randomUUID();
  await f.db.query(`INSERT INTO ${f.db.schema}.workflows
    (id,owner,ontology,name,body,revision,published_body,published_revision,published_release,published_target)
    VALUES ($1,$2,$3,$4,$5,2,$6,1,$7,$8)`,
    [id, principal.owner, f.model.document.id, body('new').name, body('new'), body('old'), f.model.release, targetType]);
  await initializeAutomation(f.db);
  const worker = indexer(f);
  await call('save_rule', binding(id));
  await addTrigger(f, 'legacy-publication');
  assert.equal(await worker.scanObjectRules(true), true);
  assert.equal(await worker.runOne(), true);
  const [run] = await storedRuns(f, 'legacy-publication');
  assert.equal(run?.workflow_revision, 1);
  assert.equal(run?.state, 'completed');
  assert.equal((await receipt(f, 'legacy-publication')).properties.marker, 'old');
  await call('publish_workflow', publish(id, 2));
  assert.match(JSON.stringify(await call('rollback_workflow', rollback(id, 1, '1'), 409)), /no recorded publication/);
  assert.deepEqual((await f.db.query(`SELECT published_revision,publication_generation::text FROM ${f.db.schema}.workflows WHERE id=$1`,
    [id])).rows, [{ published_revision: 2, publication_generation: '1' }]);
});

test('rollback checks historical dependencies against the active Ontology release', async t => {
  setMode(t, 'published-v1');
  const f = await installation(t);
  const call = await gateway(t, f);
  const { id } = await call('save_workflow', body('A'));
  await call('publish_workflow', publish(id, 1));
  await call('save_workflow', { ...body('B'), id, revision: 1 });
  await call('publish_workflow', publish(id, 2));

  const compatible = structuredClone(f.model.document);
  compatible.version = '3';
  const successor = await f.metadata.publish(compatible, f.capabilities, f.publisher);
  const restored = await call('rollback_workflow', rollback(id, 1, '2'));
  assert.notEqual(successor.release, f.model.release);
  assert.equal(restored.release, successor.release);
  assert.equal(restored.generation, '3');
  const before = await f.db.query(`SELECT * FROM ${f.db.schema}.workflows WHERE id=$1`, [id]);

  const incompatible = structuredClone(compatible);
  incompatible.version = '4';
  incompatible.objectTypes[0]!.properties.name!.schema = { type: 'string', minLength: 2 };
  const drifted = await f.metadata.publish(incompatible, f.capabilities, f.publisher);
  const denied = await call('rollback_workflow', rollback(id, 2, '3'), 409);
  assert.match(JSON.stringify(denied), /Ontology workflow dependency changed/);
  assert.deepEqual((await f.db.query(`SELECT * FROM ${f.db.schema}.workflows WHERE id=$1`, [id])).rows, before.rows);
  assert.deepEqual((await f.db.query(`SELECT count(*)::int FROM ${f.db.schema}.workflow_publications WHERE workflow_id=$1`, [id])).rows,
    [{ count: 3 }]);
  t.diagnostic(JSON.stringify({ workflow: id, originalRelease: f.model.release, compatibleRelease: successor.release,
    incompatibleRelease: drifted.release, restored }));
});

test('Gateway history reads exact persisted revisions and rollback provenance with stable continuation', async t => {
  setMode(t, 'published-v1');
  const f = await installation(t);
  const call = await gateway(t, f);
  const { release } = f.model;
  const { id } = await call('save_workflow', body('first'));
  const selection = { id, release };
  const save = (marker: string, revision: number) => call('save_workflow', { ...body(marker), id, revision });
  await call('publish_workflow', publish(id, 1));
  await save('second', 1);
  await call('publish_workflow', publish(id, 2));
  await save('third', 2);
  const request = rollback(id, 1, '2');
  const receipt = await call('rollback_workflow', request);
  assert.deepEqual(await call('rollback_workflow', request), receipt);

  const revisions = await call('list_workflow_revisions', { ...selection, limit: 1 });
  assert.deepEqual([revisions.draftRevision, revisions.publishedRevision, revisions.publishedRelease], [3, 1, release]);
  assert.deepEqual(revisions.items.map((item: { revision: number }) => item.revision), [3]);
  assert.ok(revisions.cursor);
  const publications = await call('list_workflow_publications', { ...selection, limit: 1 });
  assert.deepEqual([publications.draftRevision, publications.publishedRevision, publications.publicationGeneration], [3, 1, '3']);
  assert.equal(publications.items[0].requestId, request.requestId);
  assert.equal(publications.items[0].sourceGeneration, '1');
  assert.ok(publications.cursor);

  await save('fourth', 3);
  await call('withdraw_workflow', { id, revision: 1 });
  const remainder = await call('list_workflow_revisions', { ...selection, limit: 2, cursor: revisions.cursor });
  assert.equal(remainder.draftRevision, 4);
  assert.equal(remainder.publishedRevision, null);
  assert.equal(remainder.cursor, null);
  const { rows: snapshots } = await f.db.query(`SELECT revision,body,body_digest,saved_by
    FROM ${f.db.schema}.workflow_revisions WHERE workflow_id=$1 AND revision <= 3 ORDER BY revision DESC`, [id]);
  assert.deepEqual([...revisions.items, ...remainder.items], snapshots.map(row => ({
    revision: row.revision, bodyDigest: row.body_digest, savedBy: row.saved_by,
  })));
  assert.deepEqual(await call('get_workflow_revision', { ...selection, revision: 1 }), {
    ...selection, revision: 1, body: snapshots[2]!.body, bodyDigest: digest(snapshots[2]!.body), savedBy: principal.owner,
  });
  const comparison = await call('diff_workflow_revisions', { ...selection, fromRevision: 1, toRevision: 3 });
  assert.equal(comparison.fromDigest, snapshots[2]!.body_digest);
  assert.equal(comparison.toDigest, snapshots[0]!.body_digest);
  assert.deepEqual(comparison.changes.find((entry: {path: string}) => entry.path.endsWith('/marker/literal')),
    { path: '/steps/0/input/marker/literal', before: 'first', after: 'third' });
  assert.deepEqual((await call('diff_workflow_revisions', { ...selection, fromRevision: 1, toRevision: 1 })).changes, []);
  await call('diff_workflow_revisions', { ...selection, fromRevision: 1, toRevision: 99 }, 404);
  await call('get_workflow_revision', { ...selection, revision: 99 }, 404);

  const continuation = await call('list_workflow_publications', { ...selection, cursor: publications.cursor });
  assert.equal(continuation.publicationGeneration, '4');
  assert.equal(continuation.cursor, null);
  const { rows: events } = await f.db.query(`SELECT generation::text, kind, actor,
    previous_revision, revision, body_digest, release, target_type, source_generation::text, request_id,
    extract(epoch FROM recorded_at)::text AS recorded_epoch
    FROM ${f.db.schema}.workflow_publications WHERE workflow_id=$1 ORDER BY workflow_publications.generation DESC`, [id]);
  const latest = await call('list_workflow_publications', selection);
  assert.deepEqual(latest.items.slice(1), [...publications.items, ...continuation.items]);
  assert.deepEqual(latest.items, events.map(row => ({
    generation: row.generation, kind: row.kind, actor: row.actor, previousRevision: row.previous_revision,
    revision: row.revision, bodyDigest: row.body_digest, release: row.release, targetType: row.target_type,
    sourceGeneration: row.source_generation, requestId: row.request_id,
    recordedAt: new Date(Number(row.recorded_epoch.split('.')[0]) * 1000).toISOString()
      .replace(/\d{3}Z$/, row.recorded_epoch.split('.')[1] + 'Z'),
  })));
  await call('list_workflow_publications', { ...selection, cursor: revisions.cursor }, 400);
  await call('list_workflow_revisions', { ...selection, limit: 101 }, 400);
  await call('list_workflow_revisions', { ...selection, cursor: 'bad-cursor' }, 400);
  for (const [operation, input] of [
    ['list_workflow_revisions', selection],
    ['get_workflow_revision', { ...selection, revision: 1 }],
    ['diff_workflow_revisions', { ...selection, fromRevision: 1, toRevision: 3 }],
    ['list_workflow_publications', selection],
  ] as const) {
    await call(operation, input, 404, token + '-manager');
    await call(operation, input, 403, token + '-write-only');
  }
  assert.equal((await call('get_workflow_revision', { ...selection, revision: 1 }, 200, token + '-read-only')).savedBy, principal.owner);
  const other = await call('save_workflow', body('other owner'), 200, token + '-manager');
  await call('list_workflow_revisions', { id: other.id, release, cursor: revisions.cursor }, 400, token + '-manager');
  const mcp = await fetch(call.endpoint + '/mcp/admin', {
    method: 'POST',
    headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
    body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method: 'tools/list', params: {} }),
  });
  assert.equal(mcp.status, 200);
  const { result } = await mcp.json() as { result: { tools: {name: string}[] } };
  const tools = new Set(result.tools.map(tool => tool.name));
  assert.ok(tools.has('ontology_publish_workflow'));
  for (const operation of historyOperations) assert.ok(!tools.has('ontology_' + operation));

  const compatible = structuredClone(f.model.document);
  compatible.version = '3';
  const successor = await f.metadata.publish(compatible, f.capabilities, f.publisher);
  const newSelection = { id, release: successor.release };
  await call('list_workflow_revisions', selection, 409);
  await call('get_workflow_revision', { ...selection, revision: 1 }, 409);
  await call('diff_workflow_revisions', { ...selection, fromRevision: 1, toRevision: 2 }, 409);
  await call('list_workflow_publications', selection, 409);
  await call('list_workflow_publications', { ...newSelection, cursor: publications.cursor }, 400);
  const restored = await call('rollback_workflow', rollback(id, 1, '4'));
  const final = await call('list_workflow_publications', newSelection);
  assert.equal(final.items[0].generation, restored.generation);
  assert.equal(final.items[0].release, successor.release);
  assert.equal(final.items.find((event: {generation: string}) => event.generation === restored.sourceGeneration).release, release);

  const otherOntology = { ...compatible, id: 'OtherWorkflowHistory', version: '1' };
  const managementGrant = { resource: otherOntology.id, permission: 'manage_definition' as const };
  await setGrants(f.db, f.publisher.principal.owner, [
    { resource: compatible.id, permission: 'manage_definition' }, managementGrant,
  ]);
  const alternate = await f.metadata.publish(otherOntology, f.capabilities, f.publisher);
  await setGrants(f.db, principal.owner, [...f.grants, managementGrant]);
  await call('get_workflow_revision', { _ontology: otherOntology.id, id, release: alternate.release, revision: 1 }, 404);
  await call('get_workflow_revision', { _ontology: otherOntology.id, id, release: successor.release, revision: 1 }, 409);
});

test('Gateway history keeps missing and retained legacy records distinct and bounds comparisons', async t => {
  setMode(t, 'legacy');
  const f = await installation(t);
  const legacy = await gateway(t, f);
  const id = randomUUID();
  const selection = { id, release: f.model.release };
  await legacy('list_workflow_revisions', selection, 404);
  await f.db.query(`INSERT INTO ${f.db.schema}.workflows
    (id,owner,ontology,name,body,revision,published_body,published_revision,published_release,published_target)
    VALUES ($1,$2,$3,$4,$5,4,$6,2,$7,$8)`,
    [id, principal.owner, f.model.document.id, body('draft').name, body('draft'), body('published'), f.model.release, targetType]);
  setMode(t, 'published-v1');
  const call = await gateway(t, f);
  assert.deepEqual(await call('list_workflow_revisions', selection), {
    ...selection, draftRevision: 4, publishedRevision: 2, publishedRelease: f.model.release, items: [], cursor: null,
  });
  assert.deepEqual((await call('list_workflow_publications', selection)).items, []);
  await call('get_workflow_revision', { ...selection, revision: 2 }, 404);
  await call('save_workflow', { ...body('next'), id, revision: 4 });
  const retained = await call('get_workflow_revision', { ...selection, revision: 2 });
  assert.deepEqual(retained, { ...selection, revision: 2, body: body('published'),
    bodyDigest: digest(body('published')), savedBy: null });
  assert.deepEqual((await call('list_workflow_publications', selection)).items, []);
  await call('get_workflow_revision', { ...selection, revision: 3 }, 404);

  const largeBody = (literal: unknown) => ({
    ...body('ordinary'), steps: [{ ...body('ordinary').steps[0], input: { id: { property: 'id' }, marker: { literal } } }],
  });
  await call('save_workflow', { ...largeBody('b'.repeat(70_000)), id, revision: 5 });
  await call('save_workflow', { ...largeBody('c'.repeat(140_000)), id, revision: 6 });
  await call('save_workflow', { ...largeBody(Object.fromEntries(Array.from({ length: 65 }, (_, i) => [i, 0]))), id, revision: 7 });
  await call('save_workflow', { ...largeBody(Object.fromEntries(Array.from({ length: 65 }, (_, i) => [i, 1]))), id, revision: 8 });
  for (const [fromRevision, toRevision] of [[5, 6], [6, 7], [8, 9]]) {
    const rejected = await call('diff_workflow_revisions', { ...selection, fromRevision, toRevision }, 409);
    assert.match(JSON.stringify(rejected), /size or complexity limit/);
    assert.ok(JSON.stringify(rejected).length < 200);
  }
});

test('online activation keeps the selected publication through a workflow rollback and runs each queued Action once', async t => {
  const f = await installation(t);
  const worker = indexer(f);
  const { id } = await worker.workflow(f.access, f.model, body('original'));
  const submit = async (revision: number, name: string) => {
    await addTrigger(f, name);
    return worker.runPublishedWorkflow(f.access, f.model, {
      workflow: id, revision, requestId: randomUUID(), object: { type: targetType, id: name },
    });
  };
  await worker.publishWorkflow(f.access, f.model, publish(id, 1));
  await submit(1, 'before');
  await worker.workflow(f.access, f.model, { ...body('candidate'), id, revision: 1 });
  await worker.publishWorkflow(f.access, f.model, publish(id, 2));
  await submit(2, 'during');
  await worker.rollbackWorkflow(f.access, f.model, rollback(id, 1, '2'));
  await submit(1, 'after');
  const read = async () => (await f.db.query(
    `SELECT * FROM ${f.db.schema}.workflow_runs WHERE workflow_id=$1 ORDER BY publication_generation`, [id],
  )).rows;
  const original = await read();
  assert.deepEqual(original.map(r => [r.workflow_revision, r.publication_generation]), [[1, '1'], [2, '2'], [1, '3']]);
  const document = structuredClone(f.model.document);
  document.version = '3';
  document.objectTypes[0]!.properties.extra = { description: 'Optional field', schema: { type: 'string' }, required: false };
  const next = await f.metadata.publish(document, f.capabilities, f.publisher, undefined, { online: true });
  assert.deepEqual(await read(), original.map(r => ({ ...r, release: next.release })));
  for (const _ of original) assert.equal(await worker.runOne(), true);
  assert.equal(await worker.runOne(), false);
  assert.deepEqual((await read()).map(r => r.state), ['completed', 'completed', 'completed']);
  for (const [key, marker] of [['before', 'original'], ['during', 'candidate'], ['after', 'original']] as const)
    assert.equal((await new Objects(f.db, next, f.access).read({ type: 'RuleReceipt', id: key })).properties.marker, marker);
  assert.equal((await f.db.query(`SELECT 1 FROM ${f.db.schema}.workflow_steps WHERE result IS NOT NULL`)).rowCount, 3);
});

test('online activation refuses to move leased, frozen, stale or incompatible work and rolls back the entire queue', async t => {
  const f = await installation(t);
  const worker = indexer(f);
  const { id } = await worker.workflow(f.access, f.model, body('original'));
  await worker.publishWorkflow(f.access, f.model, publish(id, 1));
  for (const key of ['first', 'second']) {
    await addTrigger(f, key);
    await worker.runPublishedWorkflow(f.access, f.model, {
      workflow: id, revision: 1, requestId: randomUUID(), object: { type: targetType, id: key },
    });
  }
  const [second] = await storedRuns(f, 'second');
  const document = structuredClone(f.model.document);
  document.version = '3';
  const prepared = await f.metadata.prepare(document, f.capabilities, f.publisher);
  const blocked = async (release = prepared.release) => {
    await assert.rejects(f.metadata.activate(release, f.capabilities, f.publisher, undefined, { online: true }),
      /unfinished workflows/);
    assert.equal((await f.metadata.active()).release, f.model.release);
    assert.equal((await storedRuns(f, 'first'))[0]?.release, f.model.release);
  };
  await f.db.transaction(async client => {
    await f.db.query(`SELECT 1 FROM ${f.db.schema}.workflow_runs WHERE id=$1 FOR UPDATE`, [second!.id], client);
    await assert.rejects(f.metadata.activate(prepared.release, f.capabilities, f.publisher, undefined, { online: true }),
      /busy Workflow claims/);
  });
  for (const state of ['working', 'waiting-proposal', 'waiting-approval', 'failed']) {
    await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET state=$2 WHERE id=$1`, [second!.id, state]);
    await blocked();
  }
  await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET state='pending',step=1 WHERE id=$1`, [second!.id]);
  await blocked();
  await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET step=0, release=$2 WHERE id=$1`, [second!.id, prepared.release]);
  await blocked();
  await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET release=$2 WHERE id=$1`, [second!.id, f.model.release]);
  const incompatible = structuredClone(document);
  incompatible.version = '4';
  const create = incompatible.actionTypes[0]!.rules![0]!;
  assert.equal(create.op, 'createObject');
  create.properties.marker = { literal: 'changed' };
  const drift = await f.metadata.prepare(incompatible, f.capabilities, f.publisher);
  await blocked(drift.release);
  const changedBindings = { describe: () => ({
    ...f.model.bindings, functions: { ...f.model.bindings.functions, ReadInventory: digest('replacement') },
  }) };
  const rebound = await f.metadata.prepare(document, changedBindings, f.publisher);
  await assert.rejects(f.metadata.activate(rebound.release, changedBindings, f.publisher, undefined, { online: true }),
    /unfinished workflows/);
  assert.equal((await f.metadata.active()).release, f.model.release);
  await f.db.query(`INSERT INTO ${f.db.schema}.workflow_steps(run_id,position,action,input,requirements,request_id)
    VALUES ($1,0,'WriteRuleReceipt','{}','[]','frozen')`, [second!.id]);
  await blocked();
});

test('a process dwell run on the identical direct predecessor retains its deadline and trigger across an online switch', async t => {
  setMode(t, 'legacy');
  const f = await installation(t);
  const worker = indexer(f);
  const { id } = await worker.workflow(f.access, f.model, body('deferred'));
  await worker.rule(f.access, f.model, {
    name: 'Delayed process', enabled: true, workflow: id,
    process: { type: 'TestRecordStateLog', from: 'open', to: 'ready', dwellSeconds: 3600 },
  });
  await addTrigger(f, 'queued', 'queued', 'open');
  await f.objects.edit({ type: targetType, id: 'queued' }, 1, { state: 'ready' });
  await worker.scanProcessRules(true);
  const [original] = await storedRuns(f, 'queued');
  assert.ok(original?.process_trigger);
  assert.equal(original.workflow_revision, null);
  const same = await f.metadata.publish(f.model.document, f.capabilities, f.publisher, undefined, { online: true });
  assert.equal(same.digest, f.model.digest);
  assert.notEqual(same.release, f.model.release);
  // Restore the exact stranded release pointer produced by an older engine.
  await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET release=$2 WHERE id=$1`, [original.id, f.model.release]);
  const next = await f.metadata.publish({ ...same.document, version: '3' }, f.capabilities, f.publisher, undefined, { online: true });
  assert.deepEqual(await storedRuns(f, 'queued'), [{ ...original, release: next.release }]);
  assert.equal(await worker.runOne(), false);
  await f.db.query(`UPDATE ${f.db.schema}.workflow_runs SET available_at=now() WHERE id=$1`, [original.id]);
  assert.equal(await worker.runOne(), true);
  assert.equal((await storedRuns(f, 'queued'))[0]?.state, 'completed');
  assert.equal((await new Objects(f.db, next, f.access).read({ type: 'RuleReceipt', id: 'queued' })).properties.marker, 'deferred');
});
