import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test, type TestContext } from 'node:test';
import { Conflict, NotFound, PermissionDenied } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Automation } from '../packages/runtime/automation.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { ontologyServices } from '../packages/runtime/services.js';
import { WorkflowMonitors } from '../packages/runtime/workflow-monitors.js';
import { Worker } from '../apps/worker/worker.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { fixture, principal } from './platform-fixture.js';

const targetType = 'TestRecord';
const org = 'monitor-team';
const reviewer = { ...principal, owner: 'independent-monitor-reviewer' };
const definition = (candidate: boolean) => ({
  name: candidate ? 'Copy v2' : 'Copy v1',
  steps: [{ name: 'Copy', action: 'CopyRecord', input: { id: { property: 'name' } } }],
});

async function setup(t: TestContext) {
  const { db, metadata, capabilities, publisher, model: original, close } = await fixture();
  t.after(close);
  const document = structuredClone(original.document);
  document.version = '2';
  document.actionTypes.push({
    apiName: 'CopyRecord', description: 'Create a synthetic record',
    parameters: { type:'object', properties: { id: { type:'string' } }, required: ['id'] },
    objectParameters: {}, submissionCriteria: [],
    rules: [{
      op:'createObject', object: { type:targetType, id: { parameter:'id' } },
      properties: { id: { parameter:'id' }, name: { parameter:'id' } },
    }],
    result: { type:targetType, id: { parameter:'id' } },
  });
  const model = await metadata.publish(document, capabilities, publisher);
  const grants = [...businessGrants(model), { resource:document.id, permission:'manage_definition' as const }];
  await setGrants(db, principal.owner, grants);
  await setGrants(db, reviewer.owner, grants);
  await new Organizations(db).create(await Access.load(db, principal), {
    id: org, displayName: 'Monitor Team', members: [{ memberOwner: reviewer.owner, role: 'admin' }],
  });
  const access = (await Access.load(db, principal)).forOrganization(org);
  const automation = new Automation(db, metadata, capabilities.actions);
  const { id } = await automation.workflow(access, model, definition(false));
  const publish = (revision: number) => automation.publishWorkflow(access, model, { id, revision, targetType });
  await publish(1);
  const input = { workflowId:id, baseRevision:1, candidateRevision:2, expectedGeneration:'2' };

  const submit = async (revision: number, draft = false) => {
    const object = { type:targetType, id:randomUUID() };
    await new Objects(db, model, access).create(object, { id:object.id, name:'copy-' + object.id });
    const request = { workflow:id, object, requestId:randomUUID() };
    return draft ? automation.run(access, model, request) : automation.runPublishedWorkflow(access, model, { ...request, revision });
  };
  const candidate = async () => {
    await automation.workflow(access, model, { ...definition(true), id, revision:1 });
    await publish(2);
  };
  const services = ontologyServices(db, metadata, { ...capabilities, projectTaskResult: result => result }, capabilities.functions,
    capabilities.effects, capabilities.actions, document.id);
  const configure = (enabled: boolean) => services.get('configure_workflow_monitor')!.invoke(principal, { ...input, enabled }, org);
  const inspect = (who = principal, organization: string | null = org): Promise<any> =>
    services.get('inspect_workflow_monitor')!.invoke(who, input, organization ?? undefined);
  const label = (runId: string, accepted: boolean, target = input, who = reviewer) => services.get('adjudicate_workflow_outcome')!
    .invoke(who, { ...target, runId, accepted }, org);
  const worker = () => new Worker(new Tasks(db, metadata), { async run() { throw new Error('Unexpected model execution'); } },
    undefined, undefined, undefined, undefined, new WorkflowMonitors(db, metadata, document.id));
  const due = () => db.query(`UPDATE ${db.schema}.workflow_monitor_schedule SET due_at=now() WHERE workflow_id=$1`, [id]);
  const run = async (revision: number, draft = false) => {
    const admitted = await submit(revision, draft);
    assert.equal(await automation.runOne(), true);
    return admitted.id;
  };
  const adoption = () => services.get('inspect_workflow_adoption')!.invoke(reviewer, input, org);
  return { db, model, id, input, configure, inspect, label, worker, due, run, candidate, publish, grants, submit, adoption };
}

test('Worker monitors business outcomes across restarts and reports one internal alert per generation', async t => {
  const { db, id, configure, inspect, label, worker, due, run, candidate, publish, submit } = await setup(t);
  await assert.rejects(inspect(), NotFound);
  await assert.rejects(configure(true), Conflict);
  const baseline: string[] = [];
  for (let i=0; i<3; i++) baseline.push(await run(1));
  await candidate();
  for (const runId of baseline) await label(runId, true);
  await assert.rejects(label(await run(2, true), true), NotFound);
  const runs: string[] = [];
  for (let i=0; i<3; i++) runs.push(await run(2));
  await label(runs[0]!, true);
  await assert.rejects(label(runs[0]!, false), Conflict);
  await label(runs[1]!, true);
  await configure(true);
  assert.equal((await inspect()).report, null);
  const tick = () => worker().runOne('workflow-monitor');
  assert.equal(await tick(), true);
  const insufficient = await inspect();
  assert.equal(insufficient.report.businessStatus, 'insufficient_evidence');
  assert.equal(insufficient.report.baseline.meanCostUsd, null);
  assert.equal(insufficient.alerts.some((a: any) => a.reason === 'business_acceptance'), false);
  assert.equal(await tick(), false);
  await label(runs[2]!, false);
  await due();
  assert.equal((await Promise.all([tick(),tick()])).filter(Boolean).length, 1);
  const first = await inspect();
  assert.equal(first.report.candidate.completed, 3);
  assert.equal(first.report.candidate.failureRate, 0);
  assert.equal(first.report.baseline.acceptanceRate, 1);
  assert.equal(first.report.candidate.acceptanceRate, 2/3);
  assert.equal(first.report.businessStatus, 'regression');
  assert.equal(first.report.rollback.requiresHumanApproval, true);
  assert.equal(first.alerts.filter((a: any) => a.reason === 'business_acceptance').length, 1);
  await due();
  await tick();
  assert.deepEqual((await inspect()).alerts, first.alerts);
  // Synthetic settlements on real completed runs. A draft run must not enter either cohort.
  await db.query(`WITH tagged AS (
      UPDATE ${db.schema}.workflow_runs SET proposal_task=gen_random_uuid()
      WHERE workflow_id=$1 AND state='completed' AND publication_generation IS NOT NULL
      RETURNING owner,release,proposal_task,workflow_revision
    )
    INSERT INTO ${db.schema}.execution_trace(owner,release,projection,task_id,event,requirements)
    SELECT owner,release,'fixture',proposal_task,jsonb_build_object(
      'kind','model-egress','route','workflow_step','ledgerStatus','settled','ledgerEntryId',gen_random_uuid(),
      'actualCostMicrousd',workflow_revision*1000),'[]'::jsonb FROM tagged`, [id]);
  await due();
  await tick();
  const priced = await inspect();
  assert.equal(priced.report.baseline.meanCostUsd, 0.001);
  assert.equal(priced.report.candidate.meanCostUsd, 0.002);
  assert.equal(priced.alerts.filter((a: any) => a.reason === 'settled_model_cost').length, 1);
  await configure(false);
  assert.equal((await inspect()).report, null);
  await due();
  assert.equal(await tick(), false);
  await configure(true);
  assert.equal((await inspect()).report, null);
  await tick();
  await assert.rejects(label((await submit(2)).id, false), NotFound);
  await publish(2);
  assert.equal((await inspect()).report, null);
  await due();
  await tick();
  assert.equal((await inspect()).stopped, 'stale_publication');
  await due();
  assert.equal(await tick(), false);
});

test('Only inspection and monitor ticks measure cohorts, once per observation', async t => {
  const { db, label, run, candidate, adoption, configure, worker, inspect } = await setup(t);
  const base = await run(1);
  await candidate();
  const current = await run(2);
  const sql = t.mock.method(db, 'query').mock;
  const metrics = () => sql.calls.filter(({ arguments: [statement] }) =>
    statement.includes('workflow_runs') && statement.includes('execution_trace')).length;
  await label(base, true);
  await label(current, false);
  assert.equal(metrics(), 0);
  await configure(true);
  assert.equal(metrics(), 0);
  const report = await adoption();
  assert.equal(metrics(), 1);
  assert.partialDeepStrictEqual(report, { baseline: { accepted: 1 }, candidate: { adjudicated: 1, accepted: 0 } });
  sql.resetCalls();
  assert.equal(await worker().runOne('workflow-monitor'), true);
  assert.equal(metrics(), 1);
  assert.deepEqual((await inspect()).report, report);
});

test('One observation applies current object visibility to both pinned cohorts without multiplying runs', async t => {
  const { db, model, run, candidate, submit, adoption } = await setup(t);
  await run(1);
  await candidate();
  const current = await run(2);
  const wrongBody = await submit(2), wrongRevision = await submit(2);
  await db.query(`UPDATE ${db.schema}.workflow_runs SET body='{}' WHERE id=$1`, [wrongBody.id]);
  await db.query(`UPDATE ${db.schema}.workflow_runs SET workflow_revision=1 WHERE id=$1`, [wrongRevision.id]);
  const { rows: [copy] } = await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties)
    SELECT projection,'shared:public',type,id,properties FROM ${db.schema}.objects
    WHERE projection=$1 AND type=$2 AND id=(SELECT object_ref->>'id' FROM ${db.schema}.workflow_runs WHERE id=$3)
    RETURNING id`, [model.projection, targetType, current]);
  assert.partialDeepStrictEqual(await adoption(), { baseline: { queued:1 }, candidate: { queued:1 } });
  await db.query(`INSERT INTO ${db.schema}.object_policies(ontology,type,policy) VALUES($1,$2,$3)`,
    [model.document.id, targetType, objectPolicySchema.parse({ read: { all: [{ op:'equals', property:'id', value:copy!.id }] } })]);
  assert.partialDeepStrictEqual(await adoption(), {
    baseline: { queued:0, completed:0, meanLatencyMs:null }, candidate: { queued:1, completed:1 },
  });
});

test('Cost stays weighted by completed runs and rejects duplicate or pending settlements per task', async t => {
  const { db, run, candidate, submit, adoption } = await setup(t);
  const base = await run(1);
  await candidate();
  const first = await run(2), second = await run(2), third = await run(2);
  const pending = await submit(2);
  const shared = randomUUID(), other = randomUUID();
  await db.query(`UPDATE ${db.schema}.workflow_runs
      SET proposal_task=CASE WHEN id=$1 THEN $2::uuid ELSE $3::uuid END WHERE id=ANY($4::uuid[])`,
    [third, other, shared, [base, first, second, third, pending.id]]);
  const trace = (task: string, ledger: string, cost: number, reconcilePending=false) =>
    db.query(`INSERT INTO ${db.schema}.execution_trace(owner,release,projection,task_id,event,requirements)
      SELECT owner,release,'fixture',$1,$2,'[]'::jsonb FROM ${db.schema}.workflow_runs WHERE id=$3`,
    [task, { kind:'model-egress', route:'workflow_step', ledgerStatus:'settled', ledgerEntryId:ledger,
      actualCostMicrousd:cost, reconcilePending }, base]);
  await trace(shared, 'a', 1000);
  await trace(shared, 'b', 2000);
  await trace(other, 'a', 9000);
  assert.partialDeepStrictEqual(await adoption(), {
    baseline: { generation:'1', completed:1, priced:1, meanCostUsd:0.003 },
    candidate: { generation:'2', queued:4, completed:3, priced:3, meanCostUsd:0.005 },
  });
  await trace(other, 'a', 9000);
  assert.partialDeepStrictEqual(await adoption(), {
    baseline: { priced:1, meanCostUsd:0.003 }, candidate: { priced:2, meanCostUsd:null },
  });
  await trace(shared, 'c', 1000, true);
  assert.partialDeepStrictEqual(await adoption(), {
    baseline: { priced:0, meanCostUsd:null }, candidate: { priced:0, meanCostUsd:null },
  });
});

test('Human judgments require the displayed pair and exclude older runs of the same revision', async t => {
  const { id, input, label, run, candidate, publish } = await setup(t);
  const prior = await run(1);
  await publish(1);
  const baseline = await run(1);
  await candidate();
  const current = await run(2);
  const pair = { ...input, expectedGeneration:'3' };
  await assert.rejects(label(baseline, true), Conflict);
  // A mismatched baseline cannot reach the individual object read. Policy
  // dependencies must still be collected for the publication check.
  const policies = t.mock.method(Access.prototype, 'rowSql').mock;
  await assert.rejects(label(current, true, { ...pair, baseRevision:4 }), Conflict);
  assert.ok(policies.calls.some(({ arguments: [, type] }) => type === targetType));
  policies.restore();
  await assert.rejects(label(prior, true, pair), NotFound);
  await assert.rejects(label(baseline, true, pair, principal), PermissionDenied);
  assert.deepEqual(await label(baseline, true, pair), {
    workflowId:id, baseRevision:1, candidateRevision:2, expectedGeneration:'3',
    runId:baseline, accepted:true, reviewer:reviewer.owner,
  });
  await publish(2);
  await assert.rejects(label(current, true, pair), Conflict);
});

test('Workers retry transient failures without stale recommendations and stop after revocation', async t => {
  const { db, model, grants, configure, inspect, worker, due, candidate } = await setup(t);
  await candidate();
  await configure(true);
  const tick = () => worker().runOne('workflow-monitor');
  await tick();
  assert.equal((await inspect()).report.status, 'published');
  await setGrants(db, 'other', grants);
  await assert.rejects(inspect({ ...principal, owner:'other' }, null), NotFound);
  await assert.rejects(inspect({ ...principal, scopes:['ontology:read'] }), PermissionDenied);
  await db.query(`ALTER TABLE ${db.schema}.workflow_outcomes RENAME TO outcomes_unavailable`);
  await due();
  await tick();
  const failed = await inspect();
  assert.equal(failed.stopped, 'observation_failed');
  assert.equal(failed.enabled, true);
  assert.equal(failed.report, null);
  await db.query(`ALTER TABLE ${db.schema}.outcomes_unavailable RENAME TO workflow_outcomes`);
  await due();
  await tick();
  assert.equal((await inspect()).report.status, 'published');
  await setGrants(db, principal.owner, businessGrants(model));
  await due();
  await tick();
  await assert.rejects(inspect(), PermissionDenied);
  await setGrants(db, principal.owner, grants);
  assert.equal((await inspect()).stopped, 'permission_revoked');
  assert.equal((await inspect()).enabled, false);
});
