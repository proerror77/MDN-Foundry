import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Conflict, NotFound, PermissionDenied, digest } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { Automation, workflowSchema } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Objects } from '../packages/runtime/objects.js';
import { workflowEvidence } from '../packages/runtime/workflow-evidence.js';
import { WorkflowMonitors } from '../packages/runtime/workflow-monitors.js';
import { createWorkflowCandidateRevisionRecord, lockWorkflowHead, readWorkflowRevision, recordWorkflowPublication, saveWorkflowRevision } from '../packages/runtime/workflow-records.js';
import { fixture, principal } from './platform-fixture.js';

const definition = (name: string) => ({
  name,
  steps: [{ name: 'Create', action: 'CreateRevisionRecord', input: { id: { literal: name } } }],
});

async function setup() {
  const f = await fixture();
  const document = structuredClone(f.model.document);
  document.version = '2';
  document.actionTypes.push({
    apiName: 'CreateRevisionRecord',
    description: 'Create a synthetic record',
    parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] },
    objectParameters: {},
    submissionCriteria: [],
    rules: [{
      op: 'createObject',
      object: { type: 'TestRecord', id: { parameter: 'id' } },
      properties: { id: { parameter: 'id' }, name: { parameter: 'id' } },
    }],
    result: { type: 'TestRecord', id: { parameter: 'id' } },
  });
  try {
    const model = await f.metadata.publish(document, f.capabilities, f.publisher);
    await setGrants(f.db, principal.owner, [
      ...businessGrants(model),
      { resource: document.id, permission: 'manage_definition' },
    ]);
    const access = await Access.load(f.db, principal);
    const actions = new Actions(f.db, f.capabilities.functions);
    return { ...f, model, access, automation: new Automation(f.db, f.metadata, actions) };
  } catch (error) {
    await f.close();
    throw error;
  }
}

test('workflow saves retain exact scoped revisions and publication stays pinned across edits and reinitialization', async t => {
  const { db, schema, model, access, automation, close } = await setup();
  t.after(close);
  const targetType = 'TestRecord';
  const object = { type: targetType, id: 'source' };
  await new Objects(db, model, access).create(object, { id: object.id, name: 'Source' });
  const first = await automation.workflow(access, model, definition('first'));
  const identity = { id: first.id, owner: principal.owner, ontology: model.document.id };
  const firstBody = workflowSchema.parse(definition('first'));
  assert.deepEqual(await readWorkflowRevision(db, identity, 1), {
    revision: 1, body: firstBody, body_digest: digest(firstBody), saved_by: principal.owner,
  });
  assert.equal(await readWorkflowRevision(db, { ...identity, owner: 'other-owner' }, 1), undefined);
  assert.equal(await readWorkflowRevision(db, { ...identity, ontology: 'OtherOntology' }, 1), undefined);
  assert.deepEqual(await automation.publishWorkflow(access, model, { id: first.id, revision: 1, targetType }), {
    id: first.id, revision: 1, release: model.release, targetType,
  });

  const edits = await Promise.allSettled(['second', 'competing'].map(name =>
    automation.workflow(access, model, { ...definition(name), id: first.id, revision: 1 }),
  ));
  const winner = edits.find(result => result.status === 'fulfilled');
  const loser = edits.find(result => result.status === 'rejected');
  assert.ok(winner && loser);
  assert.equal(winner.value.revision, 2);
  assert.ok(loser.reason instanceof Conflict);
  assert.equal(await readWorkflowRevision(db, identity, 3), undefined);
  await assert.rejects(automation.publishWorkflow(access, model, { id: first.id, revision: 1, targetType }),
    { message: 'Workflow draft changed or is unavailable' });
  assert.deepEqual((await automation.listPublishedWorkflows(access, model)).items, [
    { id: first.id, revision: 1, name: 'first', description: '', targetType },
  ]);

  const requestId = randomUUID();
  const run = { workflow: first.id, object, requestId };
  await assert.rejects(automation.runPublishedWorkflow(access, model, { ...run, revision: 2 }), NotFound);
  const queued = await automation.runPublishedWorkflow(access, model, { ...run, revision: 1 });
  assert.deepEqual(await automation.runPublishedWorkflow(access, model, { ...run, revision: 1 }), queued);
  const { rows: [storedRun] } = await db.query(
    `SELECT body,state FROM ${db.schema}.workflow_runs WHERE id=$1`, [queued.id],
  );
  assert.deepEqual(storedRun, { body: firstBody, state: 'pending' });

  await assert.rejects(db.transaction(async client => {
    await automation.workflow(access, model, { ...definition('rolled-back'), id: first.id, revision: 2 }, client);
    throw new Error('abort save transaction');
  }), { message: 'abort save transaction' });
  assert.equal(await readWorkflowRevision(db, identity, 3), undefined);
  await automation.publishWorkflow(access, model, { id: first.id, revision: 2, targetType });
  await assert.rejects(automation.runPublishedWorkflow(access, model, { ...run, revision: 2 }),
    { message: 'Workflow request ID has different input' });
  await automation.withdrawWorkflow(access, model, { id: first.id, revision: 2 });
  assert.deepEqual((await automation.listPublishedWorkflows(access, model)).items, []);

  const reopened = new Database(process.env.EIGOS_TEST_DATABASE_URL!, schema);
  t.after(() => reopened.close());
  await initializeDatabase(reopened);
  assert.deepEqual((await readWorkflowRevision(reopened, identity, 1))?.body, firstBody);
  assert.deepEqual((await readWorkflowRevision(reopened, identity, 2))?.body,
    workflowSchema.parse({ ...definition(winner.value.name), id: first.id, revision: 1 }));
  await assert.rejects(reopened.query(
    `UPDATE ${reopened.schema}.workflow_revisions SET body='{}' WHERE workflow_id=$1`, [first.id],
  ), { message: 'Workflow revisions are append-only' });
});

test('withdrawing a legacy publication retains both recoverable snapshots without assigning an author', async t => {
  const { db, model, access, automation, close } = await setup();
  t.after(close);
  const id = randomUUID();
  const identity = { id, owner: principal.owner, ontology: model.document.id };
  const draft = workflowSchema.parse({ ...definition('old draft'), id, revision: 2 });
  const published = workflowSchema.parse(definition('old published'));
  await db.query(
    `INSERT INTO ${db.schema}.workflows
       (id,owner,ontology,name,body,revision,published_body,published_revision,published_release,published_target)
     VALUES($1,$2,$3,$4,$5,3,$6,1,$7,'TestRecord')`,
    [id, identity.owner, identity.ontology, draft.name, draft, published, model.release],
  );
  await automation.withdrawWorkflow(access, model, { id, revision: 1 });
  assert.deepEqual(await readWorkflowRevision(db, identity, 1), {
    revision: 1, body: published, body_digest: digest(published), saved_by: null,
  });
  assert.equal(await readWorkflowRevision(db, identity, 2), undefined);
  assert.deepEqual(await readWorkflowRevision(db, identity, 3), {
    revision: 3, body: draft, body_digest: digest(draft), saved_by: null,
  });
  assert.deepEqual((await automation.listPublishedWorkflows(access, model)).items, []);
});

const publishForRebind = async ({ automation, access, model }: Awaited<ReturnType<typeof setup>>) => {
  const { id } = await automation.workflow(access, model, definition('original'));
  const pin = { id, revision: 1, targetType: 'TestRecord' };
  await automation.publishWorkflow(access, model, pin);
  await automation.workflow(access, model, { ...definition('unpublished'), id, revision: 1 });
  return { ...pin, expectedRelease: model.release, expectedGeneration: '1' };
};

test('engine activation rebinds only the published revision, atomically, in both directions', async t => {
  const f = await setup();
  t.after(f.close);
  const { db, metadata, model, publisher, capabilities, access, automation } = f;
  const pin = await publishForRebind(f);
  const snapshot = async () => (await db.query(
    `SELECT name, body, revision, published_body, published_revision, published_target
     FROM ${db.schema}.workflows WHERE id=$1`, [pin.id])).rows[0];
  const before = await snapshot();
  const history = async () => (await db.query(
    `SELECT generation::text, kind, previous_revision, revision, release, actor, body_digest FROM ${db.schema}.workflow_publications
     WHERE workflow_id=$1 ORDER BY recorded_at, generation`, [pin.id])).rows;
  const original = await history();
  const readOnly = await Access.load(db, { ...principal, scopes: ['ontology:read'] });
  db.setOntologyRuntimeId(model.document.id, digest('new engine'));
  const candidate = await metadata.prepare(model.document, capabilities, publisher);
  await assert.rejects(db.transaction(async tx => {
    const active = await metadata.activate(candidate.release, capabilities, publisher, tx, { online: true });
    await assert.rejects(automation.rebindPublishedWorkflow(readOnly, active, pin, tx), /ontology:write/);
    for (const changed of [{ expectedGeneration: '2' }, { revision: 2 }, { expectedRelease: active.release }]) {
      await assert.rejects(automation.rebindPublishedWorkflow(access, active, { ...pin, ...changed }, tx), Conflict);
    }
    await automation.rebindPublishedWorkflow(access, active, pin, tx);
    throw new Error('Abort entire release');
  }), /Abort entire release/);
  assert.equal((await metadata.active()).release, model.release);
  assert.deepEqual(await history(), original);
  assert.deepEqual(await snapshot(), before);

  let expected = pin;
  for (const runtime of [candidate.runtimeId, model.runtimeId]) {
    db.setOntologyRuntimeId(model.document.id, runtime);
    const next = runtime === candidate.runtimeId ? candidate
      : await metadata.prepareRollback(model.release, capabilities, publisher, undefined, undefined, { online: true });
    assert.equal(next.runtimeId, runtime);
    assert.notEqual(next.release, model.release);
    const generation = String(Number(expected.expectedGeneration) + 1);
    await db.transaction(async tx => {
      const active = await metadata.activate(next.release, capabilities, publisher, tx, { online: true });
      const attempts = await Promise.allSettled([1, 2].map(() =>
        automation.rebindPublishedWorkflow(access, active, expected, tx)));
      assert.equal(attempts.filter(x => x.status === 'fulfilled').length, 1);
      assert.ok(attempts.find(x => x.status === 'rejected')?.reason instanceof Conflict);
      assert.deepEqual(attempts.find(x => x.status === 'fulfilled')?.value,
        { id: pin.id, revision: 1, targetType: pin.targetType, release: next.release, generation });
    });
    await assert.rejects(db.transaction(tx => automation.rebindPublishedWorkflow(access, next, expected, tx)),
      /engine-only activation/);
    assert.deepEqual(await snapshot(), before);
    const evidence = await db.transaction(tx => workflowEvidence(db, tx, access, next, automation, { workflowId: pin.id }));
    assert.ok('workflows' in evidence);
    const [current] = evidence.workflows;
    assert.equal(current!.expectedGeneration, generation);
    assert.equal(current!.name, 'original');
    assert.equal(current!.attribution.status, 'verified');
    const events = await history();
    assert.equal(events.length, Number(generation));
    assert.deepEqual(events.at(-1), { ...original[0], generation, previous_revision: 1, release: next.release });
    expected = { ...pin, expectedRelease: next.release, expectedGeneration: generation };
  }
});

test('rebind rejects changed definitions, unrelated owners, missing history and mismatched snapshots', async t => {
  const f = await setup();
  t.after(f.close);
  const { db, metadata, model, publisher, capabilities, access, automation } = f;
  const pin = await publishForRebind(f);
  db.setOntologyRuntimeId(model.document.id, digest('new engine'));
  const changed = await metadata.prepare({ ...model.document, version: '3' }, capabilities, publisher);
  await assert.rejects(db.transaction(async tx => {
    const next = await metadata.activate(changed.release, capabilities, publisher, tx);
    await automation.rebindPublishedWorkflow(access, next, pin, tx);
  }), /engine-only activation/);
  const candidate = await metadata.prepare(model.document, capabilities, publisher);
  const outsider = await Access.load(db, { ...principal, owner: 'publisher' });
  await assert.rejects(db.transaction(async tx => {
    const next = await metadata.activate(candidate.release, capabilities, publisher, tx);
    await automation.rebindPublishedWorkflow(outsider, next, pin, tx);
  }), NotFound);
  for (const [set, message] of [
    ['published_body=published_body', /matching publication history/],
    ['published_body=body', /immutable revision/],
    ["published_target='OtherRecord'", /publication changed/],
  ] as const) {
    await assert.rejects(db.transaction(async tx => {
      const next = await metadata.activate(candidate.release, capabilities, publisher, tx);
      await db.query(`UPDATE ${db.schema}.workflows SET ${set} WHERE id=$1`, [pin.id], tx);
      await automation.rebindPublishedWorkflow(access, next, { ...pin, expectedGeneration: '2' }, tx);
    }), message);
  }
  assert.equal((await metadata.active()).release, model.release);
});

test('engine changes cannot carry related guard evidence forward or bypass a revoked grant', async t => {
  const f = await setup();
  t.after(f.close);
  const { db, metadata, model, publisher, capabilities, access, automation } = f;
  const pin = await publishForRebind(f);
  const identity = { id: randomUUID(), owner: principal.owner, ontology: model.document.id };
  // Seed a published related guard at the storage boundary. Direct draft authoring forbids these.
  const body = workflowSchema.parse({ name: 'Guarded', steps: [{ ...definition('guarded').steps[0],
    skipIfUnrelated: { property: 'name', values: ['skip'], relatedType: pin.targetType, idPrefix: 'check-', maxIdLength: 80 },
  }] });
  await db.transaction(async tx => {
    await saveWorkflowRevision(db, tx, { ...identity, name: body.name, body, revision: 0, savedBy: identity.owner });
    await db.query(`UPDATE ${db.schema}.workflows SET published_body=body, published_revision=revision,
      published_target=$2, published_release=$3 WHERE id=$1`, [identity.id, pin.targetType, model.release], tx);
    await recordWorkflowPublication(db, tx, identity, {
      kind: 'publish', actor: identity.owner, generation: '1', previousRevision: null, revision: 1,
      release: model.release, targetType: pin.targetType, bodyDigest: digest(body),
    });
  });
  db.setOntologyRuntimeId(model.document.id, digest('new engine'));
  const candidate = await metadata.prepare(model.document, capabilities, publisher);
  await assert.rejects(db.transaction(async tx => {
    const next = await metadata.activate(candidate.release, capabilities, publisher, tx);
    await automation.rebindPublishedWorkflow(access, next, { ...pin, id: identity.id }, tx);
  }), /require a new trial/);
  await setGrants(db, principal.owner, businessGrants(model));
  await assert.rejects(db.transaction(async tx => {
    const next = await metadata.activate(candidate.release, capabilities, publisher, tx);
    await automation.rebindPublishedWorkflow(access, next, pin, tx);
  }), PermissionDenied);
  assert.equal((await metadata.active()).release, model.release);
});

test('rebind cannot discard a graph approval or promote a rollback from a graph publication', async t => {
  const f = await setup();
  t.after(f.close);
  const { db, metadata, model, publisher, capabilities, access, automation } = f;
  const pin = await publishForRebind(f);
  const identity = { id: pin.id, owner: principal.owner, ontology: model.document.id };
  const body = workflowSchema.parse(definition('approved graph'));
  const origin = { workflowId: pin.id, baseRevision: 1, expectedGeneration: '1', variant: 'candidate',
    receiptId: randomUUID(), requestId: randomUUID(), automatic: false, format: 'graph-promotion-v1',
    receiptDigest: digest('trial'), proposer: 'proposer', publisher: principal.owner, approvedBy: 'reviewer',
    policyDigest: null, autoRollback: false };
  // Seed the exact revision and receipt format at the storage boundary, without a guard or a running monitor.
  await db.transaction(async tx => {
    const head = await lockWorkflowHead(db, tx, identity, identity.owner);
    const created = await createWorkflowCandidateRevisionRecord(db, tx, identity, {
      headRevision: head!.revision, baseRevision: 1, body, savedBy: identity.owner, sourceRef: JSON.stringify(origin),
    });
    assert.equal(created.revision, 3);
    await db.query(`UPDATE ${db.schema}.workflows SET published_body=$2, published_revision=$3 WHERE id=$1`,
      [pin.id, body, created.revision], tx);
    await recordWorkflowPublication(db, tx, identity, { kind: 'publish', generation: '2', actor: principal.owner,
      previousRevision: 1, revision: created.revision, targetType: pin.targetType, bodyDigest: created.bodyDigest,
      release: model.release, requestId: origin.requestId, requestDigest: digest(origin) });
  });
  const evidence = () => db.transaction(tx => workflowEvidence(db, tx, access, model, automation, { workflowId: pin.id }));
  const before = await evidence();
  assert.ok('workflows' in before && before.workflows[0]!.promotion?.approvedBy === origin.approvedBy);
  db.setOntologyRuntimeId(model.document.id, digest('new engine'));
  const candidate = await metadata.prepare(model.document, capabilities, publisher);
  const reject = (expectedGeneration: string) => assert.rejects(db.transaction(async tx => {
    const next = await metadata.activate(candidate.release, capabilities, publisher, tx, { online: true });
    await automation.rebindPublishedWorkflow(access, next, { ...pin, revision: 3, expectedGeneration }, tx);
  }), /promotion receipts/);
  await reject('2');
  assert.deepEqual(await evidence(), before);
  const rollback = (revision: number, expectedGeneration: string) => automation.rollbackWorkflow(access, model,
    { id: pin.id, targetType: pin.targetType, revision, expectedGeneration, requestId: randomUUID() });
  await rollback(1, '2');
  await rollback(3, '3');
  const events = async () => (await db.query(`SELECT * FROM ${db.schema}.workflow_publications
    WHERE workflow_id=$1 ORDER BY generation`, [pin.id])).rows;
  const prior = await events();
  assert.equal(prior.at(-1)!.source_generation, '2');
  await reject('4');
  assert.deepEqual(await events(), prior);
  assert.equal((await metadata.active()).release, model.release);
});

test('a current monitor blocks rebind and cannot be enabled on a stale generation after cutover', async t => {
  const f = await setup();
  t.after(f.close);
  const { db, metadata, model, publisher, capabilities, access, automation } = f;
  const pin = await publishForRebind(f);
  await automation.publishWorkflow(access, model, { id: pin.id, targetType: pin.targetType, revision: 2 });
  const monitors = new WorkflowMonitors(db, metadata, model.document.id, automation);
  const target = { workflowId: pin.id, baseRevision: 1, candidateRevision: 2, expectedGeneration: '2' };
  const configure = (enabled: boolean) => monitors.configure(access, { ...target, enabled });
  await configure(true);
  const schedule = async () => (await db.query(`SELECT * FROM ${db.schema}.workflow_monitor_schedule
    WHERE workflow_id=$1`, [pin.id])).rows;
  const before = await schedule();
  assert.equal(before[0]!.enabled, true);
  db.setOntologyRuntimeId(model.document.id, digest('new engine'));
  const candidate = await metadata.prepare(model.document, capabilities, publisher);
  const activate = () => db.transaction(async tx => {
    const next = await metadata.activate(candidate.release, capabilities, publisher, tx, { online: true });
    return automation.rebindPublishedWorkflow(access, next, { ...pin, revision: 2, expectedGeneration: '2' }, tx);
  });
  await assert.rejects(activate(), /active monitoring/);
  assert.deepEqual(await schedule(), before);
  assert.equal((await metadata.active()).release, model.release);
  await configure(false);
  const disabled = await schedule();
  assert.equal((await activate()).generation, '3');
  await assert.rejects(configure(true), Conflict);
  assert.deepEqual(await schedule(), disabled);
});
