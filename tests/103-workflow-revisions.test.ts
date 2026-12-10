import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Conflict, NotFound, digest } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { Automation, workflowSchema } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { Objects } from '../packages/runtime/objects.js';
import { readWorkflowRevision } from '../packages/runtime/workflow-records.js';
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
  await reopened.initialize();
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
