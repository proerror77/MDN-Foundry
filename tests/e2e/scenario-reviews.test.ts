import { once } from 'node:events';
import { createHostApp } from '../../apps/gateway/host.js';
import { readConfig } from '../../packages/core/config.js';
import { OntologyClient } from '../../packages/sdk/client.js';
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { scenarioReviewActions } from '../../packages/ontology/scenario-definition.js';
import { Access, businessGrants, setGrants } from '../../packages/runtime/access.js';
import { Objects } from '../../packages/runtime/objects.js';
import { initializeScenarioLifecycle, Scenarios } from '../../packages/runtime/scenarios.js';
import { ontologyServices } from '../../packages/runtime/services.js';
import { document, fixture, principal } from '../fixtures/scenarios.js';

const reviewNames = Object.values(scenarioReviewActions) as string[];
const reviewer = { ...principal, owner: 'synthetic-reviewer' };
const stranger = { ...principal, owner: 'synthetic-uninvited' };

function reviewedRecordDefinition() {
  const definition = structuredClone(document);
  definition.actionTypes.push({
    apiName: 'MergeReviewedTestRecord', description: 'Apply the reviewed changes to TestRecord objects',
    parameters: { type: 'object', additionalProperties: false,
      properties: { id: { type: 'string' }, revision: { type: 'integer' }, record: { type: 'string' } },
      required: ['id', 'revision', 'record'] },
    objectParameters: {}, submissionCriteria: [],
    rules: [{ op: 'applyScenario', scenario: { parameter: 'id' }, expectedRevision: { parameter: 'revision' }, objectTypes: ['TestRecord'], linkTypes: [] }],
    result: { type: 'TestRecord', id: { parameter: 'record' } },
  });
  return definition;
}

test('published Scenario review Actions retain the legacy receipt and govern rejection, resubmission and merge', async () => {
  const definition = reviewedRecordDefinition();
  const authors: (string | undefined)[] = [];
  const f = await fixture(definition, { scenarioDecisions: {
    async inspect() { return {}; },
    parseDecision() { return {}; },
    async capture() {},
    async validateApproval(context) { authors.push(context.authorClientId); return true; },
  } });
  try {
    const { db, model, capabilities } = f;
    const grant = businessGrants(model).filter(item => item.permission !== 'apply_action' || !reviewNames.some(name => item.resource === 'ScenarioFixture/action/' + name));
    await setGrants(db, reviewer.owner, grant);
    await setGrants(db, stranger.owner, grant);
    const access = (actor = principal) => Access.load(db, actor);
    const scenarios = new Scenarios(db);
    const services = ontologyServices(db, f.metadata, capabilities, capabilities.functions, capabilities.effects, capabilities.actions, model.document.id);
    const legacy = (name: string, actor: typeof principal, input: unknown) => services.get(name)!.invoke(actor, input);
    const draft = await scenarios.create(await access(), model, { requestId: 'review-fixture', name: 'Review proposed record' });
    const reference = { type:'OntologyScenario', id: draft.id }, record = { type: 'TestRecord', id: 'review-action-record' };
    const metadata = async () => (await new Objects(db, model, await access()).read(reference)).properties;
    assert.equal((await metadata()).reviewStatus, 'draft');
    const proposed = new Objects(db, await scenarios.view(await access(), model, draft.id), await access());
    await proposed.create(record, { id: record.id, name: 'Reviewed record' });
    const { revision } = await scenarios.inspect(await access(), model, draft.id);
    const submit = { id: draft.id, revision, reviewers: [reviewer.owner] };
    await assert.rejects(capabilities.actions.validate(await access(stranger), model, { action: scenarioReviewActions.submit, input: submit }), /Owned Scenario/);
    assert.deepEqual(await legacy('invite_scenario_reviewers', principal, submit),
      { id: draft.id, revision: revision + 1, reviewers: [reviewer.owner] });
    assert.equal((await metadata()).reviewStatus, 'in-review');

    const inspected = await scenarios.inspectReview(await access(reviewer), model, draft.id);
    const reviewed = { id: draft.id, revision: inspected.revision, snapshot: inspected.snapshot };
    await assert.rejects(capabilities.actions.validate(await access(stranger), model, { action: scenarioReviewActions.reject, input: reviewed }), /review is unavailable/);
    await capabilities.actions.validate(await access(reviewer), model, { action: scenarioReviewActions.reject, input: reviewed });
    await assert.rejects(legacy('reject_scenario_review', reviewer, { ...reviewed, snapshot: '0'.repeat(64) }), /review changed/);
    assert.deepEqual(await legacy('reject_scenario_review', reviewer, reviewed),
      { id: draft.id, revision: reviewed.revision, reviewer: reviewer.owner, rejected: true });
    assert.equal((await metadata()).reviewStatus, 'rejected');
    await assert.rejects(legacy('approve_scenario_review', reviewer, reviewed), /already has a review decision/);
    await assert.rejects(capabilities.actions.apply(await access(), model, 'MergeReviewedTestRecord',
      { id: draft.id, revision: reviewed.revision, record: record.id }, 'rejected-merge'), /rejected Scenario/);
    assert.equal((await metadata()).state, 'open');
    await assert.rejects(new Objects(db, model, await access()).read(record), /unavailable/);

    await legacy('invite_scenario_reviewers', principal, { ...submit, revision: reviewed.revision });
    const next = await scenarios.inspectReview(await access(reviewer), model, draft.id);
    assert.equal((await metadata()).reviewStatus, 'in-review');
    assert.deepEqual(await legacy('approve_scenario_review', reviewer, { id: draft.id, revision: next.revision, snapshot: next.snapshot }),
      { id: draft.id, revision: next.revision, reviewer: reviewer.owner, approved: true });
    assert.equal((await metadata()).reviewStatus, 'approved');
    // Reconstruct the old storage shape: the decision existed before the metadata fields were backfilled.
    await db.query(`UPDATE ${db.schema}.scenarios SET review_status=NULL,reviewed_revision=NULL WHERE id=$1`, [draft.id]);
    await initializeScenarioLifecycle(db);
    assert.equal((await metadata()).reviewStatus, 'approved');
    await capabilities.actions.apply(await access(), model, 'MergeReviewedTestRecord',
      { id: draft.id, revision: next.revision, record: record.id }, 'approved-merge');
    assert.equal((await new Objects(db, model, await access()).read(record)).properties.name, 'Reviewed record');
    assert.equal((await metadata()).state, 'merged');
    assert.deepEqual(authors, [principal.clientId]);
    assert.equal((await metadata()).reviewStatus, 'approved');
    const { rows } = await db.query(`SELECT owner,action,count(*)::int AS count FROM ${db.schema}.actions
      WHERE action=ANY($1::text[]) GROUP BY owner,action ORDER BY action`, [reviewNames]);
    assert.deepEqual(rows, [
      { owner: reviewer.owner, action: scenarioReviewActions.approve, count: 1 },
      { owner: reviewer.owner, action: scenarioReviewActions.reject, count: 1 },
      { owner: principal.owner, action: scenarioReviewActions.submit, count: 2 },
    ]);
  } finally { await f.close(); }
});

test('reciprocal reviewer approvals acquire owner locks consistently', async () => {
  const f = await fixture();
  try {
    const { db, model, capabilities } = f;
    await setGrants(db, reviewer.owner, businessGrants(model));
    const actors = [principal, reviewer];
    const scenarios = new Scenarios(db);
    const reviews = await Promise.all(actors.map(async (owner, index) => {
      const proposer = await Access.load(db, owner), reviewerActor = actors[1 - index]!;
      const draft = await scenarios.create(proposer, model, { requestId: 'reciprocal', name: 'Synthetic reciprocal review' });
      const graph = new Objects(db, await scenarios.view(proposer, model, draft.id), proposer);
      await graph.create({ type: 'TestRecord', id: 'record-' + index }, { id: 'record-' + index, name: 'Synthetic record' });
      const { revision } = await scenarios.inspect(proposer, model, draft.id);
      await capabilities.actions.apply(proposer, model, scenarioReviewActions.submit,
        { id: draft.id, revision, reviewers: [reviewerActor.owner] }, 'reciprocal-submit');
      const approver = await Access.load(db, reviewerActor);
      return { approver, review: await scenarios.inspectReview(approver, model, draft.id) };
    }));
    await Promise.all(reviews.map(({ approver, review }) => capabilities.actions.apply(approver, model, scenarioReviewActions.approve,
      { id: review.id, revision: review.revision, snapshot: review.snapshot }, 'reciprocal-approve')));
    const { rows: [count] } = await db.query(`SELECT count(*)::int AS n FROM ${db.schema}.scenario_approvals WHERE decision='approved'`);
    assert.equal(count!.n, 2);
  } finally { await f.close(); }
});

test('approval and the exact owner-authorized merge commit or roll back together', async t => {
  const f = await fixture(reviewedRecordDefinition());
  try {
    const { db,model,capabilities } = f, actions = capabilities.actions;
    const config = readConfig({ DATABASE_URL:process.env.EIGOS_TEST_DATABASE_URL, EIGOS_AUTH_MODE:'development', EIGOS_DEV_TOKEN:'x'.repeat(40) });
    const gateway = createHostApp(config,db,capabilities,model.document.id,async token=>{
      if (token==='owner-token') return principal;
      if (token==='reviewer-token') return reviewer;
      throw new Error('Unknown test identity');
    });
    const server = gateway.app.listen(0,'127.0.0.1');
    t.after(() => new Promise<void>((done,reject)=>server.close(error=>error?reject(error):done())));
    await once(server,'listening');
    const address = server.address();
    assert(address && typeof address!=='string');
    const baseUrl = 'http://127.0.0.1:'+address.port;
    const ownerSdk = new OntologyClient({baseUrl,token:'owner-token',ontology:model.document.id});
    const reviewerSdk = new OntologyClient({baseUrl,token:'reviewer-token',ontology:model.document.id});
    const grants = businessGrants(model);
    await setGrants(db,reviewer.owner,grants);
    const owner = () => Access.load(db,principal), approver = () => Access.load(db,reviewer);
    const scenarios = new Scenarios(db);
    const draft = await scenarios.create(await owner(),model,{requestId:'atomic-approval',name:'Synthetic record'});
    const ref = {type:'TestRecord',id:'atomic-review-record'};
    const staged = new Objects(db,await scenarios.view(await owner(),model,draft.id),await owner());
    await staged.create(ref,{id:ref.id,name:'Reviewed record'});
    const initial = (await scenarios.inspect(await owner(),model,draft.id)).revision;
    await actions.apply(await owner(),model,scenarioReviewActions.submit,{id:draft.id,revision:initial,reviewers:[reviewer.owner]},'ordinary-invite');
    const ordinary = await scenarios.inspectReview(await approver(),model,draft.id);
    const review = (item: typeof ordinary) => ({id:draft.id,revision:item.revision,snapshot:item.snapshot});
    await assert.rejects(actions.apply(await approver(),model,scenarioReviewActions.approveAndMerge,review(ordinary),'unbound-approval'),/No owner-authorized merge/);
    const state = async () => (await scenarios.inspect(await owner(),model,draft.id)).state;
    const merge = {action:'MergeReviewedTestRecord',input:{id:draft.id,revision:ordinary.revision+1,record:ref.id}};
    const submit = {id:draft.id,revision:ordinary.revision,reviewers:[reviewer.owner],merge};
    await assert.rejects(actions.apply(await owner(),model,scenarioReviewActions.submitForMerge,
      {...submit,merge:{...merge,input:{...merge.input,revision:0}}},'wrong-authorization'),/revision|greater than/i);
    await ownerSdk.scenario(draft.id).submitForMerge(ordinary.revision,submit.reviewers,merge,'bound-invite');
    const reviewed = review(await scenarios.inspectReview(await approver(),model,draft.id));
    const live = new Objects(db,model,await owner());
    const withoutMerge = grants.filter(g=>!(g.resource==='ScenarioFixture/action/MergeReviewedTestRecord' && g.permission==='apply_action'));
    await setGrants(db,principal.owner,withoutMerge);
    const approve = () => reviewerSdk.scenario(draft.id).approveAndMerge(reviewed.revision,reviewed.snapshot,'atomic-approved');
    await assert.rejects(approve(),/Permission|unavailable/);
    assert.equal(await state(),'open');
    await assert.rejects(live.read(ref),/unavailable/);
    assert.equal((await db.query(`SELECT count(*)::int AS n FROM ${db.schema}.scenario_approvals WHERE scenario_id=$1`,[draft.id])).rows[0]!.n,0);
    await setGrants(db,principal.owner,grants);
    assert.deepEqual(await approve(),{type:'OntologyScenario',id:draft.id});
    assert.deepEqual(await approve(),{type:'OntologyScenario',id:draft.id});
    assert.equal((await live.read(ref)).properties.name,'Reviewed record');
    const { rows } = await db.query(`SELECT owner,action FROM ${db.schema}.actions WHERE action=ANY($1::text[]) ORDER BY action`,
      [[scenarioReviewActions.approveAndMerge,'MergeReviewedTestRecord']]);
    assert.deepEqual(rows,[{owner:reviewer.owner,action:scenarioReviewActions.approveAndMerge},{owner:principal.owner,action:'MergeReviewedTestRecord'}]);
  } finally { await f.close(); }
});

test('an installed review adapter validates its own domain-neutral decision', async () => {
  const received: unknown[] = [];
  const f = await fixture(document,{scenarioDecisions:{
    async inspect() { return { revisionPolicy:'fixture' }; },
    parseDecision(payload) {
      if (typeof payload.score !== 'number' || !Number.isFinite(payload.score)) throw new Error('Expected a finite test score');
      return {score:payload.score};
    },
    async capture(_context, decision) { received.push(decision); },
    async validateApproval() { return true; },
  }});
  try {
    const {db,model,capabilities} = f;
    await setGrants(db,reviewer.owner,businessGrants(model));
    const owner=await Access.load(db,principal), viewer=await Access.load(db,reviewer);
    const scenarios = new Scenarios(db,capabilities.scenarioDecisions);
    const draft = await scenarios.create(owner,model,{requestId:'test-decision',name:'Test decision'});
    await capabilities.actions.apply(owner,model,scenarioReviewActions.submit,{id:draft.id,revision:draft.revision,reviewers:[reviewer.owner]},'submit');
    const review = await scenarios.inspectReview(viewer,model,draft.id);
    assert.deepEqual('decisionMemory' in review ? review.decisionMemory : undefined,{revisionPolicy:'fixture'});
    const input={id:draft.id,revision:review.revision,snapshot:review.snapshot};
    await assert.rejects(capabilities.actions.apply(viewer,model,scenarioReviewActions.approve,{...input,decision:{score:'invalid'}},'approve'),/finite test score/);
    assert.deepEqual(received,[]);
    await capabilities.actions.apply(viewer,model,scenarioReviewActions.approve,{...input,decision:{score:8}},'approve');
    assert.deepEqual(received,[{score:8}]);
  } finally { await f.close(); }
});
