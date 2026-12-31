import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import { test } from 'node:test';
import { Conflict, InvalidInput, NotFound, PermissionDenied, Unauthorized, digest, type Principal } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { PublishedOntology } from '../packages/runtime/metadata.js';
import type {
  AcceptQuery, QueryAttempt, QueryAttemptControl, QueryAttemptSettlement, QueryBudgetRef, QueryJob, ResultManifest,
} from '../packages/runtime/query-execution/contracts.js';
import { queryAttemptSettlementSchema, queryBudgetIntentSchema, queryBudgetRefSchema } from '../packages/runtime/query-execution/contracts.js';
import { initializeQueryExecution, QueryExecutionStore, type BallistaDispatchControl } from '../packages/runtime/query-execution/store.js';

const scope = { installationId: 'installation-1', tenantId: randomUUID() };
const principal: Principal = { owner: 'user:query-owner', scopes: ['ontology:read'] };
const future = (milliseconds = 60_000) => new Date(Date.now() + milliseconds).toISOString();
const checked = (ref: string) => ({ ref, sha256: digest(ref) });
const fence = ({ id, generation }: QueryAttempt) => ({ id, generation });
const target = (job: QueryJob, attempt: QueryAttempt) => ({
  jobId: job.id, scope: job.scope, dataOwner: principal.owner, fence: fence(attempt),
});
const settlement = (outcome: QueryAttemptSettlement['outcome'] = 'cancelled', retry = false): QueryAttemptSettlement => ({
  settlementId: randomUUID(), outcome, retry, usage: null,
});

function ontology(id: string) {
  return new PublishedOntology({
    id, version: '1', interfaceTypes: [], linkTypes: [], functionTypes: [], actionTypes: [], dataSources: [],
    objectTypes: [{
      apiName: 'Order', displayName: 'Order', description: 'Fixture order', primaryKey: 'id', titleProperty: 'id',
      properties: { id: { description: 'Order ID', required: true, schema: { type: 'string' } } }, interfaces: {},
    }],
  }, digest(id), 'projection-1', 'fixture-runtime', { functions: {}, sources: {} });
}

function manifest(): ResultManifest {
  const partitions = [{ ...checked('partition-0'), rows: 2, bytes: 91 }, { ...checked('partition-1'), rows: 1, bytes: 42 }];
  return {
    version: 1, kind: 'table', rows: 3, bytes: 133, schema: checked('result-schema'),
    checksum: digest(partitions), partitions, expiresAt: future(), complete: true,
  };
}

test('Agents #129 shared budget receipt v1 vector and reservation rejection parity', () => {
  // Copied from MDN-Agents crates/mdn-agents-types/src/query_budget/receipt-v1.json.
  const receipt = JSON.parse(readFileSync('tests/fixtures/query-budget-receipt-v1.json', 'utf8'));
  const ref = queryBudgetRefSchema.parse(receipt.budget_ref);
  assert.deepEqual(ref, receipt.budget_ref);
  const { original_run_id, root_grant_id, child_grant_id, deadline_unix_ms, intent_fingerprint } = ref;
  const intent = { original_run_id, root_grant_id, child_grant_id, deadline_unix_ms, intent_fingerprint };
  assert.deepEqual(queryBudgetIntentSchema.parse(intent), intent);
  const { child_grant_id: _child, ...rootOnly } = ref;
  assert.deepEqual(queryBudgetRefSchema.parse(rootOnly), rootOnly);
  assert.deepEqual(queryBudgetRefSchema.parse({ ...ref, actor_id: 'é'.repeat(100) }).actor_id, 'é'.repeat(100));
  const { usage } = queryAttemptSettlementSchema.parse({
    settlementId: receipt.receipt_id, outcome: receipt.outcome, retry: false,
    usage: {
      cpuMilliseconds: receipt.usage.cpu_ms ?? null, scannedBytes: receipt.usage.scanned_bytes ?? null,
      spillBytes: receipt.usage.spill_bytes ?? null, shuffleBytes: receipt.usage.shuffle_bytes ?? null,
      resultBytes: receipt.usage.output_bytes ?? null, resultRows: null, wallMilliseconds: null,
    },
  });
  assert.deepEqual(usage, {
    cpuMilliseconds: 0, scannedBytes: 4096, spillBytes: 5, shuffleBytes: null,
    resultBytes: null, resultRows: null, wallMilliseconds: null,
  });

  for (const key of ['actor_id', 'installation_id', 'ontology_id'] as const) {
    for (const bad of ['', ' leading', 'trailing\t', '\u0085unicode', 'nul\0inside', 'é'.repeat(101)]) {
      assert.equal(queryBudgetRefSchema.safeParse({ ...ref, [key]: bad }).success, false, key);
    }
  }
  const nil = '00000000-0000-0000-0000-000000000000';
  for (const key of ['tenant_id', 'operation_id', 'attempt_id', 'lease_id']) {
    assert.equal(queryBudgetRefSchema.safeParse({ ...ref, [key]: nil }).success, false, key);
  }
  for (const invalid of [
    { original_run_id: nil }, { root_grant_id: nil }, { child_grant_id: nil },
    { child_grant_id: ref.root_grant_id }, { deadline_unix_ms: 0 },
    { intent_fingerprint: 'A'.repeat(64) }, { intent_fingerprint: 'a'.repeat(63) },
  ]) {
    assert.equal(queryBudgetIntentSchema.safeParse({ ...intent, ...invalid }).success, false);
    assert.equal(queryBudgetRefSchema.safeParse({ ...ref, ...invalid }).success, false);
  }
  for (const key of ['reservation_generation', 'lease_expires_at_unix_ms', 'deadline_unix_ms']) {
    for (const bad of [0, -1, 0.5, Number.MAX_SAFE_INTEGER + 1]) {
      assert.equal(queryBudgetRefSchema.safeParse({ ...ref, [key]: bad }).success, false, key);
    }
  }
});

test('internal query execution on PostgreSQL', { timeout: 60_000 }, async t => {
  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection, 'Use the repository PostgreSQL test runner');
  const endpoint = new URL(connection);
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.equal(endpoint.password, 'synthetic-only');
  const schema = 'eigos_queryjobs_' + randomUUID().replaceAll('-', '');
  let db = new Database(connection, schema);
  t.after(async () => {
    try { await db.query(`DROP SCHEMA ${db.schema} CASCADE`); } finally { await db.close(); }
  });
  await initializeDatabase(db);
  const existing = await db.query('SELECT to_regclass($1) AS relation', [schema + '.query_jobs']);
  assert.equal(existing.rows[0]?.relation, null);
  await Promise.all([initializeQueryExecution(db), initializeQueryExecution(db)]);
  let control!: QueryAttemptControl;
  const openStore = () => new QueryExecutionStore(db, scope, authority => { control = authority; });
  let store = openStore();
  const model = ontology('QueryJobs');
  const contextFor = async (actor: Principal = principal, publication = model) => ({
    access: await Access.load(db, actor, undefined, [publication.document.id]), model: publication,
  });
  await setGrants(db, principal.owner, businessGrants(model));
  let context = await contextFor();
  const input = (): AcceptQuery => {
    const logicalOperationId = randomUUID();
    return {
      idempotencyKey: randomUUID(), logicalOperationId, queryDigest: digest('select id from Order'), resultKind: 'table',
      input: {
        version: 1, release: model.release, schemaDigest: model.digest, projection: model.projection,
        commitVector: [{ source: 'orders', commit: 'commit-4' }], manifest: checked('snapshot-manifest'),
        actualTime: new Date().toISOString(), scenario: null, policyDigest: context.access.visibilityDigest,
        dependencies: { digest: digest(['Order']), objectTypes: ['Order'], linkTypes: [] },
      },
      expiresAt: future(),
      budget: null,
    };
  };

  await t.test('commits one Ballista dispatch across independent connections and fences receipt and observation writes', async () => {
    const peer = new Database(connection, schema);
    try {
      const schedulerId = 'fixture-scheduler';
      const producer = new QueryExecutionStore(db, scope, undefined, { schedulerId });
      let reconciliation!: BallistaDispatchControl;
      const rival = new QueryExecutionStore(peer, scope, undefined, {
        schedulerId, bind: capability => { reconciliation = capability; },
      });
      const accept = () => store.accept(context, input());
      const claim = (owner: QueryExecutionStore, job: QueryJob) =>
        owner.claimBallistaDispatch(context, job.id, 30_000, job.queryDigest, job.input);
      const job = await accept();
      await assert.rejects(
        producer.claimBallistaDispatch(context, job.id, 30_000, digest('wrong-plan'), job.input),
        /differs from the accepted job/,
      );
      assert.equal((await store.getJob(context, job.id)).generation, 0);
      const claims = await Promise.allSettled([claim(producer, job), claim(rival, job)]);
      assert.equal(claims.filter(result => result.status === 'rejected' && result.reason instanceof Conflict).length, 1);
      const winner = claims.find(result => result.status === 'fulfilled');
      assert.ok(winner);
      let sends = 0;
      const receipt = await winner.value(async id => {
        sends++;
        const dispatch = await reconciliation.load(id);
        assert.deepEqual(dispatch.fence, { id, generation: 1 });
        assert.equal(dispatch.upstreamId, null);
        assert.equal(dispatch.state, 'running');
        await assert.rejects(rival.publish(context, job.id, dispatch.fence, manifest(), null), Conflict);
        return 'FixtureNative1';
      });
      await assert.rejects(winner.value(async () => { sends++; return 'Unexpected'; }), Conflict);
      assert.equal(sends, 1);
      assert.equal((await reconciliation.load(receipt.attemptId)).upstreamId, receipt.executorJobId);
      await assert.rejects(reconciliation.record(receipt.attemptId, 'WrongNativeId', 'successful'), Conflict);
      await Promise.all([
        reconciliation.record(receipt.attemptId, receipt.executorJobId, 'queued'),
        reconciliation.record(receipt.attemptId, receipt.executorJobId, 'queued'),
      ]);
      const observations = async () => (await peer.query(`
        SELECT observations FROM ${peer.schema}.query_ballista_dispatches WHERE attempt_id=$1
      `, [receipt.attemptId])).rows[0]?.observations;
      const first = await observations();
      assert.deepEqual(Object.keys(first), ['queued']);
      await reconciliation.record(receipt.attemptId, receipt.executorJobId, 'queued');
      assert.deepEqual(await observations(), first);

      for (const upstream of [receipt.executorJobId, 'invalid upstream ID']) {
        const other = await accept();
        const dispatch = await claim(producer, other);
        await assert.rejects(dispatch(async () => upstream));
        const retained = await rival.getBallistaDispatch(context, other.id);
        assert.equal(retained.upstreamId, null);
        assert.equal(retained.state, 'reconciling');
        assert.equal((await rival.getAttempt(context, other.id, retained.fence.generation)).usage, null);
        await assert.rejects(claim(rival, other), Conflict);
      }
      const beforeSend = await accept();
      const suppressed = await claim(producer, beforeSend);
      await rival.cancel(context, beforeSend.id);
      await assert.rejects(suppressed(async () => { sends++; return 'Unexpected'; }), Conflict);
      assert.equal(sends, 1);
      assert.equal((await rival.getBallistaDispatch(context, beforeSend.id)).upstreamId, null);

      const cancelling = await accept();
      const [cancel, decision] = await Promise.allSettled([
        rival.cancel(context, cancelling.id), claim(producer, cancelling),
      ]);
      assert.equal(cancel.status, 'fulfilled');
      if (decision.status === 'fulfilled') {
        await assert.rejects(decision.value(async () => { sends++; return 'Unexpected'; }), Conflict);
      } else {
        assert.ok(decision.reason instanceof Conflict);
      }
      assert.equal(sends, 1);
      const cancelled = await rival.getJob(context, cancelling.id);
      assert.equal(cancelled.state, decision.status === 'rejected' ? 'cancelled' : 'cancelling');
      assert.equal(cancelled.generation, decision.status === 'rejected' ? 0 : 1);

      const stale = await accept();
      const send = await claim(producer, stale);
      await assert.rejects(send(async attemptId => {
        const original = await rival.getAttempt(context, stale.id, 1);
        assert.equal(attemptId, original.id);
        // Exercise replacement using the existing trusted settlement capability with synthetic evidence.
        await control.settle(target(stale, original), settlement('failed', true));
        const replacement = await claim(rival, stale);
        await replacement(async () => 'FixtureNative2');
        return 'StaleNativeId';
      }), NotFound);
      const replacement = await rival.getBallistaDispatch(context, stale.id);
      assert.equal(replacement.fence.generation, 2);
      assert.equal(replacement.upstreamId, 'FixtureNative2');
      const original = await rival.getAttempt(context, stale.id, 1);
      await assert.rejects(reconciliation.load(original.id), NotFound);
    } finally {
      await peer.close();
    }
  });

  await t.test('concurrent acceptance replays one job and rejects fingerprint and operation conflicts', async () => {
    const request = input();
    const peer = await contextFor();
    const accepted = await Promise.all([store.accept(context, request), store.accept(peer, request)]);
    assert.deepEqual(accepted[0], accepted[1]);
    assert.equal(accepted[0]?.state, 'accepted');
    for (const changed of [
      { ...request, expiresAt: future(120_000) },
      { ...request, idempotencyKey: randomUUID() },
      { ...request, queryDigest: digest('different query') },
    ]) await assert.rejects(store.accept(context, changed), Conflict);
    await assert.rejects(store.accept(context, { ...request, input: { ...request.input,
      scenario: { id: 'scenario-1', revision: 1 },
    } }), Conflict);
    const scenario = { id: 'scenario-1', revision: 1 };
    const scenarioInput = input();
    const scenarioContext = await contextFor(principal, model.scoped(scenario.id, undefined));
    await assert.rejects(store.accept(scenarioContext, { ...scenarioInput, input: { ...scenarioInput.input, scenario } }), /verified Scenario/);
    await assert.rejects(store.accept(scenarioContext, scenarioInput), /verified Scenario/);
    await assert.rejects(store.getJob(scenarioContext, accepted[0]!.id), /verified Scenario/);
  });

  await t.test('Agents budget ref is scoped, leased and replayed independently of the Foundry attempt UUID', async () => {
    const budget = { original_run_id: randomUUID(), root_grant_id: randomUUID(), child_grant_id: randomUUID(),
      deadline_unix_ms: Date.now() + 30_000, intent_fingerprint: digest('budget-intent') };
    const job = await store.accept(context, { ...input(), budget });
    const ref: QueryBudgetRef = {
      version: 1, ...budget, installation_id: scope.installationId, tenant_id: scope.tenantId,
      actor_id: principal.owner, ontology_id: model.document.id, operation_id: job.logicalOperationId,
      attempt_id: randomUUID(), lease_id: randomUUID(), reservation_generation: 1, lease_expires_at_unix_ms: Date.now() + 15_000,
    };
    assert.equal(Date.parse(job.expiresAt), budget.deadline_unix_ms);
    for (const mismatched of [null, { ...ref, actor_id: 'other' }, { ...ref, tenant_id: randomUUID() },
      { ...ref, operation_id: randomUUID() }, { ...ref, root_grant_id: randomUUID() }]) {
      await assert.rejects(store.claimAttempt(context, job.id, 20_000, mismatched), InvalidInput);
    }
    await assert.rejects(store.claimAttempt(context, job.id, 20_000, { ...ref, lease_expires_at_unix_ms: Date.now() - 1 }), Conflict);
    const attempt = await store.claimAttempt(context, job.id, 20_000, ref);
    assert.notEqual(attempt.id, ref.attempt_id);
    assert.deepEqual(attempt.budget, ref);
    assert.equal(Date.parse(attempt.leaseExpiresAt), ref.lease_expires_at_unix_ms);
    assert.deepEqual(await store.claimAttempt(context, job.id, 20_000, ref), attempt);
    await assert.rejects(store.claimAttempt(context, job.id, 20_000, { ...ref, lease_id: randomUUID() }), Conflict);
    await control.settle(target(job, attempt), settlement('failed', true));
    await assert.rejects(store.claimAttempt(context, job.id, 20_000, ref), Conflict);
    const nextRef = { ...ref, attempt_id: randomUUID(), lease_id: randomUUID(), reservation_generation: 2 };
    const next = await store.claimAttempt(context, job.id, 20_000, nextRef);
    assert.equal(next.generation, attempt.generation + 1);
    assert.deepEqual((await store.getAttempt(context, job.id, next.generation)).budget, nextRef);
  });

  await t.test('one lease wins, incomplete output rolls back, and complete publication replays once', async () => {
    const job = await store.accept(context, input());
    const peer = await contextFor();
    const results = await Promise.allSettled([store.claimAttempt(context, job.id, 5000, null), store.claimAttempt(peer, job.id, 5000, null)]);
    assert.equal(results.filter(outcome => outcome.status === 'fulfilled').length, 1);
    const attempt = results.find(outcome => outcome.status === 'fulfilled')!.value;
    assert.equal(attempt.budget, null);
    const output = manifest();
    const usage = { scannedBytes: 0, shuffleBytes: null, spillBytes: null, resultRows: 3, resultBytes: 133,
      cpuMilliseconds: null, wallMilliseconds: 5 };
    await assert.rejects(async () => store.publish(context, job.id, fence(attempt), { ...output, complete: false }, usage), InvalidInput);
    await assert.rejects(async () => store.publish(context, job.id, fence(attempt), { ...output, rows: 4 }, usage), /reconcile/);
    await assert.rejects(async () => store.publish(context, job.id, fence(attempt), output, { ...usage, scannedBytes: Infinity }), /number/);
    await assert.rejects(store.publish(context, job.id, fence(attempt), { ...output, expiresAt: future(-1) }, usage), Conflict);
    assert.equal((await store.getJob(context, job.id)).resultId, null);
    assert.equal((await store.getAttempt(context, job.id, attempt.generation)).state, 'running');
    const [resultId, duplicate] = await Promise.all([store.publish(context, job.id, fence(attempt), output, usage),
      store.publish(peer, job.id, fence(attempt), output, usage)]);
    assert.equal(resultId, duplicate);
    assert.equal((await store.getJob(context, job.id)).state, 'succeeded');
    assert.deepEqual(await store.getResult(context, job.id, resultId), output);
    assert.deepEqual((await store.getAttempt(context, job.id, attempt.generation)).usage, usage);
    await assert.rejects(store.publish(context, job.id, fence(attempt), { ...output, checksum: digest('other') }, usage), Conflict);
  });

  await t.test('lease expiry blocks replacement until trusted settlement and rejects late results', async () => {
    const job = await store.accept(context, input());
    const old = await store.claimAttempt(context, job.id, 1, null);
    await db.query('SELECT pg_sleep(0.02)');
    await assert.rejects(store.publish(context, job.id, fence(old), manifest(), null), Conflict);
    await assert.rejects(store.claimAttempt(context, job.id, 5000, null), /awaits settlement/);
    const state = await db.query(`SELECT state FROM ${db.schema}.query_jobs WHERE id=$1`, [job.id]);
    assert.equal(state.rows[0]?.state, 'reconciling');
    const pending = await store.getAttempt(context, job.id, old.generation);
    assert.equal(pending.state, 'running');
    assert.equal(pending.finishedAt, null);
    assert.equal(pending.usage, null);
    await assert.rejects(db.query(`
      UPDATE ${db.schema}.query_attempts SET state='cancelled',finished_at=clock_timestamp()
      WHERE id=$1
    `, [old.id]), { code: '23514' });
    const proof = settlement('cancelled', true);
    const [stopped, replay] = await Promise.all([control.settle(target(job, old), proof), control.settle(target(job, old), proof)]);
    assert.deepEqual(stopped, replay);
    assert.equal(stopped.state, 'cancelled');
    assert.equal(stopped.usage, null);
    const next = await store.claimAttempt(context, job.id, 5000, null);
    assert.equal(next.generation, old.generation + 1);
    assert.deepEqual(await control.settle(target(job, old), proof), stopped);
    await control.requestStop(target(job, old));
    assert.equal((await store.getJob(context, job.id)).state, 'running');
    await assert.rejects(control.settle(target(job, old), { ...proof, retry: false }), Conflict);
    await assert.rejects(control.settle(target(job, old), settlement('failed')), Conflict);
    await assert.rejects(store.publish(context, job.id, fence(old), manifest(), null), Conflict);
  });

  await t.test('cancellation versus publication has one winner and deadlines apply after acquiring the lock', async () => {
    const unstarted = await store.accept(context, input());
    assert.equal((await store.cancel(context, unstarted.id)).state, 'cancelled');
    const racing = await store.accept(context, input());
    const active = await store.claimAttempt(context, racing.id, 5000, null);
    const publisher = await contextFor();
    const [cancellation, publication] = await Promise.allSettled([
      store.cancel(context, racing.id), store.publish(publisher, racing.id, fence(active), manifest(), null),
    ]);
    assert.equal(cancellation.status, 'fulfilled');
    const settled = await store.getJob(context, racing.id);
    assert.equal(settled.state, publication.status === 'fulfilled' ? 'succeeded' : 'cancelling');
    assert.equal(settled.resultId, publication.status === 'fulfilled' ? publication.value : null);
    assert.equal((await store.getAttempt(context, racing.id, active.generation)).state,
      publication.status === 'fulfilled' ? 'succeeded' : 'running');

    const cancelled = await store.accept(context, input());
    const stopping = await store.claimAttempt(context, cancelled.id, 5000, null);
    const cancelling = await store.cancel(context, cancelled.id);
    assert.equal(cancelling.state, 'cancelling');
    assert.ok(cancelling.cancellationRequestedAt);
    assert.deepEqual(await store.cancel(context, cancelled.id), cancelling);
    assert.equal((await store.getAttempt(context, cancelled.id, stopping.generation)).finishedAt, null);
    await assert.rejects(store.claimAttempt(context, cancelled.id, 5000, null), Conflict);
    const usage = { scannedBytes: null, shuffleBytes: null, spillBytes: null, resultRows: null, resultBytes: null,
      cpuMilliseconds: 0, wallMilliseconds: null };
    const [verified, late] = await Promise.allSettled([
      control.settle(target(cancelled, stopping), { ...settlement('cancelled', true), usage }),
      store.publish(publisher, cancelled.id, fence(stopping), manifest(), null),
    ]);
    assert.equal(verified.status, 'fulfilled');
    assert.equal(late.status, 'rejected');
    const finalAttempt = await store.getAttempt(context, cancelled.id, stopping.generation);
    assert.equal(finalAttempt.state, 'cancelled');
    assert.ok(finalAttempt.finishedAt);
    assert.deepEqual(finalAttempt.usage, usage);
    assert.equal((await store.getJob(context, cancelled.id)).state, 'cancelled');

    const expiring = await store.accept(context, { ...input(), expiresAt: future(1150) });
    const attempt = await store.claimAttempt(context, expiring.id, 5000, null);
    const { settledPublish } = await db.transaction(async client => {
      await db.query(`SELECT id FROM ${db.schema}.query_jobs WHERE id=$1 FOR UPDATE`, [expiring.id], client);
      const settledPublish = assert.rejects(store.publish(publisher, expiring.id, fence(attempt), manifest(), null), Conflict);
      await db.query('SELECT pg_sleep(1.35)', [], client);
      return { settledPublish };
    });
    await settledPublish;
    assert.equal((await store.getJob(context, expiring.id)).state, 'reconciling');
    assert.equal((await store.getAttempt(context, expiring.id, attempt.generation)).state, 'running');
    await control.settle(target(expiring, attempt), settlement('failed', true));
    assert.equal((await store.getJob(context, expiring.id)).state, 'expired');
    await assert.rejects(store.claimAttempt(context, expiring.id, 5000, null), Conflict);
  });

  await t.test('scope, grants, restart readback, and result expiry', async () => {
    const request = input();
    const job = await store.accept(context, request);
    const attempt = await store.claimAttempt(context, job.id, 5000, null);
    const output = manifest();
    const resultId = await store.publish(context, job.id, fence(attempt), output, null);
    await assert.rejects(store.getJob({ ...context, access: undefined! }, job.id), Unauthorized);
    await assert.rejects(store.getJob(await contextFor({ ...principal, scopes: [] }), job.id), PermissionDenied);
    const other = { ...principal, owner: 'user:other' };
    await setGrants(db, other.owner, businessGrants(model));
    const outsider = await contextFor(other);
    await assert.rejects(store.getJob(outsider, job.id), NotFound);
    await assert.rejects(store.cancel(outsider, job.id), NotFound);
    await assert.rejects(store.getAttempt(outsider, job.id, attempt.generation), NotFound);
    await assert.rejects(store.getResult(outsider, job.id, resultId), NotFound);
    await assert.rejects(store.getJob({ ...context, access: context.access.forSharedCatalog() }, job.id), NotFound);
    await assert.rejects(store.getResult(await contextFor(principal, ontology('DifferentOntology')), job.id, resultId), NotFound);
    await assert.rejects(new QueryExecutionStore(db, { ...scope, tenantId: randomUUID() }).getJob(context, job.id), NotFound);
    await assert.rejects(new QueryExecutionStore(db, { ...scope, installationId: 'installation-2' }).getJob(context, job.id), NotFound);
    const revoked = await store.accept(context, input());
    const outstanding = await store.claimAttempt(context, revoked.id, 5000, null);
    const stopTarget = target(revoked, outstanding);
    await setGrants(db, principal.owner, []);
    await assert.rejects(store.getResult(await contextFor(), job.id, resultId), PermissionDenied);
    await assert.rejects(store.cancel(await contextFor(), revoked.id), PermissionDenied);
    await assert.rejects(control.requestStop({ ...stopTarget, scope: { ...stopTarget.scope, actorId: other.owner } }), NotFound);
    await assert.rejects(control.settle({ ...stopTarget, dataOwner: other.owner }, settlement()), NotFound);
    await control.requestStop(stopTarget);
    await control.requestStop(stopTarget);
    await setGrants(db, principal.owner, businessGrants(model));

    await db.close();
    db = new Database(connection, schema);
    store = openStore();
    context = await contextFor();
    assert.equal((await store.getJob(context, revoked.id)).state, 'reconciling');
    assert.equal((await store.getAttempt(context, revoked.id, outstanding.generation)).usage, null);
    await setGrants(db, principal.owner, []);
    const stopped = await control.settle(stopTarget, settlement('failed'));
    assert.equal(stopped.state, 'failed');
    await assert.rejects(store.getResult(await contextFor(), job.id, resultId), PermissionDenied);
    await setGrants(db, principal.owner, businessGrants(model));
    assert.equal((await store.accept(context, request)).resultId, resultId);
    assert.equal((await store.getAttempt(context, job.id, attempt.generation)).state, 'succeeded');
    assert.deepEqual(await store.getResult(context, job.id, resultId), output);

    const expiring = await store.accept(context, input());
    const active = await store.claimAttempt(context, expiring.id, 5000, null);
    const expiringId = await store.publish(context, expiring.id, fence(active), { ...manifest(), expiresAt: future(1000) }, null);
    await db.query('SELECT pg_sleep(1.1)');
    await assert.rejects(store.getResult(context, expiring.id, expiringId), NotFound);
    assert.equal((await store.getJob(context, expiring.id)).resultId, expiringId);
  });
});
