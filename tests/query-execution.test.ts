import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { test } from 'node:test';
import { Conflict, InvalidInput, NotFound, PermissionDenied, Unauthorized, digest, type Principal } from '../packages/core/identity.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { PublishedOntology } from '../packages/runtime/metadata.js';
import { type AcceptQuery, type QueryAttempt, type QueryBudgetRef, type ResultManifest } from '../packages/runtime/query-execution/contracts.js';
import { initializeQueryExecution, QueryExecutionStore } from '../packages/runtime/query-execution/store.js';

const scope = { installationId: 'installation-1', tenantId: randomUUID() };
const principal: Principal = { owner: 'user:query-owner', scopes: ['ontology:read'] };
const future = (milliseconds = 60_000) => new Date(Date.now() + milliseconds).toISOString();
const checked = (ref: string) => ({ ref, sha256: digest(ref) });
const fence = ({ id, generation }: QueryAttempt) => ({ id, generation });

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

test('internal query execution on PostgreSQL', { timeout: 30_000 }, async t => {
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
  await db.initialize();
  const existing = await db.query('SELECT to_regclass($1) AS relation', [schema + '.query_jobs']);
  assert.equal(existing.rows[0]?.relation, null);
  await Promise.all([initializeQueryExecution(db), initializeQueryExecution(db)]);
  let store = new QueryExecutionStore(db, scope);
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
    const scoped = await store.accept(scenarioContext, { ...scenarioInput, input: { ...scenarioInput.input, scenario } });
    assert.deepEqual(scoped.input.scenario, scenario);
    await assert.rejects(store.getJob(context, scoped.id), Conflict);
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
    await store.failAttempt(context, job.id, fence(attempt), true, null);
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

  await t.test('lease expiry, retry and cancellation fence late workers', async () => {
    const job = await store.accept(context, input());
    const old = await store.claimAttempt(context, job.id, 1, null);
    await db.query('SELECT pg_sleep(0.02)');
    await assert.rejects(store.publish(context, job.id, fence(old), manifest(), null), Conflict);
    const next = await store.claimAttempt(context, job.id, 5000, null);
    assert.equal(next.generation, old.generation + 1);
    assert.equal((await store.getAttempt(context, job.id, old.generation)).state, 'superseded');
    await assert.rejects(store.publish(context, job.id, fence(old), manifest(), null), Conflict);
    const failure = await store.failAttempt(context, job.id, fence(next), true, null);
    assert.equal(failure.state, 'failed');
    const latest = await store.claimAttempt(context, job.id, 5000, null);
    const cancelled = await store.cancel(context, job.id);
    assert.equal(cancelled.state, 'cancelled');
    assert.ok(cancelled.cancellationRequestedAt);
    assert.deepEqual(await store.cancel(context, job.id), cancelled);
    assert.equal((await store.getAttempt(context, job.id, latest.generation)).state, 'cancelled');
    await assert.rejects(store.publish(context, job.id, fence(latest), manifest(), null), Conflict);
    assert.equal((await store.getJob(context, job.id)).resultId, null);
  });

  await t.test('cancellation versus publication has one winner and deadlines apply after acquiring the lock', async () => {
    const racing = await store.accept(context, input());
    const active = await store.claimAttempt(context, racing.id, 5000, null);
    const publisher = await contextFor();
    const [cancellation, publication] = await Promise.allSettled([
      store.cancel(context, racing.id), store.publish(publisher, racing.id, fence(active), manifest(), null),
    ]);
    assert.equal(cancellation.status, 'fulfilled');
    const settled = await store.getJob(context, racing.id);
    assert.equal(settled.state, publication.status === 'fulfilled' ? 'succeeded' : 'cancelled');
    assert.equal(settled.resultId, publication.status === 'fulfilled' ? publication.value : null);
    assert.equal((await store.getAttempt(context, racing.id, active.generation)).state, settled.state);

    const expiring = await store.accept(context, { ...input(), expiresAt: future(1150) });
    const attempt = await store.claimAttempt(context, expiring.id, 5000, null);
    const { settledPublish } = await db.transaction(async client => {
      await db.query(`SELECT id FROM ${db.schema}.query_jobs WHERE id=$1 FOR UPDATE`, [expiring.id], client);
      const settledPublish = assert.rejects(store.publish(publisher, expiring.id, fence(attempt), manifest(), null), Conflict);
      await db.query('SELECT pg_sleep(1.35)', [], client);
      return { settledPublish };
    });
    await settledPublish;
    assert.equal((await store.getJob(context, expiring.id)).state, 'expired');
    assert.equal((await store.getAttempt(context, expiring.id, attempt.generation)).state, 'expired');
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
    await setGrants(db, principal.owner, []);
    await assert.rejects(store.getResult(await contextFor(), job.id, resultId), PermissionDenied);
    await setGrants(db, principal.owner, businessGrants(model));

    await db.close();
    db = new Database(connection, schema);
    store = new QueryExecutionStore(db, scope);
    context = await contextFor();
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
