import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { digest, type Principal } from '../packages/core/identity.js';
import { businessGrants, setGrants } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { PublishedOntology } from '../packages/runtime/metadata.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { QueryInputSnapshotExporter } from '../packages/runtime/query-execution/input-snapshot.js';
import {
  LocalInputSnapshotCatalog, snapshotCatalogId, verifyInputSnapshot, type InputSnapshotCatalog,
  type SnapshotStaging,
} from '../packages/runtime/query-execution/input-snapshot-catalog.js';

const ontologyId = 'SnapshotFixture';
const principal: Principal = { owner: 'user:snapshot', scopes: ['ontology:read'] };
const signal = new AbortController().signal;
const ownership = { owner: principal.owner, other: 'user:other' };
const request = (requestId: string) => ({
  requestId, kind: 'owner-projection',
  objects: [
    { type: 'Target', fields: ['name', 'forbidden', 'masked'] },
    { type: 'Source', fields: ['name'] },
  ],
  links: ['Connected'],
});
const hasCode = (code: string) => (error: unknown) => (error as NodeJS.ErrnoException).code === code;

async function fixture(t: TestContext) {
  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection, 'Use the repository PostgreSQL test runner');
  const endpoint = new URL(connection);
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.equal(endpoint.password, 'synthetic-only');
  const schema = 'eigos_snapshot_' + randomUUID().replaceAll('-', '');
  const db = new Database(connection, schema);
  const writer = new Database(connection, schema);
  const root = await mkdtemp(join(tmpdir(), 'foundry-input-snapshot-'));
  t.after(async () => {
    try { await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`); }
    finally { await Promise.all([db.close(), writer.close(), rm(root, { recursive: true, force: true })]); }
  });
  const installation = { installationId: 'isolated-installation', tenantId: randomUUID() };
  const scope = { ...installation, actorId: principal.owner, ontologyId };
  const catalog = new LocalInputSnapshotCatalog(root);
  const string = { schema: { type: 'string' }, description: 'Fixture field' };
  const model = new PublishedOntology({
    id: ontologyId, version: '1', interfaceTypes: [], functionTypes: [], actionTypes: [], dataSources: [],
    objectTypes: ['Source', 'Target'].map(apiName => ({
      apiName, displayName: apiName, description: 'Fixture object', primaryKey: 'id', titleProperty: 'name',
      scope: 'owner', interfaces: {},
      properties: {
        id: { ...string, required: true }, name: { ...string, required: true }, forbidden: string, masked: string,
        readable: { description: 'Controls visibility', schema: { type: 'boolean' } },
        unmasked: { description: 'Controls cell visibility', schema: { type: 'boolean' } },
        nested: { description: 'Unsupported', schema: { type: 'object' } },
      },
    })),
    linkTypes: [{
      apiName: 'Connected', description: 'Fixture link',
      from: { type: 'Source', name: 'targets', cardinality: 'many' }, to: { type: 'Target', name: 'sources', cardinality: 'many' },
      properties: { note: string },
    }],
  }, digest(ontologyId), randomUUID(), 'fixture-runtime', { functions: {}, sources: {} });
  await db.initialize();
  await db.query(`INSERT INTO ${db.schema}.releases(digest,body,definition_digest,projection,runtime_id,bindings,state,machinery_states)
    VALUES($1,$2,$3,$4,$5,$6,'active','{}')`, [model.release, model.document, model.digest, model.projection, model.runtimeId, model.bindings]);
  await db.query(`INSERT INTO ${db.schema}.ontology VALUES($1,$2)`, [ontologyId, model.release]);
  await setGrants(db, principal.owner, businessGrants(model));
  await db.query(`INSERT INTO ${db.schema}.property_security VALUES($1,'Target','forbidden')`, [ontologyId]);
  await db.query(`INSERT INTO ${db.schema}.object_policies VALUES($1,'Target',$2)`, [
    ontologyId, objectPolicySchema.parse({
      read: { all: [{ op: 'equals', property: 'readable', value: true }] },
      properties: { masked: { all: [{ op: 'equals', property: 'unmasked', value: true }] } },
    }),
  ]);
  async function object(type: string, id: string, properties: Record<string, unknown>, owner = principal.owner) {
    await db.query(`INSERT INTO ${db.schema}.objects(projection,owner,type,id,properties) VALUES($1,$2,$3,$4,$5)`,
      [model.projection, owner, type, id, { id, ...properties }]);
  }
  async function link(target: string, targetScope = principal.owner) {
    await db.query(`INSERT INTO ${db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to,properties,to_scope)
      VALUES($1,$2,'Connected','Source','s1','Target',$3,false,false,'{"note":"private-link-note"}',$4)`,
    [model.projection, principal.owner, target, targetScope]);
  }
  await object('Source', 's1', { name: 'source-before' });
  await object('Target', 't1', { name: 'target-before', readable: true, unmasked: false, forbidden: 'secret', masked: 'masked-secret' });
  await object('Target', 't2', { name: 'second-target', readable: true, unmasked: true, masked: 'visible-value' });
  await object('Target', 'hidden', { name: 'hidden-target', readable: false });
  await object('Target', 'external', { name: 'different-owner', readable: true }, ownership.other);
  await link('t1');
  await link('hidden');
  await link('external', ownership.other);
  return { db, writer, root, catalog, model, scope, installation };
}

function wrapCatalog(catalog: InputSnapshotCatalog, wrap: (stage: SnapshotStaging) => SnapshotStaging): InputSnapshotCatalog {
  return {
    read: (id, file, bytes, signal) => catalog.read(id, file, bytes, signal),
    stage: async (id, signal) => wrap(await catalog.stage(id, signal)),
  };
}

test('exports authorized PostgreSQL objects and visible links from one cut during concurrent writes', { timeout: 60_000 }, async t => {
  const f = await fixture(t);
  const id = snapshotCatalogId(f.scope, 'before');
  const observer = { writes: 0, version: '', observed: undefined as Date | undefined };
  const interleaved = wrapCatalog(f.catalog, stage => ({
    ...stage,
    async write(file, bytes, signal) {
      await stage.write(file, bytes, signal);
      if (file !== 'p0000.jsonl') return;
      observer.writes++;
      await assert.rejects(f.catalog.read(id, 'manifest.json', 10_000, signal), hasCode('ENOENT'));
      await f.writer.transaction(async client => {
        await f.writer.query(`UPDATE ${f.db.schema}.objects SET properties=jsonb_set(properties,'{name}','"target-after"'),revision=2
          WHERE projection=$1 AND owner=$2 AND type='Target' AND id='t1'`, [f.model.projection, principal.owner], client);
        await f.writer.query(`DELETE FROM ${f.db.schema}.links WHERE projection=$1 AND owner=$2 AND to_id='t1'`, [f.model.projection, principal.owner], client);
        await f.writer.query(`INSERT INTO ${f.db.schema}.links(projection,owner,type,from_type,from_id,to_type,to_id,single_from,single_to)
          VALUES($1,$2,'Connected','Source','s1','Target','t2',false,false)`, [f.model.projection, principal.owner], client);
      });
      const { rows: [after] } = await f.writer.query<{ observed: Date; mvcc: string }>(
        'SELECT statement_timestamp() AS observed, pg_current_snapshot()::text AS mvcc');
      observer.observed = after!.observed;
      observer.version = digest(after!.mvcc);
    },
  }));
  const context = { principal, model: f.model };
  const exporter = (catalog: InputSnapshotCatalog = f.catalog) => new QueryInputSnapshotExporter(f.db, f.installation, catalog, { pageRows: 1 });
  const input = await exporter(interleaved).export(context, request('before'), signal);
  assert.equal(observer.writes, 1);
  assert.ok(Date.parse(input.actualTime) <= observer.observed!.valueOf());
  assert.notEqual(input.commitVector[0]?.commit, observer.version);
  const before = await verifyInputSnapshot(f.catalog, f.scope, 'before', input.manifest, signal);
  assert.equal(input.commitVector[0]?.source, `postgres-mvcc:${before.storageId}`);
  assert.equal(before.rows, 4);
  assert.deepEqual(before.partitions.map(part => part.section), [0, 1, 1, 2]);
  assert.deepEqual(before.sections.map(section => section.kind === 'object' ? section.columns.map(column => column.name) : section.type),
    [['name'], ['masked', 'name'], 'Connected']);
  const parts = await Promise.all(before.partitions.map(part => f.catalog.read(id, part.file, part.bytes, signal)));
  assert.deepEqual(parts.map(part => JSON.parse(part.toString('utf8'))), [
    { id: 's1', revision: '1', properties: { name: 'source-before' } },
    { id: 't1', revision: '1', properties: { name: 'target-before', masked: null } },
    { id: 't2', revision: '1', properties: { name: 'second-target', masked: 'visible-value' } },
    { fromId: 's1', toId: 't1' },
  ]);
  assert.doesNotMatch(Buffer.concat(parts).toString(), /secret|forbidden|hidden|external|private-link-note/);

  const snapshot = async (id: string, exportRequest = request(id)) => {
    const current = await exporter().export(context, exportRequest, signal);
    return verifyInputSnapshot(f.catalog, f.scope, id, current.manifest, signal);
  };
  const after = await snapshot('after');
  const reordered = request('repeat');
  reordered.objects.reverse();
  reordered.objects.forEach(object => object.fields.reverse());
  const repeat = await snapshot('repeat', reordered);
  assert.notEqual(after.contentSha256, before.contentSha256);
  assert.deepEqual(after.partitions, repeat.partitions);
  assert.equal(after.contentSha256, repeat.contentSha256);
  const edge = after.partitions.at(-1)!;
  const edgeBytes = await f.catalog.read(snapshotCatalogId(f.scope, 'after'), edge.file, edge.bytes, signal);
  assert.deepEqual(JSON.parse(edgeBytes.toString()), { fromId: 's1', toId: 't2' });
  assert.equal((await readdir(f.root)).length, 3);
  await assert.rejects(verifyInputSnapshot(f.catalog, { ...f.scope, installationId: 'other-installation' }, 'before', input.manifest, signal),
    /outside its scope/);
  const file = before.partitions[0]!.file;
  await writeFile(join(f.root, id, file), Buffer.alloc(before.partitions[0]!.bytes, 'x'));
  await assert.rejects(verifyInputSnapshot(f.catalog, f.scope, 'before', input.manifest, signal), /partition checksum/);
});

test('rejects unsupported inputs, bounds and cancelled or corrupt captures without publishing', { timeout: 60_000 }, async t => {
  const f = await fixture(t);
  const context = { principal, model: f.model };
  const open = (catalog: InputSnapshotCatalog = f.catalog, bounds: ConstructorParameters<typeof QueryInputSnapshotExporter>[3] = {}) =>
    new QueryInputSnapshotExporter(f.db, f.installation, catalog, { pageRows: 1, ...bounds });
  const sample = request('reject');
  const assertEmpty = async () => assert.deepEqual(await readdir(f.root), []);
  await assert.rejects(open().export(context, { ...sample, minCommit: '1' }, signal), /Minimum commit is unsupported/);
  await assert.rejects(open().export(context, { ...sample, kind: 'raw-sql' }, signal));
  await assert.rejects(open().export(context, { ...sample, where: { name: 'x' } }, signal));
  await assert.rejects(open().export({ ...context, model: f.model.scoped(randomUUID(), undefined) }, sample, signal), /Scenario and overlay/);
  await assert.rejects(open().export({ ...context, model: f.model.scoped(undefined, { base: f.model.release, client: f.db.pool }) }, sample, signal),
    /Scenario and overlay/);
  await assert.rejects(open().export(context, { ...sample, objects: [{ type: 'Target', fields: ['nested'] }], links: [] }, signal),
    /stored scalar/);
  await assert.rejects(open().export(context, { ...sample, objects: [sample.objects[0]] }, signal), /both object types/);
  await assert.rejects(open().export({ ...context, principal: { owner: ownership.other, scopes: principal.scopes } }, sample, signal),
    /Permission required/);
  await assertEmpty();
  for (const bounds of [{ maxRows: 1 }, { maxBytes: 1 }, { maxPartitions: 1 }, { rowBytes: 50 }]) {
    await assert.rejects(open(f.catalog, bounds).export(context, sample, signal), /limit/);
    await assertEmpty();
  }

  const corrupt = wrapCatalog(f.catalog, stage => ({
    ...stage,
    async write(file, bytes, signal) {
      if (file === 'p0001.jsonl') {
        const damaged = Buffer.from(bytes);
        damaged[0] = 0x20;
        await stage.write(file, damaged, signal);
      } else {
        await stage.write(file, bytes, signal);
      }
    },
  }));
  await assert.rejects(open(corrupt).export(context, sample, signal), /partition checksum/);
  await assertEmpty();
  const partial = wrapCatalog(f.catalog, stage => ({
    ...stage,
    async write(file, bytes, signal) {
      if (file === 'p0001.jsonl') throw new Error('Injected partition write failure');
      await stage.write(file, bytes, signal);
    },
  }));
  await assert.rejects(open(partial).export(context, sample, signal), /Injected partition write failure/);
  await assertEmpty();
  const cancellation = new AbortController();
  const cancelled = wrapCatalog(f.catalog, stage => ({
    ...stage,
    async write(file, bytes, signal) {
      await stage.write(file, bytes, signal);
      cancellation.abort(new Error('Cancelled between pages'));
    },
  }));
  await assert.rejects(open(cancelled).export(context, sample, cancellation.signal), /Cancelled between pages/);
  await assertEmpty();
  await f.writer.transaction(async client => {
    await f.writer.query(`LOCK TABLE ${f.db.schema}.objects IN ACCESS EXCLUSIVE MODE`, [], client);
    await assert.rejects(open(f.catalog, { timeoutMs: 800 }).export(context, sample, signal),
      (error: unknown) => (error as Error).name === 'TimeoutError' || hasCode('57014')(error));
  });
  await assertEmpty();

  await f.db.query(`INSERT INTO ${f.db.schema}.property_security VALUES($1,'Target','id')`, [ontologyId]);
  await assert.rejects(open().export(context, sample, signal), /identity must be visible/);
  await assertEmpty();
});

test('publishes exactly one immutable snapshot when the same scoped request races', { timeout: 60_000 }, async t => {
  const f = await fixture(t);
  const exporter = new QueryInputSnapshotExporter(f.db, f.installation, f.catalog);
  const simultaneous = await Promise.allSettled(Array.from({ length: 2 }, () =>
    exporter.export({ principal, model: f.model }, request('race'), signal)));
  const winner = simultaneous.filter(outcome => outcome.status === 'fulfilled');
  const loser = simultaneous.filter(outcome => outcome.status === 'rejected');
  assert.equal(winner.length, 1);
  assert.equal(loser.length, 1);
  assert.match(String(loser[0]!.reason), /already published/);
  await assert.rejects(exporter.export({ principal, model: f.model }, request('race'), signal), /already published/);
  assert.deepEqual(await readdir(f.root), [snapshotCatalogId(f.scope, 'race')]);
  assert.equal((await verifyInputSnapshot(f.catalog, f.scope, 'race', winner[0]!.value.manifest, signal)).rows, 4);
});
