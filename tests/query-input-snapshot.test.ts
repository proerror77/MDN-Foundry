import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { mkdtemp, readdir, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { digest, type Principal } from '../packages/core/identity.js';
import { businessGrants, setGrants } from '../packages/runtime/access.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { PublishedOntology } from '../packages/runtime/metadata.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { QueryInputSnapshotExporter } from '../packages/runtime/query-execution/input-snapshot.js';
import {
  hashSnapshotBytes, LocalInputSnapshotCatalog, snapshotCatalogId, verifyInputSnapshot, type InputSnapshotCatalog,
  type SnapshotStaging,
} from '../packages/runtime/query-execution/input-snapshot-catalog.js';
import { InputSnapshotParquetCodec } from '../packages/runtime/query-execution/input-snapshot-parquet.js';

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
        amount: { description: 'Numeric fixture', schema: { type: 'number' } },
        units: { description: 'Integer fixture', schema: { type: 'integer' } },
        nested: { description: 'Unsupported', schema: { type: 'object' } },
      },
    })),
    linkTypes: [{
      apiName: 'Connected', description: 'Fixture link',
      from: { type: 'Source', name: 'targets', cardinality: 'many' }, to: { type: 'Target', name: 'sources', cardinality: 'many' },
      properties: { note: string },
    }],
  }, digest(ontologyId), randomUUID(), 'fixture-runtime', { functions: {}, sources: {} });
  await initializeDatabase(db);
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
    list: catalog.list?.bind(catalog),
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

const native = process.env.EIGOS_INPUT_SNAPSHOT_BIN;
const parquetOptions = { timeout: 60_000, skip: native ? false : 'Requires the native eigos-input-snapshot binary' };
const parquetRequest = (requestId: string) => ({
  ...request(requestId),
  format: 'foundry-input-parquet-v1',
  objects: [
    { type: 'Target', fields: ['name', 'forbidden', 'masked', 'amount', 'units', 'unmasked'] },
    { type: 'Source', fields: ['name', 'id'] },
  ],
});

test('DataFusion reads the same authorized projection as JSONL with lossless typed Parquet cells', parquetOptions, async t => {
  const f = await fixture(t);
  const codec = new InputSnapshotParquetCodec(native!);
  const context = { principal, model: f.model };
  const quoted = '空,"quoted"\nsecond line\\ e\u0301 🌍\t';
  await f.db.query(`UPDATE ${f.db.schema}.objects
    SET properties=properties || jsonb_build_object('name',$1::text,'amount',0.100,'units',9007199254740993::bigint),
        revision=9223372036854775807::bigint
    WHERE type='Target' AND id='t1'`, [quoted]);
  await f.db.query(`UPDATE ${f.db.schema}.objects SET properties=properties ||
    '{"units":-9223372036854775808.0}'::jsonb WHERE type='Target' AND id='t2'`);
  const exporter = new QueryInputSnapshotExporter(f.db, f.installation, f.catalog, { pageRows: 2 }, codec);
  const plain = { ...parquetRequest('parquet-source'), format: 'foundry-input-jsonl-v1' };
  const jsonl = await exporter.export(context, plain, signal);
  const captured = await verifyInputSnapshot(f.catalog, f.scope, plain.requestId, jsonl.manifest, signal);
  const raw = [];
  for (const part of captured.partitions) {
    raw.push((await f.catalog.read(snapshotCatalogId(f.scope, plain.requestId), part.file, part.bytes, signal)).toString());
  }
  assert.match(raw[1]!, /"units": 9007199254740993[,}]/);
  assert.match(raw[1]!, /"units": -9223372036854775808\.0[,}]/);
  assert.doesNotMatch(raw.join(''), /secret|forbidden|hidden|external|private-link-note/);
  const target = parquetRequest('parquet-typed');
  const input = await exporter.export(context, target, signal);
  const parquet = await verifyInputSnapshot(f.catalog, f.scope, target.requestId, input.manifest, signal, codec);
  assert.equal(parquet.format, target.format);
  assert.deepEqual(parquet.sections, captured.sections);
  assert.equal(parquet.rows, captured.rows);
  assert.deepEqual(parquet.partitions.map(({ section, rows }) => [section, rows]), [[0, 1], [1, 2], [2, 1]]);
  assert.deepEqual(parquet.sections.map(section => section.kind === 'object' ? section.columns.map(column => column.name) : section.type),
    [['id', 'name'], ['amount', 'masked', 'name', 'units', 'unmasked'], 'Connected']);

  const directory = join(f.root, snapshotCatalogId(f.scope, target.requestId));
  const readback = [
    '[0,"s1",1,"s1","source-before"]\n',
    `[0,"t1",9223372036854775807,0.1,null,${JSON.stringify(quoted)},9007199254740993,false]\n`
      + '[1,"t2",1,null,"visible-value","second-target",-9223372036854775808,true]\n',
    '[0,"s1","t1"]\n',
  ];
  for (const [blockIndex, block] of parquet.partitions.entries()) {
    const specPath = join(f.root, 'native-read-spec.json');
    await writeFile(specPath, JSON.stringify({
      section: parquet.sections[block.section], sectionIndex: block.section, blockIndex, rows: block.rows,
    }), { mode: 0o600 });
    const data = execFileSync(native!, ['read', specPath, join(directory, block.file)]);
    assert.equal(data.toString(), readback[blockIndex]);
    assert.equal('logicalSha256' in block && block.logicalSha256, hashSnapshotBytes(data));
    await rm(specPath);
  }
  const reordered = parquetRequest('parquet-reordered');
  reordered.objects.reverse();
  reordered.objects.forEach(object => object.fields.reverse());
  const copy = await exporter.export(context, reordered, signal);
  const repeated = await verifyInputSnapshot(f.catalog, f.scope, reordered.requestId, copy.manifest, signal, codec);
  assert.deepEqual(repeated.partitions, parquet.partitions);
  assert.equal(repeated.contentSha256, parquet.contentSha256);

  const first = parquet.partitions[0]!;
  const savedBlock = await f.catalog.read(snapshotCatalogId(f.scope, target.requestId), first.file, first.bytes, signal);
  const spec = { section: parquet.sections[first.section]!, sectionIndex: first.section, blockIndex: 0, rows: first.rows };
  await assert.rejects(codec.verify({ ...spec, blockIndex: 1 }, savedBlock, signal), /Parquet read rejected/);
  await assert.rejects(codec.verify({ ...spec, rows: first.rows + 1 }, savedBlock, signal), /Parquet read rejected/);
  await assert.rejects(codec.verify(spec, savedBlock.subarray(0, -4), signal), /Parquet read rejected/);
  const verify = () => verifyInputSnapshot(f.catalog, f.scope, target.requestId, input.manifest, signal, codec);
  await rm(join(directory, first.file));
  await assert.rejects(verify(), /inventory differs/);
  await writeFile(join(directory, first.file), Buffer.alloc(first.bytes), { mode: 0o600 });
  await assert.rejects(verify(), /partition checksum/);
  await writeFile(join(directory, first.file), savedBlock);
  await writeFile(join(directory, 'p0999.parquet'), savedBlock, { mode: 0o600 });
  await assert.rejects(verify(), /inventory differs/);
  await rm(join(directory, 'p0999.parquet'));
  await verify();
});

test('rejects unsupported or damaged Parquet captures and cleans both stages', parquetOptions, async t => {
  const f = await fixture(t);
  const codec = new InputSnapshotParquetCodec(native!);
  const context = { principal, model: f.model };
  const candidate = parquetRequest('parquet-reject');
  const open = (catalog: InputSnapshotCatalog = f.catalog, bounds: ConstructorParameters<typeof QueryInputSnapshotExporter>[3] = {}) =>
    new QueryInputSnapshotExporter(f.db, f.installation, catalog, { pageRows: 1, ...bounds }, codec);
  const assertEmpty = async () => assert.deepEqual(await readdir(f.root), []);
  for (const value of [
    '{"units":9223372036854775808}', '{"units":1.5}', '{"units":"42"}',
    '{"amount":9007199254740993}', '{"amount":0.1000000000000000000001}', '{"amount":1e400}',
    '{"unmasked":{}}',
  ]) {
    await f.db.query(`UPDATE ${f.db.schema}.objects SET properties=properties || $1::jsonb WHERE type='Target' AND id='t2'`, [value]);
    await assert.rejects(open().export(context, candidate, signal), /Parquet write rejected/);
    await assertEmpty();
    await f.db.query(`UPDATE ${f.db.schema}.objects SET properties=(properties - ARRAY['units','amount']) ||
      '{"unmasked":true}'::jsonb WHERE type='Target' AND id='t2'`);
  }
  await assert.rejects(open(f.catalog, { maxBytes: 700 }).export(context, candidate, signal), /output byte limit/);
  await assertEmpty();

  for (const extension of ['jsonl', 'parquet']) {
    const corrupt = wrapCatalog(f.catalog, stage => ({
      ...stage,
      write(file, bytes, signal) {
        return stage.write(file, file === `p0001.${extension}` ? Buffer.alloc(bytes.length) : bytes, signal);
      },
    }));
    await assert.rejects(open(corrupt).export(context, candidate, signal), /partition checksum/);
    await assertEmpty();
  }
  const extra = wrapCatalog(f.catalog, stage => ({
    ...stage,
    async write(file, bytes, signal) {
      await stage.write(file, bytes, signal);
      if (file === 'p0001.parquet') await stage.write('p0999.parquet', bytes, signal);
    },
  }));
  await assert.rejects(open(extra).export(context, candidate, signal), /inventory differs/);
  await assertEmpty();
  const missing = wrapCatalog(f.catalog, stage => ({
    ...stage,
    async write(file, bytes, signal) {
      if (file !== 'p0001.parquet') await stage.write(file, bytes, signal);
    },
  }));
  await assert.rejects(open(missing).export(context, candidate, signal), hasCode('ENOENT'));
  await assertEmpty();

  const cancellation = new AbortController();
  const cancelled = wrapCatalog(f.catalog, stage => ({
    ...stage,
    async write(file, bytes, signal) {
      await stage.write(file, bytes, signal);
      if (file === 'p0000.parquet') {
        await assert.rejects(f.catalog.read(snapshotCatalogId(f.scope, candidate.requestId), 'manifest.json', 10_000, signal),
          hasCode('ENOENT'));
        cancellation.abort(new Error('Cancelled after a verified Parquet block'));
      }
    },
  }));
  await assert.rejects(open(cancelled).export(context, candidate, cancellation.signal), /Cancelled after a verified Parquet block/);
  await assertEmpty();
});

test('Parquet publication has one winner across concurrent exports and replay', parquetOptions, async t => {
  const f = await fixture(t);
  const codec = new InputSnapshotParquetCodec(native!);
  const exporter = new QueryInputSnapshotExporter(f.db, f.installation, f.catalog, undefined, codec);
  const context = { principal, model: f.model };
  const candidate = parquetRequest('parquet-race');
  const [one, two] = await Promise.allSettled([1, 2].map(() => exporter.export(context, candidate, signal)));
  const [win, loss] = one!.status === 'fulfilled' ? [one!, two!] : [two!, one!];
  assert.equal(win.status, 'fulfilled');
  assert.equal(loss.status, 'rejected');
  assert.match(String(loss.reason), /already published/);
  await assert.rejects(exporter.export(context, candidate, signal), /already published/);
  await assert.rejects(exporter.export(context, request(candidate.requestId), signal), /already published/);
  assert.deepEqual(await readdir(f.root), [snapshotCatalogId(f.scope, candidate.requestId)]);
  const manifest = await verifyInputSnapshot(f.catalog, f.scope, candidate.requestId, win.value.manifest, signal, codec);
  assert.equal(manifest.rows, 4);
});
