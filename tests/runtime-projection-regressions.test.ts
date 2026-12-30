import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { documentChunkType } from '../packages/ontology/documents.js';
import { Objects } from '../packages/runtime/objects.js';
import { scanParquetFile } from '../packages/runtime/parquet-input.js';
import { tryCompilePipelineToDataFusionSql } from '../packages/runtime/pipeline-datafusion.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { NativeBallistaStagedTransport } from '../packages/runtime/query-execution/native-ballista-transport.js';
import { StagedOntologySqlService } from '../packages/runtime/query-execution/staged-sql.js';
import { computeScenarioImpactInTx } from '../packages/runtime/scenario-impact.js';
import { SemanticSearch } from '../packages/runtime/semantic.js';
import { generateOntologyModulePair, generateOntologyTypes } from '../packages/sdk/generate.js';
import { TypedOntologyClient, TypedInterfaceObjectSet, TypedObjectSet } from '../packages/sdk/typed-client.js';

const customers = 'tests/fixtures/customers.parquet';

test('DataFusion declines coercive normalization and mapping defaults', () => {
  for (const defaultValue of [false, 0]) {
    const inputsByAlias = new Map([['src', {
      alias: 'src', snapshotId: 's', storageFormat: 'parquet' as const, storageUri: customers, rowCount: 6000,
      schema: { format: 'parquet' as const, columns: [{ name: 'v', type: 'integer' as const, nullable: true }] },
    }]]);
    for (const step of [
      { kind: 'normalize', rules: [{ field: 'v', defaultValue }] },
      { kind: 'map_fields', mappings: [{ sourceField: 'v', targetField: 'x', defaultValue }] },
    ]) {
      assert.equal(tryCompilePipelineToDataFusionSql({ primaryAlias: 'src', inputsByAlias, steps: [step as never] }), null);
    }
  }
});

test('post-aggregate quarantine uses original cardinality, ordinary row evaluation keeps its own count', async () => {
  const pipelines: Pipelines = Object.create(Pipelines.prototype);
  Object.assign(pipelines, { checkTargetClassificationPreservation: () => ({}) });
  const evaluate = (originalPrimaryInputRows?: number) => pipelines['evaluatePipelineRows'](
    {} as never, {} as never, { definition: { steps: [], expectations: [
      { name: 'id', kind: 'not_null', field: 'id', onFailure: 'quarantine' },
      { name: 'ratio', kind: 'row_count_bounds', maxQuarantineRatio: 0.01 },
    ] } } as never,
    [{ rowLocator: '0', data: {}, rawRow: {}, inputSnapshotId: 's' }], new Map(),
    { outputClassification: {} as never, skipTransformSteps: true, originalPrimaryInputRows },
  );
  const pushed = await evaluate(6000);
  assert.equal(pushed.outcomes[0]?.outcome, 'quarantined');
  assert.equal(pushed.aborted, false);
  assert.equal((await evaluate()).aborted, true);
});

test('integer Parquet watermarks compare numerically across digit boundaries and above 2^53', async () => {
  const { rows, watermarkFrom, watermarkTo } = await scanParquetFile(customers, {
    watermark: { column: 'seq', columnType: 'integer', from: '99', to: '9007199254740993', bounded: true },
  });
  assert.equal(rows.length, 2);
  assert.equal(watermarkFrom, '9007199254740992');
  assert.equal(watermarkTo, '9007199254740993');
});

test('worker partitions remain available until a successful publication', async () => {
  const bytes = await readFile(customers);
  const events: string[] = [];
  const transport = new NativeBallistaStagedTransport({
    endpoints: ['http://localhost'],
    fetchImpl: async (url, options) => {
      if (options?.method === 'DELETE') { events.push('delete'); return Response.json({ deleted: true }); }
      if (String(url).includes('/partitions/')) { events.push('download'); return new Response(bytes); }
      return Response.json({ status: 'successful', partitionCount: 1 });
    },
  });
  for (const published of [false, true]) {
    const output = await transport.collect('job');
    for await (const part of output.partitions) assert.equal(part.ordinal, 0);
    assert.ok(!events.includes('delete'));
    if (published) await output.releaseAfterPublish!();
  }
  assert.deepEqual(events, ['download', 'download', 'delete']);
});

test('wide staged views include explicit and Interface-mapped columns, reject an unbounded wildcard', async () => {
  const service: StagedOntologySqlService = Object.create(StagedOntologySqlService.prototype);
  const exported: string[][] = [];
  const stop = new Error('stop at export');
  Object.assign(service, { ballista: { exporter: {
    export: async (_ctx: unknown, input: { objects: { fields: string[] }[] }) => {
      exported.push(input.objects[0]!.fields);
      throw stop;
    },
  } } });
  const names = Array.from({ length: 35 }, (_, i) => 'col' + String(i).padStart(2, '0'));
  const properties = Object.fromEntries(names.map(name => [name, { schema: { type: 'string' } }]));
  const model = {
    document: { id: 'test' }, concreteTypes: () => ['Account'],
    object: () => ({ properties, interfaces: { Customer: { properties: { title: 'col34' } } } }),
  };
  const submit = (sql: string) => service['submitViaBallista'](
    { principal: { owner: 'u' }, actorOwner: 'u', requireReadScope() {} } as never, model as never, {} as never,
    { sql, objectTypes: ['Account'], interfaces: ['Customer'], linkTypes: [], declaredDefaults: {}, parameterNames: [] }, {},
  );
  await assert.rejects(submit('SELECT "title", c.col32 FROM Customer c WHERE col33 <> \'col11\''), stop);
  await assert.rejects(submit('SELECT c.col32 * c.col33 AS total FROM Account c'), stop);
  await assert.rejects(submit('SELECT COUNT(*) FROM Account'), stop);
  assert.deepEqual(exported, [['col32', 'col33', 'col34'], ['col32', 'col33'], []]);
  await assert.rejects(submit('SELECT c.* FROM Account c'), /at most 30/);
  await assert.rejects(submit('SELECT * FROM Account'), /at most 30/);
  await assert.rejects(submit('SELECT ' + names.join(', ') + ' FROM Account'), /at most 30/);
  assert.equal(exported.length, 3);
});

test('linked derived impact propagates to the next aggregate and stops at the configured bound', async t => {
  const linked = (link: string) => ({ properties: { total: { derived: { op: 'linked', path: [{ link }] } } } });
  const objects = new Map([['Company', linked('departments')], ['Department', linked('employees')]]);
  const model = {
    objects, object: (name: string) => objects.get(name),
    navigation: (_type: string, link: string) => ({ link, forward: true, target: link === 'employees' ? 'Employee' : 'Department' }),
  };
  const calls: string[] = [];
  const db = { objectScoped: () => false, query: async (_sql: string, args: unknown[]) => {
    if (args.length === 1) return { rows: [{ owner: 'a' }] };
    calls.push(String(args[2]));
    return { rows: [{ id: args[2] === 'employees' ? 'd' : 'c' }] };
  } };
  t.mock.method(Objects.prototype, 'read', async function(this: Objects, ref: unknown) {
    return { ref, properties: { total: this.model.scenario ? 9 : 7 } };
  });
  const run = (maxAffectedObjects: number) => computeScenarioImpactInTx(
    db as never, { actorOwner: 'a', readableScopes: ['a'] } as never, model as never, { ...model, scenario: 's' } as never,
    { id: 's', objects: [{ ref: { type: 'Employee', id: 'e' } }], links: [] } as never, { maxAffectedObjects }, {} as never,
  );
  const result = await run(10);
  assert.deepEqual(calls, ['employees', 'departments']);
  assert.deepEqual(result.derivedImpacts.map(i => i.ref.id), ['c', 'd']);
  assert.equal(result.truncated, false);
  assert.equal((await run(1)).truncated, true);
});

test('document-scoped semantic filtering intersects chunks and checks property access', async () => {
  const db = {
    withOwner: (_owner: string, fn: () => unknown) => fn(), transaction: (fn: (client: object) => unknown) => fn({}),
    query: async () => ({ rows: [] }), objectScoped: () => false,
  };
  const semantic = new SemanticSearch(db as never, {} as never);
  Object.assign(semantic, { documentChunks: async () => ['allowed', 'other'].map((id, index) => ({
    ref: { type: documentChunkType, id }, properties: { text: id, index, startOffset: 0, endOffset: 1, documentId: 'doc' },
  })) });
  const access = {
    actorOwner: 'u', readableScopes: ['u'], refresh() {}, canSeeModelData: () => true,
    property: (_model: unknown, _type: string, name: string) => { if (name === 'denied') throw new Error('denied'); },
  };
  const model = { document: { id: 'test' }, objects: new Map(), object: () => ({ properties: {} }), propertyPath() {} };
  const search = (property: string) => semantic['withCandidates'](
    access as never, model as never, { type: documentChunkType, property: 'text' } as never,
    async ({ candidates }) => candidates.map(c => c.object.ref.id), {} as never, { op: 'eq', property, value: 'allowed' },
  );
  assert.deepEqual((await search('text')).value, ['allowed']);
  await assert.rejects(search('denied'), /denied/);
});

test('generated SDK identifies leaf Interfaces without changing enumerable link targets', async () => {
  type Bindings = {
    objects: { Row: {} }, functions: {}, actions: {},
    interfaces: {
      Source: { properties: {}, links: { target: { target: 'Leaf', cardinality: 'one' }, row: { target: 'Row', cardinality: 'one' } } },
      Leaf: { properties: {}, actions: { check: {} } },
    },
  };
  const base = { properties: {}, optionalProperties: [], actions: {}, links: {} };
  const document = {
    id: 'test', version: '1', actionTypes: [], functionTypes: [], linkTypes: [],
    objectTypes: [{ apiName: 'Row', properties: {}, interfaces: {} }],
    interfaceTypes: [
      { ...base, apiName: 'Source', links: { target: { target: 'Leaf', cardinality: 'one' }, row: { target: 'Row', cardinality: 'one' } } },
      { ...base, apiName: 'Leaf', actions: { check: { parameters: {} } } },
    ],
  } as never;
  const { js } = generateOntologyModulePair(document);
  assert.match(generateOntologyTypes(document), /mdn\.sdk\.interfaceNames/);
  const module = await import('data:text/javascript;base64,' + Buffer.from(js).toString('base64'));
  assert.deepEqual(Object.keys(module.linkTargets), ['Source']);
  assert.ok(Object.isFrozen(module.linkTargets));
  const client = {
    evaluateSet: async ({ view }: { view: string }) => { assert.equal(view, 'Leaf'); return { items: [] }; },
    executeInterfaceAction: async (input: { interface: string }) => { assert.equal(input.interface, 'Leaf'); },
  };
  const source = new TypedOntologyClient<Bindings>(client as never, module.linkTargets).interfaceSet('Source');
  const leaf = source.pivotTo('target');
  assert.ok(leaf instanceof TypedInterfaceObjectSet);
  await leaf.fetch();
  await leaf.applyAction('check', {}, 'request');
  assert.ok(source.pivotTo('row') instanceof TypedObjectSet);
  assert.ok(source.pivotTo('target', { isInterfaceTarget: false }) instanceof TypedObjectSet);
});
