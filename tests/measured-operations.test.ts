import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { join, resolve } from 'node:path';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { test } from 'node:test';
import * as gateway from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { foundryEnv } from '../packages/core/env-compat.js';
import type { Classification } from '../packages/ontology/classification.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Applications } from '../packages/runtime/applications.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import type { Database } from '../packages/runtime/database.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { defaultKernels } from '../packages/runtime/kernel/registry.js';
import type { PublishedOntology } from '../packages/runtime/published-ontology.js';
import { Datasets } from '../packages/runtime/datasets.js';
import { Materializations } from '../packages/runtime/materializations.js';
import { MEDIA_ITEM_RID_PREFIX, MEDIA_SET_RID_PREFIX, MediaSets } from '../packages/runtime/media-sets.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture, principal } from './platform-fixture.js';

const names = {
  PlatformFixture: 'catalogue', SampleEntity: 'entity', specialField: 'field', SampleRelation: 'relation',
  connectedSamples: 'relation', SampleCommand: 'command', SampleCalculation: 'calculation', SampleDataset: 'dataset',
};
const label = (name: keyof typeof names): Classification => ({ sensitivity: 'CONFIDENTIAL', compartments: [names[name]] });

const confidential = (...compartments: string[]): Classification => ({ sensitivity: 'CONFIDENTIAL', compartments: compartments.sort() });

const stored = ['connection', 'snapshot', 'build', 'quarantine', 'invocation', 'training', 'artifact', 'endpoint', 'outcome'];

async function storedReads(db: Database, model: PublishedOntology, writer: Access, root: string) {
  const dataConnections = { allowedInputRoots: [root], snapshotStorageRoot: root };
  await writeFile(join(root, 'input.csv'), 'id\none\n');
  await new DataConnections(db, dataConnections).register(writer, model, {
    name: 'fixture', kind: 'file_csv', config: { path: 'input.csv' }, classification: confidential('connection'),
  });
  const { id: snapshotId } = await new InputSnapshots(db, dataConnections).capture(writer, model, {
    connectionName: 'fixture', classification: confidential('snapshot'),
  });
  const s = db.schema, scope = [principal.owner, model.document.id];
  // Stored classifications include the ontology marking, as on the write path.
  const pipelineId = randomUUID(), buildId = randomUUID(), quarantineId = randomUUID();
  await db.query(`INSERT INTO ${s}.pipeline_definitions
    (owner, ontology, id, name, version, definition_digest, definition, target_datasource, created_by)
    VALUES ($1,$2,$3,'fixture','1','fixture','{}','',$1)`, [...scope, pipelineId]);
  await db.query(`INSERT INTO ${s}.pipeline_builds
    (owner, ontology, id, release, pipeline_id, input_snapshot_ids, mode, state, expectation_report, output_classification, started_by)
    VALUES ($1,$2,$3,$4,$5,ARRAY[$6::uuid],'full','succeeded','{}',$7,$1)`,
    [...scope, buildId, model.release, pipelineId, snapshotId, confidential('catalogue', 'build')]);
  await db.query(`INSERT INTO ${s}.quarantined_rows
    (owner, ontology, id, build_id, datasource, input_snapshot_id, row_locator, raw_row, reason_code, reason_detail, classification)
    VALUES ($1,$2,$3,$4,'dataset',$5,'1','{}','invalid','missing value',$6)`,
    [...scope, quarantineId, buildId, snapshotId, confidential('catalogue', 'quarantine')]);

  const endpointId = randomUUID(), invocationId = randomUUID(), trainingRunId = randomUUID(), artifactId = randomUUID();
  const digest = 'a'.repeat(64);
  await db.query(`INSERT INTO ${s}.compute_endpoints
    (owner, ontology, id, name, version, kind, execution_mode, endpoint_url, classification, config_digest, created_by)
    VALUES ($1,$2,$3,'predict','1','ml_model','sync','https://example.invalid',$4,$5,$1)`,
    [...scope, endpointId, confidential('catalogue', 'endpoint'), digest]);
  await db.query(`INSERT INTO ${s}.compute_invocations
    (owner, ontology, id, endpoint_id, endpoint_rid, status, input_digest, actor, classification)
    VALUES ($1,$2,$3,$4,'predict','succeeded',$5,$1,$6)`, [...scope, invocationId, endpointId, digest, confidential('catalogue', 'invocation')]);
  await db.query(`INSERT INTO ${s}.ml_training_runs
    (owner, ontology, id, model_name, target_version, created_by, classification)
    VALUES ($1,$2,$3,'predictor','1',$1,$4)`, [...scope, trainingRunId, confidential('catalogue', 'training')]);
  await db.query(`INSERT INTO ${s}.ml_model_artifacts
    (owner, ontology, id, artifact_digest, model_name, model_version, artifact_kind, artifact_uri, training_run_id, payload_digest, created_by, classification)
    VALUES ($1,$2,$3,$4,'predictor','1','onnx_model','file:///fixture.onnx',$5,$4,$1,$6)`,
    [...scope, artifactId, digest, trainingRunId, confidential('catalogue', 'artifact')]);
  // Bindings carry no independent label. Both the endpoint and its artifact must be observed.
  await db.query(`INSERT INTO ${s}.ml_endpoint_model_bindings
    (owner, ontology, id, endpoint_id, endpoint_name, endpoint_version, model_artifact_id, artifact_digest, model_name, model_version, bound_by)
    VALUES ($1,$2,$3,$4,'predict','1',$5,$6,'predictor','1',$1)`, [...scope, randomUUID(), endpointId, artifactId, digest]);
  await db.query(`INSERT INTO ${s}.ml_prediction_outcomes
    (owner, ontology, id, invocation_id, endpoint_id, endpoint_name, endpoint_version, input_digest, classification, recorded_by)
    VALUES ($1,$2,$3,$4,$5,'predict','1',$6,$7,$1)`, [...scope, randomUUID(), invocationId, endpointId, digest, confidential('catalogue', 'outcome')]);
  return { dataConnections, snapshotId, buildId, quarantineId, endpointId, invocationId, trainingRunId, artifactId };
}

function checkLabel(actual: Classification | undefined, expected: Classification, operation: string) {
  assert.deepEqual(actual, expected, operation);
}

const aggregate: Classification = { sensitivity: 'CONFIDENTIAL', compartments: ['catalogue', 'entity'] };
for (const [defect, actual] of [
  ['missing label', undefined],
  ['missing compartment', label('PlatformFixture')],
  ['wrong sensitivity', { ...aggregate, sensitivity: 'INTERNAL' }],
] as const) {
  test('reject an aggregate count with a ' + defect, () => {
    assert.throws(() => checkLabel(actual, aggregate, 'aggregate_set'), assert.AssertionError);
  });
}

for (const populated of [true, false]) test('measured responses on HTTP and MCP, ' + (populated ? 'with data' : 'empty publication'), async t => {
  const root = await mkdtemp(join(tmpdir(), 'measured-'));
  t.after(() => rm(root, { recursive: true, force: true }));
  const binary = ['release', 'debug'].map(dir => resolve('kernel/target', dir, 'eigos-kernel')).find(path => existsSync(path));
  if (binary && !foundryEnv('KERNEL_BIN')) {
    process.env.EIGOS_KERNEL_BIN = binary;
    t.after(() => { delete process.env.EIGOS_KERNEL_BIN; });
  }
  const kernel = Boolean(foundryEnv('KERNEL_BIN') || foundryEnv('KERNEL_URL'));
  const { db, metadata, publisher, close } = await fixture();
  t.after(async () => {
    await defaultKernels().stop();
    await flushFunctionInvocations(db);
    await close();
  });
  const type = 'SampleEntity', link = 'connectedSamples';
  const text = { description: 'Text', schema: { type: 'string' }, required: true };
  const document: OntologyDocument = {
    id: 'PlatformFixture', version: populated ? 'DistinctCatalogueVersion' : 'EmptyCatalogueVersion', classification: label('PlatformFixture'), dataSources: [],
    interfaceTypes: [{ apiName: 'SampleIdentity', description: 'Entity identifiers', optionalProperties: [], links: {}, actions: {},
      properties: { maskedAlias: { ...text, classification: confidential('alias') } } }],
    objectTypes: [{ apiName: type, displayName: 'Entity', description: 'Sample', primaryKey: 'id', titleProperty: 'id',
      interfaces: { SampleIdentity: { properties: { maskedAlias: 'id' }, links: {}, actions: {} } },
      classification: label(type), properties: { id: text, specialField: { ...text, classification: label('specialField') },
        coordinates: { description: 'Location', required: false, schema: { type: 'object', properties: { lat: { type: 'number' }, lng: { type: 'number' } } } },
      } }],
    linkTypes: [{ apiName: 'SampleRelation', description: 'Relation', classification: label('SampleRelation'),
      from: { type, name: link, cardinality: 'many' }, to: { type, name: 'relatedSamples', cardinality: 'many' } }],
    actionTypes: [{ apiName: 'SampleCommand', description: 'Command', classification: label('SampleCommand'),
      parameters: { type: 'object', properties: { id: { type: 'string' } }, required: ['id'] }, objectParameters: {}, submissionCriteria: [],
      rules: [{ op: 'createObject', object: { type, id: { parameter: 'id' } }, properties: { id: { parameter: 'id' }, specialField: { literal: 'record' } } }],
      result: { type, id: { parameter: 'id' } } }],
    functionTypes: [{ apiName: 'SampleCalculation', description: 'Calculation', classification: label('SampleCalculation'),
      dependencies: { objectTypes: [type], linkTypes: ['SampleRelation'], actions: ['SampleCommand'] },
      parameters: { type: 'object' }, returns: { type: 'object' } }],
  };
  const runtime = assembleRuntime(db, document.functionTypes, new Map([['SampleCalculation', async () => ({ name: 'SampleCalculation' })]]));
  const model = await metadata.publish(document, runtime, publisher);
  await db.query(`INSERT INTO ${db.schema}.security_memberships SELECT $1,'marking',name FROM unnest($2::text[]) AS name`,
    [principal.owner, [...new Set(Object.values(names)), ...stored, ...(populated ? [] : ['alias'])]]);
  await setGrants(db, principal.owner, [...businessGrants(model), { permission: 'edit_definition', resource: document.id }]);
  const object = { type, id: populated ? 'one' : randomUUID() };
  const query = { type }, set = { op: 'query', query };
  const seed = async () => {
    const writer = await Access.load(db, principal);
    const graph = new Objects(db, model, writer);
    const empty = await new Materializations(db).capture(writer, model, { name: 'empty', requestId: randomUUID(), types: [type] });
    const other = { type, id: 'two' };
    for (const ref of [object, other]) {
      await graph.create(ref, { id: ref.id, specialField: 'sample-OnlyWithFieldMark', coordinates: { lat: 1, lng: 2 } });
    }
    await graph.link({ type: 'SampleRelation', from: object, to: other });
    await new Applications(db).saveView(writer, model, { type, title: 'Sample', properties: ['specialField'], links: [link], actions: ['SampleCommand'], revision: 0 });
    const { id } = await new Materializations(db).capture(writer, model, { name: 'snapshot', requestId: randomUUID(), types: [type] });
    const saved = await new ObjectSets(db).save(writer, model, { name: 'set', mode: 'dynamic', requestId: randomUUID(), set });
    const datasets = new Datasets(db);
    const { id: datasetId } = await datasets.createDataset(writer, model, {
      name: 'SampleDataset', classification: label('SampleDataset'), schema: { columns: [{ name: 'id', type: 'string', nullable: false }] },
    });
    await datasets.commitTransaction(writer, model, { datasetId, kind: 'SNAPSHOT', rows: [{ id: 'SampleDataset' }] });
    const media = new MediaSets(db);
    const { rid: mediaSetRid } = await media.createMediaSet(writer, model, { apiName: 'FixtureMedia' });
    const { item: { rid: mediaItemRid } } = await media.uploadMediaItem(writer, model, {
      mediaSetRid, mimeType: 'text/plain', contentBase64: Buffer.from('fixture').toString('base64'), commit: true,
    });
    return { id, empty, saved, datasetId, mediaSetRid, mediaItemRid, ...await storedReads(db, model, writer, root) };
  };
  const { id, empty, saved, datasetId, mediaSetRid, mediaItemRid, dataConnections, snapshotId, buildId, quarantineId,
    endpointId, invocationId, trainingRunId, artifactId } = populated ? await seed() : {
    id: randomUUID(), empty: { id: randomUUID() }, saved: { id: randomUUID() }, datasetId: randomUUID(),
    mediaSetRid: MEDIA_SET_RID_PREFIX + randomUUID(), mediaItemRid: MEDIA_ITEM_RID_PREFIX + randomUUID(),
    dataConnections: { allowedInputRoots: [root], snapshotStorageRoot: root },
    snapshotId: randomUUID(), buildId: randomUUID(), quarantineId: randomUUID(), endpointId: randomUUID(),
    invocationId: randomUUID(), trainingRunId: randomUUID(), artifactId: randomUUID(),
  };
  const asOf = { knowledgeAt: new Date().toISOString() };
  await setGrants(db, principal.owner, businessGrants(model));
  const token = 'synthetic-classification-gateway-test-token';
  const host = gateway.createHostApp(readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token }), db, { ...runtime, projectTaskResult: value => value },
    document.id, async () => principal, undefined, { dataConnections });
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  const post = (path: string, body: unknown) => fetch('http://127.0.0.1:' + (server.address() as AddressInfo).port + path, {
    method: 'POST', headers: { authorization: 'Bearer ' + token, 'content-type': 'application/json', accept: 'application/json, text/event-stream' },
    body: JSON.stringify(body),
  });

  const services: Record<string, unknown> = {
    workbench_access: {}, check_model_clearance: { provider: 'test', model: 'test' }, list_cleared_models: {},
    read_object: { object }, follow_links: { object, link }, follow_links_batch: { objects: [object], link }, object_view: { type },
    explore_graph: { object }, map_objects: { query }, evaluate_set: { set, view: type },
    aggregate_set: { set, view: type, metrics: { count: { op: 'count' } } }, read_time_series: { object, property: 'specialField' },
    read_as_of: { object, asOf }, follow_as_of: { object, link, asOf },
    read_materialization: { id }, materialized_links: { id }, evaluation_cases_from_set: { set: saved.id, parameter: 'input' },
    semantic_search: { name: 'FixtureIndex', text: 'sample' }, full_text_search: { query: 'sample', types: [type] },
    list_datasets: {}, get_dataset: { datasetId }, list_dataset_branches: { datasetId }, list_dataset_transactions: { datasetId },
    read_dataset_view: { datasetId }, preview_dataset_rows: { datasetId }, diff_dataset_schemas: { datasetId, fromBranch: 'master', toBranch: 'master' },
    list_media_sets: {}, get_media_set: { mediaSetRid }, get_media_item: { mediaSetRid, mediaItemRid }, list_media_items: { mediaSetRid },
    list_data_connections: {}, list_input_snapshots: {}, preview_input_snapshot: { snapshotId }, preview_pipeline: { pipelineId: randomUUID() },
    get_pipeline_build: { buildId }, list_pipeline_builds: {}, get_quarantined_row: { id: quarantineId }, list_quarantined_rows: {},
    ocpm_mine: { objectTypes: [type], from: new Date(Date.now() - 60000).toISOString(), to: new Date().toISOString() },
    get_compute_invocation: { invocationId }, list_compute_invocations: {}, get_training_run: { trainingRunId },
    list_training_runs: {}, get_model_artifact: { artifactId }, list_model_artifacts: {}, list_endpoint_model_bindings: {},
    list_compute_outcomes: {}, summarize_compute_outcomes: { endpointId }, compare_canary_outcomes: { endpointId },
  };
  const tools: Record<string, unknown> = {
    query_ontology: { query }, query_ontology_sql: { query: 'SELECT * FROM "SampleEntity"' },
    evaluate_ontology: { function: 'SampleCalculation', input: {} }, stream_ontology_function: { function: 'SampleCalculation', input: {} },
    execute_ontology: { code: 'async ({query}) => query({type:"SampleEntity"})' }, describe_ontology: {},
    ...Object.fromEntries(Object.entries(services).map(([name, input]) => ['ontology_' + name, input])),
  };
  const callTool = async (name: string, input: unknown) => {
    const response = await post('/mcp/admin', { jsonrpc: '2.0', id: randomUUID(), method: 'tools/call', params: { name, arguments: input, ...(name === 'stream_ontology_function' && { _meta: { progressToken: 1 } }) } });
    const text = await response.text();
    const envelope = response.headers.get('content-type')?.includes('text/event-stream')
      ? text.split('\n').filter(line => line.startsWith('data:')).at(-1)?.slice(5) : text;
    const { result } = JSON.parse(envelope!) as { result: { content: unknown; _meta?: Record<string, Classification>; isError?: boolean } };
    assert.ok(result, name);
    return result;
  };
  const classifiedNames = { ...names, [document.version]: 'catalogue', [model.digest]: 'catalogue', [model.release]: 'catalogue' };
  const sweep = async (verify: (operation: string, body: string, classification?: Classification) => void) => {
    assert.deepEqual(new Set(Object.keys(services)), gateway.measuredServices);
    assert.deepEqual(new Set(Object.keys(tools)), gateway.measuredTools);
    for (const [name, input] of Object.entries(services)) {
      const response = await post('/ontology/services/' + name, input);
      const body = await response.text();
      assert.doesNotMatch(body, /Ontology service is unavailable/);
      verify(name, body, JSON.parse(response.headers.get('mdn-classification') ?? 'null'));
    }
    for (const [name, input] of Object.entries(tools)) {
      const result = await callTool(name, input);
      verify(name, JSON.stringify(result.content), result._meta?.['mdn.foundry/classification']);
    }
  };
  if (!populated) {
    delete services.ocpm_mine;
    delete tools.ontology_ocpm_mine;
    for (const catalogue of [true, false]) {
      await t.test('empty publication, catalogue marking=' + catalogue, async () => {
        if (!catalogue) await db.query(`DELETE FROM ${db.schema}.security_memberships
          WHERE subject=$1 AND kind='marking' AND name='catalogue'`, [principal.owner]);
        const missed: string[] = [];
        await sweep((operation, body, classification) => {
          if (!classification) return;
          for (const [name, compartment] of Object.entries(classifiedNames)) {
            // Empty projections may contain a masked column name without a value.
            if (!catalogue && name === 'specialField') continue;
            if (body.includes(name) && !classification.compartments.includes(compartment)) missed.push(operation + ' missed ' + name);
          }
        });
        assert.deepEqual(missed, []);
      });
    }
    return;
  }
  // A subset deliberately exercises failures (including classified error text).
  // Never let a route disappearing or a success becoming an error pass silently.
  const errors = new Set(['read_time_series', 'semantic_search', 'preview_pipeline', 'ocpm_mine', 'compare_canary_outcomes',
    'stream_ontology_function']);
  if (!kernel) errors.add('query_ontology_sql');
  const internal: Classification = { sensitivity: 'INTERNAL', compartments: [] };
  const catalogue = confidential('catalogue');
  const fields = confidential('catalogue', 'entity', 'field');
  const links = confidential('catalogue', 'entity', 'field', 'relation');
  const dataset = confidential('catalogue', 'dataset');
  const snapshot = confidential('catalogue', 'connection', 'snapshot');
  const build = confidential('catalogue', 'build'), quarantine = confidential('catalogue', 'quarantine');
  const invocation = confidential('catalogue', 'invocation'), training = confidential('catalogue', 'training');
  const artifact = confidential('catalogue', 'artifact'), binding = confidential('catalogue', 'artifact', 'endpoint');
  const calculation = confidential('catalogue', 'calculation');
  const expected: Record<string, Classification> = {
    workbench_access: catalogue, check_model_clearance: catalogue, list_cleared_models: catalogue,
    read_object: fields, follow_links: links, follow_links_batch: links,
    object_view: confidential('catalogue', 'entity', 'field', 'relation', 'command'),
    explore_graph: links, map_objects: fields, evaluate_set: fields, aggregate_set: aggregate, read_time_series: fields,
    read_as_of: fields, follow_as_of: links, read_materialization: fields, materialized_links: links,
    evaluation_cases_from_set: fields, semantic_search: internal, full_text_search: fields,
    list_datasets: dataset, get_dataset: dataset, list_dataset_branches: dataset, list_dataset_transactions: dataset,
    read_dataset_view: dataset, preview_dataset_rows: dataset, diff_dataset_schemas: dataset,
    list_media_sets: catalogue, get_media_set: catalogue, get_media_item: catalogue, list_media_items: catalogue,
    list_data_connections: confidential('catalogue', 'connection'), list_input_snapshots: snapshot, preview_input_snapshot: snapshot,
    preview_pipeline: internal, get_pipeline_build: build, list_pipeline_builds: build,
    get_quarantined_row: quarantine, list_quarantined_rows: quarantine,
    get_compute_invocation: invocation, list_compute_invocations: invocation, get_training_run: training, list_training_runs: training,
    get_model_artifact: artifact, list_model_artifacts: artifact, list_endpoint_model_bindings: binding,
    list_compute_outcomes: confidential('catalogue', 'outcome'),
    summarize_compute_outcomes: confidential('catalogue', 'artifact', 'endpoint', 'invocation', 'outcome'),
    compare_canary_outcomes: binding,
    query_ontology: fields, query_ontology_sql: kernel ? fields : confidential('catalogue', 'entity'), evaluate_ontology: calculation,
    stream_ontology_function: calculation, execute_ontology: fields,
    describe_ontology: confidential('catalogue', 'entity', 'field', 'relation', 'command', 'calculation'),
  };
  const responses: { operation: string; body: string; classification?: Classification }[] = [];
  const check = (operation: string, body: string, classification?: Classification) => {
    const name = operation.replace(/^ontology_/, '');
    if (name === 'ocpm_mine') {
      assert.match(body, /SampleEntity/);
      assert.equal(classification ?? null, null);
      return;
    }
    assert.ok(Object.hasOwn(expected, name), 'No expected label for ' + operation);
    responses.push({ operation, body, classification });
  };
  if (kernel) await t.test('SQL read evidence names the ontology even without a relation', async () => {
    const response = await post('/api/v2/ontologies/' + document.id + '/sql/query', { query: 'SELECT 1 AS value' });
    assert.equal(response.status, 200);
    assert.equal((await response.json()).readEvidence.ontology, document.id);
    checkLabel(JSON.parse(response.headers.get('mdn-classification') ?? 'null'), catalogue, 'SQL ontology');
  });
  for (const [name, input] of Object.entries(services)) {
    const response = await post('/ontology/services/' + name, input);
    const body = await response.text();
    assert.equal(response.ok, !errors.has(name), name + ' ' + body.slice(0, 120));
    assert.doesNotMatch(body, /Ontology service is unavailable/);
    check(name, body, JSON.parse(response.headers.get('mdn-classification') ?? 'null'));
  }
  for (const [name, input] of Object.entries(tools)) {
    const result = await callTool(name, input);
    assert.equal(Boolean(result.isError), errors.has(name.replace(/^ontology_/, '')), name + ' ' + JSON.stringify(result.content).slice(0, 125));
    if (name === 'query_ontology_sql') {
      assert.match(JSON.stringify(result.content), kernel ? /specialField/ : /requires the native DataFusion Query Kernel/);
    }
    check(name, JSON.stringify(result.content), result._meta?.['mdn.foundry/classification']);
  }
  await t.test('every success and error has exactly its expected sensitivity and compartments', () => {
    for (const { operation, classification } of responses) {
      checkLabel(classification, expected[operation.replace(/^ontology_/, '')]!, operation);
    }
  });
  await t.test('every classified name in a response contributes its compartment', () => {
    const seen = new Set<string>();
    for (const { operation, body, classification } of responses) {
      for (const [name, compartment] of Object.entries(classifiedNames)) {
        if (!body.includes(name)) continue;
        seen.add(compartment);
        assert.ok(classification?.compartments.includes(compartment), operation + ' missed ' + name);
      }
    }
    assert.deepEqual(seen, new Set(Object.values(names)));
  });
  assert.deepEqual(new Set(Object.keys(expected)), new Set(responses.map(({ operation }) => operation.replace(/^ontology_/, ''))));
  delete services.ocpm_mine;
  delete tools.ontology_ocpm_mine;
  assert.deepEqual(new Set(Object.keys(services)), gateway.measuredServices);
  assert.deepEqual(new Set(Object.keys(tools)), gateway.measuredTools);

  const markings = [...new Set(Object.values(names))];
  const hide = async (missing: string[]) => {
    await db.query(`INSERT INTO ${db.schema}.security_memberships SELECT $1,'marking',name FROM unnest($2::text[]) AS name
      ON CONFLICT DO NOTHING`, [principal.owner, markings]);
    await db.query(`DELETE FROM ${db.schema}.security_memberships WHERE subject=$1 AND kind='marking' AND name=ANY($2::text[])`,
      [principal.owner, missing]);
  };
  for (const [name, references] of [
    ['SampleCommand', ['SampleEntity']],
    ['SampleCalculation', ['SampleEntity', 'SampleRelation', 'SampleCommand']],
  ] as const) {
    await t.test('exact discovery includes the definitions named inside ' + name, async () => {
      await hide(references.map(ref => names[ref]));
      const discovery = async (input: Record<string, unknown>) => {
        const result = await callTool('describe_ontology', input);
        assert.ok(!result.isError);
        const text = (result.content as { text: string }[])[0]!.text;
        return { text, label: result._meta?.['mdn.foundry/classification'] };
      };
      const index = await discovery({});
      const exact = await discovery({ names: [name] });
      assert.equal(JSON.parse(exact.text).resources[0].apiName, name);
      for (const ref of references) {
        assert.ok(!index.text.includes(ref) && !index.label?.compartments.includes(names[ref]), ref);
        assert.ok(exact.text.includes(ref), ref);
        assert.ok(exact.label?.compartments.includes(names[ref]), name + ' missed ' + ref);
      }
      const missing = await discovery({ names: ['NonexistentDefinition'] });
      assert.deepEqual(await discovery({ names: [type] }), missing);
    });
  }
  await hide(['catalogue']);
  for (const transport of ['HTTP', 'MCP']) {
    await t.test(transport + ' labels the release of an empty materialization without the catalogue marking', async () => {
      let snapshot, classification;
      if (transport === 'HTTP') {
        const response = await post('/ontology/services/read_materialization', empty);
        assert.equal(response.status, 200);
        snapshot = await response.json();
        classification = JSON.parse(response.headers.get('mdn-classification') ?? 'null');
      } else {
        const result = await callTool('ontology_read_materialization', empty);
        assert.ok(!result.isError);
        snapshot = JSON.parse((result.content as { text: string }[])[0]!.text);
        classification = result._meta?.['mdn.foundry/classification'];
      }
      assert.deepEqual(snapshot.items, []);
      assert.equal(snapshot.release, model.release);
      checkLabel(classification, catalogue, transport + ' empty materialization');
    });
  }
  await t.test('request-only publication metadata leaves internal model egress unchanged', async () => {
    const access = await Access.load(db, principal);
    let requestLabel: Classification | undefined;
    const measured = await Access.measureRequest(db, principal, () =>
      access.measureEgress(async () => access.describe(model), internal), value => { requestLabel = value; });
    assert.equal(measured.result.id, document.id);
    assert.deepEqual(measured.result.objectTypes, []);
    checkLabel(requestLabel, catalogue, 'publication identity');
    checkLabel(measured.classification, internal, 'internal model');
  });
  for (const [mode, input] of Object.entries({ index: {}, search: { query: type }, exact: { names: [type] } })) {
    await t.test('filtered discovery still names its ontology in ' + mode, async () => {
      const result = await callTool('describe_ontology', input);
      assert.ok(!result.isError);
      const publication = JSON.parse((result.content as { text: string }[])[0]!.text);
      assert.equal(publication.ontology, document.id);
      assert.equal(publication.version, document.version);
      assert.equal(publication.definition, model.digest);
      if (mode === 'index') assert.deepEqual(publication.catalogue, {});
      else assert.deepEqual(publication.resources, []);
      checkLabel(result._meta?.['mdn.foundry/classification'], catalogue, mode);
    });
  }
  for (const missing of [['catalogue'], markings.filter(name => name !== 'catalogue'), ['field']]) {
    await t.test('classified names in results and errors without ' + missing.join(', '), async () => {
      await hide(missing);
      const missed: string[] = [];
      const onlyFieldHidden = missing.length === 1 && missing[0] === 'field';
      const masked = new Set<string>();
      const verify = (operation: string, body: string, classification?: Classification) => {
        assert.doesNotMatch(body, /sample-OnlyWithFieldMark/, operation);
        // With the ontology denied, SQL can still return a column header but no rows.
        const maskedColumn = onlyFieldHidden || operation === 'query_ontology_sql';
        if (maskedColumn && body.includes('specialField')) {
          masked.add(operation);
          if (!classification || classification.compartments.includes('field')) missed.push(operation + ' raised a masked field');
        }
        if (!classification) return; // Unknown labels already prevent model forwarding.
        for (const [name, compartment] of Object.entries(classifiedNames)) {
          // A masked key has no value. Time series errors also echo unknown
          // names, which the control below checks on both transports.
          if (name === 'specialField' && (maskedColumn || missing.includes('field'))) continue;
          if (body.includes(name) && !classification.compartments.includes(compartment)) missed.push(operation + ' missed ' + name);
        }
      };
      await sweep(verify);
      if (onlyFieldHidden) {
        const both = ['read_object', 'follow_links', 'follow_links_batch', 'explore_graph', 'map_objects', 'evaluate_set',
          'read_time_series', 'read_as_of', 'follow_as_of', 'read_materialization'];
        for (const name of [...both, ...both.map(service => 'ontology_' + service), 'query_ontology', 'execute_ontology']) {
          assert.ok(masked.has(name), name + ' must exercise a masked key or property error');
        }
      }
      assert.deepEqual(missed, []);
    });
  }
  await t.test('an unknown time series property and a hidden one produce the same error and label', async () => {
    await hide(['field']);
    for (const transport of ['HTTP', 'MCP']) {
      const error = async (property: string) => {
        const input = { object, property };
        if (transport === 'HTTP') {
          const response = await post('/ontology/services/read_time_series', input);
          assert.equal(response.status, 400);
          return { error: (await response.text()).replaceAll(property, 'FIELD'), label: response.headers.get('mdn-classification') };
        }
        const result = await callTool('ontology_read_time_series', input);
        assert.equal(result.isError, true);
        return { error: JSON.stringify(result.content).replaceAll(property, 'FIELD'), label: result._meta?.['mdn.foundry/classification'] };
      };
      const hidden = await error('specialField');
      assert.match(hidden.error, /Property FIELD on SampleEntity has no time series reference/);
      assert.deepEqual(hidden, await error('nonexistentField'), transport);
    }
  });
  await t.test('selecting just the visible identifier does not report the masked field', async () => {
    await hide(['field']);
    const result = await callTool('query_ontology', { query: { type, select: ['id'] } });
    assert.ok(!result.isError);
    assert.match(JSON.stringify(result.content), /SampleEntity/);
    assert.doesNotMatch(JSON.stringify(result.content), /specialField/);
    checkLabel(result._meta?.['mdn.foundry/classification'], aggregate, 'select id');
  });
  for (const at of [undefined, asOf]) {
    await t.test('masked interface column names alone do not change the label' + (at ? ' in history' : ''), async () => {
      await hide(['field']);
      const result = await callTool('query_ontology', { query: { type: 'SampleIdentity', asOf: at } });
      assert.ok(!result.isError, JSON.stringify(result.content));
      const page = JSON.parse((result.content as { text: string }[])[0]!.text);
      assert.ok(page.items.length > 0);
      assert.equal(page.items[0].properties.maskedAlias, null);
      checkLabel(result._meta?.['mdn.foundry/classification'], aggregate, 'masked interface field');
    });
  }
});
