import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { test } from 'node:test';
import * as gateway from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import type { Classification } from '../packages/ontology/classification.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Applications } from '../packages/runtime/applications.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Datasets } from '../packages/runtime/datasets.js';
import { Materializations } from '../packages/runtime/materializations.js';
import { MediaSets } from '../packages/runtime/media-sets.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { flushFunctionInvocations } from '../packages/runtime/function-invocations.js';
import { Objects } from '../packages/runtime/objects.js';
import { fixture, principal } from './platform-fixture.js';

const names = {
  PlatformFixture: 'catalogue', SampleEntity: 'entity', specialField: 'field', SampleRelation: 'relation',
  connectedSamples: 'relation', SampleCommand: 'command', SampleCalculation: 'calculation', SampleDataset: 'dataset',
};
const label = (name: keyof typeof names): Classification => ({ sensitivity: 'CONFIDENTIAL', compartments: [names[name]] });

function checkLabel(body: string, actual: Classification | undefined, _expected: Classification) {
  for (const [name, compartment] of Object.entries(names)) {
    if (body.includes(name)) assert.ok(actual?.compartments.includes(compartment), 'missed ' + name);
  }
}

const aggregate: Classification = { sensitivity: 'CONFIDENTIAL', compartments: ['catalogue', 'entity'] };
for (const [defect, actual] of [
  ['missing label', undefined],
  ['missing compartment', label('PlatformFixture')],
  ['wrong sensitivity', { ...aggregate, sensitivity: 'INTERNAL' }],
] as const) {
  test('reject an aggregate count with a ' + defect, () => {
    assert.throws(() => checkLabel('{"count":2}', actual, aggregate), assert.AssertionError);
  });
}

test('every measured operation covers each classified name it returns on both transports', async t => {
  const { db, metadata, publisher, close } = await fixture();
  t.after(async () => {
    await flushFunctionInvocations(db);
    await close();
  });
  const type = 'SampleEntity', link = 'connectedSamples';
  const text = { description: 'Text', schema: { type: 'string' }, required: true };
  const document: OntologyDocument = {
    id: 'PlatformFixture', version: '2', classification: label('PlatformFixture'), interfaceTypes: [], dataSources: [],
    objectTypes: [{ apiName: type, displayName: 'Entity', description: 'Sample', primaryKey: 'id', titleProperty: 'id', interfaces: {},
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
      parameters: { type: 'object' }, returns: { type: 'object' } }],
  };
  const runtime = assembleRuntime(db, document.functionTypes, new Map([['SampleCalculation', async () => ({ name: 'SampleCalculation' })]]));
  const model = await metadata.publish(document, runtime, publisher);
  await db.query(`INSERT INTO ${db.schema}.security_memberships SELECT $1,'marking',name FROM unnest($2::text[]) AS name`,
    [principal.owner, [...new Set(Object.values(names))]]);
  await setGrants(db, principal.owner, [...businessGrants(model), { permission: 'edit_definition', resource: document.id }]);
  const writer = await Access.load(db, principal);
  const graph = new Objects(db, model, writer);
  const object = { type, id: 'one' }, other = { type, id: 'two' };
  for (const ref of [object, other]) {
    await graph.create(ref, { id: ref.id, specialField: 'sample', coordinates: { lat: 1, lng: 2 } });
  }
  await graph.link({ type: 'SampleRelation', from: object, to: other });
  await new Applications(db).saveView(writer, model, { type, title: 'Sample', properties: ['specialField'], links: [link], actions: ['SampleCommand'], revision: 0 });
  const query = { type }, set = { op: 'query', query }, asOf = { knowledgeAt: new Date().toISOString() };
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
  await setGrants(db, principal.owner, businessGrants(model));
  const token = 'synthetic-classification-gateway-test-token';
  const host = gateway.createHostApp(readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token }), db, { ...runtime, projectTaskResult: value => value },
    document.id, async () => principal, undefined, { dataConnections: { snapshotStorageRoot: tmpdir() } });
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
    list_data_connections: {}, list_input_snapshots: {}, preview_input_snapshot: { snapshotId: randomUUID() }, preview_pipeline: { pipelineId: randomUUID() },
    get_pipeline_build: { buildId: randomUUID() }, list_pipeline_builds: {}, get_quarantined_row: { id: randomUUID() }, list_quarantined_rows: {},
    ocpm_mine: { objectTypes: [type], from: new Date(Date.now() - 60000).toISOString(), to: new Date().toISOString() },
    get_compute_invocation: { invocationId: randomUUID() }, list_compute_invocations: {}, get_training_run: { trainingRunId: randomUUID() },
    list_training_runs: {}, get_model_artifact: { artifactId: randomUUID() }, list_model_artifacts: {}, list_endpoint_model_bindings: {},
    list_compute_outcomes: {}, summarize_compute_outcomes: { endpointId: randomUUID() }, compare_canary_outcomes: { endpointId: randomUUID() },
  };
  const tools: Record<string, unknown> = {
    query_ontology: { query }, query_ontology_sql: { query: 'SELECT * FROM "SampleEntity"' },
    evaluate_ontology: { function: 'SampleCalculation', input: {} }, stream_ontology_function: { function: 'SampleCalculation', input: {} },
    execute_ontology: { code: 'async ({query}) => query({type:"SampleEntity"})' }, describe_ontology: {},
    ...Object.fromEntries(Object.entries(services).map(([name, input]) => ['ontology_' + name, input])),
  };
  // A subset deliberately exercises failures (including classified error text).
  // Never let a route disappearing or a success becoming an error pass silently.
  const errors = new Set(['read_time_series', 'semantic_search', 'preview_input_snapshot', 'preview_pipeline',
    'get_pipeline_build', 'get_quarantined_row', 'ocpm_mine', 'get_compute_invocation', 'get_training_run',
    'get_model_artifact', 'summarize_compute_outcomes', 'compare_canary_outcomes']);
  const failures: string[] = [];
  const seen = new Set<string>();
  const check = (operation: string, body: string, classification?: Classification) => {
    if (operation === 'ocpm_mine' || operation === 'ontology_ocpm_mine') {
      assert.match(body, /SampleEntity/);
      assert.equal(classification ?? null, null);
      return;
    }
    for (const [name, compartment] of Object.entries(names)) {
      if (!body.includes(name)) continue;
      seen.add(compartment);
      if (!classification?.compartments.includes(compartment)) failures.push(operation + ' missed ' + name);
    }
  };
  for (const [name, input] of Object.entries(services)) {
    const response = await post('/ontology/services/' + name, input);
    const body = await response.text();
    assert.equal(response.ok, !errors.has(name), name + ' ' + body.slice(0, 120));
    assert.doesNotMatch(body, /Ontology service is unavailable/);
    check(name, body, JSON.parse(response.headers.get('mdn-classification') ?? 'null'));
  }
  for (const [name, input] of Object.entries(tools)) {
    const response = await post('/mcp/admin', { jsonrpc: '2.0', id: randomUUID(), method: 'tools/call', params: { name, arguments: input, ...(name === 'stream_ontology_function' && { _meta: { progressToken: 1 } }) } });
    const text = await response.text();
    const envelope = response.headers.get('content-type')?.includes('text/event-stream')
      ? text.split('\n').filter(line => line.startsWith('data:')).at(-1)?.slice(5) : text;
    const { result } = JSON.parse(envelope!) as { result: { content: unknown; _meta?: Record<string, Classification>; isError?: boolean } };
    assert.ok(result, name);
    if (name !== 'query_ontology_sql') assert.equal(Boolean(result.isError), name === 'stream_ontology_function' ||
      errors.has(name.replace(/^ontology_/, '')), name + ' ' + JSON.stringify(result.content).slice(0, 125));
    check(name, JSON.stringify(result.content), result._meta?.['mdn.foundry/classification']);
  }
  assert.deepEqual(failures, []);
  assert.deepEqual(seen, new Set(Object.values(names)));
  delete services.ocpm_mine;
  delete tools.ontology_ocpm_mine;
  assert.deepEqual(new Set(Object.keys(services)), gateway.measuredServices);
  assert.deepEqual(new Set(Object.keys(tools)), gateway.measuredTools);
});
