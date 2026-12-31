import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { internalClassification, type Classification } from '../packages/ontology/classification.js';
import { decisionInterfaces } from '../packages/ontology/decision-definition.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { catalogue, describeAgentResources, discoverOntology, discoverOntologyHybrid, ontologyIndex } from '../packages/runtime/agent-catalogue.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { ComponentSourceEgress } from '../packages/runtime/component-source-egress.js';
import { fixture, principal } from './platform-fixture.js';

const hidden = new Set<string>();
function marked(apiName: string) {
  hidden.add(apiName);
  const classification: Classification = { sensitivity: 'CONFIDENTIAL', compartments: ['tag.' + apiName] };
  return { apiName, classification };
}
const reference = (type: string) => ({ type, id: { literal: 'one' } });
const text = { description: 'Text', schema: { type: 'string' }, required: true };
const record = (apiName: string) => ({ apiName, displayName: 'Record', description: 'Record', primaryKey: 'id',
  titleProperty: 'id', properties: { id: text }, interfaces: {} });
const contract = (apiName: string) => ({ apiName, description: 'Contract', optionalProperties: [], properties: {}, links: {}, actions: {} });
const relation = (apiName: string, from = 'Visible', to = 'Visible') => ({
  ...marked(apiName), description: 'Relationship',
  from: { type: from, name: apiName, cardinality: 'many' as const },
  to: { type: to, name: apiName + 'Reverse', cardinality: 'many' as const },
});
const fn = (apiName: string) => ({ apiName, description: 'Read', parameters: { type: 'object' }, returns: { type: 'object' } });
const action = (apiName: string): OntologyDocument['actionTypes'][number] => ({
  apiName, description: 'Write', objectParameters: {}, submissionCriteria: [], parameters: { type: 'object' },
  result: reference('Visible'), rules: [{ op: 'createObject', object: reference('Visible'), properties: { id: { literal: 'one' } } }],
});

function discoveryDocument(): OntologyDocument {
  const parameters = { type: 'object', properties: { target: { type: 'object' }, batch: { type: 'array' } } };
  const document: OntologyDocument = {
    id: 'PlatformFixture', version: 'ContractReferences',
    objectTypes: [
      ...['ResultRecord', 'CreatedRecord', 'FromRecord', 'ToRecord', 'NestedFrom', 'NestedTo', 'ScenarioRecord',
        'DependencyRecord', 'SqlRecord', 'ParameterRecord', 'ListRecord', 'GroupRecord', 'ProfileRecord', 'ProcessRecord',
        'DescriptionOnly', 'PropertyOnly', 'ParameterSchemaRecord', 'ReturnSchemaRecord'].map(name => ({ ...record(name), ...marked(name) })),
      { ...record('Visible'), properties: {
        id: text, PropertyOnly: { ...text, required: false },
        shared: { ...text, required: false, sharedProperty: 'SharedName', classification: internalClassification },
        pinned: { ...text, required: false, valueType: { name: 'PinnedValue', version: '1' } },
        address: { description: 'Address', required: false, schema: {}, struct: { type: 'AddressStruct' } },
        total: { description: 'Total', required: false, schema: { type: 'integer' },
          derived: { op: 'add', left: { op: 'linked', path: [{ link: 'DerivedLink' }], aggregate: 'count' }, right: { op: 'literal', value: 1 } } },
      }, interfaces: {
        NarrowTarget: { properties: {}, links: {}, actions: {} },
        VisibleContract: { properties: {}, links: {}, actions: { run: { action: 'NarrowAction', parameters: { target: 'target', batch: 'batch' } } } },
      } },
      ...decisionInterfaces.map((iface): OntologyDocument['objectTypes'][number] => ({ ...record(iface.apiName + 'Type'), properties: iface.properties,
        interfaces: { [iface.apiName]: { properties: Object.fromEntries(Object.keys(iface.properties).map(name => [name, name])),
          links: iface.apiName === 'DecisionRecord' ? { observation: 'observation' } : {}, actions: {} } } })),
    ],
    sharedProperties: [{ ...text, ...marked('SharedName') }],
    valueTypes: [{ ...marked('PinnedValue'), version: '1', description: 'Code', schema: text.schema },
      { apiName: 'PinnedValue', version: '2', description: 'Other version', schema: text.schema,
        classification: marked('OtherVersion').classification }],
    structTypes: [{ ...marked('AddressStruct'), description: 'Address', fields: { line: text.schema } }],
    interfaceTypes: [
      ...decisionInterfaces,
      ...['ParentContract', 'DependencyContract', 'NarrowTarget', 'ListTarget', 'SqlContract'].map(name => ({ ...contract(name), ...marked(name) })),
      { ...contract('VisibleContract'), extends: ['ParentContract'], actions: { run: { required: false, parameters,
        objectParameters: { target: 'NarrowTarget' }, objectListParameters: { batch: 'ListTarget' } } } },
    ],
    linkTypes: [
      relation('RuleLink', 'FromRecord', 'ToRecord'), relation('NestedLink', 'NestedFrom', 'NestedTo'),
      relation('ScenarioLink'), relation('DependencyLink'), relation('SqlLink'), relation('DerivedLink'),
      { apiName: 'EndpointFiltered', description: 'Link', from: { type: 'Visible', name: 'end', cardinality: 'many' },
        to: { type: 'ParameterRecord', name: 'start', cardinality: 'many' } },
      { apiName: 'ObservationLink', description: 'Observation', from: { type: 'DecisionRecordType', name: 'observation', cardinality: 'one' },
        to: { type: 'DecisionOutcomeObservationType', name: 'decisions', cardinality: 'many' } },
    ],
    actionTypes: [
      { ...action('VisibleAction'), parameters: { type: 'object', properties: { holder: { type: 'object' }, batch: { type: 'array' } } },
        objectParameters: { holder: 'Visible' }, objectListParameters: { batch: 'Visible' }, result: reference('ResultRecord'),
        submissionCriteria: [{ function: 'CriterionFunction', arguments: {} }],
        effects: [{ name: 'Deliver', payload: {}, webhook: { source: 'WebhookSource', method: 'POST', path: '/notify' } }],
        reservation: { holderParameter: 'holder', allocationsParameter: 'batch', state: 'held', sharedSource: 'ReservationSource' },
        rules: [
          { op: 'createObject', object: reference('CreatedRecord'), properties: { id: { literal: 'one' } } },
          { op: 'addLink', link: 'RuleLink', from: reference('FromRecord'), to: reference('ToRecord') },
          { op: 'applyScenario', scenario: { literal: 'candidate' }, expectedRevision: { literal: 1 },
            objectTypes: ['ScenarioRecord'], linkTypes: ['ScenarioLink'] },
          { op: 'forEachObject', list: 'batch', itemParameter: 'item', rules: [
            { op: 'removeLink', link: 'NestedLink', from: reference('NestedFrom'), to: reference('NestedTo') },
          ] },
        ] },
      { ...action('NarrowAction'), parameters, objectParameters: { target: 'Visible' }, objectListParameters: { batch: 'Visible' } },
      { ...action('ParameterFiltered'), objectParameters: { target: 'ParameterRecord' } },
      { ...action('ListFiltered'), objectListParameters: { batch: 'ListRecord' } },
      { ...action('ExternalAction'), effects: [{ name: 'Notify', payload: {},
        webhook: { source: 'ExternalProvider', method: 'POST', path: '/notify' } }] },
      { ...action('DependencyAction'), ...marked('DependencyAction') },
    ],
    functionTypes: [
      ...['DependencyFunction', 'CriterionFunction', 'PolicyFunction'].map(name => ({ ...fn(name), ...marked(name) })),
      { ...fn('VisibleFunction'), source: 'FunctionSource',
        parameters: { type: 'object', properties: { input: { type: 'object', properties: {
          type: { const: 'ParameterSchemaRecord' }, id: { type: 'string' } } } } },
        returns: { type: 'array', items: { type: 'object', properties: {
          type: { enum: ['ReturnSchemaRecord'] }, id: { type: 'string' } } } },
        dependencies: {
          objectTypes: ['DependencyRecord'], interfaceTypes: ['DependencyContract'], linkTypes: ['DependencyLink'],
          functions: ['DependencyFunction'], dataSources: ['DependencySource'], actions: ['DependencyAction'],
        } },
      { ...fn('VisibleSql'), version: '1.0.0', implementation: { kind: 'ontology_sql',
        sql: 'SELECT 1 FROM "SqlRecord", "SqlContract", "links"."SqlLink"' } },
      { ...fn('VisibleDescription'), description: 'DescriptionOnly' },
      { ...fn('ExternalRead'), source: 'ExternalProvider' },
      fn('Projection'),
    ],
    dataSources: ['WebhookSource', 'ReservationSource', 'DependencySource', 'FunctionSource'].map(name =>
      ({ ...marked(name), objectType: 'Visible', function: 'Projection', properties: { id: 'id' } })),
    typeGroups: [{ apiName: 'VisibleGroup', displayName: 'Types', description: 'Group', objectTypes: ['Visible', 'GroupRecord'] }],
    agentProfiles: [{ apiName: 'VisibleProfile', terms: ['search'], objects: ['Visible', 'ProfileRecord'] }],
    decisionPolicies: [{ apiName: 'PolicyFiltered', description: 'Decide', decisionType: 'DecisionRecordType',
      observationType: 'DecisionOutcomeObservationType', observationLink: 'observation', matchFunction: 'PolicyFunction',
      maxPriorLessons: 3, verifyWindowSeconds: 3600, sandboxOnly: false }],
  };
  document.objectTypes.find(type => type.apiName === 'ProcessRecord')!.properties.state =
    { ...text, required: false, schema: { type: 'string', enum: ['new', 'done'] } };
  addProcessLogs(document, [{ type: 'ProcessRecord', property: 'state' }]);
  return document;
}

test('only definition references retained by discovery add request compartments', async t => {
  const { db, metadata, publisher, close } = await fixture();
  t.after(close);
  const doc = discoveryDocument();
  const runtime = assembleRuntime(db, doc.functionTypes,
    new Map(doc.functionTypes.filter(fn => !fn.implementation).map(fn => [fn.apiName, async () => ({})])),
    new Map(doc.dataSources.map(source => [source.apiName, { async assertCurrent() {}, async apply() { throw new Error('Unexpected projection'); } }])),
    { componentSources: { egress: new ComponentSourceEgress({
      ExternalProvider: { baseUrl: 'https://external.invalid/', methods: ['POST'],
        webhooks: [{ method: 'POST', path: '/notify', clearance: internalClassification }] },
      WebhookSource: { baseUrl: 'https://example.invalid/', methods: ['POST'],
        webhooks: [{ method: 'POST', path: '/notify', clearance: internalClassification }] },
    }) } });
  const model = await metadata.publish(doc, runtime, publisher);
  await setGrants(db, principal.owner, [...businessGrants(model),
    { permission: 'dispatch_source', resource: doc.id + '/source/ExternalProvider' },
    { permission: 'dispatch_source', resource: doc.id + '/source/WebhookSource' }]);
  const access = await Access.load(db, principal);
  const token = 'synthetic-contract-gateway-test-token';
  const host = createHostApp(readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token }), db, { ...runtime, projectTaskResult: value => value },
    doc.id, async () => principal);
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(done => server.close(() => done())));
  const url = 'http://127.0.0.1:' + (server.address() as AddressInfo).port;
  const headers = { authorization: 'Bearer ' + token, 'content-type': 'application/json', accept: 'application/json, text/event-stream' };
  const failures: string[] = [];
  const all = new Set<string>();
  function verify(mode: string, result: unknown, label?: Classification) {
    const body = JSON.stringify(result);
    const expected = new Set([...hidden].filter(name => !['DescriptionOnly', 'PropertyOnly'].includes(name) && body.includes('"' + name + '"')));
    // SQL table names are quoted inside the SQL string.
    if (body.includes('SELECT 1 FROM')) for (const name of ['SqlRecord', 'SqlContract', 'SqlLink']) expected.add(name);
    for (const name of expected) all.add(name);
    if (!label) failures.push(mode + ' missing label');
    for (const name of hidden) {
      const included = label?.compartments.includes('tag.' + name) ?? false;
      if (included !== expected.has(name)) failures.push(mode + (included ? ' extra ' : ' missed ') + name);
    }
    if (label && label.sensitivity !== (expected.size ? 'CONFIDENTIAL' : 'INTERNAL')) failures.push(mode + ' wrong sensitivity');
    assert.doesNotMatch(body, /ParameterFiltered|ListFiltered|EndpointFiltered|ProcessRecordStateLog|PolicyFiltered|GroupRecord|ProfileRecord/);
  }
  const names = ['VisibleAction', 'VisibleFunction', 'VisibleSql', 'Visible', 'VisibleContract', 'VisibleDescription',
    'VisibleProfile', 'VisibleGroup', 'ParameterFiltered', 'ListFiltered', 'EndpointFiltered', 'PolicyFiltered', 'ProcessRecordStateLog'];
  const modes = { index: {}, search: { query: 'Visible' }, exact: { names }, unknown: { names: ['DescriptionOnly'] },
    action: { names: ['VisibleAction'] }, fn: { names: ['VisibleFunction'] }, sql: { names: ['VisibleSql'] },
    property: { names: ['Visible'] }, interface: { names: ['VisibleContract'] },
    providerFunction: { names: ['ExternalRead'] }, providerWebhook: { names: ['ExternalAction'] },
  };
  for (const temperature of ['cold', 'warm']) {
    const response = await fetch(url + '/ontology', { headers });
    assert.equal(response.status, 200);
    const body = await response.json() as OntologyDocument;
    assert.equal(body.actionTypes.some(action => action.apiName === 'VisibleAction'), true);
    assert.deepEqual(body.typeGroups?.[0]?.objectTypes, ['Visible']);
    assert.deepEqual(body.agentProfiles?.[0]?.objects, ['Visible']);
    verify('HTTP ' + temperature, body, JSON.parse(response.headers.get('mdn-classification') ?? 'null'));
  }
  for (const [mode, input] of Object.entries(modes)) {
    const response = await fetch(url + '/mcp/admin', { method: 'POST', headers, body: JSON.stringify({
      jsonrpc: '2.0', id: 1, method: 'tools/call', params: { name: 'describe_ontology', arguments: input },
    }) });
    const text = await response.text();
    const envelope = response.headers.get('content-type')?.includes('text/event-stream')
      ? text.split('\n').filter(line => line.startsWith('data:')).at(-1)?.slice(5) : text;
    const { result } = JSON.parse(envelope!);
    assert.ok(!result.isError, result.content[0].text);
    if (mode.startsWith('provider')) assert.match(result.content[0].text, /ExternalProvider/);
    verify('MCP ' + mode, JSON.parse(result.content[0].text), result._meta?.['mdn.foundry/classification']);
  }
  const document = access.describe(model, true);
  const direct: Record<string, () => unknown> = {
    index: () => ontologyIndex(model, document),
    search: () => discoverOntology(model, document, modes.search),
    exact: () => discoverOntology(model, document, modes.exact),
    hybrid: () => discoverOntologyHybrid(model, document, modes.exact),
    agent: () => describeAgentResources(model, access, true, names),
    catalogue: () => catalogue(model, access, true),
    compact: () => catalogue(model, access, true, undefined, true),
  };
  for (const [mode, call] of Object.entries(direct)) {
    let label: Classification | undefined;
    const measured = await Access.measureRequest(db, principal, () =>
      access.measureEgress(async () => call(), internalClassification), value => { label = value; });
    assert.deepEqual(measured.classification, internalClassification, mode + ' model admission');
    verify(mode, measured.result, label);
  }
  // A component source without a local data source inherits the enclosing contract's label.
  const external = structuredClone(document);
  external.functionTypes.find(fn => fn.apiName === 'VisibleFunction')!.source = 'ExternalProvider';
  let externalLabel: Classification | undefined;
  const result = await Access.measureRequest(db, principal, async () => discoverOntology(model, external, modes.fn),
    label => { externalLabel = label; });
  verify('external provider', result, externalLabel);
  const unresolved = structuredClone(document);
  unresolved.functionTypes.find(fn => fn.apiName === 'VisibleFunction')!.dependencies!.objectTypes = ['UnknownRecord'];
  let unmeasured: Classification | undefined = internalClassification;
  await Access.measureRequest(db, principal, async () => discoverOntology(model, unresolved, modes.fn),
    label => { unmeasured = label; });
  assert.equal(unmeasured, undefined, 'unresolved references withhold the label');
  await setGrants(db, principal.owner, [...businessGrants(model), { permission: 'edit_definition', resource: doc.id }]);
  const warn = t.mock.method(console, 'warn', () => {});
  for (let i = 0; i < 2; i++) {
    const admin = await fetch(url + '/ontology', { headers });
    assert.equal(admin.status, 200);
    assert.equal(admin.headers.get('mdn-classification'), null);
    assert.match(await admin.text(), /ParameterRecord/);
  }
  const warnings = warn.mock.calls.map(call => JSON.parse(call.arguments[0]).operation);
  if (warnings.length !== 1 || warnings[0] !== 'describe_ontology') failures.push('admin warnings ' + warnings.length);
  const filtered = ['DescriptionOnly', 'PropertyOnly', 'OtherVersion', 'ParameterRecord', 'ListRecord', 'GroupRecord', 'ProfileRecord', 'ProcessRecord', 'PolicyFunction'];
  assert.deepEqual([...hidden].filter(name => !all.has(name)).sort(), filtered.sort(), 'each field exercised');
  assert.deepEqual(failures, []);
});
