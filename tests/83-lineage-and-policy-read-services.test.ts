import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { fixture } from './platform-fixture.js';

async function callJson(origin: string, token: string, path: string, body: unknown) {
  const response = await fetch(origin + path, {
    method: 'POST',
    headers: { authorization: `Bearer ${token}`, 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  return { status: response.status, data: text ? JSON.parse(text) : undefined };
}

async function drainIndexing(indexing: Indexing): Promise<number> {
  let count = 0;
  while (await indexing.runOne()) count++;
  return count;
}

function markingsDoc(): OntologyDocument {
  return {
    id: 'MondayMarkings',
    version: '1',
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'ReportRestrictedNotes',
        description: 'Internal notes linked to a BacktestReport',
        from: { type: 'BacktestReport', name: 'restrictedNotes', cardinality: 'many' },
        to: { type: 'RestrictedNote', name: 'report', cardinality: 'one' },
      },
    ],
    functionTypes: [
      {
        apiName: 'ReadBacktestFeed',
        description: 'Synthetic backtest report feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'BacktestProvider',
      },
      {
        apiName: 'ReadEvidenceFeed',
        description: 'Synthetic evidence feed',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'EvidenceProvider',
      },
    ],
    objectTypes: [
      {
        apiName: 'BacktestReport',
        displayName: 'Backtest Report',
        description: 'Policy-bound backtest report with markingsProperty and property security',
        primaryKey: 'id',
        titleProperty: 'title',
        scope: 'organization',
        interfaces: {},
        properties: {
          id: { description: 'Report ID', required: true, schema: { type: 'string' } },
          title: { description: 'Title', required: true, schema: { type: 'string' } },
          secretMetric: { description: 'Property-security protected metric', required: false, schema: { type: 'string' } },
          markings: {
            description: 'Row security markings',
            required: false,
            schema: { type: 'array', items: { type: 'string' } },
          },
          restrictedNoteCount: {
            description: 'Derived count over linked RestrictedNote objects',
            required: false,
            schema: { type: 'integer' },
            derived: { op: 'linked', path: [{ link: 'restrictedNotes' }], aggregate: 'count' },
          },
        },
      },
      {
        apiName: 'RestrictedNote',
        displayName: 'Restricted Note',
        description: 'Separate type that research-agent cannot read',
        primaryKey: 'id',
        titleProperty: 'body',
        scope: 'organization',
        interfaces: {},
        properties: {
          id: { description: 'Note ID', required: true, schema: { type: 'string' } },
          body: { description: 'Body', required: true, schema: { type: 'string' } },
        },
      },
      {
        apiName: 'UnmarkedEvidence',
        displayName: 'Unmarked Evidence',
        description: 'Object type without object_policies',
        primaryKey: 'id',
        titleProperty: 'label',
        scope: 'organization',
        interfaces: {},
        properties: {
          id: { description: 'Evidence ID', required: true, schema: { type: 'string' } },
          label: { description: 'Label', required: true, schema: { type: 'string' } },
        },
      },
    ],
    dataSources: [
      {
        apiName: 'BacktestReportSource',
        objectType: 'BacktestReport',
        function: 'ReadBacktestFeed',
        properties: { id: 'id', title: 'title', secretMetric: 'secretMetric', markings: 'markings' },
      },
      {
        apiName: 'EvidenceSource',
        objectType: 'UnmarkedEvidence',
        function: 'ReadEvidenceFeed',
        properties: { id: 'id', label: 'label' },
      },
    ],
    actionTypes: [
      {
        apiName: 'CreateBacktestReport',
        description: 'Create a non-pipeline migrated BacktestReport',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
            secretMetric: { type: 'string' },
            markings: { type: 'array', items: { type: 'string' } },
          },
          required: ['id', 'title', 'markings'],
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'BacktestReport', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              title: { parameter: 'title' },
              secretMetric: { parameter: 'secretMetric' },
              markings: { parameter: 'markings' },
            },
          },
        ],
        result: { type: 'BacktestReport', id: { parameter: 'id' } },
      },
    ],
  };
}

function siblingPolicyDoc(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'PolicyReadSvc',
    version: '1',
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'OrderItems',
        description: 'Items linked to a PolicyOrder',
        from: { type: 'PolicyOrder', name: 'items', cardinality: 'many' },
        to: { type: 'PolicyItem', name: 'order', cardinality: 'one' },
      },
    ],
    functionTypes: [],
    objectTypes: [
      {
        apiName: 'PolicyOrder',
        displayName: 'Policy Order',
        description: 'Bitemporal policy-bound order with tracked process status',
        primaryKey: 'id',
        titleProperty: 'title',
        bitemporal: true,
        interfaces: {},
        properties: {
          id: { description: 'Order ID', required: true, schema: { type: 'string' } },
          title: { description: 'Order title', required: true, schema: { type: 'string' } },
          status: { description: 'Order status', required: false, schema: { type: 'string', enum: ['new', 'shipped'] } },
          markings: {
            description: 'Row security markings',
            required: false,
            schema: { type: 'array', items: { type: 'string' } },
          },
        },
      },
      {
        apiName: 'PolicyItem',
        displayName: 'Policy Item',
        description: 'Policy-bound item linked from PolicyOrder',
        primaryKey: 'id',
        titleProperty: 'name',
        bitemporal: true,
        interfaces: {},
        properties: {
          id: { description: 'Item ID', required: true, schema: { type: 'string' } },
          name: { description: 'Item name', required: true, schema: { type: 'string' } },
          markings: {
            description: 'Row security markings',
            required: false,
            schema: { type: 'array', items: { type: 'string' } },
          },
        },
      },
    ],
    dataSources: [],
    actionTypes: [
      {
        apiName: 'CreatePolicyOrder',
        description: 'Create a PolicyOrder',
        parameters: {
          type: 'object',
          properties: {
            id: { type: 'string' },
            title: { type: 'string' },
            status: { type: 'string' },
            markings: { type: 'array', items: { type: 'string' } },
          },
          required: ['id', 'title', 'markings'],
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'PolicyOrder', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              title: { parameter: 'title' },
              status: { parameter: 'status' },
              markings: { parameter: 'markings' },
            },
          },
        ],
        result: { type: 'PolicyOrder', id: { parameter: 'id' } },
      },
      {
        apiName: 'ShipPolicyOrder',
        description: 'Mark a PolicyOrder shipped',
        parameters: {
          type: 'object',
          properties: {
            order: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
          },
          required: ['order'],
        },
        objectParameters: { order: 'PolicyOrder' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'order' },
            expectedRevision: { literal: 1 },
            properties: { status: { literal: 'shipped' } },
          },
        ],
        result: { type: 'PolicyOrder', id: { parameter: 'order', path: ['id'] } },
      },
    ],
  };
  addProcessLogs(doc, [{ type: 'PolicyOrder', property: 'status' }]);
  return doc;
}

test('HTTP lineage & object_view enforce markingsProperty (SEALED_HOLDOUT), marking revocation, derived-property independence, and property_security', async t => {
  const f = await fixture();
  t.after(f.close);
  const root = await mkdtemp(join(tmpdir(), 'mdn-markings-lineage-'));
  t.after(() => rm(root, { recursive: true, force: true }));

  const doc = markingsDoc();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([
      ['ReadBacktestFeed', async () => ({})],
      ['ReadEvidenceFeed', async () => ({})],
    ]),
    new Map([
      ['BacktestReportSource', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
      ['EvidenceSource', { async assertCurrent() {}, async apply() { throw new Error('unused'); } }],
    ]),
  );

  const meta = new Metadata(f.db, doc.id);
  const operator = { owner: 'user:monday-operator', scopes: ['ontology:read', 'ontology:write'] };
  const researchAgent = { owner: 'user:research-agent', scopes: ['ontology:read'] };
  const noViewUser = { owner: 'user:no-view-user', scopes: ['ontology:read'] };

  await setGrants(f.db, operator.owner, [
    ...businessGrants(modelDef),
    { resource: resource(doc.id, 'datasource', 'BacktestReportSource'), permission: 'ingest_source' },
    { resource: resource(doc.id, 'datasource', 'EvidenceSource'), permission: 'ingest_source' },
    { resource: resource(doc.id, 'property', 'BacktestReport/secretMetric'), permission: 'view_property' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  // research-agent has view_objects + read_source, NO SEALED_HOLDOUT marking, NO view_property on secretMetric,
  // and NO execute_function on ComputeRestrictedSummary (derived property).
  await setGrants(f.db, researchAgent.owner, [
    { resource: doc.id, permission: 'view_definition' },
    { resource: resource(doc.id, 'object', 'BacktestReport'), permission: 'view_objects' },
    { resource: resource(doc.id, 'object', 'UnmarkedEvidence'), permission: 'view_objects' },
    { resource: resource(doc.id, 'source', 'BacktestProvider'), permission: 'read_source' },
    { resource: resource(doc.id, 'source', 'EvidenceProvider'), permission: 'read_source' },
  ]);
  await setGrants(f.db, noViewUser.owner, [{ resource: doc.id, permission: 'view_definition' }]);

  const markingsPolicy = objectPolicySchema.parse({ properties: {}, markingsProperty: 'markings' });
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'BacktestReport', $2::jsonb)`,
    [doc.id, JSON.stringify(markingsPolicy)],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.property_security(ontology, type, property) VALUES ($1, 'BacktestReport', 'secretMetric')`,
    [doc.id],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'SEALED_HOLDOUT')`,
    [operator.owner],
  );

  const opAccess = await Access.load(f.db, operator);
  const model = await meta.publish(doc, capabilities, opAccess);
  const orgs = new Organizations(f.db);
  await orgs.create(opAccess, {
    id: 'monday',
    displayName: 'Monday Research',
    members: [
      { memberOwner: researchAgent.owner, role: 'viewer' },
      { memberOwner: noViewUser.owner, role: 'viewer' },
    ],
  });
  await opAccess.refresh();
  const opOrg = opAccess.forOrganization('monday');

  // 1. Ingest pipeline rows into BacktestReport: one unmarked, one SEALED_HOLDOUT, one quarantined
  const opts = { allowedInputRoots: [root], snapshotStorageRoot: join(root, 'snaps') };
  const btCsvPath = join(root, 'backtests.csv');
  await writeFile(
    btCsvPath,
    [
      'id,title,secretMetric,markings',
      'bt-unmarked,R1 ZeroFit,sharpe=1.4,[]',
      'bt-sealed,R7 Sealed Holdout,sharpe=2.9,"[""SEALED_HOLDOUT""]"',
      'bt-quarantined,,sharpe=0.1,"[""SEALED_HOLDOUT""]"',
    ].join('\n') + '\n',
    'utf8',
  );
  const connections = new DataConnections(f.db, opts);
  await connections.register(opOrg, model, {
    name: 'backtests',
    kind: 'file_csv',
    datasource: 'BacktestReportSource',
    config: { path: btCsvPath },
  });
  const snapshots = new InputSnapshots(f.db, opts);
  const btSnap = await snapshots.capture(opOrg, model, { connectionName: 'backtests' });
  const pipelines = new Pipelines(f.db, opts);
  const btPipe = await pipelines.register(opOrg, model, {
    name: 'backtest-ingest',
    version: '1.0.0',
    targetDatasource: 'BacktestReportSource',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'backtests' }],
      steps: [
        {
          id: 'parse-markings',
          kind: 'map_fields',
          dropUnmapped: false,
          mappings: [{ targetField: 'markings', sourceField: 'markings', cast: 'json' }],
        },
      ],
      expectations: [
        { name: 'pk', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' },
        { name: 'title_present', kind: 'not_null', field: 'title', onFailure: 'quarantine_row' },
      ],
    },
  });
  const btBuild = await pipelines.run(opOrg, model, {
    pipelineId: btPipe.id,
    inputSnapshots: { raw: btSnap.id },
    mode: 'full',
  });
  assert.equal(btBuild.emittedRows, 2);
  assert.equal(btBuild.quarantinedRows, 1);

  // Also ingest an unmarked object type with a quarantined row to ensure non-policy tracing is preserved
  const evCsvPath = join(root, 'evidence.csv');
  await writeFile(evCsvPath, 'id,label\nev-1,Valid\nev-q,\n', 'utf8');
  await connections.register(opOrg, model, {
    name: 'evidence',
    kind: 'file_csv',
    datasource: 'EvidenceSource',
    config: { path: evCsvPath },
  });
  const evSnap = await snapshots.capture(opOrg, model, { connectionName: 'evidence' });
  const evPipe = await pipelines.register(opOrg, model, {
    name: 'evidence-ingest',
    version: '1.0.0',
    targetDatasource: 'EvidenceSource',
    definition: {
      primaryInput: 'raw',
      inputs: [{ alias: 'raw', connectionName: 'evidence' }],
      steps: [],
      expectations: [
        { name: 'pk', kind: 'primary_key', field: 'id', onFailure: 'quarantine_row' },
        { name: 'label_present', kind: 'not_null', field: 'label', onFailure: 'quarantine_row' },
      ],
    },
  });
  await pipelines.run(opOrg, model, { pipelineId: evPipe.id, inputSnapshots: { raw: evSnap.id }, mode: 'full' });
  assert.equal(await drainIndexing(new Indexing(f.db, meta)), 2);

  // 2. Create a non-pipeline marked object (v1 migrated style) via Action
  const actions = new Actions(f.db, capabilities.functions, capabilities.effects);
  await actions.apply(
    opOrg,
    model,
    'CreateBacktestReport',
    {
      id: 'v1:report:sealed-migrated',
      title: 'Migrated Sealed Report',
      secretMetric: 'sharpe=3.1',
      markings: ['SEALED_HOLDOUT'],
    },
    'req-create-migrated-sealed',
  );

  // 3. Start real HTTP gateway
  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const opToken = 'op-tok-000'.repeat(4);
  const agentToken = 'ag-tok-000'.repeat(4);
  const noViewToken = 'nv-tok-000'.repeat(4);
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    HOST: '127.0.0.1',
    PORT: '0',
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: opToken,
  });
  const tokenMap = new Map([
    [opToken, operator],
    [agentToken, researchAgent],
    [noViewToken, noViewUser],
  ]);
  const { app } = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async token => {
      const p = tokenMap.get(token);
      if (!p) throw new Error('bad token');
      return p;
    },
    undefined,
    { dataConnections: opts },
  );
  server.on('request', app);

  // --- A. Operator WITH SEALED_HOLDOUT and view_property on secretMetric ---
  const opUnmarked = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-unmarked' },
  });
  assert.equal(opUnmarked.status, 200, `operator unmarked trace failed: ${JSON.stringify(opUnmarked.data)}`);
  assert.equal(opUnmarked.data.records.length, 1);

  const opSealed = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-sealed' },
  });
  assert.equal(opSealed.status, 200, `operator SEALED_HOLDOUT trace failed: ${JSON.stringify(opSealed.data)}`);
  assert.equal(opSealed.data.records.length, 1);

  const opMigrated = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'v1:report:sealed-migrated' },
  });
  assert.equal(opMigrated.status, 200, `operator non-pipeline marked trace failed: ${JSON.stringify(opMigrated.data)}`);
  assert.deepEqual(opMigrated.data.records, []);

  const opMissing = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'nonexistent-bt-id' },
  });
  assert.equal(opMissing.status, 200, `operator nonexistent trace failed: ${JSON.stringify(opMissing.data)}`);
  assert.deepEqual(opMissing.data.records, []);

  const opQuarantined = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-quarantined' },
  });
  assert.equal(opQuarantined.status, 200);
  assert.deepEqual(opQuarantined.data.records, [], 'policy-bound quarantined row must fail closed with empty records');

  // Unmarked type without object_policies still traces deleted objects' historical outcomes cleanly
  const evGraph = new Objects(f.db, model, opOrg);
  const ev1 = await evGraph.read({ type: 'UnmarkedEvidence', id: 'ev-1' });
  await evGraph.remove(ev1.ref, ev1.revision);
  const opUnmarkedDeleted = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
    _ontology: doc.id, _organization: 'monday', object: { type: 'UnmarkedEvidence', id: 'ev-1' },
  });
  assert.equal(opUnmarkedDeleted.status, 200);
  assert.equal(opUnmarkedDeleted.data.records.length, 1);
  assert.equal(opUnmarkedDeleted.data.records[0].outcome, 'emitted');

  const opPropTitle = await callJson(origin, opToken, '/ontology/services/trace_property_lineage', {
    _ontology: doc.id, _organization: 'monday', objectType: 'BacktestReport', property: 'title',
  });
  assert.equal(opPropTitle.status, 200);
  assert.ok(opPropTitle.data.inputFields.some((f: string) => f.endsWith(':col:title')));

  const opPropSecret = await callJson(origin, opToken, '/ontology/services/trace_property_lineage', {
    _ontology: doc.id, _organization: 'monday', objectType: 'BacktestReport', property: 'secretMetric',
  });
  assert.equal(opPropSecret.status, 200, `operator with view_property must succeed: ${JSON.stringify(opPropSecret.data)}`);
  assert.ok(opPropSecret.data.inputFields.some((f: string) => f.endsWith(':col:secretMetric')));

  const opView = await callJson(origin, opToken, '/ontology/services/object_view', {
    _ontology: doc.id, _organization: 'monday', type: 'BacktestReport',
  });
  assert.equal(opView.status, 200);
  assert.equal(opView.data.type, 'BacktestReport');

  // --- B. research-agent WITHOUT SEALED_HOLDOUT, WITHOUT view_property(secretMetric), WITHOUT RestrictedNote grant ---
  await t.test('research-agent traces unmarked row even without derived-property linked-type grant', async () => {
    const agentUnmarked = await callJson(origin, agentToken, '/ontology/services/trace_object_lineage', {
      _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-unmarked' },
    });
    assert.equal(
      agentUnmarked.status,
      200,
      `research-agent must trace unmarked row even without derived-property linked-type grant, got ${JSON.stringify(agentUnmarked.data)}`,
    );
    assert.equal(agentUnmarked.data.records.length, 1);
  });

  await t.test('research-agent is denied SEALED_HOLDOUT rows (pipeline + non-pipeline)', async () => {
    const agentSealed = await callJson(origin, agentToken, '/ontology/services/trace_object_lineage', {
      _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-sealed' },
    });
    assert.equal(agentSealed.status, 403, `research-agent MUST be denied SEALED_HOLDOUT row, got ${JSON.stringify(agentSealed.data)}`);
    assert.equal(agentSealed.data?.records, undefined);
    assert.equal(agentSealed.data?.edges, undefined);

    const agentMigrated = await callJson(origin, agentToken, '/ontology/services/trace_object_lineage', {
      _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'v1:report:sealed-migrated' },
    });
    assert.equal(agentMigrated.status, 403, 'research-agent MUST be denied non-pipeline SEALED_HOLDOUT row');

    const agentMissing = await callJson(origin, agentToken, '/ontology/services/trace_object_lineage', {
      _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'nonexistent-bt-id' },
    });
    assert.equal(agentMissing.status, 200);
    assert.deepEqual(agentMissing.data.records, []);
  });

  await t.test('trace_property_lineage enforces property_security', async () => {
    const agentPropTitle = await callJson(origin, agentToken, '/ontology/services/trace_property_lineage', {
      _ontology: doc.id, _organization: 'monday', objectType: 'BacktestReport', property: 'title',
    });
    assert.equal(agentPropTitle.status, 200);

    const agentPropSecret = await callJson(origin, agentToken, '/ontology/services/trace_property_lineage', {
      _ontology: doc.id, _organization: 'monday', objectType: 'BacktestReport', property: 'secretMetric',
    });
    assert.equal(
      agentPropSecret.status,
      403,
      `trace_property_lineage must enforce property_security (403), got ${agentPropSecret.status} ${JSON.stringify(agentPropSecret.data)}`,
    );
  });

  await t.test('object_view and grant/revocation enforcement', async () => {
    const agentView = await callJson(origin, agentToken, '/ontology/services/object_view', {
      _ontology: doc.id, _organization: 'monday', type: 'BacktestReport',
    });
    assert.equal(agentView.status, 200);

    // --- C. Principal WITHOUT view_objects grant -> 403 on all 3 services ---
    for (const [svc, payload] of [
      ['trace_object_lineage', { _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-unmarked' } }],
      ['trace_property_lineage', { _ontology: doc.id, _organization: 'monday', objectType: 'BacktestReport', property: 'title' }],
      ['object_view', { _ontology: doc.id, _organization: 'monday', type: 'BacktestReport' }],
    ] as const) {
      const res = await callJson(origin, noViewToken, `/ontology/services/${svc}`, payload);
      assert.equal(res.status, 403, `no-view-user must get 403 on ${svc}`);
    }

    // --- D. Revoking SEALED_HOLDOUT immediately fails closed (403) for operator ---
    await f.db.query(
      `DELETE FROM ${f.db.schema}.security_memberships WHERE subject=$1 AND kind='marking' AND name='SEALED_HOLDOUT'`,
      [operator.owner],
    );
    const opSealedAfterRevoke = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
      _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-sealed' },
    });
    assert.equal(
      opSealedAfterRevoke.status,
      403,
      `revoking SEALED_HOLDOUT must immediately deny trace_object_lineage, got ${JSON.stringify(opSealedAfterRevoke.data)}`,
    );
    const opUnmarkedAfterRevoke = await callJson(origin, opToken, '/ontology/services/trace_object_lineage', {
      _ontology: doc.id, _organization: 'monday', object: { type: 'BacktestReport', id: 'bt-unmarked' },
    });
    assert.equal(opUnmarkedAfterRevoke.status, 200);
  });
});

test('Sibling read-only HTTP services succeed (200) on policy-bound ObjectTypes without Result permissions changed', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc = siblingPolicyDoc();
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map(), new Map());
  const meta = new Metadata(f.db, doc.id);
  const admin = { owner: 'user:policy-svc-admin', scopes: ['ontology:read', 'ontology:write'] };

  await setGrants(f.db, admin.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);

  const markingsPolicy = objectPolicySchema.parse({ properties: {}, markingsProperty: 'markings' });
  for (const typeName of ['PolicyOrder', 'PolicyItem', 'PolicyOrderStatusLog']) {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, $2, $3::jsonb)`,
      [doc.id, typeName, JSON.stringify(markingsPolicy)],
    );
  }

  const adminAccess = await Access.load(f.db, admin);
  const model = await meta.publish(doc, capabilities, adminAccess);
  const actions = new Actions(f.db, capabilities.functions, capabilities.effects);
  const automation = new Automation(f.db, meta, actions);

  const beforeCreationIso = new Date(Date.now() - 60_000).toISOString();

  // Create a PolicyOrder WITHOUT a status value (so process_status has state === null and no visible transition)
  await actions.apply(
    adminAccess,
    model,
    'CreatePolicyOrder',
    { id: 'ORD-1', title: 'Order One', markings: [] },
    'req-create-ord-1',
  );

  // Save & publish a workflow targeting policy-bound PolicyOrder
  const wf = await automation.workflow(adminAccess, model, {
    name: 'Ship Policy Order',
    description: 'Ships an authorized PolicyOrder',
    steps: [{ name: 'ship', action: 'ShipPolicyOrder', input: { order: { object: true } } }],
  });
  await automation.publishWorkflow(adminAccess, model, {
    id: wf.id,
    revision: wf.revision,
    targetType: 'PolicyOrder',
  });

  const server = createServer().listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolveClose => server.close(() => resolveClose())));
  const origin = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  const adminToken = 'adm-tok-00'.repeat(4);
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    HOST: '127.0.0.1',
    PORT: '0',
    PUBLIC_URL: origin,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: adminToken,
  });
  const { app } = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async token => {
      if (token !== adminToken) throw new Error('bad token');
      return admin;
    },
  );
  server.on('request', app);

  // 1. published_workflows targeting policy-bound PolicyOrder
  await t.test('published_workflows', async () => {
    const pubWf = await callJson(origin, adminToken, '/ontology/services/published_workflows', { _ontology: doc.id });
    assert.equal(pubWf.status, 200, `published_workflows must return 200, got ${JSON.stringify(pubWf.data)}`);
    assert.equal(pubWf.data.items.length, 1);
    assert.equal(pubWf.data.items[0].targetType, 'PolicyOrder');
  });

  // 2. machinery_processes on policy-bound PolicyOrder + PolicyOrderStatusLog
  await t.test('machinery_processes', async () => {
    const procs = await callJson(origin, adminToken, '/ontology/services/machinery_processes', { _ontology: doc.id });
    assert.equal(procs.status, 200, `machinery_processes must return 200, got ${JSON.stringify(procs.data)}`);
    assert.equal(procs.data.items.length, 1);
    assert.equal(procs.data.items[0].objectType, 'PolicyOrder');
  });

  // 3. process_status when state is null (no transition read) on policy-bound PolicyOrderStatusLog
  await t.test('process_status with null state', async () => {
    const procStatus = await callJson(origin, adminToken, '/ontology/services/process_status', {
      _ontology: doc.id,
      type: 'PolicyOrderStatusLog',
      object: { type: 'PolicyOrder', id: 'ORD-1' },
    });
    assert.equal(procStatus.status, 200, `process_status must return 200, got ${JSON.stringify(procStatus.data)}`);
    assert.equal(procStatus.data.state, null);
  });

  // 4. follow_as_of returning 0 linked policy-bound PolicyItem rows
  await t.test('follow_as_of with 0 linked rows', async () => {
    const followEmpty = await callJson(origin, adminToken, '/ontology/services/follow_as_of', {
      _ontology: doc.id,
      object: { type: 'PolicyOrder', id: 'ORD-1' },
      link: 'items',
      asOf: { knowledgeAt: new Date(Date.now() + 60_000).toISOString() },
    });
    assert.equal(followEmpty.status, 200, `follow_as_of with 0 results must return 200, got ${JSON.stringify(followEmpty.data)}`);
    assert.deepEqual(followEmpty.data.items, []);
    assert.equal(followEmpty.data.truncated, false);
  });

  // 5. query with asOf returning 0 policy-bound PolicyOrder rows
  await t.test('query with asOf returning 0 rows', async () => {
    const queryAsOfEmpty = await callJson(origin, adminToken, '/ontology/query', {
      query: {
        type: 'PolicyOrder',
        asOf: { knowledgeAt: beforeCreationIso },
      },
    });
    assert.equal(queryAsOfEmpty.status, 200, `asOf query with 0 results must return 200, got ${JSON.stringify(queryAsOfEmpty.data)}`);
    assert.deepEqual(queryAsOfEmpty.data.items, []);
  });
});
