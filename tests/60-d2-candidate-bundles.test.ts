import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import {
  decisionInterfaces,
  decisionOutcomeObservationInterface,
  decisionOutcomeObservationInterfaceName,
  decisionRecordInterface,
  decisionRecordInterfaceName,
} from '../packages/ontology/decision-definition.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { CandidateBundles } from '../packages/runtime/candidate-bundles.js';
import { DataConnections, InputSnapshots } from '../packages/runtime/data-connections.js';
import { Database } from '../packages/runtime/database.js';
import { Indexing } from '../packages/runtime/indexing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { fixture } from './platform-fixture.js';

function sha256Hex(input: string): string {
  return createHash('sha256').update(input).digest('hex');
}

async function drainIndexing(indexing: Indexing) {
  let processed = 0;
  while (await indexing.runOne()) processed += 1;
  return processed;
}

function buildShipmentOntology(version: string, extraProp = false): OntologyDocument {
  const shipmentProps: OntologyDocument['objectTypes'][number]['properties'] = {
    id: { description: 'Shipment ID', schema: { type: 'string' }, required: true },
    customer: { description: 'Customer', schema: { type: 'string' }, required: true },
    etaHours: { description: 'ETA in hours', schema: { type: 'number' }, required: true },
    slaHours: { description: 'SLA target hours', schema: { type: 'number' }, required: true },
    etaBuffer: {
      description: 'Remaining SLA buffer hours',
      schema: { type: 'number' },
      required: false,
      derived: {
        op: 'subtract',
        left: { op: 'property', property: 'slaHours' },
        right: { op: 'property', property: 'etaHours' },
      },
    },
    etaBufferDouble: {
      description: 'Double buffer for chained derived impact test',
      schema: { type: 'number' },
      required: false,
      derived: {
        op: 'multiply',
        left: { op: 'property', property: 'etaBuffer' },
        right: { op: 'literal', value: 2 },
      },
    },
    status: {
      description: 'Shipment lifecycle status',
      schema: { type: 'string', enum: ['scheduled', 'in_transit', 'delayed'] },
      required: true,
    },
  };
  if (extraProp) {
    shipmentProps.notes = { description: 'Release v2 notes', schema: { type: 'string' }, required: false };
  }

  const doc: OntologyDocument = {
    id: 'ShipmentOps',
    version,
    objectTypes: [
      {
        apiName: 'Shipment',
        displayName: 'Shipment',
        description: 'Freight shipment with SLA and ETA tracking',
        primaryKey: 'id',
        titleProperty: 'customer',
        classificationProperty: 'dataClassification',
        properties: {
          ...shipmentProps,
          dataClassification: {
            description: 'Row classification',
            required: false,
            schema: {
              type: 'object',
              properties: {
                sensitivity: { type: 'string' },
                compartments: { type: 'array', items: { type: 'string' } },
              },
              required: ['sensitivity'],
            },
          },
        },
        interfaces: {
          Trackable: {
            properties: {
              expectedHours: 'etaHours',
              lifecycleState: 'status',
            },
            links: {},
            actions: {
              flagDelay: {
                action: 'FlagShipmentDelay',
                parameters: { shipment: 'shipment', expectedRevision: 'expectedRevision' },
              },
            },
          },
        },
      },
      {
        apiName: 'DelayDecision',
        displayName: 'Delay Decision',
        description: 'Decision record for shipment escalations',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: { ...decisionRecordInterface.properties },
        interfaces: {
          [decisionRecordInterfaceName]: {
            properties: Object.fromEntries(Object.keys(decisionRecordInterface.properties).map(k => [k, k])),
            links: { observation: 'observation' },
            actions: {},
          },
        },
      },
      {
        apiName: 'DelayObservation',
        displayName: 'Delay Observation',
        description: 'Observed outcome for shipment escalation decisions',
        primaryKey: 'id',
        titleProperty: 'id',
        properties: { ...decisionOutcomeObservationInterface.properties },
        interfaces: {
          [decisionOutcomeObservationInterfaceName]: {
            properties: Object.fromEntries(Object.keys(decisionOutcomeObservationInterface.properties).map(k => [k, k])),
            links: {},
            actions: {},
          },
        },
      },
    ],
    interfaceTypes: [
      ...decisionInterfaces,
      {
        apiName: 'Trackable',
        description: 'Trackable logistics entity',
        properties: {
          expectedHours: { description: 'Expected hours', schema: { type: 'number' }, required: true },
          lifecycleState: { description: 'State', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {
          flagDelay: {
            parameters: {
              type: 'object',
              properties: { shipment: { type: 'object' }, expectedRevision: { type: 'integer' } },
              required: ['shipment', 'expectedRevision'],
            },
            objectParameters: { shipment: 'Trackable' },
            required: true,
          },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'DecisionObservation',
        description: 'Links a delay decision to its observed outcome',
        from: { type: 'DelayDecision', name: 'observation', cardinality: 'one' },
        to: { type: 'DelayObservation', name: 'decisions', cardinality: 'many' },
      },
    ],
    functionTypes: [
      {
        apiName: 'ReadShipmentFeed',
        description: 'Synthetic freight feed source',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'FreightFeed',
      },
      {
        apiName: 'ComputeDelayRisk',
        description: 'Computes delay risk from Shipment ETA vs SLA',
        parameters: { type: 'object', properties: { shipmentId: { type: 'string' } }, required: ['shipmentId'] },
        returns: { type: 'boolean' },
        dependencies: { objectTypes: ['Shipment'] },
      },
      {
        apiName: 'NotifyDispatch',
        description: 'Downstream notifier depending on ComputeDelayRisk',
        parameters: { type: 'object', properties: { shipmentId: { type: 'string' } }, required: ['shipmentId'] },
        returns: { type: 'object' },
        dependencies: { functions: ['ComputeDelayRisk'] },
      },
    ],
    actionTypes: [
      {
        apiName: 'FlagShipmentDelay',
        description: 'Marks a Shipment as delayed',
        parameters: {
          type: 'object',
          properties: {
            shipment: { type: 'object' },
            expectedRevision: { type: 'integer' },
          },
          required: ['shipment', 'expectedRevision'],
        },
        objectParameters: { shipment: 'Shipment' },
        submissionCriteria: [
          {
            function: 'ComputeDelayRisk',
            arguments: { shipmentId: { parameter: 'shipment', path: ['id'] } },
          },
        ],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'shipment' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { status: { literal: 'delayed' } },
          },
        ],
        result: { type: 'Shipment', id: { parameter: 'shipment', path: ['id'] } },
      },
    ],
    dataSources: [
      {
        apiName: 'ShipmentFeed',
        objectType: 'Shipment',
        function: 'ReadShipmentFeed',
        properties: {
          id: 'id',
          customer: 'customer',
          etaHours: 'etaHours',
          slaHours: 'slaHours',
          status: 'status',
          dataClassification: 'dataClassification',
        },
      },
    ],
    agentProfiles: [
      {
        apiName: 'DispatchAgent',
        terms: ['shipment', 'eta', 'delay'],
        objects: ['Shipment'],
        interfaces: ['Trackable'],
        functions: ['ComputeDelayRisk'],
        actions: ['FlagShipmentDelay'],
      },
    ],
    decisionPolicies: [
      {
        apiName: 'DelayDecisionPolicy',
        description: 'Policy evaluating shipment delay escalations',
        decisionType: 'DelayDecision',
        observationType: 'DelayObservation',
        observationLink: 'observation',
        matchFunction: 'ComputeDelayRisk',
        maxPriorLessons: 3,
        verifyWindowSeconds: 3600,
        sandboxOnly: false,
      },
    ],
  };

  addProcessLogs(doc, [{ type: 'Shipment', property: 'status' }]);
  const logType = doc.objectTypes.find(t => t.apiName === 'ShipmentStatusLog')!;
  logType.machinery = {
    states: [
      { name: 'scheduled' },
      { name: 'in_transit' },
      { name: 'delayed', terminal: true },
    ],
    transitions: [
      { from: 'scheduled', to: 'in_transit' },
      { from: 'in_transit', to: 'delayed', action: 'FlagShipmentDelay' },
    ],
    metrics: {
      node: { label: 'Avg ETA', aggregation: { op: 'avg', property: 'etaHours' } },
    },
  };
  return doc;
}

const shipmentBindings = {
  describe: () => ({
    functions: {
      ReadShipmentFeed: 'ReadShipmentFeed:v1',
      ComputeDelayRisk: 'ComputeDelayRisk:v1',
      NotifyDispatch: 'NotifyDispatch:v1',
    },
    sources: { FreightFeed: 'FreightFeed:v1' },
  }),
};

test('D2 ETA semantic drift: cross-layer analyzeImpact and dual dry-run compareSampleBuilds without mutating live objects', async () => {
  const f = await fixture();
  const rootDir = mkdtempSync(join(tmpdir(), 'eigos-d2-drift-'));
  const allowedDir = join(rootDir, 'allowed');
  const snapshotDir = join(rootDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  try {
    const docV1 = buildShipmentOntology('1.0.0');
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'ShipmentOps', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const meta = new Metadata(f.db, 'ShipmentOps');
    const modelV1 = await meta.publish(docV1, shipmentBindings, f.publisher);

    const owner = 'user:freight-lead';
    await setGrants(f.db, owner, [
      ...businessGrants(modelV1),
      { resource: 'ShipmentOps', permission: 'view_definition' },
      { resource: 'ShipmentOps', permission: 'edit_definition' },
      { resource: 'ShipmentOps', permission: 'manage_definition' },
      { resource: resource('ShipmentOps', 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
    ]);
    const access = await Access.load(f.db, {
      owner,
      scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write', 'tasks:read', 'tasks:write'],
    });

    // Insert a persisted Automate rule referencing Shipment + FlagShipmentDelay
    const ruleId = randomUUID();
    await f.db.query(
      `INSERT INTO ${f.schema}.object_rules (id, owner, ontology, name, body, revision, enabled, scopes)
       VALUES ($1,$2,$3,$4,$5,1,true,$6)`,
      [
        ruleId,
        owner,
        'ShipmentOps',
        'delay-alert-rule',
        JSON.stringify({
          query: { type: 'Shipment', filter: { op: 'gt', field: 'etaHours', value: 24 } },
          effect: { action: 'FlagShipmentDelay', input: {} },
        }),
        JSON.stringify(['data:read', 'data:write']),
      ],
    );

    // Prepare 5-row historical freight CSV snapshot
    writeFileSync(
      join(allowedDir, 'shipments.csv'),
      [
        'id,customer,eta_port_raw,eta_pickup_raw,sla_hours,status',
        'SHP-1,Acme,10,22,48,in_transit',
        'SHP-2,Beta,12,24,48,in_transit',
        'SHP-3,Gamma,18,30,48,scheduled',
        'SHP-4,Delta,20,20,48,in_transit',
        'SHP-5,Epsilon,15,,48,in_transit',
      ].join('\n') + '\n',
    );

    const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir };
    const connections = new DataConnections(f.db, opts);
    const snapshots = new InputSnapshots(f.db, opts);
    const indexing = new Indexing(f.db);
    const pipelines = new Pipelines(f.db, opts);
    const bundles = new CandidateBundles(f.db, opts);

    await connections.register(access, modelV1, {
      name: 'freight-csv',
      kind: 'file_csv',
      datasource: 'ShipmentFeed',
      config: { path: 'shipments.csv' },
    });
    const snap = await snapshots.capture(access, modelV1, {
      connectionName: 'freight-csv',
      observedAt: '2026-11-30T01:00:00Z',
    });

    // Pipeline v1: "estimated port arrival" (eta_port_raw -> etaHours)
    const pipeV1 = await pipelines.register(access, modelV1, {
      name: 'shipments-ingest',
      version: '1.0.0',
      targetDatasource: 'ShipmentFeed',
      definition: {
        primaryInput: 'shipments',
        inputs: [{ alias: 'shipments', connectionName: 'freight-csv' }],
        steps: [
          {
            id: 'map-eta-port',
            kind: 'normalize',
            rules: [
              { field: 'eta_port_raw', targetField: 'etaHours', parseNumber: true },
              { field: 'sla_hours', targetField: 'slaHours', parseNumber: true },
            ],
          },
        ],
        expectations: [
          { name: 'eta-required', kind: 'not_null', field: 'etaHours', onFailure: 'quarantine_row' },
        ],
      },
    });
    const buildV1 = await pipelines.run(access, modelV1, {
      pipelineId: pipeV1.id,
      inputSnapshots: { shipments: snap.id },
      observedAt: '2026-11-30T01:05:00Z',
    });
    assert.equal(buildV1.emittedRows, 5);
    assert.equal(buildV1.quarantinedRows, 0);
    await drainIndexing(indexing);

    // Apply a user_wins manual override on SHP-1 before running candidate dry-run diff
    const graph = new Objects(f.db, modelV1, access);
    const shp1Before = await graph.read({ type: 'Shipment', id: 'SHP-1' });
    assert.equal(shp1Before.properties.etaHours, 10);
    await graph.edit({ type: 'Shipment', id: 'SHP-1' }, shp1Before.revision, { etaHours: 99 });

    // Pipeline v2: "estimated pickup ready" (eta_pickup_raw -> etaHours: semantic drift + SHP-5 null quarantined)
    const pipeV2 = await pipelines.register(access, modelV1, {
      name: 'shipments-ingest',
      version: '2.0.0',
      targetDatasource: 'ShipmentFeed',
      definition: {
        primaryInput: 'shipments',
        inputs: [{ alias: 'shipments', connectionName: 'freight-csv' }],
        steps: [
          {
            id: 'map-eta-pickup',
            kind: 'normalize',
            rules: [
              { field: 'eta_pickup_raw', targetField: 'etaHours', parseNumber: true },
              { field: 'sla_hours', targetField: 'slaHours', parseNumber: true },
            ],
          },
        ],
        expectations: [
          { name: 'eta-required', kind: 'not_null', field: 'etaHours', onFailure: 'quarantine_row' },
        ],
      },
    });

    // 1. Cross-layer impact analysis starting solely from upstream source column `eta_port_raw`
    const impact = await bundles.analyzeImpact(access, modelV1, { sourceFields: ['eta_port_raw'] });
    assert.ok(
      impact.affectedProperties.some(p => p.objectType === 'Shipment' && p.property === 'etaHours'),
      'Lineage walk must reach Shipment.etaHours',
    );
    assert.deepEqual(impact.affectedDataSources, ['ShipmentFeed']);
    assert.deepEqual(impact.affectedDerivedProperties, [
      { objectType: 'Shipment', property: 'etaBuffer' },
      { objectType: 'Shipment', property: 'etaBufferDouble' },
    ]);
    assert.deepEqual(impact.affectedInterfaces, ['Trackable']);
    assert.deepEqual(impact.affectedFunctions, ['ComputeDelayRisk', 'NotifyDispatch']);
    assert.deepEqual(impact.affectedActions, ['FlagShipmentDelay']);
    assert.deepEqual(impact.affectedAgentProfiles, ['DispatchAgent']);
    assert.deepEqual(impact.affectedProcesses, ['ShipmentStatusLog']);
    assert.deepEqual(impact.affectedDecisionPolicies, ['DelayDecisionPolicy']);
    assert.deepEqual(impact.affectedAutomationRules, [{ id: ruleId, name: 'delay-alert-rule', enabled: true }]);

    // 2. Dual dry-run sample comparison on the exact same historical snapshot
    const diffCapped = await bundles.compareSampleBuilds(access, modelV1, modelV1, {
      baselinePipelineId: pipeV1.id,
      candidatePipelineId: pipeV2.id,
      inputSnapshots: { shipments: snap.id },
      maxDiffExamples: 2,
    });
    const diffFull = await bundles.compareSampleBuilds(access, modelV1, modelV1, {
      baselinePipelineId: pipeV1.id,
      candidatePipelineId: pipeV2.id,
      inputSnapshots: { shipments: snap.id },
      maxDiffExamples: 100,
    });

    assert.equal(diffCapped.objectType, 'Shipment');
    assert.equal(diffCapped.baselineEmitted, 5);
    assert.equal(diffCapped.candidateEmitted, 4);
    assert.equal(diffCapped.unchangedCount, 1); // SHP-4 (20 -> 20)
    assert.equal(diffCapped.totalChangedCount, 3); // SHP-1, SHP-2, SHP-3
    assert.equal(diffCapped.totalRemovedCount, 1); // SHP-5 quarantined in v2
    assert.equal(diffCapped.totalAddedCount, 0);
    assert.equal(diffCapped.changed.length, 2, 'Examples list must respect maxDiffExamples');
    assert.equal(diffFull.changed.length, 3);
    assert.equal(diffCapped.diffDigest, diffFull.diffDigest, 'diffDigest must hash complete untruncated diff');
    assert.deepEqual(diffCapped.quarantinedDelta, { baseline: 0, candidate: 1 });
    assert.deepEqual(diffFull.changed[0]!.changedFields, ['etaHours']);
    assert.equal(diffFull.changed[0]!.before.etaHours, 10);
    assert.equal(diffFull.changed[0]!.after.etaHours, 22);
    assert.equal(diffFull.removed[0]!.objectId, 'SHP-5');

    // Verify live Ontology objects & user_wins edit were NEVER mutated by compareSampleBuilds
    const shp1After = await graph.read({ type: 'Shipment', id: 'SHP-1' });
    const shp5After = await graph.read({ type: 'Shipment', id: 'SHP-5' });
    assert.equal(shp1After.properties.etaHours, 99, 'user_wins override must remain untouched');
    assert.equal(shp5After.properties.etaHours, 15, 'Live SHP-5 must not be removed by dry-run diff');
  } finally {
    rmSync(rootDir, { recursive: true, force: true });
    await f.close();
  }
});

test('D2 Candidate Bundle manifest, monotonic attestations, fail-closed latest bundle, supersede, and synchronous Metadata.activate gate', async () => {
  const f = await fixture();
  const rootDir = mkdtempSync(join(tmpdir(), 'eigos-d2-gate-'));
  const allowedDir = join(rootDir, 'allowed');
  const snapshotDir = join(rootDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  try {
    const docV1 = buildShipmentOntology('1.0.0', false);
    const docV2 = buildShipmentOntology('2.0.0', true);
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'ShipmentOps', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const meta = new Metadata(f.db, 'ShipmentOps');
    const modelV1 = await meta.publish(docV1, shipmentBindings, f.publisher);

    // Editor has edit_definition (can create bundles & record automated evals, NOT human_signoff or setPolicy)
    const editorOwner = 'fde-editor';
    const managerOwner = 'release-manager';
    await setGrants(f.db, editorOwner, [
      ...businessGrants(modelV1),
      { resource: 'ShipmentOps', permission: 'view_definition' },
      { resource: 'ShipmentOps', permission: 'edit_definition' },
      { resource: resource('ShipmentOps', 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
    ]);
    await setGrants(f.db, managerOwner, [
      ...businessGrants(modelV1),
      { resource: 'ShipmentOps', permission: 'view_definition' },
      { resource: 'ShipmentOps', permission: 'edit_definition' },
      { resource: 'ShipmentOps', permission: 'manage_definition' },
      { resource: resource('ShipmentOps', 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
    ]);

    const managerPersonal = await Access.load(f.db, {
      owner: managerOwner,
      scopes: ['ontology:read', 'ontology:write'],
    });
    const orgs = new Organizations(f.db);
    await orgs.create(managerPersonal, {
      id: 'delivery-team',
      displayName: 'Delivery Team',
      members: [
        { memberOwner: managerOwner, role: 'admin' },
        { memberOwner: editorOwner, role: 'editor' },
      ],
    });

    const editorAccess = (await Access.load(f.db, {
      owner: editorOwner,
      scopes: ['ontology:read', 'ontology:write'],
    })).forOrganization('delivery-team');
    const managerAccess = (await Access.load(f.db, {
      owner: managerOwner,
      scopes: ['ontology:read', 'ontology:write'],
    })).forOrganization('delivery-team');

    // Seed a live Shipment with user_wins edit to verify it survives gated activation
    const graphV1 = new Objects(f.db, modelV1, managerAccess);
    await graphV1.create({ type: 'Shipment', id: 'SHP-LIVE' }, {
      id: 'SHP-LIVE',
      customer: 'Acme',
      etaHours: 14,
      slaHours: 48,
      status: 'in_transit',
    });
    const liveRow = await graphV1.read({ type: 'Shipment', id: 'SHP-LIVE' });
    await graphV1.edit({ type: 'Shipment', id: 'SHP-LIVE' }, liveRow.revision, { etaHours: 77 });

    const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir };
    const connections = new DataConnections(f.db, opts);
    const pipelines = new Pipelines(f.db, opts);
    const bundles = new CandidateBundles(f.db, opts);

    writeFileSync(join(allowedDir, 'dummy.csv'), 'id,customer,etaHours,slaHours,status\nSHP-1,Acme,10,48,in_transit\n');
    await connections.register(editorAccess, modelV1, {
      name: 'freight-source',
      kind: 'file_csv',
      datasource: 'ShipmentFeed',
      config: { path: 'dummy.csv' },
    });
    const pipeV1 = await pipelines.register(editorAccess, modelV1, {
      name: 'freight-pipe',
      version: '1.0.0',
      targetDatasource: 'ShipmentFeed',
      definition: {
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: 'freight-source' }],
        steps: [
          {
            id: 'parse',
            kind: 'normalize',
            rules: [
              { field: 'etaHours', parseNumber: true },
              { field: 'slaHours', parseNumber: true },
            ],
          },
        ],
      },
    });
    const pipeV2 = await pipelines.register(editorAccess, modelV1, {
      name: 'freight-pipe',
      version: '2.0.0',
      targetDatasource: 'ShipmentFeed',
      definition: {
        primaryInput: 'raw',
        inputs: [{ alias: 'raw', connectionName: 'freight-source' }],
        steps: [
          {
            id: 'parse-v2',
            kind: 'normalize',
            rules: [
              { field: 'etaHours', parseNumber: true },
              { field: 'slaHours', parseNumber: true },
              { field: 'customer', trim: true },
            ],
          },
        ],
      },
    });

    // Only manage_definition may configure bundle_evaluation_policy
    await assert.rejects(
      () => bundles.setPolicy(editorAccess, modelV1, { requiredPolicies: ['pipeline_sample_diff'] }),
      /Permission|denied|manage_definition/i,
    );
    await bundles.setPolicy(managerAccess, modelV1, {
      requiredPolicies: [
        { policy: 'pipeline_sample_diff', evaluatorKind: 'pipeline_diff' },
        { policy: 'agent_eval', evaluatorKind: 'agent_eval' },
        { policy: 'semantic_signoff', evaluatorKind: 'human_signoff' },
      ],
    });

    // Prepare candidate Ontology release v2
    const preparedV2 = await meta.prepare(docV2, shipmentBindings, f.publisher);

    // Gate must BLOCK activation when no bundle exists
    await assert.rejects(
      () => meta.activate(preparedV2.release, shipmentBindings, f.publisher),
      /Bundle evaluation gate blocked activation: no active candidate bundle/,
    );

    // Editor creates candidate bundle B1 (projectionFingerprint auto-resolved from releases table)
    const bundleB1 = await bundles.create(editorAccess, preparedV2, {
      name: 'release-v2-bundle-a',
      ontologyRelease: preparedV2.release,
      pipelines: {
        freight: {
          pipelineId: pipeV1.id,
          version: pipeV1.version,
          definitionDigest: pipeV1.definitionDigest,
        },
      },
      agentConfigDigest: sha256Hex('agent-prompt-v1'),
    });
    assert.equal(bundleB1.state, 'draft');
    assert.equal(bundleB1.duplicate, false);

    // Idempotent duplicate returns duplicate=true with identical digest
    const dupB1 = await bundles.create(editorAccess, preparedV2, {
      name: 'release-v2-bundle-a-again',
      ontologyRelease: preparedV2.release,
      pipelines: {
        freight: {
          pipelineId: pipeV1.id,
          version: pipeV1.version,
          definitionDigest: pipeV1.definitionDigest,
        },
      },
      agentConfigDigest: sha256Hex('agent-prompt-v1'),
    });
    assert.equal(dupB1.duplicate, true);
    assert.equal(dupB1.bundleDigest, bundleB1.bundleDigest);

    // Inconsistent passed=true with failing check rejected
    await assert.rejects(
      () => bundles.recordEvaluation(editorAccess, preparedV2, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'pipeline_sample_diff',
        evaluatorKind: 'pipeline_diff',
        passed: true,
        checks: [{ name: 'diff-check', passed: false }],
      }),
      /Cannot record passed=true/,
    );

    // Editor cannot record human_signoff (requires manage_definition)
    await assert.rejects(
      () => bundles.recordEvaluation(editorAccess, preparedV2, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'semantic_signoff',
        evaluatorKind: 'human_signoff',
        passed: true,
        checks: [{ name: 'signoff', passed: true }],
      }),
      /Permission|denied|manage_definition/i,
    );

    // Editor CANNOT bypass semantic_signoff by spoofing evaluatorKind='static_check' (P1 regression test)
    await assert.rejects(
      () => bundles.recordEvaluation(editorAccess, preparedV2, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'semantic_signoff',
        evaluatorKind: 'static_check',
        passed: true,
        checks: [{ name: 'spoofed-signoff', passed: true }],
      }),
      /Permission|denied|manage_definition|requires evaluatorKind/i,
    );

    // Even a manager cannot satisfy a human_signoff policy with a mismatched evaluatorKind
    await assert.rejects(
      () => bundles.recordEvaluation(managerAccess, preparedV2, {
        bundleDigest: bundleB1.bundleDigest,
        policy: 'semantic_signoff',
        evaluatorKind: 'static_check',
        passed: true,
        checks: [{ name: 'wrong-kind', passed: true }],
      }),
      /requires evaluatorKind "human_signoff"/,
    );

    // Record passing pipeline_sample_diff (future expiry) + expired agent_eval + human signoff
    const futureExpiry = new Date(Date.now() + 3_600_000).toISOString();
    const pastExpiry = new Date(Date.now() - 60_000).toISOString();
    const eval1 = await bundles.recordEvaluation(editorAccess, preparedV2, {
      bundleDigest: bundleB1.bundleDigest,
      policy: 'pipeline_sample_diff',
      evaluatorKind: 'pipeline_diff',
      passed: true,
      checks: [{ name: 'conservation', passed: true }],
      expiresAt: futureExpiry,
    });
    assert.equal(eval1.bundleState, 'evaluated');

    await bundles.recordEvaluation(editorAccess, preparedV2, {
      bundleDigest: bundleB1.bundleDigest,
      policy: 'agent_eval',
      evaluatorKind: 'agent_eval',
      passed: true,
      checks: [{ name: 'tool-precision', passed: true }],
      expiresAt: pastExpiry,
    });
    await bundles.recordEvaluation(managerAccess, preparedV2, {
      bundleDigest: bundleB1.bundleDigest,
      policy: 'semantic_signoff',
      evaluatorKind: 'human_signoff',
      passed: true,
      checks: [{ name: 'eta-meaning-confirmed', passed: true }],
    });

    // Gate must reject expired agent_eval
    const gateExpired = await bundles.evaluateGate(editorAccess, preparedV2, bundleB1.bundleDigest);
    assert.equal(gateExpired.passed, false);
    assert.equal(gateExpired.policies.find(p => p.policy === 'agent_eval')?.status, 'expired');
    await assert.rejects(
      () => meta.activate(preparedV2.release, shipmentBindings, f.publisher),
      /agent_eval:expired/,
    );

    // Record fresh passing agent_eval -> bundle becomes approved
    const evalPass = await bundles.recordEvaluation(editorAccess, preparedV2, {
      bundleDigest: bundleB1.bundleDigest,
      policy: 'agent_eval',
      evaluatorKind: 'agent_eval',
      passed: true,
      checks: [{ name: 'tool-precision', passed: true }],
      expiresAt: futureExpiry,
    });
    assert.equal(evalPass.bundleState, 'approved');

    // Newer failing agent_eval immediately revokes approval via monotonic sequence
    const evalFail = await bundles.recordEvaluation(editorAccess, preparedV2, {
      bundleDigest: bundleB1.bundleDigest,
      policy: 'agent_eval',
      evaluatorKind: 'agent_eval',
      passed: false,
      checks: [{ name: 'tool-precision', passed: false, detail: 'Regression on ETA question' }],
    });
    assert.equal(evalFail.bundleState, 'draft');
    await assert.rejects(
      () => meta.activate(preparedV2.release, shipmentBindings, f.publisher),
      /agent_eval:failed/,
    );

    // Re-pass agent_eval -> approved again
    const evalRepass = await bundles.recordEvaluation(editorAccess, preparedV2, {
      bundleDigest: bundleB1.bundleDigest,
      policy: 'agent_eval',
      evaluatorKind: 'agent_eval',
      passed: true,
      checks: [{ name: 'tool-precision', passed: true }],
      expiresAt: futureExpiry,
    });
    assert.equal(evalRepass.bundleState, 'approved');

    // Mutating ONLY pipeline version (v1 -> v2) creates a newer bundle B2 with a NEW bundleDigest
    const bundleB2 = await bundles.create(editorAccess, preparedV2, {
      name: 'release-v2-bundle-b',
      baseBundleDigest: bundleB1.bundleDigest,
      ontologyRelease: preparedV2.release,
      pipelines: {
        freight: {
          pipelineId: pipeV2.id,
          version: pipeV2.version,
          definitionDigest: pipeV2.definitionDigest,
        },
      },
      agentConfigDigest: sha256Hex('agent-prompt-v1'),
    });
    assert.notEqual(bundleB2.bundleDigest, bundleB1.bundleDigest);

    // Gate MUST fail-closed on the latest non-superseded bundle B2 (no silent fallback to B1!)
    await assert.rejects(
      () => meta.activate(preparedV2.release, shipmentBindings, f.publisher),
      /pipeline_sample_diff:missing/,
    );

    // Explicitly supersede B2 -> cannot record evaluations on superseded bundle, and B1 becomes latest active bundle
    const superseded = await bundles.supersede(editorAccess, preparedV2, bundleB2.bundleDigest);
    assert.equal(superseded.state, 'superseded');
    await assert.rejects(
      () => bundles.recordEvaluation(editorAccess, preparedV2, {
        bundleDigest: bundleB2.bundleDigest,
        policy: 'agent_eval',
        evaluatorKind: 'agent_eval',
        passed: true,
        checks: [{ name: 'check', passed: true }],
      }),
      /superseded/,
    );

    // Synchronous activation now SUCCEEDS and writes bundle_activation_receipts
    const activeV2 = await meta.activate(preparedV2.release, shipmentBindings, f.publisher);
    assert.equal(activeV2.release, preparedV2.release);

    const { rows: [receipt] } = await f.db.query<{
      release: string;
      bundle_digest: string;
      verified_policies: string[];
    }>(
      `SELECT release, bundle_digest, verified_policies FROM ${f.schema}.bundle_activation_receipts WHERE release=$1`,
      [preparedV2.release],
    );
    assert.ok(receipt, 'Activation must persist bundle_activation_receipts');
    assert.equal(receipt.bundle_digest, bundleB1.bundleDigest);
    assert.deepEqual(receipt.verified_policies, ['pipeline_sample_diff', 'agent_eval', 'semantic_signoff']);

    // Live user_wins edit survived activation
    const graphV2 = new Objects(f.db, activeV2, managerAccess);
    const liveAfter = await graphV2.read({ type: 'Shipment', id: 'SHP-LIVE' });
    assert.equal(liveAfter.properties.etaHours, 77);
  } finally {
    rmSync(rootDir, { recursive: true, force: true });
    await f.close();
  }
});

test('D2 Organizations RLS isolation, cross-tenant baseBundleDigest rejection, and classification filtering on analyzeImpact', async () => {
  const f = await fixture();
  const rootDir = mkdtempSync(join(tmpdir(), 'eigos-d2-rls-'));
  const allowedDir = join(rootDir, 'allowed');
  const snapshotDir = join(rootDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  const rlsRole = `rls_d2_${randomUUID().replaceAll('-', '').slice(0, 12)}`;
  const rlsPass = 'd2_rls_pass_123';
  let isolatedDb: Database | undefined;
  try {
    const doc = buildShipmentOntology('1.0.0');
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'ShipmentOps', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const metaAdmin = new Metadata(f.db, 'ShipmentOps');
    const model = await metaAdmin.publish(doc, shipmentBindings, f.publisher);

    await setGrants(f.db, 'alpha-editor', [
      ...businessGrants(model),
      { resource: 'ShipmentOps', permission: 'view_definition' },
      { resource: 'ShipmentOps', permission: 'edit_definition' },
      { resource: resource('ShipmentOps', 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
    ]);
    await setGrants(f.db, 'alpha-viewer', [
      ...businessGrants(model),
      { resource: 'ShipmentOps', permission: 'view_definition' },
    ]);
    await setGrants(f.db, 'beta-editor', [
      ...businessGrants(model),
      { resource: 'ShipmentOps', permission: 'view_definition' },
      { resource: 'ShipmentOps', permission: 'edit_definition' },
    ]);
    // Grant alpha-editor marking 'secret'; alpha-viewer does NOT have 'secret'
    await f.db.query(
      `INSERT INTO ${f.schema}.security_memberships(subject, kind, name)
       VALUES ('alpha-editor', 'marking', 'secret') ON CONFLICT DO NOTHING`,
    );

    const orgs = new Organizations(f.db);
    const alphaAdmin = await Access.load(f.db, { owner: 'alpha-editor', scopes: ['ontology:read', 'ontology:write'] });
    await orgs.create(alphaAdmin, {
      id: 'alpha-corp',
      displayName: 'Alpha Corp',
      members: [
        { memberOwner: 'alpha-editor', role: 'editor' },
        { memberOwner: 'alpha-viewer', role: 'viewer' },
      ],
    });
    const betaAdmin = await Access.load(f.db, { owner: 'beta-editor', scopes: ['ontology:read', 'ontology:write'] });
    await orgs.create(betaAdmin, {
      id: 'beta-corp',
      displayName: 'Beta Corp',
      members: [{ memberOwner: 'beta-editor', role: 'editor' }],
    });

    // Install PostgreSQL Owner RLS with a real NOSUPERUSER NOBYPASSRLS role
    await installOwnerIsolation(f.db);
    await f.db.query(`
      CREATE ROLE "${rlsRole}" LOGIN PASSWORD '${rlsPass}' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.schema} TO "${rlsRole}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.schema} TO "${rlsRole}";
    `);

    const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    rlsUrl.username = rlsRole;
    rlsUrl.password = rlsPass;
    isolatedDb = new Database(rlsUrl.toString(), f.schema, f.db.runtimeId, undefined, true);
    await assertOwnerIsolation(isolatedDb);

    const loadIso = (owner: string) =>
      isolatedDb!.withOwner(owner, () => Access.load(isolatedDb!, { owner, scopes: ['ontology:read', 'ontology:write'] }));

    const alphaEditor = (await loadIso('alpha-editor')).forOrganization('alpha-corp');
    const alphaViewer = (await loadIso('alpha-viewer')).forOrganization('alpha-corp');
    const betaEditor = (await loadIso('beta-editor')).forOrganization('beta-corp');

    const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir };
    const connectionsRls = new DataConnections(isolatedDb, opts);
    const snapshotsRls = new InputSnapshots(isolatedDb, opts);
    const pipelinesRls = new Pipelines(isolatedDb, opts);
    const bundlesRls = new CandidateBundles(isolatedDb, opts);

    // Create a CONFIDENTIAL/secret source & run pipeline so lineage_edges have classified build
    writeFileSync(join(allowedDir, 'classified.csv'), 'id,customer,secret_eta,sla_hours,status\nSHP-SEC-1,Alpha,10,48,in_transit\n');
    await connectionsRls.register(alphaEditor, model, {
      name: 'secret-feed',
      kind: 'file_csv',
      datasource: 'ShipmentFeed',
      classification: { sensitivity: 'CONFIDENTIAL', compartments: ['secret'] },
      config: { path: 'classified.csv' },
    });
    const snap = await snapshotsRls.capture(alphaEditor, model, {
      connectionName: 'secret-feed',
      observedAt: '2026-11-30T03:00:00Z',
    });
    const pipe = await pipelinesRls.register(alphaEditor, model, {
      name: 'secret-pipe',
      version: '1.0.0',
      targetDatasource: 'ShipmentFeed',
      definition: {
        primaryInput: 'sec',
        inputs: [{ alias: 'sec', connectionName: 'secret-feed' }],
        steps: [
          {
            id: 'map-sec',
            kind: 'normalize',
            rules: [
              { field: 'secret_eta', targetField: 'etaHours', parseNumber: true },
              { field: 'sla_hours', targetField: 'slaHours', parseNumber: true },
            ],
          },
        ],
      },
    });
    await pipelinesRls.run(alphaEditor, model, {
      pipelineId: pipe.id,
      inputSnapshots: { sec: snap.id },
      observedAt: '2026-11-30T03:05:00Z',
    });

    // Alpha editor creates bundle & records automated eval under RLS
    const alphaBundle = await bundlesRls.create(alphaEditor, model, {
      name: 'alpha-bundle-v1',
      ontologyRelease: model.release,
      pipelines: {
        sec: { pipelineId: pipe.id, version: pipe.version, definitionDigest: pipe.definitionDigest },
      },
      agentConfigDigest: sha256Hex('alpha-agent-v1'),
    });
    await bundlesRls.recordEvaluation(alphaEditor, model, {
      bundleDigest: alphaBundle.bundleDigest,
      policy: 'static_check',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'schema-ok', passed: true }],
    });

    // Alpha viewer can read bundle & gate, but CANNOT write
    const viewed = await bundlesRls.get(alphaViewer, model, alphaBundle.bundleDigest);
    assert.equal(viewed.bundleDigest, alphaBundle.bundleDigest);
    const gate = await bundlesRls.evaluateGate(alphaViewer, model, alphaBundle.bundleDigest, ['static_check']);
    assert.equal(gate.passed, true);
    await assert.rejects(
      () => bundlesRls.create(alphaViewer, model, {
        name: 'viewer-forbidden',
        ontologyRelease: model.release,
      }),
      /Write access denied|Permission|denied|scope/i,
    );
    await assert.rejects(
      () => bundlesRls.recordEvaluation(alphaViewer, model, {
        bundleDigest: alphaBundle.bundleDigest,
        policy: 'static_check',
        evaluatorKind: 'static_check',
        passed: true,
        checks: [{ name: 'x', passed: true }],
      }),
      /Write access denied|Permission|denied|scope/i,
    );

    // Classification filtering on analyzeImpact: cleared editor sees secret_eta -> Shipment.etaHours, uncleared viewer does NOT
    const clearedImpact = await bundlesRls.analyzeImpact(alphaEditor, model, { sourceFields: ['secret_eta'] });
    const unclearedImpact = await bundlesRls.analyzeImpact(alphaViewer, model, { sourceFields: ['secret_eta'] });
    assert.ok(clearedImpact.affectedProperties.some(p => p.objectType === 'Shipment' && p.property === 'etaHours'));
    assert.equal(unclearedImpact.affectedProperties.length, 0, 'Uncleared viewer must not learn from CONFIDENTIAL lineage edges');

    // Cross-tenant RLS isolation: beta-editor sees 0 rows in raw SQL and cannot reference alpha's bundle as baseBundleDigest
    const rlsDb = isolatedDb;
    const betaCounts = await rlsDb.withOwner('beta-editor', async () => {
      const b = await rlsDb.query<{ count: string }>(`SELECT count(*)::text AS count FROM ${f.schema}.candidate_bundles`);
      const e = await rlsDb.query<{ count: string }>(`SELECT count(*)::text AS count FROM ${f.schema}.candidate_bundle_evaluations`);
      return { bundles: Number(b.rows[0]!.count), evals: Number(e.rows[0]!.count) };
    });
    assert.deepEqual(betaCounts, { bundles: 0, evals: 0 });

    await assert.rejects(
      () => bundlesRls.create(betaEditor, model, {
        name: 'beta-cross-tenant-link',
        baseBundleDigest: alphaBundle.bundleDigest,
        ontologyRelease: model.release,
      }),
      /Base candidate bundle .* not found/,
    );
  } finally {
    if (isolatedDb) await isolatedDb.close();
    await f.db.query(`REVOKE ALL ON ALL TABLES IN SCHEMA ${f.schema} FROM "${rlsRole}"`).catch(() => {});
    await f.db.query(`REVOKE ALL ON ALL SEQUENCES IN SCHEMA ${f.schema} FROM "${rlsRole}"`).catch(() => {});
    await f.db.query(`REVOKE ALL ON SCHEMA ${f.schema} FROM "${rlsRole}"`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    rmSync(rootDir, { recursive: true, force: true });
    await f.close();
  }
});

test('D2 regressions: pre-policy evaluator_mismatch gate, saved workflow UUIDs, Shared Properties & interface-aliased derived paths, absent-vs-null sample diff, and supersede concurrency lock', async () => {
  const f = await fixture();
  const rootDir = mkdtempSync(join(tmpdir(), 'eigos-d2-reg-'));
  const allowedDir = join(rootDir, 'allowed');
  const snapshotDir = join(rootDir, 'snapshots');
  mkdirSync(allowedDir, { recursive: true });
  mkdirSync(snapshotDir, { recursive: true });
  try {
    const regDoc: OntologyDocument = {
      id: 'RegressionOps',
      version: '1.0.0',
      sharedProperties: [
        {
          apiName: 'SharedMargin',
          description: 'Shared derived property compiled onto resolvedDocument',
          schema: { type: 'number' },
          required: false,
          derived: {
            op: 'subtract',
            left: { op: 'property', property: 'slaHours' },
            right: { op: 'property', property: 'etaHours' },
          },
        },
      ],
      objectTypes: [
        {
          apiName: 'Parcel',
          displayName: 'Parcel',
          description: 'Parcel with shared derived property and optional nullable note',
          primaryKey: 'id',
          titleProperty: 'id',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            etaHours: { description: 'ETA', schema: { type: 'number' }, required: true },
            slaHours: { description: 'SLA', schema: { type: 'number' }, required: true },
            sharedMargin: { description: 'Inherited margin', schema: { type: 'number' }, required: false, sharedProperty: 'SharedMargin' },
            note: { description: 'Optional nullable note', schema: { type: ['string', 'null'] }, required: false },
          },
          interfaces: {},
        },
        {
          apiName: 'ManifestOrder',
          displayName: 'Manifest Order',
          description: 'Order linked to Parcel via interface navigation alias',
          primaryKey: 'id',
          titleProperty: 'id',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            maxParcelEta: {
              description: 'Derived via interface navigation alias',
              schema: { type: 'number' },
              required: false,
              derived: {
                op: 'linked',
                path: [{ link: 'cargo', as: 'CargoCarrier' }],
                aggregate: 'max',
                property: 'etaHours',
              },
            },
          },
          interfaces: {
            CargoCarrier: {
              properties: {},
              links: { cargo: 'parcels' },
              actions: {},
            },
          },
        },
        {
          apiName: 'UnrelatedAudit',
          displayName: 'Unrelated Audit',
          description: 'Unrelated trigger type for saved workflow rule test',
          primaryKey: 'id',
          titleProperty: 'id',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
          },
          interfaces: {},
        },
      ],
      interfaceTypes: [
        {
          apiName: 'CargoCarrier',
          description: 'Carrier interface aliasing parcels link as cargo',
          properties: {},
          optionalProperties: [],
          links: { cargo: { target: 'Parcel', cardinality: 'many', required: true } },
          actions: {},
        },
      ],
      linkTypes: [
        {
          apiName: 'OrderParcels',
          description: 'Links ManifestOrder to Parcel',
          from: { type: 'ManifestOrder', name: 'parcels', cardinality: 'many' },
          to: { type: 'Parcel', name: 'order', cardinality: 'one' },
        },
      ],
      functionTypes: [
        {
          apiName: 'ReadParcelFeed',
          description: 'Parcel feed source',
          parameters: { type: 'object' },
          returns: { type: 'object' },
          source: 'ParcelSrc',
        },
      ],
      actionTypes: [
        {
          apiName: 'MarkParcelNote',
          description: 'Action targeting Parcel',
          parameters: {
            type: 'object',
            properties: { parcel: { type: 'object' }, expectedRevision: { type: 'integer' } },
            required: ['parcel', 'expectedRevision'],
          },
          objectParameters: { parcel: 'Parcel' },
          submissionCriteria: [],
          rules: [
            {
              op: 'editObject',
              object: { parameter: 'parcel' },
              expectedRevision: { parameter: 'expectedRevision' },
              properties: { note: { literal: 'checked' } },
            },
          ],
          result: { type: 'Parcel', id: { parameter: 'parcel', path: ['id'] } },
        },
      ],
      dataSources: [
        {
          apiName: 'ParcelFeed',
          objectType: 'Parcel',
          function: 'ReadParcelFeed',
          properties: {
            id: 'id',
            etaHours: 'etaHours',
            slaHours: 'slaHours',
            note: 'note',
          },
        },
      ],
    };

    const regBindings = {
      describe: () => ({
        functions: { ReadParcelFeed: 'ReadParcelFeed:v1' },
        sources: { ParcelSrc: 'ParcelSrc:v1' },
      }),
    };

    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'RegressionOps', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const meta = new Metadata(f.db, 'RegressionOps');
    const model = await meta.publish(regDoc, regBindings, f.publisher);

    const owner = 'user:reg-lead';
    await setGrants(f.db, owner, [
      ...businessGrants(model),
      { resource: 'RegressionOps', permission: 'view_definition' },
      { resource: 'RegressionOps', permission: 'edit_definition' },
      { resource: 'RegressionOps', permission: 'manage_definition' },
      { resource: resource('RegressionOps', 'datasource', 'ParcelFeed'), permission: 'ingest_source' },
    ]);
    const access = await Access.load(f.db, {
      owner,
      scopes: ['ontology:read', 'ontology:write', 'data:read', 'data:write'],
    });

    // Insert a saved workflow whose step invokes MarkParcelNote, referenced by UUID from an UnrelatedAudit rule
    const workflowId = randomUUID();
    const ruleId = randomUUID();
    await f.db.query(
      `INSERT INTO ${f.schema}.workflows (id, owner, ontology, name, body, revision)
       VALUES ($1,$2,$3,$4,$5,1)`,
      [
        workflowId,
        owner,
        'RegressionOps',
        'parcel-note-workflow',
        JSON.stringify({
          name: 'parcel-note-workflow',
          steps: [{ name: 'step1', action: 'MarkParcelNote', input: {} }],
        }),
      ],
    );
    await f.db.query(
      `INSERT INTO ${f.schema}.object_rules (id, owner, ontology, name, body, revision, enabled, scopes)
       VALUES ($1,$2,$3,$4,$5,1,true,$6)`,
      [
        ruleId,
        owner,
        'RegressionOps',
        'audit-calls-parcel-workflow',
        JSON.stringify({
          query: { type: 'UnrelatedAudit' },
          workflow: workflowId,
        }),
        JSON.stringify(['data:read', 'data:write']),
      ],
    );

    const opts = { allowedInputRoots: [allowedDir], snapshotStorageRoot: snapshotDir };
    const connections = new DataConnections(f.db, opts);
    const snapshots = new InputSnapshots(f.db, opts);
    const pipelines = new Pipelines(f.db, opts);
    const bundles = new CandidateBundles(f.db, opts);

    // 1. Impact analysis must resolve:
    //    - Shared Property derived expression (`Parcel.sharedMargin`) via resolvedDocument
    //    - Interface-aliased linked derived expression (`ManifestOrder.maxParcelEta` via `{ link: 'cargo', as: 'CargoCarrier' }`)
    //    - Saved workflow UUID referenced by an automation rule on an unrelated trigger type (`audit-calls-parcel-workflow`)
    const impact = await bundles.analyzeImpact(access, model, {
      changedProperties: [{ objectType: 'Parcel', property: 'etaHours' }],
    });
    assert.deepEqual(impact.affectedDerivedProperties, [
      { objectType: 'ManifestOrder', property: 'maxParcelEta' },
      { objectType: 'Parcel', property: 'sharedMargin' },
    ]);
    assert.deepEqual(impact.affectedActions, ['MarkParcelNote']);
    assert.deepEqual(impact.affectedAutomationRules, [
      { id: ruleId, name: 'audit-calls-parcel-workflow', enabled: true },
    ]);

    // 2. Absent vs explicit null in compareSampleBuilds
    writeFileSync(join(allowedDir, 'parcels.csv'), 'id,etaHours,slaHours,flag\nP-1,10,48,CLEAR\n');
    await connections.register(access, model, {
      name: 'parcel-csv',
      kind: 'file_csv',
      datasource: 'ParcelFeed',
      config: { path: 'parcels.csv' },
    });
    const snap = await snapshots.capture(access, model, {
      connectionName: 'parcel-csv',
      observedAt: '2026-11-30T04:00:00Z',
    });

    // Baseline leaves `note` ABSENT; candidate sets `note` explicitly to `null`
    const pipeAbsent = await pipelines.register(access, model, {
      name: 'parcel-pipe',
      version: '1.0.0',
      targetDatasource: 'ParcelFeed',
      definition: {
        primaryInput: 'src',
        inputs: [{ alias: 'src', connectionName: 'parcel-csv' }],
        steps: [
          {
            id: 'nums',
            kind: 'normalize',
            rules: [
              { field: 'etaHours', parseNumber: true },
              { field: 'slaHours', parseNumber: true },
            ],
          },
        ],
      },
    });
    const pipeExplicitNull = await pipelines.register(access, model, {
      name: 'parcel-pipe',
      version: '2.0.0',
      targetDatasource: 'ParcelFeed',
      definition: {
        primaryInput: 'src',
        inputs: [{ alias: 'src', connectionName: 'parcel-csv' }],
        steps: [
          {
            id: 'nums-and-null',
            kind: 'normalize',
            rules: [
              { field: 'etaHours', parseNumber: true },
              { field: 'slaHours', parseNumber: true },
              { field: 'flag', targetField: 'note', mapValues: { CLEAR: null } },
            ],
          },
        ],
      },
    });

    const nullDiff = await bundles.compareSampleBuilds(access, model, model, {
      baselinePipelineId: pipeAbsent.id,
      candidatePipelineId: pipeExplicitNull.id,
      inputSnapshots: { src: snap.id },
    });
    assert.equal(nullDiff.totalChangedCount, 1, 'Absent -> explicit null must be detected as a change');
    assert.deepEqual(nullDiff.changed[0]!.changedFields, ['note']);
    assert.equal(Object.hasOwn(nullDiff.changed[0]!.before, 'note'), false);
    assert.equal(Object.hasOwn(nullDiff.changed[0]!.after, 'note'), true);
    assert.equal(nullDiff.changed[0]!.after.note, null);

    // 3. Pre-policy static_check attestation cannot satisfy a later human_signoff policy binding (evaluator_mismatch)
    const preparedV2 = await meta.prepare({ ...regDoc, version: '2.0.0' }, regBindings, f.publisher);
    const bundlePre = await bundles.create(access, preparedV2, {
      name: 'pre-policy-bundle',
      ontologyRelease: preparedV2.release,
      agentConfigDigest: sha256Hex('reg-agent-v1'),
    });
    // Record static_check BEFORE setting policy
    await bundles.recordEvaluation(access, preparedV2, {
      bundleDigest: bundlePre.bundleDigest,
      policy: 'semantic_signoff',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'pre-existing', passed: true }],
    });
    // Now bind semantic_signoff to human_signoff
    await bundles.setPolicy(access, model, {
      requiredPolicies: [{ policy: 'semantic_signoff', evaluatorKind: 'human_signoff' }],
    });
    const mismatchGate = await bundles.evaluateGate(access, preparedV2, bundlePre.bundleDigest);
    assert.equal(mismatchGate.passed, false);
    assert.equal(mismatchGate.policies[0]!.status, 'evaluator_mismatch');
    await assert.rejects(
      () => meta.activate(preparedV2.release, regBindings, f.publisher),
      /semantic_signoff:evaluator_mismatch/,
    );

    // 4. Transactional lock: concurrent supersede() cannot be revived by recordEvaluation()
    const [evalOutcome, supersedeOutcome] = await Promise.allSettled([
      bundles.recordEvaluation(access, preparedV2, {
        bundleDigest: bundlePre.bundleDigest,
        policy: 'semantic_signoff',
        evaluatorKind: 'human_signoff',
        passed: true,
        checks: [{ name: 'concurrent-signoff', passed: true }],
      }),
      bundles.supersede(access, preparedV2, bundlePre.bundleDigest),
    ]);
    assert.equal(supersedeOutcome.status, 'fulfilled');
    const finalBundle = await bundles.get(access, preparedV2, bundlePre.bundleDigest);
    if (evalOutcome.status === 'rejected') {
      assert.match(String(evalOutcome.reason), /superseded/);
    }
    assert.equal(finalBundle.state, 'superseded', 'Superseded bundle must never be revived to approved/evaluated/draft');

    // 5. P1-03: Unified effective policy set (additive-only evaluateGate, explicit non-credential simulateGate,
    //    and matching effectivePolicyDigest across evaluateGate & activation).
    const preparedV3 = await meta.prepare({ ...regDoc, version: '3.0.0' }, regBindings, f.publisher);
    const bundleV3 = await bundles.create(access, preparedV3, {
      name: 'effective-policy-v3',
      ontologyRelease: preparedV3.release,
      agentConfigDigest: sha256Hex('reg-agent-v3'),
    });
    await bundles.setPolicy(access, model, {
      requiredPolicies: [{ policy: 'platform_mandatory', evaluatorKind: 'static_check' }],
    });
    // Record ONLY the additional caller policy, NOT the platform mandatory policy.
    await bundles.recordEvaluation(access, preparedV3, {
      bundleDigest: bundleV3.bundleDigest,
      policy: 'release_extra',
      evaluatorKind: 'human_signoff',
      passed: true,
      checks: [{ name: 'extra-ok', passed: true }],
    });
    // Passing additional requiredPolicies MUST NOT drop platform_mandatory!
    const additiveGateBefore = await bundles.evaluateGate(access, preparedV3, bundleV3.bundleDigest, ['release_extra']);
    assert.equal(additiveGateBefore.passed, false, 'evaluateGate must union caller policies with configured platform policies');
    assert.match(additiveGateBefore.effectivePolicyDigest, /^[0-9a-f]{64}$/);
    assert.deepEqual(
      additiveGateBefore.effectivePolicies.map(p => p.policy).sort(),
      ['platform_mandatory', 'release_extra'],
    );
    assert.equal(
      additiveGateBefore.policies.find(p => p.policy === 'platform_mandatory')?.status,
      'missing',
    );
    assert.equal(
      additiveGateBefore.policies.find(p => p.policy === 'release_extra')?.status,
      'passed',
    );
    // simulateGate evaluates alternate policy set explicitly as non-credential simulation.
    const simGate = await bundles.simulateGate(access, preparedV3, bundleV3.bundleDigest, ['release_extra']);
    assert.equal(simGate.simulation, true);
    assert.equal(simGate.releaseCredentialEligible, false);
    assert.equal(simGate.passed, true);
    assert.equal(Object.hasOwn(simGate, 'evolve_provenance'), false);
    assert.notEqual(simGate.simulatedPolicyDigest, simGate.effectivePolicyDigest);
    // Once platform_mandatory passes, evaluateGate passes with the exact same effectivePolicyDigest and activation succeeds.
    await bundles.recordEvaluation(access, preparedV3, {
      bundleDigest: bundleV3.bundleDigest,
      policy: 'platform_mandatory',
      evaluatorKind: 'static_check',
      passed: true,
      checks: [{ name: 'platform-ok', passed: true }],
    });
    const additiveGateAfter = await bundles.evaluateGate(access, preparedV3, bundleV3.bundleDigest, ['release_extra']);
    assert.equal(additiveGateAfter.passed, true);
    assert.equal(additiveGateAfter.effectivePolicyDigest, additiveGateBefore.effectivePolicyDigest);
    // Activation with an unsatisfied additionalRequiredPolicies fails closed even though DB policy passed!
    await assert.rejects(
      () => meta.activate(preparedV3.release, regBindings, f.publisher, undefined, {
        expectedBundleDigest: bundleV3.bundleDigest,
        additionalRequiredPolicies: ['missing_extra_policy'],
      }),
      /missing_extra_policy:missing/,
    );
    // Activation with matching additionalRequiredPolicies succeeds!
    await meta.activate(preparedV3.release, regBindings, f.publisher, undefined, {
      expectedBundleDigest: bundleV3.bundleDigest,
      additionalRequiredPolicies: ['release_extra'],
    });
  } finally {
    rmSync(rootDir, { recursive: true, force: true });
    await f.close();
  }
});
