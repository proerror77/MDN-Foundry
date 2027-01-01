import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { geopointFormat, geotemporalSeriesRefJsonSchema } from '../packages/ontology/geospatial.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { timeSeriesRefJsonSchema } from '../packages/ontology/time-series.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import {
  aggregateWithKernel,
  evaluateWithKernel,
  followWithKernel,
  KernelClient,
  queryWithKernel,
} from '../packages/runtime/kernel/client.js';
import { compileSet } from '../packages/runtime/kernel/plan.js';
import { ontologyValues } from '../packages/runtime/kernel/routing.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ObjectSets, type SetExpression } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { querySchema } from '../packages/runtime/query-contract.js';
import { scopedViewTables } from '../packages/runtime/scoped-view-tables.js';
import { Organizations, orgScopeOwner, SHARED_PUBLIC_SCOPE } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { processLogTables } from '../packages/runtime/process-logs.js';
import { Scenarios } from '../packages/runtime/scenarios.js';
import { objectPolicySchema } from '../packages/runtime/security.js';
import { TimeSeriesSync } from '../packages/runtime/time-series-sync.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

const classificationSchema = {
  type: 'object',
  properties: {
    sensitivity: { type: 'string', enum: ['PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'] },
    compartments: { type: 'array', items: { type: 'string' } },
  },
  required: ['sensitivity'],
};

const suiteDocument: OntologyDocument = new Ontology({
  id: 'ZeroRttHotpathSuite',
  version: '1',
  interfaceTypes: [
    scenarioInterface,
    {
      apiName: 'Inspectable',
      description: 'Interface view with optional classified field',
      properties: {
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        eventAt: { description: 'ISO timestamp', schema: { type: 'string' }, required: false },
        secretBadge: {
          description: 'Classified interface property',
          schema: { type: 'string' },
          required: false,
          classification: { sensitivity: 'CONFIDENTIAL', compartments: ['SEC'] },
        },
      },
      optionalProperties: ['eventAt', 'secretBadge'],
      links: {},
      actions: {},
    },
  ],
  dataSources: [],
  functionTypes: [],
  objectTypes: [
    {
      apiName: 'TelemetryNode',
      displayName: 'Telemetry Node',
      description: 'Object covering hydrated properties, security policies, derived links, ISO timestamps, and time-series',
      primaryKey: 'id',
      titleProperty: 'title',
      classificationProperty: 'cls',
      interfaces: {
        Inspectable: {
          properties: { title: 'title', eventAt: 'eventAt', secretBadge: 'classifiedTag' },
          links: {},
          actions: {},
        },
      },
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        eventAt: { description: 'ISO-8601 event timestamp', schema: { type: 'string' }, required: false },
        department: { description: 'Department', schema: { type: 'string' }, required: false },
        score: { description: 'Score', schema: { type: 'integer' }, required: false },
        ratio: { description: 'Ratio', schema: { type: 'number' }, required: false },
        active: { description: 'Active', schema: { type: 'boolean' }, required: false },
        markings: { description: 'Row markings', schema: { type: 'array', items: { type: 'string' } }, required: false },
        secretNote: { description: 'Property-security guarded field', schema: { type: 'string' }, required: false },
        guardedNote: { description: 'Cell-policy guarded field', schema: { type: 'string' }, required: false },
        classifiedTag: {
          description: 'Classified stored field',
          schema: { type: 'string' },
          required: false,
          classification: { sensitivity: 'CONFIDENTIAL', compartments: ['SEC'] },
        },
        cls: { description: 'Dynamic row classification', schema: classificationSchema, required: false },
        location: {
          description: 'Geopoint coordinate',
          schema: {
            type: 'object',
            format: geopointFormat,
            properties: {
              lat: { type: 'number' },
              lng: { type: 'number' },
              crs: { type: 'string', enum: ['WGS84', 'GCJ-02'] },
            },
            required: ['lat', 'lng', 'crs'],
          },
          required: false,
        },
        metricsSeries: { description: 'Time series ref', schema: timeSeriesRefJsonSchema, required: false },
        trackSeries: { description: 'Geotemporal series ref', schema: geotemporalSeriesRefJsonSchema, required: false },
        sensorCount: {
          description: 'Derived linked sensor count',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'linked', path: [{ link: 'sensors' }], aggregate: 'count' },
        },
        totalWeight: {
          description: 'Derived linked weight sum',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'linked', path: [{ link: 'sensors' }], property: 'weight', aggregate: 'sum' },
        },
        doubleScore: {
          description: 'Derived arithmetic score',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'multiply', left: { op: 'property', property: 'score' }, right: { op: 'literal', value: 2 } },
        },
      },
    },
    {
      apiName: 'Sensor',
      displayName: 'Sensor',
      description: 'Linked child sensor',
      primaryKey: 'id',
      titleProperty: 'name',
      interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
        weight: { description: 'Weight', schema: { type: 'integer' }, required: false },
      },
    },
    {
      apiName: 'HierarchyItem',
      displayName: 'Hierarchy Item',
      description: 'Self-referential item with chained derived cell policy',
      primaryKey: 'id',
      titleProperty: 'name',
      interfaces: {},
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
        department: { description: 'Department', schema: { type: 'string' }, required: true },
        secretBudget: { description: 'Cell-policy guarded integer', schema: { type: 'integer' }, required: false },
        localBudget: {
          description: 'Chained local derived over cell-policy field',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'add', left: { op: 'property', property: 'secretBudget' }, right: { op: 'literal', value: 0 } },
        },
        parentBudget: {
          description: 'Self-linked derived over chained derived field',
          schema: { type: 'integer' },
          required: false,
          derived: { op: 'linked', path: [{ link: 'parent' }], property: 'localBudget', aggregate: 'select' },
        },
      },
    },
    scenarioObjectType,
  ],
  linkTypes: [
    {
      apiName: 'NodeSensors',
      description: 'Sensors attached to a telemetry node',
      from: { type: 'TelemetryNode', name: 'sensors', cardinality: 'many' },
      to: { type: 'Sensor', name: 'nodes', cardinality: 'many' },
    },
    {
      apiName: 'HierarchyParent',
      description: 'Self-referential parent link',
      from: { type: 'HierarchyItem', name: 'parent', cardinality: 'one' },
      to: { type: 'HierarchyItem', name: 'children', cardinality: 'many' },
    },
  ],
  actionTypes: [
    ...scenarioReviewDefinitions,
    {
      apiName: 'CreateSensor',
      description: 'Declarative sensor creation action',
      parameters: {
        type: 'object',
        properties: { id: { type: 'string' }, name: { type: 'string' }, weight: { type: 'integer' } },
        required: ['id', 'name', 'weight'],
        additionalProperties: false,
      },
      objectParameters: {},
      submissionCriteria: [],
      rules: [
        {
          op: 'createObject',
          object: { type: 'Sensor', id: { parameter: 'id' } },
          properties: {
            id: { parameter: 'id' },
            name: { parameter: 'name' },
            weight: { parameter: 'weight' },
          },
        },
      ],
      result: { type: 'Sensor', id: { parameter: 'id' } },
    },
    {
      apiName: 'UpdateSensorWeight',
      description: 'Hot-edit single editObject action',
      parameters: {
        type: 'object',
        properties: {
          sensor: {
            type: 'object',
            properties: { type: { type: 'string' }, id: { type: 'string' } },
            required: ['type', 'id'],
            additionalProperties: false,
          },
          revision: { type: 'integer' },
          weight: { type: 'integer' },
        },
        required: ['sensor', 'revision', 'weight'],
        additionalProperties: false,
      },
      objectParameters: { sensor: 'Sensor' },
      submissionCriteria: [],
      rules: [
        {
          op: 'editObject',
          object: { parameter: 'sensor' },
          expectedRevision: { parameter: 'revision' },
          properties: { weight: { parameter: 'weight' } },
        },
      ],
      result: { type: 'Sensor', id: { parameter: 'sensor', path: ['id'] } },
    },
  ],
}).document;

async function setupSuiteFixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_zrtt_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
    }
  };
  try {
    await db.initialize();
    const metadata = new Metadata(db, suiteDocument.id);
    const runtime = assembleRuntime(db, new Ontology(suiteDocument).resolvedDocument.functionTypes, new Map(), new Map());
    await setGrants(db, 'zrtt-publisher', [{ resource: suiteDocument.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'zrtt-publisher', scopes: [] });
    const model = await metadata.publish(suiteDocument, runtime, publisher);
    const grantUser = async (owner: string, extraGrants: Parameters<typeof setGrants>[2] = []) => {
      await setGrants(db, owner, [...businessGrants(model), ...extraGrants]);
      const principal = { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
      return { principal, loadAccess: () => Access.load(db, principal, undefined, [suiteDocument.id]) };
    };
    return { url, schema, db, metadata, runtime, model, grantUser, close };
  } catch (error) {
    await close();
    throw error;
  }
}

test('Kernel serves hydrated pages, ordered queries, follows, and aggregations with 0 PG round-trips, instant pg_notify catch-up, and strict shadow/security parity', async t => {
  const kernelBin = resolveKernelBinary();
  if (!kernelBin) {
    t.skip('eigos-kernel binary is not built');
    return;
  }
  const f = await setupSuiteFixture();
  let kernel: KernelClient | undefined;
  let writerDb: Database | undefined;
  const prevStrict = process.env.EIGOS_KERNEL_SHADOW_STRICT;
  process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
  try {
    const owner = 'alice-zrtt';
    const secretRes = `${f.model.document.id}/property/TelemetryNode/secretNote`;
    const grantsWithoutSecret = businessGrants(f.model).filter(g => g.resource !== secretRes);
    const fullPrincipal = { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
    // Seed all rows (including denied-marking & inactive rows) before tightening property/row/cell policies.
    // Grant 'SEC' compartment marking before seeding so unified CBAC allows writing the compartmented TelemetryNode row.
    await setGrants(f.db, owner, businessGrants(f.model));
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'SEC') ON CONFLICT DO NOTHING`,
      [owner],
    );
    const seedAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const seedGraph = new Objects(f.db, f.model, seedAccess);

    await seedGraph.createBatch([
      { ref: { type: 'Sensor', id: 's-1' }, properties: { id: 's-1', name: 'Sensor 1', weight: 15 } },
      { ref: { type: 'Sensor', id: 's-2' }, properties: { id: 's-2', name: 'Sensor 2', weight: 25 } },
      {
        ref: { type: 'TelemetryNode', id: 'n-1' },
        properties: {
          id: 'n-1',
          title: 'Node Alpha',
          eventAt: '2026-03-10T08:00:00.000Z',
          department: 'ops',
          score: 20,
          ratio: 1.5,
          active: true,
          markings: ['MK-A'],
          secretNote: 'must-be-masked',
          guardedNote: 'visible-to-ops',
          classifiedTag: 'CONF-TAG-1',
          cls: { sensitivity: 'INTERNAL', compartments: ['SEC'] },
        },
      },
      {
        ref: { type: 'TelemetryNode', id: 'n-2' },
        properties: {
          id: 'n-2',
          title: 'Node Beta',
          eventAt: '2026-06-20T14:30:00.000Z',
          department: 'finance',
          score: 50,
          ratio: 2.5,
          active: true,
          markings: ['MK-A'],
          secretNote: 'also-masked',
          guardedNote: 'hidden-from-ops-cell-policy',
        },
      },
      {
        // Denied by markings ('MK-SECRET' not held by alice)
        ref: { type: 'TelemetryNode', id: 'n-denied-marking' },
        properties: {
          id: 'n-denied-marking',
          title: 'Denied Marking',
          eventAt: '2026-06-21T00:00:00.000Z',
          department: 'ops',
          score: 99,
          active: true,
          markings: ['MK-SECRET'],
        },
      },
    ]);
    await seedGraph.createBatch([
      { ref: { type: 'HierarchyItem', id: 'h-parent' }, properties: { id: 'h-parent', name: 'Finance Root', department: 'finance', secretBudget: 900 } },
      { ref: { type: 'HierarchyItem', id: 'h-child' }, properties: { id: 'h-child', name: 'Ops Child', department: 'ops', secretBudget: 300 } },
    ]);
    await seedGraph.linkBatch([
      { type: 'NodeSensors', from: { type: 'TelemetryNode', id: 'n-1' }, to: { type: 'Sensor', id: 's-1' } },
      { type: 'NodeSensors', from: { type: 'TelemetryNode', id: 'n-1' }, to: { type: 'Sensor', id: 's-2' } },
      { type: 'NodeSensors', from: { type: 'TelemetryNode', id: 'n-2' }, to: { type: 'Sensor', id: 's-2' } },
      { type: 'HierarchyParent', from: { type: 'HierarchyItem', id: 'h-child' }, to: { type: 'HierarchyItem', id: 'h-parent' } },
    ]);

    // Install property security, group/marking memberships, and row/cell object policy, then revoke secretNote.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.property_security(ontology, type, property) VALUES ($1, 'TelemetryNode', 'secretNote')`,
      [f.model.document.id],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'MK-A'), ($1, 'marking', 'SEC'), ($1, 'group', 'ops') ON CONFLICT DO NOTHING`,
      [owner],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'TelemetryNode', $2)`,
      [
        f.model.document.id,
        objectPolicySchema.parse({
          read: { all: [{ op: 'equals', property: 'active', value: true }] },
          markingsProperty: 'markings',
          properties: {
            guardedNote: { all: [{ op: 'equals', property: 'department', value: 'ops' }] },
          },
        }),
      ],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'HierarchyItem', $2)`,
      [
        f.model.document.id,
        objectPolicySchema.parse({
          properties: {
            secretBudget: { all: [{ op: 'equals', property: 'department', value: 'ops' }] },
          },
        }),
      ],
    );
    await setGrants(f.db, owner, grantsWithoutSecret);

    // Start kernel with 60s poll interval so ONLY pg_notify ('eigos_change_commits') can wake funnel immediately!
    kernel = await KernelClient.start(kernelBin, { EIGOS_KERNEL_POLL_MS: '60000' });
    await kernel.load(f.db, f.model, f.url);
    const health = await kernel.health();
    assert.equal(health.protocol, 4);
    assert.equal(health.hydrate, true);

    const refSets = new ObjectSets(f.db, 10_000, { mode: 'off', registry: { kernelFor: async () => undefined } });
    const shadowSets = new ObjectSets(f.db, 10_000, { mode: 'shadow', registry: { kernelFor: async () => kernel } });

    const setExpr: SetExpression = { op: 'query', query: { type: 'TelemetryNode' } };

    // Warm Access snapshot cache + Database commit watermark listener once.
    const warmAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const warmRes = await evaluateWithKernel(kernel, f.model, warmAccess, new Objects(f.db, f.model, warmAccess), {
      set: setExpr,
      limit: 10,
    });
    assert(warmRes);
    assert.equal(warmRes.total, 2);

    // 1. Steady-state Zero-PG-RTT proof: evaluateWithKernel, queryWithKernel, followWithKernel, and aggregateWithKernel
    //    execute ZERO PostgreSQL statements once Access and commit watermarks are warm!
    const qInput = querySchema.parse({
      type: 'TelemetryNode',
      orderBy: [{ property: 'totalWeight', direction: 'desc' }],
      limit: 10,
    });
    const steadyAccess1 = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const steadyAccess2 = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const steadyAccess3 = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const steadyAccess4 = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);

    const pgStatements = await f.db.measureQueries(async count => {
      const pageRes = await evaluateWithKernel(kernel!, f.model, steadyAccess1, new Objects(f.db, f.model, steadyAccess1), {
        set: setExpr,
        limit: 10,
      });
      assert(pageRes);
      assert.equal(pageRes.items.length, 2);

      const queryRes = await queryWithKernel(kernel!, f.model, steadyAccess2, new Objects(f.db, f.model, steadyAccess2), {
        query: qInput,
        offset: 0,
      });
      assert(queryRes);
      assert.deepEqual(queryRes.items.map(i => i.ref.id), ['n-1', 'n-2']);

      const travRes = await evaluateWithKernel(kernel!, f.model, steadyAccess3, new Objects(f.db, f.model, steadyAccess3), {
        set: { op: 'traverse', set: { op: 'refs', objects: [{ type: 'TelemetryNode', id: 'n-1' }] }, path: [{ link: 'sensors' }] },
        limit: 10,
      });
      assert(travRes);
      assert.deepEqual(travRes.items.map(i => i.ref.id), ['s-1', 's-2']);

      const aggRes = await aggregateWithKernel(kernel!, f.model, steadyAccess4, new Objects(f.db, f.model, steadyAccess4), {
        set: setExpr,
        groupBy: ['department'],
        metrics: { n: { op: 'count' }, sumScore: { op: 'sum', property: 'score' } },
      });
      assert(aggRes);
      assert.equal(aggRes.count, 2);

      return count();
    });
    assert.equal(pgStatements, 0, `Expected 0 PostgreSQL statements on steady-state Kernel queries, got ${pgStatements}`);

    // Also verify followWithKernel hydrates target Sensor objects directly from Kernel without PG target readBatch or unchangedSince!
    const followAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const followRes = await followWithKernel(kernel, f.model, followAccess, new Objects(f.db, f.model, followAccess), {
      ref: { type: 'TelemetryNode', id: 'n-1' },
      link: 'sensors',
      view: 'TelemetryNode',
      maximum: 10,
    });
    assert(followRes);
    assert.deepEqual(followRes.map(i => i.ref.id), ['s-1', 's-2']);
    assert.deepEqual(followRes.map(i => i.properties.weight), [15, 25]);

    // 2. Verify exact property/cell masking, derived values, classification egress, and shadow-strict parity!
    for (const sensitivity of ['INTERNAL', 'CONFIDENTIAL'] as const) {
      const clearance = { sensitivity, compartments: ['SEC', 'MK-A'] };
      const kAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
      const rAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
      const kGraph = new Objects(f.db, f.model, kAccess);
      type EvalPage = Awaited<ReturnType<typeof evaluateWithKernel>>;
      type RefPage = Awaited<ReturnType<ObjectSets['evaluate']>>;
      const kOp = (): Promise<EvalPage> =>
        evaluateWithKernel(kernel!, f.model, kAccess, kGraph, { set: setExpr, view: 'Inspectable', limit: 10 });
      const rOp = (): Promise<RefPage> =>
        refSets.evaluate(rAccess, f.model, { set: setExpr, view: 'Inspectable', limit: 10 });
      const kEgress: Awaited<ReturnType<typeof kAccess.measureEgress<EvalPage>>> = await kAccess.measureEgress(kOp, clearance);
      const rEgress: Awaited<ReturnType<typeof rAccess.measureEgress<RefPage>>> = await rAccess.measureEgress(rOp, clearance);
      if (!kEgress.result) throw new Error('Expected kernel egress result');
      assert.deepEqual(kEgress.result.items, rEgress.result.items);
      assert.deepEqual(kEgress.classification, rEgress.classification);
    }

    const checkAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const hydratedPage = await evaluateWithKernel(kernel, f.model, checkAccess, new Objects(f.db, f.model, checkAccess), {
      set: setExpr,
      limit: 10,
    });
    const refPage = await refSets.evaluate(await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]), f.model, {
      set: setExpr,
      limit: 10,
    });
    assert(hydratedPage);
    assert.deepEqual(ontologyValues(hydratedPage.items), ontologyValues(refPage.items));
    const n1 = hydratedPage.items.find(i => i.ref.id === 'n-1')!;
    const n2 = hydratedPage.items.find(i => i.ref.id === 'n-2')!;
    assert.equal(n1.properties.secretNote, null, 'Property-security denied field must be masked to null');
    assert.equal(n1.properties.guardedNote, 'visible-to-ops', 'Permitted cell-policy field must be visible');
    assert.equal(n2.properties.guardedNote, null, 'Denied cell-policy field must be masked to null');
    assert.equal(n1.properties.sensorCount, 2);
    assert.equal(n1.properties.totalWeight, 40);
    assert.equal(n1.properties.doubleScore, 40);

    // Self-referential link (`HierarchyItem -> parent HierarchyItem`) + chained derived (`parentBudget -> localBudget -> secretBudget`)
    // must detect the linked cell policy (`crossedLink = true`) and match strict shadow/reference parity!
    const hierSet: SetExpression = { op: 'query', query: { type: 'HierarchyItem' } };
    const hierShadow = await shadowSets.evaluate(await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]), f.model, {
      set: hierSet,
      limit: 10,
    });
    const hierAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const hierKern = await evaluateWithKernel(kernel, f.model, hierAccess, new Objects(f.db, f.model, hierAccess), {
      set: hierSet,
      limit: 10,
    });
    assert(hierKern);
    assert.deepEqual(ontologyValues(hierKern.items), ontologyValues(hierShadow.items));
    const childRow = hierKern.items.find(i => i.ref.id === 'h-child')!;
    assert.equal(childRow.properties.localBudget, 300);
    assert.equal(childRow.properties.parentBudget, null, 'Self-linked finance parent secretBudget must be masked across chained derived');

    // 3. Cross-process pg_notify watermark freshness barrier + autonomous Funnel wake-up (with 60,000ms poll interval!):
    //    (a) Commit an edit from `writerDb` and IMMEDIATELY call `evaluateWithKernel` on `f.db` BEFORE any polling loop —
    //        `syncCommitListener()` deterministically drains the notification so `versionOf` sees the new commit at once!
    writerDb = new Database(f.url, f.schema, f.db.runtimeId);
    const writerAccess = await Access.load(writerDb, fullPrincipal, undefined, [f.model.document.id]);
    const writerGraph = new Objects(writerDb, f.model, writerAccess);
    await writerGraph.edit({ type: 'TelemetryNode', id: 'n-2' }, 1, { score: 85, title: 'Node Beta v2' });

    const immAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const immediatePage = await evaluateWithKernel(
      kernel,
      f.model,
      immAccess,
      new Objects(f.db, f.model, immAccess),
      { set: { op: 'query', query: { type: 'TelemetryNode', where: { id: 'n-2' } } }, limit: 5 },
    );
    assert(immediatePage);
    assert.equal(immediatePage.items[0]!.revision, 2, 'Immediate post-commit evaluateWithKernel must never see stale watermark');
    assert.equal(immediatePage.items[0]!.properties.score, 85);
    assert.equal(immediatePage.items[0]!.properties.doubleScore, 170);

    //    (b) Commit a second edit from `writerDb` and verify `funnel.rs` autonomously advances via `LISTEN eigos_change_commits`
    //        without any `/query` call despite the 60,000ms poll interval!
    const baselinePos = (await kernel.positions())[owner] ?? 0;
    const notifyStarted = performance.now();
    await writerGraph.edit({ type: 'TelemetryNode', id: 'n-2' }, 2, { score: 95, title: 'Node Beta v3' });
    let funnelPos = baselinePos;
    while (performance.now() - notifyStarted < 3000) {
      const pos = await kernel.positions();
      funnelPos = pos[owner] ?? 0;
      if (funnelPos > baselinePos) break;
      await delay(15);
    }
    const notifyElapsedMs = performance.now() - notifyStarted;
    assert(funnelPos > baselinePos, `Expected funnel to advance via pg_notify without polling, got ${funnelPos} <= ${baselinePos}`);
    assert(notifyElapsedMs < 2500, `Expected sub-second pg_notify funnel wake-up despite 60s poll_ms, took ${notifyElapsedMs}ms`);

    await shadowSets.evaluate(await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]), f.model, {
      set: setExpr,
      limit: 10,
    });
    const postNotifyPage = await evaluateWithKernel(
      kernel,
      f.model,
      await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]),
      new Objects(f.db, f.model, await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id])),
      { set: { op: 'query', query: { type: 'TelemetryNode', where: { id: 'n-2' } } }, limit: 5 },
    );
    assert(postNotifyPage);
    assert.equal(postNotifyPage.items[0]!.revision, 3);
    assert.equal(postNotifyPage.items[0]!.properties.score, 95);
    assert.equal(postNotifyPage.items[0]!.properties.doubleScore, 190);

    // 4. Scenario staged edit also hydrates revision & properties accurately through Kernel Snapshot + Overlay!
    const scenarios = new Scenarios(f.db);
    const scnAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const scn = await scenarios.create(scnAccess, f.model, { requestId: 'scn-hyd-1', name: 'Hydrated Scenario', kind: 'persisted' });
    const scnModel = f.model.scoped(scn.id, undefined);
    const scnGraph = new Objects(f.db, scnModel, scnAccess);
    await scnGraph.edit({ type: 'TelemetryNode', id: 'n-2' }, 3, { score: 200, title: 'Scenario Staged Beta' });

    const scnReadAccess = await Access.load(f.db, fullPrincipal, undefined, [f.model.document.id]);
    const scnRes = await evaluateWithKernel(kernel, scnModel, scnReadAccess, new Objects(f.db, scnModel, scnReadAccess), {
      set: { op: 'query', query: { type: 'TelemetryNode', where: { id: 'n-2' } } },
      limit: 5,
    });
    assert(scnRes);
    assert.equal(scnRes.items[0]!.revision, 4);
    assert.equal(scnRes.items[0]!.properties.title, 'Scenario Staged Beta');
    assert.equal(scnRes.items[0]!.properties.doubleScore, 400);
  } finally {
    if (prevStrict === undefined) delete process.env.EIGOS_KERNEL_SHADOW_STRICT;
    else process.env.EIGOS_KERNEL_SHADOW_STRICT = prevStrict;
    await kernel?.stop();
    await writerDb?.close();
    await f.close();
  }
});

test('BMP U+0001..U+D7FF string & ISO-8601 timestamp ranges push down to DataFusion and binary time-series matches PostgreSQL across 2,000 points', async t => {
  const kernelBin = resolveKernelBinary();
  if (!kernelBin) {
    t.skip('eigos-kernel binary is not built');
    return;
  }
  const f = await setupSuiteFixture();
  let kernel: KernelClient | undefined;
  const prevStrict = process.env.EIGOS_KERNEL_SHADOW_STRICT;
  process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
  try {
    const user = await f.grantUser('range-owner', [
      { resource: `${f.model.document.id}/timeseries/temp-sync`, permission: 'ingest_source' },
      { resource: `${f.model.document.id}/timeseries/track-sync`, permission: 'ingest_source' },
    ]);
    const access = await user.loadAccess();
    const graph = new Objects(f.db, f.model, access);

    // Include ASCII ISO timestamps, CJK, PUA U+E000, and astral emoji U+1F680 in stored rows!
    await graph.createBatch([
      { ref: { type: 'TelemetryNode', id: 'ts-1' }, properties: { id: 'ts-1', title: ' early', eventAt: '2026-01-15T00:00:00.000Z', score: 1 } },
      { ref: { type: 'TelemetryNode', id: 'ts-2' }, properties: { id: 'ts-2', title: 'mid-1', eventAt: '2026-05-01T12:00:00.250Z', score: 2 } },
      { ref: { type: 'TelemetryNode', id: 'ts-3' }, properties: { id: 'ts-3', title: 'mid-2-中文', eventAt: '2026-08-19T23:59:59.999Z', score: 3 } },
      { ref: { type: 'TelemetryNode', id: 'ts-4' }, properties: { id: 'ts-4', title: '\u{e000}-pua', eventAt: '2026-12-31T00:00:00.000Z', score: 4 } },
      {
        ref: { type: 'TelemetryNode', id: 'ts-5' },
        properties: {
          id: 'ts-5',
          title: '\u{1f680}-rocket',
          eventAt: '\u{1f680}',
          score: 5,
          metricsSeries: { sync: 'temp-sync', seriesId: 'srv-2000', valueKind: 'numeric' },
          trackSeries: { sync: 'track-sync', seriesId: 'trk-2000', crs: 'WGS84' },
        },
      },
    ]);

    // 1. Verify compileSet pushes ISO-8601 and CJK string gt/gte/lt/lte bounds to DataFusion, while declining >= U+D800 bounds!
    const isoRangeSet: SetExpression = {
      op: 'query',
      query: {
        type: 'TelemetryNode',
        filter: {
          op: 'all',
          predicates: [
            { op: 'gte', property: 'eventAt', value: '2026-05-01T12:00:00.250Z' },
            { op: 'lt', property: 'eventAt', value: '2026-12-31T00:00:00.000Z' },
          ],
        },
      },
    };
    const planIso = await compileSet(f.model, await user.loadAccess(), graph, isoRangeSet, undefined, { protocol: 4 });
    assert(planIso, 'ISO-8601 timestamp range bounds must compile to DataFusion');

    const cjkRangeSet: SetExpression = {
      op: 'query',
      query: { type: 'TelemetryNode', filter: { op: 'gte', property: 'title', value: 'mid-2-中' } },
    };
    const planCjk = await compileSet(f.model, await user.loadAccess(), graph, cjkRangeSet, undefined, { protocol: 4 });
    assert(planCjk, 'CJK BMP U+0001..U+D7FF range bounds must compile to DataFusion');

    const emojiBoundSet: SetExpression = {
      op: 'query',
      query: { type: 'TelemetryNode', filter: { op: 'gt', property: 'title', value: '\u{1f600}' } },
    };
    const planEmoji = await compileSet(f.model, await user.loadAccess(), graph, emojiBoundSet, undefined, { protocol: 4 });
    assert.equal(planEmoji, undefined, 'Astral/surrogate bounds >= U+D800 must fall back to UTF-16 reference');

    kernel = await KernelClient.start(kernelBin, { EIGOS_KERNEL_POLL_MS: '60000' });
    await kernel.load(f.db, f.model, f.url);

    const shadowSets = new ObjectSets(f.db, 10_000, { mode: 'shadow', registry: { kernelFor: async () => kernel } });
    const routeSets = new ObjectSets(f.db, 10_000, { mode: 'route', registry: { kernelFor: async () => kernel } });

    for (const s of [isoRangeSet, cjkRangeSet, emojiBoundSet]) {
      const shadowRes = await shadowSets.evaluate(await user.loadAccess(), f.model, { set: s, limit: 20 });
      const routeRes = await routeSets.evaluate(await user.loadAccess(), f.model, { set: s, limit: 20 });
      assert.deepEqual(ontologyValues(routeRes.items), ontologyValues(shadowRes.items));
    }
    const isoEval = await evaluateWithKernel(kernel, f.model, await user.loadAccess(), graph, { set: isoRangeSet, limit: 20 });
    assert(isoEval);
    assert.deepEqual(isoEval.items.map(i => i.ref.id), ['ts-2', 'ts-3']);

    // 2. Binary Time-Series parity across 2,000 points (including timezone offsets, sub-ms inputs, windows, interpolation, spatial filter)
    const tsSync = new TimeSeriesSync(f.db);
    const baseMs = Date.parse('2026-07-01T00:00:00.000Z');
    const numericPoints = Array.from({ length: 2000 }, (_, i) => {
      const ms = baseMs + i * 15_000 + (i % 3 === 0 ? 5000 : 0); // deliberate gaps for interpolation
      const iso = i % 5 === 0
        ? new Date(ms + 8 * 3_600_000).toISOString().replace('Z', '+08:00')
        : new Date(ms).toISOString();
      return {
        ts: iso,
        value: (i % 17) * 1.25 - 3.5,
      };
    });
    await tsSync.ingest(await user.loadAccess(), f.model, {
      sync: 'temp-sync',
      seriesId: 'srv-2000',
      points: numericPoints,
    });

    const trackPoints = Array.from({ length: 500 }, (_, i) => {
      const ms = baseMs + i * 30_000;
      return {
        ts: new Date(ms).toISOString(),
        lat: 31.2 + (i % 20) * 0.001,
        lng: 121.4 + (i % 20) * 0.001,
        altitude: 100 + i,
        speed: 50,
        crs: 'WGS84' as const,
        value: 100 + i,
      };
    });
    await tsSync.ingest(await user.loadAccess(), f.model, {
      sync: 'track-sync',
      seriesId: 'trk-2000',
      points: trackPoints,
    });

    const nodeRef = { type: 'TelemetryNode', id: 'ts-5' };
    // Raw points parity
    const dfRaw = await tsSync.read(await user.loadAccess(), f.model, {
      object: nodeRef,
      property: 'metricsSeries',
      from: '2026-07-01T00:00:00.000Z',
      to: '2026-07-01T02:00:00.000Z',
      limit: 5000,
    }, kernel);
    const pgRaw = await tsSync.read(await user.loadAccess(), f.model, {
      object: nodeRef,
      property: 'metricsSeries',
      from: '2026-07-01T00:00:00.000Z',
      to: '2026-07-01T02:00:00.000Z',
      limit: 5000,
    });
    assert.equal(dfRaw.engine, 'datafusion');
    assert.equal(pgRaw.engine, 'postgres');
    assert.deepEqual(dfRaw.points, pgRaw.points);

    // Windowed + linear interpolation parity across all 2,000 numeric points
    const winQuery = {
      object: nodeRef,
      property: 'metricsSeries',
      from: '2026-07-01T00:00:00.000Z',
      to: '2026-07-01T08:30:00.000Z',
      limit: 5000,
      window: { kind: 'tumbling' as const, sizeMs: 60_000, aggregate: 'avg' as const },
      interpolation: 'linear' as const,
    };
    const dfWin = await tsSync.read(await user.loadAccess(), f.model, winQuery, kernel);
    const pgWin = await tsSync.read(await user.loadAccess(), f.model, winQuery);
    assert.equal(dfWin.engine, 'datafusion');
    assert.equal(pgWin.engine, 'postgres');
    assert.deepEqual(dfWin.buckets, pgWin.buckets);

    // Geotemporal spatialFilter parity
    const geoQuery = {
      object: nodeRef,
      property: 'trackSeries',
      from: '2026-07-01T00:00:00.000Z',
      to: '2026-07-01T05:00:00.000Z',
      limit: 5000,
      spatialFilter: { op: 'withinBBox' as const, crs: 'WGS84' as const, minLat: 31.2, minLng: 121.4, maxLat: 31.21, maxLng: 121.41 },
    };
    const dfGeo = await tsSync.read(await user.loadAccess(), f.model, geoQuery, kernel);
    const pgGeo = await tsSync.read(await user.loadAccess(), f.model, geoQuery);
    assert.equal(dfGeo.engine, 'datafusion');
    assert.equal(pgGeo.engine, 'postgres');
    assert.deepEqual(dfGeo.points, pgGeo.points);
  } finally {
    if (prevStrict === undefined) delete process.env.EIGOS_KERNEL_SHADOW_STRICT;
    else process.env.EIGOS_KERNEL_SHADOW_STRICT = prevStrict;
    await kernel?.stop();
    await f.close();
  }
});

test('rls_can_read_scope compiles as inlinable LANGUAGE sql STABLE into objects_pkey Index Cond while preserving strict owner/org/shared isolation and online install', async () => {
  const f = await setupSuiteFixture();
  const role = 'rls_inline_' + f.schema.replace(/[^a-z0-9]/g, '').slice(-12);
  let rlsDb: Database | undefined;
  try {
    const orgs = new Organizations(f.db);
    const admin = await f.grantUser('org-admin', [
      { resource: 'Eigos', permission: 'manage_definition' },
      { resource: f.model.document.id, permission: 'manage_definition' },
    ]);
    const alice = await f.grantUser('user-alice');
    const bob = await f.grantUser('user-bob');

    await orgs.create(await admin.loadAccess(), { id: 'alpha', displayName: 'Alpha Org' });
    await orgs.setMember(await admin.loadAccess(), { organizationId: 'alpha', memberOwner: 'user-alice', role: 'editor' });
    await orgs.create(await admin.loadAccess(), { id: 'beta', displayName: 'Beta Org' });
    await orgs.setMember(await admin.loadAccess(), { organizationId: 'beta', memberOwner: 'user-bob', role: 'editor' });
    await orgs.create(await admin.loadAccess(), { id: 'dormant', displayName: 'Dormant Org' });
    await orgs.setMember(await admin.loadAccess(), { organizationId: 'dormant', memberOwner: 'user-alice', role: 'viewer' });
    await orgs.setStatus(await admin.loadAccess(), { organizationId: 'dormant', status: 'suspended' });

    // Seed rows across private owners, active/other/suspended orgs, and shared:public
    await new Objects(f.db, f.model, await alice.loadAccess()).create(
      { type: 'Sensor', id: 'priv-alice' },
      { id: 'priv-alice', name: 'Alice Sensor', weight: 1 },
    );
    await new Objects(f.db, f.model, await bob.loadAccess()).create(
      { type: 'Sensor', id: 'priv-bob' },
      { id: 'priv-bob', name: 'Bob Sensor', weight: 2 },
    );
    await new Objects(f.db, f.model, (await alice.loadAccess()).forOrganization('alpha')).create(
      { type: 'Sensor', id: 'org-alpha-1' },
      { id: 'org-alpha-1', name: 'Alpha Sensor', weight: 3 },
    );
    await new Objects(f.db, f.model, (await bob.loadAccess()).forOrganization('beta')).create(
      { type: 'Sensor', id: 'org-beta-1' },
      { id: 'org-beta-1', name: 'Beta Sensor', weight: 4 },
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.objects(projection, owner, type, id, revision, properties)
       VALUES ($1, $2, 'Sensor', 'org-dormant-1', 1, '{"id":"org-dormant-1","name":"Dormant","weight":5}'::jsonb),
              ($1, $3, 'Sensor', 'shared-1', 1, '{"id":"shared-1","name":"Public Sensor","weight":6}'::jsonb)`,
      [f.model.projection, orgScopeOwner('dormant'), SHARED_PUBLIC_SCOPE],
    );

    await installOwnerIsolation(f.db);

    // 1. Verify pg_proc metadata: rls_can_read_scope MUST be LANGUAGE sql, STABLE ('s'), and NOT SECURITY DEFINER (prosecdef=false)
    const procRow = (
      await f.db.query<{ lanname: string; provolatile: string; prosecdef: boolean }>(
        `SELECT l.lanname, p.provolatile::text, p.prosecdef
           FROM pg_proc p
           JOIN pg_namespace n ON n.oid = p.pronamespace
           JOIN pg_language l ON l.oid = p.prolang
          WHERE n.nspname = $1 AND p.proname = 'rls_can_read_scope'`,
        [f.schema],
      )
    ).rows[0];
    assert.deepEqual(procRow, { lanname: 'sql', provolatile: 's', prosecdef: false });

    // Create non-superuser NOBYPASSRLS role (NOTE: do NOT even grant SELECT on organizations/organization_members if we want
    // to verify SECURITY DEFINER helper safety, then grant normal schema table privileges!)
    await f.db.query(`
      CREATE ROLE "${role}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${role}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${role}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${role}";
      REVOKE SELECT ON ${f.db.schema}.organizations, ${f.db.schema}.organization_members FROM "${role}";
    `);

    const rlsUrl = new URL(f.url);
    rlsUrl.username = role;
    rlsDb = new Database(rlsUrl.href, f.schema, f.db.runtimeId, undefined, true);
    await assertOwnerIsolation(rlsDb);

    // 2. Verify PostgreSQL planner evaluates rls_readable_scopes() once via InitPlan AND pushes owner = ANY($0) into objects_pkey Index Cond!
    const planText = await rlsDb.withOwner('user-alice', () =>
      rlsDb!.transaction(async client => {
        await rlsDb!.query('SET LOCAL enable_seqscan = off', [], client);
        const rows = (
          await rlsDb!.query<{ 'QUERY PLAN': string }>(
            `EXPLAIN (VERBOSE, COSTS OFF) SELECT id FROM ${rlsDb!.schema}.objects WHERE projection = $1 AND type = 'Sensor'`,
            [f.model.projection],
            client,
          )
        ).rows;
        return rows.map(r => r['QUERY PLAN']).join('\n');
      }),
    );
    assert(
      planText.includes('Index') && planText.includes('InitPlan') && planText.includes('rls_readable_scopes()'),
      `Expected RLS predicate to evaluate rls_readable_scopes() via InitPlan into index scan, got:\n${planText}`,
    );
    assert(
      !planText.includes('rls_can_read_scope'),
      `Expected rls_can_read_scope() wrapper to be absent from RLS policy plan, got:\n${planText}`,
    );

    // 2b. Verify forced Seq Scan on edit_history evaluates rls_readable_scopes() ONCE via InitPlan (loops=1), never per row!
    await f.db.query(
      `INSERT INTO ${f.db.schema}.edit_history(projection, owner, type, id, release, operation, actor, before_values, after_values)
       SELECT $1, $2, 'Sensor', 'noise-' || g, $3, 'update', 'user-alice', '{"weight":1}'::jsonb, '{"weight":2}'::jsonb
       FROM generate_series(1, 500) g`,
      [f.model.projection, orgScopeOwner('alpha'), f.model.release],
    );
    await f.db.query(`ANALYZE ${f.db.schema}.edit_history`);
    const seqPlan = await rlsDb.withOwner('user-alice', () =>
      rlsDb!.transaction(async client => {
        await rlsDb!.query('SET LOCAL enable_indexscan = off; SET LOCAL enable_bitmapscan = off', [], client);
        const rows = (
          await rlsDb!.query<{ 'QUERY PLAN': string }>(
            `EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) SELECT count(*) FROM ${rlsDb!.schema}.edit_history WHERE operation <> 'bitemporal_backfill'`,
            [],
            client,
          )
        ).rows;
        return rows.map(r => r['QUERY PLAN']).join('\n');
      }),
    );
    assert(
      seqPlan.includes('Seq Scan on') && seqPlan.includes('InitPlan') && seqPlan.includes('rls_readable_scopes()') && /Result \(actual .*loops=1\)/.test(seqPlan),
      `Expected Seq Scan RLS policy to run rls_readable_scopes() once via InitPlan (loops=1), got:\n${seqPlan}`,
    );

    // 3. Verify strict isolation: unset owner sees 0 rows; alice sees ONLY priv-alice, org-alpha-1, shared-1
    const rawUnscoped = await f.db.pool.connect();
    try {
      await rawUnscoped.query(`SET ROLE "${role}"; RESET eigos.owner`);
      const leakCheck = await rawUnscoped.query(`SELECT id FROM ${f.db.schema}.objects WHERE projection = $1`, [f.model.projection]);
      assert.equal(leakCheck.rowCount, 0, 'Unset eigos.owner must see zero rows including shared:public');
    } finally {
      await rawUnscoped.query('RESET ROLE').catch(() => {});
      rawUnscoped.release();
    }

    const aliceVisible = await rlsDb.withOwner('user-alice', () =>
      rlsDb!.transaction(async client => {
        const res = await rlsDb!.query<{ id: string }>(
          `SELECT id FROM ${rlsDb!.schema}.objects WHERE projection = $1 AND type = 'Sensor' ORDER BY id`,
          [f.model.projection],
          client,
        );
        return res.rows.map(r => r.id);
      }),
    );
    assert.deepEqual(aliceVisible, ['org-alpha-1', 'priv-alice', 'shared-1']);

    // Suspend org:alpha -> alice immediately loses org-alpha-1 visibility!
    await orgs.setStatus(await admin.loadAccess(), { organizationId: 'alpha', status: 'suspended' });
    const aliceAfterSuspend = await rlsDb.withOwner('user-alice', () =>
      rlsDb!.transaction(async client => {
        const res = await rlsDb!.query<{ id: string }>(
          `SELECT id FROM ${rlsDb!.schema}.objects WHERE projection = $1 AND type = 'Sensor' ORDER BY id`,
          [f.model.projection],
          client,
        );
        return res.rows.map(r => r.id);
      }),
    );
    assert.deepEqual(aliceAfterSuspend, ['priv-alice', 'shared-1']);

    // 4. Online installOwnerIsolation upgrades legacy rls_can_read_scope(owner) policies cleanly,
    //    and skips already-upgraded tables without blocking on active ROW EXCLUSIVE writer!
    await f.db.query(`
      DROP POLICY eigos_owner_isolation ON ${f.db.schema}.objects;
      CREATE POLICY eigos_owner_isolation ON ${f.db.schema}.objects AS RESTRICTIVE
        USING (${f.db.schema}.rls_can_read_scope(owner))
        WITH CHECK (${f.db.schema}.rls_can_write_projection_scope(owner, projection));
    `);
    const upgradedOnline = await installOwnerIsolation(f.db, { mode: 'online', lockTimeoutMs: 500, maxLockAttempts: 2 });
    assert.deepEqual(upgradedOnline.updatedTables, ['objects']);

    const writer = await f.db.pool.connect();
    try {
      await writer.query('BEGIN');
      await writer.query(
        `INSERT INTO ${f.db.schema}.objects(projection, owner, type, id, revision, properties)
         VALUES ($1, 'user-alice', 'Sensor', 'lock-probe', 1, '{"id":"lock-probe","name":"P","weight":1}'::jsonb)`,
        [f.model.projection],
      );
      const online = await installOwnerIsolation(f.db, { mode: 'online', lockTimeoutMs: 250, maxLockAttempts: 2 });
      assert.deepEqual(online.updatedTables, []);
      await writer.query('ROLLBACK');
    } finally {
      writer.release();
    }
  } finally {
    await rlsDb?.close();
    await f.db.query(`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`).catch(() => {});
    await f.close();
  }
});

test('ProcessLog queries push down target objectType into edit_history_process_cursor index and evaluate RLS once via InitPlan', async () => {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_plog_' + randomUUID().replaceAll('-', '');
  const role = 'rls_plog_' + schema.slice(-12);
  const db = new Database(url, schema);
  let rlsDb: Database | undefined;
  try {
    await db.initialize();
    const doc: OntologyDocument = {
      id: 'ProcessLogPerfSuite',
      version: '1',
      interfaceTypes: [],
      dataSources: [],
      functionTypes: [],
      objectTypes: [
        {
          apiName: 'Study',
          displayName: 'Study',
          description: 'Tracked state machine object',
          primaryKey: 'id',
          titleProperty: 'name',
          interfaces: {},
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
            state: { description: 'State', schema: { type: 'string', enum: ['Draft', 'Active', 'Concluded'] }, required: true },
          },
        },
        {
          apiName: 'TelemetryTick',
          displayName: 'Telemetry Tick',
          description: 'High-volume unrelated object type',
          primaryKey: 'id',
          titleProperty: 'id',
          interfaces: {},
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            value: { description: 'Value', schema: { type: 'number' }, required: true },
          },
        },
      ],
      linkTypes: [],
      actionTypes: [],
    };
    addProcessLogs(doc, [{ type: 'Study', property: 'state' }]);
    const modelDoc = new Ontology(doc).document;
    const metadata = new Metadata(db, modelDoc.id);
    const runtime = assembleRuntime(db, new Ontology(modelDoc).resolvedDocument.functionTypes, new Map(), new Map());
    await setGrants(db, 'plog-publisher', [{ resource: modelDoc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'plog-publisher', scopes: [] });
    const model = await metadata.publish(modelDoc, runtime, publisher);

    const orgs = new Organizations(db);
    await setGrants(db, 'plog-admin', [
      { resource: 'Eigos', permission: 'manage_definition' },
      { resource: modelDoc.id, permission: 'manage_definition' },
    ]);
    const adminAccess = await Access.load(db, { owner: 'plog-admin', scopes: [] }, undefined, [modelDoc.id]);
    await orgs.create(adminAccess, { id: 'team', displayName: 'Team Org' });
    await orgs.setMember(adminAccess, { organizationId: 'team', memberOwner: 'alice', role: 'editor' });
    await setGrants(db, 'alice', businessGrants(model));
    await setGrants(db, 'bob', businessGrants(model));

    const aliceOrgAccess = (await Access.load(db, { owner: 'alice', scopes: ['ontology:read', 'ontology:write'] }, undefined, [modelDoc.id])).forOrganization('team');
    const bobAccess = await Access.load(db, { owner: 'bob', scopes: ['ontology:read', 'ontology:write'] }, undefined, [modelDoc.id]);
    const aliceOrgObjects = new Objects(db, model, aliceOrgAccess);
    await aliceOrgObjects.create({ type: 'Study', id: 'study-1' }, { id: 'study-1', name: 'Study 1', state: 'Draft' });
    await aliceOrgObjects.edit({ type: 'Study', id: 'study-1' }, 1, { state: 'Active' });
    await aliceOrgObjects.edit({ type: 'Study', id: 'study-1' }, 2, { state: 'Concluded' });
    await new Objects(db, model, bobAccess).create({ type: 'Study', id: 'bob-study' }, { id: 'bob-study', name: 'Bob Study', state: 'Draft' });

    // Seed 5,000 unrelated TelemetryTick edits so an unindexed ProcessLog scan would Seq Scan the table
    await db.query(
      `INSERT INTO ${db.schema}.edit_history(projection, owner, type, id, release, operation, actor, before_values, after_values)
       SELECT $1, $2, 'TelemetryTick', 'tick-' || g, $3, 'update', 'alice', '{"value":0}'::jsonb, jsonb_build_object('value', g)
       FROM generate_series(1, 5000) g`,
      [model.projection, orgScopeOwner('team'), model.release],
    );
    await db.query(`ANALYZE ${db.schema}.edit_history`);

    await installOwnerIsolation(db);
    await db.query(`
      CREATE ROLE "${role}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${db.schema} TO "${role}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${db.schema} TO "${role}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${db.schema} TO "${role}";
      REVOKE SELECT ON ${db.schema}.organizations, ${db.schema}.organization_members FROM "${role}";
    `);

    const rlsUrl = new URL(url);
    rlsUrl.username = role;
    rlsDb = new Database(rlsUrl.href, schema, db.runtimeId, undefined, true);
    await assertOwnerIsolation(rlsDb);

    // 1. Live Objects.query returns exact StudyStateLog transitions for alice (excluding bob's private Study!)
    const aliceRlsAccess = await Access.load(db, { owner: 'alice', scopes: ['ontology:read'] }, undefined, [modelDoc.id]);
    const stateLogs = await rlsDb.withOwner('alice', () =>
      new Objects(rlsDb!, model, aliceRlsAccess).query({ type: 'StudyStateLog', limit: 20 }),
    );
    assert.deepEqual(
      stateLogs.items.map(item => [item.properties.processId, item.properties.oldState ?? null, item.properties.newState]),
      [
        ['study-1', null, 'Draft'],
        ['study-1', 'Draft', 'Active'],
        ['study-1', 'Active', 'Concluded'],
      ],
    );

    // 2. EXPLAIN (ANALYZE, VERBOSE) proves both multiScopeProcessLogTables and processLogTables use
    //    edit_history_process_cursor with type = ANY('{Study}') and single-shot InitPlan RLS!
    const multiValues: unknown[] = [];
    const multiView = scopedViewTables(rlsDb, model, 'alice', aliceRlsAccess.readableScopes, multiValues, ['StudyStateLog']);
    const multiPlan = await rlsDb.withOwner('alice', () =>
      rlsDb!.transaction(async client => {
        const rows = (
          await rlsDb!.query<{ 'QUERY PLAN': string }>(
            `EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ${multiView.prefix}SELECT id FROM process_log_rows`,
            multiValues,
            client,
          )
        ).rows;
        return rows.map(r => r['QUERY PLAN']).join('\n');
      }),
    );
    assert(
      multiPlan.includes('edit_history_process_cursor') && !multiPlan.includes('Seq Scan on ' + schema + '.edit_history'),
      `Expected multiScopeProcessLogTables to index-scan edit_history_process_cursor, got:\n${multiPlan}`,
    );
    assert(
      multiPlan.includes('InitPlan') && multiPlan.includes('rls_readable_scopes()') && /Result \(actual .*loops=1\)/.test(multiPlan),
      `Expected multiScopeProcessLogTables to evaluate RLS via InitPlan once, got:\n${multiPlan}`,
    );

    const singleValues: unknown[] = [];
    const singleView = processLogTables(
      rlsDb,
      model,
      orgScopeOwner('team'),
      singleValues,
      { prefix: '', objects: `${rlsDb.schema}.objects`, links: `${rlsDb.schema}.links` },
      ['StudyStateLog'],
    );
    const singlePlan = await rlsDb.withOwner('alice', () =>
      rlsDb!.transaction(async client => {
        const rows = (
          await rlsDb!.query<{ 'QUERY PLAN': string }>(
            `EXPLAIN (ANALYZE, VERBOSE, COSTS OFF) ${singleView.prefix}SELECT id FROM process_log_rows`,
            singleValues,
            client,
          )
        ).rows;
        return rows.map(r => r['QUERY PLAN']).join('\n');
      }),
    );
    assert(
      singlePlan.includes('edit_history_process_cursor') && !singlePlan.includes('Seq Scan on ' + schema + '.edit_history'),
      `Expected processLogTables to index-scan edit_history_process_cursor, got:\n${singlePlan}`,
    );
    assert(
      singlePlan.includes('InitPlan') && singlePlan.includes('rls_readable_scopes()') && /Result \(actual .*loops=1\)/.test(singlePlan),
      `Expected processLogTables to evaluate RLS via InitPlan once, got:\n${singlePlan}`,
    );
  } finally {
    await rlsDb?.close();
    await db.query(`DROP OWNED BY "${role}"; DROP ROLE IF EXISTS "${role}"`).catch(() => {});
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close();
  }
});

test('Database.readQuery singleflights concurrent strong-consistency WAL LSN probes and Actions coalesce pre-write & undo SQL', async () => {
  const f = await setupSuiteFixture();
  const replicaDb = new Database(f.url, f.schema, f.db.runtimeId, f.url, false, undefined, 'strong');
  try {
    const user = await f.grantUser('oltp-owner');
    const access = await user.loadAccess();
    const graph = new Objects(f.db, f.model, access);
    await graph.create({ type: 'Sensor', id: 'seed-s1' }, { id: 'seed-s1', name: 'Seed 1', weight: 10 });

    // 1. Warm storage_identity on replicaDb once, then fire 24 concurrent strong-consistency readQuery calls!
    await replicaDb.readQuery(`SELECT id FROM ${replicaDb.schema}.objects WHERE projection = $1`, [f.model.projection]);

    let primaryLsnProbes = 0;
    const origPoolQuery = replicaDb.pool.query.bind(replicaDb.pool);
    (replicaDb.pool as unknown as { query: (...args: unknown[]) => Promise<unknown> }).query = async (...args: unknown[]) => {
      const sql = typeof args[0] === 'string' ? args[0] : (args[0] as { text?: string })?.text ?? '';
      if (sql.includes('pg_current_wal_lsn')) {
        primaryLsnProbes++;
        await delay(15);
      }
      return (origPoolQuery as (...a: unknown[]) => Promise<unknown>)(...args);
    };

    const concurrentResults = await Promise.all(
      Array.from({ length: 24 }, () =>
        replicaDb.readQuery<{ id: string }>(
          `SELECT id FROM ${replicaDb.schema}.objects WHERE projection = $1 AND type = 'Sensor'`,
          [f.model.projection],
        ),
      ),
    );
    assert.equal(concurrentResults.length, 24);
    for (const r of concurrentResults) assert.deepEqual(r.rows.map(row => row.id), ['seed-s1']);
    assert.equal(primaryLsnProbes, 1, `Expected 24 concurrent strong reads to share 1 primary LSN probe, got ${primaryLsnProbes}`);

    // Subsequent sequential strong reads still issue fresh probes (linearizability preserved)
    await replicaDb.readQuery(`SELECT id FROM ${replicaDb.schema}.objects WHERE projection = $1`, [f.model.projection]);
    await replicaDb.readQuery(`SELECT id FROM ${replicaDb.schema}.objects WHERE projection = $1`, [f.model.projection]);
    assert.equal(primaryLsnProbes, 3);

    // Post-invocation LSN barrier: a reader B arriving AFTER reader A's primary LSN probe is already in flight on the wire
    // must NOT reuse A's pre-invocation LSN — it must start a subsequent wave after A finishes!
    let inFlightBarrierHit = false;
    let releaseProbeA!: () => void;
    const probeAGate = new Promise<void>(resolve => { releaseProbeA = resolve; });
    let notifyProbeADispatched!: () => void;
    const probeADispatched = new Promise<void>(resolve => { notifyProbeADispatched = resolve; });
    let barrierProbes = 0;
    (replicaDb.pool as unknown as { query: (...args: unknown[]) => Promise<unknown> }).query = async (...args: unknown[]) => {
      const sql = typeof args[0] === 'string' ? args[0] : (args[0] as { text?: string })?.text ?? '';
      if (sql.includes('pg_current_wal_lsn')) {
        barrierProbes++;
        if (barrierProbes === 1) {
          notifyProbeADispatched();
          await probeAGate;
        } else {
          inFlightBarrierHit = true;
        }
      }
      return (origPoolQuery as (...a: unknown[]) => Promise<unknown>)(...args);
    };
    const readAPromise = replicaDb.readQuery<{ id: string }>(
      `SELECT id FROM ${replicaDb.schema}.objects WHERE projection = $1 AND type = 'Sensor'`,
      [f.model.projection],
    );
    await probeADispatched;
    // Write a new Sensor row AFTER A's LSN probe was dispatched, then start reader B while A's probe is still blocked!
    await graph.create({ type: 'Sensor', id: 'seed-s2' }, { id: 'seed-s2', name: 'Seed 2', weight: 20 });
    const readBPromise = replicaDb.readQuery<{ id: string }>(
      `SELECT id FROM ${replicaDb.schema}.objects WHERE projection = $1 AND id = 'seed-s2'`,
      [f.model.projection],
    );
    releaseProbeA();
    const [, readBRes] = await Promise.all([readAPromise, readBPromise]);
    assert.equal(barrierProbes, 2, 'Reader B arriving while A is in flight must trigger a post-invocation second LSN wave');
    assert.equal(inFlightBarrierHit, true);
    assert.deepEqual(readBRes.rows.map(r => r.id), ['seed-s2']);

    // 2. Actions SQL coalescing: applyBatch (4 items -> 1 unnest request lock query), hotEdits editObject, validate, and undo!
    const actions = f.runtime.actions;
    const captured: string[] = [];
    const origDbQuery = f.db.query.bind(f.db);
    f.db.query = (async (text: string, values?: unknown[], client?: unknown) => {
      captured.push(text);
      return origDbQuery(text, values, client as never);
    }) as typeof f.db.query;

    try {
      // Warm access snapshot cache first
      const actAccess = await user.loadAccess();
      await actions.validate(actAccess, f.model, {
        action: 'CreateSensor',
        input: { id: 'val-probe', name: 'Probe', weight: 1 },
      });

      captured.length = 0;
      const batchRes = await actions.applyBatch(await user.loadAccess(), f.model, {
        actions: [
          { requestId: 'b-req-1', action: 'CreateSensor', input: { id: 'bs-1', name: 'BS1', weight: 10 } },
          { requestId: 'b-req-2', action: 'CreateSensor', input: { id: 'bs-2', name: 'BS2', weight: 20 } },
          { requestId: 'b-req-3', action: 'CreateSensor', input: { id: 'bs-3', name: 'BS3', weight: 30 } },
          { requestId: 'b-req-4', action: 'CreateSensor', input: { id: 'bs-4', name: 'BS4', weight: 40 } },
        ],
      });
      assert.equal(batchRes.items.length, 4);
      const batchRequestLockQueries = captured.filter(
        s => s.includes('pg_advisory_xact_lock(hashtextextended(key,0)) FROM unnest'),
      );
      assert.equal(batchRequestLockQueries.length, 1, 'applyBatch must acquire all sorted request locks in 1 unnest RTT');

      // Single uncontended apply coalesces pre-write security_epoch + active_release into 1 statement, and concurrent
      // hot-edit group on bs-2 checks ontology.release only ONCE (via lockWrites) and coalesces security_epoch + saved!
      const hotAcc1 = await user.loadAccess();
      const hotAcc2 = await user.loadAccess();
      captured.length = 0;
      const [h1, h2] = await Promise.all([
        actions.apply(hotAcc1, f.model, 'UpdateSensorWeight', { sensor: { type: 'Sensor', id: 'bs-2' }, revision: 1, weight: 21 }, 'hot-batch-1'),
        actions.apply(hotAcc2, f.model, 'UpdateSensorWeight', { sensor: { type: 'Sensor', id: 'bs-2' }, revision: 2, weight: 22 }, 'hot-batch-2'),
      ]);
      assert.deepEqual(h1, { type: 'Sensor', id: 'bs-2' });
      assert.deepEqual(h2, { type: 'Sensor', id: 'bs-2' });
      const ontologySelectsInHotBatch = captured.filter(s => /^SELECT release FROM .*\.ontology WHERE id=\$1$/.test(s.trim()));
      assert.equal(ontologySelectsInHotBatch.length, 1, 'Concurrent hot-edit batch must check ontology.release once via lockWrites');
      assert.equal(
        captured.filter(s => s.includes('AS security_epoch') && s.includes('AS saved')).length,
        1,
        'Concurrent hot-edit batch must coalesce security_epoch and saved action receipts into 1 query',
      );

      const singleAcc = await user.loadAccess();
      captured.length = 0;
      const editRef = await actions.apply(
        singleAcc,
        f.model,
        'UpdateSensorWeight',
        { sensor: { type: 'Sensor', id: 'bs-1' }, revision: 1, weight: 99 },
        'hot-edit-req-1',
      );
      assert.deepEqual(editRef, { type: 'Sensor', id: 'bs-1' });
      assert.equal(
        captured.filter(s => s.includes('AS security_epoch') && s.includes('AS active_release')).length,
        1,
        'Single action apply must coalesce pre-write security_epoch and ontology active_release into 1 query',
      );

      // Duplicate requestId returns prior result and rejects mismatched input
      const dupRef = await actions.apply(
        await user.loadAccess(),
        f.model,
        'UpdateSensorWeight',
        { sensor: { type: 'Sensor', id: 'bs-1' }, revision: 1, weight: 99 },
        'hot-edit-req-1',
      );
      assert.deepEqual(dupRef, { type: 'Sensor', id: 'bs-1' });
      await assert.rejects(
        actions.apply(
          await user.loadAccess(),
          f.model,
          'UpdateSensorWeight',
          { sensor: { type: 'Sensor', id: 'bs-1' }, revision: 1, weight: 123 },
          'hot-edit-req-1',
        ),
        /different action input/,
      );

      // Undo coalesces pre-check and 3-table receipt write CTE while restoring revision & weight cleanly!
      captured.length = 0;
      const undone = await actions.undo(await user.loadAccess(), f.model, 'hot-edit-req-1', 'undo-hot-edit-1');
      assert.equal(undone.originalRequestId, 'hot-edit-req-1');
      assert.equal(
        captured.filter(s => s.includes('WITH ins_action AS')).length,
        1,
        'Undo must write actions + action_undo_requests + action_changes in 1 coalesced CTE',
      );
      const restoredSensor = await new Objects(f.db, f.model, await user.loadAccess()).read({ type: 'Sensor', id: 'bs-1' });
      assert.equal(restoredSensor.properties.weight, 10);

      // Idempotent repeat of undo with same requestId returns cached result; different originalRequestId throws Conflict
      const undoneAgain = await actions.undo(await user.loadAccess(), f.model, 'hot-edit-req-1', 'undo-hot-edit-1');
      assert.deepEqual(undoneAgain, undone);
      await assert.rejects(
        actions.undo(await user.loadAccess(), f.model, 'b-req-1', 'undo-hot-edit-1'),
        /Undo request ID has different input/,
      );
    } finally {
      f.db.query = origDbQuery;
    }
  } finally {
    await replicaDb.close();
    await f.close();
  }
});
