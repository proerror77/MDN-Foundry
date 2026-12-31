import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { generateOntologyModulePair } from '../packages/sdk/generate.js';
import { TypedOntologyClient } from '../packages/sdk/typed-client.js';

const publisher: Principal = {
  owner: 'user:publisher-153',
  scopes: ['ontology:read', 'ontology:write', 'ontology:publish', 'ontology:admin'],
};
const operator: Principal = {
  owner: 'user:operator-153',
  scopes: ['ontology:read', 'ontology:write'],
};

function buildEnterpriseOntologyDoc(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'PalantirParity153',
    version: '1.0.0',
    interfaceTypes: [
      {
        apiName: 'ApprovableWorkItem',
        description: 'Polymorphic work item supporting unified review, department routing, and approval',
        properties: {
          title: { description: 'Display title', schema: { type: 'string' }, required: true },
          amount: { description: 'Monetary amount', schema: { type: 'number' }, required: true },
          reviewStatus: { description: 'Review state', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {
          department: { target: 'Department', cardinality: 'one', required: false },
        },
        actions: {
          approveWorkItem: {
            parameters: {
              type: 'object',
              properties: {
                item: {
                  type: 'object',
                  properties: { type: { type: 'string' }, id: { type: 'string' } },
                  required: ['type', 'id'],
                  additionalProperties: false,
                },
                approvedAmount: { type: 'number' },
                reviewerNote: { type: 'string' },
              },
              required: ['item', 'approvedAmount', 'reviewerNote'],
              additionalProperties: false,
            },
            objectParameters: { item: 'ApprovableWorkItem' },
            required: true,
          },
        },
      },
    ],
    objectTypes: [
      {
        apiName: 'Department',
        displayName: 'Department',
        description: 'Budget-owning business department with cross-link derived spend and remaining budget',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Department ID', schema: { type: 'string' }, required: true },
          code: { description: 'Short code', schema: { type: 'string' }, required: true },
          name: { description: 'Department name', schema: { type: 'string' }, required: true },
          region: { description: 'Operating region', schema: { type: 'string' }, required: true },
          totalBudget: { description: 'Annual total budget', schema: { type: 'number' }, required: true },
          poApprovedSpend: {
            description: 'Total approved spend across linked PurchaseOrders',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'purchaseOrders' }],
              aggregate: 'sum',
              property: 'approvedAmount',
            },
          },
          poCount: {
            description: 'Count of linked PurchaseOrders',
            schema: { type: 'integer' },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'purchaseOrders' }],
              aggregate: 'count',
            },
          },
          remainingBudget: {
            description: 'Remaining budget after subtracting linked PurchaseOrder approved spend',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'subtract',
              left: { op: 'property', property: 'totalBudget' },
              right: { op: 'property', property: 'poApprovedSpend' },
            },
          },
        },
        interfaces: {},
      },
      {
        apiName: 'PurchaseOrder',
        displayName: 'Purchase Order',
        description: 'Capital or supplier purchase order',
        primaryKey: 'id',
        titleProperty: 'poTitle',
        properties: {
          id: { description: 'PO ID', schema: { type: 'string' }, required: true },
          poTitle: { description: 'PO Title', schema: { type: 'string' }, required: true },
          requestedAmount: { description: 'Requested amount', schema: { type: 'number' }, required: true },
          approvedAmount: { description: 'Approved amount', schema: { type: 'number' }, required: true },
          poState: {
            description: 'Tracked Machinery lifecycle state',
            schema: { type: 'string', enum: ['draft', 'pending', 'approved', 'rejected'] },
            required: true,
          },
          auditNote: { description: 'Approval note', schema: { type: 'string' }, required: false },
        },
        interfaces: {
          ApprovableWorkItem: {
            properties: {
              title: 'poTitle',
              amount: 'requestedAmount',
              reviewStatus: 'poState',
            },
            links: {
              department: 'poDepartment',
            },
            actions: {
              approveWorkItem: {
                action: 'ApprovePurchaseOrder',
                parameters: {
                  item: 'po',
                  approvedAmount: 'approvedAmount',
                  reviewerNote: 'auditNote',
                },
              },
            },
          },
        },
      },
      {
        apiName: 'ExpenseClaim',
        displayName: 'Expense Claim',
        description: 'Employee travel or operational reimbursement claim',
        primaryKey: 'id',
        titleProperty: 'claimSummary',
        properties: {
          id: { description: 'Claim ID', schema: { type: 'string' }, required: true },
          claimSummary: { description: 'Claim summary', schema: { type: 'string' }, required: true },
          claimTotal: { description: 'Claimed amount', schema: { type: 'number' }, required: true },
          settledTotal: { description: 'Settled amount', schema: { type: 'number' }, required: true },
          claimStatus: { description: 'Claim status', schema: { type: 'string' }, required: true },
          managerComment: { description: 'Manager approval comment', schema: { type: 'string' }, required: false },
        },
        interfaces: {
          ApprovableWorkItem: {
            properties: {
              title: 'claimSummary',
              amount: 'claimTotal',
              reviewStatus: 'claimStatus',
            },
            links: {
              department: 'claimDepartment',
            },
            actions: {
              approveWorkItem: {
                action: 'ApproveExpenseClaim',
                parameters: {
                  item: 'claim',
                  approvedAmount: 'settledTotal',
                  reviewerNote: 'managerComment',
                },
              },
            },
          },
        },
      },
      {
        apiName: 'Shipment',
        displayName: 'Shipment',
        description: 'Inbound logistics shipment fulfilling a PurchaseOrder',
        primaryKey: 'id',
        titleProperty: 'trackingCode',
        properties: {
          id: { description: 'Shipment ID', schema: { type: 'string' }, required: true },
          trackingCode: { description: 'Carrier tracking code', schema: { type: 'string' }, required: true },
          carrier: { description: 'Logistics carrier', schema: { type: 'string' }, required: true },
          status: { description: 'Transit status', schema: { type: 'string' }, required: true },
          packages: { description: 'Number of pallets/packages', schema: { type: 'integer' }, required: true },
        },
        interfaces: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'DepartmentPurchaseOrders',
        description: 'Department owns PurchaseOrders',
        from: { type: 'Department', name: 'purchaseOrders', cardinality: 'many' },
        to: { type: 'PurchaseOrder', name: 'poDepartment', cardinality: 'one' },
      },
      {
        apiName: 'DepartmentExpenseClaims',
        description: 'Department owns ExpenseClaims',
        from: { type: 'Department', name: 'expenseClaims', cardinality: 'many' },
        to: { type: 'ExpenseClaim', name: 'claimDepartment', cardinality: 'one' },
      },
      {
        apiName: 'PurchaseOrderShipments',
        description: 'PurchaseOrder fulfilled by Shipments',
        from: { type: 'PurchaseOrder', name: 'shipments', cardinality: 'many' },
        to: { type: 'Shipment', name: 'purchaseOrder', cardinality: 'one' },
      },
    ],
    functionTypes: [],
    actionTypes: [
      {
        apiName: 'ApprovePurchaseOrder',
        description: 'Approve a PurchaseOrder and set its approvedAmount',
        parameters: {
          type: 'object',
          properties: {
            po: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            expectedRevision: { type: 'integer' },
            approvedAmount: { type: 'number' },
            auditNote: { type: 'string' },
          },
          required: ['po', 'approvedAmount', 'auditNote'],
          additionalProperties: false,
        },
        objectParameters: { po: 'PurchaseOrder' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'po' },
            expectedRevision: { literal: 1 },
            properties: {
              poState: { literal: 'approved' },
              approvedAmount: { parameter: 'approvedAmount' },
              auditNote: { parameter: 'auditNote' },
            },
          },
        ],
        result: { type: 'PurchaseOrder', id: { parameter: 'po', path: ['id'] } },
      },
      {
        apiName: 'ApproveExpenseClaim',
        description: 'Approve an ExpenseClaim and set its settledTotal',
        parameters: {
          type: 'object',
          properties: {
            claim: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            settledTotal: { type: 'number' },
            managerComment: { type: 'string' },
          },
          required: ['claim', 'settledTotal', 'managerComment'],
          additionalProperties: false,
        },
        objectParameters: { claim: 'ExpenseClaim' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'claim' },
            expectedRevision: { literal: 1 },
            properties: {
              claimStatus: { literal: 'approved' },
              settledTotal: { parameter: 'settledTotal' },
              managerComment: { parameter: 'managerComment' },
            },
          },
        ],
        result: { type: 'ExpenseClaim', id: { parameter: 'claim', path: ['id'] } },
      },
      {
        apiName: 'ReassignPurchaseOrderDepartment',
        description: 'Move a PurchaseOrder from one Department to another',
        parameters: {
          type: 'object',
          properties: {
            po: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            oldDept: {
              type: 'object',
              properties: { type: { const: 'Department' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            newDept: {
              type: 'object',
              properties: { type: { const: 'Department' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
          },
          required: ['po', 'oldDept', 'newDept'],
          additionalProperties: false,
        },
        objectParameters: { po: 'PurchaseOrder', oldDept: 'Department', newDept: 'Department' },
        submissionCriteria: [],
        rules: [
          {
            op: 'removeLink',
            link: 'DepartmentPurchaseOrders',
            from: { type: 'Department', id: { parameter: 'oldDept', path: ['id'] } },
            to: { type: 'PurchaseOrder', id: { parameter: 'po', path: ['id'] } },
          },
          {
            op: 'addLink',
            link: 'DepartmentPurchaseOrders',
            from: { type: 'Department', id: { parameter: 'newDept', path: ['id'] } },
            to: { type: 'PurchaseOrder', id: { parameter: 'po', path: ['id'] } },
          },
        ],
        result: { type: 'PurchaseOrder', id: { parameter: 'po', path: ['id'] } },
      },
    ],
    dataSources: [],
  };

  // Attach Machinery state lifecycle model onto PurchaseOrder.poState
  addProcessLogs(doc, [{ type: 'PurchaseOrder', property: 'poState' }]);
  const poLogType = doc.objectTypes.find(t => t.apiName === 'PurchaseOrderPoStateLog')!;
  poLogType.machinery = {
    states: [
      { name: 'draft' },
      { name: 'pending' },
      { name: 'approved', terminal: true },
      { name: 'rejected', terminal: true },
    ],
    transitions: [
      { from: null, to: 'draft' },
      { from: null, to: 'pending' },
      { from: null, to: 'approved' },
      { from: 'draft', to: 'pending' },
      { from: 'pending', to: 'approved', action: 'ApprovePurchaseOrder' },
      { from: 'pending', to: 'rejected' },
    ],
  };
  return doc;
}

type ParityBindings = {
  objects: {
    Department: {
      id: string;
      code: string;
      name: string;
      region: string;
      totalBudget: number;
      poApprovedSpend?: number;
      poCount?: number;
      remainingBudget?: number;
    };
    PurchaseOrder: {
      id: string;
      poTitle: string;
      requestedAmount: number;
      approvedAmount: number;
      poState: 'draft' | 'pending' | 'approved' | 'rejected';
      auditNote?: string;
    };
    ExpenseClaim: {
      id: string;
      claimSummary: string;
      claimTotal: number;
      settledTotal: number;
      claimStatus: string;
      managerComment?: string;
    };
    Shipment: {
      id: string;
      trackingCode: string;
      carrier: string;
      status: string;
      packages: number;
    };
  };
  interfaces: {
    ApprovableWorkItem: {
      properties: { title: string; amount: number; reviewStatus: string };
      actions: {
        approveWorkItem: {
          item: { type: string; id: string };
          approvedAmount: number;
          reviewerNote: string;
        };
      };
      links: {
        department: { target: 'Department'; cardinality: 'one' };
      };
    };
  };
  implementors: {
    ApprovableWorkItem: 'PurchaseOrder' | 'ExpenseClaim';
  };
  links: {
    Department: {
      purchaseOrders: { link: 'DepartmentPurchaseOrders'; target: 'PurchaseOrder'; cardinality: 'many'; direction: 'forward' };
      expenseClaims: { link: 'DepartmentExpenseClaims'; target: 'ExpenseClaim'; cardinality: 'many'; direction: 'forward' };
    };
    PurchaseOrder: {
      poDepartment: { link: 'DepartmentPurchaseOrders'; target: 'Department'; cardinality: 'one'; direction: 'reverse' };
      shipments: { link: 'PurchaseOrderShipments'; target: 'Shipment'; cardinality: 'many'; direction: 'forward' };
    };
    ExpenseClaim: {
      claimDepartment: { link: 'DepartmentExpenseClaims'; target: 'Department'; cardinality: 'one'; direction: 'reverse' };
    };
    Shipment: {
      purchaseOrder: { link: 'PurchaseOrderShipments'; target: 'PurchaseOrder'; cardinality: 'one'; direction: 'reverse' };
    };
  };
  where: {
    Department: { id?: string | null; code?: string | null; name?: string | null; region?: string | null; totalBudget?: number | null };
    PurchaseOrder: { id?: string | null; poTitle?: string | null; requestedAmount?: number | null; approvedAmount?: number | null; poState?: string | null };
    ExpenseClaim: { id?: string | null; claimSummary?: string | null; claimTotal?: number | null; claimStatus?: string | null };
    Shipment: { id?: string | null; trackingCode?: string | null; carrier?: string | null; status?: string | null; packages?: number | null };
    ApprovableWorkItem: { title?: string | null; amount?: number | null; reviewStatus?: string | null };
  };
  actions: {
    ApprovePurchaseOrder: { po: { type: 'PurchaseOrder'; id: string }; approvedAmount: number; auditNote: string };
    ApproveExpenseClaim: { claim: { type: 'ExpenseClaim'; id: string }; settledTotal: number; managerComment: string };
    ReassignPurchaseOrderDepartment: {
      po: { type: 'PurchaseOrder'; id: string };
      oldDept: { type: 'Department'; id: string };
      newDept: { type: 'Department'; id: string };
    };
  };
  functions: Record<string, never>;
};

async function withServerFixture(fn: (ctx: {
  db: Database;
  sdk: OntologyClient;
  typed: TypedOntologyClient<ParityBindings, true>;
  generatedDir: string;
}) => Promise<void>) {
  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection, 'EIGOS_TEST_DATABASE_URL is required');
  const schema = 'eigos_153_' + randomUUID().replaceAll('-', '');
  const db = new Database(connection, schema);
  await initializeDatabase(db);
  const doc = buildEnterpriseOntologyDoc();
  const metadata = new Metadata(db, doc.id);
  const runtime = assembleRuntime(db, [], new Map(), new Map());
  await setGrants(db, publisher.owner, [{ resource: doc.id, permission: 'manage_definition' }]);
  const publisherAccess = await Access.load(db, publisher);
  const model = await metadata.publish(doc, runtime, publisherAccess);

  await setGrants(db, operator.owner, businessGrants(model));
  const access = await Access.load(db, operator);
  const graph = new Objects(db, model, access);

  // Seed Departments, PurchaseOrders, ExpenseClaims, Shipments & Links
  await graph.create(
    { type: 'Department', id: 'DEPT-ENG' },
    { id: 'DEPT-ENG', code: 'ENG', name: 'AI Platform Engineering', region: 'APAC', totalBudget: 200_000 },
  );
  await graph.create(
    { type: 'Department', id: 'DEPT-OPS' },
    { id: 'DEPT-OPS', code: 'OPS', name: 'Maritime Supply Operations', region: 'APAC', totalBudget: 120_000 },
  );
  await graph.create(
    { type: 'Department', id: 'DEPT-EU' },
    { id: 'DEPT-EU', code: 'EU', name: 'European Sales', region: 'EMEA', totalBudget: 80_000 },
  );

  await graph.create(
    { type: 'PurchaseOrder', id: 'PO-1' },
    { id: 'PO-1', poTitle: 'H200 GPU Rack', requestedAmount: 60_000, approvedAmount: 0, poState: 'pending' },
  );
  await graph.create(
    { type: 'PurchaseOrder', id: 'PO-2' },
    { id: 'PO-2', poTitle: 'NVMe Storage Array', requestedAmount: 40_000, approvedAmount: 40_000, poState: 'approved' },
  );
  await graph.create(
    { type: 'PurchaseOrder', id: 'PO-3' },
    { id: 'PO-3', poTitle: 'Container Telemetry Gateways', requestedAmount: 25_000, approvedAmount: 0, poState: 'pending' },
  );

  await graph.create(
    { type: 'ExpenseClaim', id: 'EXP-1' },
    { id: 'EXP-1', claimSummary: 'Customer FDE Onsite Deployment', claimTotal: 15_000, settledTotal: 0, claimStatus: 'pending' },
  );
  await graph.create(
    { type: 'ExpenseClaim', id: 'EXP-2' },
    { id: 'EXP-2', claimSummary: 'EMEA Trade Summit', claimTotal: 8_000, settledTotal: 0, claimStatus: 'pending' },
  );

  await graph.create(
    { type: 'Shipment', id: 'SHP-1' },
    { id: 'SHP-1', trackingCode: 'SF-9001', carrier: 'SF-Express', status: 'delayed', packages: 12 },
  );
  await graph.create(
    { type: 'Shipment', id: 'SHP-2' },
    { id: 'SHP-2', trackingCode: 'DHL-4020', carrier: 'DHL', status: 'in_transit', packages: 6 },
  );
  await graph.create(
    { type: 'Shipment', id: 'SHP-3' },
    { id: 'SHP-3', trackingCode: 'SF-9009', carrier: 'SF-Express', status: 'delayed', packages: 8 },
  );

  await graph.link({ type: 'DepartmentPurchaseOrders', from: { type: 'Department', id: 'DEPT-ENG' }, to: { type: 'PurchaseOrder', id: 'PO-1' } });
  await graph.link({ type: 'DepartmentPurchaseOrders', from: { type: 'Department', id: 'DEPT-ENG' }, to: { type: 'PurchaseOrder', id: 'PO-2' } });
  await graph.link({ type: 'DepartmentPurchaseOrders', from: { type: 'Department', id: 'DEPT-OPS' }, to: { type: 'PurchaseOrder', id: 'PO-3' } });
  await graph.link({ type: 'DepartmentExpenseClaims', from: { type: 'Department', id: 'DEPT-OPS' }, to: { type: 'ExpenseClaim', id: 'EXP-1' } });
  await graph.link({ type: 'DepartmentExpenseClaims', from: { type: 'Department', id: 'DEPT-EU' }, to: { type: 'ExpenseClaim', id: 'EXP-2' } });

  await graph.link({ type: 'PurchaseOrderShipments', from: { type: 'PurchaseOrder', id: 'PO-1' }, to: { type: 'Shipment', id: 'SHP-1' } });
  await graph.link({ type: 'PurchaseOrderShipments', from: { type: 'PurchaseOrder', id: 'PO-2' }, to: { type: 'Shipment', id: 'SHP-2' } });
  await graph.link({ type: 'PurchaseOrderShipments', from: { type: 'PurchaseOrder', id: 'PO-3' }, to: { type: 'Shipment', id: 'SHP-3' } });

  const token = 'parity-153-token-'.repeat(3);
  const config = readConfig({
    DATABASE_URL: connection,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: token,
  });
  const host = createHostApp(
    config,
    db,
    { ...runtime, projectTaskResult: r => r },
    'PalantirParity153',
    async () => operator,
    undefined,
    { warmKernel: false, licenseGate: false },
  );
  const generatedDir = await mkdtemp(join(tmpdir(), 'foundry-osdk-153-'));
  const server = host.app.listen(0, '127.0.0.1');

  try {
    if (!server.listening) await once(server, 'listening');
    const port = (server.address() as AddressInfo).port;
    const sdk = new OntologyClient({
      baseUrl: `http://127.0.0.1:${port}`,
      token,
      ontology: 'PalantirParity153',
    });
    const pair = generateOntologyModulePair(await sdk.describe());
    await writeFile(join(generatedDir, 'bindings.js'), pair.js, 'utf8');
    await writeFile(join(generatedDir, 'bindings.d.ts'), pair.dts, 'utf8');
    const generatedMod = await import(join(generatedDir, 'bindings.js')) as {
      linkTargets: Record<string, Record<string, string>>;
    };
    assert.equal(generatedMod.linkTargets.ApprovableWorkItem?.department, 'Department');
    assert.match(pair.dts, /implementors:\s*\{[\s\S]*"ApprovableWorkItem": "ExpenseClaim" \| "PurchaseOrder";/);

    const typed = new TypedOntologyClient<ParityBindings>(sdk, generatedMod);
    await fn({ db, sdk, typed, generatedDir });
  } finally {
    await host.closeSubscriptions?.();
    server.closeAllConnections();
    await new Promise<void>(resolve => server.close(() => resolve()));
    await rm(generatedDir, { recursive: true, force: true }).catch(() => {});
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close().catch(() => {});
  }
}

test('153.1: OSDK TypedObjectSet multi-hop pivotTo/searchAround, post-pivot where(), set algebra (union/intersect/subtract), aggregate(), count(), and saved sets', async () => {
  await withServerFixture(async ({ typed }) => {
    // 2-hop chain with post-pivot filtering:
    // APAC Departments -> PurchaseOrders (requestedAmount >= 25000) -> Shipments (status === 'delayed')
    const delayedApacShipments = typed
      .objectSet('Department')
      .where({ region: 'APAC' })
      .pivotTo('purchaseOrders')
      .where({ requestedAmount: { $gte: 25_000 } })
      .searchAround('shipments')
      .where({ status: 'delayed' });

    const items = await delayedApacShipments.all();
    assert.deepEqual(
      items.map(s => s.ref.id).sort(),
      ['SHP-1', 'SHP-3'],
    );
    assert.equal(await delayedApacShipments.count(), 2);

    // Server-side grouped aggregation over composed multi-hop ObjectSet
    const agg = await delayedApacShipments.aggregate({
      groupBy: ['carrier'],
      metrics: {
        totalPackages: { op: 'sum', property: 'packages' },
        shipmentCount: { op: 'count' },
      },
    });
    assert.equal(agg.count, 2);
    assert.deepEqual(agg.items, [
      {
        group: { carrier: 'SF-Express' },
        metrics: { totalPackages: 20, shipmentCount: 2 },
      },
    ]);

    // Set algebra: (ENG shipments U OPS shipments) \ delayedApacShipments => ['SHP-2']
    const engShipments = typed.objectSet('Department').where({ code: 'ENG' }).pivotTo('purchaseOrders').pivotTo('shipments');
    const opsShipments = typed.objectSet('Department').where({ code: 'OPS' }).pivotTo('purchaseOrders').pivotTo('shipments');
    const inTransitOnly = engShipments.union(opsShipments).subtract(delayedApacShipments);
    const transitItems = await inTransitOnly.all();
    assert.deepEqual(transitItems.map(s => s.ref.id), ['SHP-2']);

    // Intersection with explicit ref set + persist dynamic Saved ObjectSet
    const candidateRefs = typed.objectSetFromRefs('Shipment', [
      { type: 'Shipment', id: 'SHP-1' },
      { type: 'Shipment', id: 'SHP-2' },
    ]);
    const intersected = delayedApacShipments.intersect(candidateRefs);
    const saved = await intersected.save({
      name: 'Critical Delayed GPU Shipments',
      requestId: 'save-delayed-153',
      mode: 'dynamic',
    });
    const reloaded = await typed.savedObjectSet('Shipment', saved.id).all();
    assert.deepEqual(reloaded.map(s => s.ref.id), ['SHP-1']);
  });
});

test('153.2: Interface Polymorphism — TypedInterfaceObjectSet cross-type filtering, polymorphic pivotTo across distinct concrete links, subject auto-binding & atomic batch execution', async () => {
  await withServerFixture(async ({ typed }) => {
    // 1. Cross-type Interface ObjectSet query (>= 10,000 pending items spans PurchaseOrder PO-1, PO-3 & ExpenseClaim EXP-1)
    const highValuePending = typed
      .interfaceSet('ApprovableWorkItem')
      .where({ reviewStatus: 'pending', amount: { $gte: 10_000 } });

    const pendingItems = await highValuePending.all();
    assert.deepEqual(
      pendingItems.map(o => `${o.ref.type}:${o.ref.id}`).sort(),
      ['ExpenseClaim:EXP-1', 'PurchaseOrder:PO-1', 'PurchaseOrder:PO-3'],
    );

    // 2. Polymorphic pivotTo('department'): traverses DepartmentPurchaseOrders for PurchaseOrder AND DepartmentExpenseClaims for ExpenseClaim!
    const owningDepts = await highValuePending.pivotTo('department').all();
    assert.deepEqual(
      owningDepts.map(d => d.properties.code).sort(),
      ['ENG', 'OPS'],
    );

    // 3. Single-object polymorphic Interface Action with automatic target inference from input.item (omitting target.object!)
    const singleRef = await typed.applyInterfaceAction(
      { type: 'ApprovableWorkItem', action: 'approveWorkItem' },
      {
        item: { type: 'ExpenseClaim', id: 'EXP-2' },
        approvedAmount: 8_000,
        reviewerNote: 'Inferred concrete ExpenseClaim target automatically',
      },
      'infer-target-exp-2',
    );
    assert.deepEqual(singleRef, { type: 'ExpenseClaim', id: 'EXP-2' });

    // 4. Atomic polymorphic batch execution across heterogeneous concrete types (PO-1, PO-3, EXP-1) in ONE call!
    // Notice `item` is omitted from parameters and auto-bound per concrete object!
    const batchOutcome = await highValuePending.applyAction(
      'approveWorkItem',
      {
        approvedAmount: 15_000,
        reviewerNote: 'Approved polymorphically via TypedInterfaceObjectSet',
      },
      'poly-set-approve-1',
    );
    assert.equal(batchOutcome.count, 3);
    assert.deepEqual(
      batchOutcome.items.map(i => `${i.target.type}:${i.target.id}->${i.resolvedAction}`).sort(),
      [
        'ExpenseClaim:EXP-1->ApproveExpenseClaim',
        'PurchaseOrder:PO-1->ApprovePurchaseOrder',
        'PurchaseOrder:PO-3->ApprovePurchaseOrder',
      ],
    );

    // Verify all 3 heterogeneous objects were updated atomically on live Ontology
    const remainingPending = await highValuePending.count();
    assert.equal(remainingPending, 0);
  });
});

test('153.3: Dynamic Layer — Scenario What-If staging, cross-link Derived Properties ripple Impact Diff, Machinery state transitions & 1-Scenario compareScenarios', async () => {
  await withServerFixture(async ({ sdk, typed }) => {
    // Baseline check:
    // DEPT-ENG: totalBudget=200k, linked PO-1 (approvedAmount=0, pending) + PO-2 (approvedAmount=40k, approved) => poApprovedSpend=40k, remainingBudget=160k, poCount=2
    // DEPT-OPS: totalBudget=120k, linked PO-3 (approvedAmount=0, pending) => poApprovedSpend=0, remainingBudget=120k, poCount=1
    const scen = await sdk.createScenario({
      requestId: 'create-q4-whatif-153',
      name: 'Q4 GPU & Storage Budget Reallocation',
    });

    // Stage 1: Polymorphically approve PO-1 ($60,000) INSIDE the Scenario (without touching live!)
    const stagedApprove = await typed
      .interfaceSet('ApprovableWorkItem')
      .where({ title: 'H200 GPU Rack' })
      .applyAction(
        'approveWorkItem',
        { approvedAmount: 60_000, reviewerNote: 'What-If Q4 GPU Approval' },
        'scen-approve-po1',
        { scenarioId: scen.id },
      );
    assert.equal(stagedApprove.count, 1);
    assert.equal(stagedApprove.scenarioId, scen.id);

    // Stage 2: Reassign PO-2 ($40,000 approved) from DEPT-ENG to DEPT-OPS inside the Scenario!
    // Notice: Neither DEPT-ENG nor DEPT-OPS has any stored property edited directly!
    await typed.apply(
      'ReassignPurchaseOrderDepartment',
      {
        po: { type: 'PurchaseOrder', id: 'PO-2' },
        oldDept: { type: 'Department', id: 'DEPT-ENG' },
        newDept: { type: 'Department', id: 'DEPT-OPS' },
      },
      'scen-reassign-po2',
      { scenarioId: scen.id },
    );

    // Analyze What-If Impact on the Scenario:
    const impact = await scen.analyzeImpact();
    assert.equal(impact.changes.objectsEdited, 1); // Only PO-1 was directly edited
    assert.equal(impact.changes.linksAdded, 1);
    assert.equal(impact.changes.linksRemoved, 1);

    // Both DEPT-ENG and DEPT-OPS must be discovered automatically as ripple-impacted objects (`directlyEdited: false`)!
    assert.equal(impact.affectedObjectCount, 2);
    assert.equal(impact.rippleObjectCount, 2);

    const engImpact = impact.derivedImpacts.find(d => d.ref.id === 'DEPT-ENG');
    const opsImpact = impact.derivedImpacts.find(d => d.ref.id === 'DEPT-OPS');
    assert.ok(engImpact, 'DEPT-ENG derived impact should be discovered via reverse link walk');
    assert.ok(opsImpact, 'DEPT-OPS derived impact should be discovered via reverse scenario link walk');
    assert.equal(engImpact.directlyEdited, false);
    assert.equal(opsImpact.directlyEdited, false);

    // DEPT-ENG: lost PO-2 (-40k) + gained PO-1 approval (+60k) => poApprovedSpend: 40k -> 60k (+20k, +50%), remainingBudget: 160k -> 140k (-20k), poCount: 2 -> 1 (-1)
    const engSpend = engImpact.properties.find(p => p.property === 'poApprovedSpend');
    const engRem = engImpact.properties.find(p => p.property === 'remainingBudget');
    const engCnt = engImpact.properties.find(p => p.property === 'poCount');
    assert.deepEqual(engSpend, { property: 'poApprovedSpend', before: 40_000, after: 60_000, delta: 20_000, percentChange: 50 });
    assert.deepEqual(engRem, { property: 'remainingBudget', before: 160_000, after: 140_000, delta: -20_000, percentChange: -12.5 });
    assert.deepEqual(engCnt, { property: 'poCount', before: 2, after: 1, delta: -1, percentChange: -50 });

    // DEPT-OPS: gained PO-2 (+40k) => poApprovedSpend: 0 -> 40k (+40k), remainingBudget: 120k -> 80k (-40k), poCount: 1 -> 2 (+1)
    const opsSpend = opsImpact.properties.find(p => p.property === 'poApprovedSpend');
    const opsRem = opsImpact.properties.find(p => p.property === 'remainingBudget');
    const opsCnt = opsImpact.properties.find(p => p.property === 'poCount');
    assert.deepEqual(opsSpend, { property: 'poApprovedSpend', before: 0, after: 40_000, delta: 40_000, percentChange: null });
    assert.deepEqual(opsRem, { property: 'remainingBudget', before: 120_000, after: 80_000, delta: -40_000, percentChange: -33.3333 });
    assert.deepEqual(opsCnt, { property: 'poCount', before: 1, after: 2, delta: 1, percentChange: 100 });

    // Machinery transition on PO-1: pending -> approved (terminalAfter: true)
    assert.deepEqual(impact.machineryTransitions, [
      {
        ref: { type: 'PurchaseOrder', id: 'PO-1' },
        processLogType: 'PurchaseOrderPoStateLog',
        stateProperty: 'poState',
        beforeState: 'pending',
        afterState: 'approved',
        terminalAfter: true,
      },
    ]);

    // Also verify 1-scenario compareScenarios against live baseline includes `impact`!
    const comparison = await typed.compareScenarios({
      scenarios: [{ id: scen.id, revision: impact.revision }],
    });
    assert.equal(comparison.scenarios.length, 1);
    assert.equal(comparison.scenarios[0]?.impact?.rippleObjectCount, 2);

    // Live production data remains untouched before merge!
    const liveEng = await typed.objectSet('Department').where({ id: 'DEPT-ENG' }).all();
    assert.equal(liveEng[0]?.properties.poApprovedSpend, 40_000);
    assert.equal(liveEng[0]?.properties.remainingBudget, 160_000);
  });
});
