import assert from 'node:assert/strict';
import { createHash, randomUUID } from 'node:crypto';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import http from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { Conflict, InvalidInput, PermissionDenied, digest } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Automation } from '../packages/runtime/automation.js';
import {
  CandidateBundles,
  apolloEvolveProvenanceSchema,
  requireBundleEvaluation,
} from '../packages/runtime/candidate-bundles.js';
import { createOverlayPackageManifest } from '../packages/runtime/component-packages.js';
import { ComputeRegistry } from '../packages/runtime/compute-registry.js';
import { DataConnections } from '../packages/runtime/data-connections.js';
import type { KernelClient, KernelSqlResponse } from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import {
  ModelEgressDenied,
  ModelEgressGateway,
  setModelClearance,
  type BudgetReconcileRequest,
  type BudgetReservationRequest,
} from '../packages/runtime/model-egress.js';
import type { AgentsBudgetLedgerClient } from '../packages/runtime/agents-budget-ledger.js';
import type { AgentTool } from '../packages/runtime/agent.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { Pipelines } from '../packages/runtime/pipelines.js';
import { ontologyServices } from '../packages/runtime/services.js';
import {
  SolutionInstaller,
  packageSolution,
  resolveSolutionForCustomer,
} from '../packages/runtime/solution-packages.js';
import { WorkflowStepTrials } from '../packages/runtime/workflow-step-trial.js';
import { fixture, platformRuntime, principal } from './platform-fixture.js';

function createCapturingSqlKernel(rows: Record<string, unknown>[] = []) {
  const payloads: Record<string, unknown>[] = [];
  const kernel = {
    supportsSql: async () => true,
    supports: async () => true,
    health: async () => ({ status: 'ok', protocol: 4, sql: true, hydrate: true, loaded: true }),
    sqlQuery: async (payload: Record<string, unknown>): Promise<KernelSqlResponse> => {
      payloads.push(payload);
      return {
        columns: [{ name: 'id', dataType: 'string' }],
        rows,
        rowCount: rows.length,
        truncated: false,
        executionMs: 1,
        commit: 0,
      };
    },
  } as unknown as KernelClient;
  return { kernel, payloads };
}

test('P0.1 Ontology SQL CBAC compartments, derived-property audit, and Interface SQL hygiene', async t => {
  const f = await fixture();
  t.after(f.close);

  const doc: OntologyDocument = {
    id: 'SqlCbacOnt',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'SecretAsset',
        displayName: 'Secret Asset',
        description: 'Compartmented object type',
        primaryKey: 'id',
        titleProperty: 'name',
        classification: { sensitivity: 'INTERNAL', compartments: ['ALPHA'] },
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'OrderItem',
        displayName: 'Order Item',
        description: 'Has row classification, classified property, derived expr, and uncompilable linked derived prop',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'rowClass',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          unitCost: {
            description: 'Unit cost',
            schema: { type: 'number' },
            required: true,
            classification: { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] },
          },
          qty: { description: 'Quantity', schema: { type: 'number' }, required: true },
          unrelatedSecret: {
            description: 'Unrelated secret property NOT mapped to interface',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'RESTRICTED', compartments: ['TOP_SECRET'] },
          },
          totalCost: {
            description: 'Simple derived cost',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'multiply',
              left: { op: 'property', property: 'unitCost' },
              right: { op: 'property', property: 'qty' },
            },
          },
          linkedCount: {
            description: 'Uncompilable linked derived property for SQL',
            schema: { type: 'integer' },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'assets' }],
              aggregate: 'count',
            },
          },
          rowClass: {
            description: 'Dynamic row classification',
            schema: { type: 'object' },
            required: false,
          },
        },
        interfaces: {
          Billable: {
            properties: {
              id: 'id',
              title: 'title',
              linkedCount: 'linkedCount',
            },
            links: {},
            actions: {},
          },
        },
      },
    ],
    interfaceTypes: [
      {
        apiName: 'Billable',
        description: 'Billable interface',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          linkedCount: { description: 'Linked count', schema: { type: 'integer' }, required: false },
        },
        optionalProperties: [],
        links: {},
        actions: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'ItemToAsset',
        description: 'Link with compartment classification',
        classification: { sensitivity: 'INTERNAL', compartments: ['LINK_COMP'] },
        from: { type: 'OrderItem', name: 'assets', cardinality: 'many' },
        to: { type: 'SecretAsset', name: 'items', cardinality: 'many' },
      },
    ],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };

  const meta = new Metadata(f.db, doc.id);
  const rt = platformRuntime(f.db);
  await setGrants(f.db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const pub = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await meta.publish(doc, rt, pub);

  await setGrants(f.db, 'analyst', businessGrants(model));
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'FINANCE') ON CONFLICT DO NOTHING`,
    ['analyst'],
  );
  const analyst = await Access.load(f.db, { owner: 'analyst', scopes: ['ontology:read'] });

  // 1a. SecretAsset requires ALPHA compartment -> denied even without modelClearance()
  {
    const { kernel, payloads } = createCapturingSqlKernel();
    await executeOntologySql({
      db: f.db,
      model,
      access: analyst,
      graph: new Objects(f.db, model, analyst),
      query: 'SELECT id FROM SecretAsset',
      kernel,
    });
    const objSpec = (payloads[0]!.objectTypes as { name: string; denied?: boolean }[])[0]!;
    assert.equal(objSpec.denied, true, 'ObjectType with missing compartment must be denied in SQL');
  }

  // 1b. OrderItem: row-level $compartments subset predicate emitted WITHOUT modelClearance(),
  //     AND compileDerivedExpr audits unitCost (FINANCE + CONFIDENTIAL) into analyst.exportedClassification()
  {
    const freshAnalyst = await Access.load(f.db, { owner: 'analyst', scopes: ['ontology:read'] });
    const { kernel, payloads } = createCapturingSqlKernel();
    await executeOntologySql({
      db: f.db,
      model,
      access: freshAnalyst,
      graph: new Objects(f.db, model, freshAnalyst),
      query: 'SELECT id, totalCost FROM OrderItem',
      kernel,
    });
    const rowsPred = (payloads[0]!.rows as Record<string, unknown>).OrderItem;
    assert.ok(rowsPred, 'Row classificationProperty must emit $compartments subset predicate even without modelClearance');
    assert.ok(
      JSON.stringify(rowsPred).includes('"$compartments"') && JSON.stringify(rowsPred).includes('"FINANCE"'),
      `Expected $compartments subset predicate with FINANCE, got: ${JSON.stringify(rowsPred)}`,
    );
    assert.equal(
      freshAnalyst.exportedClassification().sensitivity,
      'CONFIDENTIAL',
      'compileDerivedExpr must observe classification of referenced property unitCost',
    );
    assert.ok(freshAnalyst.exportedClassification().compartments.includes('FINANCE'));
    assert.ok(
      freshAnalyst.requirements().some(r => r.resource === resource(doc.id, 'property', 'OrderItem/unitCost')),
      'compileDerivedExpr must record access.property for referenced property unitCost',
    );
  }

  // 1c. Interface SQL: uncompilable derived property `linkedCount` MUST be hidden,
  //     and unrelated `TOP_SECRET` property on OrderItem MUST NOT be over-observed!
  {
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'TOP_SECRET') ON CONFLICT DO NOTHING`,
      ['iface-reader'],
    );
    await setGrants(f.db, 'iface-reader', businessGrants(model));
    const ifaceReader = await Access.load(f.db, { owner: 'iface-reader', scopes: ['ontology:read'] });
    const { kernel, payloads } = createCapturingSqlKernel();
    await executeOntologySql({
      db: f.db,
      model,
      access: ifaceReader,
      graph: new Objects(f.db, model, ifaceReader),
      query: 'SELECT id, title, linkedCount FROM Billable',
      kernel,
    });
    const ifaceSpecs = payloads[0]!.interfaces as Array<{
      name: string;
      implementations: Array<{ objectType: string; columns: Array<{ name: string; hidden?: boolean }> }>;
    }>;
    const linkedCol = ifaceSpecs[0]!.implementations[0]!.columns.find(c => c.name === 'linkedCount');
    assert.equal(linkedCol?.hidden, true, 'Uncompilable derived property on Interface must be emitted as hidden');
    assert.equal(
      ifaceReader.exportedClassification().compartments.includes('TOP_SECRET'),
      false,
      'Interface SQL must NOT over-observe unrelated properties on concrete implementing objType',
    );
  }

  // 1d. LinkType with compartment LINK_COMP -> denied when caller lacks LINK_COMP
  {
    const { kernel, payloads } = createCapturingSqlKernel();
    await executeOntologySql({
      db: f.db,
      model,
      access: analyst,
      graph: new Objects(f.db, model, analyst),
      query: 'SELECT "from_id", "to_id" FROM "links"."ItemToAsset"',
      kernel,
    });
    const linkSpec = (payloads[0]!.linkTypes as { name: string; denied?: boolean }[])[0]!;
    assert.equal(linkSpec.denied, true, 'LinkType with missing compartment must be denied');
  }
});

test('P0.2 ComputeRegistry egress classification, llm_model clearance, revocation, and async_callback usage reconciliation', async t => {
  const f = await fixture();
  t.after(f.close);

  let providerHits = 0;
  let mode: 'sync' | 'async_202' = 'sync';
  const server = http.createServer((req, res) => {
    providerHits++;
    req.resume();
    req.on('end', () => {
      if (mode === 'async_202') {
        res.writeHead(202, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ jobId: 'ext-job-99', status: 'queued' }));
        return;
      }
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({ ok: true, usage: { input_tokens: 10, output_tokens: 5, actual_cost_microusd: 50 } }));
    });
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const addr = server.address() as { port: number };
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  await setGrants(f.db, principal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  const access = await Access.load(f.db, principal);

  // Mock BudgetLedgerClient capturing reserve / dispatch / reconcile calls!
  const reconciles: Array<{ reservationId: string; outcome: string; actual: Record<string, number> }> = [];
  const reservedAmounts = new Map<string, { tokens: number; cost: number }>();
  let resSeq = 0;
  const mockLedger = {
    async reserve(req: BudgetReservationRequest) {
      const id = `res_${++resSeq}`;
      const tokens = req.estimate.input_tokens + req.estimate.max_output_tokens;
      const cost = req.estimate.estimated_cost_microusd;
      reservedAmounts.set(id, { tokens, cost });
      return {
        reservation_id: id,
        status: 'reserved' as const,
        tenant_id: req.tenant_id,
        idempotency_key: req.idempotency_key,
        reserved: { tokens, cost_microusd: cost },
        reserved_held: cost,
        expires_at: new Date(Date.now() + 60_000).toISOString(),
        replayed: false,
      };
    },
    async dispatch(reservationId: string) {
      return {
        reservation_id: reservationId,
        status: 'dispatched' as const,
        dispatched_at: new Date().toISOString(),
        replayed: false,
      };
    },
    async reconcile(reservationId: string, req: BudgetReconcileRequest) {
      reconciles.push({
        reservationId,
        outcome: req.outcome,
        actual: {
          input_tokens: req.actual.input_tokens,
          output_tokens: req.actual.output_tokens,
          actual_cost_microusd: req.actual.actual_cost_microusd,
        },
      });
      const isPending = req.outcome === 'outcome_unknown';
      const totalTokens = req.actual.input_tokens + req.actual.output_tokens;
      const held = reservedAmounts.get(reservationId) ?? { tokens: totalTokens, cost: req.actual.actual_cost_microusd };
      return {
        reservation_id: reservationId,
        status: isPending ? ('held_unknown' as const) : ('settled' as const),
        outcome: req.outcome,
        ledger_entry_id: isPending ? null : `le_${reconciles.length}`,
        replayed: false,
        ...(isPending
          ? { reserved_held: held.cost, actual_settled: 0 }
          : {
              settled: {
                tokens: totalTokens,
                input_tokens: req.actual.input_tokens,
                output_tokens: req.actual.output_tokens,
                total_tokens: totalTokens,
                cost_microusd: req.actual.actual_cost_microusd,
                actual_cost_microusd: req.actual.actual_cost_microusd,
              },
              released: {
                tokens: Math.max(0, held.tokens - totalTokens),
                cost_microusd: Math.max(0, held.cost - req.actual.actual_cost_microusd),
              },
              reserved_held: 0,
              actual_settled: req.actual.actual_cost_microusd,
            }),
      };
    },
    async getReservation(reservationId: string) {
      const held = reservedAmounts.get(reservationId) ?? { tokens: 0, cost: 0 };
      return {
        status: 'found' as const,
        reservation: {
          reservation_id: reservationId,
          status: 'held_unknown' as const,
          outcome: 'outcome_unknown' as const,
          ledger_entry_id: null,
          reserved_held: held.cost,
          actual_settled: 0,
        },
      };
    },
  } as unknown as AgentsBudgetLedgerClient;

  const modelEgress = new ModelEgressGateway({
    db: f.db,
    ledger: mockLedger,
    defaultTenantId: '11111111-1111-4111-8111-111111111111',
  });
  const compute = new ComputeRegistry(f.db, { allowLocalHttp: true, modelEgress });

  const mlEp = await compute.register(access, f.model, {
    name: 'internal-ml',
    version: '1.0.0',
    kind: 'ml_model',
    endpointUrl: `${baseUrl}/infer`,
    classification: { sensitivity: 'INTERNAL', compartments: [] },
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });

  // 2a. Exported classification exceeds endpoint classification -> ModelEgressDenied & 0 HTTP calls
  const highAccess = await Access.load(f.db, principal);
  highAccess.observeClassification({ sensitivity: 'RESTRICTED', compartments: [] });
  await assert.rejects(
    compute.invoke(highAccess, f.model, { endpointId: mlEp.id, input: { secret: true } }),
    ModelEgressDenied,
  );
  assert.equal(providerHits, 0, 'Must block egress before calling external HTTP endpoint');

  // 2b. llm_model without explicit ModelEgress clearance -> ModelEgressDenied & 0 HTTP calls
  const llmEp = await compute.register(access, f.model, {
    name: 'gated-llm',
    version: '1.0.0',
    kind: 'llm_model',
    endpointUrl: `${baseUrl}/infer`,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  await assert.rejects(
    compute.invoke(access, f.model, { endpointId: llmEp.id, input: { prompt: 'hi' } }),
    ModelEgressDenied,
  );
  assert.equal(providerHits, 0);

  // Grant explicit clearance -> succeeds!
  await setModelClearance(f.db, {
    owner: access.principal.owner,
    provider: 'gated-llm',
    model: 'gated-llm:1.0.0',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });
  const okLlm = await compute.invoke(access, f.model, { endpointId: llmEp.id, input: { prompt: 'hi' } });
  assert.equal(okLlm.status, 'succeeded');
  assert.equal(providerHits, 1);

  // 2c. Revoked data permission -> canDisclose blocks before egress
  const revokeAccess = await Access.load(f.db, principal);
  revokeAccess.read(f.model, 'TestRecord');
  await setGrants(f.db, principal.owner, [
    { resource: f.model.document.id, permission: 'view_definition' },
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await assert.rejects(
    compute.invoke(revokeAccess, f.model, { endpointId: mlEp.id, input: { x: 1 } }),
    PermissionDenied,
  );
  assert.equal(providerHits, 1);
  // Restore grants for async_callback test
  await setGrants(f.db, principal.owner, [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
  ]);
  await access.refresh();

  // 2d. async_callback: 202 queued holds reservation as outcome_unknown (NOT premature succeeded),
  //     then completeInvocation reconciles FINAL token usage cleanly!
  mode = 'async_202';
  reconciles.length = 0;
  const asyncEp = await compute.register(access, f.model, {
    name: 'async-gpu',
    version: '1.0.0',
    kind: 'gpu_compute',
    executionMode: 'async_callback',
    endpointUrl: `${baseUrl}/submit`,
    inputSchema: { type: 'object' },
    outputSchema: { type: 'object' },
  });
  const queued = await compute.invoke(access, f.model, { endpointId: asyncEp.id, input: { job: 'train' } });
  assert.equal(queued.status, 'queued');
  assert.equal(queued.ledgerEntryId ?? null, null, 'Queued async_callback must NOT prematurely finalize ledgerEntryId');
  assert.ok(queued.budgetReservationId);
  assert.equal(reconciles.length, 1);
  assert.equal(reconciles[0]!.outcome, 'outcome_unknown', 'Queued async_callback must hold reservation until callback');

  const completed = await compute.completeInvocation(access, f.model, {
    invocationId: queued.id,
    status: 'succeeded',
    callbackId: 'cb-final-1',
    result: {
      score: 0.99,
      usage: { input_tokens: 777, output_tokens: 333, actual_cost_microusd: 4200 },
    },
  });
  assert.equal(completed.status, 'succeeded');
  assert.ok(completed.ledgerEntryId, 'Terminal async_callback must populate ledgerEntryId');
  assert.equal(reconciles.length, 2);
  assert.equal(reconciles[1]!.outcome, 'succeeded');
  assert.deepEqual(reconciles[1]!.actual, {
    input_tokens: 777,
    output_tokens: 333,
    actual_cost_microusd: 4200,
  });
});

test('P0.2 WorkflowStepTrials folds runtime exportedClassification, detaches computeBridge, and captures driverUsage', async t => {
  const f = await fixture();
  t.after(f.close);

  let observedComputeInTrial: unknown = 'NOT_CALLED';
  const caseParam = {
    type: 'object',
    properties: { type: { const: 'Case' }, id: { type: 'string' } },
    required: ['type', 'id'],
    additionalProperties: false,
  } as const;
  const doc: OntologyDocument = {
    id: 'TrialEgressOnt',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Case',
        displayName: 'Case',
        description: 'Case with dynamic row classification',
        primaryKey: 'id',
        titleProperty: 'name',
        classificationProperty: 'cls',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string' }, required: true },
          cls: { description: 'Row class', schema: { type: 'object' }, required: false },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [
      {
        apiName: 'ResolveCase',
        description: 'Resolve case',
        parameters: {
          type: 'object',
          properties: {
            caseObj: caseParam,
            expectedRevision: { type: 'integer' },
          },
          required: ['caseObj', 'expectedRevision'],
          additionalProperties: false,
        },
        objectParameters: { caseObj: 'Case' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'caseObj' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: { status: { literal: 'resolved' } },
          },
        ],
        result: { type: 'Case', id: { parameter: 'caseObj', path: ['id'] } },
      },
      {
        apiName: 'MergeCase',
        description: 'Merge case scenario',
        parameters: {
          type: 'object',
          properties: {
            caseObj: caseParam,
            revision: { type: 'integer' },
            scenarioId: { type: 'string' },
          },
          required: ['caseObj', 'revision', 'scenarioId'],
          additionalProperties: false,
        },
        objectParameters: { caseObj: 'Case' },
        submissionCriteria: [],
        rules: [
          {
            op: 'applyScenario',
            scenario: { parameter: 'scenarioId' },
            expectedRevision: { parameter: 'revision' },
            objectTypes: ['Case'],
            linkTypes: [],
          },
        ],
        result: { type: 'Case', id: { parameter: 'caseObj', path: ['id'] } },
      },
    ],
    functionTypes: [
      {
        apiName: 'InspectCase',
        description: 'Checks compute bridge detachment',
        parameters: { type: 'object', properties: { caseObj: caseParam }, required: ['caseObj'], additionalProperties: false },
        returns: { type: 'boolean' },
      },
    ],
    dataSources: [],
  };

  const rt = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map([
      [
        'InspectCase',
        async (_input, ctx) => {
          observedComputeInTrial = ctx.compute;
          return ctx.compute === undefined;
        },
      ],
    ]),
    new Map(),
  );
  // Attach a live ComputeRegistry to verify offline trial detaches it!
  rt.functions.attachRuntime({ computeRegistry: new ComputeRegistry(f.db, { allowLocalHttp: true }) });

  const meta = new Metadata(f.db, doc.id);
  await setGrants(f.db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
  const pub = await Access.load(f.db, { owner: 'publisher', scopes: [] });
  const model = await meta.publish(doc, rt, pub);

  await setGrants(f.db, principal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const access = await Access.load(f.db, principal);

  // Create one INTERNAL case and one RESTRICTED case!
  const graph = new Objects(f.db, model, access);
  await graph.create({ type: 'Case', id: 'case-internal' }, {
    id: 'case-internal',
    name: 'Normal Case',
    status: 'open',
    cls: { sensitivity: 'INTERNAL', compartments: [] },
  });
  await graph.create({ type: 'Case', id: 'case-secret' }, {
    id: 'case-secret',
    name: 'Restricted Case',
    status: 'open',
    cls: { sensitivity: 'RESTRICTED', compartments: [] },
  });

  const automation = new Automation(f.db, meta, rt.actions);
  const wf = await automation.workflow(access, model, {
    name: 'Trial Cognitive WF',
    steps: [],
    proposal: {
      name: 'propose',
      goal: 'Resolve open case',
      actions: ['ResolveCase'],
      functions: ['InspectCase'],
      mergeAction: 'MergeCase',
      mergeObjectParameter: 'caseObj',
      validation: { function: 'InspectCase', objectParameter: 'caseObj' },
      reviewers: ['independent-reviewer'],
      maxToolCalls: 6,
    },
  });

  // Clear the synthetic trial model for INTERNAL only (NOT RESTRICTED!)
  await setModelClearance(f.db, {
    owner: principal.owner,
    provider: 'local-runtime',
    model: 'synthetic-trial-model',
    clearance: { sensitivity: 'INTERNAL', compartments: [] },
  });

  let driverCalls = 0;
  const trials = new WorkflowStepTrials(f.db, rt.actions, rt.functions, {
    driver: {
      model: 'synthetic-trial-model',
      async run(_prompt: string, tools: ReadonlyMap<string, AgentTool>) {
        driverCalls++;
        const parsedPrompt = JSON.parse(_prompt.split('\n').at(-1)!);
        const fnOut = await tools.get('evaluate_function')!.invoke({
          function: 'InspectCase',
          input: { caseObj: parsedPrompt.object },
          scenarioId: parsedPrompt.scenarioId,
        });
        assert.equal(fnOut, true);
        await tools.get('apply_action')!.invoke({
          action: 'ResolveCase',
          input: { caseObj: parsedPrompt.object, expectedRevision: parsedPrompt.revision },
          scenarioId: parsedPrompt.scenarioId,
        });
        await tools.get('submit_workflow_proposal')!.invoke({});
        // Yield one tick before returning usage to ensure driverUsage is awaited BEFORE aborting!
        await new Promise(resolve => setTimeout(resolve, 10));
        return {
          inputTokens: 1234,
          outputTokens: 567,
          actualCostMicrousd: 9999,
          providerRequestId: 'trial-prov-req-1',
        };
      },
    },
  });

  // 3a. Dynamic row RESTRICTED classification blocks trial BEFORE invoking driver!
  const restrictedAccess = await Access.load(f.db, principal);
  await assert.rejects(
    trials.trialStep(restrictedAccess, model, {
      workflowId: wf.id,
      revision: wf.revision,
      object: { type: 'Case', id: 'case-secret' },
    }),
    ModelEgressDenied,
  );
  assert.equal(driverCalls, 0, 'Dynamic row RESTRICTED classification must block BEFORE invoking LLM driver');

  // 3b. INTERNAL case succeeds, detaches computeBridge, AND captures real driverUsage!
  const normalAccess = await Access.load(f.db, principal);
  const receipt = await trials.trialStep(normalAccess, model, {
    workflowId: wf.id,
    revision: wf.revision,
    object: { type: 'Case', id: 'case-internal' },
  });
  assert.equal(driverCalls, 1);
  assert.equal(receipt.status, 'completed');
  assert.equal(observedComputeInTrial, undefined, 'Live computeBridge MUST be detached during offline workflow step trial');
  assert.deepEqual(receipt.usage, {
    inputTokens: 1234,
    outputTokens: 567,
    actualCostMicrousd: 9999,
  });
});

test('P0.3 Cross-repo contract: requireBundleEvaluation owner scope, apply_component, and maintenance alignment services', async t => {
  const f = await fixture();
  t.after(f.close);

  await setGrants(f.db, 'owner-a', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: f.model.document.id, permission: 'manage_definition' },
  ]);
  await setGrants(f.db, 'owner-b', [
    ...businessGrants(f.model),
    { resource: f.model.document.id, permission: 'edit_definition' },
    { resource: f.model.document.id, permission: 'manage_definition' },
  ]);
  const ownerA = await Access.load(f.db, { owner: 'owner-a', scopes: ['ontology:read', 'ontology:write'] });
  const ownerB = await Access.load(f.db, { owner: 'owner-b', scopes: ['ontology:read', 'ontology:write'] });

  const bundles = new CandidateBundles(f.db);
  await bundles.setPolicy(ownerA, f.model, {
    requiredPolicies: [{ policy: 'qa_signoff', evaluatorKind: 'human_signoff' }],
  });

  // Owner A creates & approves bundle A; Owner B creates an UNAPPROVED newer bundle B for the same release!
  const bundleA = await bundles.create(ownerA, f.model, {
    name: 'owner-a-release',
    ontologyRelease: f.model.release,
  });
  await bundles.recordEvaluation(ownerA, f.model, {
    bundleDigest: bundleA.bundleDigest,
    policy: 'qa_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'ok', passed: true }],
  });
  const bundleB = await bundles.create(ownerB, f.model, {
    name: 'owner-b-draft',
    ontologyRelease: f.model.release,
    agentConfigDigest: 'b'.repeat(64),
  });
  assert.notEqual(bundleA.bundleDigest, bundleB.bundleDigest);

  // When expectedBundleDigest is omitted, requireBundleEvaluation MUST scope by owner:
  // Owner A sees approved bundleA; Owner B fails on unapproved bundleB; unscoped multi-owner fails closed!
  const fp = bundleA.projectionFingerprint;
  const resolvedA = await requireBundleEvaluation(f.db, f.db.pool, f.model, fp, { owner: 'owner-a' });
  assert.equal(resolvedA?.bundleDigest, bundleA.bundleDigest);
  await assert.rejects(
    requireBundleEvaluation(f.db, f.db.pool, f.model, fp, { owner: 'owner-b' }),
    /qa_signoff:missing/,
  );
  await assert.rejects(
    requireBundleEvaluation(f.db, f.db.pool, f.model, fp),
    /multiple owners/,
  );

  // Verify strict Apollo evolve_provenance schema compliance!
  const prov = await bundles.getDeliveryProvenance(ownerA, f.model, bundleA.bundleDigest);
  assert.doesNotThrow(() => apolloEvolveProvenanceSchema.parse(prov.evolve_provenance));

  // Wire services: apply_component + list_applied_components + httpOnly maintenance alignment services
  const services = ontologyServices(
    f.db,
    f.metadata,
    { ...f.capabilities, projectTaskResult: r => r },
    f.capabilities.functions,
    f.capabilities.effects,
    f.capabilities.actions,
    f.model.document.id,
  );
  assert.equal(services.get('align_resident_successor')?.httpOnly, true);
  assert.equal(services.get('migrate_prepared_alignment')?.httpOnly, true);
  assert.ok(services.has('apply_component'));

  // Remove bundle policy so overlay apply_component can hot-apply cleanly without extra bundle ceremony
  await bundles.setPolicy(ownerA, f.model, { requiredPolicies: [] });
  const overlayManifest = createOverlayPackageManifest({
    product: 'acme-overlay',
    version: '1.0.0',
    solutionId: 'platform-sol',
    ontology: f.model.document.id,
    overlay: {
      format: 'mdn-solution-overlay-v1',
      customerId: 'acme',
      datasourcePropertyOverrides: { TestInventory: { name: 'full_name' } },
    },
    compatibility: { foundry: '^0.20.0' },
  });
  const evolveProv = {
    candidate_digest: createHash('sha256').update('cand-1').digest('hex'),
    proposal_id: 'prop-123',
    eval_run_id: 'eval-456',
    delivery_mode: 'artifact_backed' as const,
  };
  const applied = (await services.get('apply_component')!.invoke(
    { owner: 'owner-a', scopes: ['ontology:read', 'ontology:write'] },
    {
      kind: 'overlay',
      manifest: overlayManifest,
      archiveDigest: createHash('sha256').update('archive-1').digest('hex'),
      evolve_provenance: evolveProv,
    },
  )) as { ok: boolean; product: string; evolve_provenance?: unknown };
  assert.equal(applied.ok, true);
  assert.equal(applied.product, 'acme-overlay');
  assert.deepEqual(applied.evolve_provenance, evolveProv);

  const listed = (await services.get('list_applied_components')!.invoke(
    { owner: 'owner-a', scopes: ['ontology:read'] },
    { kind: 'overlay' },
  )) as { items: Array<{ product: string; evolve_provenance?: unknown }> };
  assert.equal(listed.items.length, 1);
  assert.equal(listed.items[0]!.product, 'acme-overlay');
  assert.deepEqual(listed.items[0]!.evolve_provenance, evolveProv);
});

test('P2.7 SolutionPackages parameter substitution, non-mutating prepareUpgrade, and rollback with connections/pipelines/policies', async t => {
  const f = await fixture();
  t.after(f.close);

  const workDir = mkdtempSync(join(tmpdir(), 'mdn-sol-p2-'));
  const allowedDir = join(workDir, 'data');
  const snapDir = join(workDir, 'snap');
  t.after(() => rmSync(workDir, { recursive: true, force: true }));
  writeFileSync(join(workDir, 'v1.csv'), 'id,name,score\n1,Alpha,100\n');
  writeFileSync(join(workDir, 'v2.csv'), 'id,name,score\n1,Alpha,200\n');
  writeFileSync(join(workDir, 'extra.csv'), 'id,name,score\n2,Beta,300\n');

  const makeDoc = (version: string): OntologyDocument => ({
    id: 'ParamMarketOnt',
    version,
    objectTypes: [
      {
        apiName: 'Account',
        displayName: 'Account ({{region}})',
        description: 'Accounts for {{region}} with threshold {{minScore}}',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          score: { description: 'Score', schema: { type: 'number', minimum: { $param: 'minScore' } as unknown as number }, required: false },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'ReadAccounts',
        description: 'Read accounts source',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'AccountFeed',
      },
    ],
    dataSources: [
      {
        apiName: 'AccountFeed',
        objectType: 'Account',
        function: 'ReadAccounts',
        properties: { id: 'id', name: 'name', score: 'score' },
      },
    ],
  });

  const makePkg = (version: string, withExtraPipe = false) => {
    const doc = makeDoc(version);
    const compiled = new Ontology(doc);
    return packageSolution({
      solutionId: 'param-crm',
      version,
      description: `Parameterized solution ${version}`,
      ontologyPackage: {
        format: 'eigos-ontology-package-v1',
        ontology: doc.id,
        version: doc.version,
        digest: compiled.digest,
        document: doc,
      },
      parameters: [
        { name: 'region', kind: 'string', description: 'Customer deployment region', required: true },
        { name: 'minScore', kind: 'number', description: 'Minimum valid account score', required: true },
        { name: 'csvFile', kind: 'string', description: 'Customer CSV path', required: true },
        { name: 'primaryConn', kind: 'connection_ref', description: 'Primary CRM connection name', required: true },
      ],
      pipelineTemplates: [
        {
          alias: 'accounts',
          name: 'acct-sync',
          version,
          targetDatasource: 'AccountFeed',
          definition: {
            primaryInput: 'raw',
            inputs: [{ alias: 'raw', connectionName: '{{primaryConn}}' }],
            steps: [
              { id: 'norm', kind: 'normalize', rules: [{ field: 'score', parseNumber: true }] },
            ],
          },
        },
        ...(withExtraPipe
          ? [
              {
                alias: 'extra',
                name: 'extra-sync',
                version,
                targetDatasource: 'AccountFeed',
                definition: {
                  primaryInput: 'raw',
                  inputs: [{ alias: 'raw', connectionName: 'extra-conn' }],
                  steps: [{ id: 'norm', kind: 'normalize' as const, rules: [{ field: 'score', parseNumber: true }] }],
                },
              },
            ]
          : []),
      ],
      requiredPolicies: [{ policy: 'sol_signoff', evaluatorKind: 'human_signoff' }],
      views: [
        {
          id: 'accounts-view',
          title: 'Accounts in {{region}}',
          kind: 'list',
          objectType: 'Account',
          columns: ['id', 'name', 'score'],
        },
      ],
    });
  };

  const pkgV1 = makePkg('1.0.0', false);
  const overlayV1 = {
    format: 'mdn-solution-overlay-v1' as const,
    customerId: 'cust-1',
    parameters: { region: 'EU-West', minScore: 10, csvFile: 'v1.csv', primaryConn: 'eu-csv' },
    dataConnections: [
      { name: '{{primaryConn}}', kind: 'file_csv' as const, datasource: 'AccountFeed', config: { path: '{{csvFile}}' } },
    ],
  };

  // 7a. Verify real parameter substitution across ontology, connections, pipelines, and views!
  const resolved = resolveSolutionForCustomer(pkgV1, overlayV1);
  assert.equal(resolved.resolvedDocument.objectTypes[0]!.displayName, 'Account (EU-West)');
  assert.equal(resolved.resolvedDocument.objectTypes[0]!.description, 'Accounts for EU-West with threshold 10');
  assert.equal(resolved.resolvedDocument.objectTypes[0]!.properties.score!.schema.minimum, 10);
  assert.equal(resolved.dataConnections[0]!.name, 'eu-csv');
  assert.equal((resolved.dataConnections[0]!.config as { path: string }).path, 'v1.csv');
  assert.equal(resolved.pipelines[0]!.definition.inputs[0]!.connectionName, 'eu-csv');
  assert.equal(resolved.views[0]!.title, 'Accounts in EU-West');

  // Single-pass substitution: parameter values containing literal `{{...}}` must NOT be double-expanded or rejected!
  const literalPlaceholderOverlay = {
    ...overlayV1,
    parameters: {
      region: 'EU-{{minScore}}',
      minScore: 10,
      csvFile: 'literal-{{region}}-{{undeclared}}.csv',
      primaryConn: 'eu-csv',
    },
    datasourcePropertyOverrides: {
      AccountFeed: { name: '{{csvFile}}' },
    },
    pipelineInputOverrides: {
      accounts: { connectionNames: { raw: '{{primaryConn}}' }, columnMappings: {} },
    },
  };
  const resolvedLiteral = resolveSolutionForCustomer(pkgV1, literalPlaceholderOverlay);
  assert.equal(resolvedLiteral.resolvedDocument.objectTypes[0]!.displayName, 'Account (EU-{{minScore}})');
  assert.equal(
    (resolvedLiteral.dataConnections[0]!.config as { path: string }).path,
    'literal-{{region}}-{{undeclared}}.csv',
    'Parameter values containing {{...}} must be preserved literally without double-expansion',
  );
  assert.equal(
    resolvedLiteral.resolvedDocument.dataSources[0]!.properties.name,
    'literal-{{region}}-{{undeclared}}.csv',
    'datasourcePropertyOverrides must not double-expand substituted parameter values',
  );
  assert.equal(resolvedLiteral.pipelines[0]!.definition.inputs[0]!.connectionName, 'eu-csv');

  // Undeclared parameter reference fails closed!
  const badOverlay = {
    ...overlayV1,
    dataConnections: [
      { name: '{{primaryConn}}', kind: 'file_csv' as const, datasource: 'AccountFeed', config: { path: '{{undeclared}}' } },
    ],
  };
  assert.throws(() => resolveSolutionForCustomer(pkgV1, badOverlay), InvalidInput);

  // 7b. Install V1, then prepareUpgrade V2 adding a NEW connection + NEW pipeline + extra policy:
  //     live data_connections & pipeline_definitions MUST NOT mutate until activateUpgrade!
  const dcOpts = { allowedInputRoots: [workDir, allowedDir], snapshotStorageRoot: snapDir };
  const meta = new Metadata(f.db, 'ParamMarketOnt');
  const rt = assembleRuntime(
    f.db,
    resolved.resolvedDocument.functionTypes,
    new Map([['ReadAccounts', async () => ({})]]),
    new Map([['AccountFeed', { async assertCurrent() {}, async apply() { return { receipt: { type: 'Account', id: '0' }, objects: [] }; } }]]),
  );
  const compiledV1 = new Ontology(resolved.resolvedDocument);
  await setGrants(f.db, 'op', [
    ...businessGrants(compiledV1),
    { resource: 'ParamMarketOnt', permission: 'view_definition' },
    { resource: 'ParamMarketOnt', permission: 'edit_definition' },
    { resource: 'ParamMarketOnt', permission: 'manage_definition' },
    { resource: resource('ParamMarketOnt', 'datasource', 'AccountFeed'), permission: 'ingest_source' },
  ]);
  const op = await Access.load(f.db, { owner: 'op', scopes: ['ontology:read', 'ontology:write'] });
  const installer = new SolutionInstaller(f.db, { dataConnections: dcOpts, pipelines: { ...dcOpts, functions: rt.functions } });

  const instV1 = await installer.install(op, meta, rt, op, pkgV1, overlayV1);
  const conns = new DataConnections(f.db, dcOpts);
  const pipes = new Pipelines(f.db, dcOpts);
  const bundles = new CandidateBundles(f.db, dcOpts);
  assert.equal((await conns.list(op, instV1.model)).length, 1);
  assert.equal((await pipes.list(op, instV1.model)).length, 1);

  const pkgV2 = makePkg('1.1.0', true);
  const overlayV2 = {
    format: 'mdn-solution-overlay-v1' as const,
    customerId: 'cust-1',
    parameters: { region: 'EU-West', minScore: 25, csvFile: 'v2.csv', primaryConn: 'eu-csv' },
    dataConnections: [
      { name: '{{primaryConn}}', kind: 'file_csv' as const, datasource: 'AccountFeed', config: { path: '{{csvFile}}' } },
      { name: 'extra-conn', kind: 'file_csv' as const, datasource: 'AccountFeed', config: { path: 'extra.csv' } },
    ],
    extraRequiredPolicies: [{ policy: 'v2_extra_check', evaluatorKind: 'static_check' as const }],
  };

  const prepV2 = await installer.prepareUpgrade(op, meta, rt, op, pkgV2, overlayV2);
  // Zero live mutation before activateUpgrade!
  const connsBeforeAct = await conns.list(op, instV1.model);
  const pipesBeforeAct = await pipes.list(op, instV1.model);
  assert.equal(connsBeforeAct.length, 1, 'prepareUpgrade must NOT insert new connections into live data_connections');
  assert.equal((connsBeforeAct[0]!.config as { path: string }).path, 'v1.csv');
  assert.equal(pipesBeforeAct.length, 1, 'prepareUpgrade must NOT insert new/upgraded pipelines into live pipeline_definitions');

  // Approve V2 bundle & activate!
  await bundles.recordEvaluation(op, prepV2.preparedModel, {
    bundleDigest: prepV2.bundle.bundleDigest,
    policy: 'sol_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'ok', passed: true }],
  });
  await bundles.recordEvaluation(op, prepV2.preparedModel, {
    bundleDigest: prepV2.bundle.bundleDigest,
    policy: 'v2_extra_check',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'ok', passed: true }],
  });
  const actV2 = await installer.activateUpgrade(op, meta, rt, op, prepV2.installation.id);
  assert.equal(actV2.installation.state, 'installed');
  const connsAfterAct = await conns.list(op, actV2.model);
  const pipesAfterAct = await pipes.list(op, actV2.model);
  assert.equal(connsAfterAct.length, 2, 'activateUpgrade must register staged new connections');
  assert.equal((connsAfterAct.find(c => c.name === 'eu-csv')!.config as { path: string }).path, 'v2.csv');
  assert.equal(pipesAfterAct.length, 3, 'activateUpgrade must register staged v1.1.0 + extra pipelines');
  assert.ok((await bundles.getPolicy(op, actV2.model)).some(p => p.policy === 'v2_extra_check'));

  // 7c. Rollback planning & activation WITH connections, pipelines, AND policies!
  const rbPrep = await installer.prepareRollback(op, meta, rt, op, {
    installationId: actV2.installation.id,
    expectedRelease: actV2.model.release,
    expectedBundleDigest: actV2.installation.bundleDigest!,
    targetRelease: instV1.model.release,
    expectedRuntimeId: instV1.model.runtimeId,
  });
  assert.equal(rbPrep.installation.state, 'upgrade_prepared');
  assert.deepEqual(rbPrep.installation.details.pipelines, instV1.installation.details.pipelines);

  // Approve rollback bundle against current policies and activate!
  const rbModel = await meta.get(rbPrep.preparedRelease);
  await bundles.recordEvaluation(op, rbModel, {
    bundleDigest: rbPrep.bundleDigest,
    policy: 'sol_signoff',
    evaluatorKind: 'human_signoff',
    passed: true,
    checks: [{ name: 'rb-ok', passed: true }],
  });
  await bundles.recordEvaluation(op, rbModel, {
    bundleDigest: rbPrep.bundleDigest,
    policy: 'v2_extra_check',
    evaluatorKind: 'static_check',
    passed: true,
    checks: [{ name: 'rb-ok', passed: true }],
  });
  const rbAct = await installer.activateUpgrade(op, meta, rt, op, rbPrep.installation.id);
  assert.equal(rbAct.installation.state, 'installed');
  assert.equal(rbAct.model.document.version, '1.0.0');
  const euConnAfterRb = await conns.get(op, rbAct.model, 'eu-csv');
  assert.equal((euConnAfterRb.config as { path: string }).path, 'v1.csv', 'Rollback must restore baseline connection config');
  const policiesAfterRb = await bundles.getPolicy(op, rbAct.model);
  assert.equal(
    policiesAfterRb.some(p => p.policy === 'v2_extra_check'),
    false,
    'Rollback must restore baseline policy list',
  );
});

test('P2.8 Generalized Staged Ontology SQL services (submit, get, paginate, visibility check, cancel)', async t => {
  const f = await fixture();
  t.after(f.close);

  const mockRows = [
    { id: 'r1', name: 'One' },
    { id: 'r2', name: 'Two' },
    { id: 'r3', name: 'Three' },
  ];
  const { kernel, payloads } = createCapturingSqlKernel(mockRows);
  const services = ontologyServices(
    f.db,
    f.metadata,
    { ...f.capabilities, projectTaskResult: r => r },
    f.capabilities.functions,
    f.capabilities.effects,
    f.capabilities.actions,
    f.model.document.id,
    { stagedSql: { kernel } },
  );

  // Submit & execute arbitrary authorized Ontology SQL query via service
  const submitted = (await services.get('submit_staged_sql_query')!.invoke(
    { owner: principal.owner, scopes: ['ontology:read'] },
    {
      query: 'SELECT id, name FROM TestRecord WHERE name <> $skip ORDER BY id',
      parameters: { skip: 'ignored' },
      idempotencyKey: 'staged-sql-key-1',
    },
  )) as { job: { id: string; state: string }; resultId: string; rowCount: number };

  assert.equal(submitted.job.state, 'succeeded');
  assert.ok(submitted.resultId);
  assert.equal(submitted.rowCount, 3);
  assert.equal(payloads.length, 1);

  // Get job status
  const fetched = (await services.get('get_staged_sql_job')!.invoke(
    { owner: principal.owner, scopes: ['ontology:read'] },
    { jobId: submitted.job.id },
  )) as { job: { id: string; state: string } };
  assert.equal(fetched.job.id, submitted.job.id);
  assert.equal(fetched.job.state, 'succeeded');

  // Read paginated results (2 per page)
  const page1 = (await services.get('read_staged_sql_result')!.invoke(
    { owner: principal.owner, scopes: ['ontology:read'] },
    { jobId: submitted.job.id, offset: 0, limit: 2 },
  )) as { rows: unknown[]; hasMore: boolean; nextOffset: number | null; totalRows: number };
  assert.equal(page1.rows.length, 2);
  assert.equal(page1.totalRows, 3);
  assert.equal(page1.hasMore, true);
  assert.equal(page1.nextOffset, 2);

  const page2 = (await services.get('read_staged_sql_result')!.invoke(
    { owner: principal.owner, scopes: ['ontology:read'] },
    { jobId: submitted.job.id, offset: 2, limit: 2 },
  )) as { rows: unknown[]; hasMore: boolean; nextOffset: number | null };
  assert.equal(page2.rows.length, 1);
  assert.equal(page2.hasMore, false);
  assert.equal(page2.nextOffset, null);

  // Submit deferred (executeImmediately: false) and cancel cleanly!
  const deferred = (await services.get('submit_staged_sql_query')!.invoke(
    { owner: principal.owner, scopes: ['ontology:read'] },
    {
      query: 'SELECT id FROM TestRecord',
      executeImmediately: false,
      idempotencyKey: 'staged-sql-cancel-1',
    },
  )) as { job: { id: string; state: string } };
  assert.equal(deferred.job.state, 'accepted');
  const cancelled = (await services.get('cancel_staged_sql_query')!.invoke(
    { owner: principal.owner, scopes: ['ontology:read'] },
    { jobId: deferred.job.id },
  )) as { job: { id: string; state: string } };
  assert.equal(cancelled.job.state, 'cancelled');
});
