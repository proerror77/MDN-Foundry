import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { MCP_AGENT_CORE_TOOLS } from '../apps/gateway/mcp-profiles.js';
import { readConfig } from '../packages/core/config.js';
import { Conflict, digest, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import {
  SchemaSemanticIndex,
  discoverOntology,
  discoverOntologyHybrid,
  taskCatalogueScope,
} from '../packages/runtime/agent-catalogue.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { executeOntologySql } from '../packages/runtime/ontology-sql.js';
import { analyzeScenarioImpact } from '../packages/runtime/scenario-impact.js';
import { Scenarios } from '../packages/runtime/scenarios.js';

const publisher: Principal = {
  owner: 'user:publisher-154',
  scopes: ['ontology:read', 'ontology:write', 'ontology:publish', 'ontology:admin'],
};
const operator: Principal = {
  owner: 'user:operator-154',
  scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
};
const reviewer: Principal = {
  owner: 'user:reviewer-154',
  scopes: ['ontology:read', 'ontology:write'],
};

function buildRiskOntologyDoc(version = '1.0.0', extraDealDescription = ''): OntologyDocument {
  return {
    id: 'OsV2Parity154',
    version,
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'Account',
        displayName: 'Enterprise Account',
        description: 'Customer organization with credit limits and conditional derived pipeline risk metrics',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Account ID', schema: { type: 'string' }, required: true },
          name: { description: 'Account name', schema: { type: 'string' }, required: true },
          baseCreditLimit: { description: 'Standard credit limit', schema: { type: 'number' }, required: true },
          customCreditLimit: { description: 'Optional override credit limit', schema: { type: 'number' }, required: false },
          effectiveCreditLimit: {
            description: 'Coalesced custom or base credit limit',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'coalesce',
              value: { op: 'property', property: 'customCreditLimit' },
              fallback: { op: 'property', property: 'baseCreditLimit' },
            },
          },
          localLimitBand: {
            description: 'Local case expression over stored credit limits (SQL-compilable)',
            schema: { type: 'string' },
            required: false,
            derived: {
              op: 'case',
              branches: [
                {
                  when: {
                    op: 'compare',
                    comparator: 'gte',
                    left: {
                      op: 'coalesce',
                      value: { op: 'property', property: 'customCreditLimit' },
                      fallback: { op: 'property', property: 'baseCreditLimit' },
                    },
                    right: { op: 'literal', value: 100_000 },
                  },
                  then: { op: 'literal', value: 'ENTERPRISE' },
                },
              ],
              else: { op: 'literal', value: 'STANDARD' },
            },
          },
          silentNegotiationCount: {
            description: 'Count of linked Deals in negotiation marked isSilent=true',
            schema: { type: 'integer' },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'deals' }],
              where: {
                stage: 'negotiation',
                isSilent: true,
              },
              aggregate: 'count',
            },
          },
          silentNegotiationExposure: {
            description: 'Total exposure across silent negotiation Deals (0 when none)',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'coalesce',
              value: {
                op: 'linked',
                path: [{ link: 'deals' }],
                where: {
                  stage: 'negotiation',
                  isSilent: true,
                },
                aggregate: 'sum',
                property: 'amount',
              },
              fallback: { op: 'literal', value: 0 },
            },
          },
          isOverCreditLimit: {
            description: 'Whether silent negotiation exposure exceeds effective credit limit',
            schema: { type: 'boolean' },
            required: false,
            derived: {
              op: 'compare',
              comparator: 'gt',
              left: { op: 'property', property: 'silentNegotiationExposure' },
              right: { op: 'property', property: 'effectiveCreditLimit' },
            },
          },
          riskTier: {
            description: 'Categorical risk tier computed via multi-branch case expression',
            schema: { type: 'string' },
            required: false,
            derived: {
              op: 'case',
              branches: [
                {
                  when: {
                    op: 'compare',
                    comparator: 'gte',
                    left: { op: 'property', property: 'silentNegotiationExposure' },
                    right: { op: 'literal', value: 100_000 },
                  },
                  then: { op: 'literal', value: 'CRITICAL' },
                },
                {
                  when: {
                    op: 'compare',
                    comparator: 'gte',
                    left: { op: 'property', property: 'silentNegotiationCount' },
                    right: { op: 'literal', value: 1 },
                  },
                  then: { op: 'literal', value: 'ELEVATED' },
                },
              ],
              else: { op: 'literal', value: 'HEALTHY' },
            },
          },
        },
        interfaces: {},
      },
      {
        apiName: 'Deal',
        displayName: 'Commercial Opportunity Deal',
        description: `Sales opportunity pipeline deal tracking stage, amount, and outreach silence status${extraDealDescription}`,
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'Deal ID', schema: { type: 'string' }, required: true },
          title: { description: 'Deal title', schema: { type: 'string' }, required: true },
          stage: { description: 'Pipeline stage', schema: { type: 'string' }, required: true },
          amount: { description: 'Deal value', schema: { type: 'number' }, required: true },
          isSilent: { description: 'Whether prospect outreach is silent/overdue', schema: { type: 'boolean' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'RecurringSubscription',
        displayName: 'Recurring Billing Subscription',
        description: 'SaaS or vendor recurring billing renewal contract and payment alert tracker',
        primaryKey: 'id',
        titleProperty: 'serviceName',
        properties: {
          id: { description: 'Subscription ID', schema: { type: 'string' }, required: true },
          serviceName: { description: 'Vendor service name', schema: { type: 'string' }, required: true },
          monthlyFee: { description: 'Monthly fee USD', schema: { type: 'number' }, required: true },
        },
        interfaces: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'AccountDeals',
        description: 'Account owns commercial Deals',
        from: { type: 'Account', name: 'deals', cardinality: 'many' },
        to: { type: 'Deal', name: 'account', cardinality: 'one' },
      },
    ],
    functionTypes: [
      {
        apiName: 'ValidateAccountProposal',
        description: 'Validate an Account proposal before human review',
        parameters: {
          type: 'object',
          properties: {
            account: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
          },
          required: ['account'],
          additionalProperties: false,
        },
        returns: { type: 'object', properties: { valid: { type: 'boolean' } }, required: ['valid'] },
        edits: false,
      },
    ],
    actionTypes: [
      {
        apiName: 'EscalateDealOutreach',
        description: 'Update a Deal stage, amount, and silence flag during outreach follow-up review',
        parameters: {
          type: 'object',
          properties: {
            deal: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
            expectedRevision: { type: 'integer', minimum: 1 },
            amount: { type: 'number' },
            isSilent: { type: 'boolean' },
            stage: { type: 'string' },
          },
          required: ['deal', 'expectedRevision', 'amount', 'isSilent', 'stage'],
          additionalProperties: false,
        },
        objectParameters: { deal: 'Deal' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'deal' },
            expectedRevision: { parameter: 'expectedRevision' },
            properties: {
              amount: { parameter: 'amount' },
              isSilent: { parameter: 'isSilent' },
              stage: { parameter: 'stage' },
            },
          },
        ],
        result: { type: 'Deal', id: { parameter: 'deal', path: ['id'] } },
      },
      {
        apiName: 'MergeAccountRiskScenario',
        description: 'Merge an approved Account/Deal risk Scenario into live Ontology state',
        parameters: {
          type: 'object',
          properties: {
            scenarioId: { type: 'string', format: 'uuid' },
            revision: { type: 'integer', minimum: 1 },
            anchor: {
              type: 'object',
              properties: { type: { type: 'string' }, id: { type: 'string' } },
              required: ['type', 'id'],
              additionalProperties: false,
            },
          },
          required: ['scenarioId', 'revision', 'anchor'],
          additionalProperties: false,
        },
        objectParameters: { anchor: 'Account' },
        submissionCriteria: [],
        rules: [
          {
            op: 'applyScenario',
            scenario: { parameter: 'scenarioId' },
            expectedRevision: { parameter: 'revision' },
            objectTypes: ['Deal'],
            linkTypes: ['AccountDeals'],
          },
        ],
        result: { type: 'Account', id: { parameter: 'anchor', path: ['id'] } },
      },
    ],
    dataSources: [],
  };
}

test('154.1: OSv2 Derived Properties (linked.where, coalesce, compare, case, scalar literals), DataFusion pushdown, SQL & What-If Impact ripple', async () => {
  // 1. Static validation rejects type-mismatched case branches or non-boolean conditions
  const badCaseDoc = buildRiskOntologyDoc();
  (badCaseDoc.objectTypes[0]!.properties.riskTier!.derived as unknown as Record<string, unknown>) = {
    op: 'case',
    branches: [{ when: { op: 'literal', value: 'not-a-bool' }, then: { op: 'literal', value: 'HIGH' } }],
    else: { op: 'literal', value: 'LOW' },
  };
  assert.throws(() => new Ontology(badCaseDoc), /boolean/i);

  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection, 'EIGOS_TEST_DATABASE_URL is required');
  const schema = 'eigos_154_1_' + randomUUID().replaceAll('-', '');
  const db = new Database(connection, schema);
  await db.initialize();

  try {
    const doc = buildRiskOntologyDoc();
    const metadata = new Metadata(db, doc.id);
    const runtime = assembleRuntime(
      db,
      buildRiskOntologyDoc().functionTypes,
      new Map([['ValidateAccountProposal', async () => ({ valid: true })]]),
      new Map(),
    );
    await setGrants(db, publisher.owner, [{ resource: doc.id, permission: 'manage_definition' }]);
    const pubAccess = await Access.load(db, publisher);
    const model = await metadata.publish(doc, runtime, pubAccess);

    await setGrants(db, operator.owner, businessGrants(model));
    const opAccess = await Access.load(db, operator);
    const graph = new Objects(db, model, opAccess);
    const sets = new ObjectSets(db);
    const scenarios = new Scenarios(db);

    await graph.create(
      { type: 'Account', id: 'ACC-1' },
      { id: 'ACC-1', name: 'Apex Maritime', baseCreditLimit: 50_000, customCreditLimit: 90_000 },
    );
    await graph.create(
      { type: 'Account', id: 'ACC-2' },
      { id: 'ACC-2', name: 'Beacon Robotics', baseCreditLimit: 150_000 },
    );
    await graph.create(
      { type: 'Account', id: 'ACC-3' },
      { id: 'ACC-3', name: 'Citadel Bio', baseCreditLimit: 100_000, customCreditLimit: 200_000 },
    );

    await graph.create(
      { type: 'Deal', id: 'DEAL-1' },
      { id: 'DEAL-1', title: 'Fleet Sensor Expansion', stage: 'negotiation', amount: 120_000, isSilent: true },
    );
    await graph.create(
      { type: 'Deal', id: 'DEAL-2' },
      { id: 'DEAL-2', title: 'Annual Renewal', stage: 'closed_won', amount: 80_000, isSilent: true },
    );
    await graph.create(
      { type: 'Deal', id: 'DEAL-3' },
      { id: 'DEAL-3', title: 'Factory Digital Twin', stage: 'negotiation', amount: 40_000, isSilent: true },
    );
    await graph.create(
      { type: 'Deal', id: 'DEAL-4' },
      { id: 'DEAL-4', title: 'Edge Inference Pilot', stage: 'negotiation', amount: 70_000, isSilent: false },
    );

    await graph.link({ type: 'AccountDeals', from: { type: 'Account', id: 'ACC-1' }, to: { type: 'Deal', id: 'DEAL-1' } });
    await graph.link({ type: 'AccountDeals', from: { type: 'Account', id: 'ACC-1' }, to: { type: 'Deal', id: 'DEAL-2' } });
    await graph.link({ type: 'AccountDeals', from: { type: 'Account', id: 'ACC-2' }, to: { type: 'Deal', id: 'DEAL-3' } });
    await graph.link({ type: 'AccountDeals', from: { type: 'Account', id: 'ACC-2' }, to: { type: 'Deal', id: 'DEAL-4' } });

    const allAccounts = await sets.evaluate(await Access.load(db, operator), model, {
      set: { op: 'query', query: { type: 'Account', orderBy: [{ property: 'id', direction: 'asc' }] } },
      limit: 10,
    });
    assert.deepEqual(
      allAccounts.items.map(a => ({
        id: a.ref.id,
        limit: a.properties.effectiveCreditLimit,
        band: a.properties.localLimitBand,
        cnt: a.properties.silentNegotiationCount,
        exp: a.properties.silentNegotiationExposure,
        over: a.properties.isOverCreditLimit,
        tier: a.properties.riskTier,
      })),
      [
        { id: 'ACC-1', limit: 90_000, band: 'STANDARD', cnt: 1, exp: 120_000, over: true, tier: 'CRITICAL' },
        { id: 'ACC-2', limit: 150_000, band: 'ENTERPRISE', cnt: 1, exp: 40_000, over: false, tier: 'ELEVATED' },
        { id: 'ACC-3', limit: 200_000, band: 'ENTERPRISE', cnt: 0, exp: 0, over: false, tier: 'HEALTHY' },
      ],
    );

    // Filter ObjectSet by derived string `riskTier` and derived boolean `isOverCreditLimit`
    const criticalOnly = await sets.evaluate(await Access.load(db, operator), model, {
      set: {
        op: 'query',
        query: {
          type: 'Account',
          where: {
            riskTier: 'CRITICAL',
            isOverCreditLimit: true,
          },
        },
      },
      limit: 10,
    });
    assert.deepEqual(criticalOnly.items.map(i => i.ref.id), ['ACC-1']);

    // Group & aggregate ObjectSet by derived `riskTier` and sum derived `silentNegotiationExposure`
    const grouped = await sets.aggregate(await Access.load(db, operator), model, {
      set: { op: 'query', query: { type: 'Account' } },
      groupBy: ['riskTier'],
      metrics: {
        accountCount: { op: 'count' },
        totalExposure: { op: 'sum', property: 'silentNegotiationExposure' },
      },
    });
    const byTier = new Map(
      grouped.items.map(g => [String((g.group as Record<string, unknown>).riskTier), g.metrics]),
    );
    assert.deepEqual(byTier.get('CRITICAL'), { accountCount: 1, totalExposure: 120_000 });
    assert.deepEqual(byTier.get('ELEVATED'), { accountCount: 1, totalExposure: 40_000 });
    assert.deepEqual(byTier.get('HEALTHY'), { accountCount: 1, totalExposure: 0 });

    // Ontology SQL over local `coalesce` + `compare` + `case` derived columns (`effectiveCreditLimit`, `localLimitBand`)
    if (process.env.EIGOS_KERNEL_BIN) {
      const sqlAccess = await Access.load(db, operator);
      const sqlRes = await executeOntologySql({
        db,
        model,
        access: sqlAccess,
        graph: new Objects(db, model, sqlAccess),
        query: 'SELECT "localLimitBand", count(*) AS n, sum("effectiveCreditLimit") AS total_limit FROM "Account" GROUP BY "localLimitBand" ORDER BY "localLimitBand"',
      });
      assert.deepEqual(sqlRes.rows, [
        { localLimitBand: 'ENTERPRISE', n: 2, total_limit: 350_000 },
        { localLimitBand: 'STANDARD', n: 1, total_limit: 90_000 },
      ]);
    }

    // What-If Scenario Impact ripple: DEAL-4 on ACC-2 goes silent (false -> true) and increases amount (70k -> 130k)
    const sc = await scenarios.create(await Access.load(db, operator), model, {
      requestId: 'sc-deal4-silence',
      name: 'DEAL-4 Extended Silence What-If',
    });
    const scView = await scenarios.view(await Access.load(db, operator), model, sc.id);
    await runtime.actions.apply(
      await Access.load(db, operator),
      scView,
      'EscalateDealOutreach',
      {
        deal: { type: 'Deal', id: 'DEAL-4' },
        expectedRevision: 1,
        amount: 130_000,
        isSilent: true,
        stage: 'negotiation',
      },
      'stage-deal4-silent',
    );

    const impact = await analyzeScenarioImpact(db, await Access.load(db, operator), model, scenarios, {
      scenarioId: sc.id,
      maxAffectedObjects: 50,
      includeUnchangedDerived: false,
    });
    const acc2Impact = impact.derivedImpacts.find(d => d.ref.id === 'ACC-2');
    assert.ok(acc2Impact, 'ACC-2 should be discovered as a ripple-impacted parent Account');
    assert.equal(acc2Impact.directlyEdited, false);
    const tierDiff = acc2Impact.properties.find(p => p.property === 'riskTier');
    const overDiff = acc2Impact.properties.find(p => p.property === 'isOverCreditLimit');
    const expDiff = acc2Impact.properties.find(p => p.property === 'silentNegotiationExposure');
    assert.deepEqual(tierDiff, {
      property: 'riskTier',
      before: 'ELEVATED',
      after: 'CRITICAL',
      delta: null,
      percentChange: null,
    });
    assert.deepEqual(overDiff, {
      property: 'isOverCreditLimit',
      before: false,
      after: true,
      delta: null,
      percentChange: null,
    });
    assert.deepEqual(expDiff, {
      property: 'silentNegotiationExposure',
      before: 40_000,
      after: 170_000,
      delta: 130_000,
      percentChange: 325,
    });
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  }
});

test('154.2: Cross-release HITL Scenario review/approval/merge continuity & zero-downtime allowLiveApprovals online upgrade', async t => {
  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection, 'EIGOS_TEST_DATABASE_URL is required');
  const schema = 'eigos_154_2_' + randomUUID().replaceAll('-', '');
  const db = new Database(connection, schema);
  await db.initialize();

  try {
    const docV1 = buildRiskOntologyDoc('1.0.0');
    const metadata = new Metadata(db, docV1.id);
    const runtime = assembleRuntime(
      db,
      buildRiskOntologyDoc().functionTypes,
      new Map([['ValidateAccountProposal', async () => ({ valid: true })]]),
      new Map(),
    );
    await setGrants(db, publisher.owner, [{ resource: docV1.id, permission: 'manage_definition' }]);
    const pubAccess = await Access.load(db, publisher);
    const modelV1 = await metadata.publish(docV1, runtime, pubAccess);

    await setGrants(db, operator.owner, businessGrants(modelV1, true));
    await setGrants(db, reviewer.owner, businessGrants(modelV1, true));

    const opGraphV1 = new Objects(db, modelV1, await Access.load(db, operator));
    await opGraphV1.create(
      { type: 'Account', id: 'ACC-HITL' },
      { id: 'ACC-HITL', name: 'Horizon Logistics', baseCreditLimit: 100_000 },
    );
    await opGraphV1.create(
      { type: 'Deal', id: 'DEAL-HITL' },
      { id: 'DEAL-HITL', title: 'Global Port Automation', stage: 'negotiation', amount: 85_000, isSilent: false },
    );
    await opGraphV1.link({
      type: 'AccountDeals',
      from: { type: 'Account', id: 'ACC-HITL' },
      to: { type: 'Deal', id: 'DEAL-HITL' },
    });

    const scenarios = new Scenarios(db);

    // 1) Create an in-review HITL Scenario on v1.0.0 AND a separate unreviewed draft Scenario on v1.0.0
    const hitlSc = await scenarios.create(await Access.load(db, operator), modelV1, {
      requestId: 'hitl-sc-v1',
      name: 'HITL Outreach Proposal Authored on v1.0.0',
    });
    const hitlViewV1 = await scenarios.view(await Access.load(db, operator), modelV1, hitlSc.id);
    await runtime.actions.apply(
      await Access.load(db, operator),
      hitlViewV1,
      'EscalateDealOutreach',
      {
        deal: { type: 'Deal', id: 'DEAL-HITL' },
        expectedRevision: 1,
        amount: 140_000,
        isSilent: true,
        stage: 'negotiation',
      },
      'hitl-edit-v1',
    );
    const hitlInfoV1 = await scenarios.inspect(await Access.load(db, operator), modelV1, hitlSc.id);
    await scenarios.inviteReviewers(
      await Access.load(db, operator),
      modelV1,
      hitlSc.id,
      hitlInfoV1.revision,
      [reviewer.owner],
    );

    // Also create a workflow_runs waiting-approval row bound to a proposal Scenario on modelV1
    const wfRunId = randomUUID();
    const wfTaskId = randomUUID();
    const opAccessForWf = await Access.load(db, operator);
    const wfSc = await db.transaction(tx =>
      scenarios.create(
        opAccessForWf,
        modelV1,
        {
          requestId: 'wf-hitl-sc-v1',
          name: 'Workflow HITL Proposal on v1.0.0',
        },
        undefined,
        { client: tx, runId: wfRunId, reviewers: [reviewer.owner] },
      ),
    );
    const wfViewV1 = await scenarios.view(await Access.load(db, operator), modelV1, wfSc.id);
    await runtime.actions.apply(
      await Access.load(db, operator),
      wfViewV1,
      'EscalateDealOutreach',
      {
        deal: { type: 'Deal', id: 'DEAL-HITL' },
        expectedRevision: 1,
        amount: 110_000,
        isSilent: true,
        stage: 'negotiation',
      },
      'wf-hitl-edit-v1',
    );
    const wfBody = {
      name: 'SilentDealProposalWf',
      targetType: 'Account',
      steps: [],
      proposal: {
        name: 'proposeOutreachEscalation',
        mergeAction: 'MergeAccountRiskScenario',
        mergeObjectParameter: 'anchor',
        goal: 'Propose outreach escalation',
        actions: ['EscalateDealOutreach'],
        functions: [],
        validation: { function: 'ValidateAccountProposal', objectParameter: 'account' },
        reviewers: [reviewer.owner],
        timeoutSeconds: 3600,
        maxToolCalls: 12,
      },
    };
    const cogContext = {
      name: 'proposeOutreachEscalation',
      goal: 'Propose outreach escalation',
      actions: ['EscalateDealOutreach'],
      functions: [],
      validation: { function: 'ValidateAccountProposal', objectParameter: 'account' },
      maxToolCalls: 12,
      runId: wfRunId,
      scenarioId: wfSc.id,
      object: { type: 'Account', id: 'ACC-HITL' },
      revision: 1,
    };
    const cogEvidence = [
      {
        read: { kind: 'pa', requestId: randomUUID() },
        view: 'live',
        step: 0,
        offset: 0,
        fingerprint: '0'.repeat(64),
        refs: [],
      },
    ];
    await db.query(
      `INSERT INTO ${db.schema}.tasks
         (id, owner, ontology, request_id, input_digest, input, release, scopes, state, cognitive_context, cognitive_evidence)
       VALUES ($1, $2, $3, 'wf-prop-task-1', 'task-digest-1', '{"message":"proposal"}'::jsonb, $4, '["ontology:read","ontology:write"]'::jsonb, 'completed', $5::jsonb, $6::jsonb)`,
      [wfTaskId, operator.owner, docV1.id, modelV1.release, JSON.stringify(cogContext), JSON.stringify(cogEvidence)],
    );
    await db.query(
      `INSERT INTO ${db.schema}.workflow_runs
         (id, owner, ontology, release, request_id, digest, workflow_id, body, object_ref, scopes, state, proposal_task, proposal_scenario, proposal_deadline)
       VALUES ($1, $2, $3, $4, 'wf-run-req-1', 'wf-run-digest-1', NULL, $5::jsonb, '{"type":"Account","id":"ACC-HITL"}'::jsonb, '["ontology:read","ontology:write"]'::jsonb, 'waiting-approval', $6, $7, now() + interval '24 hours')`,
      [wfRunId, operator.owner, docV1.id, modelV1.release, JSON.stringify(wfBody), wfTaskId, wfSc.id],
    );

    const draftSc = await scenarios.create(await Access.load(db, operator), modelV1, {
      requestId: 'draft-sc-v1',
      name: 'Unreviewed Draft Scenario on v1.0.0',
    });

    // 2) Default `{ online: true }` (without allowLiveApprovals) still blocks when waiting-approval run exists on live release
    const docV2 = buildRiskOntologyDoc('1.1.0', ' (v1.1 enriched metadata)');
    docV2.functionTypes.push({
      apiName: 'SummarizePortfolioOverview',
      description: 'New v1.1 executive summary helper (changes bindings.functions without touching waiting-approval workflow)',
      parameters: { type: 'object', properties: {}, additionalProperties: false },
      returns: { type: 'object' },
    });
    const runtimeV2 = assembleRuntime(
      db,
      docV2.functionTypes,
      new Map<string, () => Promise<unknown>>([
        ['ValidateAccountProposal', async () => ({ valid: true })],
        ['SummarizePortfolioOverview', async () => ({ ok: true })],
      ]),
      new Map(),
    );
    await assert.rejects(
      metadata.publish(docV2, runtimeV2, await Access.load(db, publisher), undefined, {
        online: true,
      }),
      Conflict,
    );

    // 3) Opt-in `{ online: true, allowLiveApprovals: true }` performs zero-downtime online activation even when unrelated JS function bindings change!
    const modelV2 = await metadata.publish(docV2, runtimeV2, await Access.load(db, publisher), undefined, {
      online: true,
      allowLiveApprovals: true,
    });
    assert.notEqual(modelV2.release, modelV1.release);
    assert.equal(modelV2.projection, modelV1.projection);

    await setGrants(db, operator.owner, businessGrants(modelV2, true));
    await setGrants(db, reviewer.owner, businessGrants(modelV2, true));

    // Verify scenarios.release in PostgreSQL remained immutable on modelV1.release!
    const rawScRow = (
      await db.query<{ release: string }>(`SELECT release FROM ${db.schema}.scenarios WHERE id = $1`, [hitlSc.id])
    ).rows[0];
    assert.equal(rawScRow?.release, modelV1.release);

    // Unreviewed draft Scenario STILL fails closed on view() after release upgrade!
    await assert.rejects(
      scenarios.view(await Access.load(db, operator), modelV2, draftSc.id),
      /another publication/,
    );

    // 4) Reviewer can directly list, inspect, analyze impact, approve, and operator can merge `hitlSc` on `modelV2` WITHOUT continueScenario!
    const pending = await scenarios.pendingReviews(await Access.load(db, reviewer), modelV2, 1);
    const foundPending = pending.items.find(item => item.id === hitlSc.id) as
      | { id: string; authoredRelease?: string }
      | undefined;
    const foundWfPending = pending.items.find(item => item.id === wfSc.id) as
      | { id: string; authoredRelease?: string }
      | undefined;
    assert.ok(foundPending, 'Compatible ancestor HITL review Scenario must appear in pendingReviews');
    assert.ok(foundWfPending, 'Compatible ancestor Workflow waiting-approval Scenario must appear in pendingReviews');
    assert.equal(foundPending.authoredRelease, modelV1.release);
    assert.equal(foundWfPending.authoredRelease, modelV1.release);

    // A matching parent digest and projection must not admit a different ontology.
    const parentOntology = (id: string) => db.query(
      `UPDATE ${db.schema}.releases SET body=jsonb_set(body,'{id}',to_jsonb($2::text)) WHERE digest=$1`,
      [modelV1.release, id]);
    await parentOntology('AnotherOntology');
    try {
      const foreign = await scenarios.pendingReviews(await Access.load(db, reviewer), modelV2, 1);
      assert.ok(!foreign.items.some(item => item.id === wfSc.id || item.id === hitlSc.id));
      await assert.rejects(scenarios.inspectReview(await Access.load(db, reviewer), modelV2, wfSc.id),
        /Scenario review is unavailable/);
    } finally {
      await parentOntology(modelV1.document.id);
    }

    // A legacy proposal recorded each stored read separately, including duplicate observations.
    const graph = new Objects(db, modelV2, await Access.load(db, operator));
    const facts = [];
    for (let i = 0; i < 24; i++) {
      const ref = { type: 'Account', id: 'evidence-' + i };
      await graph.create(ref, { id: ref.id, name: ref.id, baseCreditLimit: 1_000 });
      const value = await graph.readStored(ref);
      facts.push({ read: { kind: 'stored', ref }, view: 'scenario', step: 0, offset: 0,
        fingerprint: digest({ value }), refs: [{ ref, revision: value.revision }] });
    }
    const setEvidence = (rows: unknown[]) => db.query(
      `UPDATE ${db.schema}.tasks SET cognitive_evidence=$2::jsonb WHERE id=$1`, [wfTaskId, JSON.stringify(rows)]);
    const inspect = async () => scenarios.inspectReview(await Access.load(db, reviewer), modelV2, wfSc.id);
    await setEvidence([facts[0]]);
    const queries = t.mock.method(db, 'query');
    const reads = t.mock.method(db, 'readQuery');
    const calls = () => queries.mock.callCount() + reads.mock.callCount();
    assert.equal((await inspect()).evidenceChanged, false);
    const single = calls();
    await setEvidence([...facts, facts[0]]);
    const start = calls();
    const packet = await inspect();
    const many = calls() - start;
    t.diagnostic(`database calls for one vs 25 observations: ${single} vs ${many}`);
    assert.equal(packet.evidenceChanged, false);
    assert.equal(packet.evidence?.length, facts.length);
    assert.ok(many <= single + 5, `database calls for one vs 25 observations: ${single} vs ${many}`);
    await setEvidence([...facts, { ...facts[0], fingerprint: '0'.repeat(64) }]);
    assert.equal((await inspect()).evidenceChanged, true);
    await setEvidence(cogEvidence);
    reads.mock.restore();
    queries.mock.restore();

    const reviewPacket = (await scenarios.inspectReview(
      await Access.load(db, reviewer),
      modelV2,
      hitlSc.id,
    )) as { revision: number; snapshot: string; conflicts: boolean; authoredRelease?: string };
    assert.equal(reviewPacket.conflicts, false);
    assert.equal(reviewPacket.authoredRelease, modelV1.release);

    const impactV2 = await analyzeScenarioImpact(db, await Access.load(db, operator), modelV2, scenarios, {
      scenarioId: hitlSc.id,
    });
    const accImpact = impactV2.derivedImpacts.find(d => d.ref.id === 'ACC-HITL');
    assert.ok(accImpact);
    assert.equal(accImpact.properties.find(p => p.property === 'riskTier')?.after, 'CRITICAL');

    const approved = await scenarios.approveReview(
      await Access.load(db, reviewer),
      modelV2,
      hitlSc.id,
      reviewPacket.revision,
      reviewPacket.snapshot,
    );
    assert.equal(approved.approved, true);

    // Merge directly into live modelV2 via declarative applyScenario Action!
    await runtime.actions.apply(
      await Access.load(db, operator),
      modelV2,
      'MergeAccountRiskScenario',
      { scenarioId: hitlSc.id, revision: approved.revision, anchor: { type: 'Account', id: 'ACC-HITL' } },
      'merge-hitl-on-v2',
    );

    // Verify live Deal & Account derived properties updated on modelV2!
    const liveAccAfter = await new Objects(db, modelV2, await Access.load(db, operator)).read({
      type: 'Account',
      id: 'ACC-HITL',
    });
    assert.equal(liveAccAfter.properties.silentNegotiationExposure, 140_000);
    assert.equal(liveAccAfter.properties.riskTier, 'CRITICAL');

    // 5) Fail-closed incompatibility check: stage a review Scenario on modelV2, then publish v1.2.0 with a breaking Action parameter change
    const incompatSc = await scenarios.create(await Access.load(db, operator), modelV2, {
      requestId: 'hitl-sc-incompat-v2',
      name: 'HITL Review Before Breaking Action Change',
    });
    const incompatViewV2 = await scenarios.view(await Access.load(db, operator), modelV2, incompatSc.id);
    await runtime.actions.apply(
      await Access.load(db, operator),
      incompatViewV2,
      'EscalateDealOutreach',
      {
        deal: { type: 'Deal', id: 'DEAL-HITL' },
        expectedRevision: 2,
        amount: 145_000,
        isSilent: true,
        stage: 'negotiation',
      },
      'hitl-edit-incompat-v2',
    );
    const incompatInfoV2 = await scenarios.inspect(await Access.load(db, operator), modelV2, incompatSc.id);
    await scenarios.inviteReviewers(
      await Access.load(db, operator),
      modelV2,
      incompatSc.id,
      incompatInfoV2.revision,
      [reviewer.owner],
    );

    const docV3Incompatible = buildRiskOntologyDoc('1.2.0');
    const actionParams = docV3Incompatible.actionTypes[0]!.parameters as {
      properties: Record<string, unknown>;
      required: string[];
    };
    actionParams.properties.escalationReason = { type: 'string', minLength: 1 };
    actionParams.required = [...actionParams.required, 'escalationReason'];
    await db.query(`UPDATE ${db.schema}.workflow_runs SET state = 'cancelled' WHERE id = $1`, [wfRunId]);
    const modelV3 = await metadata.publish(docV3Incompatible, runtime, await Access.load(db, publisher));
    await setGrants(db, reviewer.owner, businessGrants(modelV3, true));

    const pendingOnV3 = await scenarios.pendingReviews(await Access.load(db, reviewer), modelV3, 1);
    assert.equal(
      pendingOnV3.items.some(item => item.id === incompatSc.id),
      false,
      'Incompatible ancestor review Scenario must be excluded from pendingReviews',
    );
    await assert.rejects(
      scenarios.inspectReview(await Access.load(db, reviewer), modelV3, incompatSc.id),
      /Scenario review is unavailable/,
    );
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  }
});

test('154.3: Hybrid Lexical + Bilingual Concept + Vector RRF Ontology Discovery & MCP agent-core surface', async () => {
  const doc = buildRiskOntologyDoc('1.0.0');
  const model = new Ontology(doc);

  // 1) Bilingual Chinese operational query with zero English apiName substring still discovers Deal & EscalateDealOutreach!
  const zhResult = discoverOntology(model, doc, { query: '哪些客户商机沉默未回复有逾期风险' });
  const zhNames = zhResult.resources.map(r => r.apiName);
  assert.ok(zhNames.includes('Deal'), `Expected Deal in ${JSON.stringify(zhNames)}`);
  assert.ok(
    zhNames.includes('EscalateDealOutreach') || zhNames.includes('Account'),
    `Expected outreach/account resource in ${JSON.stringify(zhNames)}`,
  );

  // 2) Subscription / billing Chinese query discovers RecurringSubscription
  const subResult = discoverOntology(model, doc, { query: '取消订阅续费账单扣款' });
  assert.equal(subResult.resources[0]?.apiName, 'RecurringSubscription');

  // 3) Exact apiName mention always ranks #1
  const exactResult = discoverOntology(model, doc, { query: 'Please run EscalateDealOutreach now' });
  assert.equal(exactResult.resources[0]?.apiName, 'EscalateDealOutreach');

  // 4) Unrelated gibberish query returns empty (zero false-positive noise)
  const noiseResult = discoverOntology(model, doc, { query: 'zzzzxqwv999nonexistent' });
  assert.deepEqual(noiseResult.resources, []);

  // 5) Dense Vector Embedding RRF via SchemaSemanticIndex + discoverOntologyHybrid boosts target resource
  const index = await SchemaSemanticIndex.build(doc, texts =>
    texts.map(t => (t.includes('RecurringSubscription') ? [0.99, 0.05, 0.0] : [0.01, 0.99, 0.0])),
  );
  const hybridVecResult = await discoverOntologyHybrid(
    model,
    doc,
    { query: 'opaque codename zephyr contract' },
    {
      index,
      embedQuery: async () => [1.0, 0.0, 0.0],
    },
  );
  assert.equal(hybridVecResult.resources[0]?.apiName, 'RecurringSubscription');

  // 6) taskCatalogueScope expands matched action's supporting objectParameters automatically
  const scope = taskCatalogueScope(
    model,
    { canDefine: () => true },
    { requestId: 'req-1', message: '帮我跟进沉默太久的客户商机' },
  );
  assert.equal(scope.include('objectType', 'Deal'), true);
  assert.equal(scope.readOnly, false);
  // With no profile or relevant matches, require exact discovery instead of listing unrelated Actions.
  const unmatched = taskCatalogueScope(
    model,
    { canDefine: () => true },
    { requestId: 'req-no-match', message: 'zzzzxqwv999nonexistent' },
  );
  assert.equal(unmatched.include('action', 'EscalateDealOutreach'), false);

  // 7) Verify MCP_AGENT_CORE_TOOLS includes all 4 new OSv2 tools on bare /mcp
  for (const expectedTool of [
    'ontology_evaluate_set',
    'ontology_aggregate_set',
    'ontology_execute_interface_action',
    'ontology_analyze_scenario_impact',
  ]) {
    assert.equal(MCP_AGENT_CORE_TOOLS.has(expectedTool), true, `Missing ${expectedTool} in MCP_AGENT_CORE_TOOLS`);
  }

  // Verify live HTTP bare /mcp exposes those 4 tools in agent-core
  const connection = process.env.EIGOS_TEST_DATABASE_URL;
  assert.ok(connection);
  const schema = 'eigos_154_3_' + randomUUID().replaceAll('-', '');
  const db = new Database(connection, schema);
  await db.initialize();
  try {
    const metadata = new Metadata(db, doc.id);
    const runtime = assembleRuntime(
      db,
      buildRiskOntologyDoc().functionTypes,
      new Map([['ValidateAccountProposal', async () => ({ valid: true })]]),
      new Map(),
    );
    await setGrants(db, publisher.owner, [{ resource: doc.id, permission: 'manage_definition' }]);
    const published = await metadata.publish(doc, runtime, await Access.load(db, publisher));
    await setGrants(db, operator.owner, businessGrants(published));

    const token = 'parity-154-token-'.repeat(3);
    const cfg = readConfig({
      DATABASE_URL: connection,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: token,
    });
    const host = createHostApp(
      cfg,
      db,
      { ...runtime, projectTaskResult: r => r },
      doc.id,
      async () => operator,
      undefined,
      { warmKernel: false, licenseGate: false },
    );
    const server = host.app.listen(0, '127.0.0.1');
    if (!server.listening) await once(server, 'listening');
    try {
      const port = (server.address() as AddressInfo).port;
      const mcpRes = await fetch(`http://127.0.0.1:${port}/mcp`, {
        method: 'POST',
        headers: {
          Authorization: `Bearer ${token}`,
          'Content-Type': 'application/json',
          Accept: 'application/json, text/event-stream',
        },
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list', params: {} }),
      });
      assert.equal(mcpRes.status, 200);
      const rawText = await mcpRes.text();
      const dataLine = rawText
        .split(/\r?\n/)
        .filter(l => l.startsWith('data:'))
        .map(l => l.slice(5).trim())
        .pop();
      const payload = JSON.parse(dataLine ?? rawText) as { result: { tools: { name: string }[] } };
      const toolNames = new Set(payload.result.tools.map(t => t.name));
      for (const expectedTool of [
        'ontology_evaluate_set',
        'ontology_aggregate_set',
        'ontology_execute_interface_action',
        'ontology_analyze_scenario_impact',
      ]) {
        assert.equal(toolNames.has(expectedTool), true, `Bare /mcp missing ${expectedTool}`);
      }
    } finally {
      await host.closeSubscriptions?.();
      server.closeAllConnections();
      await new Promise<void>(resolve => server.close(() => resolve()));
    }
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
    await db.close();
  }
});
