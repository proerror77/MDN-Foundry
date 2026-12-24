import test from 'node:test';
import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { readFileSync } from 'node:fs';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Ontology } from '../packages/ontology/model.js';
import { verifyCrossSolutionInterfaceCompatibility } from '../packages/ontology/interface-compatibility.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { CandidateBundles, analyzeImpactSchema, mergeBundlePolicies } from '../packages/runtime/candidate-bundles.js';
import { Metadata, type Bindings } from '../packages/runtime/metadata.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { ResourceCatalog } from '../packages/runtime/resource-catalog.js';
import { solutionEvaluationGuard } from '../packages/runtime/solution-evaluation-evidence.js';
import { foundryLinkTypeRid, foundryObjectSetRid, foundryDerivedPropertyRid } from '../packages/core/rid.js';
import { fixture } from './platform-fixture.js';

function forgeLinkImpactDocument(version = '1.0.0'): OntologyDocument {
  return {
    id: 'ForgeLinkImpact',
    version,
    objectTypes: [
      {
        apiName: 'Customer',
        displayName: 'Customer',
        description: 'Forge enterprise customer',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Customer ID', schema: { type: 'string' }, required: true },
          name: { description: 'Customer name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Contract',
        displayName: 'Contract',
        description: 'Customer delivery contract',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'Contract ID', schema: { type: 'string' }, required: true },
          title: { description: 'Contract title', schema: { type: 'string' }, required: true },
          deliverableCount: {
            description: 'Derived deliverable count via ContractHasDeliverable',
            schema: { type: 'number' },
            required: false,
            derived: {
              op: 'linked',
              path: [{ link: 'deliverables' }],
              aggregate: 'count',
            },
          },
        },
        interfaces: {
          TrackableContract: {
            properties: { id: 'id', title: 'title' },
            links: { deliverables: 'deliverables' },
            actions: {},
          },
        },
      },
      {
        apiName: 'Deliverable',
        displayName: 'Deliverable',
        description: 'Contract deliverable item',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'Deliverable ID', schema: { type: 'string' }, required: true },
          title: { description: 'Deliverable title', schema: { type: 'string' }, required: true },
          status: { description: 'Status', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
      {
        apiName: 'Acceptance',
        displayName: 'Acceptance',
        description: 'Customer acceptance record',
        primaryKey: 'id',
        titleProperty: 'summary',
        properties: {
          id: { description: 'Acceptance ID', schema: { type: 'string' }, required: true },
          summary: { description: 'Summary', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [
      {
        apiName: 'TrackableContract',
        description: 'Interface exposing contract deliverables link',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {
          deliverables: { target: 'Deliverable', cardinality: 'many', required: true },
        },
        actions: {},
      },
    ],
    linkTypes: [
      {
        apiName: 'CustomerHasContract',
        description: 'Customer owns contracts',
        from: { type: 'Customer', name: 'contracts', cardinality: 'many' },
        to: { type: 'Contract', name: 'customer', cardinality: 'one' },
      },
      {
        apiName: 'ContractHasDeliverable',
        description: 'Contract includes deliverables',
        from: { type: 'Contract', name: 'deliverables', cardinality: 'many' },
        to: { type: 'Deliverable', name: 'contract', cardinality: 'one' },
      },
      {
        apiName: 'DeliverableHasAcceptance',
        description: 'Deliverable corresponds to acceptance',
        from: { type: 'Deliverable', name: 'acceptances', cardinality: 'many' },
        to: { type: 'Acceptance', name: 'deliverable', cardinality: 'one' },
      },
    ],
    functionTypes: [
      {
        apiName: 'evaluateContractProgress',
        description: 'Computes contract progress from ContractHasDeliverable',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        dependencies: {
          linkTypes: ['ContractHasDeliverable'],
        },
      },
      {
        apiName: 'queryContractDeliverables',
        description: 'SQL query over Contract using ContractHasDeliverable',
        version: '1.0.0',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        dependencies: {
          objectTypes: ['Contract'],
          linkTypes: ['ContractHasDeliverable'],
        },
        implementation: {
          kind: 'ontology_sql',
          sql: 'SELECT id, title FROM Contract',
        },
      },
      {
        apiName: 'unrelatedHelper',
        description: 'Unrelated function',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        dependencies: {
          objectTypes: ['Customer'],
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'attachDeliverable',
        description: 'Links a Deliverable to a Contract',
        parameters: {
          type: 'object',
          properties: {
            contractId: { type: 'string' },
            deliverableId: { type: 'string' },
          },
          required: ['contractId', 'deliverableId'],
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'addLink',
            link: 'ContractHasDeliverable',
            from: { type: 'Contract', id: { parameter: 'contractId' } },
            to: { type: 'Deliverable', id: { parameter: 'deliverableId' } },
          },
        ],
        result: { type: 'Contract', id: { parameter: 'contractId' } },
      },
    ],
    agentProfiles: [
      {
        apiName: 'DeliveryCoordinator',
        terms: ['deliverable', 'contract'],
        links: ['ContractHasDeliverable'],
      },
    ],
    dataSources: [],
  };
}

test('P1-04 & P2-01: LinkType change impact propagates to derived properties, interfaces, functions, queries, actions, object sets, and agent profiles; 51+ UUID computeEndpoints accepted', async () => {
  const f = await fixture();
  try {
    const doc = forgeLinkImpactDocument('1.0.0');
    const ont = new Ontology(doc);
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const bindings: Bindings = {
      describe: () => ({
        functions: {
          evaluateContractProgress: 'evaluateContractProgress:v1',
          queryContractDeliverables: 'queryContractDeliverables:v1',
          unrelatedHelper: 'unrelatedHelper:v1',
        },
        sources: {},
      }),
    };
    const meta = new Metadata(f.db, doc.id);
    const model = await meta.publish(doc, bindings, f.publisher);

    const operator = 'forge-operator';
    await setGrants(f.db, operator, [
      ...businessGrants(ont),
      { resource: doc.id, permission: 'view_definition' },
      { resource: doc.id, permission: 'edit_definition' },
    ]);
    const access = await Access.load(f.db, { owner: operator, scopes: ['ontology:read', 'ontology:write'] });

    // Save a dynamic ObjectSet traversing ContractHasDeliverable (`deliverables`)
    const objectSets = new ObjectSets(f.db);
    const savedSet = await objectSets.save(access, model, {
      requestId: 'forge-contract-deliverables-set',
      name: 'ContractDeliverables',
      mode: 'dynamic',
      set: {
        op: 'traverse',
        set: { op: 'query', query: { type: 'Contract' } },
        path: [{ link: 'deliverables' }],
      },
    });

    const bundles = new CandidateBundles(f.db);

    // 1. Cardinality change on ContractHasDeliverable (NO changed Object properties!)
    const report = await bundles.analyzeImpact(access, model, {
      changedLinkTypes: [{ linkType: 'ContractHasDeliverable', changeKind: 'cardinality_changed' }],
    });
    assert.ok(report.affectedLinkTypes.includes('ContractHasDeliverable'));
    assert.ok(
      report.affectedDerivedProperties.some(p => p.objectType === 'Contract' && p.property === 'deliverableCount'),
      `expected Contract.deliverableCount derived property, got ${JSON.stringify(report.affectedDerivedProperties)}`,
    );
    assert.ok(report.affectedInterfaces.includes('TrackableContract'));
    assert.ok(report.affectedFunctions.includes('evaluateContractProgress'));
    assert.ok(report.affectedFunctions.includes('queryContractDeliverables'));
    assert.ok(!report.affectedFunctions.includes('unrelatedHelper'));
    assert.ok(report.affectedActions.includes('attachDeliverable'));
    assert.ok(report.affectedAgentProfiles.includes('DeliveryCoordinator'));
    assert.ok(
      report.affectedObjectSets.some(s => s.id === savedSet.id && s.name === 'ContractDeliverables'),
      `expected saved ObjectSet in affectedObjectSets, got ${JSON.stringify(report.affectedObjectSets)}`,
    );
    assert.ok(
      report.affectedQueries.some(q => q.kind === 'ontology_sql_function' && q.id === 'queryContractDeliverables'),
      `expected ontology_sql query in affectedQueries, got ${JSON.stringify(report.affectedQueries)}`,
    );
    assert.ok(
      report.affectedQueries.some(q => q.kind === 'saved_object_set' && q.id === savedSet.id),
      `expected dynamic ObjectSet in affectedQueries, got ${JSON.stringify(report.affectedQueries)}`,
    );
    assert.ok(
      report.affectedRids.some(r => r.includes('.link-type.ForgeLinkImpact.ContractHasDeliverable')),
      `expected link-type RID in affectedRids: ${JSON.stringify(report.affectedRids)}`,
    );
    assert.ok(
      report.affectedRids.some(r => r.includes(`.object-set.${savedSet.id}`)),
      `expected object-set RID in affectedRids: ${JSON.stringify(report.affectedRids)}`,
    );

    // 2. Removed / endpoint_changed / direction_changed link types all accepted and propagated
    for (const changeKind of ['removed', 'endpoint_changed', 'direction_changed'] as const) {
      const r = await bundles.analyzeImpact(access, model, {
        changedLinkTypes: [{ linkType: 'ContractHasDeliverable', changeKind }],
      });
      assert.ok(r.affectedLinkTypes.includes('ContractHasDeliverable'));
      assert.ok(r.affectedActions.includes('attachDeliverable'));
      assert.ok(r.affectedObjectSets.some(s => s.id === savedSet.id));
    }

    // 3. P2-01: 51 valid UUID compute endpoints are accepted (unified max=100)
    const endpoints51 = Array.from({ length: 51 }, () => randomUUID());
    const epReport = await bundles.analyzeImpact(access, model, {
      changedComputeEndpoints: endpoints51,
    });
    assert.equal(epReport.ontology, doc.id);

    // 4. Stage 7: ResourceCatalog Lineage connects LinkTypes -> DerivedProperties / Functions / Actions / ObjectSets / AgentProfiles
    const catalog = new ResourceCatalog(f.db);
    const linkRid = foundryLinkTypeRid(doc.id, 'ContractHasDeliverable');
    const lineage = await catalog.getResourceLineage(access, model, { rid: linkRid, direction: 'downstream', maxDepth: 4 });
    const downstreamRids = new Set(lineage.nodes.map(n => n.rid));
    assert.ok(downstreamRids.has(foundryDerivedPropertyRid(doc.id, 'Contract', 'deliverableCount')), 'LinkType downstream must include DerivedProperty');
    assert.ok(downstreamRids.has(foundryObjectSetRid(savedSet.id)), 'LinkType downstream must include saved ObjectSet');
    assert.ok(lineage.nodes.some(n => n.kind === 'function' && n.name === 'evaluateContractProgress'));
    assert.ok(lineage.nodes.some(n => n.kind === 'action' && n.name === 'attachDeliverable'));
    assert.ok(lineage.nodes.some(n => n.kind === 'agent-profile' && n.name === 'DeliveryCoordinator'));

    // 5. Stage 7: Cross-solution Interface contract compatibility detects breaking changes
    const compatibleReport = verifyCrossSolutionInterfaceCompatibility(doc, forgeLinkImpactDocument('1.1.0'));
    assert.equal(compatibleReport.compatible, true);
    assert.deepEqual(compatibleReport.violations, []);

    const breakingDoc = forgeLinkImpactDocument('2.0.0');
    breakingDoc.interfaceTypes[0]!.links.deliverables = { target: 'Deliverable', cardinality: 'one', required: true };
    const breakingReport = verifyCrossSolutionInterfaceCompatibility(doc, breakingDoc);
    assert.equal(breakingReport.compatible, false);
    assert.ok(
      breakingReport.violations.some(v => v.code === 'interface_link_cardinality_changed' && v.interfaceName === 'TrackableContract'),
      `expected interface_link_cardinality_changed violation, got ${JSON.stringify(breakingReport.violations)}`,
    );
    assert.ok(
      breakingReport.violations.some(v => v.code === 'implementation_link_incompatible' && v.objectType === 'Contract'),
      `expected implementation_link_incompatible violation, got ${JSON.stringify(breakingReport.violations)}`,
    );
  } finally {
    await f.close();
  }
});

test('P2-01: MDN-Foundry conforms to shared mdn-governance-contracts-v1 fixtures', () => {
  const contract = JSON.parse(
    readFileSync(
      new URL('../contracts/ontology-governance/mdn-governance-contracts-v1.json', import.meta.url),
      'utf8',
    ),
  );
  assert.equal(contract.contract, 'mdn-governance-contracts-v1');
  for (const validCase of contract.fixtures.analyzeChangeImpact.valid) {
    assert.doesNotThrow(() => analyzeImpactSchema.parse(validCase.payload), validCase.name);
  }
  for (const invalidCase of contract.fixtures.analyzeChangeImpact.invalid) {
    assert.throws(() => analyzeImpactSchema.parse(invalidCase.payload), invalidCase.name);
  }
  for (const validCase of contract.fixtures.solutionEvaluationGuard.valid) {
    assert.doesNotThrow(() => solutionEvaluationGuard.parse(validCase.payload), validCase.name);
  }
  for (const invalidCase of contract.fixtures.solutionEvaluationGuard.invalid) {
    assert.throws(() => solutionEvaluationGuard.parse(invalidCase.payload), invalidCase.name);
  }
});

test('Review regressions: policy scope preservation, polymorphic/action interface checks, chained derived RIDs, qualified nav impact', async () => {
  // 1. P1: Merging an unconditional policy with a scoped request preserves universal applicability
  const mergedUnconditional = mergeBundlePolicies(
    [{ policy: 'eval_gate' }],
    [{ policy: 'eval_gate', enforcedArtifactKinds: ['pipeline'] }],
  );
  assert.equal(mergedUnconditional[0]?.enforcedArtifactKinds, undefined);
  assert.equal(mergedUnconditional[0]?.enforcedChangeClasses, undefined);

  // Inherited policyConfig scope is unioned rather than replaced
  const mergedInherited = mergeBundlePolicies(
    [{ policy: 'eval_gate' }],
    [{ policy: 'eval_gate', enforcedArtifactKinds: ['pipeline'] }],
    { enforcedArtifactKinds: ['ontology_release'] },
  );
  assert.deepEqual(mergedInherited[0]?.enforcedArtifactKinds, ['ontology_release', 'pipeline']);

  // 2. P2: Polymorphic link target (concrete ObjectType implementing target Interface) is accepted
  const polyDoc: OntologyDocument = {
    id: 'PolyIfaceTest',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Item',
        displayName: 'Item',
        description: 'Concrete deliverable item',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        interfaces: {
          WorkUnit: { properties: { id: 'id', title: 'title' }, links: {}, actions: {} },
        },
      },
      {
        apiName: 'Plan',
        displayName: 'Plan',
        description: 'Plan owning concrete Items',
        primaryKey: 'id',
        titleProperty: 'title',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        interfaces: {
          WorkContainer: {
            properties: { id: 'id' },
            links: { units: 'items' },
            actions: { close: { action: 'closePlan', parameters: { container: 'plan', reason: 'reason' } } },
          },
        },
      },
    ],
    interfaceTypes: [
      {
        apiName: 'WorkUnit',
        description: 'Work unit interface',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {},
      },
      {
        apiName: 'WorkContainer',
        description: 'Container referencing WorkUnit interface',
        properties: { id: { description: 'ID', schema: { type: 'string' }, required: true } },
        optionalProperties: [],
        links: { units: { target: 'WorkUnit', cardinality: 'many', required: true } },
        actions: {
          close: {
            required: true,
            parameters: {
              type: 'object',
              required: ['container', 'reason'],
              properties: {
                container: { type: 'string' },
                reason: { type: 'string' },
              },
            },
            objectParameters: { container: 'WorkContainer' },
          },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'PlanHasItem',
        description: 'Links Plan to concrete Item implementing WorkUnit',
        from: { type: 'Plan', name: 'items', cardinality: 'many' },
        to: { type: 'Item', name: 'plan', cardinality: 'one' },
      },
    ],
    actionTypes: [
      {
        apiName: 'closePlan',
        description: 'Close a plan',
        parameters: {
          type: 'object',
          required: ['plan', 'reason'],
          properties: {
            plan: { type: 'string' },
            reason: { type: 'string' },
          },
        },
        objectParameters: { plan: 'Plan' },
        submissionCriteria: [],
        rules: [{ op: 'editObject', object: { parameter: 'plan' }, expectedRevision: { literal: 1 }, properties: { title: { parameter: 'reason' } } }],
        result: { type: 'Plan', id: { parameter: 'plan' } },
      },
    ],
    functionTypes: [],
    dataSources: [],
    agentProfiles: [],
  };
  const polyOk = verifyCrossSolutionInterfaceCompatibility(polyDoc, structuredClone(polyDoc));
  assert.equal(polyOk.compatible, true, `expected polymorphic link + valid action to be compatible, got ${JSON.stringify(polyOk.violations)}`);

  // 3. P2: Changing implementing Action parameter schema breaks compatibility even when Action name is retained
  const brokenActionDoc = structuredClone(polyDoc);
  brokenActionDoc.actionTypes[0]!.parameters = {
    type: 'object',
    required: ['plan', 'reason', 'extraRequired'],
    properties: {
      plan: { type: 'string' },
      reason: { type: 'integer' },
      extraRequired: { type: 'string' },
    },
  };
  const brokenActionReport = verifyCrossSolutionInterfaceCompatibility(polyDoc, brokenActionDoc);
  assert.equal(brokenActionReport.compatible, false);
  assert.ok(
    brokenActionReport.violations.some(v => v.code === 'implementation_action_incompatible' && v.member === 'close'),
    `expected implementation_action_incompatible violation, got ${JSON.stringify(brokenActionReport.violations)}`,
  );

  // 4 & 5. P2: Chained derived property RIDs in ResourceCatalog + qualified nav names in analyzeImpact
  const f = await fixture();
  try {
    const scopeDoc: OntologyDocument = {
      id: 'NavScopeAndChainTest',
      version: '1.0.0',
      objectTypes: [
        {
          apiName: 'Invoice',
          displayName: 'Invoice',
          description: 'Invoice',
          primaryKey: 'id',
          titleProperty: 'id',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            itemCount: {
              description: 'Count of invoice items',
              schema: { type: 'number' },
              required: false,
              derived: { op: 'linked', path: [{ link: 'items' }], aggregate: 'count' },
            },
            doubledItemCount: {
              description: 'Chained derived property referencing itemCount',
              schema: { type: 'number' },
              required: false,
              derived: { op: 'add', left: { op: 'property', property: 'itemCount' }, right: { op: 'literal', value: 1 } },
            },
          },
          interfaces: {},
        },
        {
          apiName: 'InvoiceLine',
          displayName: 'InvoiceLine',
          description: 'Invoice line',
          primaryKey: 'id',
          titleProperty: 'id',
          properties: { id: { description: 'ID', schema: { type: 'string' }, required: true } },
          interfaces: {},
        },
        {
          apiName: 'Order',
          displayName: 'Order',
          description: 'Unrelated Order also using nav name "items"',
          primaryKey: 'id',
          titleProperty: 'id',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            orderItemCount: {
              description: 'Count of order items',
              schema: { type: 'number' },
              required: false,
              derived: { op: 'linked', path: [{ link: 'items' }], aggregate: 'count' },
            },
          },
          interfaces: {},
        },
        {
          apiName: 'OrderLine',
          displayName: 'OrderLine',
          description: 'Order line',
          primaryKey: 'id',
          titleProperty: 'id',
          properties: { id: { description: 'ID', schema: { type: 'string' }, required: true } },
          interfaces: {},
        },
      ],
      interfaceTypes: [],
      linkTypes: [
        {
          apiName: 'InvoiceHasLine',
          description: 'Invoice items',
          from: { type: 'Invoice', name: 'items', cardinality: 'many' },
          to: { type: 'InvoiceLine', name: 'invoice', cardinality: 'one' },
        },
        {
          apiName: 'OrderHasLine',
          description: 'Order items',
          from: { type: 'Order', name: 'items', cardinality: 'many' },
          to: { type: 'OrderLine', name: 'order', cardinality: 'one' },
        },
      ],
      actionTypes: [],
      functionTypes: [],
      dataSources: [],
      agentProfiles: [],
    };
    const ont = new Ontology(scopeDoc);
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: scopeDoc.id, permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const bindings: Bindings = { describe: () => ({ functions: {}, sources: {} }) };
    const metadata = new Metadata(f.db, scopeDoc.id);
    const model = await metadata.publish(scopeDoc, bindings, f.publisher);
    const operator = 'nav-chain-operator';
    await setGrants(f.db, operator, [
      ...businessGrants(ont),
      { resource: scopeDoc.id, permission: 'view_definition' },
      { resource: scopeDoc.id, permission: 'edit_definition' },
    ]);
    const access = await Access.load(f.db, { owner: operator, scopes: ['ontology:read', 'ontology:write'] });
    const bundles = new CandidateBundles(f.db);

    const impact = await bundles.analyzeImpact(access, model, {
      changedLinkTypes: [{ linkType: 'InvoiceHasLine', changeKind: 'cardinality_changed' }],
    });
    assert.ok(impact.affectedDerivedProperties.some(d => d.objectType === 'Invoice' && d.property === 'itemCount'));
    assert.ok(impact.affectedDerivedProperties.some(d => d.objectType === 'Invoice' && d.property === 'doubledItemCount'));
    assert.ok(
      !impact.affectedDerivedProperties.some(d => d.objectType === 'Order' && d.property === 'orderItemCount'),
      'Changing InvoiceHasLine must NOT falsely mark Order.orderItemCount as affected despite shared nav name "items"',
    );

    const catalog = new ResourceCatalog(f.db);
    const linkRid = foundryLinkTypeRid(scopeDoc.id, 'InvoiceHasLine');
    const lineage = await catalog.getResourceLineage(access, model, { rid: linkRid, direction: 'downstream', maxDepth: 4 });
    const downstreamRids = new Set(lineage.nodes.map(n => n.rid));
    assert.ok(downstreamRids.has(foundryDerivedPropertyRid(scopeDoc.id, 'Invoice', 'itemCount')));
    assert.ok(
      downstreamRids.has(foundryDerivedPropertyRid(scopeDoc.id, 'Invoice', 'doubledItemCount')),
      'Chained derived property must resolve via derived-property RID in ResourceCatalog lineage',
    );
  } finally {
    await f.close();
  }
});
