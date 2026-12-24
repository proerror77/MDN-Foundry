import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import type { Principal } from '../packages/core/identity.js';
import {
  buildMdnRid,
  agentsAgentRid,
  agentsEvalDatasetRid,
  foundryActionRid,
  foundryCandidateBundleRid,
  foundrySolutionInstallationRid,
  foundryAgentProfileRid,
  foundryDataConnectionRid,
  foundryDataSourceRid,
  foundryFunctionRid,
  foundryInterfaceRid,
  foundryObjectTypeRid,
  foundryOntologyRid,
  foundryPipelineRid,
  foundryPropertyRid,
  isValidMdnRid,
  parseMdnRid,
  requireMdnRid,
} from '../packages/core/rid.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, resource, setGrants } from '../packages/runtime/access.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ResourceCatalog } from '../packages/runtime/resource-catalog.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { fixture, principal } from './platform-fixture.js';

function catalogTestDoc(version = '1'): OntologyDocument {
  return {
    id: 'CatalogOps',
    version,
    objectTypes: [
      {
        apiName: 'Shipment',
        displayName: 'Shipment',
        description: 'Logistics shipment record',
        primaryKey: 'id',
        titleProperty: 'code',
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          code: { description: 'Code', schema: { type: 'string' }, required: true },
          etaHours: { description: 'ETA hours', schema: { type: 'number' }, required: false },
        },
        interfaces: {
          Trackable: { properties: { code: 'code' }, links: {}, actions: {} },
        },
      },
    ],
    interfaceTypes: [
      {
        apiName: 'Trackable',
        description: 'Trackable operational entity',
        properties: {
          code: { description: 'Tracking code', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {},
      },
    ],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'LoadShipments',
        description: 'Source loader',
        parameters: { type: 'object' },
        returns: { type: 'object' },
        source: 'ShipmentFeed',
      },
      {
        apiName: 'ScoreDelayRisk',
        description: 'Compute shipment delay risk score',
        parameters: { type: 'object', properties: { shipmentId: { type: 'string' } }, required: ['shipmentId'] },
        returns: { type: 'object' },
        dependencies: {
          objectTypes: ['Shipment'],
          interfaceTypes: ['Trackable'],
        },
      },
      {
        apiName: 'RecommendReroute',
        description: 'Recommend reroute plan based on delay risk',
        parameters: { type: 'object', properties: { shipmentId: { type: 'string' } }, required: ['shipmentId'] },
        returns: { type: 'object' },
        edits: true,
        dependencies: {
          functions: ['ScoreDelayRisk'],
        },
      },
    ],
    actionTypes: [
      {
        apiName: 'ApproveReroute',
        description: 'Approve shipment reroute',
        parameters: {
          type: 'object',
          properties: {
            shipment: { type: 'string' },
          },
          required: ['shipment'],
        },
        objectParameters: { shipment: 'Shipment' },
        function: 'RecommendReroute',
        submissionCriteria: [
          {
            function: 'ScoreDelayRisk',
            arguments: { shipmentId: { parameter: 'shipment' } },
            message: 'Risk must exceed threshold',
          },
        ],
      },
    ],
    dataSources: [
      {
        apiName: 'ShipmentFeed',
        objectType: 'Shipment',
        function: 'LoadShipments',
        properties: {
          id: 'id',
          code: 'code',
          etaHours: 'eta_hours',
        },
      },
    ],
    agentProfiles: [
      {
        apiName: 'DispatchCoordinator',
        terms: ['dispatch', 'reroute', 'shipment'],
        objects: ['Shipment'],
        functions: ['ScoreDelayRisk', 'RecommendReroute'],
        actions: ['ApproveReroute'],
      },
    ],
  };
}

async function callMcp(baseUrl: string, token: string, method: string, params?: unknown) {
  const res = await fetch(`${baseUrl}/mcp/admin`, {
    method: 'POST',
    headers: {
      authorization: `Bearer ${token}`,
      'content-type': 'application/json',
      accept: 'application/json, text/event-stream',
    },
    body: JSON.stringify({ jsonrpc: '2.0', id: randomUUID(), method, ...(params !== undefined ? { params } : {}) }),
  });
  const data = await res.json() as {
    result?: { tools?: { name: string; annotations?: { readOnlyHint?: boolean } }[]; content?: { text: string }[]; isError?: boolean };
    error?: unknown;
  };
  return { status: res.status, data };
}

test('MDN RID helpers construct, parse, and validate Foundry & Agents RIDs strictly', () => {
  const fnRid = foundryFunctionRid('CatalogOps', 'ScoreDelayRisk');
  assert.equal(fnRid, 'rid.mdn.foundry.main.function.CatalogOps.ScoreDelayRisk');
  const parsed = requireMdnRid(fnRid);
  assert.deepEqual(parsed, {
    rid: fnRid,
    service: 'foundry',
    instance: 'main',
    type: 'function',
    locator: 'CatalogOps.ScoreDelayRisk',
  });

  const agentRid = agentsAgentRid('00000000-0000-4000-8000-000000000001');
  assert.equal(agentRid, 'rid.mdn.agents.main.agent.00000000-0000-4000-8000-000000000001');
  assert.equal(parseMdnRid(agentRid)?.service, 'agents');
  assert.equal(parseMdnRid(agentsEvalDatasetRid('00000000-0000-4000-8000-000000000002'))?.type, 'eval-dataset');

  assert.equal(isValidMdnRid(fnRid), true);
  assert.equal(isValidMdnRid('rid.mdn.foundry.main.agent.abc'), false);
  assert.equal(isValidMdnRid('rid.mdn.agents.main.object-type.CatalogOps.Shipment'), false);
  assert.equal(isValidMdnRid('rid.mdn.forge.main.agent.00000000-0000-4000-8000-000000000001'), false);
  assert.equal(isValidMdnRid('rid.mdn.foundry.main.function.CatalogOps..Bad'), false);
  assert.equal(isValidMdnRid('rid.mdn.foundry.main.function.CatalogOps/Bad'), false);
  assert.equal(isValidMdnRid('rid.mdn.foundry.main.function.CatalogOps.TrailingDot.'), false);
  assert.equal(isValidMdnRid(` ${fnRid}`), false);
  assert.throws(() => buildMdnRid({ service: 'foundry', type: 'agent', locator: 'abc' }));
  assert.throws(() => requireMdnRid('not-a-rid'));
});

test('ResourceCatalog, lineage traversal, and function-seeded analyze_change_impact work end-to-end via SDK/MCP and enforce isolation', async t => {
  const f = await fixture();
  t.after(f.close);

  const tempDir = mkdtempSync(join(tmpdir(), 'mdn-rid-catalog-'));
  const snapshotDir = join(tempDir, 'snapshots');
  const inputRoot = join(tempDir, 'inputs');
  mkdirSync(snapshotDir, { recursive: true });
  mkdirSync(inputRoot, { recursive: true });
  t.after(() => rmSync(tempDir, { recursive: true, force: true }));

  const csvPath = join(inputRoot, 'shipments.csv');
  writeFileSync(csvPath, 'id,code,eta_hours\nship-1,SHP-001,12\n', 'utf8');

  const doc = catalogTestDoc('1');
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['LoadShipments', async () => ({ items: [] })],
      ['ScoreDelayRisk', async () => ({ risk: 0.9 })],
      ['RecommendReroute', async () => ({ reroute: true })],
    ]),
    new Map([
      ['ShipmentFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }],
    ]),
  );

  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();

  const metadata = new Metadata(f.db, doc.id);
  const model = await metadata.publish(doc, capabilities, f.publisher);

  const aliceToken = 'alice-catalog-dev-token-'.repeat(2);
  const bobToken = 'bob-catalog-dev-token-'.repeat(2);
  const alicePrincipal: Principal = {
    owner: 'alice-catalog',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };
  const bobPrincipal: Principal = {
    owner: 'bob-catalog',
    scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
  };

  await setGrants(f.db, alicePrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
    { resource: doc.id, permission: 'edit_definition' },
    { resource: doc.id, permission: 'manage_definition' },
    { resource: resource(doc.id, 'datasource', 'ShipmentFeed'), permission: 'ingest_source' },
  ]);
  await setGrants(f.db, bobPrincipal.owner, [
    ...businessGrants(model),
    { resource: doc.id, permission: 'view_definition' },
  ]);

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: aliceToken,
    EIGOS_PIPELINE_INPUT_ROOTS: inputRoot,
    EIGOS_PIPELINE_SNAPSHOT_DIR: snapshotDir,
  });
  const runtime = { ...capabilities, projectTaskResult: (result: unknown) => result };
  const host = createHostApp(
    config,
    f.db,
    runtime,
    doc.id,
    async (supplied) => {
      if (supplied === aliceToken) return alicePrincipal;
      if (supplied === bobToken) return bobPrincipal;
      throw new Error('Unauthorized');
    },
  );
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // 1. Verify MCP tools/list exposes list_resources & resource_lineage as read-only tools
  const toolsList = await callMcp(baseUrl, aliceToken, 'tools/list', {});
  assert.equal(toolsList.status, 200);
  const toolsByName = new Map((toolsList.data.result?.tools ?? []).map(tool => [tool.name, tool]));
  assert.equal(toolsByName.get('ontology_list_resources')?.annotations?.readOnlyHint, true);
  assert.equal(toolsByName.get('ontology_resource_lineage')?.annotations?.readOnlyHint, true);
  assert.equal(toolsByName.get('ontology_analyze_change_impact')?.annotations?.readOnlyHint, true);

  const alice = new OntologyClient({ baseUrl, token: aliceToken, ontology: doc.id });
  const bob = new OntologyClient({ baseUrl, token: bobToken, ontology: doc.id });

  // 2. Register a D1 connection and pipeline as Alice
  const conn = await alice.registerDataConnection<{ id: string; name: string }>({
    name: 'shipments-csv',
    kind: 'file_csv',
    datasource: 'ShipmentFeed',
    config: { path: csvPath, delimiter: ',', hasHeader: true, encoding: 'utf8' },
  });
  const pipeline = await alice.registerPipeline<{ id: string; name: string; version: string; definitionDigest: string }>({
    name: 'ingest-shipments',
    version: '1.0.0',
    targetDatasource: 'ShipmentFeed',
    definition: {
      primaryInput: 'raw',
      inputs: [
        { alias: 'raw', connectionName: 'shipments-csv' },
      ],
      steps: [],
      expectations: [],
    },
  });

  // 3. Verify listResources returns unified RIDs across Ontology + D1 resources for Alice
  const catalog = await alice.listResources<{
    rid: string;
    kind: string;
    name: string;
    dependencies: string[];
  }>();
  assert.equal(catalog.ontology, doc.id);
  const ridMap = new Map(catalog.items.map(item => [item.rid, item]));

  const ontRid = foundryOntologyRid(doc.id);
  const connRid = foundryDataConnectionRid(conn.id);
  const pipeRid = foundryPipelineRid(pipeline.id);
  const dsRid = foundryDataSourceRid(doc.id, 'ShipmentFeed');
  const objRid = foundryObjectTypeRid(doc.id, 'Shipment');
  const ifaceRid = foundryInterfaceRid(doc.id, 'Trackable');
  const scoreFnRid = foundryFunctionRid(doc.id, 'ScoreDelayRisk');
  const recFnRid = foundryFunctionRid(doc.id, 'RecommendReroute');
  const actRid = foundryActionRid(doc.id, 'ApproveReroute');
  const profRid = foundryAgentProfileRid(doc.id, 'DispatchCoordinator');

  for (const expectedRid of [ontRid, connRid, pipeRid, dsRid, objRid, ifaceRid, scoreFnRid, recFnRid, actRid, profRid]) {
    assert.ok(ridMap.has(expectedRid), `Expected RID in catalog: ${expectedRid}`);
  }
  assert.ok(ridMap.get(pipeRid)!.dependencies.includes(connRid));
  assert.ok(ridMap.get(dsRid)!.dependencies.includes(pipeRid));
  assert.equal(ridMap.get(connRid)!.dependencies.includes(dsRid), false, 'data-connection must not create cycle to data-source');
  assert.ok(ridMap.get(actRid)!.dependencies.includes(recFnRid));
  assert.ok(ridMap.get(profRid)!.dependencies.includes(actRid));

  // Verify upstream lineage from data-connection does NOT loop back into downstream data-source/pipeline
  const connUpstream = await alice.resourceLineage<{ nodes: { rid: string }[] }>({
    rid: connRid,
    direction: 'upstream',
    maxDepth: 5,
  });
  const connUpstreamRids = new Set(connUpstream.nodes.map(n => n.rid));
  assert.equal(connUpstreamRids.has(dsRid), false);
  assert.equal(connUpstreamRids.has(pipeRid), false);

  // 4. Verify owner isolation: Bob sees shared Ontology definitions but NOT Alice's data connection or pipeline
  const bobCatalog = await bob.listResources<{ rid: string; kind: string }>();
  const bobRids = new Set(bobCatalog.items.map(item => item.rid));
  assert.ok(bobRids.has(objRid));
  assert.equal(bobRids.has(connRid), false);
  assert.equal(bobRids.has(pipeRid), false);

  // 5. Verify resourceLineage downstream traversal from ScoreDelayRisk reaches RecommendReroute -> ApproveReroute -> DispatchCoordinator
  const lineage = await alice.resourceLineage<{
    root: { rid: string };
    nodes: { rid: string }[];
    edges: { from: string; to: string; relation: string }[];
  }>({
    rid: scoreFnRid,
    direction: 'downstream',
    maxDepth: 5,
  });
  assert.equal(lineage.root.rid, scoreFnRid);
  const lineageRids = new Set(lineage.nodes.map(n => n.rid));
  assert.ok(lineageRids.has(recFnRid));
  assert.ok(lineageRids.has(actRid));
  assert.ok(lineageRids.has(profRid));

  // 6. Verify analyze_change_impact seeded directly from changedFunctions propagates transitively and emits RIDs + impactDigest
  const impact = await alice.analyzeChangeImpact<{
    ontology: string;
    ontologyRelease: string;
    affectedFunctions: string[];
    affectedActions: string[];
    affectedAgentProfiles: string[];
    affectedRids: string[];
    impactDigest: string;
  }>({
    changedFunctions: ['ScoreDelayRisk'],
  });
  assert.equal(impact.ontology, doc.id);
  assert.match(impact.impactDigest, /^[a-f0-9]{64}$/);
  assert.deepEqual(impact.affectedFunctions, ['RecommendReroute', 'ScoreDelayRisk']);
  assert.deepEqual(impact.affectedActions, ['ApproveReroute']);
  assert.deepEqual(impact.affectedAgentProfiles, ['DispatchCoordinator']);
  assert.ok(impact.affectedRids.includes(scoreFnRid));
  assert.ok(impact.affectedRids.includes(recFnRid));
  assert.ok(impact.affectedRids.includes(actRid));
  assert.ok(impact.affectedRids.includes(profRid));

  // 7. Verify property-seeded impact also emits canonical property RIDs that resolve in resourceLineage
  const propRid = foundryPropertyRid(doc.id, 'Shipment', 'etaHours');
  const propImpact = await alice.analyzeChangeImpact<{
    affectedRids: string[];
    affectedAgentProfiles: string[];
  }>({
    changedProperties: [{ objectType: 'Shipment', property: 'etaHours' }],
  });
  assert.ok(propImpact.affectedRids.includes(propRid));
  assert.ok(propImpact.affectedRids.includes(objRid));
  assert.deepEqual(propImpact.affectedAgentProfiles, ['DispatchCoordinator']);

  const propLineage = await alice.resourceLineage<{ root: { rid: string }; nodes: { rid: string }[] }>({
    rid: propRid,
    direction: 'upstream',
    maxDepth: 2,
  });
  assert.equal(propLineage.root.rid, propRid);
  assert.ok(propLineage.nodes.some(n => n.rid === objRid));
  // An installation and its bound bundle must remain reachable after both drop out of the newest 50.
  const first = await alice.createCandidateBundle<{ bundleDigest: string }>({
    name: 'original-customer-bundle', ontologyRelease: model.release,
    pipelines: { shipments: { pipelineId: pipeline.id, version: '1.0.0', definitionDigest: pipeline.definitionDigest } },
  });
  const originalInstall = randomUUID();
  await f.db.query(`INSERT INTO ${f.db.schema}.solution_installations
    (id,owner,customer_id,ontology,solution_id,solution_version,package_digest,overlay_digest,
     solution_config_digest,ontology_release,bundle_digest,state,installed_by)
    SELECT CASE WHEN i=0 THEN $1::uuid ELSE gen_random_uuid() END,$2,'test-' || i, $3,'crm','1.0.0','p','o',
      'c',$4,$5,'installed',$2 FROM generate_series(0,51) i`,
    [originalInstall, alicePrincipal.owner, doc.id, model.release, first.bundleDigest]);
  for (let i = 0; i < 51; i++) {
    await alice.createCandidateBundle({name: 'candidate-' + i, ontologyRelease: model.release,
      solutionConfigDigest: i.toString(16).padStart(64, '0')});
  }
  const installationRid = foundrySolutionInstallationRid(originalInstall);
  const bundleRid = foundryCandidateBundleRid(first.bundleDigest);
  const history = await alice.resourceLineage<{ nodes: {rid: string}[]; truncated: boolean }>({
    rid: installationRid, direction: 'upstream',
  });
  assert.equal(history.truncated, false);
  assert.ok([bundleRid, pipeRid, connRid].every(rid => history.nodes.some(node => node.rid === rid)));
  const consumers = await alice.resourceLineage<{nodes: {rid: string}[]; truncated: boolean}>({
    rid: bundleRid, direction: 'downstream', maxNodes: 3,
  });
  assert.equal(consumers.nodes.length, 3);
  assert.equal(consumers.truncated, true);
  const matches = await alice.listResources<{rid: string}>({query: ' Original-Customer-Bundle '});
  assert.deepEqual(matches.items.map(item => item.rid), [bundleRid]);
  const page1 = await alice.listResources<{rid: string}>({kinds: ['candidate-bundle'], limit: 26});
  assert.ok(page1.cursor);
  const page2 = await alice.listResources<{rid: string}>({kinds: ['candidate-bundle'], limit: 26, cursor: page1.cursor});
  assert.equal(page2.cursor, undefined);
  assert.equal(new Set([...page1.items, ...page2.items].map(item => item.rid)).size, 52);
  const child = await alice.createCandidateBundle<{ bundleDigest: string }>({
    name: 'derived-customer-bundle', baseBundleDigest: first.bundleDigest, ontologyRelease: model.release,
    solutionConfigDigest: 'b'.repeat(64),
  });
  const dependents = await alice.resourceLineage<{ nodes: { rid: string }[] }>({ rid: bundleRid, direction: 'downstream' });
  assert.ok(dependents.nodes.some(node => node.rid === foundryCandidateBundleRid(child.bundleDigest)));
  assert.ok(dependents.nodes.some(node => node.rid === installationRid));
  const pipelineDependents = await alice.resourceLineage<{ nodes: { rid: string }[] }>({ rid: pipeRid, direction: 'downstream' });
  assert.ok(pipelineDependents.nodes.some(node => node.rid === bundleRid));
  await assert.rejects(bob.resourceLineage({rid: installationRid}), /not found/i);

  // Both users can inspect organization bundles. Only the source reader sees the pipeline and its connection.
  await alice.createOrganization({ id: 'catalog-sharing', displayName: 'Catalog Sharing',
    members: [{ memberOwner: bobPrincipal.owner, role: 'viewer' }] });
  const aliceOrg = alice.withOrganization('catalog-sharing'), bobOrg = bob.withOrganization('catalog-sharing');
  await setGrants(f.db, bobPrincipal.owner, [
    ...businessGrants(model).filter(grant => grant.permission !== 'read_source'), { resource: doc.id, permission: 'view_definition' },
  ]);
  const orgConnection = await aliceOrg.registerDataConnection<{ id: string }>({
    name: 'org-feed', kind: 'file_csv', datasource: 'ShipmentFeed', config: { path: csvPath },
  });
  const orgPipe = await aliceOrg.registerPipeline<{id: string; version: string; definitionDigest: string}>({
    name: 'org-pipe', version: '1.0.0', targetDatasource: 'ShipmentFeed',
    definition: { primaryInput: 'raw', inputs: [{ alias: 'raw', connectionName: 'org-feed' }], steps: [] },
  });
  const orgBundle = await aliceOrg.createCandidateBundle<{ bundleDigest: string }>({
    name: 'shared-bundle', ontologyRelease: model.release,
    pipelines: { shipments: { pipelineId: orgPipe.id, version: orgPipe.version, definitionDigest: orgPipe.definitionDigest } },
  });
  const orgRid = foundryCandidateBundleRid(orgBundle.bundleDigest);
  const orgPipeRid = foundryPipelineRid(orgPipe.id), orgConnRid = foundryDataConnectionRid(orgConnection.id);
  const visible = await aliceOrg.resourceLineage<{nodes: {rid:string}[]}>({ rid: orgRid, direction: 'upstream' });
  assert.ok([orgPipeRid,orgConnRid].every(rid => visible.nodes.some(node => node.rid === rid)));
  const restricted = await bobOrg.listResources<{rid: string; dependencies: string[]}>();
  assert.ok(restricted.items.some(node => node.rid === orgRid));
  assert.ok(restricted.items.every(node => ![orgPipeRid, orgConnRid].includes(node.rid)
    && node.dependencies.every(rid => rid !== orgPipeRid && rid !== orgConnRid)));
  const trace = await bobOrg.resourceLineage<{root: {dependencies:string[]};nodes: {rid:string}[]}>({ rid: orgRid });
  assert.ok(!trace.root.dependencies.includes(orgPipeRid));
  assert.ok(trace.nodes.every(node => node.rid !== orgPipeRid && node.rid !== orgConnRid));
  await assert.rejects(bobOrg.resourceLineage({rid: orgPipeRid}), /not found/i);

});

test('ResourceCatalog reports the lifecycle status each definition declares', async t => {
  const f = await fixture();
  t.after(f.close);
  const doc = catalogTestDoc('1');
  const shipment = doc.objectTypes[0]!;
  shipment.status = 'deprecated';
  shipment.properties.etaHours!.status = 'experimental';
  doc.interfaceTypes[0]!.status = 'experimental';
  doc.functionTypes.find(fn => fn.apiName === 'ScoreDelayRisk')!.status = 'deprecated';
  doc.actionTypes[0]!.status = 'experimental';
  const capabilities = assembleRuntime(
    f.db,
    doc.functionTypes,
    new Map<string, () => Promise<Record<string, unknown>>>([
      ['LoadShipments', async () => ({ items: [] })],
      ['ScoreDelayRisk', async () => ({ risk: 0.9 })],
      ['RecommendReroute', async () => ({ reroute: true })],
    ]),
    new Map([['ShipmentFeed', { async assertCurrent() {}, async apply() { throw new Error('Unexpected'); } }]]),
  );
  await setGrants(f.db, 'publisher', [
    { resource: f.model.document.id, permission: 'manage_definition' },
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const model = await new Metadata(f.db, doc.id).publish(doc, capabilities, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));

  const { items } = await new ResourceCatalog(f.db).listResources(await Access.load(f.db, principal), model, {
    kinds: ['object-type', 'property', 'interface', 'function', 'action'],
  });
  const status = new Map(items.map(item => [item.rid, item.status]));
  assert.deepEqual(
    {
      shipment: status.get(foundryObjectTypeRid(doc.id, 'Shipment')),
      code: status.get(foundryPropertyRid(doc.id, 'Shipment', 'code')),
      etaHours: status.get(foundryPropertyRid(doc.id, 'Shipment', 'etaHours')),
      trackable: status.get(foundryInterfaceRid(doc.id, 'Trackable')),
      scoreDelayRisk: status.get(foundryFunctionRid(doc.id, 'ScoreDelayRisk')),
      recommendReroute: status.get(foundryFunctionRid(doc.id, 'RecommendReroute')),
      approveReroute: status.get(foundryActionRid(doc.id, 'ApproveReroute')),
    },
    {
      shipment: 'deprecated',
      code: 'active',
      etaHours: 'experimental',
      trackable: 'experimental',
      scoreDelayRisk: 'deprecated',
      recommendReroute: 'active',
      approveReroute: 'experimental',
    },
  );
});
