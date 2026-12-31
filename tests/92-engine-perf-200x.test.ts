import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import http from 'node:http';
import { test } from 'node:test';
import { brotliDecompressSync, gunzipSync } from 'node:zlib';
import pg from 'pg';
import { createHostApp } from '../apps/gateway/host.js';
import {
  matchesIfNoneMatch,
  negotiateEncoding,
  precompressBuffer,
} from '../apps/gateway/http-compression.js';
import type { Config } from '../packages/core/config.js';
import { Conflict, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Applications } from '../packages/runtime/applications.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import type { KernelClient } from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import { Organizations } from '../packages/runtime/organizations.js';
import {
  clearHotReadCache,
  configureHotReadCacheForTest,
  DEFAULT_HOT_READ_TTL_MS,
  getHotReadCacheStats,
  ontologyServices,
} from '../packages/runtime/services.js';
import { saveWorkshopView } from '../packages/runtime/solution-views.js';

function rawHttpRequest(
  origin: string,
  method: string,
  path: string,
  headers: Record<string, string> = {},
  body?: string,
): Promise<{ status: number; headers: http.IncomingHttpHeaders; body: Buffer; elapsedMs: number }> {
  const url = new URL(path, origin);
  return new Promise((resolve, reject) => {
    const started = performance.now();
    const req = http.request(
      {
        hostname: url.hostname,
        port: url.port,
        path: url.pathname + url.search,
        method,
        headers: {
          ...(body !== undefined ? { 'content-length': String(Buffer.byteLength(body)) } : {}),
          ...headers,
        },
      },
      res => {
        const chunks: Buffer[] = [];
        res.on('data', chunk => chunks.push(Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk)));
        res.on('end', () => {
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: Buffer.concat(chunks),
            elapsedMs: performance.now() - started,
          });
        });
      },
    );
    req.on('error', reject);
    if (body !== undefined) req.write(body);
    req.end();
  });
}

function makePerfOntology(version = '1', extraTypes = 24): OntologyDocument {
  const objectTypes: OntologyDocument['objectTypes'] = [
    {
      apiName: 'Person',
      displayName: 'Person',
      description: 'Core actor node for multi-hop graph traversal benchmarks and access checks.',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'Person ID', schema: { type: 'string' }, required: true },
        name: { description: 'Display name', schema: { type: 'string' }, required: true },
        role: { description: 'Role', schema: { type: 'string' }, required: false },
        markings: { description: 'Security markings', schema: { type: 'array', items: { type: 'string' } }, required: false },
        secretNote: { description: 'Property-security guarded note', schema: { type: 'string' }, required: false },
      },
      interfaces: {},
    },
    {
      apiName: 'Matter',
      displayName: 'Matter',
      description: 'Project or initiative linked to people, commitments, and events.',
      primaryKey: 'id',
      titleProperty: 'title',
      properties: {
        id: { description: 'Matter ID', schema: { type: 'string' }, required: true },
        title: { description: 'Matter title', schema: { type: 'string' }, required: true },
        markings: { description: 'Security markings', schema: { type: 'array', items: { type: 'string' } }, required: false },
      },
      interfaces: {},
    },
    {
      apiName: 'Commitment',
      displayName: 'Commitment',
      description: 'Tracked commitment with status process log and derived priority score.',
      primaryKey: 'id',
      titleProperty: 'title',
      properties: {
        id: { description: 'Commitment ID', schema: { type: 'string' }, required: true },
        title: { description: 'Commitment title', schema: { type: 'string' }, required: true },
        status: { description: 'Status', schema: { type: 'string', enum: ['open', 'in_progress', 'done'] }, required: true },
        weight: { description: 'Base weight', schema: { type: 'integer' }, required: false },
        doubleWeight: {
          description: 'Derived weight',
          schema: { type: 'number' },
          required: false,
          derived: { op: 'multiply', left: { op: 'property', property: 'weight' }, right: { op: 'literal', value: 2 } },
        },
        markings: { description: 'Security markings', schema: { type: 'array', items: { type: 'string' } }, required: false },
      },
      interfaces: {},
    },
    {
      apiName: 'Event',
      displayName: 'Event',
      description: 'Scheduled meeting or milestone event.',
      primaryKey: 'id',
      titleProperty: 'title',
      properties: {
        id: { description: 'Event ID', schema: { type: 'string' }, required: true },
        title: { description: 'Event title', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    },
    {
      apiName: 'SecretVault',
      displayName: 'Secret Vault',
      description: 'Restricted object type visible only to authorized principals for cross-principal cache isolation proof.',
      primaryKey: 'id',
      titleProperty: 'label',
      properties: {
        id: { description: 'Vault ID', schema: { type: 'string' }, required: true },
        label: { description: 'Vault label', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    },
  ];

  // Add realistic schema volume so /ontology and raw_definition JSON payloads are large (~50KB+) for compression ratio proof.
  for (let i = 0; i < extraTypes; i++) {
    const props: Record<string, { description: string; schema: Record<string, unknown>; required: boolean }> = {
      id: { description: `Unique identifier for CatalogEntity${i}`, schema: { type: 'string' }, required: true },
      title: { description: `Human-readable title for CatalogEntity${i}`, schema: { type: 'string' }, required: true },
    };
    for (let f = 0; f < 12; f++) {
      props[`attribute${f}`] = {
        description: `Operational metadata field ${f} on CatalogEntity${i} describing enterprise governance lineage and telemetry attributes.`,
        schema: { type: 'string' },
        required: false,
      };
    }
    objectTypes.push({
      apiName: `CatalogEntity${i}`,
      displayName: `Catalog Entity ${i}`,
      description: `Synthetic enterprise catalog schema type ${i} for compression and metadata cache benchmarking.`,
      primaryKey: 'id',
      titleProperty: 'title',
      properties: props,
      interfaces: {},
    });
  }

  const doc: OntologyDocument = {
    id: 'PerfEngine200x',
    version,
    objectTypes,
    interfaceTypes: [],
    linkTypes: [
      {
        apiName: 'PersonKnowsPerson',
        description: 'Peer relationship between people',
        from: { type: 'Person', name: 'peers', cardinality: 'many' },
        to: { type: 'Person', name: 'knownBy', cardinality: 'many' },
      },
      {
        apiName: 'PersonOwnsMatter',
        description: 'Person owns Matter',
        from: { type: 'Person', name: 'matters', cardinality: 'many' },
        to: { type: 'Matter', name: 'owners', cardinality: 'many' },
      },
      {
        apiName: 'MatterHasCommitment',
        description: 'Matter contains Commitment',
        from: { type: 'Matter', name: 'commitments', cardinality: 'many' },
        to: { type: 'Commitment', name: 'matter', cardinality: 'many' },
      },
      {
        apiName: 'PersonAttendsEvent',
        description: 'Person attends Event',
        from: { type: 'Person', name: 'events', cardinality: 'many' },
        to: { type: 'Event', name: 'attendees', cardinality: 'many' },
      },
      {
        apiName: 'EventRelatesMatter',
        description: 'Event relates to Matter',
        from: { type: 'Event', name: 'relatedMatters', cardinality: 'many' },
        to: { type: 'Matter', name: 'relatedEvents', cardinality: 'many' },
      },
    ],
    actionTypes: [],
    functionTypes: [
      {
        apiName: 'PingEcho',
        description: 'Simple echo function for testing',
        parameters: { type: 'object', properties: { value: { type: 'string' } } },
        returns: { type: 'object' },
      },
    ],
    dataSources: [],
  };
  addProcessLogs(doc, [{ type: 'Commitment', property: 'status' }]);
  return doc;
}

async function openTestDb() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  assert.equal(new URL(url).password, 'synthetic-only');
  const schema = 'eigos_perf200x_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
    }
  };
  await initializeDatabase(db);
  return { db, schema, close };
}

test('http-compression unit: Accept-Encoding negotiation, If-None-Match, and precompressBuffer', () => {
  assert.equal(negotiateEncoding('gzip, deflate, br'), 'br');
  assert.equal(negotiateEncoding('gzip;q=1.0, br;q=0.5'), 'gzip');
  assert.equal(negotiateEncoding('br;q=0, gzip;q=0.8'), 'gzip');
  assert.equal(negotiateEncoding('br;q=0, gzip;q=0'), 'identity');
  assert.equal(negotiateEncoding('*'), 'br');
  assert.equal(negotiateEncoding(undefined), 'identity');

  const small = precompressBuffer(Buffer.from('{"ok":true}'));
  assert.equal(small.br, small.raw);
  assert.equal(small.gzip, small.raw);

  const large = precompressBuffer(Buffer.from(JSON.stringify({ items: Array.from({ length: 200 }, (_, i) => ({ id: i, label: 'repeated-payload-text' })) })));
  assert.ok(large.br.length * 4 <= large.raw.length, `Expected br >= 4x smaller (raw=${large.raw.length}, br=${large.br.length})`);
  assert.ok(large.gzip.length * 4 <= large.raw.length, `Expected gzip >= 4x smaller (raw=${large.raw.length}, gz=${large.gzip.length})`);
  assert.deepEqual(brotliDecompressSync(large.br), large.raw);
  assert.deepEqual(gunzipSync(large.gzip), large.raw);

  assert.equal(matchesIfNoneMatch(large.etag, large.etag), true);
  assert.equal(matchesIfNoneMatch(`W/${large.etag}`, large.etag), true);
  assert.equal(matchesIfNoneMatch(`"other", ${large.etag}`, large.etag), true);
  assert.equal(matchesIfNoneMatch('*', large.etag), true);
  assert.equal(matchesIfNoneMatch('"mismatch"', large.etag), false);
});

test('batched explore_graph: 150-node 600-edge correctness, <100ms speed, query reduction, strict truncation, and security', async t => {
  const f = await openTestDb();
  t.after(f.close);

  // Verify idempotent composite covering indexes on links table.
  const idxRes = await f.db.query<{ indexname: string }>(
    `SELECT indexname FROM pg_indexes WHERE schemaname=$1 AND tablename='links'`,
    [f.schema],
  );
  const indexNames = new Set(idxRes.rows.map(r => r.indexname));
  assert.ok(indexNames.has('links_type_from'), 'Expected links_type_from composite covering index');
  assert.ok(indexNames.has('links_type_to'), 'Expected links_type_to composite covering index');

  const doc = makePerfOntology('1', 2);
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map([['PingEcho', async input => input]]), new Map());
  const metadata = new Metadata(f.db, doc.id);
  const publisherPrincipal: Principal = { owner: 'user:perf-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, publisherPrincipal.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const publisherAccess = await Access.load(f.db, publisherPrincipal);
  const published = await metadata.publish(doc, capabilities, publisherAccess);

  // Configure row marking policy + property security on Person & Matter to verify exact security enforcement!
  await f.db.query(
    `INSERT INTO ${f.db.schema}.property_security(ontology, type, property) VALUES ($1, 'Person', 'secretNote')`,
    [doc.id],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'Matter', $2)`,
    [doc.id, JSON.stringify({ markingsProperty: 'markings', properties: {} })],
  );
  await f.db.query(
    `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ($1, 'marking', 'TOP_SECRET')`,
    [publisherPrincipal.owner],
  );
  await setGrants(f.db, publisherPrincipal.owner, [
    ...businessGrants(published),
    { resource: doc.id, permission: 'manage_definition' },
    { resource: `${doc.id}/property/Person/secretNote`, permission: 'view_property' },
  ]);

  const adminAccess = await Access.load(f.db, publisherPrincipal);
  const objects = new Objects(f.db, published, adminAccess);

  // Build realistic 150-node, 600-edge multi-hop graph:
  // 1 root Person + 29 peer Persons (30 Persons)
  // 40 Matters (5 marked TOP_SECRET, 35 unmarked)
  // 50 Commitments
  // 30 Events
  // Total = 150 nodes!
  const personCreates = Array.from({ length: 30 }, (_, i) => ({
    ref: { type: 'Person', id: i === 0 ? 'p-root' : `p-${i}` },
    properties: {
      id: i === 0 ? 'p-root' : `p-${i}`,
      name: i === 0 ? 'Root Person' : `Peer ${i}`,
      role: 'engineer',
      secretNote: `secret-${i}`,
    },
  }));
  const matterCreates = Array.from({ length: 40 }, (_, i) => ({
    ref: { type: 'Matter', id: `m-${i}` },
    properties: {
      id: `m-${i}`,
      title: `Matter ${i}`,
      ...(i < 5 ? { markings: ['TOP_SECRET'] } : {}),
    },
  }));
  const commitmentCreates = Array.from({ length: 50 }, (_, i) => ({
    ref: { type: 'Commitment', id: `c-${i}` },
    properties: {
      id: `c-${i}`,
      title: `Commitment ${i}`,
      status: 'open',
      weight: i + 1,
    },
  }));
  const eventCreates = Array.from({ length: 30 }, (_, i) => ({
    ref: { type: 'Event', id: `e-${i}` },
    properties: {
      id: `e-${i}`,
      title: `Event ${i}`,
    },
  }));

  // Create unmarked objects first, then TOP_SECRET Matters with a fresh Access so marking propagation stays isolated.
  const unmarkedMatters = matterCreates.slice(5);
  const secretMatters = matterCreates.slice(0, 5);
  await objects.createBatch([...personCreates, ...unmarkedMatters, ...commitmentCreates, ...eventCreates]);
  await new Objects(f.db, published, await Access.load(f.db, publisherPrincipal)).createBatch(secretMatters);

  // Build 600 distinct directed links across hops!
  const linkEdges: Array<{ type: string; from: { type: string; id: string }; to: { type: string; id: string } }> = [];
  const seenEdge = new Set<string>();
  const addLink = (type: string, fromType: string, fromId: string, toType: string, toId: string) => {
    const key = `${type}:${fromType}:${fromId}->${toType}:${toId}`;
    if (seenEdge.has(key)) return;
    seenEdge.add(key);
    linkEdges.push({ type, from: { type: fromType, id: fromId }, to: { type: toType, id: toId } });
  };
  // Hop 1 from p-root: 20 peer Persons, 15 Matters (including 5 TOP_SECRET), 15 Events (50 edges)
  for (let i = 1; i <= 20; i++) addLink('PersonKnowsPerson', 'Person', 'p-root', 'Person', `p-${i}`);
  for (let i = 0; i < 15; i++) addLink('PersonOwnsMatter', 'Person', 'p-root', 'Matter', `m-${i}`);
  for (let i = 0; i < 15; i++) addLink('PersonAttendsEvent', 'Person', 'p-root', 'Event', `e-${i}`);
  // Hop 2: peers -> remaining Persons, Matters, Events (260 edges)
  for (let i = 1; i <= 20; i++) {
    addLink('PersonKnowsPerson', 'Person', `p-${i}`, 'Person', `p-${20 + ((i - 1) % 9) + 1}`);
    for (let j = 0; j < 6; j++) {
      addLink('PersonOwnsMatter', 'Person', `p-${i}`, 'Matter', `m-${(i * 3 + j) % 40}`);
    }
    for (let j = 0; j < 6; j++) {
      addLink('PersonAttendsEvent', 'Person', `p-${i}`, 'Event', `e-${(i * 2 + j) % 30}`);
    }
  }
  // Hop 2/3: Matters -> Commitments (200 edges)
  for (let m = 0; m < 40; m++) {
    for (let k = 0; k < 5; k++) {
      addLink('MatterHasCommitment', 'Matter', `m-${m}`, 'Commitment', `c-${(m * 3 + k) % 50}`);
    }
  }
  // Cross-links: Events -> Matters (90 edges) => total = 600 edges!
  for (let e = 0; e < 30; e++) {
    for (let k = 0; k < 3; k++) {
      addLink('EventRelatesMatter', 'Event', `e-${e}`, 'Matter', `m-${(e * 2 + k) % 40}`);
    }
  }
  assert.equal(linkEdges.length, 600, `Expected 600 links, got ${linkEdges.length}`);
  await objects.linkBatch(linkEdges);

  const apps = new Applications(f.db);

  // 1. Warm Postgres pool connections once, then benchmark depth=2, limit=150, truncate=true on 150-node 600-edge graph.
  await apps.graph(adminAccess, published, { object: { type: 'Person', id: 'p-root' }, depth: 1, limit: 10, truncate: true });
  let depth2Queries = 0;
  const t0 = performance.now();
  const depth2Graph = await f.db.measureQueries(async count => {
    const res = await apps.graph(adminAccess, published, {
      object: { type: 'Person', id: 'p-root' },
      depth: 2,
      limit: 150,
      truncate: true,
    });
    depth2Queries = count();
    return res;
  });
  const depth2Ms = performance.now() - t0;

  assert.equal(depth2Graph.nodes.length, 147, 'depth=2 should reach exact 147 nodes within 2 hops');
  assert.equal(depth2Graph.truncated, false);
  assert.ok(depth2Graph.edges.length >= 400, `Expected rich edge set, got ${depth2Graph.edges.length}`);
  assert.ok(depth2Queries <= 25, `Expected batched query count <= 25 (vs ~600+ N+1), got ${depth2Queries}`);
  const depth2BudgetMs = process.env.CI ? 250 : 100;
  assert.ok(depth2Ms < depth2BudgetMs, `Expected batched depth=2 explore_graph < ${depth2BudgetMs}ms, took ${depth2Ms.toFixed(1)}ms`);

  // Verify zero duplicate edges & all endpoints valid + derived properties enriched!
  const nodeKeys = new Set(depth2Graph.nodes.map(n => JSON.stringify(n.ref)));
  const edgeKeys = new Set<string>();
  for (const edge of depth2Graph.edges) {
    assert.ok(nodeKeys.has(JSON.stringify(edge.from)));
    assert.ok(nodeKeys.has(JSON.stringify(edge.to)));
    const ek = JSON.stringify([edge.type, edge.name, edge.from, edge.to]);
    assert.equal(edgeKeys.has(ek), false, `Duplicate edge emitted: ${ek}`);
    edgeKeys.add(ek);
  }
  const sampleCommitment = depth2Graph.nodes.find(n => n.ref.type === 'Commitment');
  assert.ok(sampleCommitment, 'Expected Commitment node in graph');
  assert.equal(
    sampleCommitment.properties.doubleWeight,
    Number(sampleCommitment.properties.weight) * 2,
    'Derived properties must be enriched identically to follow()',
  );

  // 2. Benchmark depth=3, limit=150, truncate=true
  let depth3Queries = 0;
  const t3 = performance.now();
  const depth3Graph = await f.db.measureQueries(async count => {
    const res = await apps.graph(adminAccess, published, {
      object: { type: 'Person', id: 'p-root' },
      depth: 3,
      limit: 150,
      truncate: true,
    });
    depth3Queries = count();
    return res;
  });
  const depth3Ms = performance.now() - t3;
  assert.equal(depth3Graph.nodes.length, 150);
  assert.ok(depth3Queries <= 40, `Expected batched depth=3 queries <= 40, got ${depth3Queries}`);
  const depth3BudgetMs = process.env.CI ? 350 : 150;
  assert.ok(depth3Ms < depth3BudgetMs, `Expected batched depth=3 explore_graph < ${depth3BudgetMs}ms, took ${depth3Ms.toFixed(1)}ms`);

  // 3. Strict early termination with small limit (limit=10, depth=3, truncate=true)
  let earlyQueries = 0;
  const earlyGraph = await f.db.measureQueries(async count => {
    const res = await apps.graph(adminAccess, published, {
      object: { type: 'Person', id: 'p-root' },
      depth: 3,
      limit: 10,
      truncate: true,
    });
    earlyQueries = count();
    return res;
  });
  assert.equal(earlyGraph.nodes.length, 10);
  assert.equal(earlyGraph.truncated, true);
  assert.ok(earlyQueries <= 10, `Strict early termination should stop after depth 0 wave (queries=${earlyQueries})`);
  const earlyKeys = new Set(earlyGraph.nodes.map(n => JSON.stringify(n.ref)));
  for (const edge of earlyGraph.edges) {
    assert.ok(earlyKeys.has(JSON.stringify(edge.from)));
    assert.ok(earlyKeys.has(JSON.stringify(edge.to)));
  }

  // 4. Exact 409 Conflict preserved when truncate is false or omitted
  await assert.rejects(
    () => apps.graph(adminAccess, published, { object: { type: 'Person', id: 'p-root' }, depth: 2, limit: 10 }),
    (err: unknown) => err instanceof Conflict && /exceeds/i.test((err as Error).message),
  );
  await assert.rejects(
    () => apps.graph(adminAccess, published, { object: { type: 'Person', id: 'p-root' }, depth: 2, limit: 10, truncate: false }),
    (err: unknown) => err instanceof Conflict,
  );

  // 5. Security enforcement: restricted principal WITHOUT TOP_SECRET marking & WITHOUT Person.secretNote & WITHOUT Event view_objects
  const restrictedPrincipal: Principal = { owner: publisherPrincipal.owner, scopes: ['ontology:read'] };
  // Use a separate owner who shares an org, OR remove marking/property grant from a second principal reading org-scoped objects!
  // Let's create a shared Organization and put 2 Matters (1 marked TOP_SECRET, 1 public) + 2 Persons + 1 Event in it!
  const orgs = new Organizations(f.db);
  await orgs.create(adminAccess, { id: 'graph-sec-org', displayName: 'Graph Security Org' });
  const restrictedUser: Principal = { owner: 'user:perf-restricted', scopes: ['ontology:read'] };
  await orgs.setMember(adminAccess, { organizationId: 'graph-sec-org', memberOwner: restrictedUser.owner, role: 'viewer' });
  // Grant restrictedUser read on Person & Matter ONLY (no Event, no Person.secretNote, no TOP_SECRET marking!)
  await setGrants(f.db, restrictedUser.owner, [
    { resource: doc.id, permission: 'view_definition' },
    { resource: `${doc.id}/object/Person`, permission: 'view_objects' },
    { resource: `${doc.id}/object/Matter`, permission: 'view_objects' },
  ]);
  const orgAdminAccess = (await Access.load(f.db, publisherPrincipal)).forOrganization('graph-sec-org');
  const orgObjects = new Objects(f.db, published, orgAdminAccess);
  await orgObjects.createBatch([
    { ref: { type: 'Person', id: 'org-p1' }, properties: { id: 'org-p1', name: 'Org Alice', secretNote: 'CLASSIFIED-NOTE' } },
    { ref: { type: 'Matter', id: 'org-m-pub' }, properties: { id: 'org-m-pub', title: 'Public Matter' } },
    { ref: { type: 'Event', id: 'org-e1' }, properties: { id: 'org-e1', title: 'Hidden Event' } },
  ]);
  await new Objects(f.db, published, (await Access.load(f.db, publisherPrincipal)).forOrganization('graph-sec-org')).create(
    { type: 'Matter', id: 'org-m-sec' },
    { id: 'org-m-sec', title: 'Secret Matter', markings: ['TOP_SECRET'] },
  );
  await orgObjects.linkBatch([
    { type: 'PersonOwnsMatter', from: { type: 'Person', id: 'org-p1' }, to: { type: 'Matter', id: 'org-m-pub' } },
    { type: 'PersonOwnsMatter', from: { type: 'Person', id: 'org-p1' }, to: { type: 'Matter', id: 'org-m-sec' } },
    { type: 'PersonAttendsEvent', from: { type: 'Person', id: 'org-p1' }, to: { type: 'Event', id: 'org-e1' } },
  ]);

  const restrictedOrgAccess = (await Access.load(f.db, restrictedUser)).forOrganization('graph-sec-org');
  const restrictedGraph = await apps.graph(restrictedOrgAccess, published, {
    object: { type: 'Person', id: 'org-p1' },
    depth: 2,
    limit: 50,
    truncate: true,
  });
  const restrictedIds = restrictedGraph.nodes.map(n => `${n.ref.type}:${n.ref.id}`).sort();
  assert.deepEqual(
    restrictedIds,
    ['Matter:org-m-pub', 'Person:org-p1'],
    'Restricted user MUST NOT see TOP_SECRET Matter or unauthorized Event',
  );
  const restrictedAlice = restrictedGraph.nodes.find(n => n.ref.id === 'org-p1')!;
  assert.equal(restrictedAlice.properties.secretNote, null, 'Property-security guarded secretNote MUST be masked to null');

  // Admin in same org DOES see all 4 nodes and unmasked secretNote!
  const adminOrgGraph = await apps.graph(orgAdminAccess, published, {
    object: { type: 'Person', id: 'org-p1' },
    depth: 2,
    limit: 50,
    truncate: true,
  });
  assert.equal(adminOrgGraph.nodes.length, 4);
  assert.equal(adminOrgGraph.nodes.find(n => n.ref.id === 'org-p1')!.properties.secretNote, 'CLASSIFIED-NOTE');

  // Emit benchmark summary to test output for verification logs
  console.log(
    `[BENCH explore_graph 150n/600e] depth=2: ${depth2Ms.toFixed(1)}ms (${depth2Queries} queries), depth=3: ${depth3Ms.toFixed(1)}ms (${depth3Queries} queries), early-stop(limit=10): ${earlyQueries} queries`,
  );
  void restrictedPrincipal;
});

test('gateway native br/gzip compression, pre-compressed Workbench assets, modulepreload, 304 ETag, and cross-principal cache isolation', async t => {
  const f = await openTestDb();
  t.after(f.close);

  const doc = makePerfOntology('1', 28);
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map([['PingEcho', async input => input]]), new Map());
  const metadata = new Metadata(f.db, doc.id);

  const adminA: Principal = { owner: 'user:cache-admin-a', scopes: ['ontology:read', 'ontology:write'] };
  const readerB: Principal = { owner: 'user:cache-reader-b', scopes: ['ontology:read'] };

  await setGrants(f.db, adminA.owner, [
    ...businessGrants(modelDef),
    { resource: doc.id, permission: 'manage_definition' },
  ]);
  const publishedV1 = await metadata.publish(doc, capabilities, await Access.load(f.db, adminA));

  // Reader B has view_definition ONLY on Person and Matter (NOT SecretVault, NOT manage/edit_definition!)
  await setGrants(f.db, readerB.owner, [
    { resource: `${doc.id}/object/Person`, permission: 'view_definition' },
    { resource: `${doc.id}/object/Person`, permission: 'view_objects' },
    { resource: `${doc.id}/object/Matter`, permission: 'view_definition' },
    { resource: `${doc.id}/object/Matter`, permission: 'view_objects' },
  ]);

  const tokenMap = new Map<string, Principal>([
    ['tok-admin-a', adminA],
    ['tok-reader-b', readerB],
  ]);

  const probe = http.createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const port = (probe.address() as { port: number }).port;
  await new Promise<void>(resolve => probe.close(() => resolve()));
  const origin = `http://127.0.0.1:${port}`;

  const config = {
    PORT: port,
    HOST: '127.0.0.1',
    PUBLIC_URL: origin,
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_SIGNUP: 'closed',
  } as Config;

  const host = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async token => {
      const p = tokenMap.get(token);
      if (!p) throw new Error('Invalid token');
      return p;
    },
    undefined,
    { licenseGate: false, warmKernel: false },
  );

  const server = host.app.listen(port, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));

  // 1. GET /ontology compression (br & gzip >= 4x smaller) + Vary + ETag + 304 Not Modified
  const ontRaw = await rawHttpRequest(origin, 'GET', '/ontology', {
    authorization: 'Bearer tok-admin-a',
    'accept-encoding': 'identity',
  });
  assert.equal(ontRaw.status, 200);
  assert.equal(ontRaw.headers['content-encoding'], undefined);
  assert.match(String(ontRaw.headers['vary'] ?? ''), /Accept-Encoding/i);
  assert.match(String(ontRaw.headers['cache-control'] ?? ''), /private/i);
  const etagA = String(ontRaw.headers['etag'] ?? '');
  assert.ok(etagA.startsWith('"') && etagA.endsWith('"'), `Expected strong ETag, got ${etagA}`);

  const ontBr = await rawHttpRequest(origin, 'GET', '/ontology', {
    authorization: 'Bearer tok-admin-a',
    'accept-encoding': 'gzip, deflate, br',
  });
  assert.equal(ontBr.status, 200);
  assert.equal(ontBr.headers['content-encoding'], 'br');
  assert.match(String(ontBr.headers['vary'] ?? ''), /Accept-Encoding/i);
  assert.equal(ontBr.headers['etag'], etagA);
  const brRatio = ontRaw.body.length / ontBr.body.length;
  assert.ok(brRatio >= 4, `Expected /ontology br >= 4x smaller (raw=${ontRaw.body.length}, br=${ontBr.body.length}, ratio=${brRatio.toFixed(1)}x)`);
  assert.deepEqual(brotliDecompressSync(ontBr.body), ontRaw.body);

  const ontGz = await rawHttpRequest(origin, 'GET', '/ontology', {
    authorization: 'Bearer tok-admin-a',
    'accept-encoding': 'gzip',
  });
  assert.equal(ontGz.status, 200);
  assert.equal(ontGz.headers['content-encoding'], 'gzip');
  const gzRatio = ontRaw.body.length / ontGz.body.length;
  assert.ok(gzRatio >= 4, `Expected /ontology gzip >= 4x smaller (raw=${ontRaw.body.length}, gz=${ontGz.body.length}, ratio=${gzRatio.toFixed(1)}x)`);
  assert.deepEqual(gunzipSync(ontGz.body), ontRaw.body);

  // Instant 304 Not Modified on If-None-Match
  const ont304 = await rawHttpRequest(origin, 'GET', '/ontology', {
    authorization: 'Bearer tok-admin-a',
    'accept-encoding': 'br',
    'if-none-match': etagA,
  });
  assert.equal(ont304.status, 304);
  assert.equal(ont304.body.length, 0);
  assert.equal(ont304.headers['etag'], etagA);
  assert.ok(host.metadataCacheStats().hits >= 2, 'Expected metadataResponseCache hits on warm /ontology reads');

  // 2. Cross-principal isolation on GET /ontology: readerB NEVER sees SecretVault or adminA's cached response!
  const ontB = await rawHttpRequest(origin, 'GET', '/ontology', {
    authorization: 'Bearer tok-reader-b',
    'accept-encoding': 'br',
    'if-none-match': etagA, // Even passing adminA's ETag must NOT 304 or leak!
  });
  assert.equal(ontB.status, 200);
  assert.notEqual(ontB.headers['etag'], etagA, 'Different principal must get distinct ETag');
  const parsedB = JSON.parse(
    (ontB.headers['content-encoding'] === 'br' ? brotliDecompressSync(ontB.body) : ontB.body).toString('utf8'),
  ) as { objectTypes: Array<{ apiName: string }> };
  const bTypeNames = parsedB.objectTypes.map(t => t.apiName);
  assert.ok(bTypeNames.includes('Person'));
  assert.ok(!bTypeNames.includes('SecretVault'), 'readerB MUST NEVER receive adminA cached SecretVault!');

  // 3. POST /ontology/services/raw_definition: br/gzip >= 4x, ETag 304, and cross-principal denial for member readerB!
  const rawDefRaw = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/raw_definition',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(rawDefRaw.status, 200);
  const rawDefEtag = String(rawDefRaw.headers['etag'] ?? '');
  assert.ok(rawDefEtag.startsWith('"'));

  const rawDefBr = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/raw_definition',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'br' },
    '{}',
  );
  assert.equal(rawDefBr.status, 200);
  assert.equal(rawDefBr.headers['content-encoding'], 'br');
  assert.ok(rawDefRaw.body.length / rawDefBr.body.length >= 4, 'Expected raw_definition br >= 4x smaller');
  assert.deepEqual(brotliDecompressSync(rawDefBr.body), rawDefRaw.body);

  const rawDef304 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/raw_definition',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'br', 'if-none-match': rawDefEtag },
    '{}',
  );
  assert.equal(rawDef304.status, 304);
  assert.equal(rawDef304.body.length, 0);

  // readerB is a member -> MUST get 403 and NEVER receive adminA's cached raw_definition!
  const rawDefB = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/raw_definition',
    { authorization: 'Bearer tok-reader-b', 'content-type': 'application/json', 'accept-encoding': 'br', 'if-none-match': rawDefEtag },
    '{}',
  );
  assert.equal(rawDefB.status, 403);

  // 4. Pre-compressed Workbench HTML (<link rel="modulepreload">, Cache-Control: no-store) & JS assets (immutable, br >= 4x, 304)!
  const wbHtmlRes = await rawHttpRequest(origin, 'GET', '/workbench/', { 'accept-encoding': 'br' });
  assert.equal(wbHtmlRes.status, 200);
  assert.equal(wbHtmlRes.headers['content-encoding'], 'br');
  assert.equal(wbHtmlRes.headers['cache-control'], 'no-store');
  assert.match(String(wbHtmlRes.headers['vary'] ?? ''), /Accept-Encoding/i);
  const wbHtml = brotliDecompressSync(wbHtmlRes.body).toString('utf8');
  assert.match(wbHtml, /<link rel="modulepreload" href="\/workbench\/build\/[^"]+\/format\.js"/);
  const coreJsMatch = wbHtml.match(/src="(\/workbench\/build\/[^"]+\/core\.js)"/);
  assert.ok(coreJsMatch, 'Expected hashed core.js asset URL in /workbench/ HTML');
  const coreJsPath = coreJsMatch[1]!;

  const coreRaw = await rawHttpRequest(origin, 'GET', coreJsPath, { 'accept-encoding': 'identity' });
  assert.equal(coreRaw.status, 200);
  const coreBr = await rawHttpRequest(origin, 'GET', coreJsPath, { 'accept-encoding': 'br' });
  assert.equal(coreBr.status, 200);
  assert.equal(coreBr.headers['content-encoding'], 'br');
  assert.equal(coreBr.headers['cache-control'], 'public, max-age=31536000, immutable');
  assert.match(String(coreBr.headers['vary'] ?? ''), /Accept-Encoding/i);
  const coreBrRatio = coreRaw.body.length / coreBr.body.length;
  assert.ok(coreBrRatio >= 4, `Expected core.js br >= 4x smaller (raw=${coreRaw.body.length}, br=${coreBr.body.length}, ratio=${coreBrRatio.toFixed(1)}x)`);
  assert.deepEqual(brotliDecompressSync(coreBr.body), coreRaw.body);

  const core304 = await rawHttpRequest(origin, 'GET', coreJsPath, {
    'accept-encoding': 'br',
    'if-none-match': String(coreBr.headers['etag']),
  });
  assert.equal(core304.status, 304);
  assert.equal(core304.body.length, 0);

  // 5. Tiny JSON response (< 1024B) must NOT be compressed, and SSE streams must NOT be compressed or buffered!
  const tinyRes = await rawHttpRequest(origin, 'GET', '/identity', {
    authorization: 'Bearer tok-admin-a',
    'accept-encoding': 'br, gzip',
  });
  assert.equal(tinyRes.status, 200);
  assert.equal(tinyRes.headers['content-encoding'], undefined, 'Tiny <1024B response must not be compressed');

  // Verify SSE route skips compression even with Accept-Encoding: br and > 1024B payload
  host.app.get('/__test_sse_skip', (_req, res) => {
    res.setHeader('Content-Type', 'text/event-stream');
    res.setHeader('Cache-Control', 'no-store');
    res.write('data: ' + 'x'.repeat(2048) + '\n\n');
    res.end();
  });
  const sseRes = await rawHttpRequest(origin, 'GET', '/__test_sse_skip', {
    authorization: 'Bearer tok-admin-a',
    'accept-encoding': 'br, gzip',
  });
  assert.equal(sseRes.status, 200);
  assert.equal(sseRes.headers['content-encoding'], undefined, 'SSE stream MUST NEVER be compressed');
  assert.match(sseRes.body.toString('utf8'), /^data: x{2048}\n\n$/);

  // 6. Hot-read commit-watermarked LRU cache: hit verification, cross-principal isolation, and write/release invalidation!
  clearHotReadCache(f.db);
  const adminAccess = await Access.load(f.db, adminA);
  await saveWorkshopView(f.db, adminAccess, publishedV1, {
    id: 'ops-board',
    title: 'Ops Board V1',
    version: '1.0.0',
    views: [{ id: 'people-table', title: 'People', kind: 'list', objectType: 'Person', columns: ['id', 'name'] }],
  });

  const beforeStats = getHotReadCacheStats(f.db);
  const views1 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/installed_solution_views',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(views1.status, 200);
  const views1Json = JSON.parse(views1.body.toString('utf8')) as { items: Array<{ title?: string }> };
  assert.equal(views1Json.items.length, 1);
  assert.equal(views1Json.items[0]!.title, 'Ops Board V1');

  const views2 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/installed_solution_views',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(views2.status, 200);
  const afterHitStats = getHotReadCacheStats(f.db);
  assert.equal(afterHitStats.hits, beforeStats.hits + 1, 'Second identical installed_solution_views call must hit hot-read cache');

  // Cross-principal check on hot-read cache: readerB MUST NOT see adminA's cached installed_solution_views!
  const viewsB = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/installed_solution_views',
    { authorization: 'Bearer tok-reader-b', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(viewsB.status, 200);
  const viewsBJson = JSON.parse(viewsB.body.toString('utf8')) as { items: unknown[] };
  assert.equal(viewsBJson.items.length, 0, 'readerB MUST NEVER receive adminA cached installed_solution_views');

  // Cross-org isolation on hot-read cache: adminA in org-alpha MUST NOT receive adminA's personal installed_solution_views!
  const orgs = new Organizations(f.db);
  await orgs.create(adminAccess, { id: 'cache-org-alpha', displayName: 'Cache Org Alpha' });
  const viewsOrgAlpha = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/installed_solution_views',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    JSON.stringify({ _organization: 'cache-org-alpha' }),
  );
  assert.equal(viewsOrgAlpha.status, 200);
  const viewsOrgAlphaJson = JSON.parse(viewsOrgAlpha.body.toString('utf8')) as { items: unknown[] };
  assert.equal(viewsOrgAlphaJson.items.length, 0, 'Org-scoped read MUST NEVER receive personal-scope cached views');

  // Also verify machinery_reviews hot-read caching hit + miss behavior
  const mr1 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/machinery_reviews',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(mr1.status, 200);
  const hitsBeforeMr2 = getHotReadCacheStats(f.db).hits;
  const mr2 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/machinery_reviews',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(mr2.status, 200);
  assert.equal(getHotReadCacheStats(f.db).hits, hitsBeforeMr2 + 1, 'Second machinery_reviews call must hit hot-read cache');

  // Write invalidation 1: save_workshop_view updates title -> immediately invalidates cached installed_solution_views!
  await saveWorkshopView(f.db, adminAccess, publishedV1, {
    id: 'ops-board',
    title: 'Ops Board V2',
    version: '1.1.0',
    views: [{ id: 'people-table', title: 'People', kind: 'list', objectType: 'Person', columns: ['id', 'name'] }],
  });
  const views3 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/installed_solution_views',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  const views3Json = JSON.parse(views3.body.toString('utf8')) as { items: Array<{ title?: string }> };
  assert.equal(views3Json.items[0]!.title, 'Ops Board V2', 'Mutation to solution_installations must immediately invalidate hot-read cache');

  // Write invalidation 2: commit advancing change_commits watermark immediately invalidates cached machinery_processes!
  const mp1 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/machinery_processes',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(mp1.status, 200);
  const mp2 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/machinery_processes',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(mp2.status, 200);
  const hitsBeforeCommit = getHotReadCacheStats(f.db).hits;
  const missesBeforeCommit = getHotReadCacheStats(f.db).misses;
  // Create a committed object write (advances change_commits commitWatermark!)
  await new Objects(f.db, publishedV1, adminAccess).create(
    { type: 'Person', id: 'commit-trigger-1' },
    { id: 'commit-trigger-1', name: 'Commit Trigger' },
  );
  const mp3 = await rawHttpRequest(
    origin,
    'POST',
    '/ontology/services/machinery_processes',
    { authorization: 'Bearer tok-admin-a', 'content-type': 'application/json', 'accept-encoding': 'identity' },
    '{}',
  );
  assert.equal(mp3.status, 200);
  assert.equal(getHotReadCacheStats(f.db).hits, hitsBeforeCommit, 'Commit advancing watermark must NOT return stale cache hit');
  assert.equal(getHotReadCacheStats(f.db).misses, missesBeforeCommit + 1, 'Commit advancing watermark must trigger fresh miss');

  // Release invalidation: publishing v2 immediately invalidates /ontology ETag!
  const docV2 = makePerfOntology('2', 28);
  await metadata.publish(docV2, capabilities, await Access.load(f.db, adminA));
  const ontV2 = await rawHttpRequest(origin, 'GET', '/ontology', {
    authorization: 'Bearer tok-admin-a',
    'accept-encoding': 'br',
    'if-none-match': etagA,
  });
  assert.equal(ontV2.status, 200, 'New releaseDigest must invalidate old ETag and return 200');
  assert.notEqual(ontV2.headers['etag'], etagA);

  console.log(
    `[BENCH compression] /ontology raw=${ontRaw.body.length}B -> br=${ontBr.body.length}B (${brRatio.toFixed(1)}x), gz=${ontGz.body.length}B (${gzRatio.toFixed(1)}x), 304=${ont304.elapsedMs.toFixed(2)}ms; core.js raw=${coreRaw.body.length}B -> br=${coreBr.body.length}B (${coreBrRatio.toFixed(1)}x) in ${coreBr.elapsedMs.toFixed(2)}ms`,
  );
});

test('gateway startup triggers non-blocking eigos-kernel background warm-up when EIGOS_KERNEL=route', async t => {
  const f = await openTestDb();
  t.after(f.close);

  const doc = makePerfOntology('1', 1);
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map([['PingEcho', async input => input]]), new Map());
  const metadata = new Metadata(f.db, doc.id);
  const admin: Principal = { owner: 'user:warm-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, admin.owner, [...businessGrants(modelDef), { resource: doc.id, permission: 'manage_definition' }]);
  await metadata.publish(doc, capabilities, await Access.load(f.db, admin));

  const config = {
    PORT: 0,
    HOST: '127.0.0.1',
    PUBLIC_URL: 'http://127.0.0.1:4999',
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_SIGNUP: 'closed',
  } as Config;

  let kernelForCalls = 0;
  let supportsSqlCalls = 0;
  const sqlPayloads: Array<Record<string, unknown>> = [];

  const mockClient = {
    supportsSql: async () => {
      supportsSqlCalls++;
      return true;
    },
    sqlQuery: async (payload: Record<string, unknown>) => {
      sqlPayloads.push(payload);
      return { columns: [{ name: 'ready', dataType: 'Int64' }], rows: [{ ready: 1 }], rowCount: 1, truncated: false, executionMs: 0.4, commit: 0 };
    },
  } as unknown as KernelClient;

  const origKernels = Objects.kernels;
  t.after(() => {
    Objects.kernels = origKernels;
  });

  // 1. When mode === 'off', warm-up must NOT run.
  Objects.kernels = () => ({
    mode: 'off',
    registry: {
      kernelFor: async () => {
        kernelForCalls++;
        return mockClient;
      },
    },
  });
  const offHost = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async () => admin,
    undefined,
    { licenseGate: false },
  );
  assert.equal(offHost.kernelWarmUp, undefined);
  assert.equal(kernelForCalls, 0);

  // 2. When mode === 'route', createHostApp returns immediately while background warm-up executes cleanly!
  Objects.kernels = () => ({
    mode: 'route',
    registry: {
      kernelFor: async (_db, _model, wait) => {
        assert.equal(wait, true);
        kernelForCalls++;
        return mockClient;
      },
    },
  });
  const routeHost = createHostApp(
    config,
    f.db,
    { ...capabilities, projectTaskResult: value => value },
    doc.id,
    async () => admin,
    undefined,
    { licenseGate: false },
  );
  assert.ok(routeHost.kernelWarmUp, 'Expected non-blocking kernelWarmUp promise when EIGOS_KERNEL=route');
  await routeHost.kernelWarmUp;
  assert.equal(kernelForCalls, 1);
  assert.equal(supportsSqlCalls, 1);
  assert.equal(sqlPayloads.length, 1);
  assert.equal(sqlPayloads[0]!.sql, 'SELECT 1 AS ready');
  assert.deepEqual(sqlPayloads[0]!.objectTypes, []);
});

test('hot-read cache TTL expires DB-backed entries for cross-process writes and followBatch disambiguates duplicate multi-scope target IDs', async t => {
  const f = await openTestDb();
  t.after(f.close);

  const doc = makePerfOntology('1', 1);
  const modelDef = new Ontology(doc);
  const capabilities = assembleRuntime(f.db, doc.functionTypes, new Map([['PingEcho', async input => input]]), new Map());
  const metadata = new Metadata(f.db, doc.id);
  const admin: Principal = { owner: 'user:ttl-multiscope-admin', scopes: ['ontology:read', 'ontology:write'] };
  await setGrants(f.db, admin.owner, [...businessGrants(modelDef), { resource: doc.id, permission: 'manage_definition' }]);
  const published = await metadata.publish(doc, capabilities, await Access.load(f.db, admin));

  // Part A: Deterministic zero-sleep TTL expiry for cross-process writes to DB-backed HOT_READ_OPERATIONS
  clearHotReadCache(f.db);
  let fakeNow = 1_000_000;
  const restoreClock = configureHotReadCacheForTest({ now: () => fakeNow, ttlMs: DEFAULT_HOT_READ_TTL_MS });
  t.after(restoreClock);

  const services = ontologyServices(
    f.db,
    metadata,
    { ...capabilities, projectTaskResult: value => value },
    capabilities.functions,
    capabilities.effects,
    capabilities.actions,
    doc.id,
  );
  const reviewsSvc = services.get('machinery_reviews')!;
  const processesSvc = services.get('machinery_processes')!;

  const initialReviews = (await reviewsSvc.invoke(admin, {})) as { items: Array<{ id: string; name: string }> };
  assert.equal(initialReviews.items.length, 0);
  const initialProcesses = (await processesSvc.invoke(admin, {})) as { items: unknown[] };
  assert.ok(initialProcesses.items.length >= 1);

  // Simulate an external daemon / CLI process inserting a Machinery review directly into object_rules
  // using an independent pg.Client so this process's db.introspectionMutationSeq does NOT change!
  const seqBeforeExternal = f.db.introspectionMutationSeq;
  const externalClient = new pg.Client({ connectionString: process.env.EIGOS_TEST_DATABASE_URL! });
  await externalClient.connect();
  t.after(() => externalClient.end().catch(() => {}));
  const externalReviewId = randomUUID();
  const processLogType = (initialProcesses.items[0] as { type: string }).type;
  await externalClient.query(
    `INSERT INTO ${f.db.schema}.object_rules(id, owner, actor_owner, ontology, name, body, revision, enabled, scopes)
     VALUES($1, $2, $2, $3, $4, $5::jsonb, 1, false, $6::jsonb)`,
    [
      externalReviewId,
      admin.owner,
      doc.id,
      'Cross-Process Daemon Review',
      JSON.stringify({
        machineryReview: {
          name: 'Cross-Process Daemon Review',
          type: processLogType,
          periodDays: 7,
          durationClock: 'recordedAt',
          minCases: 2,
        },
      }),
      JSON.stringify(admin.scopes),
    ],
  );
  assert.equal(f.db.introspectionMutationSeq, seqBeforeExternal, 'External process write must not bump local introspectionMutationSeq');

  // Within TTL (t + 2000ms < 5000ms): DB-backed hot read stays cached (cache hit)
  fakeNow += 2_000;
  const hitsBeforeWithinTtl = getHotReadCacheStats(f.db).hits;
  const withinTtlReviews = (await reviewsSvc.invoke(admin, {})) as { items: Array<{ id: string }> };
  assert.equal(getHotReadCacheStats(f.db).hits, hitsBeforeWithinTtl + 1, 'Entry must stay cached within TTL');
  assert.equal(withinTtlReviews.items.length, 0);

  // Past TTL (t + 5001ms > 5000ms): DB-backed hot read expires, misses, and observes cross-process write!
  fakeNow += DEFAULT_HOT_READ_TTL_MS - 2_000 + 1;
  const missesBeforeExpiry = getHotReadCacheStats(f.db).misses;
  const afterTtlReviews = (await reviewsSvc.invoke(admin, {})) as { items: Array<{ id: string; name: string }> };
  assert.equal(getHotReadCacheStats(f.db).misses, missesBeforeExpiry + 1, 'Expired DB-backed entry must trigger a fresh miss');
  assert.equal(afterTtlReviews.items.length, 1, 'Fresh read after TTL expiry must see cross-process object_rules write');
  assert.equal(afterTtlReviews.items[0]!.id, externalReviewId);

  // Meanwhile, release-immutable machinery_processes stays cached past TTL while release & commit watermark are unchanged
  const hitsBeforeProc = getHotReadCacheStats(f.db).hits;
  await processesSvc.invoke(admin, {});
  assert.equal(getHotReadCacheStats(f.db).hits, hitsBeforeProc + 1, 'Release-immutable machinery_processes should remain cached');

  // Part B: Multi-scope target ID disambiguation in Objects.followBatch
  const adminAccess = await Access.load(f.db, admin);
  const orgs = new Organizations(f.db);
  await orgs.create(adminAccess, { id: 'dup-target-org', displayName: 'Duplicate Target Org' });

  // Private scope: p-priv -> Matter(id='shared-m-id', title='Private Scope Matter')
  const privObjects = new Objects(f.db, published, await Access.load(f.db, admin));
  await privObjects.createBatch([
    { ref: { type: 'Person', id: 'p-priv' }, properties: { id: 'p-priv', name: 'Private Source' } },
    { ref: { type: 'Matter', id: 'shared-m-id' }, properties: { id: 'shared-m-id', title: 'Private Scope Matter' } },
  ]);
  await privObjects.link({
    type: 'PersonOwnsMatter',
    from: { type: 'Person', id: 'p-priv' },
    to: { type: 'Matter', id: 'shared-m-id' },
  });

  // Org scope: p-org -> Matter(id='shared-m-id', title='Org Scope Matter')
  const orgAccess = (await Access.load(f.db, admin)).forOrganization('dup-target-org');
  const orgObjects = new Objects(f.db, published, orgAccess);
  await orgObjects.createBatch([
    { ref: { type: 'Person', id: 'p-org' }, properties: { id: 'p-org', name: 'Org Source' } },
    { ref: { type: 'Matter', id: 'shared-m-id' }, properties: { id: 'shared-m-id', title: 'Org Scope Matter' } },
  ]);
  await orgObjects.link({
    type: 'PersonOwnsMatter',
    from: { type: 'Person', id: 'p-org' },
    to: { type: 'Matter', id: 'shared-m-id' },
  });

  // Multi-scope reader sees BOTH private and org scopes simultaneously
  const multiScopeObjects = new Objects(f.db, published, await Access.load(f.db, admin));
  const batch = await multiScopeObjects.followBatch(
    [
      { type: 'Person', id: 'p-priv' },
      { type: 'Person', id: 'p-org' },
    ],
    'matters',
    'Person',
  );
  const privTargets = batch.bySource.get('p-priv') ?? [];
  const orgTargets = batch.bySource.get('p-org') ?? [];
  assert.equal(privTargets.length, 1);
  assert.equal(orgTargets.length, 1);
  assert.equal(privTargets[0]!.properties.title, 'Private Scope Matter', 'Private source must resolve its own scope Matter');
  assert.equal(orgTargets[0]!.properties.title, 'Org Scope Matter', 'Org source must NOT be cross-wired to private scope Matter');
  assert.equal(
    batch.targetOwners.has('shared-m-id'),
    false,
    'Ambiguous target ID seen across multiple target_owners must be omitted from targetOwners map',
  );
});
