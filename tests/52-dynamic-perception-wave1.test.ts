import assert from 'node:assert/strict';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { dispatchAutomation } from '../apps/indexer/dispatch.js';
import { documentChunkLink, documentChunkType, documentDefinition, documentType } from '../packages/ontology/documents.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { initializeAutomation } from '../packages/runtime/automation.js';
import { consumerLag } from '../packages/runtime/change-feed.js';
import { latestCommit } from '../packages/runtime/commit-watermarks.js';
import { ChangeSubscriptions, initializeChangeSubscriptions } from '../packages/runtime/change-subscriptions.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { aggregateWithKernel, evaluateWithKernel, followWithKernel, KernelClient, queryWithKernel } from '../packages/runtime/kernel/client.js';
import { ArchiveCodec, initializeLogArchives, LogRetention } from '../packages/runtime/log-retention.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects } from '../packages/runtime/objects.js';
import { querySchema } from '../packages/runtime/query-contract.js';
import { initializeObservationInterests, ObservationInterests } from '../packages/runtime/observation-interests.js';
import { initializeScenarioLifecycle, Scenarios } from '../packages/runtime/scenarios.js';
import { initializeSemantic, SemanticSearch } from '../packages/runtime/semantic.js';
import { SemanticIndexer } from '../packages/runtime/semantic-indexer.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { fixture, principal } from './platform-fixture.js';

const binary = process.env.EIGOS_KERNEL_BIN;
type Clearance = { sensitivity: 'INTERNAL' | 'CONFIDENTIAL'; compartments: string[] } | undefined;
const clearances: Clearance[] = [undefined, { sensitivity: 'INTERNAL', compartments: [] }, { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] }];

const values = (items: { ref: unknown; revision: number; properties: Record<string, unknown> }[]) => items.map(item => ({
  ref: item.ref, revision: item.revision,
  properties: Object.fromEntries(Object.entries(item.properties).filter(([, value]) => value !== null && value !== undefined)),
}));
const sorted = (requirements: unknown[]) => requirements.map(item => JSON.stringify(item)).sort();
const noKernel = { mode: 'off' as const, registry: { kernelFor: async () => undefined } };

async function withQueryKernels<T>(use: ReturnType<typeof Objects.kernels>, operation: () => Promise<T>) {
  const previous = Objects.kernels;
  Objects.kernels = () => use;
  try { return await operation(); } finally { Objects.kernels = previous; }
}

function sameDependencies(kernel: string[], reference: string[], label: string) {
  type Req = { permission: string; resource: string; security?: string; row?: { type: string; id: string; fields: string[] } };
  const parse = (items: string[]) => items.map(item => JSON.parse(item) as Req);
  const rows = (items: Req[]) => new Map(items.filter(item => item.row).map(item => [item.row!.type + '/' + item.row!.id, new Set(item.row!.fields)]));
  const typeLevel = (items: Req[]) => items.filter(item => !item.row && item.permission !== 'view_property').map(item => JSON.stringify(item)).sort();
  const fields = (items: Req[]) => items.filter(item => item.permission === 'view_property').map(item => item.resource);
  const k = parse(kernel), r = parse(reference);
  assert.deepEqual([...rows(k).keys()].sort(), [...rows(r).keys()].sort(), label + ' rows');
  for (const [key, read] of rows(k)) assert([...read].every(field => rows(r).get(key)!.has(field)), label + ' fields of ' + key);
  assert.deepEqual(typeLevel(k), typeLevel(r), label + ' type-level');
  const extra = fields(k).filter(field => !fields(r).includes(field));
  assert.deepEqual(extra, [], label + ' extra property deps');
}

function same(
  kernel: { result: unknown; classification: unknown; requirements: string[]; markings: string[] },
  reference: { result: unknown; classification: unknown; requirements: string[]; markings: string[] },
  label: string,
) {
  assert.deepEqual(kernel.result, reference.result, label + ' result');
  assert.deepEqual(kernel.classification, reference.classification, label + ' classification');
  sameDependencies(kernel.requirements, reference.requirements, label);
  assert.deepEqual(kernel.markings, reference.markings, label + ' markings');
}

function embedVector(text: string): number[] {
  const lower = text.toLowerCase();
  const v = [
    lower.includes('alpha') ? 1 : 0.05,
    lower.includes('beta') ? 1 : 0.05,
    lower.includes('gamma') ? 1 : 0.05,
    (text.length % 7) * 0.05 + 0.05,
  ];
  const norm = Math.hypot(...v);
  return v.map(x => x / norm);
}

test('P2.1: record_change_commit triggers pg_notify("eigos_changes") and wakes dispatchAutomation scans immediately', async () => {
  const f = await fixture();
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const wokenAt: string[] = [];
    const controller = new AbortController();
    const loop = dispatchAutomation({
      cleanup: async () => ({ more: false }),
      scans: [async (since) => {
        if (since) {
          wokenAt.push(since);
          controller.abort();
        }
        return false;
      }],
      run: async () => false,
      pool: f.db.pool,
    }, controller.signal, 15_000);
    await delay(100);
    const started = Date.now();
    await graph.create({ type: 'TestRecord', id: 'notify-1' }, { id: 'notify-1', name: 'first' });
    await loop;
    assert(wokenAt.length >= 1, 'scan loop woken by eigos_changes notification');
    assert(Date.now() - started < 5_000, 'woken well before the 15s idle fallback');
  } finally { await f.close(); }
});

test('P2.2 + P2.3 + P2.4: unified Funnel 05.4 perception (SemanticIndexer, ObservationInterests, consumerLag, retention, round-robin fairness)', async () => {
  const f = await fixture();
  try {
    await initializeActionUndo(f.db);
    await initializeScenarioLifecycle(f.db);
    await initializeAutomation(f.db);
    await initializeEffects(f.db);
    await initializeObservationInterests(f.db);
    await initializeChangeSubscriptions(f.db);
    await initializeSemantic(f.db);
    await initializeLogArchives(f.db);

    let embedCalls = 0;
    const document: OntologyDocument = structuredClone(f.model.document);
    const rec = document.objectTypes.find(t => t.apiName === 'TestRecord')!;
    rec.classificationProperty = 'label';
    rec.properties.label = {
      description: 'Row classification',
      required: false,
      schema: {
        type: 'object',
        properties: { sensitivity: { type: 'string' }, compartments: { type: 'array', items: { type: 'string' } } },
        required: ['sensitivity', 'compartments'],
        additionalProperties: false,
      },
    };
    rec.properties.status = { description: 'Status', required: false, schema: { type: 'string', enum: ['open', 'closed'] } };
    rec.properties.note = { description: 'Unindexed note', required: false, schema: { type: 'string' } };
    document.objectTypes.push({
      apiName: 'OtherRecord', displayName: 'Other', description: 'Unrelated record', primaryKey: 'id', titleProperty: 'name',
      properties: { id: { description: 'ID', schema: { type: 'string' }, required: true }, name: { description: 'Name', schema: { type: 'string' }, required: true } },
      interfaces: {},
    });
    addProcessLogs(document, [{ type: 'TestRecord', property: 'status' }]);
    const embedDef = {
      apiName: 'embedTextExternal', description: 'Synthetic external embedder', version: '1',
      parameters: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      returns: { type: 'array', items: { type: 'number' } },
      source: 'TestInventory',
    };
    document.functionTypes.push(embedDef);
    const handlers = new Map<string, (input: unknown) => Promise<unknown>>([
      ['ReadInventory', async () => ({})],
    ]);
    const capabilities = assembleRuntime(f.db, document.functionTypes, handlers,
      new Map([['TestInventory', { async assertCurrent() {}, async apply() { throw new Error('unexpected'); } }]]),
      {
        functions: [{
          definition: embedDef,
          implementationId: 'synthetic-embed-v1',
          handler: async (input: unknown) => {
            embedCalls++;
            return embedVector((input as { text: string }).text);
          },
        }],
      });
    const model = await f.metadata.publish(document, capabilities, f.publisher);
    await setGrants(f.db, principal.owner, [
      ...businessGrants(model),
      { resource: model.document.id, permission: 'manage_definition' },
      { resource: `${model.document.id}/function/embedTextExternal`, permission: 'execute_function' },
    ]);
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES($1, 'marking', 'FINANCE') ON CONFLICT DO NOTHING`,
      [principal.owner],
    );
    await setGrants(f.db, 'owner-b', businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const semantic = new SemanticSearch(f.db, capabilities.functions);
    const indexer = new SemanticIndexer(f.db, f.metadata, capabilities.functions);

    // 1. Seed existing object before enabling auto-index, then configure + enable with backfill=true.
    await graph.create({ type: 'TestRecord', id: 'r1' }, { id: 'r1', name: 'alpha seed', status: 'open' });
    await semantic.configure(access, model, { name: 'RecordName', type: 'TestRecord', property: 'name', embeddingFunction: 'embedTextExternal', dimensions: 4 });
    const enabled = await semantic.enableAutoIndex(access, model, { name: 'RecordName', backfill: true });
    assert.equal(enabled.backfillPending, true);

    assert.equal(await indexer.scanOne(true), true, 'backfill page runs');
    assert.equal(embedCalls, 1, 'backfill embeds r1 once');
    let hits = await semantic.search(access, model, { name: 'RecordName', text: 'alpha', limit: 5 });
    assert.deepEqual(hits.items.map(i => i.object.ref.id), ['r1']);

    // 2. Incremental create -> indexed automatically.
    await graph.create({ type: 'TestRecord', id: 'r2' }, { id: 'r2', name: 'beta item', status: 'open' });
    const lagBefore = await consumerLag(f.db, principal.owner);
    const semLag = lagBefore.consumers.find(c => c.kind === 'semantic_index' && c.id === 'RecordName');
    assert(semLag && semLag.lagCommits >= 1, 'consumerLag reports semantic index lag before scan');

    let callsBefore = embedCalls;
    assert.equal(await indexer.scanOne(true), true, 'incremental scan indexes r2');
    assert.equal(embedCalls, callsBefore + 1, 'incremental create embeds r2 once');
    hits = await semantic.search(access, model, { name: 'RecordName', text: 'beta', limit: 5 });
    assert.equal(hits.items[0]?.object.ref.id, 'r2');

    // 3. Edit unrelated property -> revision updated WITHOUT re-calling embedder; still searchable!
    const r2Rev = (await graph.readStored({ type: 'TestRecord', id: 'r2' })).revision;
    await graph.edit({ type: 'TestRecord', id: 'r2' }, r2Rev, { note: 'unrelated update' });
    callsBefore = embedCalls;
    assert.equal(await indexer.scanOne(true), true, 'scan processes unrelated edit');
    assert.equal(embedCalls, callsBefore, 'embedder NOT re-called when indexed text is unchanged');
    hits = await semantic.search(access, model, { name: 'RecordName', text: 'beta', limit: 5 });
    assert.equal(hits.items[0]?.object.ref.id, 'r2');

    // 4. Edit indexed property -> re-embedded & updated in search.
    const r2Rev2 = (await graph.readStored({ type: 'TestRecord', id: 'r2' })).revision;
    await graph.edit({ type: 'TestRecord', id: 'r2' }, r2Rev2, { name: 'gamma renamed' });
    callsBefore = embedCalls;
    assert.equal(await indexer.scanOne(true), true);
    assert.equal(embedCalls, callsBefore + 1, 'indexed text edit re-embeds once');
    hits = await semantic.search(access, model, { name: 'RecordName', text: 'gamma', limit: 5 });
    assert.equal(hits.items[0]?.object.ref.id, 'r2');

    // 5. Protected egress (CONFIDENTIAL row on non-local embedder) -> vector removed automatically.
    const r2Rev3 = (await graph.readStored({ type: 'TestRecord', id: 'r2' })).revision;
    await graph.edit({ type: 'TestRecord', id: 'r2' }, r2Rev3, { label: { sensitivity: 'CONFIDENTIAL', compartments: ['FINANCE'] } });
    assert.equal(await indexer.scanOne(true), true);
    hits = await semantic.search(access, model, { name: 'RecordName', text: 'gamma', limit: 5 });
    assert(!hits.items.some(i => i.object.ref.id === 'r2'), 'protected object vector removed for non-local embedder');

    // 6. Delete object -> vector removed automatically.
    const r1Rev = (await graph.readStored({ type: 'TestRecord', id: 'r1' })).revision;
    await graph.remove({ type: 'TestRecord', id: 'r1' }, r1Rev);
    assert.equal(await indexer.scanOne(true), true);
    hits = await semantic.search(await Access.load(f.db, principal), model, { name: 'RecordName', text: 'alpha', limit: 5 });
    assert.equal(hits.items.length, 0);

    // 7. ObservationInterests.scanCommittedChanges(): ignores unrelated edits, accelerates next_scan on watched object edit.
    await graph.create({ type: 'TestRecord', id: 'w1' }, { id: 'w1', name: 'watched', status: 'open' });
    const observations = new ObservationInterests(f.db, f.metadata);
    const interest = await observations.start(access, model, {
      requestId: 'watch-1',
      object: { type: 'TestRecord', id: 'w1' },
      deadline: new Date(Date.now() + 3600_000).toISOString(),
      phases: [{ name: 'wait-close', process: 'TestRecordStatusLog', wait: { maxSilenceSeconds: 600 }, complete: ['closed'] }],
    });
    const future = new Date(Date.now() + 300_000);
    await f.db.query(`UPDATE ${f.db.schema}.observation_interests SET next_scan=$2, watch_scan=NULL WHERE id=$1`, [interest.id, future]);
    await graph.create({ type: 'OtherRecord', id: 'other-1' }, { id: 'other-1', name: 'noise' });
    assert.equal(await observations.scanCommittedChanges(true), true);
    const afterNoise = (await f.db.query<{ next_scan: Date; watch_commit: string }>(
      `SELECT next_scan, watch_commit::text FROM ${f.db.schema}.observation_interests WHERE id=$1`, [interest.id],
    )).rows[0]!;
    assert.equal(afterNoise.next_scan.getTime(), future.getTime(), 'unrelated edit does not wake observation');
    assert.equal(afterNoise.watch_commit, await latestCommit(f.db, principal.owner, f.db.pool));

    const w1Rev = (await graph.readStored({ type: 'TestRecord', id: 'w1' })).revision;
    await graph.edit({ type: 'TestRecord', id: 'w1' }, w1Rev, { status: 'closed' });
    assert.equal(await observations.scanCommittedChanges(true), true);
    const afterWatched = (await f.db.query<{ next_scan: Date; watch_commit: string }>(
      `SELECT next_scan, watch_commit::text FROM ${f.db.schema}.observation_interests WHERE id=$1`, [interest.id],
    )).rows[0]!;
    assert(afterWatched.next_scan.getTime() <= Date.now() + 1000, 'watched object edit pulls next_scan immediately');

    // 8. LogRetention.boundary respects semantic_index_cursors.position and observation_interests.watch_commit.
    const retention = new LogRetention(f.db, { days: 1, now: new Date(Date.now() + 10 * 86400_000), archive: tmpdir(), codec: new ArchiveCodec('/bin/false') });
    await f.db.query(`UPDATE ${f.db.schema}.semantic_index_cursors SET position=2 WHERE owner=$1 AND name='RecordName'`, [principal.owner]);
    assert.equal(await retention.boundary(principal.owner), '2', 'LogRetention respects semantic_index_cursors.position');
    await semantic.disableAutoIndex(access, model, { name: 'RecordName' });
    await f.db.query(`UPDATE ${f.db.schema}.observation_interests SET watch_commit=3 WHERE id=$1`, [interest.id]);
    assert.equal(await retention.boundary(principal.owner), '3', 'LogRetention respects observation_interests.watch_commit');

    // 9. ChangeSubscriptions cross-owner round-robin fairness.
    const tasks = new Tasks(f.db, f.metadata);
    const subs = new ChangeSubscriptions(f.db, tasks);
    const accessB = await Access.load(f.db, { owner: 'owner-b', scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] });
    await subs.subscribe(access, model, { requestId: 'sub-a1', conversationId: 'conv-a', types: ['TestRecord'] });
    await subs.subscribe(access, model, { requestId: 'sub-a2', conversationId: 'conv-a', types: ['TestRecord'] });
    await subs.subscribe(accessB, model, { requestId: 'sub-b1', conversationId: 'conv-b', types: ['TestRecord'] });
    await subs.scanOne(true);
    await subs.scanOne(true);
    const scannedOwners = (await f.db.query<{ owner: string }>(
      `SELECT DISTINCT owner FROM ${f.db.schema}.change_subscriptions WHERE last_scan IS NOT NULL ORDER BY owner`,
    )).rows.map(r => r.owner);
    assert.deepEqual(scannedOwners, ['owner-b', principal.owner], 'round-robin fairness scans both owners before scanning owner-a twice');
  } finally { await f.close(); }
});

test('P5A: DataFusion Query Kernel Protocol v3 covers classified properties, guarded/hidden derived properties, OperationalDocumentChunk, ProcessLog, and v2 checkpoints', { skip: !binary }, async () => {
  const f = await fixture();
  const dataDir = await mkdtemp(join(tmpdir(), 'eigos-kernel-v3-'));
  let kernel: KernelClient | undefined;
  let restored: KernelClient | undefined;
  try {
    await initializeScenarioLifecycle(f.db);
    const confidential = { sensitivity: 'CONFIDENTIAL' as const, compartments: ['FINANCE'] };
    const document: OntologyDocument = {
      id: f.model.document.id,
      version: '2',
      interfaceTypes: [
        {
          apiName: 'AuditableItem',
          description: 'Interface with a classified property',
          properties: {
            title: { description: 'Title', schema: { type: 'string' }, required: true },
            secretNote: { description: 'Confidential note', schema: { type: 'string' }, required: false, classification: confidential },
            score: { description: 'Numeric score', schema: { type: 'number' }, required: false },
          },
          optionalProperties: [],
          links: {},
          actions: {},
        },
      ],
      objectTypes: [
        ...documentDefinition.objectTypes,
        {
          apiName: 'Item',
          displayName: 'Item',
          description: 'Business item with classified & derived properties',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
            status: { description: 'Lifecycle status', schema: { type: 'string', enum: ['draft', 'active', 'done'] }, required: true },
            open: { description: 'Cell policy flag', schema: { type: 'boolean' }, required: false },
            amount: { description: 'Amount', schema: { type: 'number' }, required: false },
            secretCode: { description: 'Confidential code', schema: { type: 'string' }, required: false, classification: confidential },
            guardedSecret: { description: 'Policy-guarded confidential field', schema: { type: 'string' }, required: false, classification: confidential },
            teams: { description: 'Policy teams', schema: { type: 'array', items: { type: 'string' } }, required: false },
            hiddenDerived: {
              description: 'Hidden derived metric',
              schema: { type: 'number' },
              required: false,
              derived: { op: 'multiply', left: { op: 'property', property: 'amount' }, right: { op: 'literal', value: 10 } },
            },
            guardedDerived: {
              description: 'Policy-guarded derived metric (invalid when amount < 0 unless masked)',
              schema: { type: 'number', minimum: 0 },
              required: false,
              classification: confidential,
              derived: { op: 'add', left: { op: 'property', property: 'amount' }, right: { op: 'literal', value: 0 } },
            },
            childCount: {
              description: 'Linked child count',
              schema: { type: 'integer', minimum: 0 },
              required: false,
              derived: { op: 'linked', path: [{ link: 'children' }], aggregate: 'count' },
            },
          },
          interfaces: {
            AuditableItem: { properties: { title: 'name', secretNote: 'secretCode', score: 'amount' }, links: {}, actions: {} },
          },
        },
        {
          apiName: 'ChildNote',
          displayName: 'Child Note',
          description: 'Child linked to Item',
          primaryKey: 'id',
          titleProperty: 'name',
          properties: {
            id: { description: 'ID', schema: { type: 'string' }, required: true },
            name: { description: 'Name', schema: { type: 'string' }, required: true },
            parentSecret: { description: 'Optional secret', schema: { type: 'string' }, required: false, classification: confidential },
          },
          interfaces: {},
        },
      ],
      linkTypes: [
        documentDefinition.linkTypes.find(l => l.apiName === documentChunkLink)!,
        {
          apiName: 'ItemChild',
          description: 'Item to ChildNote',
          from: { type: 'Item', cardinality: 'many', name: 'children' },
          to: { type: 'ChildNote', cardinality: 'one', name: 'parent' },
        },
      ],
      actionTypes: [],
      functionTypes: f.model.document.functionTypes,
      dataSources: [],
    };
    addProcessLogs(document, [{ type: 'Item', property: 'status' }]);
    const model = await f.metadata.publish(document, f.capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const writer = new Objects(f.db, model, await Access.load(f.db, principal));

    await writer.create({ type: 'Item', id: 'i1' }, { id: 'i1', name: 'Item 1', status: 'draft', open: true, amount: 10, secretCode: 'S1', guardedSecret: 'GS1', teams: ['ops'] });
    await writer.create({ type: 'Item', id: 'i2' }, { id: 'i2', name: 'Item 2', status: 'draft', open: false, amount: 5, guardedSecret: 'GS2', teams: ['ops'] });
    await writer.create({ type: 'Item', id: 'i3' }, { id: 'i3', name: 'Item 3', status: 'draft', open: true, amount: 20, teams: ['ops'] });
    const i1Rev = (await writer.readStored({ type: 'Item', id: 'i1' })).revision;
    await writer.edit({ type: 'Item', id: 'i1' }, i1Rev, { status: 'active' });
    const i3Rev = (await writer.readStored({ type: 'Item', id: 'i3' })).revision;
    await writer.edit({ type: 'Item', id: 'i3' }, i3Rev, { status: 'active' });

    await writer.create({ type: 'ChildNote', id: 'c1' }, { id: 'c1', name: 'Child 1', parentSecret: 'CS1' });
    await writer.create({ type: 'ChildNote', id: 'c2' }, { id: 'c2', name: 'Child 2' });
    await writer.link({ type: 'ItemChild', from: { type: 'Item', id: 'i1' }, to: { type: 'ChildNote', id: 'c1' } });
    await writer.link({ type: 'ItemChild', from: { type: 'Item', id: 'i2' }, to: { type: 'ChildNote', id: 'c2' } });

    const doc1Id = '1'.repeat(64);
    const doc2Id = '2'.repeat(64);
    const ch1Id = '3'.repeat(64);
    const ch2Id = '4'.repeat(64);
    await writer.create({ type: documentType, id: doc1Id }, {
      id: doc1Id, documentKey: 'doc-1', edition: 'ready', name: 'Doc 1', mediaType: 'text/plain',
      sourceRef: 'src/doc1', contentSha256: 'a'.repeat(64), textSha256: 'a'.repeat(64), extractedText: 'hello world',
    });
    await writer.create({ type: documentType, id: doc2Id }, {
      id: doc2Id, documentKey: 'doc-2', edition: 'draft', name: 'Doc 2', mediaType: 'text/plain',
      sourceRef: 'src/doc2', contentSha256: 'b'.repeat(64), textSha256: 'b'.repeat(64), extractedText: 'hidden text',
    });
    await writer.create({ type: documentChunkType, id: ch1Id }, {
      id: ch1Id, name: 'Chunk 1', documentId: doc1Id, index: 0, startOffset: 0, endOffset: 5, text: 'hello',
    });
    await writer.create({ type: documentChunkType, id: ch2Id }, {
      id: ch2Id, name: 'Chunk 2', documentId: doc2Id, index: 0, startOffset: 0, endOffset: 6, text: 'hidden',
    });
    await writer.link({ type: documentChunkLink, from: { type: documentType, id: doc1Id }, to: { type: documentChunkType, id: ch1Id } });
    await writer.link({ type: documentChunkLink, from: { type: documentType, id: doc2Id }, to: { type: documentChunkType, id: ch2Id } });

    await f.db.query(`INSERT INTO ${f.db.schema}.property_security(ontology,type,property) VALUES($1,'Item','hiddenDerived')`, [model.document.id]);
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES($1,$2,$3)`, [model.document.id, documentType, {
      properties: { extractedText: { all: [{ op: 'equals', property: 'edition', value: 'ready' }], any: [] } },
    }]);

    const sets = new ObjectSets(f.db);
    const measured = async (clearance: Clearance, op: (access: Access, graph: Objects) => Promise<unknown>) => {
      const access = await Access.load(f.db, principal);
      const res = await access.measureEgress(() => op(access, new Objects(f.db, model, access)), clearance);
      return { result: res.result, classification: res.classification, requirements: sorted(res.requirements), markings: access.readMarkingsSnapshot().sort() };
    };
    const compareSet = async (k: KernelClient, clearance: Clearance, set: unknown, view?: string) => {
      const label = JSON.stringify({ clearance, set, view });
      const actual = await measured(clearance, async (access, graph) => {
        const r = await evaluateWithKernel(k, model, access, graph, { set: set as never, view, limit: 100 });
        assert(r, label + ' has kernel plan');
        return { items: values(r.items), total: r.total };
      });
      const expected = await measured(clearance, async (access) => {
        const r = await sets.evaluate(access, model, { set, view, limit: 100 });
        return { items: values(r.items), total: r.total };
      });
      same(actual, expected, label);
    };
    const compareAgg = async (k: KernelClient, clearance: Clearance, input: Record<string, unknown>) => {
      const label = JSON.stringify({ clearance, input });
      const actual = await measured(clearance, async (access, graph) => {
        const r = await aggregateWithKernel(k, model, access, graph, input as never);
        assert(r, label + ' has kernel plan');
        return { count: r.count, items: r.items };
      });
      const expected = await measured(clearance, (access) => sets.aggregate(access, model, input));
      same(actual, expected, label);
    };
    const compareQuery = async (k: KernelClient, clearance: Clearance, query: Record<string, unknown>, limit = 1) => {
      const label = JSON.stringify({ clearance, query, limit });
      const actual = await measured(clearance, async (access, graph) => {
        const parsed = querySchema.parse({ ...query, limit });
        const items = [];
        let offset = 0, total = 0;
        do {
          const r = await queryWithKernel(k, model, access, graph, { query: parsed, offset });
          assert(r, label + ' has kernel plan');
          items.push(...r.items);
          total = r.total;
          offset += limit;
        } while (offset < total);
        return items;
      });
      const expected = await measured(clearance, (access) => withQueryKernels(noKernel, async () => {
        const items = [];
        let cursor: string | undefined;
        do {
          const page = await new Objects(f.db, model, access).query({ ...query, limit, cursor } as never);
          items.push(...page.items);
          cursor = page.cursor;
        } while (cursor);
        return items;
      }));
      same(actual, expected, label);
    };

    kernel = await KernelClient.start(binary!, { EIGOS_KERNEL_DATA: dataDir, EIGOS_KERNEL_POLL_MS: '0', EIGOS_KERNEL_CHECKPOINT_S: '0' });
    assert(((await kernel.health()).protocol ?? 0) >= 3, 'kernel reports protocol >= v3');
    await kernel.load(f.db, model, process.env.EIGOS_TEST_DATABASE_URL!);

    const processLogType = 'ItemStatusLog';
    for (const clearance of clearances) {
      await compareSet(kernel, clearance, { op: 'query', query: { type: documentChunkType } });
      await compareQuery(kernel, clearance, { type: documentChunkType, orderBy: [{ property: 'index' }] }, 1);
      await compareAgg(kernel, clearance, { set: { op: 'query', query: { type: documentChunkType } }, groupBy: ['documentId'], metrics: { total: { op: 'count' } } });

      await compareSet(kernel, clearance, { op: 'query', query: { type: processLogType } });
      await compareSet(kernel, clearance, { op: 'query', query: { type: processLogType, where: { newState: 'active' } } });
      await compareQuery(kernel, clearance, { type: processLogType, orderBy: [{ property: 'sequence', direction: 'desc' }] }, 1);

      await compareSet(kernel, clearance, { op: 'query', query: { type: 'ChildNote' } });
      await compareSet(kernel, clearance, { op: 'query', query: { type: 'ChildNote', where: { id: 'c2' } } });
      await compareQuery(kernel, clearance, { type: 'ChildNote', orderBy: [{ property: 'name' }] }, 1);
      await compareAgg(kernel, clearance, { set: { op: 'query', query: { type: 'ChildNote' } }, groupBy: ['name'], metrics: { total: { op: 'count' } } });
      await compareAgg(kernel, clearance, { set: { op: 'refs', objects: [{ type: 'ChildNote', id: 'c1' }, { type: 'ChildNote', id: 'c2' }] }, groupBy: ['name'], metrics: { total: { op: 'count' } } });

      await compareSet(kernel, clearance, { op: 'query', query: { type: 'AuditableItem', where: { title: 'Item 1' } } }, 'AuditableItem');
      await compareQuery(kernel, clearance, { type: 'AuditableItem', where: { title: 'Item 1' }, orderBy: [{ property: 'title' }] }, 1);
      await compareAgg(kernel, clearance, { set: { op: 'query', query: { type: 'Item', where: { id: 'i1' } } }, view: 'AuditableItem', groupBy: ['title'], metrics: { total: { op: 'count' } } });
    }

    // Incremental ProcessLog catch_up on new state transition (active -> done on i1).
    const i1Rev2 = (await writer.readStored({ type: 'Item', id: 'i1' })).revision;
    await writer.edit({ type: 'Item', id: 'i1' }, i1Rev2, { status: 'done' });
    await compareSet(kernel, undefined, { op: 'query', query: { type: processLogType } });
    await compareSet(kernel, undefined, { op: 'query', query: { type: processLogType, where: { newState: 'done' } } });

    // Scenario parent deletion hides its ProcessLog rows in Kernel just like reference.
    const scenarios = new Scenarios(f.db);
    const sc = await scenarios.create(await Access.load(f.db, principal), model, { name: 'Delete i3', requestId: 'sc-pl-del' });
    const scModel = model.scoped(sc.id, undefined);
    const scGraph = new Objects(f.db, scModel, await Access.load(f.db, principal));
    const scI3Rev = (await scGraph.readStored({ type: 'Item', id: 'i3' })).revision;
    await scGraph.remove({ type: 'Item', id: 'i3' }, scI3Rev);
    const scAccess = await Access.load(f.db, principal);
    const scKernel = await evaluateWithKernel(kernel, scModel, scAccess, new Objects(f.db, scModel, scAccess), { set: { op: 'query', query: { type: processLogType } } as never, limit: 100 });
    assert(scKernel, 'ProcessLog in Scenario has kernel plan');
    const scRef = await sets.evaluate(await Access.load(f.db, principal), scModel, { set: { op: 'query', query: { type: processLogType } }, limit: 100 });
    assert.deepEqual(values(scKernel.items), values(scRef.items), 'Scenario parent deletion hides ProcessLog rows');
    assert(!scKernel.items.some(item => item.properties.processId === 'i3'), 'deleted parent i3 logs excluded');

    // Checkpoint FORMAT=2 write + restore parity.
    await kernel.checkpoint();
    await kernel.stop();
    restored = await KernelClient.start(binary!, { EIGOS_KERNEL_DATA: dataDir, EIGOS_KERNEL_POLL_MS: '0', EIGOS_KERNEL_CHECKPOINT_S: '0' });
    const restoreStats = await restored.load(f.db, model, process.env.EIGOS_TEST_DATABASE_URL!);
    assert.equal(restoreStats.restored, true, 'v2 checkpoint restores cleanly');
    for (const clearance of clearances) {
      await compareSet(restored, clearance, { op: 'query', query: { type: processLogType } });
      await compareSet(restored, clearance, { op: 'query', query: { type: 'ChildNote' } });
    }

    // Phase 2: Add object_policy on Item (cell policies on guardedDerived & guardedSecret).
    await f.db.query(`INSERT INTO ${f.db.schema}.object_policies(ontology,type,policy) VALUES($1,'Item',$2)`, [model.document.id, {
      read: { all: [], any: [{ op: 'member', property: 'teams' }] },
      properties: {
        guardedDerived: { all: [{ op: 'equals', property: 'open', value: true }], any: [] },
        guardedSecret: { all: [{ op: 'equals', property: 'open', value: true }], any: [] },
      },
    }]);
    await f.db.query(`INSERT INTO ${f.db.schema}.security_memberships(subject,kind,name) VALUES($1,'group','ops')`, [principal.owner]);
    // Set i2.amount = -5 now that guardedDerived (minimum: 0) is masked by open=true cell policy!
    const policyWriter = new Objects(f.db, model, await Access.load(f.db, principal));
    const i2Rev = (await policyWriter.readStored({ type: 'Item', id: 'i2' })).revision;
    await policyWriter.edit({ type: 'Item', id: 'i2' }, i2Rev, { amount: -5 });

    for (const clearance of clearances) {
      await compareSet(restored, clearance, { op: 'query', query: { type: 'Item' } });
      await compareSet(restored, clearance, { op: 'query', query: { type: 'Item', where: { id: 'i2' } } });
      await compareSet(restored, clearance, { op: 'query', query: { type: 'Item', where: { id: 'i3' } } });
      await compareSet(restored, clearance, { op: 'query', query: { type: 'Item', filter: { op: 'eq', property: 'hiddenDerived', value: null } } });
      await compareSet(restored, clearance, { op: 'query', query: { type: 'Item', filter: { op: 'gte', property: 'guardedDerived', value: 10 } } });
      await compareAgg(restored, clearance, { set: { op: 'query', query: { type: 'Item' } }, groupBy: ['open'], metrics: { total: { op: 'count' }, sumGuarded: { op: 'sum', property: 'guardedDerived' } } });
      await compareQuery(restored, clearance, { type: 'Item', orderBy: [{ property: 'guardedDerived', direction: 'desc' }] }, 1);
      await compareQuery(restored, clearance, { type: 'AuditableItem', orderBy: [{ property: 'title' }] }, 1);
      const followAccess = await Access.load(f.db, principal);
      const followKernel = await followWithKernel(restored, model, followAccess, new Objects(f.db, model, followAccess), {
        ref: { type: 'Item', id: 'i1' }, link: 'children', view: 'Item', maximum: 10,
      });
      assert(followKernel, 'follow with classified target & guarded derived source uses kernel');
    }

    const plAccess = await Access.load(f.db, principal);
    const plFallback = await evaluateWithKernel(restored, model, plAccess, new Objects(f.db, model, plAccess), {
      set: { op: 'query', query: { type: processLogType } } as never, limit: 100,
    });
    assert.equal(plFallback, undefined, 'ProcessLog with policy-bound parent falls back safely to reference');
  } finally {
    await kernel?.stop();
    await restored?.stop();
    await rm(dataDir, { recursive: true, force: true });
    await f.close();
  }
});
