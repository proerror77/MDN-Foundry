import assert from 'node:assert/strict';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { fixture, principal } from './platform-fixture.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { Actions } from '../packages/runtime/actions.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Functions, withScenarioEvaluation } from '../packages/runtime/functions.js';
import { Governance, initializeGovernance } from '../packages/runtime/governance.js';
import { analyzeMachinery, machineryAnalysisSchema } from '../packages/runtime/machinery-analysis.js';
import { Objects } from '../packages/runtime/objects.js';
import { ScenarioEvaluations, initializeScenarioEvaluations, trialScenariosSchema } from '../packages/runtime/scenario-evaluation.js';
import { initializeScenarioLifecycle } from '../packages/runtime/scenarios.js';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { OntologyClient } from '../packages/sdk/client.js';
import { generateOntologyTypes } from '../packages/sdk/generate.js';
import { TypedOntologyClient } from '../packages/sdk/typed-client.js';

function baseDoc(): OntologyDocument {
  return {
    id: 'PlatformFixture',
    version: '1.0.0',
    objectTypes: [
      {
        apiName: 'Item',
        displayName: 'Item',
        description: 'Catalog item',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Item ID', schema: { type: 'string' }, required: true },
          name: { description: 'Item name', schema: { type: 'string' }, required: true },
          tag: { description: 'Tag', schema: { type: 'string' }, required: false },
        },
        interfaces: {
          Named: {
            properties: { title: 'name' },
            links: {},
            actions: { rename: { action: 'RenameItem', parameters: { item: 'item', name: 'name' } } },
          },
        },
      },
      {
        apiName: 'Category',
        displayName: 'Category',
        description: 'Item category',
        primaryKey: 'id',
        titleProperty: 'name',
        properties: {
          id: { description: 'Category ID', schema: { type: 'string' }, required: true },
          name: { description: 'Category name', schema: { type: 'string' }, required: true },
        },
        interfaces: {},
      },
    ],
    interfaceTypes: [
      {
        apiName: 'Named',
        description: 'Named resource',
        properties: {
          title: { description: 'Display title', schema: { type: 'string' }, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {
          rename: {
            parameters: {
              type: 'object',
              properties: {
                item: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
                name: { type: 'string' },
              },
              required: ['item', 'name'],
              additionalProperties: false,
            },
            objectParameters: { item: 'Named' },
            required: true,
          },
        },
      },
    ],
    linkTypes: [
      {
        apiName: 'ItemCategory',
        description: 'Links item to category',
        from: { type: 'Item', name: 'category', cardinality: 'one' },
        to: { type: 'Category', name: 'items', cardinality: 'many' },
      },
    ],
    functionTypes: [],
    actionTypes: [
      {
        apiName: 'RenameItem',
        description: 'Rename an item',
        parameters: {
          type: 'object',
          properties: {
            item: { type: 'object', properties: { type: { type: 'string' }, id: { type: 'string' } }, required: ['type', 'id'] },
            name: { type: 'string' },
          },
          required: ['item', 'name'],
          additionalProperties: false,
        },
        objectParameters: { item: 'Item' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'item' },
            expectedRevision: { literal: 1 },
            properties: { name: { parameter: 'name' } },
          },
        ],
        result: { type: 'Item', id: { parameter: 'item', path: ['id'] } },
      },
    ],
    dataSources: [],
  };
}

test('O1: linkTypes accept optional properties schema and ObjectType accepts integer primaryKey', () => {
  const doc = baseDoc();
  doc.linkTypes[0]!.properties = {
    weight: { description: 'Link weight', schema: { type: 'number', minimum: 0 }, required: false },
    assignedBy: { description: 'Actor', schema: { type: 'string' }, required: true },
  };
  doc.objectTypes.push({
    apiName: 'NumericRecord',
    displayName: 'Numeric Record',
    description: 'Uses integer primary key',
    primaryKey: 'seqId',
    titleProperty: 'label',
    properties: {
      seqId: { description: 'Integer PK', schema: { type: 'integer' }, required: true },
      label: { description: 'Label', schema: { type: 'string' }, required: true },
    },
    interfaces: {},
  });

  const model = new Ontology(doc);
  assert.equal(model.links.get('ItemCategory')?.properties?.weight?.schema.type, 'number');
  const parsed = model.parseObject({ type: 'NumericRecord', id: '42' }, { seqId: 42, label: 'Row 42' });
  assert.equal(parsed.seqId, 42);
  assert.throws(() => model.parseObject({ type: 'NumericRecord', id: '42' }, { seqId: 43, label: 'Mismatch' }), /Primary key differs/);
  assert.throws(() => model.parseObject({ type: 'NumericRecord', id: '42' }, { seqId: '42', label: 'Wrong type' }), /Primary key differs/);

  const invalidLinkDoc = baseDoc();
  invalidLinkDoc.linkTypes[0]!.properties = {
    bad: {
      description: 'Derived link property not allowed',
      schema: { type: 'number' },
      required: false,
      derived: { op: 'literal', value: 1 },
    },
  };
  assert.throws(() => new Ontology(invalidLinkDoc), /cannot be derived/);
});

test('O5: Governance.rebase merges disjoint property/interface edits on the same ObjectType and InterfaceType', async () => {
  const f = await fixture();
  try {
    await initializeGovernance(f.db);
    const doc = baseDoc();
    const runtime = assembleRuntime(f.db, [], new Map(), new Map());
    const baseModel = await f.metadata.publish(doc, runtime, f.publisher);
    const governance = new Governance(f.db, f.metadata, runtime);

    const draft = structuredClone(baseModel.document);
    const draftItem = draft.objectTypes.find(t => t.apiName === 'Item')!;
    draftItem.properties.branchNote = { description: 'Branch note', schema: { type: 'string' }, required: false };
    const draftIface = draft.interfaceTypes[0]!;
    draftIface.properties.draftNote = { description: 'Draft iface note', schema: { type: 'string' }, required: false };
    draftIface.optionalProperties.push('draftNote');
    const branch = await governance.create(f.publisher, { ontology: 'PlatformFixture', name: 'PropMerge', body: draft });

    const live = structuredClone(baseModel.document);
    const liveItem = live.objectTypes.find(t => t.apiName === 'Item')!;
    liveItem.properties.liveNote = { description: 'Live note', schema: { type: 'string' }, required: false };
    const liveIface = live.interfaceTypes[0]!;
    liveIface.properties.liveNote = { description: 'Live iface note', schema: { type: 'string' }, required: false };
    liveIface.optionalProperties.push('liveNote');
    await f.metadata.publish(live, runtime, f.publisher);

    const rebased = await governance.rebase(f.publisher, { id: branch.id, revision: branch.revision });
    const after = await governance.read(f.publisher, rebased.id);
    const mergedItem = after.body.objectTypes.find(t => t.apiName === 'Item')!;
    assert(mergedItem.properties.branchNote);
    assert(mergedItem.properties.liveNote);
    const mergedIface = after.body.interfaceTypes.find(t => t.apiName === draftIface.apiName)!;
    assert(mergedIface.properties.draftNote);
    assert(mergedIface.properties.liveNote);
    assert(mergedIface.optionalProperties.includes('draftNote'));
    assert(mergedIface.optionalProperties.includes('liveNote'));

    const liveConflict = structuredClone(live);
    liveConflict.objectTypes.find(t => t.apiName === 'Item')!.properties.branchNote = {
      description: 'Conflicting live description',
      schema: { type: 'number' },
      required: false,
    };
    await f.metadata.publish(liveConflict, runtime, f.publisher);
    await assert.rejects(
      governance.rebase(f.publisher, { id: branch.id, revision: rebased.revision }),
      /rebase conflict/,
    );
  } finally {
    await f.close();
  }
});

test('O5: ScenarioEvaluations.trial runs in REPEATABLE READ without blocking concurrent live writes', async () => {
  const f = await fixture();
  try {
    await initializeScenarioLifecycle(f.db);
    await initializeScenarioEvaluations(f.db);
    let releaseTrial!: () => void;
    let trialInside!: () => void;
    const trialEntered = new Promise<void>(resolve => { trialInside = resolve; });
    const trialGate = new Promise<void>(resolve => { releaseTrial = resolve; });

    const doc = baseDoc();
    doc.functionTypes.push({
      apiName: 'SlowTrialCheck',
      description: 'Pauses during trial to test non-blocking concurrency',
      parameters: { type: 'object', properties: { item: { type: 'object', properties: { type: { const: 'Item' }, id: { type: 'string' } }, required: ['type', 'id'] } }, required: ['item'], additionalProperties: false },
      returns: { type: 'object', properties: { name: { type: 'string' } }, required: ['name'], additionalProperties: false },
    });
    const fnDef = doc.functionTypes.at(-1)!;
    const fns = new Functions(
      new Map([['SlowTrialCheck', withScenarioEvaluation(async (input, ctx) => {
        const before = await ctx.objects.read(input.item as { type: string; id: string });
        trialInside();
        await trialGate;
        const after = await ctx.objects.read(input.item as { type: string; id: string });
        assert.equal(after.properties.name, before.properties.name);
        return { name: String(after.properties.name) };
      })]]),
      [fnDef],
    );
    const bindings = { describe: (m: Parameters<Functions['bindings']>[0]) => ({ functions: fns.bindings(m), sources: {} }) };
    const model = await f.metadata.publish(doc, bindings, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);
    const ref = { type: 'Item', id: 'trial-nonblocking' };
    await graph.create(ref, { id: ref.id, name: 'Initial item' });
    const evaluations = new ScenarioEvaluations(f.db, new Actions(f.db, fns), fns);

    const trialInput = trialScenariosSchema.parse({
      cases: [{ name: 'Case1', inputs: { item: ref }, evidence: [{ object: ref, revision: 1 }] }],
      variants: [
        { name: 'V1', steps: [{ kind: 'check', name: 'c1', function: 'SlowTrialCheck', input: { item: { input: 'item' } }, path: ['name'], equals: 'Initial item' }] },
        { name: 'V2', steps: [] },
      ],
      metrics: [{ name: 'm1', function: 'SlowTrialCheck', input: { item: { input: 'item' } }, path: ['name'] }],
    });

    const trialPromise = evaluations.trial(access, model, trialInput);
    await trialEntered;

    const liveGraph = new Objects(f.db, model, await Access.load(f.db, principal));
    await liveGraph.edit(ref, 1, { name: 'Updated concurrently' });
    assert.equal((await liveGraph.read(ref)).properties.name, 'Updated concurrently');

    releaseTrial();
    const report = await trialPromise;
    assert.equal(report.mode, 'offline');
    assert.equal(report.cases[0]?.variants[0]?.status, 'completed');
    assert.equal(report.cases[0]?.variants[0]?.metrics?.m1, 'Initial item');
    assert.equal((await liveGraph.read(ref)).properties.name, 'Updated concurrently');
  } finally {
    await f.close();
  }
});

test('O3: generateOntologyTypes and TypedOntologyClient support interfaces, links, where, and fluent objectSet', async () => {
  const f = await fixture();
  const doc = baseDoc();
  const runtime = assembleRuntime(f.db, [], new Map(), new Map());
  const model = await f.metadata.publish(doc, runtime, f.publisher);
  await setGrants(f.db, principal.owner, businessGrants(model));
  const access = await Access.load(f.db, principal);
  const graph = new Objects(f.db, model, access);
  await graph.create({ type: 'Category', id: 'cat-1' }, { id: 'cat-1', name: 'Books' });
  await graph.create({ type: 'Item', id: 'item-1' }, { id: 'item-1', name: 'Dune', tag: 'scifi' });
  await graph.create({ type: 'Item', id: 'item-2' }, { id: 'item-2', name: 'Foundation', tag: 'scifi' });
  await graph.link({ type: 'ItemCategory', from: { type: 'Item', id: 'item-1' }, to: { type: 'Category', id: 'cat-1' } });
  await graph.link({ type: 'ItemCategory', from: { type: 'Item', id: 'item-2' }, to: { type: 'Category', id: 'cat-1' } });

  const token = 'hardening-sdk-token-'.repeat(3);
  const config = readConfig({ DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL, EIGOS_AUTH_MODE: 'development', EIGOS_DEV_TOKEN: token });
  const server = createHostApp(config, f.db, { ...runtime, projectTaskResult: result => result }, 'PlatformFixture', async () => principal).app.listen(0, '127.0.0.1');
  try {
    await once(server, 'listening');
    const port = (server.address() as AddressInfo).port;
    const sdk = new OntologyClient({ baseUrl: `http://127.0.0.1:${port}`, token, ontology: 'PlatformFixture' });
    const generated = generateOntologyTypes(await sdk.describe());
    assert.match(generated, /interfaces:\s*\{[\s\S]*"Named":/);
    assert.match(generated, /links:\s*\{[\s\S]*"Category":[\s\S]*"items": \{ link: "ItemCategory"; target: "Item"; cardinality: "many"; direction: "reverse" \}/);
    assert.match(generated, /"Item":[\s\S]*"category": \{ link: "ItemCategory"; target: "Category"; cardinality: "one"; direction: "forward" \}/);
    assert.match(generated, /where:\s*\{[\s\S]*"Item":/);
    assert.match(generated, /export const linkTargets = /);

    type HardeningBindings = {
      objects: {
        Item: { id: string; name: string; tag?: string };
        Category: { id: string; name: string };
      };
      interfaces: {
        Named: {
          properties: { title: string };
          actions: { rename: { item: { type: string; id: string }; name: string } };
          links: {};
        };
      };
      links: {
        Item: { category: { link: 'ItemCategory'; target: 'Category'; cardinality: 'one'; direction: 'forward' } };
        Category: { items: { link: 'ItemCategory'; target: 'Item'; cardinality: 'many'; direction: 'reverse' } };
      };
      where: {
        Item: { id?: string | null; name?: string | null; tag?: string | null };
        Category: { id?: string | null; name?: string | null };
        Named: { title?: string | null };
      };
      actions: {
        RenameItem: { item: { type: 'Item'; id: string }; name: string };
      };
      functions: {};
    };
    const typed = new TypedOntologyClient<HardeningBindings>(sdk, {
      Item: { category: 'Category' },
      Category: { items: 'Item' },
    });

    const scifiItems = await typed.objectSet('Item').where({ tag: 'scifi' }).orderBy([{ property: 'name', direction: 'asc' }]).limit(1).all();
    assert.deepEqual(scifiItems.map(i => i.properties.name), ['Dune', 'Foundation']);

    const cats = await typed.follow({ type: 'Item', id: 'item-1' }, 'category');
    assert.deepEqual(cats.items.map(c => c.properties.name), ['Books']);
    const linkedItems = await typed.follow({ type: 'Category', id: 'cat-1' }, 'items', { where: { name: 'Foundation' } });
    assert.deepEqual(linkedItems.items.map(i => i.ref.id), ['item-2']);

    const named = await typed.queryInterface({ type: 'Named', where: { title: 'Dune' } });
    assert.equal(named.items.length, 1);
    assert.equal(named.items[0]?.properties.title, 'Dune');

    const renamed = await typed.applyInterfaceAction(
      { object: { type: 'Item', id: 'item-1' }, type: 'Named', action: 'rename' },
      { item: { type: 'Item', id: 'item-1' }, name: 'Dune Messiah' },
      'rename-iface-1',
    );
    assert.equal(renamed.id, 'item-1');
    const afterRename = await typed.query({ type: 'Item', where: { id: 'item-1' } });
    assert.equal(afterRename.items[0]?.properties.name, 'Dune Messiah');
  } finally {
    await new Promise<void>(resolve => server.close(() => resolve()));
    await f.close();
  }
});

test('O4: Machinery SQL aggregation pushdown matches in-memory calculations for transitions and dwell durations', async () => {
  const f = await fixture();
  try {
    const doc = structuredClone(f.model.document);
    const rec = doc.objectTypes.find(t => t.apiName === 'TestRecord')!;
    rec.properties.state = { description: 'Lifecycle state', schema: { type: 'string', enum: ['open', 'stalled', 'done'] }, required: false };
    addProcessLogs(doc, [{ type: 'TestRecord', property: 'state' }]);
    const model = await f.metadata.publish(doc, f.capabilities, f.publisher);
    await setGrants(f.db, principal.owner, businessGrants(model));
    const access = await Access.load(f.db, principal);
    const graph = new Objects(f.db, model, access);

    const now = Date.now();
    const iso = (minutes: number) => new Date(now + minutes * 60000).toISOString();

    await graph.create({ type: 'TestRecord', id: 'r1' }, { id: 'r1', name: 'R1', state: 'open' });
    await graph.edit({ type: 'TestRecord', id: 'r1' }, 1, { state: 'stalled' });
    await graph.edit({ type: 'TestRecord', id: 'r1' }, 2, { state: 'done' });

    await graph.create({ type: 'TestRecord', id: 'r2' }, { id: 'r2', name: 'R2', state: 'open' });
    await graph.edit({ type: 'TestRecord', id: 'r2' }, 1, { state: 'stalled' });
    await graph.edit({ type: 'TestRecord', id: 'r2' }, 2, { state: 'open' });
    await graph.edit({ type: 'TestRecord', id: 'r2' }, 3, { state: 'done' });

    const logs = await graph.query({ type: 'TestRecordStateLog' });
    const r1Logs = logs.items.filter(l => l.properties.processId === 'r1').sort((a, b) => Number(a.properties.sequence) - Number(b.properties.sequence));
    const r2Logs = logs.items.filter(l => l.properties.processId === 'r2').sort((a, b) => Number(a.properties.sequence) - Number(b.properties.sequence));
    const r1Times = [-40, -35, -20];
    const r2Times = [-40, -38, -33, -30];
    for (const [i, log] of r1Logs.entries()) {
      await f.db.query(`UPDATE ${f.db.schema}.edit_history SET happened_at=$1 WHERE sequence=$2`, [iso(r1Times[i]!), log.properties.sequence]);
    }
    for (const [i, log] of r2Logs.entries()) {
      await f.db.query(`UPDATE ${f.db.schema}.edit_history SET happened_at=$1 WHERE sequence=$2`, [iso(r2Times[i]!), log.properties.sequence]);
    }

    const reference = {
      states: [{ name: 'open' }, { name: 'stalled', dwellSeconds: 600 }, { name: 'done', terminal: true }],
      transitions: [
        { from: null, to: 'open' },
        { from: 'open', to: 'stalled' },
        { from: 'stalled', to: 'done' },
      ],
    };

    const sqlResult = await analyzeMachinery(f.db, await Access.load(f.db, principal), model, machineryAnalysisSchema.parse({
      type: 'TestRecordStateLog', from: iso(-45), to: iso(-1), reference,
    }));
    const memResult = await analyzeMachinery(f.db, await Access.load(f.db, principal), model, machineryAnalysisSchema.parse({
      type: 'TestRecordStateLog', from: iso(-45), to: iso(-1), reference, filter: { state: 'done' },
    }));

    assert.equal(sqlResult.casesTotal, 2);
    assert.deepEqual(sqlResult.conformance, memResult.conformance);
    assert.deepEqual(sqlResult.conformance, { conforming: 1, deviation: 1, unknown: 0 });
    assert.deepEqual(sqlResult.transitions, memResult.transitions);
    assert.deepEqual(sqlResult.states, memResult.states);
    assert.deepEqual(sqlResult.paths, memResult.paths);
    assert.deepEqual(sqlResult.findings, memResult.findings);

    const stalled = sqlResult.states.find(s => s.name === 'stalled')!;
    assert.equal(stalled.historical.count, 2);
    assert.equal(stalled.historical.totalMs, 20 * 60000);
    assert.equal(stalled.historical.p50Ms, 5 * 60000);
    assert.equal(stalled.historical.p95Ms, 15 * 60000);
    assert.equal(stalled.breaches, 1);
  } finally {
    await f.close();
  }
});
