import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { after, before, test } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import pg from 'pg';
import { Conflict, InvalidInput, NotFound, PermissionDenied } from '../packages/core/identity.js';
import {
  decisionInterfaces,
  decisionOutcomeObservationInterface,
  decisionRecordInterface,
} from '../packages/ontology/decision-definition.js';
import { Ontology } from '../packages/ontology/model.js';
import { addProcessLogs } from '../packages/ontology/process-definition.js';
import { scenarioInterface, scenarioObjectType, scenarioReviewDefinitions } from '../packages/ontology/scenario-definition.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { initializeAutomation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import {
  aggregateWithKernel,
  evaluateWithKernel,
  followWithKernel,
  KernelClient,
  queryWithKernel,
} from '../packages/runtime/kernel/client.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { ObjectSets } from '../packages/runtime/object-sets.js';
import { Objects, querySchema } from '../packages/runtime/objects.js';
import { Organizations, orgScopeOwner } from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { Scenarios } from '../packages/runtime/scenarios.js';

function resolveKernelBinary(): string | undefined {
  if (process.env.EIGOS_KERNEL_BIN && existsSync(process.env.EIGOS_KERNEL_BIN)) return process.env.EIGOS_KERNEL_BIN;
  const debug = resolve('kernel/target/debug/eigos-kernel');
  if (existsSync(debug)) return debug;
  const release = resolve('kernel/target/release/eigos-kernel');
  if (existsSync(release)) return release;
  return undefined;
}

const kernelBin = resolveKernelBinary();

let managedContainer: string | undefined;
let pgUrl = process.env.EIGOS_TEST_DATABASE_URL ?? '';

before(async () => {
  if (!pgUrl) {
    managedContainer = 'eigos-test-' + randomUUID();
    execFileSync(
      'docker',
      [
        'run',
        '--detach',
        '--rm',
        '--name',
        managedContainer,
        '--publish',
        '127.0.0.1::5432',
        '--env',
        'POSTGRES_PASSWORD=synthetic-only',
        'postgres:17',
      ],
      { stdio: 'ignore' },
    );
    const address = execFileSync('docker', ['port', managedContainer, '5432/tcp'], { encoding: 'utf8' }).trim();
    pgUrl = `postgres://postgres:synthetic-only@${address}/postgres`;
    process.env.EIGOS_TEST_DATABASE_URL = pgUrl;
  }
  const endpoint = new URL(pgUrl);
  assert.equal(endpoint.hostname, '127.0.0.1');
  assert.equal(endpoint.password, 'synthetic-only');
  const deadline = Date.now() + 60_000;
  for (;;) {
    const client = new pg.Client({ connectionString: pgUrl, connectionTimeoutMillis: 1000 });
    client.on('error', () => {});
    try {
      await client.connect();
      await client.end();
      break;
    } catch (error) {
      await client.end().catch(() => {});
      if (Date.now() >= deadline) throw error;
      await delay(100);
    }
  }
});

after(() => {
  if (managedContainer) {
    try {
      execFileSync('docker', ['stop', managedContainer], { stdio: 'ignore' });
    } catch {}
  }
});

const classificationSchema = {
  type: 'object',
  properties: {
    sensitivity: { type: 'string', enum: ['PUBLIC', 'INTERNAL', 'CONFIDENTIAL', 'RESTRICTED'] },
    compartments: { type: 'array', items: { type: 'string' } },
  },
  required: ['sensitivity'],
};

const refSchema = {
  type: 'object',
  required: ['type', 'id'],
  properties: { type: { type: 'string' }, id: { type: 'string' } },
  additionalProperties: false,
};

function buildSharedGraphDocument(): OntologyDocument {
  const doc: OntologyDocument = {
    id: 'SharedGraphOntology',
    version: '1',
    interfaceTypes: [
      scenarioInterface,
      ...decisionInterfaces,
      {
        apiName: 'Locatable',
        description: 'Shared interface over Place and Venue',
        properties: {
          name: { description: 'Display name', schema: { type: 'string' }, required: true },
          city: { description: 'City', schema: { type: 'string' }, required: false },
        },
        optionalProperties: ['city'],
        links: {},
        actions: {},
      },
    ],
    dataSources: [],
    functionTypes: [
      {
        apiName: 'matchDecisionStub',
        description: 'Synthetic decision policy matcher',
        parameters: { type: 'object', properties: {}, additionalProperties: true },
        returns: { type: 'object', properties: { matched: { type: 'boolean' } } },
      },
    ],
    objectTypes: [
      {
        apiName: 'EventTrip',
        displayName: 'Event Trip',
        description: 'Strictly private personal itinerary object',
        scope: 'owner',
        primaryKey: 'id',
        titleProperty: 'title',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          budget: { description: 'Budget', schema: { type: 'integer' }, required: false },
          placeCount: {
            description: 'Derived count of linked shared Places',
            schema: { type: 'integer' },
            required: false,
            derived: { op: 'linked', path: [{ link: 'places' }], aggregate: 'count' },
          },
        },
      },
      {
        apiName: 'Place',
        displayName: 'Place',
        description: 'Shared Organization or private Place node',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {
          Locatable: { properties: { name: 'name', city: 'city' }, links: {}, actions: {} },
        },
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          city: { description: 'City', schema: { type: 'string' }, required: false },
          rating: { description: 'Rating', schema: { type: 'integer' }, required: false },
          tripCount: {
            description: 'Derived count of reverse-linked EventTrips visible to caller',
            schema: { type: 'integer' },
            required: false,
            derived: { op: 'linked', path: [{ link: 'trips' }], aggregate: 'count' },
          },
        },
      },
      {
        apiName: 'Venue',
        displayName: 'Catalog Venue',
        description: 'Read-only shared public catalog Venue',
        scope: 'shared',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {
          Locatable: { properties: { name: 'name', city: 'city' }, links: {}, actions: {} },
        },
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          name: { description: 'Name', schema: { type: 'string' }, required: true },
          city: { description: 'City', schema: { type: 'string' }, required: false },
          capacity: { description: 'Capacity', schema: { type: 'integer' }, required: false },
        },
      },
      {
        apiName: 'IntelBrief',
        displayName: 'Organization Intel Brief',
        description: 'Organization-scoped brief governed by Markings, Classifications, OSP, and PSP',
        scope: 'organization',
        primaryKey: 'id',
        titleProperty: 'title',
        classificationProperty: 'cls',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          title: { description: 'Title', schema: { type: 'string' }, required: true },
          department: { description: 'Department', schema: { type: 'string' }, required: true },
          markings: {
            description: 'Conjunctive markings',
            schema: { type: 'array', items: { type: 'string' } },
            required: false,
          },
          cls: { description: 'Classification', schema: classificationSchema, required: false },
          budgetNotes: {
            description: 'Restricted financial notes',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'CONFIDENTIAL', compartments: ['FIN'] },
          },
        },
      },
      {
        apiName: 'DealProcess',
        displayName: 'Deal Process',
        description: 'Machinery process business object for Access.describe filtering verification',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          status: { description: 'State', schema: { type: 'string', enum: ['draft', 'approved'] }, required: true },
          legalTrack: { description: 'Parallel legal state', schema: { type: 'string', enum: ['pending', 'cleared'] }, required: false },
        },
      },
      {
        apiName: 'SecretGate',
        displayName: 'Secret Gate',
        description: 'Restricted prerequisite process object for execution.requires filtering test',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {},
        properties: {
          id: { description: 'ID', schema: { type: 'string' }, required: true },
          gateState: { description: 'Gate state', schema: { type: 'string', enum: ['locked', 'unlocked'] }, required: true },
        },
      },
      {
        apiName: 'DecisionRec',
        displayName: 'Decision Record',
        description: 'Decision record for Access.describe filtering check',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {
          DecisionRecord: {
            properties: {
              id: 'id',
              name: 'name',
              matchKey: 'matchKey',
              release: 'release',
              scenarioId: 'scenarioId',
              scenarioRevision: 'scenarioRevision',
              snapshot: 'snapshot',
              reviewer: 'reviewer',
              approvedAt: 'approvedAt',
              verifyBy: 'verifyBy',
              judgment: 'judgment',
            },
            links: { observation: 'observation' },
            actions: {},
          },
        },
        properties: structuredClone(decisionRecordInterface.properties),
      },
      {
        apiName: 'DecisionObs',
        displayName: 'Decision Observation',
        description: 'Observation record for Access.describe filtering check',
        primaryKey: 'id',
        titleProperty: 'id',
        interfaces: {
          DecisionOutcomeObservation: {
            properties: {
              id: 'id',
              decisionId: 'decisionId',
              observedAt: 'observedAt',
              evidence: 'evidence',
            },
            links: {},
            actions: {},
          },
        },
        properties: structuredClone(decisionOutcomeObservationInterface.properties),
      },
      scenarioObjectType,
    ],
    actionTypes: [
      ...scenarioReviewDefinitions,
      {
        apiName: 'CreatePlace',
        description: 'Create a Place in the active write scope',
        parameters: {
          type: 'object',
          required: ['id', 'name'],
          properties: {
            id: { type: 'string' },
            name: { type: 'string' },
            city: { type: 'string' },
            rating: { type: 'integer' },
          },
          additionalProperties: false,
        },
        objectParameters: {},
        submissionCriteria: [],
        rules: [
          {
            op: 'createObject',
            object: { type: 'Place', id: { parameter: 'id' } },
            properties: {
              id: { parameter: 'id' },
              name: { parameter: 'name' },
              city: { parameter: 'city' },
              rating: { parameter: 'rating' },
            },
          },
        ],
        result: { type: 'Place', id: { parameter: 'id' } },
      },
      {
        apiName: 'LinkPlaceVenue',
        description: 'Link a Place to a Venue',
        parameters: {
          type: 'object',
          required: ['place', 'venue'],
          properties: {
            place: refSchema,
            venue: refSchema,
          },
          additionalProperties: false,
        },
        objectParameters: { place: 'Place', venue: 'Venue' },
        submissionCriteria: [],
        rules: [
          {
            op: 'addLink',
            link: 'PlaceVenues',
            from: { type: 'Place', id: { parameter: 'place', path: ['id'] } },
            to: { type: 'Venue', id: { parameter: 'venue', path: ['id'] } },
          },
        ],
        result: { type: 'Place', id: { parameter: 'place', path: ['id'] } },
      },
      {
        apiName: 'MergeOrgScenario',
        description: 'Merge a collaborative Organization Scenario into live Organization graph',
        parameters: {
          type: 'object',
          required: ['scenario', 'revision', 'anchor'],
          properties: {
            scenario: { type: 'string', format: 'uuid' },
            revision: { type: 'integer', minimum: 1 },
            anchor: refSchema,
          },
          additionalProperties: false,
        },
        objectParameters: { anchor: 'Place' },
        submissionCriteria: [],
        rules: [
          {
            op: 'applyScenario',
            scenario: { parameter: 'scenario' },
            expectedRevision: { parameter: 'revision' },
            objectTypes: ['Place'],
            linkTypes: ['PlaceVenues'],
          },
        ],
        result: { type: 'Place', id: { parameter: 'anchor', path: ['id'] } },
      },
      {
        apiName: 'ApproveDeal',
        description: 'Transition DealProcess from draft to approved',
        parameters: {
          type: 'object',
          required: ['deal', 'revision'],
          properties: { deal: refSchema, revision: { type: 'integer', minimum: 1 } },
          additionalProperties: false,
        },
        objectParameters: { deal: 'DealProcess' },
        submissionCriteria: [],
        rules: [
          {
            op: 'editObject',
            object: { parameter: 'deal' },
            expectedRevision: { parameter: 'revision' },
            properties: { status: { literal: 'approved' } },
          },
        ],
        result: { type: 'DealProcess', id: { parameter: 'deal', path: ['id'] } },
      },
    ],
    linkTypes: [
      {
        apiName: 'TripPlaces',
        description: 'Cross-scope link from private EventTrip to shared Place with edge properties',
        from: { type: 'EventTrip', name: 'places', cardinality: 'many' },
        to: { type: 'Place', name: 'trips', cardinality: 'many' },
        properties: {
          priority: { description: 'Stop priority', schema: { type: 'integer' }, required: false },
          secretInternalNote: {
            description: 'Classified edge note',
            schema: { type: 'string' },
            required: false,
            classification: { sensitivity: 'RESTRICTED', compartments: ['EXEC'] },
          },
        },
      },
      {
        apiName: 'PlaceVenues',
        description: 'Shared link from Place to public catalog Venue',
        from: { type: 'Place', name: 'venues', cardinality: 'many' },
        to: { type: 'Venue', name: 'places', cardinality: 'many' },
        properties: {
          distanceMeters: { description: 'Walking distance in meters', schema: { type: 'integer' }, required: false },
        },
      },
      {
        apiName: 'DealSecretGates',
        description: 'Link from DealProcess to SecretGate',
        from: { type: 'DealProcess', name: 'secretGates', cardinality: 'many' },
        to: { type: 'SecretGate', name: 'deals', cardinality: 'many' },
      },
      {
        apiName: 'DecisionObservations',
        description: 'Links DecisionRec to DecisionObs',
        from: { type: 'DecisionRec', name: 'observation', cardinality: 'one' },
        to: { type: 'DecisionObs', name: 'decisions', cardinality: 'many' },
      },
    ],
    decisionPolicies: [
      {
        apiName: 'RouteDecisionPolicy',
        description: 'Gated decision policy requiring matchDecisionStub function visibility',
        decisionType: 'DecisionRec',
        observationType: 'DecisionObs',
        observationLink: 'observation',
        matchFunction: 'matchDecisionStub',
        maxPriorLessons: 3,
        verifyWindowSeconds: 3600,
        sandboxOnly: false,
      },
    ],
  };

  addProcessLogs(doc, [
    { type: 'DealProcess', property: 'status' },
    { type: 'DealProcess', property: 'legalTrack' },
    { type: 'SecretGate', property: 'gateState' },
  ]);

  const statusLog = doc.objectTypes.find(t => t.apiName === 'DealProcessStatusLog')!;
  statusLog.machinery = {
    states: [{ name: 'draft' }, { name: 'approved', terminal: true }],
    transitions: [
      {
        from: 'draft',
        to: 'approved',
        action: 'ApproveDeal',
        execution: {
          subject: 'deal',
          requires: [
            { process: 'SecretGateGateStateLog', link: 'secretGates', states: ['unlocked'], match: 'all' },
          ],
        },
      },
    ],
    parallel: ['DealProcessLegalTrackLog'],
  };
  const legalLog = doc.objectTypes.find(t => t.apiName === 'DealProcessLegalTrackLog')!;
  legalLog.machinery = {
    states: [{ name: 'pending' }, { name: 'cleared', terminal: true }],
    transitions: [{ from: 'pending', to: 'cleared' }],
  };
  const gateLog = doc.objectTypes.find(t => t.apiName === 'SecretGateGateStateLog')!;
  gateLog.machinery = {
    states: [{ name: 'locked' }, { name: 'unlocked', terminal: true }],
    transitions: [{ from: 'locked', to: 'unlocked' }],
  };

  return new Ontology(doc).document;
}

const sharedGraphDocument = buildSharedGraphDocument();

async function createSharedFixture() {
  const schema = 'eigos_sg_' + randomUUID().replaceAll('-', '').slice(0, 14);
  const db = new Database(pgUrl, schema);
  await initializeDatabase(db);
  await initializeActionUndo(db);
  await initializeEffects(db);
  await initializeAutomation(db);

  const metadata = new Metadata(db, sharedGraphDocument.id);
  const functionsMap = new Map<string, () => Promise<unknown>>([
    ['matchDecisionStub', async () => ({ matched: true })],
  ]);
  const capabilities = assembleRuntime(
    db,
    new Ontology(sharedGraphDocument).resolvedDocument.functionTypes,
    functionsMap as never,
    new Map(),
  );
  await setGrants(db, 'sg-publisher', [{ resource: sharedGraphDocument.id, permission: 'manage_definition' }]);
  const publisher = await Access.load(db, { owner: 'sg-publisher', scopes: [] });
  const model = await metadata.publish(sharedGraphDocument, capabilities, publisher);
  const actions = capabilities.actions;
  const organizations = new Organizations(db);
  const scenarios = new Scenarios(db, capabilities.scenarioDecisions);
  const objectSets = new ObjectSets(db);

  const grantUser = async (owner: string, extraGrants: Parameters<typeof setGrants>[2] = []) => {
    await setGrants(db, owner, [...businessGrants(model), ...extraGrants]);
    const principal = { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] };
    return {
      principal,
      loadAccess: (client?: pg.PoolClient) => Access.load(db, principal, client),
    };
  };

  const close = async () => {
    try {
      await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`);
    } finally {
      await db.close();
    }
  };

  return { db, schema, model, actions, organizations, scenarios, objectSets, grantUser, close };
}

test('Private isolation, Organization viewer/editor/admin scopes, shared catalog, cross-scope links, and link properties', async () => {
  const f = await createSharedFixture();
  try {
    const admin = await f.grantUser('org-admin');
    const userA = await f.grantUser('user-A');
    const userB = await f.grantUser('user-B');
    const outsider = await f.grantUser('outsider');
    const catalogPublisher = await f.grantUser('catalog-pub', [
      { resource: f.model.document.id, permission: 'edit_definition' },
    ]);

    // 1. Create Organization `acme` with `user-A` (editor) and `user-B` (viewer); `outsider` is not a member.
    const createdOrg = await f.organizations.create(await admin.loadAccess(), {
      id: 'acme',
      displayName: 'Acme Mobility Corp',
      description: 'Shared operational graph partition',
    });
    assert.equal(orgScopeOwner(createdOrg.id), 'org:acme');
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'user-A',
      role: 'editor',
    });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'user-B',
      role: 'viewer',
    });

    // Non-admin editor cannot mutate membership!
    await assert.rejects(
      f.organizations.setMember(await userA.loadAccess(), {
        organizationId: 'acme',
        memberOwner: 'outsider',
        role: 'viewer',
      }),
      PermissionDenied,
    );

    // Direct Access.load spoofing `org:acme` or `shared:public` without verified actorOwner MUST be rejected!
    await assert.rejects(Access.load(f.db, { owner: 'org:acme', scopes: ['ontology:read'] }), PermissionDenied);
    await assert.rejects(Access.load(f.db, { owner: 'shared:public', scopes: ['ontology:read'] }), PermissionDenied);

    // 2. Seed shared public catalog Venue (`shared:public`).
    const pubAccess = (await catalogPublisher.loadAccess()).forSharedCatalog();
    const pubGraph = new Objects(f.db, f.model, pubAccess);
    await pubGraph.create({ type: 'Venue', id: 'venue-tokyo-station' }, {
      id: 'venue-tokyo-station',
      name: 'Tokyo Station',
      city: 'Tokyo',
      capacity: 50000,
    });
    // Non-publisher cannot write to shared catalog (`shared:public` is read-only for ordinary users).
    await assert.rejects(
      new Objects(f.db, f.model, (await userA.loadAccess()).forSharedCatalog()).create(
        { type: 'Venue', id: 'illegal-pub-write' },
        { id: 'illegal-pub-write', name: 'Denied' },
      ),
      PermissionDenied,
    );

    // 3. `ObjectType.scope` enforcement:
    // - `EventTrip` (`scope: 'owner'`) cannot be created in `org:acme`.
    const aOrgAccess = (await userA.loadAccess()).forOrganization('acme');
    const aOrgGraph = new Objects(f.db, f.model, aOrgAccess);
    await assert.rejects(
      aOrgGraph.create({ type: 'EventTrip', id: 'illegal-org-trip' }, { id: 'illegal-org-trip', title: 'Illegal' }),
      PermissionDenied,
    );
    // - `Venue` (`scope: 'shared'`) cannot be created privately or in `org:acme`.
    const aPrivGraph = new Objects(f.db, f.model, await userA.loadAccess());
    await assert.rejects(
      aPrivGraph.create({ type: 'Venue', id: 'illegal-priv-venue' }, { id: 'illegal-priv-venue', name: 'Illegal' }),
      PermissionDenied,
    );

    // 4. `user-A` (`editor`) creates shared `Place` in `org:acme` via `Actions.apply` and links it to `Venue` with edge properties!
    await f.actions.apply(
      (await userA.loadAccess()).forOrganization('acme'),
      f.model,
      'CreatePlace',
      { id: 'place-acme-hq', name: 'Acme Tokyo HQ', city: 'Tokyo', rating: 5 },
      'create-place-hq',
    );
    await f.actions.apply(
      (await userA.loadAccess()).forOrganization('acme'),
      f.model,
      'LinkPlaceVenue',
      {
        place: { type: 'Place', id: 'place-acme-hq' },
        venue: { type: 'Venue', id: 'venue-tokyo-station' },
      },
      'link-place-venue',
    );

    // `user-B` (`viewer` in `acme`) CANNOT write/edit/delete `org:acme` objects!
    const bOrgAccess = (await userB.loadAccess()).forOrganization('acme');
    await assert.rejects(
      f.actions.apply(
        bOrgAccess,
        f.model,
        'CreatePlace',
        { id: 'place-illegal', name: 'Viewer Write', city: 'Tokyo' },
        'viewer-write-attempt',
      ),
      PermissionDenied,
    );
    const bGraph = new Objects(f.db, f.model, await userB.loadAccess());
    const sharedPlaceForB = await bGraph.read({ type: 'Place', id: 'place-acme-hq' });
    assert.equal(sharedPlaceForB.properties.name, 'Acme Tokyo HQ');
    await assert.rejects(
      bGraph.edit({ type: 'Place', id: 'place-acme-hq' }, sharedPlaceForB.revision, { rating: 1 }),
      PermissionDenied,
    );

    // `outsider` sees `shared:public` `Venue`, but NEVER sees `org:acme` `Place`!
    const outGraph = new Objects(f.db, f.model, await outsider.loadAccess());
    assert.equal((await outGraph.read({ type: 'Venue', id: 'venue-tokyo-station' })).properties.name, 'Tokyo Station');
    await assert.rejects(outGraph.read({ type: 'Place', id: 'place-acme-hq' }), NotFound);

    // 5. Private Isolation + Cross-Scope Graph Links + `linkTypes[].properties`:
    // `user-A` and `user-B` each create private `EventTrip`s in their personal PA scope (`owner = 'user-A'` / `'user-B'`).
    await aPrivGraph.create({ type: 'EventTrip', id: 'trip-a-1' }, {
      id: 'trip-a-1',
      title: 'Alice Confidential Summit Trip',
      budget: 4200,
    });
    await bGraph.create({ type: 'EventTrip', id: 'trip-b-1' }, {
      id: 'trip-b-1',
      title: 'Bob Personal Offsite',
      budget: 1800,
    });

    // Private isolation: `user-B` NEVER sees `trip-a-1` even though both belong to `acme`, and `user-A` NEVER sees `trip-b-1`!
    await assert.rejects(bGraph.read({ type: 'EventTrip', id: 'trip-a-1' }), NotFound);
    await assert.rejects(aPrivGraph.read({ type: 'EventTrip', id: 'trip-b-1' }), NotFound);
    const bTrips = await bGraph.query(querySchema.parse({ type: 'EventTrip', limit: 20 }));
    assert.deepEqual(bTrips.items.map(i => i.ref.id), ['trip-b-1']);

    // `user-A` links private `trip-a-1` -> shared `org:acme` `place-acme-hq` with typed edge properties!
    await assert.rejects(
      aPrivGraph.link({
        type: 'TripPlaces',
        from: { type: 'EventTrip', id: 'trip-a-1' },
        to: { type: 'Place', id: 'place-acme-hq' },
        properties: { undeclaredProp: 'nope' },
      }),
      /Unrecognized key/,
    );
    await aPrivGraph.link({
      type: 'TripPlaces',
      from: { type: 'EventTrip', id: 'trip-a-1' },
      to: { type: 'Place', id: 'place-acme-hq' },
      properties: { priority: 1, secretInternalNote: 'VIP arrival gate' },
    });

    // Grant `user-A` the `'EXEC'` compartment marking required by `TripPlaces.properties.secretInternalNote`.
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES ('user-A', 'marking', 'EXEC') ON CONFLICT DO NOTHING`,
    );
    const aPrivGraphExec = new Objects(f.db, f.model, await userA.loadAccess());

    // Verify `readLinks` returns validated edge properties and respects property classification clearance!
    const aLinks = await aPrivGraphExec.readLinks({ type: 'EventTrip', id: 'trip-a-1' }, 'places');
    assert.equal(aLinks.length, 1);
    assert.deepEqual(aLinks[0]!.target.ref, { type: 'Place', id: 'place-acme-hq' });
    assert.deepEqual(aLinks[0]!.properties, { priority: 1, secretInternalNote: 'VIP arrival gate' });

    const aLowClearance = await userA.loadAccess();
    const lowLinks = await aLowClearance.measureEgress(
      () => new Objects(f.db, f.model, aLowClearance).readLinks({ type: 'EventTrip', id: 'trip-a-1' }, 'places'),
      { sensitivity: 'INTERNAL', compartments: [] },
    );
    assert.deepEqual(lowLinks.result[0]!.properties, { priority: 1, secretInternalNote: null });

    // `user-A` traverses forward across scopes: `trip-a-1` (private) -> `place-acme-hq` (`org:acme`) -> `venue-tokyo-station` (`shared:public`)!
    const aForward = await aPrivGraph.follow({ type: 'EventTrip', id: 'trip-a-1' }, 'places', 'EventTrip', 10);
    assert.deepEqual(aForward.map(o => o.ref.id), ['place-acme-hq']);
    const aEnrichedTrip = await aPrivGraph.read({ type: 'EventTrip', id: 'trip-a-1' });
    assert.equal(aEnrichedTrip.properties.placeCount, 1);

    const aTwoHop = await f.objectSets.evaluate(await userA.loadAccess(), f.model, {
      set: {
        op: 'traverse',
        set: { op: 'refs', objects: [{ type: 'EventTrip', id: 'trip-a-1' }] },
        path: [{ link: 'places' }, { link: 'venues' }],
      },
      limit: 10,
    });
    assert.deepEqual(aTwoHop.items.map(o => o.ref.id), ['venue-tokyo-station']);

    // Reverse traversal from `place-acme-hq`:
    // - `user-A` sees `trip-a-1` (`tripCount === 1`).
    // - `user-B` (in the SAME `org:acme`!) sees ZERO `user-A` trips (`[]`, `tripCount === 0`)!
    const aReverse = await aPrivGraph.follow({ type: 'Place', id: 'place-acme-hq' }, 'trips', 'Place', 10);
    assert.deepEqual(aReverse.map(o => o.ref.id), ['trip-a-1']);
    assert.equal((await aPrivGraph.read({ type: 'Place', id: 'place-acme-hq' })).properties.tripCount, 1);

    const bReverse = await bGraph.follow({ type: 'Place', id: 'place-acme-hq' }, 'trips', 'Place', 10);
    assert.deepEqual(bReverse, []);
    assert.equal((await bGraph.read({ type: 'Place', id: 'place-acme-hq' })).properties.tripCount, 0);

    // 6. Immediate Organization suspension revocation via `security_epoch`:
    const bCachedAccess = await userB.loadAccess();
    assert.deepEqual([...bCachedAccess.organizations.keys()], ['acme']);
    await f.organizations.setStatus(await admin.loadAccess(), { organizationId: 'acme', status: 'suspended' });
    await bCachedAccess.refresh();
    assert.deepEqual([...bCachedAccess.organizations.keys()], []);
    await assert.rejects(new Objects(f.db, f.model, bCachedAccess).read({ type: 'Place', id: 'place-acme-hq' }), NotFound);
    await f.organizations.setStatus(await admin.loadAccess(), { organizationId: 'acme', status: 'active' });
    await bCachedAccess.refresh();
    assert.deepEqual([...bCachedAccess.organizations.keys()], ['acme']);
  } finally {
    await f.close();
  }
});

test('Shared Organization objects enforce Conjunctive Markings, Classifications, OSP/PSP, and Access.describe metadata filtering', async () => {
  const f = await createSharedFixture();
  try {
    const admin = await f.grantUser('sec-admin');
    const engOnly = await f.grantUser('member-eng');
    const engAndLegalFin = await f.grantUser('member-full');

    await f.organizations.create(await admin.loadAccess(), { id: 'acme', displayName: 'Acme Security Org' });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'member-eng',
      role: 'viewer',
    });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'member-full',
      role: 'editor',
    });

    // Configure Object Security Policy (OSP) + Conjunctive Markings + Property Security Policy (PSP) on `IntelBrief`!
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy) VALUES ($1, 'IntelBrief', $2::jsonb)`,
      [
        f.model.document.id,
        JSON.stringify({
          read: { all: [{ op: 'member', property: 'department' }], any: [] },
          properties: {
            budgetNotes: { all: [{ op: 'equals', property: 'department', value: 'eng' }], any: [] },
          },
          markingsProperty: 'markings',
        }),
      ],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.property_security(ontology, type, property) VALUES ($1, 'IntelBrief', 'budgetNotes')`,
      [f.model.document.id],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.resource_grants(subject, resource, permission)
       VALUES ('group:fin-analysts', $1, 'view_property')`,
      [`${f.model.document.id}/property/IntelBrief/budgetNotes`],
    );
    // `member-eng`: group `eng` + marking `ENG` ONLY (lacks `LEGAL` marking and lacks `fin-analysts` group).
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name) VALUES
         ('member-eng', 'group', 'eng'),
         ('member-eng', 'marking', 'ENG'),
         ('member-full', 'group', 'eng'),
         ('member-full', 'group', 'hr'),
         ('member-full', 'group', 'fin-analysts'),
         ('member-full', 'marking', 'ENG'),
         ('member-full', 'marking', 'LEGAL'),
         ('member-full', 'marking', 'FIN')`,
    );

    const orgWriter = async () => new Objects(f.db, f.model, (await engAndLegalFin.loadAccess()).forOrganization('acme'));
    await (await orgWriter()).create({ type: 'IntelBrief', id: 'brief-eng' }, {
      id: 'brief-eng',
      title: 'Engineering Architecture Brief',
      department: 'eng',
      markings: ['ENG'],
      cls: { sensitivity: 'INTERNAL', compartments: [] },
      budgetNotes: '$1.2M R&D allocation',
    });
    await (await orgWriter()).create({ type: 'IntelBrief', id: 'brief-eng-legal' }, {
      id: 'brief-eng-legal',
      title: 'Joint Eng + Legal M&A Brief',
      department: 'eng',
      markings: ['ENG', 'LEGAL'],
      cls: { sensitivity: 'CONFIDENTIAL', compartments: ['FIN'] },
      budgetNotes: '$45M acquisition reserve',
    });
    await (await orgWriter()).create({ type: 'IntelBrief', id: 'brief-hr' }, {
      id: 'brief-hr',
      title: 'HR Comp Review',
      department: 'hr',
      markings: ['ENG'],
      cls: { sensitivity: 'INTERNAL', compartments: [] },
    });

    // `member-eng` (in `acme`, group `eng`, marking `ENG`):
    // - Sees `brief-eng` (OSP `department='eng'` passes, conjunctive marking `['ENG'] <= ['ENG']` passes),
    //   WITH `budgetNotes` masked (`undefined`) because `member-eng` lacks `group:fin-analysts`!
    // - NEVER sees `brief-eng-legal` (conjunctive marking requires BOTH `ENG` AND `LEGAL`)!
    // - NEVER sees `brief-hr` (OSP requires `department` membership in `'hr'`)!
    const engGraph = new Objects(f.db, f.model, await engOnly.loadAccess());
    const engList = await engGraph.query(querySchema.parse({ type: 'IntelBrief', limit: 20 }));
    assert.deepEqual(engList.items.map(i => i.ref.id), ['brief-eng']);
    assert.equal(engList.items[0]!.properties.budgetNotes, null);
    await assert.rejects(engGraph.read({ type: 'IntelBrief', id: 'brief-eng-legal' }), PermissionDenied);
    await assert.rejects(engGraph.read({ type: 'IntelBrief', id: 'brief-hr' }), PermissionDenied);

    // `member-full` sees all 3, and `budgetNotes` is visible on `eng` rows when clearance permits CONFIDENTIAL+FIN,
    // and masked on `measureEgress` when clearance is capped at INTERNAL!
    const fullGraph = new Objects(f.db, f.model, await engAndLegalFin.loadAccess());
    const fullList = await fullGraph.query(querySchema.parse({ type: 'IntelBrief', limit: 20 }));
    assert.equal(fullList.items.length, 3);
    const fullBrief = await fullGraph.read({ type: 'IntelBrief', id: 'brief-eng-legal' });
    assert.equal(fullBrief.properties.budgetNotes, '$45M acquisition reserve');

    const cappedAccess = await engAndLegalFin.loadAccess();
    const cappedResult = await cappedAccess.measureEgress(
      () => new Objects(f.db, f.model, cappedAccess).query(querySchema.parse({ type: 'IntelBrief', limit: 20 })),
      { sensitivity: 'CONFIDENTIAL', compartments: ['ENG'] },
    );
    assert.deepEqual(cappedResult.result.items.map(i => i.ref.id).sort(), ['brief-eng', 'brief-hr']);
    assert.equal(cappedResult.result.items.find(i => i.ref.id === 'brief-eng')!.properties.budgetNotes, null);

    // Verify `Access.describe` strips unauthorized `decisionPolicies`, `machinery.parallel`, `edge.execution`,
    // orphaned `ProcessLog` types (`SecretGateGateStateLog`), and classified `linkTypes[].properties`!
    await setGrants(f.db, 'restricted-viewer', [
      { resource: f.model.document.id, permission: 'view_definition' },
      { resource: `${f.model.document.id}/object/DealProcess`, permission: 'view_objects' },
      { resource: `${f.model.document.id}/object/DealProcessStatusLog`, permission: 'view_objects' },
      // Grant `view_objects` on orphaned `SecretGateGateStateLog` WITHOUT granting `SecretGate` (parent hidden -> log must be stripped!),
      // and omit `DealProcessLegalTrackLog` (`parallel`) and `matchDecisionStub` (`decisionPolicies`)!
      { resource: `${f.model.document.id}/object/SecretGateGateStateLog`, permission: 'view_objects' },
      { resource: `${f.model.document.id}/object/EventTrip`, permission: 'view_objects' },
      { resource: `${f.model.document.id}/object/Place`, permission: 'view_objects' },
      { resource: `${f.model.document.id}/object/DecisionRec`, permission: 'view_objects' },
      { resource: `${f.model.document.id}/object/DecisionObs`, permission: 'view_objects' },
      { resource: `${f.model.document.id}/action/ApproveDeal`, permission: 'apply_action' },
    ]);
    const restrictedAccess = await Access.load(f.db, {
      owner: 'restricted-viewer',
      scopes: ['ontology:read', 'ontology:write'],
    });
    const { result: described } = await restrictedAccess.measureEgress(
      async () => restrictedAccess.describe(f.model, true, (kind, name) => !(kind === 'object' && (name === 'SecretGate' || name === 'DealProcessLegalTrackLog'))),
      { sensitivity: 'INTERNAL', compartments: [] },
    );
    // Re-parsing through `new Ontology(described)` MUST succeed with zero dangling references!
    const reparsed = new Ontology(described);
    assert(reparsed);
    assert.deepEqual(described.decisionPolicies ?? [], []);
    assert(!described.objectTypes.some(t => t.apiName === 'SecretGateGateStateLog'));
    const statusLogType = described.objectTypes.find(t => t.apiName === 'DealProcessStatusLog')!;
    assert.equal(statusLogType.machinery?.parallel?.length ?? 0, 0);
    assert.equal(statusLogType.machinery?.transitions[0]?.execution?.requires, undefined);
    const tripLink = described.linkTypes.find(l => l.apiName === 'TripPlaces')!;
    assert.deepEqual(Object.keys(tripLink.properties ?? {}), ['priority']);
  } finally {
    await f.close();
  }
});

test('Collaborative Scenarios & shared ObjectSets avoid cross-owner write injection and prevent private ID collisions', async () => {
  const f = await createSharedFixture();
  try {
    const admin = await f.grantUser('collab-admin');
    const editor1 = await f.grantUser('editor-1');
    const editor2 = await f.grantUser('editor-2');
    const viewer1 = await f.grantUser('viewer-1');
    const reviewer1 = await f.grantUser('reviewer-1');
    const pubUser = await f.grantUser('collab-pub', [{ resource: f.model.document.id, permission: 'edit_definition' }]);

    await new Objects(f.db, f.model, (await pubUser.loadAccess()).forSharedCatalog()).create(
      { type: 'Venue', id: 'venue-tokyo-station' },
      { id: 'venue-tokyo-station', name: 'Tokyo Station', city: 'Tokyo', capacity: 50000 },
    );

    await f.organizations.create(await admin.loadAccess(), { id: 'acme', displayName: 'Acme Collab' });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'editor-1',
      role: 'editor',
    });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'editor-2',
      role: 'editor',
    });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'viewer-1',
      role: 'viewer',
    });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'reviewer-1',
      role: 'editor',
    });

    // Seed shared `Place` (`collision-1` AND `place-base`) in `org:acme`, PLUS private `Place` (`collision-1`) in `viewer-1`!
    await new Objects(f.db, f.model, (await editor1.loadAccess()).forOrganization('acme')).create(
      { type: 'Place', id: 'collision-1' },
      { id: 'collision-1', name: 'Acme Shared Hub', city: 'Osaka', rating: 5 },
    );
    await new Objects(f.db, f.model, (await editor1.loadAccess()).forOrganization('acme')).create(
      { type: 'Place', id: 'place-base' },
      { id: 'place-base', name: 'Acme Base Depot', city: 'Kyoto', rating: 3 },
    );
    await new Objects(f.db, f.model, await viewer1.loadAccess()).create(
      { type: 'Place', id: 'collision-1' },
      { id: 'collision-1', name: 'Viewer Private Secret Home', city: 'Sapporo', rating: 1 },
    );
    await new Objects(f.db, f.model, await editor1.loadAccess()).create(
      { type: 'EventTrip', id: 'editor1-priv-trip' },
      { id: 'editor1-priv-trip', title: 'Editor 1 Private Trip', budget: 900 },
    );

    // 1. Shared ObjectSet saved in `org:acme`: when `viewer-1` evaluates it, `collision-1` MUST resolve to
    //    `Acme Shared Hub` (`org:acme`), NEVER colliding with `viewer-1`'s private `collision-1`!
    const savedSharedSet = await f.objectSets.save(await editor1.loadAccess(), f.model, {
      requestId: 'save-org-set-1',
      organizationId: 'acme',
      name: 'Acme Shared Places',
      mode: 'dynamic',
      set: { op: 'refs', objects: [{ type: 'Place', id: 'collision-1' }, { type: 'Place', id: 'place-base' }] },
      readers: [],
    });
    assert.equal(savedSharedSet.organizationId, 'acme');

    const evaluatedByViewer = await f.objectSets.evaluate(await viewer1.loadAccess(), f.model, {
      set: { op: 'saved', id: savedSharedSet.id },
      limit: 10,
    });
    assert.equal(evaluatedByViewer.total, 2);
    assert.equal(
      evaluatedByViewer.items.find(o => o.ref.id === 'collision-1')!.properties.name,
      'Acme Shared Hub',
    );
    // Whereas `viewer-1` reading `collision-1` directly in personal scope still sees their own private override first!
    assert.equal(
      (await new Objects(f.db, f.model, await viewer1.loadAccess()).read({ type: 'Place', id: 'collision-1' })).properties.name,
      'Viewer Private Secret Home',
    );

    // 2. `Scenarios.share` MUST inject ZERO rows into `objects` table (virtual projection on read)
    //    AND sharing a private Scenario MUST NOT leak `editor-1`'s unstaged private objects to `viewer-1`!
    const privScn = await f.scenarios.create(await editor1.loadAccess(), f.model, {
      requestId: 'priv-scn-share',
      name: 'Shared Scenario Without Write Injection',
    });
    const sharedInfo = await f.scenarios.share(await editor1.loadAccess(), f.model, privScn.id, privScn.revision, ['viewer-1']);
    assert.deepEqual(sharedInfo.readers, ['viewer-1']);
    const injectedRows = await f.db.query<{ c: number }>(
      `SELECT count(*)::int AS c FROM ${f.db.schema}.objects WHERE type = 'OntologyScenario'`,
    );
    assert.equal(injectedRows.rows[0]!.c, 0, 'OntologyScenario must never write-inject rows into objects table');

    // `viewer-1` can read `OntologyScenario` virtually AND view/inspect the shared private Scenario's staged changes,
    // while NEVER seeing `editor-1`'s unstaged private `editor1-priv-trip` and NEVER able to write to `privScn`!
    const viewerMeta = await new Objects(f.db, f.model, await viewer1.loadAccess()).read({
      type: 'OntologyScenario',
      id: privScn.id,
    });
    assert.equal(viewerMeta.properties.name, 'Shared Scenario Without Write Injection');
    const viewerPrivView = await f.scenarios.view(await viewer1.loadAccess(), f.model, privScn.id);
    const viewerPrivInspect = await f.scenarios.inspect(await viewer1.loadAccess(), f.model, privScn.id);
    assert.equal(viewerPrivInspect.id, privScn.id);
    await assert.rejects(
      new Objects(f.db, viewerPrivView, await viewer1.loadAccess()).read({ type: 'EventTrip', id: 'editor1-priv-trip' }),
      NotFound,
    );
    await assert.rejects(
      new Objects(f.db, viewerPrivView, await viewer1.loadAccess()).create(
        { type: 'EventTrip', id: 'viewer-unauthorized-priv-stage' },
        { id: 'viewer-unauthorized-priv-stage', title: 'Should Fail', city: 'Tokyo' },
      ),
      PermissionDenied,
    );

    // 3. Collaborative Organization Scenario (`organizationId: 'acme'`):
    //    - `editor-1` creates Scenario in `org:acme` and stages `CreatePlace` via `Actions.apply`.
    //    - `editor-2` collaborates in the SAME Scenario, linking `place-fukuoka` -> `venue-tokyo-station` with `distanceMeters: 800`!
    //    - `viewer-1` can `list`, `view`, `inspect`, and query staged changes, but CANNOT stage edits!
    //    - `reviewer-1` inspects review & approves, and `MergeOrgScenario` Action merges into live `org:acme`!
    const orgScn = await f.scenarios.create(await editor1.loadAccess(), f.model, {
      requestId: 'org-scn-1',
      organizationId: 'acme',
      name: 'Acme Q4 Network Expansion',
    });
    const scnView1 = await f.scenarios.view((await editor1.loadAccess()).forOrganization('acme'), f.model, orgScn.id);
    await f.actions.apply(
      (await editor1.loadAccess()).forOrganization('acme'),
      scnView1,
      'CreatePlace',
      { id: 'place-fukuoka', name: 'Acme Fukuoka Hub', city: 'Fukuoka', rating: 5 },
      'scn-create-fukuoka',
    );

    // `editor-2` collaborates in the SAME `org:acme` Scenario!
    const scnView2 = await f.scenarios.view((await editor2.loadAccess()).forOrganization('acme'), f.model, orgScn.id);
    await f.actions.apply(
      (await editor2.loadAccess()).forOrganization('acme'),
      scnView2,
      'LinkPlaceVenue',
      {
        place: { type: 'Place', id: 'place-fukuoka' },
        venue: { type: 'Venue', id: 'venue-tokyo-station' },
      },
      'scn-link-fukuoka',
    );

    // `viewer-1` lists, views, and inspects the collaborative Scenario, seeing `place-fukuoka`,
    // while `viewer-1` CANNOT write to the Scenario!
    const listedForViewer = await f.scenarios.list(await viewer1.loadAccess(), f.model);
    assert(listedForViewer.items.some(s => s.id === orgScn.id));
    const scnViewForViewer = await f.scenarios.view(await viewer1.loadAccess(), f.model, orgScn.id);
    const viewerScnGraph = new Objects(f.db, scnViewForViewer, await viewer1.loadAccess());
    assert.equal((await viewerScnGraph.read({ type: 'Place', id: 'place-fukuoka' })).properties.city, 'Fukuoka');
    await assert.rejects(
      viewerScnGraph.create({ type: 'Place', id: 'viewer-scn-write' }, { id: 'viewer-scn-write', name: 'Denied' }),
      PermissionDenied,
    );

    const inspected = await f.scenarios.inspect(await viewer1.loadAccess(), f.model, orgScn.id);
    assert.equal(inspected.objects.length, 1);
    assert.equal(inspected.links.length, 1);

    // Invite `reviewer-1`, inspectReview, approveReview, and merge into live `org:acme` via `MergeOrgScenario`!
    const invited = await f.scenarios.inviteReviewers(
      await editor1.loadAccess(),
      f.model,
      orgScn.id,
      inspected.revision,
      ['reviewer-1'],
    );
    const reviewPacket = await f.scenarios.inspectReview(await reviewer1.loadAccess(), f.model, orgScn.id);
    assert.equal(reviewPacket.conflicts, false);
    const approval = await f.scenarios.approveReview(
      await reviewer1.loadAccess(),
      f.model,
      orgScn.id,
      invited.revision,
      reviewPacket.snapshot,
    );
    assert.equal(approval.approved, true);

    await f.actions.apply(
      (await editor1.loadAccess()).forOrganization('acme'),
      f.model,
      'MergeOrgScenario',
      {
        scenario: orgScn.id,
        revision: invited.revision,
        anchor: { type: 'Place', id: 'place-base' },
      },
      'merge-org-scn-1',
    );

    // Live `org:acme` graph now holds `place-fukuoka` AND its linked `venue-tokyo-station`!
    const liveViewerGraph = new Objects(f.db, f.model, await viewer1.loadAccess());
    assert.equal((await liveViewerGraph.read({ type: 'Place', id: 'place-fukuoka' })).properties.name, 'Acme Fukuoka Hub');
    const mergedLinks = await liveViewerGraph.readLinks({ type: 'Place', id: 'place-fukuoka' }, 'venues');
    assert.equal(mergedLinks.length, 1);

    // Also verify Scenario link edge `properties` (`distanceMeters: 800`) round-trip through `scenario_links` -> live `links`!
    const linkPropScn = await f.scenarios.create(await editor1.loadAccess(), f.model, {
      requestId: 'org-scn-link-props',
      organizationId: 'acme',
      name: 'Acme Link Property Scenario',
    });
    const lpView = await f.scenarios.view((await editor1.loadAccess()).forOrganization('acme'), f.model, linkPropScn.id);
    await new Objects(f.db, lpView, (await editor1.loadAccess()).forOrganization('acme')).link({
      type: 'PlaceVenues',
      from: { type: 'Place', id: 'place-base' },
      to: { type: 'Venue', id: 'venue-tokyo-station' },
      properties: { distanceMeters: 800 },
    });
    assert.deepEqual(
      (await new Objects(f.db, lpView, await viewer1.loadAccess()).readLinks({ type: 'Place', id: 'place-base' }, 'venues'))[0]!
        .properties,
      { distanceMeters: 800 },
    );
    const lpInspected = await f.scenarios.inspect(await editor1.loadAccess(), f.model, linkPropScn.id);
    await f.actions.apply(
      (await editor1.loadAccess()).forOrganization('acme'),
      f.model,
      'MergeOrgScenario',
      { scenario: linkPropScn.id, revision: lpInspected.revision, anchor: { type: 'Place', id: 'place-base' } },
      'merge-org-link-props',
    );
    assert.deepEqual((await liveViewerGraph.readLinks({ type: 'Place', id: 'place-base' }, 'venues'))[0]!.properties, {
      distanceMeters: 800,
    });

    // Regression (PR #17 Finding 2): property-only link edits on an ALREADY-PRESENT edge MUST appear in
    // Scenario readLinks() overlay, inspect() deltas, and merge cleanly into live links (and flag conflicts on concurrent edits).
    const propUpdateScn = await f.scenarios.create(await editor1.loadAccess(), f.model, {
      requestId: 'org-scn-link-props-update',
      organizationId: 'acme',
      name: 'Acme Link Property Update Scenario',
    });
    const lpUpdateView = await f.scenarios.view((await editor1.loadAccess()).forOrganization('acme'), f.model, propUpdateScn.id);
    await new Objects(f.db, lpUpdateView, (await editor1.loadAccess()).forOrganization('acme')).link({
      type: 'PlaceVenues',
      from: { type: 'Place', id: 'place-base' },
      to: { type: 'Venue', id: 'venue-tokyo-station' },
      properties: { distanceMeters: 1250 },
    });
    assert.deepEqual(
      (await new Objects(f.db, lpUpdateView, await viewer1.loadAccess()).readLinks({ type: 'Place', id: 'place-base' }, 'venues'))[0]!
        .properties,
      { distanceMeters: 1250 },
      'Scenario readLinks() overlay must reflect property-only edits on an already-present link',
    );
    const lpUpdateInspected = await f.scenarios.inspect(await editor1.loadAccess(), f.model, propUpdateScn.id);
    assert.equal(lpUpdateInspected.links.length, 1, 'inspect() must include property-only link edits');
    assert.equal(lpUpdateInspected.links[0]!.removed, false);
    assert.equal(lpUpdateInspected.links[0]!.conflict, false);
    assert.deepEqual(lpUpdateInspected.links[0]!.properties, { distanceMeters: 1250 });

    await f.actions.apply(
      (await editor1.loadAccess()).forOrganization('acme'),
      f.model,
      'MergeOrgScenario',
      { scenario: propUpdateScn.id, revision: lpUpdateInspected.revision, anchor: { type: 'Place', id: 'place-base' } },
      'merge-org-link-props-update',
    );
    assert.deepEqual(
      (await liveViewerGraph.readLinks({ type: 'Place', id: 'place-base' }, 'venues'))[0]!.properties,
      { distanceMeters: 1250 },
      'Scenario merge must persist property-only edits on an already-present link',
    );

    // Concurrent live link property edit must trigger conflict on inspect() and reject merge.
    const conflictPropScn = await f.scenarios.create(await editor1.loadAccess(), f.model, {
      requestId: 'org-scn-link-props-conflict',
      organizationId: 'acme',
      name: 'Acme Link Property Conflict Scenario',
    });
    const lpConflictView = await f.scenarios.view((await editor1.loadAccess()).forOrganization('acme'), f.model, conflictPropScn.id);
    await new Objects(f.db, lpConflictView, (await editor1.loadAccess()).forOrganization('acme')).link({
      type: 'PlaceVenues',
      from: { type: 'Place', id: 'place-base' },
      to: { type: 'Venue', id: 'venue-tokyo-station' },
      properties: { distanceMeters: 1500 },
    });
    // Concurrently update the live edge to 1400.
    await new Objects(f.db, f.model, (await editor1.loadAccess()).forOrganization('acme')).link({
      type: 'PlaceVenues',
      from: { type: 'Place', id: 'place-base' },
      to: { type: 'Venue', id: 'venue-tokyo-station' },
      properties: { distanceMeters: 1400 },
    });
    const lpConflictInspected = await f.scenarios.inspect(await editor1.loadAccess(), f.model, conflictPropScn.id);
    assert.equal(lpConflictInspected.conflicts, true, 'Concurrent live link property edit must be detected as a conflict');
    assert.equal(lpConflictInspected.links[0]!.conflict, true);
    await assert.rejects(
      f.actions.apply(
        (await editor1.loadAccess()).forOrganization('acme'),
        f.model,
        'MergeOrgScenario',
        { scenario: conflictPropScn.id, revision: lpConflictInspected.revision, anchor: { type: 'Place', id: 'place-base' } },
        'merge-org-link-props-conflict',
      ),
      Conflict,
    );
  } finally {
    await f.close();
  }
});

test(
  'Rust eigos-kernel under active NOSUPERUSER NOBYPASSRLS Owner RLS: multi-scope graph, Scenario overlay, bearer auth, cursor scenario digest, and checkpoint storage_identity',
  { skip: !kernelBin },
  async () => {
    const f = await createSharedFixture();
    const ckptDir = mkdtempSync(join(tmpdir(), 'eigos-sg-ckpt-'));
    let rlsKernel: KernelClient | undefined;
    let ckptKernel1: KernelClient | undefined;
    let ckptKernel2: KernelClient | undefined;
    let isolatedDb: Database | undefined;
    const prevStrict = process.env.EIGOS_KERNEL_SHADOW_STRICT;
    process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
    const prevKernels = Objects.kernels;
    let roleName = '';

    try {
      const admin = await f.grantUser('rls-admin');
      await f.grantUser('rls-user-a');
      await f.grantUser('rls-user-b');
      const pubUser = await f.grantUser('rls-pub', [{ resource: f.model.document.id, permission: 'edit_definition' }]);

      await f.organizations.create(await admin.loadAccess(), { id: 'acme', displayName: 'Acme RLS Org' });
      await f.organizations.setMember(await admin.loadAccess(), {
        organizationId: 'acme',
        memberOwner: 'rls-user-a',
        role: 'editor',
      });
      await f.organizations.setMember(await admin.loadAccess(), {
        organizationId: 'acme',
        memberOwner: 'rls-user-b',
        role: 'viewer',
      });

      // Seed shared public Venue BEFORE enabling RLS, then perform writes & Scenario staging THROUGH `isolatedDb` (`NOSUPERUSER NOBYPASSRLS`)!
      await new Objects(f.db, f.model, (await pubUser.loadAccess()).forSharedCatalog()).create(
        { type: 'Venue', id: 'v-haneda' },
        { id: 'v-haneda', name: 'Haneda Airport', city: 'Tokyo', capacity: 80000 },
      );

      // Install Owner RLS + create non-superuser, non-BYPASSRLS PostgreSQL role!
      await installOwnerIsolation(f.db);
      roleName = 'rls_sg_' + f.schema.replace(/[^a-z0-9]/g, '').slice(-12);
      await f.db.query(`
        CREATE ROLE "${roleName}" LOGIN PASSWORD 'rls-secret' NOSUPERUSER NOBYPASSRLS;
        GRANT USAGE ON SCHEMA ${f.db.schema} TO "${roleName}";
        GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${roleName}";
        GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${roleName}";
      `);
      const rlsEndpoint = new URL(pgUrl);
      rlsEndpoint.username = roleName;
      rlsEndpoint.password = 'rls-secret';
      const rlsUrl = rlsEndpoint.toString();
      isolatedDb = new Database(rlsUrl, f.schema, f.db.runtimeId, undefined, true);
      await assertOwnerIsolation(isolatedDb);

      const loadIsoAccess = (owner: string) =>
        isolatedDb!.withOwner(owner, () =>
          Access.load(isolatedDb!, { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] }),
        );

      // Write data through `isolatedDb` under active PostgreSQL RLS!
      await isolatedDb.withOwner('rls-user-a', async () => {
        const aAccess = await loadIsoAccess('rls-user-a');
        const aOrgGraph = new Objects(isolatedDb!, f.model, aAccess.forOrganization('acme'));
        await aOrgGraph.create({ type: 'Place', id: 'p-shibuya' }, { id: 'p-shibuya', name: 'Shibuya Office', city: 'Tokyo', rating: 5 });
        await aOrgGraph.create({ type: 'Place', id: 'p-minato' }, { id: 'p-minato', name: 'Minato Lab', city: 'Tokyo', rating: 4 });
        await aOrgGraph.link({
          type: 'PlaceVenues',
          from: { type: 'Place', id: 'p-shibuya' },
          to: { type: 'Venue', id: 'v-haneda' },
        });

        const aPrivGraph = new Objects(isolatedDb!, f.model, aAccess);
        await aPrivGraph.create({ type: 'EventTrip', id: 't-alice-1' }, { id: 't-alice-1', title: 'Alice RLS Trip', budget: 3000 });
        await aPrivGraph.link({
          type: 'TripPlaces',
          from: { type: 'EventTrip', id: 't-alice-1' },
          to: { type: 'Place', id: 'p-shibuya' },
        });
      });

      await isolatedDb.withOwner('rls-user-b', async () => {
        const bAccess = await loadIsoAccess('rls-user-b');
        const bPrivGraph = new Objects(isolatedDb!, f.model, bAccess);
        await bPrivGraph.create({ type: 'EventTrip', id: 't-bob-1' }, { id: 't-bob-1', title: 'Bob RLS Trip', budget: 1200 });

        // Direct SQL check under `NOSUPERUSER NOBYPASSRLS`:
        // `rls-user-b` sees `t-bob-1`, `p-shibuya`, `p-minato`, `v-haneda`, and ZERO rows of `rls-user-a`!
        const visibleObjects = await isolatedDb!.query<{ owner: string; id: string }>(
          `SELECT owner, id FROM ${isolatedDb!.schema}.objects WHERE projection = $1 ORDER BY owner, id`,
          [f.model.projection],
        );
        assert(!visibleObjects.rows.some(r => r.owner === 'rls-user-a'), 'RLS leaked rls-user-a private row to rls-user-b!');
        assert(visibleObjects.rows.some(r => r.owner === 'org:acme' && r.id === 'p-shibuya'));
        assert(visibleObjects.rows.some(r => r.owner === 'shared:public' && r.id === 'v-haneda'));

        // `rls-user-b` (`viewer`) attempting raw SQL UPDATE on `org:acme` row MUST be blocked by `eigos_owner_isolation_write`!
        const rawUpdate = await isolatedDb!.query(
          `UPDATE ${isolatedDb!.schema}.objects SET revision = revision + 1 WHERE owner = 'org:acme' AND id = 'p-shibuya'`,
        );
        assert.equal(rawUpdate.rowCount, 0, 'RLS write policy must prevent viewer from updating org:acme rows');
      });

      // 1. Start `rlsKernel` connected AS the `NOSUPERUSER NOBYPASSRLS` role (`rlsUrl`)!
      rlsKernel = await KernelClient.start(kernelBin!, { EIGOS_KERNEL_POLL_MS: '0', EIGOS_KERNEL_DATABASE_URL: rlsUrl });

      // Verify loopback bearer auth rejects unauthenticated and wrong-token HTTP requests with 401!
      const unauthHealth = await fetch(rlsKernel.url + '/health');
      assert.equal(unauthHealth.status, 401);
      const badTokenHealth = await fetch(rlsKernel.url + '/health', {
        headers: { authorization: 'Bearer wrong-token' },
      });
      assert.equal(badTokenHealth.status, 401);
      // Verify `EIGOS_KERNEL_DATABASE_URL` rejects mismatched database URL on `/load` with 403!
      await assert.rejects(
        rlsKernel.load(isolatedDb, f.model, pgUrl),
        /403/,
      );

      // Regression (PR #17 Finding 1): Remove `shared:public` from `change_commits` before `rlsKernel.load()` to simulate
      // a projection whose shared catalog rows were copied during publication (no commit replay can repair missing rows).
      // Under active RLS without `eigos.owner`, `load()` cannot read `shared:public`, so it must leave `shared:public`
      // unloaded and lazily fetch it on the first authorized actor query!
      await f.db.query(`DELETE FROM ${f.db.schema}.change_commits WHERE owner = 'shared:public'`);

      const rlsLoad = await rlsKernel.load(isolatedDb, f.model, rlsUrl);
      assert.equal(rlsLoad.restored, false);
      assert.equal(rlsLoad.objects, 0, 'Initial load under restrictive RLS without eigos.owner must not see rows');

      // 2. Verify live multi-scope queries, traversals, derived counts, and aggregations through `rlsKernel`!
      const shadowSets = new ObjectSets(isolatedDb, 10000, { mode: 'shadow', registry: { kernelFor: async () => rlsKernel } });
      const routedSets = new ObjectSets(isolatedDb, 10000, { mode: 'route', registry: { kernelFor: async () => rlsKernel } });
      Objects.kernels = () => ({ mode: 'shadow', registry: { kernelFor: async () => rlsKernel } });

      await isolatedDb.withOwner('rls-user-a', async () => {
        const aAccess = await loadIsoAccess('rls-user-a');
        const aGraph = new Objects(isolatedDb!, f.model, aAccess);
        const kSharedVenues = await queryWithKernel(rlsKernel!, f.model, aAccess, aGraph, {
          query: querySchema.parse({ type: 'Venue', limit: 10 }),
          offset: 0,
        });
        assert(kSharedVenues, 'queryWithKernel must lazily load shared:public under restrictive RLS');
        assert.deepEqual(
          kSharedVenues.items.map(i => i.ref.id),
          ['v-haneda'],
          'shared:public baseline rows with zero change_commits must be lazily loaded on first actor query',
        );
        const kEval = await evaluateWithKernel(rlsKernel!, f.model, aAccess, aGraph, {
          set: {
            op: 'traverse',
            set: { op: 'refs', objects: [{ type: 'EventTrip', id: 't-alice-1' }] },
            path: [{ link: 'places' }, { link: 'venues' }],
          },
          limit: 10,
        });
        assert(kEval, 'evaluateWithKernel must answer multi-scope traversal under active RLS');
        assert.deepEqual(kEval.items.map(i => i.ref.id), ['v-haneda']);

        const kQuery = await queryWithKernel(rlsKernel!, f.model, aAccess, aGraph, {
          query: querySchema.parse({ type: 'Place', orderBy: [{ property: 'rating', direction: 'desc' }], limit: 10 }),
          offset: 0,
        });
        assert(kQuery);
        assert.deepEqual(kQuery.items.map(i => i.ref.id), ['p-shibuya', 'p-minato']);
        // `rls-user-a` sees `tripCount === 1` on `p-shibuya`!
        assert.equal(kQuery.items[0]!.properties.tripCount, 1);

        const kAgg = await aggregateWithKernel(rlsKernel!, f.model, aAccess, aGraph, {
          set: { op: 'query', query: { type: 'Place' } },
          groupBy: ['city'],
          metrics: { n: { op: 'count' }, totalRating: { op: 'sum', property: 'rating' } },
        });
        assert(kAgg);
        assert.equal(kAgg.count, 2);
        assert.equal(kAgg.items[0]!.metrics.totalRating, 9);
      });

      await isolatedDb.withOwner('rls-user-b', async () => {
        const bAccess = await loadIsoAccess('rls-user-b');
        const bGraph = new Objects(isolatedDb!, f.model, bAccess);
        // Reverse traversal from `p-shibuya` via `followWithKernel` for `rls-user-b` MUST return `[]`!
        const revFollow = await followWithKernel(rlsKernel!, f.model, bAccess, bGraph, {
          ref: { type: 'Place', id: 'p-shibuya' },
          link: 'trips',
          view: 'Place',
          maximum: 10,
        });
        assert.deepEqual(revFollow, []);
      });

      // 3. Collaborative Organization Scenario overlay in `rlsKernel` under active RLS!
      const isoScenarios = new Scenarios(isolatedDb);
      let orgScnId = '';
      await isolatedDb.withOwner('rls-user-a', async () => {
        const aAccess = await loadIsoAccess('rls-user-a');
        const orgScn = await isoScenarios.create(aAccess, f.model, {
          requestId: 'rls-org-scn',
          organizationId: 'acme',
          name: 'RLS Org Scenario Overlay',
        });
        orgScnId = orgScn.id;
        const scnModel = await isoScenarios.view(aAccess.forOrganization('acme'), f.model, orgScnId);
        const scnOrgGraph = new Objects(isolatedDb!, scnModel, aAccess.forOrganization('acme'));
        // Stage 1 create (`p-staged`), 1 edit (`p-shibuya` rating 5 -> 10), and 1 delete (`p-minato`)!
        await scnOrgGraph.create({ type: 'Place', id: 'p-staged' }, {
          id: 'p-staged',
          name: 'Staged Roppongi Hub',
          city: 'Tokyo',
          rating: 9,
        });
        const shibuya = await scnOrgGraph.read({ type: 'Place', id: 'p-shibuya' });
        await scnOrgGraph.edit({ type: 'Place', id: 'p-shibuya' }, shibuya.revision, { rating: 10 });
        const minato = await scnOrgGraph.read({ type: 'Place', id: 'p-minato' });
        await scnOrgGraph.remove({ type: 'Place', id: 'p-minato' }, minato.revision);

        // Evaluate Scenario via `rlsKernel` directly AND via `shadowSets` (`EIGOS_KERNEL_SHADOW_STRICT=true`)!
        const aView = await isoScenarios.view(aAccess, f.model, orgScnId);
        const aScnGraph = new Objects(isolatedDb!, aView, aAccess);
        const kScnPage = await evaluateWithKernel(rlsKernel!, aView, aAccess, aScnGraph, {
          set: { op: 'query', query: { type: 'Place' } },
          limit: 10,
        });
        assert(kScnPage, 'rlsKernel must load Scenario overlay under active Owner RLS without dropping staged rows!');
        assert.deepEqual(kScnPage.items.map(i => i.ref.id).sort(), ['p-shibuya', 'p-staged']);
        assert.equal(kScnPage.items.find(i => i.ref.id === 'p-shibuya')!.properties.rating, 10);

        const shadowEval = await shadowSets.evaluate(await loadIsoAccess('rls-user-a'), aView, {
          set: { op: 'query', query: { type: 'Place' } },
          limit: 10,
        });
        assert.equal(shadowEval.total, 2);

        // Verify kernel pagination cursor binds `scenario`: cursor from live Ontology MUST be rejected in Scenario!
        Objects.kernels = () => ({ mode: 'route', registry: { kernelFor: async () => rlsKernel } });
        const livePage1 = await routedSets.evaluate(await loadIsoAccess('rls-user-a'), f.model, {
          set: { op: 'query', query: { type: 'Place' } },
          limit: 1,
        });
        assert(livePage1.cursor);
        await assert.rejects(
          routedSets.evaluate(await loadIsoAccess('rls-user-a'), aView, {
            set: { op: 'query', query: { type: 'Place' } },
            limit: 1,
            cursor: livePage1.cursor,
          }),
          InvalidInput,
        );

        const liveQuery1 = await new Objects(isolatedDb!, f.model, await loadIsoAccess('rls-user-a')).query(
          querySchema.parse({ type: 'Place', orderBy: [{ property: 'rating', direction: 'desc' }], limit: 1 }),
        );
        assert(liveQuery1.cursor);
        await assert.rejects(
          new Objects(isolatedDb!, aView, await loadIsoAccess('rls-user-a')).query(
            querySchema.parse({
              type: 'Place',
              orderBy: [{ property: 'rating', direction: 'desc' }],
              limit: 1,
              cursor: liveQuery1.cursor,
            }),
          ),
          InvalidInput,
        );
      });

      // Also verify `rls-user-b` (`viewer` in `acme`) reads the same collaborative Scenario through `rlsKernel` under RLS!
      await isolatedDb.withOwner('rls-user-b', async () => {
        const bAccess = await loadIsoAccess('rls-user-b');
        const bView = await isoScenarios.view(bAccess, f.model, orgScnId);
        const bScnEval = await evaluateWithKernel(rlsKernel!, bView, bAccess, new Objects(isolatedDb!, bView, bAccess), {
          set: { op: 'query', query: { type: 'Place' } },
          limit: 10,
        });
        assert(bScnEval);
        assert.deepEqual(bScnEval.items.map(i => i.ref.id).sort(), ['p-shibuya', 'p-staged']);
      });

      // 4. Checkpoint `storage_identity` verification:
      //    Write checkpoint from `f.db`, verify restore succeeds (`restored: true`) when `storageIdentity` matches,
      //    then tamper `storageIdentity` in `manifest.json` -> `load` MUST reject the foreign checkpoint (`restored: false`)!
      ckptKernel1 = await KernelClient.start(kernelBin!, {
        EIGOS_KERNEL_DATA: ckptDir,
        EIGOS_KERNEL_POLL_MS: '0',
        EIGOS_KERNEL_CHECKPOINT_S: '0',
      });
      await ckptKernel1.load(f.db, f.model, pgUrl);
      await ckptKernel1.checkpoint();
      await ckptKernel1.stop();
      ckptKernel1 = undefined;

      ckptKernel2 = await KernelClient.start(kernelBin!, {
        EIGOS_KERNEL_DATA: ckptDir,
        EIGOS_KERNEL_POLL_MS: '0',
        EIGOS_KERNEL_CHECKPOINT_S: '0',
      });
      const validRestore = await ckptKernel2.load(f.db, f.model, pgUrl);
      assert.equal(validRestore.restored, true);
      await ckptKernel2.stop();
      ckptKernel2 = undefined;

      // Tamper `storageIdentity` in `manifest.json` to simulate a checkpoint copied from another database instance!
      const projDir = join(ckptDir, f.model.projection.replace(/[^a-zA-Z0-9_-]/g, '_'));
      const currentId = readFileSync(join(projDir, 'current'), 'utf8').trim();
      const manifestPath = join(projDir, currentId, 'manifest.json');
      const manifest = JSON.parse(readFileSync(manifestPath, 'utf8'));
      assert.equal(typeof manifest.storageIdentity, 'string');
      manifest.storageIdentity = randomUUID();
      writeFileSync(manifestPath, JSON.stringify(manifest));

      ckptKernel2 = await KernelClient.start(kernelBin!, {
        EIGOS_KERNEL_DATA: ckptDir,
        EIGOS_KERNEL_POLL_MS: '0',
        EIGOS_KERNEL_CHECKPOINT_S: '0',
      });
      const rejectedRestore = await ckptKernel2.load(f.db, f.model, pgUrl);
      assert.equal(rejectedRestore.restored, false, 'mismatched storageIdentity must reject checkpoint and reload from PG');
    } finally {
      Objects.kernels = prevKernels;
      if (prevStrict === undefined) delete process.env.EIGOS_KERNEL_SHADOW_STRICT;
      else process.env.EIGOS_KERNEL_SHADOW_STRICT = prevStrict;
      await rlsKernel?.stop();
      await ckptKernel1?.stop();
      await ckptKernel2?.stop();
      await isolatedDb?.close();
      rmSync(ckptDir, { recursive: true, force: true });
      await f.close();
      if (roleName) {
        const cleanupDb = new pg.Client({ connectionString: pgUrl });
        await cleanupDb.connect();
        try {
          await cleanupDb.query(`DROP ROLE IF EXISTS "${roleName}"`);
        } finally {
          await cleanupDb.end();
        }
      }
    }
  },
);

test('Regression F1 & F2: Scenarios.share private owner isolation (RLS + inspect + Rust kernel) and org:<id> readers/reviewers revocation on member removal or org suspension', async () => {
  const f = await createSharedFixture();
  let isolatedDb: Database | undefined;
  let rlsKernel: KernelClient | undefined;
  const prevStrict = process.env.EIGOS_KERNEL_SHADOW_STRICT;
  process.env.EIGOS_KERNEL_SHADOW_STRICT = 'true';
  const prevKernels = Objects.kernels;
  let roleName = '';

  try {
    const admin = await f.grantUser('f12-admin');
    await f.grantUser('f12-user-a');
    await f.grantUser('f12-user-b');
    await f.grantUser('f12-user-c');
    await f.grantUser('f12-outsider');

    await f.organizations.create(await admin.loadAccess(), { id: 'acme', displayName: 'Acme F1/F2 Org' });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'f12-user-a',
      role: 'admin',
    });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'f12-user-b',
      role: 'viewer',
    });
    await f.organizations.setMember(await admin.loadAccess(), {
      organizationId: 'acme',
      memberOwner: 'f12-user-c',
      role: 'viewer',
    });

    await installOwnerIsolation(f.db);
    roleName = 'rls_f12_' + f.schema.replace(/[^a-z0-9]/g, '').slice(-11);
    await f.db.query(`
      CREATE ROLE "${roleName}" LOGIN PASSWORD 'rls-secret' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${roleName}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${roleName}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${roleName}";
    `);
    const rlsEndpoint = new URL(pgUrl);
    rlsEndpoint.username = roleName;
    rlsEndpoint.password = 'rls-secret';
    const rlsUrl = rlsEndpoint.toString();
    isolatedDb = new Database(rlsUrl, f.schema, f.db.runtimeId, undefined, true);
    await assertOwnerIsolation(isolatedDb);

    const isoScenarios = new Scenarios(isolatedDb);
    const isoObjectSets = new ObjectSets(isolatedDb);
    const isoOrganizations = new Organizations(isolatedDb);
    const loadIsoAccess = (owner: string) =>
      isolatedDb!.withOwner(owner, () =>
        Access.load(isolatedDb!, { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] }),
      );

    // Seed shared Place in `org:acme` as `f12-user-a`.
    await isolatedDb.withOwner('f12-user-a', async () => {
      const aAccess = await loadIsoAccess('f12-user-a');
      const aOrgGraph = new Objects(isolatedDb!, f.model, aAccess.forOrganization('acme'));
      await aOrgGraph.create(
        { type: 'Place', id: 'p-hq' },
        { id: 'p-hq', name: 'Acme HQ', city: 'Tokyo', rating: 5 },
      );
    });

    // === F1: Private Scenario shared via `scenarios.share(..., ['f12-user-b'])` ===
    let privScnId = '';
    let privScnRev = 0;
    await isolatedDb.withOwner('f12-user-a', async () => {
      const aAccess = await loadIsoAccess('f12-user-a');
      const created = await isoScenarios.create(aAccess, f.model, {
        requestId: 'create-priv-scn-a',
        name: 'Alice Private Scenario',
        kind: 'persisted',
        description: 'Contains private EventTrip edits',
      });
      privScnId = created.id;
      const aScnView = await isoScenarios.view(aAccess, f.model, privScnId);
      await isolatedDb!.transaction(async client => {
        await isolatedDb!.setOwner(client, 'f12-user-a');
        const txAccess = await Access.load(
          isolatedDb!,
          { owner: 'f12-user-a', scopes: ['ontology:read', 'ontology:write'] },
          client,
        );
        const aScnGraph = new Objects(isolatedDb!, aScnView, txAccess, client);
        await aScnGraph.create(
          { type: 'EventTrip', id: 'trip-a1' },
          { id: 'trip-a1', title: 'Top Secret Executive Trip', budget: 99999 },
        );
        await aScnGraph.link({
          type: 'TripPlaces',
          from: { type: 'EventTrip', id: 'trip-a1' },
          to: { type: 'Place', id: 'p-hq' },
          properties: { priority: 1 },
        });
      });
      const currentMeta = await new Objects(isolatedDb!, f.model, await loadIsoAccess('f12-user-a')).read({
        type: 'OntologyScenario',
        id: privScnId,
      });
      const shared = await isoScenarios.share(
        await loadIsoAccess('f12-user-a'),
        f.model,
        privScnId,
        currentMeta.revision,
        ['f12-user-b'],
      );
      privScnRev = shared.revision;
    });

    if (kernelBin) {
      rlsKernel = await KernelClient.start(kernelBin, { EIGOS_KERNEL_POLL_MS: '0', EIGOS_KERNEL_DATABASE_URL: rlsUrl });
      await rlsKernel.load(isolatedDb, f.model, rlsUrl);
    }

    await isolatedDb.withOwner('f12-outsider', async () => {
      // 1A. Direct PostgreSQL RLS check: uninvited `f12-outsider` MUST NOT read `f12-user-a`'s `scenario_objects` or `scenario_links`!
      const rawOutsiderObjs = await isolatedDb!.query(
        `SELECT * FROM ${isolatedDb!.schema}.scenario_objects WHERE scenario_id = $1`,
        [privScnId],
      );
      assert.equal(rawOutsiderObjs.rowCount, 0, 'RLS must block uninvited user from reading private scenario_objects');
      const rawOutsiderLinks = await isolatedDb!.query(
        `SELECT * FROM ${isolatedDb!.schema}.scenario_links WHERE scenario_id = $1`,
        [privScnId],
      );
      assert.equal(rawOutsiderLinks.rowCount, 0, 'RLS must block uninvited user from reading private scenario_links');
      const outsiderAccess = await loadIsoAccess('f12-outsider');
      await assert.rejects(isoScenarios.view(outsiderAccess, f.model, privScnId), NotFound);
      await assert.rejects(isoScenarios.inspect(outsiderAccess, f.model, privScnId), NotFound);
    });

    await isolatedDb.withOwner('f12-user-b', async () => {
      // 1B. Invited reader `f12-user-b` CAN read `f12-user-a`'s shared private `scenario_objects`/`scenario_links` via RLS
      //     and `view()`/`inspect()`, while NEVER reading `f12-user-a`'s unstaged private `objects` or writing to `privScnId`!
      const rawScnObjs = await isolatedDb!.query(
        `SELECT * FROM ${isolatedDb!.schema}.scenario_objects WHERE scenario_id = $1`,
        [privScnId],
      );
      assert.equal(rawScnObjs.rowCount, 1, 'RLS allows invited reader to read shared private scenario_objects');
      const rawScnLinks = await isolatedDb!.query(
        `SELECT * FROM ${isolatedDb!.schema}.scenario_links WHERE scenario_id = $1`,
        [privScnId],
      );
      assert.equal(rawScnLinks.rowCount, 1, 'RLS allows invited reader to read shared private scenario_links');

      const bAccess = await loadIsoAccess('f12-user-b');
      const bView = await isoScenarios.view(bAccess, f.model, privScnId);
      const bInspect = await isoScenarios.inspect(bAccess, f.model, privScnId);
      assert.equal(bInspect.id, privScnId);
      const stagedTrip = await new Objects(isolatedDb!, bView, bAccess).read({ type: 'EventTrip', id: 'trip-a1' });
      assert.equal(stagedTrip.properties.title, 'Top Secret Executive Trip');
      // Invited reader CANNOT write to the shared private Scenario!
      await assert.rejects(
        new Objects(isolatedDb!, bView, bAccess).create(
          { type: 'EventTrip', id: 'trip-b-forged' },
          { id: 'trip-b-forged', title: 'Unauthorized Write', budget: 1 },
        ),
        PermissionDenied,
      );
      // Forged `model.scoped` without ScenarioScopeContext MUST still not leak via Rust kernel!
      const forgedView = f.model.scoped(privScnId, undefined);
      if (rlsKernel) {
        const kEvalForged = await evaluateWithKernel(
          rlsKernel,
          forgedView,
          await loadIsoAccess('f12-user-b'),
          new Objects(isolatedDb!, forgedView, await loadIsoAccess('f12-user-b')),
          { set: { op: 'query', query: { type: 'EventTrip' } }, limit: 10 },
        );
        assert.equal(kEvalForged, undefined);

        const rawKernelResp = await fetch(rlsKernel.url + '/query', {
          method: 'POST',
          headers: {
            'content-type': 'application/json',
            authorization: `Bearer ${(rlsKernel as unknown as { authToken: string }).authToken}`,
          },
          body: JSON.stringify({
            projection: f.model.projection,
            owner: 'f12-user-b',
            scopes: ['f12-user-b', 'org:acme', 'shared:public'],
            typeScopes: { EventTrip: ['f12-user-b'] },
            scenario: { id: privScnId, owner: 'f12-user-a', revision: privScnRev, single: {} },
            set: { op: 'scan', type: 'EventTrip' },
            rows: {},
            members: [{ type: 'EventTrip' }],
            output: {
              kind: 'aggregate',
              parts: [{ type: 'EventTrip', fields: [{ name: 'budget', column: 'budget' }] }],
              kinds: { budget: 'integer' },
              groupBy: [],
              metrics: [{ name: 'maxSecret', op: 'max', column: 'budget' }],
            },
          }),
        });
        assert.equal(rawKernelResp.status, 200);
        const rawKernelBody = (await rawKernelResp.json()) as { count: number; items: { metrics: { maxSecret: number | null } }[] };
        assert.equal(rawKernelBody.count, 0);
        assert.equal(rawKernelBody.items[0]?.metrics.maxSecret ?? null, null);
      }
    });

    // Verify formal private Scenario review (`inviteReviewers` -> `inspectReview`) works cleanly under RLS!
    await isolatedDb.withOwner('f12-user-a', async () => {
      await isoScenarios.inviteReviewers(await loadIsoAccess('f12-user-a'), f.model, privScnId, privScnRev, ['f12-user-b']);
    });
    await isolatedDb.withOwner('f12-user-b', async () => {
      const bViewAfterReview = await isoScenarios.view(await loadIsoAccess('f12-user-b'), f.model, privScnId);
      assert.equal(bViewAfterReview.scenario, privScnId);
      const review = await isoScenarios.inspectReview(await loadIsoAccess('f12-user-b'), f.model, privScnId);
      assert.equal(review.objects.length, 1);
      assert.equal(review.objects[0]?.ref.id, 'trip-a1');
    });

    // === F2: Organization Scenario & ObjectSet `readers`/`reviewers` validation + revocation on removal/suspension ===
    let orgScnId = '';
    let orgSetId = '';
    await isolatedDb.withOwner('f12-user-a', async () => {
      const aAccess = await loadIsoAccess('f12-user-a');
      const orgScn = await isoScenarios.create(aAccess, f.model, {
        requestId: 'create-org-scn-f2',
        name: 'Acme Org Scenario',
        kind: 'persisted',
        description: 'Org scenario for F2 membership revocation test',
        organizationId: 'acme',
      });
      orgScnId = orgScn.id;

      // Outsider MUST be rejected by `share`, `inviteReviewers`, and `ObjectSets.save` on `org:acme`!
      await assert.rejects(
        isoScenarios.share(await loadIsoAccess('f12-user-a'), f.model, orgScnId, orgScn.revision, ['f12-outsider']),
        PermissionDenied,
      );
      await assert.rejects(
        isoScenarios.inviteReviewers(await loadIsoAccess('f12-user-a'), f.model, orgScnId, orgScn.revision, ['f12-outsider']),
        PermissionDenied,
      );
      await assert.rejects(
        isoObjectSets.save(await loadIsoAccess('f12-user-a'), f.model, {
          requestId: 'save-org-set-outsider',
          name: 'Illegal Outsider Reader Set',
          mode: 'dynamic',
          organizationId: 'acme',
          set: { op: 'query', query: { type: 'Place' } },
          readers: ['f12-outsider'],
        }),
        PermissionDenied,
      );

      // Active members `f12-user-b` and `f12-user-c` ARE accepted in `readers` / `reviewers`.
      const sharedOrg = await isoScenarios.share(
        await loadIsoAccess('f12-user-a'),
        f.model,
        orgScnId,
        orgScn.revision,
        ['f12-user-b', 'f12-user-c'],
      );
      await isoScenarios.inviteReviewers(
        await loadIsoAccess('f12-user-a'),
        f.model,
        orgScnId,
        sharedOrg.revision,
        ['f12-user-b', 'f12-user-c'],
      );
      const savedOrgSet = await isoObjectSets.save(await loadIsoAccess('f12-user-a'), f.model, {
        requestId: 'save-org-set-f2',
        name: 'Acme Shared Places Set',
        mode: 'dynamic',
        organizationId: 'acme',
        set: { op: 'query', query: { type: 'Place' } },
        readers: ['f12-user-b', 'f12-user-c'],
      });
      orgSetId = savedOrgSet.id;
    });

    // Capture `Requirement`s while `f12-user-b` is still an active member, then remove `f12-user-b` from `acme`!
    let bCapturedReqs: ReturnType<Access['requirements']> = [];
    await isolatedDb.withOwner('f12-user-b', async () => {
      const bAccess = await loadIsoAccess('f12-user-b');
      const bView = await isoScenarios.view(bAccess, f.model, orgScnId);
      await new Objects(isolatedDb!, bView, bAccess).read({ type: 'Place', id: 'p-hq' });
      await new Objects(isolatedDb!, f.model, bAccess).read({ type: 'OntologyScenario', id: orgScnId });
      bCapturedReqs = bAccess.requirements();
      assert.equal(await bAccess.canReturn(bCapturedReqs), true);
    });

    // Remove `f12-user-b` from `acme`!
    await isolatedDb.withOwner('f12-user-a', async () => {
      await isoOrganizations.removeMember(await loadIsoAccess('f12-user-a'), {
        organizationId: 'acme',
        memberOwner: 'f12-user-b',
      });
    });

    await isolatedDb.withOwner('f12-user-b', async () => {
      const bAccess = await loadIsoAccess('f12-user-b');
      assert.equal(await bAccess.canReturn(bCapturedReqs), false, 'removed member must fail canReturn on org Scenario');
      await assert.rejects(isoScenarios.view(bAccess, f.model, orgScnId), NotFound);
      await assert.rejects(isoScenarios.inspect(bAccess, f.model, orgScnId), NotFound);
      await assert.rejects(isoScenarios.inspectReview(bAccess, f.model, orgScnId), NotFound);
      const bList = await isoScenarios.list(bAccess, f.model);
      assert(!bList.items.some(s => s.id === orgScnId), 'removed member must not see org Scenario via readers');
      const bReviews = await isoScenarios.pendingReviews(bAccess, f.model, 1);
      assert(!bReviews.items.some(s => s.id === orgScnId), 'removed member must not see org Scenario via reviewers');

      const bGraph = new Objects(isolatedDb!, f.model, bAccess);
      await assert.rejects(bGraph.read({ type: 'OntologyScenario', id: orgScnId }), NotFound);
      const bMetaQuery = await bGraph.query(querySchema.parse({ type: 'OntologyScenario', limit: 50 }));
      assert(!bMetaQuery.items.some(i => i.ref.id === orgScnId));

      await assert.rejects(isoObjectSets.get(bAccess, f.model, orgSetId), NotFound);
      await assert.rejects(
        isoObjectSets.evaluate(bAccess, f.model, { set: { op: 'saved', id: orgSetId }, limit: 10 }),
        NotFound,
      );
      const bSetList = await isoObjectSets.list(bAccess, f.model);
      assert(!bSetList.items.some(s => s.id === orgSetId), 'removed member must not list org ObjectSet via readers');

      if (rlsKernel) {
        const staleView = f.model.scoped(orgScnId, undefined);
        const kRes = await evaluateWithKernel(rlsKernel, staleView, bAccess, new Objects(isolatedDb!, staleView, bAccess), {
          set: { op: 'query', query: { type: 'Place' } },
          limit: 10,
        });
        assert.equal(kRes, undefined, 'kernel client must refuse Scenario version for removed org member');
      }
    });

    // Suspend `acme` -> `f12-user-c` (still in `organization_members` + `readers` + `reviewers`) ALSO loses access!
    await f.organizations.setStatus(await admin.loadAccess(), { organizationId: 'acme', status: 'suspended' });
    await isolatedDb.withOwner('f12-user-c', async () => {
      const cAccess = await loadIsoAccess('f12-user-c');
      await assert.rejects(isoScenarios.view(cAccess, f.model, orgScnId), NotFound);
      await assert.rejects(isoScenarios.inspectReview(cAccess, f.model, orgScnId), NotFound);
      await assert.rejects(isoObjectSets.get(cAccess, f.model, orgSetId), NotFound);
      const cReviews = await isoScenarios.pendingReviews(cAccess, f.model, 1);
      assert(!cReviews.items.some(s => s.id === orgScnId));
    });
  } finally {
    Objects.kernels = prevKernels;
    if (prevStrict === undefined) delete process.env.EIGOS_KERNEL_SHADOW_STRICT;
    else process.env.EIGOS_KERNEL_SHADOW_STRICT = prevStrict;
    await rlsKernel?.stop();
    await isolatedDb?.close();
    await f.close();
    if (roleName) {
      const cleanupDb = new pg.Client({ connectionString: pgUrl });
      await cleanupDb.connect();
      try {
        await cleanupDb.query(`DROP ROLE IF EXISTS "${roleName}"`);
      } finally {
        await cleanupDb.end();
      }
    }
  }
});

test('Regression U1-U5: repeated in-place prepare digests, OntologyScenario lazy link anchors & cleanup, shared dynamic ObjectSet reader scopes, and ProcessLog intrinsic link grants', async () => {
  const schema = 'eigos_u15_' + randomUUID().replaceAll('-', '').slice(0, 14);
  const db = new Database(pgUrl, schema);
  try {
    await initializeDatabase(db);
    const doc = structuredClone(sharedGraphDocument);
    doc.linkTypes.push({
      apiName: 'TripScenarios',
      description: 'Link from private EventTrip to OntologyScenario metadata',
      from: { type: 'EventTrip', name: 'scenarios', cardinality: 'many' },
      to: { type: 'OntologyScenario', name: 'linkedTrips', cardinality: 'many' },
    });
    const metadata = new Metadata(db, doc.id);
    const capabilities = assembleRuntime(
      db,
      new Ontology(doc).resolvedDocument.functionTypes,
      new Map([['matchDecisionStub', async () => ({ matched: true })]]) as never,
      new Map(),
    );
    await setGrants(db, 'u-pub', [
      { resource: doc.id, permission: 'edit_definition' },
      { resource: doc.id, permission: 'manage_definition' },
    ]);
    const pubAccess = () => Access.load(db, { owner: 'u-pub', scopes: [] });
    const model = await metadata.publish(doc, capabilities, await pubAccess());

    // U1: Repeated in-place `prepare` against the same live release with identical candidate shape MUST NOT hit `releases_pkey`!
    const docNext = structuredClone(doc);
    docNext.version = '2';
    const prep1 = await metadata.prepare(docNext, capabilities, await pubAccess());
    const prep2 = await metadata.prepare(docNext, capabilities, await pubAccess());
    assert.notEqual(prep1.release, prep2.release);

    // U5: Principal with granular `view_definition` + `view_objects` on `DealProcess` + `DealProcessStatusLog`
    // (WITHOUT global `doc.id` `view_definition` or explicit `DealProcessStatusLogProcess` link grant) retains `DealProcessStatusLog` in `Access.describe`!
    await setGrants(db, 'u5-limited', [
      { resource: `${doc.id}/object/DealProcess`, permission: 'view_definition' },
      { resource: `${doc.id}/object/DealProcess`, permission: 'view_objects' },
      { resource: `${doc.id}/object/DealProcessStatusLog`, permission: 'view_definition' },
      { resource: `${doc.id}/object/DealProcessStatusLog`, permission: 'view_objects' },
      { resource: `${doc.id}/interface/ProcessLog`, permission: 'view_definition' },
    ]);
    const u5Access = await Access.load(db, { owner: 'u5-limited', scopes: ['ontology:read'] });
    const u5Described = u5Access.describe(model, true);
    assert(u5Described.objectTypes.some(t => t.apiName === 'DealProcessStatusLog'), 'ProcessLog must survive without separate *Process link grant');
    assert(u5Described.linkTypes.some(l => l.apiName === 'DealProcessStatusLogProcess'));
    assert(new Ontology(u5Described));

    // U2 & U4: Shared reader linking private `EventTrip -> OntologyScenario`, revocation hiding, cleanup cascade, and shared dynamic vs static ObjectSet scopes!
    for (const u of ['u-author', 'u-reader']) {
      await setGrants(db, u, businessGrants(model));
    }
    const authorAccess = () => Access.load(db, { owner: 'u-author', scopes: ['ontology:read', 'ontology:write'] });
    const readerAccess = () => Access.load(db, { owner: 'u-reader', scopes: ['ontology:read', 'ontology:write'] });
    const scenarios = new Scenarios(db);
    const objectSets = new ObjectSets(db);

    const scn = await scenarios.create(await authorAccess(), model, {
      requestId: 'u2-scn',
      name: 'Author Shared Scenario',
      ttlSeconds: 3600,
    });
    const sharedScn = await scenarios.share(await authorAccess(), model, scn.id, scn.revision, ['u-reader']);

    // Zero rows in `objects` before linking!
    assert.equal(
      (await db.query<{ c: number }>(`SELECT count(*)::int AS c FROM ${db.schema}.objects WHERE type='OntologyScenario'`)).rows[0]!.c,
      0,
    );

    const authorGraph = new Objects(db, model, await authorAccess());
    const readerGraph = new Objects(db, model, await readerAccess());
    await authorGraph.create({ type: 'EventTrip', id: 'author-trip' }, { id: 'author-trip', title: 'Author Trip' });
    await readerGraph.create({ type: 'EventTrip', id: 'reader-trip' }, { id: 'reader-trip', title: 'Reader Trip' });

    // Reader links `reader-trip -> OntologyScenario` without `links_to_object_fkey` or cross-owner write errors!
    await readerGraph.link({
      type: 'TripScenarios',
      from: { type: 'EventTrip', id: 'reader-trip' },
      to: { type: 'OntologyScenario', id: scn.id },
    });
    assert.equal((await readerGraph.follow({ type: 'EventTrip', id: 'reader-trip' }, 'scenarios')).length, 1);

    // U4: Author saves a `dynamic` ObjectSet and a `static` ObjectSet shared with `u-reader`!
    const dynSet = await objectSets.save(await authorAccess(), model, {
      requestId: 'u4-dyn',
      name: 'Shared Dynamic Trips',
      mode: 'dynamic',
      set: { op: 'query', query: { type: 'EventTrip' } },
      readers: ['u-reader'],
    });
    const staticSet = await objectSets.save(await authorAccess(), model, {
      requestId: 'u4-static',
      name: 'Shared Static Trips',
      mode: 'static',
      set: { op: 'query', query: { type: 'EventTrip' } },
      readers: ['u-reader'],
    });
    const readerDynEval = await objectSets.evaluate(await readerAccess(), model, {
      set: { op: 'saved', id: dynSet.id },
      limit: 10,
    });
    assert.deepEqual(readerDynEval.items.map(i => i.ref.id), ['reader-trip'], 'dynamic saved ObjectSet evaluates over reader own scopes');
    const readerStaticEval = await objectSets.evaluate(await readerAccess(), model, {
      set: { op: 'saved', id: staticSet.id },
      limit: 10,
    });
    assert.deepEqual(readerStaticEval.items, [], 'static saved ObjectSet never leaks author private refs or collides with reader private IDs');

    // Revoking `readers` hides `reader-trip -> OntologyScenario` immediately!
    await scenarios.share(await authorAccess(), model, scn.id, sharedScn.revision, []);
    assert.equal((await readerGraph.follow({ type: 'EventTrip', id: 'reader-trip' }, 'scenarios')).length, 0);

    // Expiry + `Scenarios.cleanup()` removes lazy `OntologyScenario` anchor rows and cascades links cleanly!
    await db.query(`UPDATE ${db.schema}.scenarios SET expires_at = now() - interval '1 minute' WHERE id = $1`, [scn.id]);
    await scenarios.cleanup();
    assert.equal(
      (await db.query<{ c: number }>(`SELECT count(*)::int AS c FROM ${db.schema}.objects WHERE type='OntologyScenario'`)).rows[0]!.c,
      0,
    );
    assert.equal(
      (await db.query<{ c: number }>(`SELECT count(*)::int AS c FROM ${db.schema}.links WHERE to_type='OntologyScenario'`)).rows[0]!.c,
      0,
    );
  } finally {
    await db.query(`DROP SCHEMA IF EXISTS ${db.schema} CASCADE`).catch(() => {});
    await db.close();
  }
});

test('Regression (PR #343 Finding 6): followObjects, readLinks, query(from), and ObjectSets traverse honor stored from_scope/to_scope across duplicate org IDs', async () => {
  const f = await createSharedFixture();
  try {
    const adminA = await f.grantUser('org-a-admin');
    const adminZ = await f.grantUser('org-z-admin');
    const alice = await f.grantUser('dup-alice');

    await f.organizations.create(await adminA.loadAccess(), { id: 'org-a', displayName: 'Org A' });
    await f.organizations.create(await adminZ.loadAccess(), { id: 'org-z', displayName: 'Org Z' });
    // Initially alice only belongs to org-z.
    await f.organizations.setMember(await adminZ.loadAccess(), {
      organizationId: 'org-z',
      memberOwner: 'dup-alice',
      role: 'editor',
    });

    // Both org-a and org-z create a Place with the SAME ID (`place-shared-id`), with different names/cities.
    await new Objects(f.db, f.model, (await adminA.loadAccess()).forOrganization('org-a')).create(
      { type: 'Place', id: 'place-shared-id' },
      { id: 'place-shared-id', name: 'Org A Place', city: 'Osaka', rating: 3 },
    );
    await new Objects(f.db, f.model, (await adminZ.loadAccess()).forOrganization('org-z')).create(
      { type: 'Place', id: 'place-shared-id' },
      { id: 'place-shared-id', name: 'Org Z Place', city: 'Tokyo', rating: 5 },
    );

    // Alice creates a private EventTrip and links it to org-z's Place (`to_scope = 'org:org-z'`).
    const aliceInitialGraph = new Objects(f.db, f.model, await alice.loadAccess());
    await aliceInitialGraph.create(
      { type: 'EventTrip', id: 'trip-z' },
      { id: 'trip-z', title: 'Trip to Org Z', budget: 500 },
    );
    await aliceInitialGraph.link({
      type: 'TripPlaces',
      from: { type: 'EventTrip', id: 'trip-z' },
      to: { type: 'Place', id: 'place-shared-id' },
    });

    // Now alice ALSO joins org-a (`org:org-a` sorts BEFORE `org:org-z` in readableScopes!).
    await f.organizations.setMember(await adminA.loadAccess(), {
      organizationId: 'org-a',
      memberOwner: 'dup-alice',
      role: 'viewer',
    });

    const aliceAfterAccess = await alice.loadAccess();
    assert.deepEqual(
      aliceAfterAccess.readableScopes,
      ['dup-alice', 'org:org-a', 'org:org-z', 'shared:public'],
      'org:org-a must precede org:org-z in scope priority to exercise shadowing',
    );
    const aliceGraph = new Objects(f.db, f.model, aliceAfterAccess);

    // 1. Objects.follow() must still return Org Z Place, NOT Org A Place!
    const followed = await aliceGraph.follow({ type: 'EventTrip', id: 'trip-z' }, 'places');
    assert.equal(followed.length, 1);
    assert.equal(followed[0]!.properties.name, 'Org Z Place');
    assert.equal(followed[0]!.properties.city, 'Tokyo');

    // 2. Objects.readLinks() must return Org Z Place!
    const links = await aliceGraph.readLinks({ type: 'EventTrip', id: 'trip-z' }, 'places');
    assert.equal(links.length, 1);
    assert.equal(links[0]!.target.properties.name, 'Org Z Place');

    // 3. Objects.query({ from }) must return Org Z Place!
    const queried = await aliceGraph.query(
      querySchema.parse({
        type: 'Place',
        from: { object: { type: 'EventTrip', id: 'trip-z' }, link: 'places' },
      }),
    );
    assert.equal(queried.items.length, 1);
    assert.equal(queried.items[0]!.properties.name, 'Org Z Place');

    // 4. ObjectSets traverse must return Org Z Place!
    const evaluated = await f.objectSets.evaluate(aliceAfterAccess, f.model, {
      set: {
        op: 'traverse',
        set: { op: 'query', query: { type: 'EventTrip', where: { id: 'trip-z' } } },
        path: [{ link: 'places' }],
      },
      limit: 10,
    });
    assert.equal(evaluated.items.length, 1);
    assert.equal(evaluated.items[0]!.properties.name, 'Org Z Place');

    // 5. Inside an open Scenario, following the link must ALSO still return Org Z Place!
    const scn = await f.scenarios.create(aliceAfterAccess, f.model, {
      requestId: 'dup-org-scn',
      name: 'Duplicate Org Scope Scenario',
    });
    const scnView = await f.scenarios.view(aliceAfterAccess, f.model, scn.id);
    const scnFollowed = await new Objects(f.db, scnView, aliceAfterAccess).follow(
      { type: 'EventTrip', id: 'trip-z' },
      'places',
    );
    assert.equal(scnFollowed.length, 1);
    assert.equal(scnFollowed[0]!.properties.name, 'Org Z Place');
  } finally {
    await f.close();
  }
});
