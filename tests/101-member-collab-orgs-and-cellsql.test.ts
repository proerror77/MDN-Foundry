import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import test from 'node:test';
import { InvalidInput, NotFound, PermissionDenied, type Principal } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import {
  Access,
  DEFAULT_MEMBER_COLLAB_ORG_PREFIXES,
  businessGrants,
  isMemberCollaborationOrganizationId,
  memberCollaborationOrgPrefixes,
  registerMemberCollaborationOrgPrefix,
  setGrants,
  syncAccountGrants,
  unregisterMemberCollaborationOrgPrefix,
} from '../packages/runtime/access.js';
import { Accounts, accountActionsGroup, accountTaskScopes, emailDigest } from '../packages/runtime/accounts.js';
import { Actions } from '../packages/runtime/actions.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import type { VersionedFunction } from '../packages/runtime/functions.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import {
  Organizations,
  parseMemberCollaborationOrgPrefixes,
} from '../packages/runtime/organizations.js';
import { assertOwnerIsolation, installOwnerIsolation } from '../packages/runtime/owner-isolation.js';
import { SemanticSearch, initializeSemantic } from '../packages/runtime/semantic.js';
import { fixture } from './platform-fixture.js';

const embedQuestionFunction: VersionedFunction = {
  definition: {
    apiName: 'EmbedQuestion',
    description: 'Deterministic synthetic embedding for BuyerQuestion semantic status test',
    version: 'v1',
    parameters: {
      type: 'object',
      required: ['text'],
      additionalProperties: false,
      properties: { text: { type: 'string' } },
    },
    returns: { type: 'array', items: { type: 'number' }, minItems: 3, maxItems: 3 },
  },
  implementationId: 'embed-question-v1',
  handler: async (raw) => {
    const text = String((raw as { text?: string })?.text ?? '');
    const score = text.toLowerCase().includes('pricing') ? 1 : 0.25;
    return [score, 1 - score, 0.5];
  },
};

const collabDoc: OntologyDocument = {
  id: 'Eigos',
  version: '1',
  objectTypes: [
    {
      apiName: 'SecretRecord',
      displayName: 'Secret Record',
      description: 'Operator marking/group-protected record',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
        allowedGroup: { description: 'Allowed Group', schema: { type: 'string' }, required: false },
        marks: { description: 'Markings', schema: { type: 'array', items: { type: 'string' } }, required: false },
      },
      interfaces: {},
    },
    {
      apiName: 'CollabProposal',
      displayName: 'Collaboration Proposal',
      description: 'Organization-scoped collaborative object with per-author private rationale',
      scope: 'organization',
      primaryKey: 'id',
      titleProperty: 'title',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        title: { description: 'Title', schema: { type: 'string' }, required: true },
        authorOwner: { description: 'Author Owner', schema: { type: 'string' }, required: true },
        privateRationale: { description: 'Author-only rationale', schema: { type: 'string' }, required: false },
      },
      interfaces: {},
    },
    {
      apiName: 'PrivateNote',
      displayName: 'Private Note',
      description: 'Strictly owner-isolated personal note',
      scope: 'owner',
      primaryKey: 'id',
      titleProperty: 'summary',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        summary: { description: 'Summary', schema: { type: 'string' }, required: true },
      },
      interfaces: {},
    },
    {
      apiName: 'BuyerQuestion',
      displayName: 'Buyer Question',
      description: 'Row-policy-protected object whose policy may omit properties map',
      primaryKey: 'id',
      titleProperty: 'questionText',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        questionText: { description: 'Question Text', schema: { type: 'string' }, required: true },
        visibility: { description: 'Visibility', schema: { type: 'string' }, required: true },
        marks: { description: 'Markings', schema: { type: 'array', items: { type: 'string' } }, required: false },
      },
      interfaces: {},
    },
  ],
  interfaceTypes: [],
  linkTypes: [
    {
      apiName: 'PrivateNoteProposals',
      description: 'One-way link from private note to shared collaboration proposal',
      from: { type: 'PrivateNote', name: 'proposals', cardinality: 'many' },
      to: { type: 'CollabProposal', name: 'privateNotes', cardinality: 'many' },
    },
  ],
  actionTypes: [
    {
      apiName: 'SubmitProposal',
      description: 'Create an organization-scoped collaboration proposal',
      parameters: {
        type: 'object',
        required: ['id', 'title', 'authorOwner'],
        additionalProperties: false,
        properties: {
          id: { type: 'string' },
          title: { type: 'string' },
          authorOwner: { type: 'string' },
          privateRationale: { type: 'string' },
        },
      },
      objectParameters: {},
      submissionCriteria: [],
      rules: [
        {
          op: 'createObject',
          object: { type: 'CollabProposal', id: { parameter: 'id' } },
          properties: {
            id: { parameter: 'id' },
            title: { parameter: 'title' },
            authorOwner: { parameter: 'authorOwner' },
            privateRationale: { parameter: 'privateRationale' },
          },
        },
      ],
      result: { type: 'CollabProposal', id: { parameter: 'id' } },
    },
  ],
  functionTypes: [embedQuestionFunction.definition],
  dataSources: [],
};

function collabRuntime(db: Database) {
  return assembleRuntime(db, [], new Map(), new Map(), { functions: [embedQuestionFunction] });
}

test('1. Member collaboration org prefix allowlist validation and isolation invariants', () => {
  assert.deepEqual(DEFAULT_MEMBER_COLLAB_ORG_PREFIXES, ['coord_', 'pair_', 'trip_']);
  assert.equal(isMemberCollaborationOrganizationId('coord_dinner1'), true);
  assert.equal(isMemberCollaborationOrganizationId('pair_a1b2c3'), true);
  assert.equal(isMemberCollaborationOrganizationId('trip_kyoto-2026'), true);

  // Ordinary operator orgs and edge cases must never match.
  for (const denied of [
    'acme',
    'acme-corp',
    'monday',
    'ops',
    'company-ops',
    'internal',
    'coordinator',
    'coord_',
    'pair_',
    'trip_',
    'org:coord_dinner1',
    'ops_internal',
  ]) {
    assert.equal(isMemberCollaborationOrganizationId(denied), false, `Expected ${denied} to be excluded`);
  }

  // Invalid prefix inputs must fail closed.
  assert.deepEqual(parseMemberCollaborationOrgPrefixes(''), []);
  assert.throws(() => parseMemberCollaborationOrgPrefixes(','), InvalidInput);
  assert.throws(() => registerMemberCollaborationOrgPrefix(''), InvalidInput);
  for (const invalid of ['*', 'a_', 'ops', 'BAD_', 'coord-']) {
    assert.throws(() => parseMemberCollaborationOrgPrefixes(invalid), InvalidInput);
    assert.throws(() => registerMemberCollaborationOrgPrefix(invalid), InvalidInput);
  }
  // Even direct unsafe prefix arguments are rejected defensively.
  assert.equal(isMemberCollaborationOrganizationId('ops123', ['', 'a_', 'ops']), false);

  // Empty explicit env override fails closed (disables all member collab orgs).
  assert.deepEqual(memberCollaborationOrgPrefixes({ FOUNDRY_MEMBER_COLLAB_ORG_PREFIXES: '' }), []);
  assert.deepEqual(
    memberCollaborationOrgPrefixes({ FOUNDRY_MEMBER_COLLAB_ORG_PREFIXES: 'coord_,group_' }),
    ['coord_', 'group_'],
  );

  registerMemberCollaborationOrgPrefix('circle_');
  try {
    assert.equal(isMemberCollaborationOrganizationId('circle_family1'), true);
  } finally {
    unregisterMemberCollaborationOrgPrefix('circle_');
  }
  assert.equal(isMemberCollaborationOrganizationId('circle_family1'), false);
});

test('2. Dual-role operator under memberAccess retains collab orgs with PSP while stripping operator orgs and clearances', async () => {
  const f = await fixture();
  try {
    const runtime = collabRuntime(f.db);
    const actions = new Actions(f.db, runtime.functions);
    const organizations = new Organizations(f.db);

    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const eigosModel = await new Metadata(f.db, 'Eigos').publish(collabDoc, runtime, f.publisher);

    const dualOwner = 'dual-role-alice';
    const peerCarol = 'peer-carol';

    // Dual-role operator grants, operator clearances (marking + group), and operator + collab org memberships.
    await setGrants(f.db, dualOwner, [
      ...businessGrants(eigosModel),
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
       VALUES ($1, 'marking', 'TOP_SECRET'), ($1, 'group', 'ops-admin')
       ON CONFLICT DO NOTHING`,
      [dualOwner],
    );

    const opPrincipal: Principal = {
      owner: dualOwner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    const opAccess = await Access.load(f.db, opPrincipal, undefined, ['Eigos']);

    await organizations.create(opAccess, { id: 'acme', displayName: 'Acme Operator Org' });
    await organizations.create(opAccess, { id: 'monday', displayName: 'Monday Operator Org' });
    await organizations.create(opAccess, {
      id: 'coord_dinner1',
      displayName: 'Friday Dinner Coordination',
      members: [{ memberOwner: peerCarol, role: 'editor' }],
    });
    await organizations.create(opAccess, { id: 'pair_ab12', displayName: 'Pair Channel' });
    await organizations.create(opAccess, { id: 'trip_tokyo', displayName: 'Tokyo Trip' });

    // OSP on SecretRecord (operator-only marking & group) and PSP on CollabProposal (author-only privateRationale).
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
       VALUES
         ('Eigos', 'SecretRecord', $1::jsonb),
         ('Eigos', 'CollabProposal', $2::jsonb)
       ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy`,
      [
        JSON.stringify({
          markingsProperty: 'marks',
          read: { all: [{ op: 'member', property: 'allowedGroup' }], any: [] },
          properties: {},
        }),
        JSON.stringify({
          properties: {
            privateRationale: { all: [{ op: 'subject', property: 'authorOwner' }], any: [] },
          },
        }),
      ],
    );

    // Provision & approve consumer accounts + consumer object/action grants on Eigos.
    const accounts = new Accounts(f.db, 'open');
    assert.equal(typeof (await accounts.provision(dualOwner, emailDigest('alice@example.test'))), 'object');
    assert.equal(await accounts.approve(dualOwner), true);
    assert.equal(typeof (await accounts.provision(peerCarol, emailDigest('carol@example.test'))), 'object');
    assert.equal(await accounts.approve(peerCarol), true);
    await syncAccountGrants(f.db, eigosModel);
    await setGrants(f.db, 'group:' + accountActionsGroup, [
      { resource: 'Eigos/object/SecretRecord', permission: 'view_objects' },
      { resource: 'Eigos/object/CollabProposal', permission: 'view_objects' },
      { resource: 'Eigos/object/PrivateNote', permission: 'view_objects' },
      { resource: 'Eigos/action/SubmitProposal', permission: 'apply_action' },
    ]);

    // Seed operator-classified row + operator org (`acme`) row using operator token.
    await opAccess.refresh();
    await new Objects(f.db, eigosModel, opAccess).create(
      { type: 'SecretRecord', id: 'sec-1' },
      { id: 'sec-1', name: 'Operator Secret', allowedGroup: 'ops-admin', marks: ['TOP_SECRET'] },
    );
    await actions.apply(
      opAccess.forOrganization('acme'),
      eigosModel,
      'SubmitProposal',
      { id: 'acme-prop-1', title: 'Acme Internal Roadmap', authorOwner: dualOwner, privateRationale: 'Operator only' },
      'op-acme-1',
    );

    // Operator token retains operator orgs, collab orgs, and clearances.
    assert.equal(opAccess.organizationRole('acme'), 'admin');
    assert.equal(opAccess.organizationRole('coord_dinner1'), 'admin');
    assert.doesNotThrow(() => opAccess.requireDataClassification({ sensitivity: 'INTERNAL', compartments: ['TOP_SECRET'] }));

    // Consumer memberAccess token for the SAME owner:
    const aliceMemberPrincipal: Principal = {
      owner: dualOwner,
      scopes: [...accountTaskScopes],
      memberAccess: true,
    };
    const aliceMember = await Access.load(f.db, aliceMemberPrincipal, undefined, ['Eigos']);

    // 1) Operator orgs (`acme`, `monday`) and operator markings/groups MUST be strictly stripped.
    assert.equal(aliceMember.organizationRole('acme'), undefined);
    assert.equal(aliceMember.organizationRole('monday'), undefined);
    assert.equal(aliceMember.readableScopes.includes('org:acme'), false);
    assert.equal(aliceMember.writableScopes.includes('org:acme'), false);
    assert.equal(aliceMember.readableScopes.includes('org:monday'), false);
    assert.equal(aliceMember.writableScopes.includes('shared:public'), false);
    assert.throws(() => aliceMember.forOrganization('acme'), PermissionDenied);
    assert.throws(() => aliceMember.forOrganization('monday'), PermissionDenied);
    assert.throws(
      () => aliceMember.requireDataClassification({ sensitivity: 'INTERNAL', compartments: ['TOP_SECRET'] }),
      PermissionDenied,
    );
    const secretRule = aliceMember.rowRule(eigosModel, 'SecretRecord');
    assert.equal(secretRule.kind, 'rows');
    assert.deepEqual(secretRule.markings, []);
    assert.deepEqual(secretRule.groups, []);
    assert.equal((await new Objects(f.db, eigosModel, aliceMember).query({ type: 'SecretRecord' })).items.length, 0);

    // 2) Organizations service itself also blocks operator org leakage/mutation under memberAccess.
    const listedForMember = await organizations.list(aliceMember);
    assert.deepEqual(listedForMember.map(o => o.id), ['coord_dinner1', 'pair_ab12', 'trip_tokyo']);
    await assert.rejects(organizations.get(aliceMember, { organizationId: 'acme' }), PermissionDenied);
    await assert.rejects(organizations.listMembers(aliceMember, { organizationId: 'acme' }), PermissionDenied);
    await assert.rejects(
      organizations.setStatus(aliceMember, { organizationId: 'acme', status: 'suspended' }),
      PermissionDenied,
    );
    await assert.rejects(
      organizations.create(aliceMember, { id: 'acme-rogue', displayName: 'Rogue' }),
      PermissionDenied,
    );

    // 3) Collaboration orgs ARE retained and work cleanly for scope:'organization' writes via Actions.apply + reads + PSP!
    assert.deepEqual([...aliceMember.organizations.keys()].sort(), ['coord_dinner1', 'pair_ab12', 'trip_tokyo']);
    assert.equal(aliceMember.organizationRole('coord_dinner1'), 'admin');
    assert.ok(aliceMember.readableScopes.includes('org:coord_dinner1'));
    assert.ok(aliceMember.writableScopes.includes('org:coord_dinner1'));

    await actions.apply(
      aliceMember.forOrganization('coord_dinner1'),
      eigosModel,
      'SubmitProposal',
      {
        id: 'dinner-slot-1',
        title: 'Sushi Bar 19:30',
        authorOwner: dualOwner,
        privateRationale: 'Alice max budget is $90',
      },
      'member-collab-alice-1',
    );

    // Alice (memberAccess) sees coord_dinner1 proposal with her own privateRationale, and NEVER sees org:acme's proposal!
    const aliceProposals = await new Objects(f.db, eigosModel, aliceMember).query({ type: 'CollabProposal' });
    assert.deepEqual(aliceProposals.items.map(i => i.ref.id), ['dinner-slot-1']);
    assert.equal(aliceProposals.items[0]!.properties.privateRationale, 'Alice max budget is $90');
    await assert.rejects(
      new Objects(f.db, eigosModel, aliceMember).read({ type: 'CollabProposal', id: 'acme-prop-1' }),
      NotFound,
    );

    // Carol (memberAccess editor in coord_dinner1) sees Alice's shared proposal with PSP hiding privateRationale!
    const carolMember = await Access.load(
      f.db,
      { owner: peerCarol, scopes: [...accountTaskScopes], memberAccess: true },
      undefined,
      ['Eigos'],
    );
    await actions.apply(
      carolMember.forOrganization('coord_dinner1'),
      eigosModel,
      'SubmitProposal',
      {
        id: 'dinner-slot-2',
        title: 'Bistro 20:00',
        authorOwner: peerCarol,
        privateRationale: 'Carol prefers walking distance',
      },
      'member-collab-carol-1',
    );
    const carolProposals = await new Objects(f.db, eigosModel, carolMember).query({ type: 'CollabProposal' });
    const carolById = new Map(carolProposals.items.map(item => [item.ref.id, item.properties]));
    assert.deepEqual([...carolById.keys()].sort(), ['dinner-slot-1', 'dinner-slot-2']);
    assert.equal(carolById.get('dinner-slot-1')!.title, 'Sushi Bar 19:30');
    assert.equal(carolById.get('dinner-slot-1')!.privateRationale, null, 'PSP must hide Alice privateRationale from Carol');
    assert.equal(carolById.get('dinner-slot-2')!.privateRationale, 'Carol prefers walking distance');

    // Alice sees Carol's proposal with Carol's privateRationale hidden by PSP!
    const aliceReadCarol = await new Objects(f.db, eigosModel, aliceMember).read({
      type: 'CollabProposal',
      id: 'dinner-slot-2',
    });
    assert.equal(aliceReadCarol.properties.title, 'Bistro 20:00');
    assert.equal(aliceReadCarol.properties.privateRationale, null, 'PSP must hide Carol privateRationale from Alice');

    // 4) Dynamic prefix registration busts AccessSnapshotCache immediately without stale entries.
    await organizations.create(opAccess, { id: 'circle_friends', displayName: 'Friends Circle' });
    await aliceMember.refresh();
    assert.equal(aliceMember.organizationRole('circle_friends'), undefined);
    registerMemberCollaborationOrgPrefix('circle_');
    try {
      await aliceMember.refresh();
      assert.equal(aliceMember.organizationRole('circle_friends'), 'admin');
    } finally {
      unregisterMemberCollaborationOrgPrefix('circle_');
    }
    await aliceMember.refresh();
    assert.equal(aliceMember.organizationRole('circle_friends'), undefined);

    // 5) Suspending a consumer account immediately revokes grants and collab org access via security_epoch!
    const scopedCarol = carolMember.forOrganization('coord_dinner1');
    await f.db.query(`UPDATE ${f.db.schema}.accounts SET status = 'suspended' WHERE owner = $1`, [peerCarol]);
    await assert.rejects(carolMember.refresh(), PermissionDenied);
    await assert.rejects(scopedCarol.refresh(), PermissionDenied);
    const suspendedCarol = await Access.load(
      f.db,
      { owner: peerCarol, scopes: [...accountTaskScopes], memberAccess: true },
      undefined,
      ['Eigos'],
    );
    assert.equal(suspendedCarol.organizations.size, 0);
    assert.throws(() => suspendedCarol.forOrganization('coord_dinner1'), PermissionDenied);
    assert.deepEqual(await organizations.list(suspendedCarol), []);
    await assert.rejects(organizations.get(suspendedCarol, { organizationId: 'coord_dinner1' }), PermissionDenied);
  } finally {
    await f.close();
  }
});

test('3. FORCE ROW LEVEL SECURITY isolates non-member Bob, cross-collab-orgs, viewers, and one-way private-to-org links', async () => {
  const f = await fixture();
  let rlsDb: Database | undefined;
  const rlsRole = 'eigos_collab_rls_' + randomUUID().replaceAll('-', '').slice(0, 12);
  try {
    const runtime = collabRuntime(f.db);
    const organizations = new Organizations(f.db);

    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const eigosModel = await new Metadata(f.db, 'Eigos').publish(collabDoc, runtime, f.publisher);

    const admin = 'collab-admin';
    const alice = 'member-alice';
    const carolViewer = 'member-carol';
    const bobOutsider = 'member-bob';
    const daveOtherOrg = 'member-dave';

    await setGrants(f.db, admin, [...businessGrants(eigosModel), { resource: 'Eigos', permission: 'manage_definition' }]);
    const adminAccess = await Access.load(f.db, {
      owner: admin,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    });
    await organizations.create(adminAccess, {
      id: 'coord_dinner1',
      displayName: 'Dinner 1',
      members: [
        { memberOwner: alice, role: 'editor' },
        { memberOwner: carolViewer, role: 'viewer' },
      ],
    });
    await organizations.create(adminAccess, {
      id: 'coord_xyz',
      displayName: 'Separate Coordination Space',
      members: [{ memberOwner: daveOtherOrg, role: 'editor' }],
    });

    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
       VALUES ('Eigos', 'CollabProposal', $1::jsonb)
       ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy`,
      [
        JSON.stringify({
          properties: {
            privateRationale: { all: [{ op: 'subject', property: 'authorOwner' }], any: [] },
          },
        }),
      ],
    );

    const accounts = new Accounts(f.db, 'open');
    for (const user of [alice, carolViewer, bobOutsider, daveOtherOrg]) {
      assert.equal(typeof (await accounts.provision(user, emailDigest(`${user}@example.test`))), 'object');
      assert.equal(await accounts.approve(user), true);
    }
    await syncAccountGrants(f.db, eigosModel);
    await setGrants(f.db, 'group:' + accountActionsGroup, [
      { resource: 'Eigos/object/CollabProposal', permission: 'view_objects' },
      { resource: 'Eigos/object/PrivateNote', permission: 'view_objects' },
      { resource: 'Eigos/action/SubmitProposal', permission: 'apply_action' },
    ]);

    // Install Owner RLS + FORCE ROW LEVEL SECURITY on core graph/action tables + non-owner NOBYPASSRLS role.
    await installOwnerIsolation(f.db);
    for (const table of ['objects', 'links', 'actions', 'action_changes', 'edit_history', 'change_commits']) {
      await f.db.query(`ALTER TABLE ${f.db.schema}.${table} FORCE ROW LEVEL SECURITY`);
    }
    await f.db.query(`
      CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
    `);
    const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    rlsUrl.username = rlsRole;
    rlsUrl.password = 'synthetic-only';
    rlsDb = new Database(rlsUrl.href, f.schema, f.db.runtimeId, undefined, true);
    await assertOwnerIsolation(rlsDb);

    const rlsRuntime = collabRuntime(rlsDb);
    const rlsActions = new Actions(rlsDb, rlsRuntime.functions);
    const loadMember = (owner: string) =>
      Access.load(rlsDb!, { owner, scopes: [...accountTaskScopes], memberAccess: true }, undefined, ['Eigos']);

    // Alice writes org:coord_dinner1 object via Actions.apply + private owner object + private->org outbound link.
    await rlsDb.withOwner(alice, async () => {
      const aliceAccess = await loadMember(alice);
      await rlsActions.apply(
        aliceAccess.forOrganization('coord_dinner1'),
        eigosModel,
        'SubmitProposal',
        { id: 'slot-1', title: 'Ramen 19:00', authorOwner: alice, privateRationale: 'Alice dietary note' },
        'rls-alice-1',
      );
      const aliceGraph = new Objects(rlsDb!, eigosModel, aliceAccess);
      await aliceGraph.create(
        { type: 'PrivateNote', id: 'alice-priv-1' },
        { id: 'alice-priv-1', summary: 'Alice confidential diary entry' },
      );
      await aliceGraph.link({
        type: 'PrivateNoteProposals',
        from: { type: 'PrivateNote', id: 'alice-priv-1' },
        to: { type: 'CollabProposal', id: 'slot-1' },
      });

      // Alice traverses both directions for her own private-to-org link.
      const fwd = await aliceGraph.follow({ type: 'PrivateNote', id: 'alice-priv-1' }, 'proposals', 'PrivateNote', 10);
      assert.deepEqual(fwd.map(o => o.ref.id), ['slot-1']);
      const rev = await aliceGraph.follow({ type: 'CollabProposal', id: 'slot-1' }, 'privateNotes', 'CollabProposal', 10);
      assert.deepEqual(rev.map(o => o.ref.id), ['alice-priv-1']);
    });

    // Dave writes into a separate collaboration org (`org:coord_xyz`).
    await rlsDb.withOwner(daveOtherOrg, async () => {
      const daveAccess = await loadMember(daveOtherOrg);
      await rlsActions.apply(
        daveAccess.forOrganization('coord_xyz'),
        eigosModel,
        'SubmitProposal',
        { id: 'xyz-slot-1', title: 'Separate Org Proposal', authorOwner: daveOtherOrg },
        'rls-dave-1',
      );
    });

    // Carol (viewer in coord_dinner1): can read slot-1 (with PSP), cannot write, and CANNOT traverse back into Alice's private object!
    await rlsDb.withOwner(carolViewer, async () => {
      const carolAccess = await loadMember(carolViewer);
      const carolGraph = new Objects(rlsDb!, eigosModel, carolAccess);
      const slot = await carolGraph.read({ type: 'CollabProposal', id: 'slot-1' });
      assert.equal(slot.properties.title, 'Ramen 19:00');
      assert.equal(slot.properties.privateRationale, null);

      // Viewer cannot write via Actions.apply or raw SQL UPDATE under FORCE RLS.
      await assert.rejects(
        rlsActions.apply(
          carolAccess.forOrganization('coord_dinner1'),
          eigosModel,
          'SubmitProposal',
          { id: 'slot-viewer-illegal', title: 'Illegal', authorOwner: carolViewer },
          'rls-carol-illegal',
        ),
        PermissionDenied,
      );
      const rawUpdate = await rlsDb!.query(
        `UPDATE ${rlsDb!.schema}.objects SET revision = revision + 1 WHERE owner = 'org:coord_dinner1' AND id = 'slot-1'`,
      );
      assert.equal(rawUpdate.rowCount, 0, 'FORCE RLS must prevent viewer from updating org:coord_dinner1 rows');

      // One-way private-to-org link invariant: Carol sees ZERO reverse links and ZERO Alice private rows!
      const carolReverse = await carolGraph.follow({ type: 'CollabProposal', id: 'slot-1' }, 'privateNotes', 'CollabProposal', 10);
      assert.deepEqual(carolReverse, [], 'Peer member must never traverse back into Alice private owner objects');
      await assert.rejects(carolGraph.read({ type: 'PrivateNote', id: 'alice-priv-1' }), NotFound);
      const rawAliceLinks = await rlsDb!.query(
        `SELECT owner FROM ${rlsDb!.schema}.links WHERE owner = $1`,
        [alice],
      );
      assert.equal(rawAliceLinks.rows.length, 0, 'FORCE RLS must hide Alice private link rows from Carol');
      const rawAliceObjects = await rlsDb!.query(
        `SELECT id FROM ${rlsDb!.schema}.objects WHERE owner = $1`,
        [alice],
      );
      assert.equal(rawAliceObjects.rows.length, 0, 'FORCE RLS must hide Alice private objects from Carol');
    });

    // Non-member Bob: zero visibility into org:coord_dinner1 under BOTH Access and PostgreSQL FORCE ROW LEVEL SECURITY!
    await rlsDb.withOwner(bobOutsider, async () => {
      const bobAccess = await loadMember(bobOutsider);
      assert.equal(bobAccess.organizations.size, 0);
      assert.throws(() => bobAccess.forOrganization('coord_dinner1'), PermissionDenied);

      const bobGraph = new Objects(rlsDb!, eigosModel, bobAccess);
      assert.deepEqual((await bobGraph.query({ type: 'CollabProposal' })).items, []);
      await assert.rejects(bobGraph.read({ type: 'CollabProposal', id: 'slot-1' }), NotFound);

      const rawObjects = await rlsDb!.query<{ owner: string; id: string }>(
        `SELECT owner, id FROM ${rlsDb!.schema}.objects WHERE owner IN ('org:coord_dinner1', 'org:coord_xyz', $1)`,
        [alice],
      );
      assert.deepEqual(rawObjects.rows, [], 'FORCE RLS must hide all coord_dinner1, coord_xyz, and Alice rows from non-member Bob');

      await assert.rejects(
        rlsDb!.query(
          `INSERT INTO ${rlsDb!.schema}.objects(owner, projection, type, id, properties)
           VALUES ('org:coord_dinner1', $1, 'CollabProposal', 'bob-injected', '{}'::jsonb)`,
          [eigosModel.projection],
        ),
        /row-level security/i,
      );
    });

    // Cross-collab-org isolation: Alice in coord_dinner1 never sees Dave's coord_xyz rows.
    await rlsDb.withOwner(alice, async () => {
      const aliceAccess = await loadMember(alice);
      const aliceGraph = new Objects(rlsDb!, eigosModel, aliceAccess);
      assert.deepEqual((await aliceGraph.query({ type: 'CollabProposal' })).items.map(i => i.ref.id), ['slot-1']);
      await assert.rejects(aliceGraph.read({ type: 'CollabProposal', id: 'xyz-slot-1' }), NotFound);
    });
  } finally {
    if (rlsDb) await rlsDb.close();
    await f.db.query(`DROP OWNED BY "${rlsRole}" CASCADE`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    await f.close();
  }
});

test('4. Access.cellSql, cell helpers, Objects, and SemanticSearch.status handle object_policies without properties map', async () => {
  const f = await fixture();
  try {
    const runtime = collabRuntime(f.db);
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const eigosModel = await new Metadata(f.db, 'Eigos').publish(collabDoc, runtime, f.publisher);

    const owner = 'semantic-policy-owner';
    await setGrants(f.db, owner, [
      ...businessGrants(eigosModel),
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);

    // Insert row-level object_policies WITHOUT a `properties` key (and omitting `any` in `read`) — exact :4780 failure shape!
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
       VALUES
         ('Eigos', 'BuyerQuestion', $1::jsonb),
         ('Eigos', 'SecretRecord', $2::jsonb)
       ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy`,
      [
        JSON.stringify({
          read: { all: [{ op: 'equals', property: 'visibility', value: 'public' }] },
        }),
        JSON.stringify({
          markingsProperty: 'marks',
          properties: null,
        }),
      ],
    );

    const access = await Access.load(
      f.db,
      { owner, scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'] },
      undefined,
      ['Eigos'],
    );

    // Direct null-safety verification on cellSql, cellVisibility, cellRule, and ownRowRule.
    const sqlValues: unknown[] = [];
    assert.equal(access.cellSql(eigosModel, 'BuyerQuestion', 'questionText', sqlValues, 'o.properties'), '(TRUE)');
    assert.deepEqual(access.cellVisibility(eigosModel, 'BuyerQuestion', 'questionText'), {
      visible: true,
      policy: undefined,
    });
    assert.deepEqual(access.cellRule(eigosModel, 'BuyerQuestion', 'questionText'), {
      visible: true,
      policy: undefined,
    });
    const rowRule = access.ownRowRule(eigosModel, 'BuyerQuestion');
    assert.equal(rowRule.kind, 'rows');
    assert.deepEqual(rowRule.policy, {
      all: [{ op: 'equals', property: 'visibility', value: 'public' }],
      any: [],
    });

    // Also verify policy with `properties: null` does not throw.
    assert.equal(access.cellSql(eigosModel, 'SecretRecord', 'name', [], 'o.properties'), '(TRUE)');
    assert.deepEqual(access.cellVisibility(eigosModel, 'SecretRecord', 'name'), {
      visible: true,
      policy: undefined,
    });

    // Seed authorized and hidden BuyerQuestion rows and verify Objects + rowsAllowed (`canReturn`) + SemanticSearch.status/search.
    const graph = new Objects(f.db, eigosModel, access);
    await graph.create(
      { type: 'BuyerQuestion', id: 'bq-1' },
      { id: 'bq-1', questionText: 'What is the enterprise pricing model?', visibility: 'public' },
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.objects(owner, projection, type, id, properties)
       VALUES ($1, $2, 'BuyerQuestion', 'bq-hidden', $3::jsonb)`,
      [
        owner,
        eigosModel.projection,
        JSON.stringify({ id: 'bq-hidden', questionText: 'Internal pricing concession?', visibility: 'internal' }),
      ],
    );

    const queried = await graph.query({ type: 'BuyerQuestion' });
    assert.deepEqual(queried.items.map(item => item.ref.id), ['bq-1']);
    assert.equal(await access.canReturn(access.dataRequirements()), true);

    await initializeSemantic(f.db);
    const semantic = new SemanticSearch(f.db, runtime.functions);
    await semantic.configure(access, eigosModel, {
      name: 'BuyerQuestionIndex',
      type: 'BuyerQuestion',
      property: 'questionText',
      embeddingFunction: 'EmbedQuestion',
      dimensions: 3,
    });
    const indexed = await semantic.index(access, eigosModel, {
      name: 'BuyerQuestionIndex',
      objects: [{ type: 'BuyerQuestion', id: 'bq-1' }],
    });
    assert.equal(indexed.indexed, 1);

    const status = await semantic.status(access, eigosModel, 'BuyerQuestionIndex');
    assert.equal(status.name, 'BuyerQuestionIndex');
    assert.equal(status.currentAuthorizedObjects, 1);

    const searchRes = await semantic.search(access, eigosModel, {
      name: 'BuyerQuestionIndex',
      text: 'pricing details',
      limit: 5,
    });
    assert.deepEqual(searchRes.items.map(item => item.object.ref.id), ['bq-1']);
  } finally {
    await f.close();
  }
});
