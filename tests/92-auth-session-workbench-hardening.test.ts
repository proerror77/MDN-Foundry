import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import express from 'express';
import { readConfig } from '../packages/core/config.js';
import { InvalidInput, PermissionDenied, type Principal } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants, syncAccountGrants } from '../packages/runtime/access.js';
import { Accounts, accountTaskScopes, emailDigest, hasBetaReadAccess } from '../packages/runtime/accounts.js';
import { Database } from '../packages/runtime/database.js';
import { Metadata } from '../packages/runtime/metadata.js';
import { Objects } from '../packages/runtime/objects.js';
import {
  assertOwnerIsolation,
  installOwnerIsolation,
  registerStrictPrivateTable,
  unregisterStrictPrivateTable,
} from '../packages/runtime/owner-isolation.js';
import { createHostApp } from '../apps/gateway/host.js';
import { mountOntologyWorkbench } from '../apps/gateway/ontology-workbench.js';
import { fixture, platformRuntime } from './platform-fixture.js';

test('0. Database.syncCommitListener() coalesces staggered concurrent callers without overlapping queries on single pg.Client (no-docker)', async () => {
  const db = new Database('postgres://127.0.0.1:5432/unused', 'eigos_test');
  try {
    const events: string[] = [];
    let inFlightQueries = 0;
    let maxConcurrentQueries = 0;
    let releaseFirstQuery!: () => void;
    const fakeStream = {
      ref: () => { events.push('ref'); },
      unref: () => { events.push('unref'); },
    };
    const firstQueryStarted = new Promise<void>(resolve => {
      const fakeClient = {
        connection: { stream: fakeStream },
        end: async () => {},
        query: async (sql: string) => {
          inFlightQueries++;
          maxConcurrentQueries = Math.max(maxConcurrentQueries, inFlightQueries);
          events.push(`query:${sql}`);
          try {
            if (events.filter(e => e.startsWith('query:')).length === 1) {
              resolve();
              await new Promise<void>(r => { releaseFirstQuery = r; });
            } else {
              await Promise.resolve();
            }
            return { rows: [{ '?column?': 1 }] };
          } finally {
            inFlightQueries--;
          }
        },
      };
      const internal = db as unknown as {
        commitListener: unknown;
        commitListenerReady: boolean;
      };
      internal.commitListener = fakeClient;
      internal.commitListenerReady = true;
    });

    const internal = db as unknown as { syncCommitListener(): Promise<boolean> };
    const p1 = internal.syncCommitListener();
    await firstQueryStarted;
    // Callers arriving across distinct microtasks while p1's SELECT 1 is in-flight
    const p2 = internal.syncCommitListener();
    await Promise.resolve();
    const p3 = internal.syncCommitListener();
    await Promise.resolve();
    const p4 = internal.syncCommitListener();
    releaseFirstQuery();
    const results = await Promise.all([p1, p2, p3, p4]);
    assert.deepEqual(results, [true, true, true, true]);
    assert.equal(maxConcurrentQueries, 1, 'single commitListener pg.Client must never execute overlapping queries');
    assert.deepEqual(events, ['ref', 'query:SELECT 1', 'unref', 'ref', 'query:SELECT 1', 'unref']);
  } finally {
    await db.close();
  }
});

test('1. Database.syncCommitListener() refs listener socket during SELECT 1 and unrefs afterward (success and error)', async () => {
  const f = await fixture();
  try {
    const events: string[] = [];
    let shouldFail = false;
    const fakeStream = {
      ref: () => { events.push('ref'); },
      unref: () => { events.push('unref'); },
    };
    const fakeClient = {
      connection: { stream: fakeStream },
      query: async (sql: string) => {
        events.push(`query:${sql}`);
        if (shouldFail) throw new Error('simulated listener socket drop');
        return { rows: [{ '?column?': 1 }] };
      },
    };

    const internal = f.db as unknown as {
      commitListener: unknown;
      commitListenerReady: boolean;
      syncCommitListener(): Promise<boolean>;
    };

    // Success path: ref -> query -> unref, listener stays ready.
    internal.commitListener = fakeClient;
    internal.commitListenerReady = true;
    const ok = await internal.syncCommitListener();
    assert.equal(ok, true);
    assert.deepEqual(events, ['ref', 'query:SELECT 1', 'unref']);
    assert.equal(internal.commitListener, fakeClient);
    assert.equal(internal.commitListenerReady, true);

    // Error path: ref -> query -> unref even when query rejects, and listener is dropped.
    events.length = 0;
    shouldFail = true;
    const failed = await internal.syncCommitListener();
    assert.equal(failed, false);
    assert.deepEqual(events, ['ref', 'query:SELECT 1', 'unref']);
    assert.equal(internal.commitListener, undefined);
    assert.equal(internal.commitListenerReady, false);

    // End-to-end live PostgreSQL watermark sync with real commit listener still works cleanly.
    const wm1 = await f.db.getCommitWatermarks(['scope-a']);
    assert.equal(wm1['scope-a'], 0);
    const wm2 = await f.db.getCommitWatermarks(['scope-a']);
    assert.equal(wm2['scope-a'], 0);
  } finally {
    await f.close();
  }
});

test('2. Accounts: member_sessions.subject, atomic approved_at, operator/open provisioning, and issueAgentToken revocation decoupling', async () => {
  const f = await fixture();
  try {
    // 2a. member_sessions persists optional subject cleanly and remains backward-compatible when omitted.
    const inviteAccounts = new Accounts(f.db, 'invite');
    const tokWithSub = await inviteAccounts.startSession('owner-sub', 'sub@example.test', '', 'auth0|subject-123');
    const sessWithSub = await inviteAccounts.session(tokWithSub);
    assert.deepEqual(sessWithSub, {
      owner: 'owner-sub',
      email_hash: emailDigest('sub@example.test'),
      subject: 'auth0|subject-123',
    });

    const tokNoSub = await inviteAccounts.startSession('owner-nosub', 'nosub@example.test', '');
    const sessNoSub = await inviteAccounts.session(tokNoSub);
    assert.deepEqual(sessNoSub, {
      owner: 'owner-nosub',
      email_hash: emailDigest('nosub@example.test'),
    });
    assert.equal(sessNoSub?.subject, undefined);

    // 2b. approveApplication sets approved_at atomically so waitlist-approved accounts connect immediately.
    const waitlistOwner = 'waitlist-approved-owner';
    const waitlistEmail = 'waitlist@example.test';
    const waitlistSession = { owner: waitlistOwner, email_hash: emailDigest(waitlistEmail) };
    assert.equal(await inviteAccounts.apply(waitlistSession, waitlistEmail, 'Testing MCP'), true);
    assert.equal(await inviteAccounts.approveApplication(waitlistOwner, waitlistEmail), true);
    const approvedAcc = await inviteAccounts.account(waitlistOwner);
    assert.ok(approvedAcc?.approved_at, 'approveApplication must atomically set approved_at');
    assert.equal(await hasBetaReadAccess(f.db, waitlistOwner, 'invite'), true);
    assert.deepEqual(
      await inviteAccounts.authorize(
        {
          owner: waitlistOwner,
          clientId: 'pa-client',
          memberAudience: true,
          issuedAt: Math.floor(Date.now() / 1000) + 1,
          scopes: [...accountTaskScopes],
        },
        'pa-client',
        [],
      ),
      { kind: 'account' },
    );

    // 2c. activate() via invite code also sets approved_at atomically.
    const invitedOwner = 'invited-code-owner';
    const invitedEmail = 'invited@example.test';
    const invitedSession = { owner: invitedOwner, email_hash: emailDigest(invitedEmail) };
    assert.equal(await inviteAccounts.apply(invitedSession, invitedEmail, 'Invited access'), true);
    const code = await inviteAccounts.invite(invitedEmail, 24);
    assert.equal(await inviteAccounts.activate(invitedSession, code), 'activated');
    const activatedAcc = await inviteAccounts.account(invitedOwner);
    assert.ok(activatedAcc?.approved_at, 'activate must atomically set approved_at');
    assert.equal(await hasBetaReadAccess(f.db, invitedOwner, 'invite'), true);

    // 2d. Closed mode refuses non-operators but still allows admitted operators to provision.
    const closedAccounts = new Accounts(f.db, 'closed');
    assert.equal(await closedAccounts.provision('non-op-closed'), 'signup_closed');
    const closedOp = 'admitted-operator-closed';
    await setGrants(f.db, closedOp, [{ resource: 'Eigos', permission: 'manage_definition' }]);
    const opProvisioned = await closedAccounts.provision(closedOp, emailDigest('op@example.test'));
    assert.equal(typeof opProvisioned, 'object');
    assert.equal((opProvisioned as { owner: string }).owner, closedOp);

    // 2e. Open mode direct MCP authorize auto-provisions and approves immediately (even if iat is slightly before now).
    const openAccounts = new Accounts(f.db, 'open');
    const directOpenOwner = 'open-direct-mcp-owner';
    const issuedTwoSecondsAgo = Math.floor(Date.now() / 1000) - 2;
    assert.deepEqual(
      await openAccounts.authorize(
        {
          owner: directOpenOwner,
          clientId: 'pa-client',
          memberAudience: true,
          issuedAt: issuedTwoSecondsAgo,
          scopes: [...accountTaskScopes],
        },
        'pa-client',
        [],
      ),
      { kind: 'account' },
    );
    const directOpenAcc = await openAccounts.account(directOpenOwner);
    assert.ok(directOpenAcc?.approved_at, 'open-mode direct authorize must set approved_at');

    // Direct provision() without options still preserves unapproved state until explicit approve().
    const portalOpenOwner = 'open-portal-owner';
    const portalAcc = await openAccounts.provision(portalOpenOwner, emailDigest('portal@example.test'));
    assert.equal(typeof portalAcc, 'object');
    assert.equal((portalAcc as { approved_at: Date | null }).approved_at, null);
    assert.equal(await hasBetaReadAccess(f.db, portalOpenOwner, 'open'), false);

    // 2f. issueAgentToken does NOT silently clear OAuth revoked_at; revoked accounts must explicitly re-approve.
    await openAccounts.approve(portalOpenOwner);
    const token1 = await openAccounts.issueAgentToken(portalOpenOwner);
    assert.ok(token1?.startsWith('eigos_agent_'));
    const beforeRotate = await openAccounts.account(portalOpenOwner);
    const token2 = await openAccounts.issueAgentToken(portalOpenOwner);
    assert.ok(token2?.startsWith('eigos_agent_'));
    assert.notEqual(token2, token1);
    const afterRotate = await openAccounts.account(portalOpenOwner);
    assert.equal(afterRotate?.approved_at?.getTime(), beforeRotate?.approved_at?.getTime());

    await openAccounts.revoke(portalOpenOwner);
    const revokedAcc = await openAccounts.account(portalOpenOwner);
    assert.ok(revokedAcc?.revoked_at, 'revoke must stamp revoked_at');
    assert.equal(revokedAcc?.has_agent_token, false);

    // Issuing a static agent token while revoked must fail and must NOT clear revoked_at or resurrect OAuth!
    const deniedToken = await openAccounts.issueAgentToken(portalOpenOwner);
    assert.equal(deniedToken, undefined);
    const stillRevoked = await openAccounts.account(portalOpenOwner);
    assert.ok(stillRevoked?.revoked_at, 'issueAgentToken must not clear OAuth revoked_at');
    assert.equal(stillRevoked?.has_agent_token, false);
    assert.deepEqual(
      await openAccounts.authorize(
        {
          owner: portalOpenOwner,
          clientId: 'pa-client',
          memberAudience: true,
          issuedAt: Math.floor(Date.now() / 1000) + 10,
          scopes: [...accountTaskScopes],
        },
        'pa-client',
        [],
      ),
      { kind: 'denied', reason: 'client_not_authorized' },
    );

    // Explicit re-approval allows both new OAuth tokens and new agent tokens again.
    assert.equal(await openAccounts.approve(portalOpenOwner), true);
    const token3 = await openAccounts.issueAgentToken(portalOpenOwner);
    assert.ok(token3?.startsWith('eigos_agent_'));
    assert.deepEqual(
      await openAccounts.authorize(
        {
          owner: portalOpenOwner,
          clientId: 'pa-client',
          memberAudience: true,
          issuedAt: Math.floor(Date.now() / 1000) + 10,
          scopes: [...accountTaskScopes],
        },
        'pa-client',
        [],
      ),
      { kind: 'account' },
    );
  } finally {
    await f.close();
  }
});

test('3. Workbench login endpoints enforce per-IP rate limiting and per-IP pending cap so one abusive IP cannot lock out others', async (t) => {
  let deviceCounter = 0;
  let upstreamStartCalls = 0;
  const oauthServer = http.createServer((req, res) => {
    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      const addr = oauthServer.address() as AddressInfo;
      const issuerBase = `http://127.0.0.1:${addr.port}`;
      if (req.url === '/oauth/device/code' && req.method === 'POST') {
        upstreamStartCalls++;
        const n = ++deviceCounter;
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify({
          device_code: `dev-code-${n}`,
          user_code: `USER-${n}`,
          verification_uri_complete: `${issuerBase}/activate?user_code=USER-${n}`,
          expires_in: 600,
          interval: 5,
        }));
        return;
      }
      if (req.url === '/oauth/token' && req.method === 'POST') {
        res.writeHead(400, { 'content-type': 'application/json' });
        res.end(JSON.stringify({ error: 'authorization_pending' }));
        return;
      }
      res.writeHead(404).end();
    });
  });
  oauthServer.listen(0, '127.0.0.1');
  await once(oauthServer, 'listening');
  t.after(() => new Promise<void>(resolve => oauthServer.close(() => resolve())));
  const issuer = `http://127.0.0.1:${(oauthServer.address() as AddressInfo).port}/`;

  const app = express();
  app.set('trust proxy', true);
  app.use(express.json());
  const config = readConfig({
    DATABASE_URL: 'postgresql://postgres:synthetic-only@127.0.0.1:5432/postgres',
    PUBLIC_URL: 'http://127.0.0.1',
    EIGOS_AUTH_MODE: 'jwt',
    OAUTH_ISSUER: issuer,
    OAUTH_AUDIENCE: 'https://api.example.test',
    OAUTH_JWKS_URL: `${issuer}.well-known/jwks.json`,
    OAUTH_WORKBENCH_CLIENT_ID: 'workbench-client',
  });
  mountOntologyWorkbench(
    app,
    config,
    async () => ({ owner: 'op-1', clientId: 'workbench-client', scopes: ['ontology:read'] }),
    'TestOnt',
    {
      loginLimits: {
        startRateLimit: { max: 4, windowMs: 60_000 },
        pollRateLimit: { max: 3, windowMs: 60_000 },
        maxPendingPerIp: 2,
        maxPendingTotal: 10,
      },
    },
  );
  const server = app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>(resolve => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // Abusive IP sends 6 unauthenticated start requests without sending cookies back.
  const attackerIp = '203.0.113.10';
  const victimIp = '198.51.100.20';
  const attackerSessions: Array<{ id: string; cookie: string }> = [];
  for (let i = 0; i < 4; i++) {
    const res = await fetch(`${baseUrl}/workbench/login/start`, {
      method: 'POST',
      headers: { 'x-forwarded-for': attackerIp, 'content-type': 'application/json' },
      body: '{}',
    });
    assert.equal(res.status, 200, `Request ${i + 1} within startRateLimit should succeed`);
    const data = await res.json() as { id: string };
    const setCookie = res.headers.get('set-cookie') ?? '';
    const match = /eigos_login=([^;]+)/.exec(setCookie);
    assert.ok(match);
    attackerSessions.push({ id: data.id, cookie: `eigos_login=${match[1]}` });
  }
  assert.equal(upstreamStartCalls, 4);

  // 5th & 6th requests from abusive IP hit 429 with Retry-After and do NOT call upstream Auth0.
  for (let i = 0; i < 2; i++) {
    const res = await fetch(`${baseUrl}/workbench/login/start`, {
      method: 'POST',
      headers: { 'x-forwarded-for': attackerIp, 'content-type': 'application/json' },
      body: '{}',
    });
    assert.equal(res.status, 429);
    assert.ok(Number(res.headers.get('retry-after')) >= 1);
  }
  assert.equal(upstreamStartCalls, 4, 'Rate-limited requests must not hit upstream device-code endpoint');

  // Per-IP cap evicted oldest attacker sessions (maxPendingPerIp = 2), so session[0] is evicted (403) while session[3] is still active (202).
  const evictedPoll = await fetch(`${baseUrl}/workbench/login/poll`, {
    method: 'POST',
    headers: { 'x-forwarded-for': attackerIp, 'content-type': 'application/json', cookie: attackerSessions[0]!.cookie },
    body: JSON.stringify({ id: attackerSessions[0]!.id }),
  });
  assert.equal(evictedPoll.status, 403, 'Oldest session beyond maxPendingPerIp must be evicted');

  const latestPoll = await fetch(`${baseUrl}/workbench/login/poll`, {
    method: 'POST',
    headers: { 'x-forwarded-for': attackerIp, 'content-type': 'application/json', cookie: attackerSessions[3]!.cookie },
    body: JSON.stringify({ id: attackerSessions[3]!.id }),
  });
  assert.equal(latestPoll.status, 202, 'Newest session within maxPendingPerIp remains active');

  // Exhaust attacker poll rate limit (limit is 3; we already sent 2 polls).
  const poll3 = await fetch(`${baseUrl}/workbench/login/poll`, {
    method: 'POST',
    headers: { 'x-forwarded-for': attackerIp, 'content-type': 'application/json', cookie: attackerSessions[3]!.cookie },
    body: JSON.stringify({ id: attackerSessions[3]!.id }),
  });
  assert.equal(poll3.status, 202);
  const poll4 = await fetch(`${baseUrl}/workbench/login/poll`, {
    method: 'POST',
    headers: { 'x-forwarded-for': attackerIp, 'content-type': 'application/json', cookie: attackerSessions[3]!.cookie },
    body: JSON.stringify({ id: attackerSessions[3]!.id }),
  });
  assert.equal(poll4.status, 429, 'Attacker poll flood must hit 429');
  assert.ok(Number(poll4.headers.get('retry-after')) >= 1);

  // Innocent operator on a different IP can start and poll login without any impact.
  const victimStart = await fetch(`${baseUrl}/workbench/login/start`, {
    method: 'POST',
    headers: { 'x-forwarded-for': victimIp, 'content-type': 'application/json' },
    body: '{}',
  });
  assert.equal(victimStart.status, 200, 'Victim IP must not be locked out by abusive IP');
  const victimData = await victimStart.json() as { id: string };
  const victimCookieMatch = /eigos_login=([^;]+)/.exec(victimStart.headers.get('set-cookie') ?? '');
  assert.ok(victimCookieMatch);
  const victimPoll = await fetch(`${baseUrl}/workbench/login/poll`, {
    method: 'POST',
    headers: { 'x-forwarded-for': victimIp, 'content-type': 'application/json', cookie: `eigos_login=${victimCookieMatch[1]}` },
    body: JSON.stringify({ id: victimData.id }),
  });
  assert.equal(victimPoll.status, 202);
});

test('4. Access.refreshInternal() isolates memberAccess consumer tokens from operator markings, groups, and organization memberships', async () => {
  const f = await fixture();
  try {
    const eigosDoc: OntologyDocument = {
      id: 'Eigos',
      version: '1',
      objectTypes: [
        {
          apiName: 'SecretRecord',
          displayName: 'Secret Record',
          description: 'Policy-protected record',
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
      ],
      interfaceTypes: [],
      linkTypes: [],
      actionTypes: [],
      functionTypes: [],
      dataSources: [],
    };

    const opOwner = 'dual-role-operator';
    await setGrants(f.db, 'publisher', [
      { resource: 'PlatformFixture', permission: 'manage_definition' },
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.publisher.refresh();
    const eigosMeta = new Metadata(f.db, 'Eigos');
    const eigosModel = await eigosMeta.publish(eigosDoc, platformRuntime(f.db), f.publisher);

    // Grant operator full access, operator-only marking TOP_SECRET, group ops-admin, and active org membership acme-corp.
    await setGrants(f.db, opOwner, [
      ...businessGrants(eigosModel),
      { resource: 'Eigos', permission: 'manage_definition' },
    ]);
    await f.db.query(
      `INSERT INTO ${f.db.schema}.security_memberships(subject, kind, name)
       VALUES ($1, 'marking', 'TOP_SECRET'), ($1, 'group', 'ops-admin')
       ON CONFLICT DO NOTHING`,
      [opOwner],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by) VALUES ('acme-corp', 'Acme Corp', 'active', $1) ON CONFLICT DO NOTHING`,
      [opOwner],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by) VALUES ('acme-corp', $1, 'admin', $1) ON CONFLICT DO NOTHING`,
      [opOwner],
    );
    await f.db.query(
      `INSERT INTO ${f.db.schema}.object_policies(ontology, type, policy)
       VALUES ('Eigos', 'SecretRecord', $1::jsonb)
       ON CONFLICT (ontology, type) DO UPDATE SET policy = EXCLUDED.policy`,
      [JSON.stringify({
        markingsProperty: 'marks',
        read: { all: [{ op: 'member', property: 'allowedGroup' }], any: [] },
        properties: {},
      })],
    );

    // Provision & approve consumer account + consumer view grant on Eigos/object/SecretRecord.
    const accounts = new Accounts(f.db, 'invite');
    await accounts.provision(opOwner, emailDigest('dual@example.test'));
    await accounts.approve(opOwner);
    await syncAccountGrants(f.db, eigosModel);
    await setGrants(f.db, `account-actions:${opOwner}`, [
      { resource: 'Eigos/object/SecretRecord', permission: 'view_objects' },
    ]);

    // Seed a TOP_SECRET / ops-admin row as the operator.
    const operatorPrincipal: Principal = {
      owner: opOwner,
      scopes: ['ontology:read', 'ontology:write', 'tasks:read', 'tasks:write'],
    };
    const opAccess = await Access.load(f.db, operatorPrincipal, undefined, ['Eigos']);
    await new Objects(f.db, eigosModel, opAccess).create(
      { type: 'SecretRecord', id: 'sec-1' },
      { id: 'sec-1', name: 'Classified Note', allowedGroup: 'ops-admin', marks: ['TOP_SECRET'] },
    );

    // Operator token retains markings, groups, org memberships, and sees the classified row.
    assert.equal(opAccess.organizationRole('acme-corp'), 'admin');
    assert.ok(opAccess.readableScopes.includes('org:acme-corp'));
    assert.ok(opAccess.writableScopes.includes('org:acme-corp'));
    assert.doesNotThrow(() => opAccess.requireDataClassification({ sensitivity: 'INTERNAL', compartments: ['TOP_SECRET'] }));
    const opRows = await new Objects(f.db, eigosModel, opAccess).query({ type: 'SecretRecord' });
    assert.equal(opRows.items.length, 1);

    // Consumer memberAccess token for the SAME owner must NOT inherit operator markings, groups, or orgs!
    const memberPrincipal: Principal = {
      owner: opOwner,
      scopes: [...accountTaskScopes],
      memberAccess: true,
    };
    const memberAccess = await Access.load(f.db, memberPrincipal, undefined, ['Eigos']);
    assert.equal(memberAccess.organizations.size, 0);
    assert.equal(memberAccess.organizationRole('acme-corp'), undefined);
    assert.equal(memberAccess.readableScopes.includes('org:acme-corp'), false);
    assert.equal(memberAccess.writableScopes.includes('org:acme-corp'), false);
    assert.equal(memberAccess.writableScopes.includes('shared:public'), false);
    assert.throws(() => memberAccess.forOrganization('acme-corp'), PermissionDenied);
    assert.throws(
      () => memberAccess.requireDataClassification({ sensitivity: 'INTERNAL', compartments: ['TOP_SECRET'] }),
      PermissionDenied,
    );
    const rule = memberAccess.rowRule(eigosModel, 'SecretRecord');
    assert.equal(rule.kind, 'rows');
    assert.deepEqual(rule.markings, []);
    assert.deepEqual(rule.groups, []);
    const memberRows = await new Objects(f.db, eigosModel, memberAccess).query({ type: 'SecretRecord' });
    assert.equal(memberRows.items.length, 0, 'memberAccess token must not see rows gated by operator markings or groups');
  } finally {
    await f.close();
  }
});

test('5. Gateway returns 404 on unmapped /.well-known/* paths, emits HSTS only for https PUBLIC_URL, and owner-isolation supports custom strict private tables', async (t) => {
  const f = await fixture();
  let rlsDb: Database | undefined;
  const customTable = 'account_provider_credentials';
  const rlsRole = 'eigos_rls_hook_' + randomUUID().replaceAll('-', '').slice(0, 12);
  try {
    // 5a. HTTPS host: emits HSTS + returns 404 on unmapped /.well-known/* while preserving registered well-known routes.
    const httpsConfig = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      PUBLIC_URL: 'https://127.0.0.1',
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: 'dev-secret-token-for-host-tests-1234',
    });
    const installedRuntime = { ...f.capabilities, projectTaskResult: (result: unknown) => result };
    const httpsHost = createHostApp(httpsConfig, f.db, installedRuntime, f.model.document.id);
    const httpsServer = httpsHost.app.listen(0, '127.0.0.1');
    await once(httpsServer, 'listening');
    t.after(() => new Promise<void>(resolve => httpsServer.close(() => resolve())));
    const httpsBase = `http://127.0.0.1:${(httpsServer.address() as AddressInfo).port}`;

    const cardRes = await fetch(`${httpsBase}/.well-known/agent-card.json`, { headers: { host: '127.0.0.1' } });
    assert.equal(cardRes.status, 200);
    assert.equal(cardRes.headers.get('strict-transport-security'), 'max-age=31536000; includeSubDomains');

    const prmRes = await fetch(`${httpsBase}/.well-known/oauth-protected-resource`, { headers: { host: '127.0.0.1' } });
    assert.equal(prmRes.status, 200);
    assert.equal(prmRes.headers.get('strict-transport-security'), 'max-age=31536000; includeSubDomains');

    const unmappedAuthServer = await fetch(`${httpsBase}/.well-known/oauth-authorization-server`, { headers: { host: '127.0.0.1' } });
    assert.equal(unmappedAuthServer.status, 404, 'Unmapped /.well-known/oauth-authorization-server must return 404, not 401');
    assert.equal(unmappedAuthServer.headers.get('strict-transport-security'), 'max-age=31536000; includeSubDomains');

    const unmappedAgentJson = await fetch(`${httpsBase}/.well-known/agent.json`, { headers: { host: '127.0.0.1' } });
    assert.equal(unmappedAgentJson.status, 404, 'Unmapped /.well-known/agent.json must return 404, not 401');
    assert.equal(unmappedAgentJson.headers.get('strict-transport-security'), 'max-age=31536000; includeSubDomains');

    // Non-well-known authenticated endpoints still return 401 without Bearer token.
    const unauthIdentity = await fetch(`${httpsBase}/identity`, { headers: { host: '127.0.0.1' } });
    assert.equal(unauthIdentity.status, 401);
    assert.equal(unauthIdentity.headers.get('strict-transport-security'), 'max-age=31536000; includeSubDomains');

    // 5b. HTTP localhost dev host: must NOT emit HSTS, still returns 404 on unmapped /.well-known/*.
    const httpConfig = readConfig({
      DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
      PUBLIC_URL: 'http://127.0.0.1',
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: 'dev-secret-token-for-host-tests-1234',
    });
    const httpHost = createHostApp(httpConfig, f.db, installedRuntime, f.model.document.id);
    const httpServer = httpHost.app.listen(0, '127.0.0.1');
    await once(httpServer, 'listening');
    t.after(() => new Promise<void>(resolve => httpServer.close(() => resolve())));
    const httpBase = `http://127.0.0.1:${(httpServer.address() as AddressInfo).port}`;

    const httpHealth = await fetch(`${httpBase}/health`, { headers: { host: '127.0.0.1' } });
    assert.equal(httpHealth.status, 200);
    assert.equal(httpHealth.headers.get('strict-transport-security'), null, 'http:// dev host must not emit HSTS');

    const httpUnmapped = await fetch(`${httpBase}/.well-known/oauth-authorization-server`, { headers: { host: '127.0.0.1' } });
    assert.equal(httpUnmapped.status, 404);
    assert.equal(httpUnmapped.headers.get('strict-transport-security'), null);

    // 5c. owner-isolation strict private table extensibility hook (for solution-defined tables like account_provider_credentials).
    assert.throws(() => registerStrictPrivateTable('bad; DROP TABLE accounts'), InvalidInput);
    await f.db.query(`CREATE TABLE ${f.db.schema}.${customTable} (owner text NOT NULL, provider text NOT NULL, secret text NOT NULL, PRIMARY KEY(owner, provider))`);

    registerStrictPrivateTable(customTable);
    const installRes = await installOwnerIsolation(f.db);
    assert.ok(installRes.tables.includes(customTable));
    assert.ok(installRes.updatedTables.includes(customTable));

    // Create a non-owner role without BYPASSRLS to exercise real PostgreSQL RLS enforcement.
    await f.db.query(`
      CREATE ROLE "${rlsRole}" LOGIN PASSWORD 'synthetic-only' NOSUPERUSER NOBYPASSRLS;
      GRANT USAGE ON SCHEMA ${f.db.schema} TO "${rlsRole}";
      GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA ${f.db.schema} TO "${rlsRole}";
    `);
    const rlsUrl = new URL(process.env.EIGOS_TEST_DATABASE_URL!);
    rlsUrl.username = rlsRole;
    rlsUrl.password = 'synthetic-only';
    rlsDb = new Database(rlsUrl.href, f.schema, f.db.runtimeId, undefined, true);

    await assertOwnerIsolation(rlsDb);

    // Put owner-a and owner-b in the same org to prove strict private table still isolates strictly by owner.
    await f.db.query(`INSERT INTO ${f.db.schema}.organizations(id, display_name, status, created_by) VALUES ('shared-org', 'Shared Org', 'active', 'owner-a')`);
    await f.db.query(
      `INSERT INTO ${f.db.schema}.organization_members(organization_id, member_owner, role, added_by) VALUES ('shared-org', 'owner-a', 'admin', 'owner-a'), ('shared-org', 'owner-b', 'admin', 'owner-a')`,
    );

    await rlsDb.withOwner('owner-a', () =>
      rlsDb!.query(`INSERT INTO ${f.db.schema}.${customTable}(owner, provider, secret) VALUES ('owner-a', 'github', 'tok-a')`),
    );
    const aRows = await rlsDb.withOwner('owner-a', () =>
      rlsDb!.query<{ secret: string }>(`SELECT secret FROM ${f.db.schema}.${customTable}`),
    );
    assert.deepEqual(aRows.rows.map(r => r.secret), ['tok-a']);

    const bRows = await rlsDb.withOwner('owner-b', () =>
      rlsDb!.query<{ secret: string }>(`SELECT secret FROM ${f.db.schema}.${customTable}`),
    );
    assert.equal(bRows.rows.length, 0, 'Strict private table must isolate rows across same-org owners');
  } finally {
    unregisterStrictPrivateTable(customTable);
    if (rlsDb) await rlsDb.close();
    await f.db.query(`DROP OWNED BY "${rlsRole}"`).catch(() => {});
    await f.db.query(`DROP ROLE IF EXISTS "${rlsRole}"`).catch(() => {});
    await f.close();
  }
});
