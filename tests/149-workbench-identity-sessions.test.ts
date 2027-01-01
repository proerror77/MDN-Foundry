import assert from 'node:assert/strict';
import { existsSync } from 'node:fs';
import { once } from 'node:events';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { generateKeyPair, SignJWT } from 'jose';
import { chromium } from 'playwright-core';
import { jwtVerifier } from '../apps/gateway/auth.js';
import { createHostApp } from '../apps/gateway/host.js';
import {
  decodeTailscaleHeaderValue,
  isTailscaleIp,
  parseTailscaleIdentityMap,
  type WorkbenchPasskeyProviderAdapter,
} from '../apps/gateway/workbench-identity.js';
import { readConfig } from '../packages/core/config.js';
import { digest } from '../packages/core/identity.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { businessGrants, setGrants } from '../packages/runtime/access.js';
import { upgradePublicationStorage } from '../packages/runtime/upgrade.js';
import { Metadata } from '../packages/runtime/metadata.js';
import {
  deriveWorkbenchCsrfToken,
  InMemoryWorkbenchSessions,
  PgWorkbenchSessions,
  verifyWorkbenchCsrfToken,
  WORKBENCH_CSRF_HEADER,
} from '../packages/runtime/workbench-sessions.js';
import { fixture, platformRuntime } from './platform-fixture.js';
import { workbenchBrowser } from './workbench-browser.js';

const ISSUER = 'https://issuer.monday.invalid/';
const AUDIENCE = 'monday-foundry-local';
const TENANT = 'monday-local';
const OPERATOR_EMAIL = 'alice@example.com';
const OPERATOR_OWNER = digest([ISSUER, TENANT, 'operator']);

const SIMPLE_ONTOLOGY: OntologyDocument = {
  id: 'MondayV3',
  version: '3.0.2',
  objectTypes: [
    {
      apiName: 'Strategy',
      displayName: 'Strategy',
      description: 'Trading strategy',
      primaryKey: 'id',
      titleProperty: 'name',
      properties: {
        id: { description: 'ID', schema: { type: 'string' }, required: true },
        name: { description: 'Name', schema: { type: 'string' }, required: true },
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

const installedRuntime = (db: Parameters<typeof platformRuntime>[0]) => ({
  ...platformRuntime(db),
  projectTaskResult: (result: unknown) => result,
});

function extractCookie(res: Response, name: string): string | undefined {
  const raw = res.headers.getSetCookie?.() ?? (res.headers.get('set-cookie') ? [res.headers.get('set-cookie')!] : []);
  for (const header of raw) {
    const match = new RegExp(`(?:^|;\\s*)${name}=([^;]+)`).exec(header);
    if (match?.[1]) return match[1];
  }
  return undefined;
}

function findBrowserExecutable(): string | undefined {
  const candidates = [
    process.env.CHROME_PATH,
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    '/Applications/Chromium.app/Contents/MacOS/Chromium',
    '/usr/bin/chromium',
    '/usr/bin/chromium-browser',
    '/usr/bin/google-chrome',
  ];
  return candidates.find((p): p is string => Boolean(p && existsSync(p)));
}

test('1. Config and Tailscale identity map validation fail closed on insecure or wildcard configs', () => {
  const baseEnv = {
    DATABASE_URL: 'postgresql://postgres:synthetic-only@127.0.0.1:5432/postgres',
    PUBLIC_URL: 'https://monday-control-plane-gcp.tail6046a5.ts.net',
    EIGOS_AUTH_MODE: 'jwt',
    OAUTH_ISSUER: ISSUER,
    OAUTH_AUDIENCE: AUDIENCE,
    OAUTH_JWKS_URL: 'http://127.0.0.1:4780/.well-known/jwks.json',
  };

  // Tailscale auth requires explicit identity map.
  assert.throws(
    () => readConfig({ ...baseEnv, FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers' }),
    /IDENTITY_MAP/,
  );

  // Headers mode rejects non-HTTPS non-loopback PUBLIC_URL.
  assert.throws(
    () =>
      readConfig({
        ...baseEnv,
        PUBLIC_URL: 'http://monday-control-plane-gcp.tail6046a5.ts.net:4780',
        FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers',
        FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({ [OPERATOR_EMAIL]: 'operator' }),
      }),
    /HTTPS PUBLIC_URL/,
  );

  // Trusted proxy IP rejects 0.0.0.0 or invalid values.
  assert.throws(
    () =>
      readConfig({
        ...baseEnv,
        FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers',
        FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({ [OPERATOR_EMAIL]: 'operator' }),
        FOUNDRY_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS: '0.0.0.0',
      }),
    /TRUSTED_PROXY_IPS/,
  );

  // Idle TTL > Max TTL rejected.
  assert.throws(
    () =>
      readConfig({
        ...baseEnv,
        FOUNDRY_WORKBENCH_SESSION_IDLE_TTL_SECONDS: '7200',
        FOUNDRY_WORKBENCH_SESSION_MAX_TTL_SECONDS: '3600',
      }),
    /idle TTL cannot exceed max TTL/,
  );

  // Non-loopback LocalAPI HTTP URL rejected.
  assert.throws(
    () =>
      readConfig({
        ...baseEnv,
        FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'whois',
        FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({ [OPERATOR_EMAIL]: 'operator' }),
        FOUNDRY_WORKBENCH_TAILSCALE_LOCALAPI_SOCKET: 'http://10.0.0.5:8080',
      }),
    /loopback/,
  );

  // Wildcard keys in identity map rejected.
  const cfgWithWildcard = readConfig({
    ...baseEnv,
    FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers',
    FOUNDRY_WORKBENCH_TAILSCALE_TENANT: TENANT,
    FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({ '*@example.com': 'operator' }),
  });
  assert.throws(() => parseTailscaleIdentityMap(cfgWithWildcard), /wildcards are forbidden/);

  // Valid shorthand and full object mapping resolve canonical digest([issuer, tenant, subject]).
  const validCfg = readConfig({
    ...baseEnv,
    FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers',
    FOUNDRY_WORKBENCH_TAILSCALE_TENANT: TENANT,
    FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({
      'Alice@Example.com': 'operator',
      'bob@example.com': { subject: 'research-agent', displayName: 'Bob Researcher' },
    }),
  });
  const map = parseTailscaleIdentityMap(validCfg);
  assert.equal(map.get(OPERATOR_EMAIL)?.owner, OPERATOR_OWNER);
  assert.equal(map.get(OPERATOR_EMAIL)?.subject, 'operator');
  assert.equal(map.get('bob@example.com')?.owner, digest([ISSUER, TENANT, 'research-agent']));
  assert.equal(map.get('bob@example.com')?.displayName, 'Bob Researcher');

  // Helper checks: Tailscale IP classification & RFC 2047 UTF-8 display name decoding.
  assert.equal(isTailscaleIp('100.64.0.1'), true);
  assert.equal(isTailscaleIp('100.127.255.254'), true);
  assert.equal(isTailscaleIp('100.128.0.1'), false);
  assert.equal(isTailscaleIp('fd7a:115c:a1e0::42'), true);
  assert.equal(isTailscaleIp('192.168.1.10'), false);
  assert.equal(decodeTailscaleHeaderValue('=?utf-8?b?5byg5LiJ?='), '张三');
});

for (const mode of ['online', 'maintenance'] as const) {
  test('Workbench login survives a repeated ' + mode + ' upgrade from a schema without sessions', async t => {
    const { db, close } = await fixture();
    t.after(close);
    await db.query(`DROP TABLE ${db.schema}.workbench_sessions`);
    await db.query(`DELETE FROM ${db.schema}.schema_migrations WHERE id='workbench-sessions-v1'`);
    await upgradePublicationStorage(db, { mode });
    const store = new PgWorkbenchSessions(db);
    const { sessionToken } = await store.create({
      owner: OPERATOR_OWNER, subject: 'operator', authMethod: 'token', providerId: 'development-token',
      scopes: ['ontology:read'],
    });
    await upgradePublicationStorage(db, { mode });
    assert.equal((await store.verify(sessionToken))?.session.subject, 'operator');
  });
}

test('2. PgWorkbenchSessions persists hashed tokens, slides idle expiry, caps absolute expiry, and isolates revocation by owner', async () => {
  const f = await fixture();
  try {
    let clockMs = Date.parse('2026-12-22T12:00:00.000Z');
    const store = new PgWorkbenchSessions(f.db, {
      idleTtlSeconds: 600,
      maxTtlSeconds: 1800,
      touchIntervalMs: 60_000,
      now: () => new Date(clockMs),
    });

    const created = await store.create({
      owner: OPERATOR_OWNER,
      subject: 'operator',
      displayName: 'Alice',
      email: OPERATOR_EMAIL,
      authMethod: 'tailscale',
      providerId: 'tailscale',
      scopes: ['ontology:read', 'ontology:write'],
      userAgent: 'TestBrowser/1.0',
      ipAddress: '127.0.0.1',
    });

    // Raw token must never be stored in PostgreSQL.
    const rawRow = (
      await f.db.query<{ token_hash: string }>(
        `SELECT token_hash FROM ${f.db.schema}.workbench_sessions WHERE session_id = $1`,
        [created.session.id],
      )
    ).rows[0];
    assert.ok(rawRow);
    assert.notEqual(rawRow.token_hash, created.sessionToken);
    assert.equal(rawRow.token_hash.length, 64);

    // CSRF verification succeeds for matching token and rejects mismatched values.
    assert.equal(verifyWorkbenchCsrfToken(created.sessionToken, created.csrfToken), true);
    assert.equal(verifyWorkbenchCsrfToken(created.sessionToken, deriveWorkbenchCsrfToken('other-token')), false);
    assert.equal(verifyWorkbenchCsrfToken(created.sessionToken, undefined), false);

    // Advance clock 2 minutes -> verify touches & slides idle expiry forward.
    clockMs += 120_000;
    const touched = await store.verify(created.sessionToken, { touch: true });
    assert.ok(touched);
    assert.equal(touched.touched, true);
    assert.equal(touched.session.idleExpiresAt.getTime(), clockMs + 600_000);

    // Owner isolation on revokeById: another owner cannot revoke operator's session.
    assert.equal(await store.revokeById(created.session.id, 'different-owner', 'attack'), false);
    assert.ok(await store.verify(created.sessionToken, { touch: false }));

    // Advance past idle TTL without activity -> session expires.
    clockMs += 601_000;
    assert.equal(await store.verify(created.sessionToken), undefined);

    // maxExpiresAt caps session absolute lifetime (e.g. short-lived JWT exchange).
    const shortBound = new Date(clockMs + 120_000);
    const bounded = await store.create({
      owner: OPERATOR_OWNER,
      subject: 'operator',
      authMethod: 'token',
      providerId: 'token',
      scopes: ['ontology:read'],
      maxExpiresAt: shortBound,
    });
    assert.equal(bounded.session.absoluteExpiresAt.getTime(), shortBound.getTime());
    assert.equal(bounded.session.idleExpiresAt.getTime(), shortBound.getTime());

    // Setting only maxTtlSeconds below the default 8h idle TTL must clamp idleTtlSeconds down,
    // never silently raising absolute session lifetime in either PG or in-memory stores.
    const shortMaxPg = new PgWorkbenchSessions(f.db, { maxTtlSeconds: 600, now: () => new Date(clockMs) });
    assert.equal(shortMaxPg.maxTtlSeconds, 600);
    assert.equal(shortMaxPg.idleTtlSeconds, 600);
    const shortPgCreated = await shortMaxPg.create({
      owner: OPERATOR_OWNER,
      subject: 'operator',
      authMethod: 'tailscale',
      providerId: 'tailscale',
      scopes: ['ontology:read'],
    });
    assert.equal(shortPgCreated.session.absoluteExpiresAt.getTime(), clockMs + 600_000);
    assert.equal(shortPgCreated.session.idleExpiresAt.getTime(), clockMs + 600_000);

    const shortMaxMem = new InMemoryWorkbenchSessions({ maxTtlSeconds: 600, now: () => new Date(clockMs) });
    assert.equal(shortMaxMem.maxTtlSeconds, 600);
    assert.equal(shortMaxMem.idleTtlSeconds, 600);
    const shortMemCreated = await shortMaxMem.create({
      owner: OPERATOR_OWNER,
      subject: 'operator',
      authMethod: 'tailscale',
      providerId: 'tailscale',
      scopes: ['ontology:read'],
    });
    assert.equal(shortMemCreated.session.absoluteExpiresAt.getTime(), clockMs + 600_000);
    assert.equal(shortMemCreated.session.idleExpiresAt.getTime(), clockMs + 600_000);
  } finally {
    await f.close();
  }
});

test('3. End-to-end Tailscale headers BFF session, CSRF enforcement, MCP separation, session revocation, and spoof rejection', async (t) => {
  const f = await fixture();
  t.after(() => f.close());

  const { publicKey, privateKey } = await generateKeyPair('EdDSA', { extractable: true });
  const verify = jwtVerifier(ISSUER, AUDIENCE, async () => publicKey);

  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'MondayV3', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'MondayV3');
  const model = await metadata.publish(SIMPLE_ONTOLOGY, platformRuntime(f.db), f.publisher);
  await setGrants(f.db, OPERATOR_OWNER, [
    ...businessGrants(model),
    { resource: 'MondayV3', permission: 'manage_definition' },
  ]);

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL ?? 'postgresql://postgres:synthetic-only@127.0.0.1:5432/postgres',
    PUBLIC_URL: 'http://127.0.0.1',
    EIGOS_AUTH_MODE: 'jwt',
    OAUTH_ISSUER: ISSUER,
    OAUTH_AUDIENCE: AUDIENCE,
    OAUTH_JWKS_URL: 'http://127.0.0.1/.well-known/jwks.json',
    FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers',
    FOUNDRY_WORKBENCH_TAILSCALE_TENANT: TENANT,
    FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({
      [OPERATOR_EMAIL]: { subject: 'operator', displayName: 'Monday Operator' },
    }),
  });

  const host = createHostApp(config, f.db, installedRuntime(f.db), 'MondayV3', verify);
  const server = host.app.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => new Promise<void>((resolve) => server.close(() => resolve())));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;

  // 3a. Cold /workbench/session returns HTTP 200 { authenticated: false } (zero 401 console noise).
  const coldSession = await fetch(`${baseUrl}/workbench/session`);
  assert.equal(coldSession.status, 200);
  assert.deepEqual(await coldSession.json(), { authenticated: false, sessionsEnabled: true });

  // 3b. /workbench/config detects mapped Tailscale identity from loopback trusted proxy.
  const cfgRes = await fetch(`${baseUrl}/workbench/config`, {
    headers: { 'Tailscale-User-Login': OPERATOR_EMAIL, 'Tailscale-User-Name': 'Alice' },
  });
  assert.equal(cfgRes.status, 200);
  const cfgBody = (await cfgRes.json()) as {
    sessionsEnabled: boolean;
    autoLoginProvider: string | null;
    reservedProviders: string[];
    providers: Array<{ id: string; detected?: { available: boolean; login?: string; mappedSubject?: string } }>;
  };
  assert.equal(cfgBody.sessionsEnabled, true);
  assert.equal(cfgBody.autoLoginProvider, 'tailscale');
  assert.deepEqual(cfgBody.reservedProviders, ['passkey', 'oidc_pkce']);
  const tsDesc = cfgBody.providers.find((p) => p.id === 'tailscale');
  assert.equal(tsDesc?.detected?.available, true);
  assert.equal(tsDesc?.detected?.login, OPERATOR_EMAIL);
  assert.equal(tsDesc?.detected?.mappedSubject, 'operator');

  // 3c. Unmapped Tailscale login is rejected fail-closed with 403.
  const unmappedRes = await fetch(`${baseUrl}/workbench/auth/tailscale/login`, {
    method: 'POST',
    headers: { 'Tailscale-User-Login': 'intruder@example.com', 'Content-Type': 'application/json' },
    body: '{}',
  });
  assert.equal(unmappedRes.status, 403);
  assert.equal(((await unmappedRes.json()) as { code?: string }).code, 'unmapped_login');

  // 3d. Mapped Tailscale login issues HttpOnly session cookie + CSRF token.
  const loginRes = await fetch(`${baseUrl}/workbench/auth/tailscale/login`, {
    method: 'POST',
    headers: { 'Tailscale-User-Login': OPERATOR_EMAIL, 'Tailscale-User-Name': 'Alice', 'Content-Type': 'application/json' },
    body: '{}',
  });
  assert.equal(loginRes.status, 200);
  const setCookieHeader = loginRes.headers.get('set-cookie') ?? '';
  assert.match(setCookieHeader, /HttpOnly/i);
  assert.match(setCookieHeader, /SameSite=Strict/i);
  const cookieVal = extractCookie(loginRes, 'foundry_wb');
  assert.ok(cookieVal);
  const loginBody = (await loginRes.json()) as {
    authenticated: boolean;
    csrfToken: string;
    session: { id: string; owner: string; subject: string; authMethod: string; email: string };
  };
  assert.equal(loginBody.authenticated, true);
  assert.equal(loginBody.session.owner, OPERATOR_OWNER);
  assert.equal(loginBody.session.subject, 'operator');
  assert.equal(loginBody.session.authMethod, 'tailscale');
  assert.equal(loginBody.session.email, OPERATOR_EMAIL);

  // 3e. Cookie authenticates GET /identity and POST /ontology/services/workbench_access with CSRF.
  const idRes = await fetch(`${baseUrl}/identity`, { headers: { Cookie: `foundry_wb=${cookieVal}` } });
  assert.equal(idRes.status, 200);
  const idBody = (await idRes.json()) as { owner: string; authMethod: string; email: string; sessionId: string };
  assert.equal(idBody.owner, OPERATOR_OWNER);
  assert.equal(idBody.authMethod, 'tailscale');
  assert.equal(idBody.email, OPERATOR_EMAIL);
  assert.equal(idBody.sessionId, loginBody.session.id);

  // Missing CSRF on POST must be rejected 403.
  const noCsrfRes = await fetch(`${baseUrl}/ontology/services/workbench_access`, {
    method: 'POST',
    headers: { Cookie: `foundry_wb=${cookieVal}`, 'Content-Type': 'application/json' },
    body: JSON.stringify({ _ontology: 'MondayV3' }),
  });
  assert.equal(noCsrfRes.status, 403);
  assert.equal(((await noCsrfRes.json()) as { code?: string }).code, 'csrf_invalid');

  // Cross-site Sec-Fetch-Site must be rejected 403 even on GET.
  const crossSiteRes = await fetch(`${baseUrl}/identity`, {
    headers: { Cookie: `foundry_wb=${cookieVal}`, 'Sec-Fetch-Site': 'cross-site' },
  });
  assert.equal(crossSiteRes.status, 403);

  // Valid CSRF succeeds on POST /ontology/services/workbench_access.
  const wbAccessRes = await fetch(`${baseUrl}/ontology/services/workbench_access`, {
    method: 'POST',
    headers: {
      Cookie: `foundry_wb=${cookieVal}`,
      [WORKBENCH_CSRF_HEADER]: loginBody.csrfToken,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ _ontology: 'MondayV3' }),
  });
  assert.equal(wbAccessRes.status, 200);
  assert.equal(((await wbAccessRes.json()) as { role: string }).role, 'admin');

  // 3f. Human/Machine separation: Workbench cookie MUST NOT authenticate /mcp.
  const mcpCookieRes = await fetch(`${baseUrl}/mcp`, {
    method: 'POST',
    headers: {
      Cookie: `foundry_wb=${cookieVal}`,
      [WORKBENCH_CSRF_HEADER]: loginBody.csrfToken,
      'Content-Type': 'application/json',
    },
    body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'tools/list' }),
  });
  assert.equal(mcpCookieRes.status, 401, 'Workbench cookie must never authenticate machine /mcp endpoint');

  // Bearer JWT still authenticates normally (and can also be exchanged via /workbench/auth/token).
  const jwt = await new SignJWT({ tenant_id: TENANT, scope: 'ontology:read ontology:write', client_id: 'monday-cli' })
    .setProtectedHeader({ alg: 'EdDSA' })
    .setIssuer(ISSUER)
    .setAudience(AUDIENCE)
    .setSubject('operator')
    .setIssuedAt()
    .setExpirationTime('10m')
    .sign(privateKey);
  const bearerIdRes = await fetch(`${baseUrl}/identity`, { headers: { Authorization: `Bearer ${jwt}` } });
  assert.equal(bearerIdRes.status, 200);

  // 3g. Issue a second session via token exchange, list sessions, revoke others, and verify immediate invalidation.
  const tokExchangeRes = await fetch(`${baseUrl}/workbench/auth/token`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ token: jwt }),
  });
  assert.equal(tokExchangeRes.status, 200);
  const cookie2 = extractCookie(tokExchangeRes, 'foundry_wb');
  assert.ok(cookie2);

  const listRes = await fetch(`${baseUrl}/workbench/sessions`, { headers: { Cookie: `foundry_wb=${cookieVal}` } });
  assert.equal(listRes.status, 200);
  const listBody = (await listRes.json()) as { sessions: Array<{ id: string; current?: boolean }> };
  assert.equal(listBody.sessions.length, 2);
  assert.equal(listBody.sessions.filter((s) => s.current).length, 1);

  const revokeOthersRes = await fetch(`${baseUrl}/workbench/sessions/revoke-others`, {
    method: 'POST',
    headers: { Cookie: `foundry_wb=${cookieVal}`, [WORKBENCH_CSRF_HEADER]: loginBody.csrfToken },
  });
  assert.equal(revokeOthersRes.status, 200);
  assert.equal(((await revokeOthersRes.json()) as { revokedCount: number }).revokedCount, 1);

  const revokedSecondUse = await fetch(`${baseUrl}/identity`, { headers: { Cookie: `foundry_wb=${cookie2}` } });
  assert.equal(revokedSecondUse.status, 401, 'Revoked session cookie must fail closed immediately');

  // 3h. Logout requires valid CSRF and revokes session immediately.
  const badLogout = await fetch(`${baseUrl}/workbench/session/logout`, {
    method: 'POST',
    headers: { Cookie: `foundry_wb=${cookieVal}` },
  });
  assert.equal(badLogout.status, 403);

  const okLogout = await fetch(`${baseUrl}/workbench/session/logout`, {
    method: 'POST',
    headers: { Cookie: `foundry_wb=${cookieVal}`, [WORKBENCH_CSRF_HEADER]: loginBody.csrfToken },
  });
  assert.equal(okLogout.status, 200);

  const afterLogoutId = await fetch(`${baseUrl}/identity`, { headers: { Cookie: `foundry_wb=${cookieVal}` } });
  assert.equal(afterLogoutId.status, 401);
  const afterLogoutProbe = await fetch(`${baseUrl}/workbench/session`, { headers: { Cookie: `foundry_wb=${cookieVal}` } });
  assert.equal(afterLogoutProbe.status, 200);
  assert.equal(((await afterLogoutProbe.json()) as { authenticated: boolean }).authenticated, false);
});

test('4. Untrusted proxy spoof rejection, Tailscale whois mode (including tagged node rejection), token-fallback disable, and pluggable passkey slot', async (t) => {
  const f = await fixture();
  t.after(() => f.close());

  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'MondayV3', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'MondayV3');
  const model = await metadata.publish(SIMPLE_ONTOLOGY, platformRuntime(f.db), f.publisher);
  await setGrants(f.db, OPERATOR_OWNER, [...businessGrants(model)]);

  // 4a. Headers mode rejects when socket IP (127.0.0.1) is NOT in trusted proxy list, and token fallback disabled returns 403.
  const untrustedCfg = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL ?? 'postgresql://postgres:synthetic-only@127.0.0.1:5432/postgres',
    PUBLIC_URL: 'http://127.0.0.1',
    EIGOS_AUTH_MODE: 'jwt',
    OAUTH_ISSUER: ISSUER,
    OAUTH_AUDIENCE: AUDIENCE,
    OAUTH_JWKS_URL: 'http://127.0.0.1/.well-known/jwks.json',
    FOUNDRY_WORKBENCH_TOKEN_FALLBACK: 'false',
    FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers',
    FOUNDRY_WORKBENCH_TAILSCALE_TENANT: TENANT,
    FOUNDRY_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS: '198.51.100.42',
    FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({ [OPERATOR_EMAIL]: 'operator' }),
  });
  const untrustedHost = createHostApp(untrustedCfg, f.db, installedRuntime(f.db), 'MondayV3', async () => ({
    owner: OPERATOR_OWNER,
    scopes: ['ontology:read'],
  }));
  const srvA = untrustedHost.app.listen(0, '127.0.0.1');
  await once(srvA, 'listening');
  t.after(() => new Promise<void>((resolve) => srvA.close(() => resolve())));
  const urlA = `http://127.0.0.1:${(srvA.address() as AddressInfo).port}`;

  const spoofRes = await fetch(`${urlA}/workbench/auth/tailscale/login`, {
    method: 'POST',
    headers: { 'Tailscale-User-Login': OPERATOR_EMAIL, 'Content-Type': 'application/json' },
    body: '{}',
  });
  assert.equal(spoofRes.status, 403);
  assert.equal(((await spoofRes.json()) as { code?: string }).code, 'untrusted_proxy');

  const disabledTokenRes = await fetch(`${urlA}/workbench/auth/token`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ token: 'any-token' }),
  });
  assert.equal(disabledTokenRes.status, 403);
  assert.equal(((await disabledTokenRes.json()) as { code?: string }).code, 'token_fallback_disabled');

  // 4b. Tailscale WhoIs mode + pluggable Passkey provider slot.
  let whoIsMode: 'user' | 'tagged' = 'tagged';
  const mockPasskeyProvider: WorkbenchPasskeyProviderAdapter = {
    id: 'passkey',
    kind: 'passkey',
    label: 'Passkey (Touch ID)',
    description: 'WebAuthn 硬件生物识别登录',
    enabled: true,
    autoSignIn: false,
    flow: 'webauthn',
    loginPath: '/workbench/auth/passkey/verify',
    mountRoutes(ctx) {
      ctx.app.post('/workbench/auth/passkey/verify', async (req, res) => {
        const issued = await ctx.issueSession(req, res, {
          providerId: 'passkey',
          authMethod: 'passkey',
          owner: OPERATOR_OWNER,
          subject: 'operator',
          displayName: 'Touch ID Operator',
          scopes: ['ontology:read', 'ontology:write'],
          clientId: 'workbench-passkey',
        });
        res.json({ authenticated: true, csrfToken: issued.csrfToken, session: issued.session });
      });
    },
  };

  const whoIsCfg = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL ?? 'postgresql://postgres:synthetic-only@127.0.0.1:5432/postgres',
    PUBLIC_URL: 'http://127.0.0.1',
    EIGOS_AUTH_MODE: 'jwt',
    OAUTH_ISSUER: ISSUER,
    OAUTH_AUDIENCE: AUDIENCE,
    OAUTH_JWKS_URL: 'http://127.0.0.1/.well-known/jwks.json',
    FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'whois',
    FOUNDRY_WORKBENCH_TAILSCALE_TENANT: TENANT,
    FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({ [OPERATOR_EMAIL]: 'operator' }),
  });
  const whoIsHost = createHostApp(whoIsCfg, f.db, installedRuntime(f.db), 'MondayV3', undefined, undefined, {
    workbench: {
      identityProviders: [mockPasskeyProvider],
      tailscaleWhoIsFetcher: async (addr) => {
        assert.equal(addr, '100.64.10.5:54321');
        if (whoIsMode === 'tagged') {
          return {
            UserProfile: { LoginName: OPERATOR_EMAIL, DisplayName: 'Tagged' },
            Node: { Name: 'shared-box', Tags: ['tag:server'] },
          };
        }
        return {
          UserProfile: { LoginName: OPERATOR_EMAIL, DisplayName: 'Alice MacBook' },
          Node: { Name: 'alice-mac', Tags: [] },
        };
      },
    },
  });
  const srvB = whoIsHost.app.listen(0, '127.0.0.1');
  await once(srvB, 'listening');
  t.after(() => new Promise<void>((resolve) => srvB.close(() => resolve())));
  const urlB = `http://127.0.0.1:${(srvB.address() as AddressInfo).port}`;

  // Tagged node denied.
  const taggedRes = await fetch(`${urlB}/workbench/auth/tailscale/login`, {
    method: 'POST',
    headers: { 'X-Real-IP': '100.64.10.5', 'X-Real-Port': '54321', 'Content-Type': 'application/json' },
    body: '{}',
  });
  assert.equal(taggedRes.status, 403);
  assert.equal(((await taggedRes.json()) as { code?: string }).code, 'tagged_node_denied');

  // Personal Tailnet node succeeds.
  whoIsMode = 'user';
  const whoIsOk = await fetch(`${urlB}/workbench/auth/tailscale/login`, {
    method: 'POST',
    headers: { 'X-Real-IP': '100.64.10.5', 'X-Real-Port': '54321', 'Content-Type': 'application/json' },
    body: '{}',
  });
  assert.equal(whoIsOk.status, 200);
  const whoIsCookie = extractCookie(whoIsOk, 'foundry_wb');
  assert.ok(whoIsCookie);

  // Reserved providers list omits passkey now that passkey adapter is mounted, and passkey adapter mints a BFF session.
  const cfgB = (await (await fetch(`${urlB}/workbench/config`)).json()) as { reservedProviders: string[] };
  assert.deepEqual(cfgB.reservedProviders, ['oidc_pkce']);

  const passkeyLogin = await fetch(`${urlB}/workbench/auth/passkey/verify`, { method: 'POST' });
  assert.equal(passkeyLogin.status, 200);
  const pkCookie = extractCookie(passkeyLogin, 'foundry_wb');
  assert.ok(pkCookie);
  const pkId = await fetch(`${urlB}/identity`, { headers: { Cookie: `foundry_wb=${pkCookie}` } });
  assert.equal(pkId.status, 200);
  assert.equal(((await pkId.json()) as { authMethod: string }).authMethod, 'passkey');
});

test('5. Browser E2E: Tailscale zero-click auto-login, zero token in sessionStorage, reload persistence, and clean logout without relogin loop', async (t) => {
  const executablePath = findBrowserExecutable();
  if (!executablePath) {
    t.skip('No local Chromium/Chrome executable found');
    return;
  }

  const f = await fixture();
  const resources = workbenchBrowser(t, () => f.close());

  await setGrants(f.db, 'publisher', [
    { resource: 'PlatformFixture', permission: 'manage_definition' },
    { resource: 'MondayV3', permission: 'manage_definition' },
  ]);
  await f.publisher.refresh();
  const metadata = new Metadata(f.db, 'MondayV3');
  const model = await metadata.publish(SIMPLE_ONTOLOGY, platformRuntime(f.db), f.publisher);
  await setGrants(f.db, OPERATOR_OWNER, [
    ...businessGrants(model),
    { resource: 'MondayV3', permission: 'manage_definition' },
  ]);

  const server = http.createServer();
  resources.server = server;
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as AddressInfo).port;
  const baseUrl = `http://127.0.0.1:${port}`;

  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL ?? 'postgresql://postgres:synthetic-only@127.0.0.1:5432/postgres',
    PUBLIC_URL: baseUrl,
    PORT: String(port),
    EIGOS_AUTH_MODE: 'jwt',
    OAUTH_ISSUER: ISSUER,
    OAUTH_AUDIENCE: AUDIENCE,
    OAUTH_JWKS_URL: 'http://127.0.0.1/.well-known/jwks.json',
    FOUNDRY_WORKBENCH_TAILSCALE_AUTH: 'headers',
    FOUNDRY_WORKBENCH_TAILSCALE_TENANT: TENANT,
    FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP: JSON.stringify({
      [OPERATOR_EMAIL]: { subject: 'operator', displayName: 'Alice' },
    }),
  });

  const host = createHostApp(config, f.db, installedRuntime(f.db), 'MondayV3');
  server.on('request', host.app);

  const browser = await chromium.launch({ executablePath, headless: true });
  resources.browser = browser;
  const context = await browser.newContext({
    viewport: { width: 1440, height: 900 },
    extraHTTPHeaders: {
      'Tailscale-User-Login': OPERATOR_EMAIL,
      'Tailscale-User-Name': 'Alice',
    },
  });
  const page = await context.newPage();
  const pageErrors: string[] = [];
  const failedHttp: string[] = [];
  page.on('pageerror', (err) => pageErrors.push(err.message));
  page.on('response', (res) => {
    if (res.status() >= 400 && !res.url().includes('favicon')) {
      failedHttp.push(`${res.status()} ${res.url()}`);
    }
  });

  // 5a. Visiting /workbench/ auto-connects via Tailscale with ZERO clicks.
  await page.goto(`${baseUrl}/workbench/`);
  await page.locator('#definition-status[data-release]').waitFor({ timeout: 10_000 });
  await page.locator('#command-palette-trigger').waitFor({ state: 'visible' });
  await page.locator('#ai-fde-toggle').waitFor({ state: 'visible' });

  // No plaintext token in sessionStorage, and HttpOnly cookie is present in browser cookie jar.
  const storedToken = await page.evaluate(() => sessionStorage.getItem('foundry_workbench_token'));
  assert.equal(storedToken, null, 'BFF session mode must never store raw tokens in sessionStorage');
  const cookies = await context.cookies(baseUrl);
  const wbCookie = cookies.find((c) => c.name === 'foundry_wb');
  assert.ok(wbCookie?.httpOnly, 'Session cookie must be HttpOnly');
  assert.equal(wbCookie?.sameSite, 'Strict');

  // 5b. Account modal shows Tailscale session & active session list.
  await page.locator('#account').click();
  await page.locator('.session-list-section').getByText('活跃会话（1）').waitFor({ state: 'visible' });
  await page.locator('#editor header button').click();

  // 5c. Reloading restores session cleanly via HttpOnly cookie.
  await page.reload();
  await page.locator('#definition-status[data-release]').waitFor({ timeout: 10_000 });

  // 5c2. Another tab reauthenticates (replacing browser-wide HttpOnly cookie): Tab 1's stale CSRF token
  //      must transparently recover via /workbench/session on POST (zero stuck 403 csrf_invalid loop).
  const cookieBeforeReauth = (await context.cookies(baseUrl)).find((c) => c.name === 'foundry_wb')?.value;
  const tab2 = await context.newPage();
  await tab2.goto(`${baseUrl}/workbench/`);
  await tab2.locator('#definition-status[data-release]').waitFor({ timeout: 10_000 });
  const reauthOk = await tab2.evaluate(async () => {
    const res = await fetch('/workbench/auth/tailscale/login', {
      method: 'POST',
      credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json' },
      body: '{}',
    });
    return res.ok;
  });
  assert.equal(reauthOk, true);
  await tab2.close();
  const cookieAfterReauth = (await context.cookies(baseUrl)).find((c) => c.name === 'foundry_wb')?.value;
  assert.ok(cookieAfterReauth && cookieAfterReauth !== cookieBeforeReauth, 'Reauth in tab 2 must replace shared cookie');

  // Clear expected single 403 csrf_invalid pre-recovery response from failedHttp tracker and prove
  // Tab 1's subsequent POST (logout) recovers its CSRF token and revokes the replacement session cleanly!
  failedHttp.length = 0;
  await page.locator('#logout').click();
  await page.locator('[data-testid="welcome-detected-identity"]').waitFor({ state: 'visible', timeout: 10_000 });
  const postLogoutSession = await page.evaluate(async () => (await fetch('/workbench/session', { credentials: 'same-origin' })).json());
  assert.equal(postLogoutSession.authenticated, false, 'Logout after cross-tab reauth must revoke replacement session');
  assert.equal(
    failedHttp.filter((entry) => !entry.startsWith('403 ') || !entry.includes('/workbench/session/logout')).length,
    0,
    `Unexpected HTTP errors during cross-tab CSRF recovery: ${failedHttp.join(', ')}`,
  );
  failedHttp.length = 0;

  const welcomeBtnText = await page.locator('#welcome-connect').textContent();
  assert.match(welcomeBtnText ?? '', /Tailscale/);

  // Clicking the 1-click reconnect button signs straight back in.
  await page.locator('#welcome-connect').click();
  await page.locator('#definition-status[data-release]').waitFor({ timeout: 10_000 });

  assert.deepEqual(pageErrors, []);
  assert.deepEqual(failedHttp, []);
});
