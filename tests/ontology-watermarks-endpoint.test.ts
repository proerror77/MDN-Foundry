import assert from 'node:assert/strict';
import { once } from 'node:events';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { readConfig } from '../packages/core/config.js';
import { digest, type Principal } from '../packages/core/identity.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { Database } from '../packages/runtime/database.js';
import { InMemoryWorkbenchSessions } from '../packages/runtime/workbench-sessions.js';
import { OntologyClient, OntologyHttpError } from '../packages/sdk/client.js';
import { TypedOntologyClient, type OntologyBindings } from '../packages/sdk/typed-client.js';

function buildOntologyDoc(id: string, version: string, extraDescription = 'Deal record'): OntologyDocument {
  return {
    id,
    version,
    objectTypes: [
      {
        apiName: 'Deal',
        displayName: 'Deal',
        description: extraDescription,
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {},
        properties: {
          id: { description: 'Deal ID', required: true, schema: { type: 'string' } },
          name: { description: 'Deal name', required: true, schema: { type: 'string' } },
        },
      },
    ],
    interfaceTypes: [],
    linkTypes: [],
    actionTypes: [],
    functionTypes: [],
    dataSources: [],
  };
}

interface MockWatermarksHarness {
  readonly baseUrl: string;
  readonly db: Database;
  readonly state: {
    securityEpoch: string;
    activeOntologyId: string;
    activeRelease: string;
    readonly releases: Map<
      string,
      {
        digest: string;
        body: OntologyDocument;
        projection: string;
        runtime_id: string;
        bindings: { functions: Record<string, string>; sources: Record<string, string> };
        definition_digest: string;
      }
    >;
    readonly commits: Record<string, number>;
    readonly organizationsByOwner: Record<string, { id: string; role: 'viewer' | 'editor' | 'admin' }[]>;
    changeCommitsPoolQueries: number;
    listenerSyncQueries: number;
  };
  readonly advanceCommitViaListener: (scopeOwner: string, commitSeq: number) => void;
  readonly bumpIntrospectionSeq: () => void;
  readonly publishInMemoryRelease: (doc: OntologyDocument, releaseId: string) => { release: string; definitionDigest: string };
  readonly close: () => Promise<void>;
}

async function startInMemoryWatermarksGateway(
  tokens: Record<string, Principal>,
  ontologyId = 'WatermarkOps',
): Promise<MockWatermarksHarness> {
  const db = new Database('postgres://127.0.0.1:5432/unused', 'eigos_test');
  const initialDoc = buildOntologyDoc(ontologyId, '1.0.0');
  const initialCompiled = new Ontology(initialDoc, { published: true });
  const initialRelease = digest(['release', ontologyId, '1.0.0']);

  const state: MockWatermarksHarness['state'] = {
    securityEpoch: '1',
    activeOntologyId: ontologyId,
    activeRelease: initialRelease,
    releases: new Map([
      [
        initialRelease,
        {
          digest: initialRelease,
          body: initialDoc,
          projection: 'proj-1',
          runtime_id: 'rt-1',
          bindings: { functions: {}, sources: {} },
          definition_digest: initialCompiled.digest,
        },
      ],
    ]),
    commits: {
      'user:alice': 105,
      'org:org-alpha': 42,
      'user:bob': 999,
      'org:org-beta': 888,
      'shared:public': 7,
    },
    organizationsByOwner: {
      'user:alice': [{ id: 'org-alpha', role: 'editor' }],
      'user:bob': [{ id: 'org-beta', role: 'admin' }],
    },
    changeCommitsPoolQueries: 0,
    listenerSyncQueries: 0,
  };

  // Attach an in-memory commitListener so Database.getCommitWatermarks() exercises
  // the real syncCommitListener() (`SELECT 1` barrier) + zero-change_commits-scan cache path without Docker/PostgreSQL.
  const fakeListenerClient = {
    connection: {
      stream: {
        ref: () => {},
        unref: () => {},
      },
    },
    end: async () => {},
    query: async (sql: string) => {
      if (sql === 'SELECT 1') state.listenerSyncQueries++;
      return { rows: [{ '?column?': 1 }], rowCount: 1 };
    },
  };
  const internalDb = db as unknown as {
    commitListener: unknown;
    commitListenerReady: boolean;
    commitWatermarks: Map<string, number>;
    introspectionWriteSeq: number;
  };
  internalDb.commitListener = fakeListenerClient;
  internalDb.commitListenerReady = true;

  // Stub db.query purely in memory so zero TCP/PostgreSQL sockets are ever opened.
  (db as unknown as { query: (text: string, values?: unknown[]) => Promise<{ rows: unknown[]; rowCount: number }> }).query = async (
    text: string,
    values: unknown[] = [],
  ) => {
    if (text.includes('AS security_epoch')) {
      const owner = String(values[0] ?? '');
      return {
        rows: [
          {
            security_epoch: state.securityEpoch,
            client_clearance: null,
            cacheable: true,
            grants: [{ resource: ontologyId, permission: 'view_definition', subject: owner }],
            properties: [],
            policies: [],
            memberships: [],
            projects: [],
            organizations: state.organizationsByOwner[owner] ?? [],
          },
        ],
        rowCount: 1,
      };
    }
    if (text.includes('.security_epoch WHERE singleton=true')) {
      return { rows: [{ epoch: state.securityEpoch }], rowCount: 1 };
    }
    if (text.includes('.ontology WHERE id=$1')) {
      const requestedId = String(values[0] ?? '');
      if (requestedId !== state.activeOntologyId) return { rows: [], rowCount: 0 };
      return { rows: [{ release: state.activeRelease }], rowCount: 1 };
    }
    if (text.includes('.releases WHERE digest=$1')) {
      const rel = state.releases.get(String(values[0] ?? ''));
      return rel ? { rows: [rel], rowCount: 1 } : { rows: [], rowCount: 0 };
    }
    if (text.includes('.change_commits')) {
      state.changeCommitsPoolQueries++;
      if (Array.isArray(values[0])) {
        const requestedScopes = values[0] as string[];
        const rows = [...new Set(requestedScopes)]
          .filter(scope => (state.commits[scope] ?? 0) > 0)
          .map(scope => ({ owner: scope, commit: String(state.commits[scope]) }));
        return { rows, rowCount: rows.length };
      }
      const singleScope = String(values[0] ?? '');
      return { rows: [{ commit: String(state.commits[singleScope] ?? 0) }], rowCount: 1 };
    }
    throw new Error(`Unexpected SQL in no-docker watermark test: ${text}`);
  };

  const server = http.createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = (server.address() as AddressInfo).port;
  const baseUrl = `http://127.0.0.1:${port}`;

  const config = readConfig({
    DATABASE_URL: 'postgres://127.0.0.1:5432/unused',
    PUBLIC_URL: baseUrl,
    EIGOS_AUTH_MODE: 'jwt',
    OAUTH_ISSUER: 'https://issuer.foundry.invalid/',
    OAUTH_AUDIENCE: 'foundry-gateway',
    OAUTH_JWKS_URL: `${baseUrl}/.well-known/jwks.json`,
  });

  const runtime = {
    ...assembleRuntime(db, initialDoc.functionTypes, new Map()),
    projectTaskResult: (value: unknown) => value,
  };

  const host = createHostApp(
    config,
    db,
    runtime,
    ontologyId,
    async (token: string) => {
      const resolved = tokens[token];
      if (!resolved) throw new Error('Invalid test token');
      return resolved;
    },
    undefined,
    {
      licenseGate: false,
      warmKernel: false,
      workbench: { sessions: new InMemoryWorkbenchSessions() },
    },
  );
  server.on('request', host.app);

  return {
    baseUrl,
    db,
    state,
    advanceCommitViaListener(scopeOwner: string, commitSeq: number) {
      state.commits[scopeOwner] = commitSeq;
      const prev = internalDb.commitWatermarks.get(scopeOwner) ?? 0;
      if (commitSeq > prev) internalDb.commitWatermarks.set(scopeOwner, commitSeq);
    },
    bumpIntrospectionSeq() {
      internalDb.introspectionWriteSeq += 1;
    },
    publishInMemoryRelease(doc: OntologyDocument, label: string) {
      const compiled = new Ontology(doc, { published: true });
      const nextRelease = digest(['release', doc.id, label]);
      state.releases.set(nextRelease, {
        digest: nextRelease,
        body: doc,
        projection: 'proj-1',
        runtime_id: 'rt-1',
        bindings: { functions: {}, sources: {} },
        definition_digest: compiled.digest,
      });
      state.activeRelease = nextRelease;
      return { release: nextRelease, definitionDigest: compiled.digest };
    },
    async close() {
      host.closeSubscriptions();
      await new Promise<void>(resolve => server.close(() => resolve()));
      await db.close();
    },
  };
}

test('1. GET /ontology/watermarks fails closed with 401/403 when token is missing, invalid, or lacks ontology:read scope (no-docker)', async () => {
  const harness = await startInMemoryWatermarksGateway({
    'tok-write-only': { owner: 'user:alice', scopes: ['ontology:write'], clientId: 'test-client' },
    'tok-tasks-only': { owner: 'user:alice', scopes: ['tasks:read', 'tasks:write'], clientId: 'test-client' },
    'tok-read': { owner: 'user:alice', scopes: ['ontology:read'], clientId: 'test-client' },
  });
  try {
    // Missing Authorization header -> 401
    const noAuthRes = await fetch(`${harness.baseUrl}/ontology/watermarks`);
    assert.equal(noAuthRes.status, 401);
    assert.match(noAuthRes.headers.get('www-authenticate') ?? '', /Bearer/);

    // Invalid token -> 401
    const badAuthRes = await fetch(`${harness.baseUrl}/ontology/watermarks`, {
      headers: { Authorization: 'Bearer tok-invalid' },
    });
    assert.equal(badAuthRes.status, 401);
    assert.match(badAuthRes.headers.get('www-authenticate') ?? '', /invalid_token/);

    // Valid token missing ontology:read -> 403
    const writeOnlyRes = await fetch(`${harness.baseUrl}/ontology/watermarks`, {
      headers: { Authorization: 'Bearer tok-write-only' },
    });
    assert.equal(writeOnlyRes.status, 403);
    const writeOnlyBody = (await writeOnlyRes.json()) as { error: string };
    assert.match(writeOnlyBody.error, /ontology:read/);

    // SDK client surfaces OntologyHttpError(403) when missing ontology:read
    const forbiddenClient = new OntologyClient({
      baseUrl: harness.baseUrl,
      token: 'tok-tasks-only',
    });
    await assert.rejects(
      () => forbiddenClient.getWatermarks(),
      (err: unknown) => err instanceof OntologyHttpError && err.status === 403,
    );
  } finally {
    await harness.close();
  }
});

test('2. GET /ontology/watermarks enforces strict tenant, owner, and organizationId scope isolation (no-docker)', async () => {
  const harness = await startInMemoryWatermarksGateway({
    'tok-alice': { owner: 'user:alice', scopes: ['ontology:read'], clientId: 'alice-cli' },
    'tok-bob': { owner: 'user:bob', scopes: ['ontology:read'], clientId: 'bob-cli' },
  });
  try {
    const aliceClient = new OntologyClient({ baseUrl: harness.baseUrl, token: 'tok-alice' });
    const bobClient = new OntologyClient({ baseUrl: harness.baseUrl, token: 'tok-bob' });

    const aliceWm = await aliceClient.getWatermarks();
    assert.deepEqual(Object.keys(aliceWm.watermarks), ['org:org-alpha', 'shared:public', 'user:alice']);
    assert.deepEqual(aliceWm.watermarks, {
      'org:org-alpha': 42,
      'shared:public': 7,
      'user:alice': 105,
    });
    assert.equal(aliceWm.maxCommitSeq, 105);
    assert.equal('user:bob' in aliceWm.watermarks, false);
    assert.equal('org:org-beta' in aliceWm.watermarks, false);

    const bobWm = await bobClient.getWatermarks();
    assert.deepEqual(Object.keys(bobWm.watermarks), ['org:org-beta', 'shared:public', 'user:bob']);
    assert.deepEqual(bobWm.watermarks, {
      'org:org-beta': 888,
      'shared:public': 7,
      'user:bob': 999,
    });
    assert.equal(bobWm.maxCommitSeq, 999);
    assert.equal('user:alice' in bobWm.watermarks, false);
    assert.equal('org:org-alpha' in bobWm.watermarks, false);

    // Organization-scoped query for an authorized org restricts readableScopes to ['org:org-alpha', 'shared:public']
    const aliceOrgWm = await aliceClient.getWatermarks({ organizationId: 'org-alpha' });
    assert.deepEqual(Object.keys(aliceOrgWm.watermarks), ['org:org-alpha', 'shared:public']);
    assert.deepEqual(aliceOrgWm.watermarks, {
      'org:org-alpha': 42,
      'shared:public': 7,
    });
    assert.equal(aliceOrgWm.maxCommitSeq, 42);
    assert.notEqual(aliceOrgWm.watermarkToken, aliceWm.watermarkToken);

    // Unauthorized ?organizationId=org-beta fails closed with 403 and never leaks org-beta watermarks
    await assert.rejects(
      () => aliceClient.getWatermarks({ organizationId: 'org-beta' }),
      (err: unknown) => err instanceof OntologyHttpError && err.status === 403,
    );

    // Conflicting ?organizationId=org-alpha&organization=org-beta or repeated array params fail closed with 400
    const conflictRes = await fetch(
      `${harness.baseUrl}/ontology/watermarks?organizationId=org-alpha&organization=org-beta`,
      { headers: { Authorization: 'Bearer tok-alice' } },
    );
    assert.equal(conflictRes.status, 400);

    const arrayParamRes = await fetch(
      `${harness.baseUrl}/ontology/watermarks?organizationId=org-alpha&organizationId=org-beta`,
      { headers: { Authorization: 'Bearer tok-alice' } },
    );
    assert.equal(arrayParamRes.status, 400);
  } finally {
    await harness.close();
  }
});

test('3. GET /ontology/watermarks serves O(1) listener-synchronized watermarks (0 change_commits scans), canonical weak ETag, 304 Not Modified, and rotates on commit/release/introspection advance (no-docker)', async () => {
  type DealBindings = OntologyBindings & {
    objects: { Deal: { id: string; name: string } };
    actions: Record<string, never>;
    functions: Record<string, never>;
  };

  const harness = await startInMemoryWatermarksGateway({
    'tok-alice': { owner: 'user:alice', scopes: ['ontology:read'], clientId: 'alice-cli' },
  });
  try {
    // 1. Initial 200 OK seeds commitListener scopes in 1 PG query and returns canonical weak ETag.
    const res1 = await fetch(`${harness.baseUrl}/ontology/watermarks`, {
      headers: { Authorization: 'Bearer tok-alice' },
    });
    assert.equal(res1.status, 200);
    assert.equal(res1.headers.get('cache-control'), 'private, no-cache');
    const etag1 = res1.headers.get('etag');
    assert.ok(etag1 && /^W\/"wm-[0-9a-f]{64}"$/.test(etag1), `Expected weak wm- ETag, got ${etag1}`);
    const body1 = (await res1.json()) as {
      ontology: string;
      release: string;
      definitionDigest: string;
      introspectionSeq: number;
      watermarks: Record<string, number>;
      maxCommitSeq: number;
      watermarkToken: string;
    };
    assert.equal(body1.ontology, 'WatermarkOps');
    assert.equal(body1.release, harness.state.activeRelease);
    assert.equal(body1.introspectionSeq, 0);
    assert.equal(body1.maxCommitSeq, 105);
    assert.equal(body1.watermarkToken, etag1);

    const expectedEtag1 = `W/"wm-${digest({
      ontology: body1.ontology,
      release: body1.release,
      definitionDigest: body1.definitionDigest,
      introspectionSeq: 0,
      organizationId: null,
      watermarks: {
        'org:org-alpha': 42,
        'shared:public': 7,
        'user:alice': 105,
      },
    })}"`;
    assert.equal(etag1, expectedEtag1);
    assert.equal(harness.state.changeCommitsPoolQueries, 1, 'initial seed queries change_commits once');

    // 2. Subsequent probes hit the live commitListener with 0 PG change_commits queries and return 304 Not Modified!
    const poolQueriesBefore = harness.state.changeCommitsPoolQueries;
    const res304Exact = await fetch(`${harness.baseUrl}/ontology/watermarks`, {
      headers: {
        Authorization: 'Bearer tok-alice',
        'If-None-Match': etag1,
      },
    });
    assert.equal(res304Exact.status, 304);
    assert.equal(res304Exact.headers.get('etag'), etag1);
    assert.equal(res304Exact.headers.get('cache-control'), 'private, no-cache');
    assert.equal(await res304Exact.text(), '');
    assert.equal(harness.state.changeCommitsPoolQueries, poolQueriesBefore, 'seeded commitListener performs 0 PG change_commits queries');

    // Comma-separated If-None-Match list also matches and returns 304
    const res304List = await fetch(`${harness.baseUrl}/ontology/watermarks`, {
      headers: {
        Authorization: 'Bearer tok-alice',
        'If-None-Match': `W/"wm-0000", ${etag1}, "other-tag"`,
      },
    });
    assert.equal(res304List.status, 304);

    // SDK getWatermarks({ ifNoneMatch }) returns null on 304 (both OntologyClient and TypedOntologyClient)
    const sdk = new OntologyClient({ baseUrl: harness.baseUrl, token: 'tok-alice' });
    const typedSdk = new TypedOntologyClient<DealBindings>(sdk);
    assert.equal(await sdk.getWatermarks({ ifNoneMatch: etag1 }), null);
    assert.equal(await typedSdk.getWatermarks({ ifNoneMatch: etag1 }), null);

    // 3. Advancing an UNRELATED tenant's commit watermark does NOT change Alice's ETag (still 304).
    harness.advanceCommitViaListener('user:bob', 1500);
    assert.equal(await sdk.getWatermarks({ ifNoneMatch: etag1 }), null);

    // 4. Advancing any of Alice's readable scopes immediately returns 200 with new watermarkToken & maxCommitSeq (still 0 PG change_commits queries!).
    harness.advanceCommitViaListener('org:org-alpha', 210);
    const updatedOnCommit = await sdk.getWatermarks({ ifNoneMatch: etag1 });
    assert.ok(updatedOnCommit !== null);
    assert.equal(updatedOnCommit.watermarks['org:org-alpha'], 210);
    assert.equal(updatedOnCommit.maxCommitSeq, 210);
    assert.notEqual(updatedOnCommit.watermarkToken, etag1);
    assert.equal(harness.state.changeCommitsPoolQueries, poolQueriesBefore, 'listener-updated watermark read performs 0 PG change_commits queries');
    assert.equal(await sdk.getWatermarks({ ifNoneMatch: updatedOnCommit.watermarkToken }), null);

    // 5. Advancing ontology release immediately invalidates prior watermarkToken and returns 200 with new release & definitionDigest.
    const nextPub = harness.publishInMemoryRelease(
      buildOntologyDoc('WatermarkOps', '2.0.0', 'Deal record v2'),
      '2.0.0',
    );
    const updatedOnRelease = await typedSdk.getWatermarks({ ifNoneMatch: updatedOnCommit.watermarkToken });
    assert.ok(updatedOnRelease !== null);
    assert.equal(updatedOnRelease.release, nextPub.release);
    assert.equal(updatedOnRelease.definitionDigest, nextPub.definitionDigest);
    assert.notEqual(updatedOnRelease.watermarkToken, updatedOnCommit.watermarkToken);
    assert.equal(await typedSdk.getWatermarks({ ifNoneMatch: updatedOnRelease.watermarkToken }), null);

    // 6. Advancing introspectionMutationSeq also rotates watermarkToken and returns 200.
    harness.bumpIntrospectionSeq();
    const updatedOnIntrospection = await sdk.getWatermarks({ ifNoneMatch: updatedOnRelease.watermarkToken });
    assert.ok(updatedOnIntrospection !== null);
    assert.equal(updatedOnIntrospection.introspectionSeq, 1);
    assert.notEqual(updatedOnIntrospection.watermarkToken, updatedOnRelease.watermarkToken);
  } finally {
    await harness.close();
  }
});

test('4. GET /ontology/watermarks coalesces concurrent HTTP polls over a single commitListener pg.Client without overlapping queries and returns 404 for unknown ontology (no-docker)', async () => {
  const harness = await startInMemoryWatermarksGateway({
    'tok-alice': { owner: 'user:alice', scopes: ['ontology:read'], clientId: 'alice-cli' },
  });
  try {
    const sdk = new OntologyClient({ baseUrl: harness.baseUrl, token: 'tok-alice' });

    // Unknown ?ontology= fails closed with 404 Not Found
    await assert.rejects(
      () => sdk.getWatermarks({ ontology: 'UnknownOntology' }),
      (err: unknown) => err instanceof OntologyHttpError && err.status === 404,
    );

    // Seed initial scopes first
    const initial = await sdk.getWatermarks();
    assert.equal(initial.maxCommitSeq, 105);

    // Replace fake listener query with a slow async barrier to prove 8 concurrent HTTP
    // GET /ontology/watermarks calls never overlap SELECT 1 on the single commitListener pg.Client.
    let inFlightListenerQueries = 0;
    let maxConcurrentListenerQueries = 0;
    const internalDb = harness.db as unknown as {
      commitListener: {
        connection: { stream: { ref: () => void; unref: () => void } };
        end: () => Promise<void>;
        query: (sql: string) => Promise<{ rows: unknown[]; rowCount: number }>;
      };
    };
    internalDb.commitListener.query = async () => {
      inFlightListenerQueries++;
      maxConcurrentListenerQueries = Math.max(maxConcurrentListenerQueries, inFlightListenerQueries);
      try {
        await new Promise<void>(resolve => setTimeout(resolve, 15));
        return { rows: [{ '?column?': 1 }], rowCount: 1 };
      } finally {
        inFlightListenerQueries--;
      }
    };

    const poolQueriesBeforeBurst = harness.state.changeCommitsPoolQueries;
    const responses = await Promise.all(
      Array.from({ length: 8 }, () => sdk.getWatermarks({ ifNoneMatch: initial.watermarkToken })),
    );
    assert.deepEqual(responses, Array(8).fill(null));
    assert.equal(
      maxConcurrentListenerQueries,
      1,
      'concurrent GET /ontology/watermarks polls must never execute overlapping queries on commitListener',
    );
    assert.equal(
      harness.state.changeCommitsPoolQueries,
      poolQueriesBeforeBurst,
      'concurrent seeded GET /ontology/watermarks burst performs 0 PG change_commits pool queries',
    );
  } finally {
    await harness.close();
  }
});
