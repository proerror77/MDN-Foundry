import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import http from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { createHostApp } from '../apps/gateway/host.js';
import { configSchema } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import type { OntologyDocument } from '../packages/ontology/schema.js';
import { Access, businessGrants, setGrants } from '../packages/runtime/access.js';
import { initializeActionUndo } from '../packages/runtime/action-journal.js';
import { assembleRuntime } from '../packages/runtime/assembly.js';
import { initializeAutomation } from '../packages/runtime/automation.js';
import { Database } from '../packages/runtime/database.js';
import { initializeDatabase } from '../packages/runtime/schema.js';
import { initializeEffects } from '../packages/runtime/effects.js';
import { ExecutionTrace, initializeExecutionTrace } from '../packages/runtime/execution-trace.js';
import { Metadata } from '../packages/runtime/metadata.js';
import {
  buildMerchantAgentCard,
  canonicalTermsDigest,
  generateMerchantKeyPair,
  ONTOLOGY_CONTRACT_EXTENSION_URI,
  readAgentCardContracts,
  recordReceiptVerificationTrace,
  signCommitmentReceipt,
  verifyCommitmentReceipt,
} from '../packages/runtime/network-federation.js';
import { Objects } from '../packages/runtime/objects.js';
import { initializeScenarioLifecycle } from '../packages/runtime/scenarios.js';
import { Tasks } from '../packages/runtime/tasks.js';
import { principal } from './platform-fixture.js';

const text = { type: 'string' };
const sha256 = { type: 'string', pattern: '^[a-f0-9]{64}$' };

function contractDocument(): OntologyDocument {
  const commitmentParam = {
    type: 'object',
    properties: {
      commitment: { type: 'object', properties: { type: text, id: text }, required: ['type', 'id'], additionalProperties: false },
      approval: {
        type: 'object',
        properties: { termsDigest: sha256, approvedAt: { type: 'string', format: 'date-time' } },
        required: ['termsDigest', 'approvedAt'],
        additionalProperties: false,
      },
    },
    required: ['commitment', 'approval'],
    additionalProperties: false,
  };
  return {
    id: 'FederationContract',
    version: '1',
    interfaceTypes: [
      {
        apiName: 'Commitment',
        description: 'Federated commitment interface',
        properties: {
          state: { description: 'State', schema: { type: 'string', enum: ['offered', 'confirmed', 'canceled'] }, required: true },
          termsDigest: { description: 'Terms digest', schema: sha256, required: true },
        },
        optionalProperties: [],
        links: {},
        actions: {
          confirm: { parameters: commitmentParam, objectParameters: { commitment: 'Commitment' }, required: true },
        },
      },
    ],
    objectTypes: [],
    linkTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  };
}

function wave4Document(contract: OntologyDocument): OntologyDocument {
  const contractDigest = new Ontology(contract).digest;
  const confirmParams = {
    type: 'object',
    properties: {
      booking: { type: 'object', properties: { type: text, id: text }, required: ['type', 'id'], additionalProperties: false },
      approval: {
        type: 'object',
        properties: { termsDigest: sha256, approvedAt: { type: 'string', format: 'date-time' } },
        required: ['termsDigest', 'approvedAt'],
        additionalProperties: false,
      },
    },
    required: ['booking', 'approval'],
    additionalProperties: false,
  };
  return {
    id: 'WaveFour',
    version: '1',
    imports: [
      { ontology: contract.id, version: contract.version, digest: contractDigest, namespace: 'Fed', document: contract },
    ],
    interfaceTypes: [],
    objectTypes: [
      {
        apiName: 'FederatedBooking',
        displayName: 'Federated Booking',
        description: 'Booking implementing FedCommitment',
        primaryKey: 'id',
        titleProperty: 'name',
        interfaces: {
          FedCommitment: {
            properties: { state: 'state', termsDigest: 'termsDigest' },
            links: {},
            actions: {
              confirm: { action: 'ConfirmFederatedBooking', parameters: { commitment: 'booking', approval: 'approval' } },
            },
          },
        },
        properties: {
          id: { description: 'id', schema: text, required: true },
          name: { description: 'name', schema: text, required: true },
          state: { description: 'state', schema: { type: 'string', enum: ['offered', 'confirmed', 'canceled'] }, required: true },
          termsDigest: { description: 'termsDigest', schema: sha256, required: true },
        },
      },
    ],
    linkTypes: [],
    functionTypes: [
      {
        apiName: 'confirmFederatedBooking',
        description: 'Confirm a federated booking.',
        parameters: confirmParams,
        returns: { type: 'object', properties: { type: text, id: text }, required: ['type', 'id'], additionalProperties: false },
        edits: true,
        dependencies: { objectTypes: ['FederatedBooking'] },
      },
    ],
    actionTypes: [
      {
        apiName: 'ConfirmFederatedBooking',
        description: 'Confirm a federated booking.',
        parameters: confirmParams,
        objectParameters: { booking: 'FederatedBooking' },
        submissionCriteria: [],
        function: 'confirmFederatedBooking',
      },
    ],
    dataSources: [],
  };
}

async function wave4Fixture() {
  const url = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(url).hostname, '127.0.0.1');
  const schema = 'eigos_wave4_' + randomUUID().replaceAll('-', '');
  const db = new Database(url, schema);
  const close = async () => {
    try { await db.query('DROP SCHEMA IF EXISTS ' + db.schema + ' CASCADE'); } finally { await db.close(); }
  };
  try {
    await initializeDatabase(db);
    await initializeActionUndo(db);
    await initializeEffects(db);
    await initializeAutomation(db);
    await initializeScenarioLifecycle(db);
    await initializeExecutionTrace(db);

    const contract = contractDocument();
    const contractDigest = new Ontology(contract).digest;
    const doc = wave4Document(contract);
    const metadata = new Metadata(db, doc.id);

    const capabilities = {
      ...assembleRuntime(
        db,
        doc.functionTypes,
        new Map([
          ['confirmFederatedBooking', async (raw, context) => {
            const { booking, approval } = raw as { booking: { type: string; id: string }; approval: { termsDigest: string } };
            return context.edit!(booking, async graph => {
              const current = await graph.read(booking);
              assert.equal(current.properties.termsDigest, approval.termsDigest);
              await graph.edit(booking, current.revision, { state: 'confirmed' });
            });
          }],
        ]),
        new Map(),
      ),
      projectTaskResult: (x: unknown) => x,
    };

    await setGrants(db, 'publisher', [{ resource: doc.id, permission: 'manage_definition' }]);
    const publisher = await Access.load(db, { owner: 'publisher', scopes: [] });
    const model = await metadata.publish(doc, capabilities, publisher);
    await setGrants(db, principal.owner, businessGrants(model, true));
    const access = await Access.load(db, principal);
    return { db, schema, metadata, capabilities, model, access, contractDigest, close };
  } catch (error) {
    await close();
    throw error;
  }
}

test('P5B.1: A2A Agent Card advertises Ontology contracts and structured InterfaceActionCall enforces contractDigest through Tasks/Actions', async () => {
  const f = await wave4Fixture();
  const token = randomUUID() + randomUUID();
  let server: http.Server | undefined;
  try {
    const graph = new Objects(f.db, f.model, f.access);
    const terms = { city: 'Shanghai', partySize: 4, restaurant: 'Bund Bistro', date: '2026-12-20', time: '19:00' };
    const tDigest = canonicalTermsDigest(terms);
    // Canonical digest is invariant to object key order!
    assert.equal(
      tDigest,
      canonicalTermsDigest({ time: '19:00', date: '2026-12-20', restaurant: 'Bund Bistro', partySize: 4, city: 'Shanghai' }),
    );
    const bookingRef = { type: 'FederatedBooking', id: 'fb-1' };
    await graph.create(bookingRef, { id: 'fb-1', name: 'Bund Bistro', state: 'offered', termsDigest: tDigest });

    const { app } = createHostApp(
      configSchema.parse({
        DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL,
        EIGOS_AUTH_MODE: 'development',
        EIGOS_DEV_TOKEN: token,
        PUBLIC_URL: 'http://127.0.0.1',
      }),
      f.db,
      f.capabilities,
      'WaveFour',
      async () => principal,
    );
    server = app.listen(0, '127.0.0.1');
    await new Promise<void>((resolve, reject) => server!.once('listening', resolve).once('error', reject));
    const baseUrl = `http://127.0.0.1:${(server!.address() as AddressInfo).port}`;

    // 1. /.well-known/agent-card.json advertises FederationContract with exact digest and interfaces.
    const cardRes = await fetch(`${baseUrl}/.well-known/agent-card.json`);
    assert.equal(cardRes.status, 200);
    const cardJson = (await cardRes.json()) as Record<string, unknown>;
    const contracts = readAgentCardContracts(cardJson);
    assert.equal(contracts.length, 1);
    assert.equal(contracts[0]!.id, 'FederationContract');
    assert.equal(contracts[0]!.version, '1');
    assert.equal(contracts[0]!.digest, f.contractDigest);
    assert.equal(contracts[0]!.namespace, 'Fed');
    assert.deepEqual(contracts[0]!.interfaces, ['Commitment']);

    const sendA2a = async (messageId: string, data: Record<string, unknown>) => {
      const res = await fetch(`${baseUrl}/a2a`, {
        method: 'POST',
        headers: {
          'content-type': 'application/json',
          authorization: `Bearer ${token}`,
          'a2a-version': '1.0',
        },
        body: JSON.stringify({
          jsonrpc: '2.0',
          id: messageId,
          method: 'SendMessage',
          params: {
            message: {
              messageId,
              role: 'ROLE_USER',
              parts: [{ data }],
            },
          },
        }),
      });
      return res.json() as Promise<{ result?: { task?: { id: string } }; error?: { message: string } }>;
    };

    // 2. Mismatched contractDigest is rejected before creating a task.
    const badDigestRes = await sendA2a('msg-bad-digest', {
      kind: 'ontology.interface_action_call',
      contractDigest: '0'.repeat(64),
      interface: 'Commitment',
      action: 'confirm',
      object: bookingRef,
      input: { commitment: bookingRef, approval: { termsDigest: tDigest, approvedAt: '2026-12-01T10:00:00.000Z' } },
      termsDigest: tDigest,
    });
    assert.ok(badDigestRes.error, 'Mismatched contractDigest must fail');
    assert.match(badDigestRes.error.message, /contract digest/i);

    // 3. Mismatched approval.termsDigest vs call termsDigest is rejected.
    const badApprovalRes = await sendA2a('msg-bad-approval', {
      kind: 'ontology.interface_action_call',
      contractDigest: f.contractDigest,
      interface: 'Commitment',
      action: 'confirm',
      object: bookingRef,
      input: { commitment: bookingRef, approval: { termsDigest: 'f'.repeat(64), approvedAt: '2026-12-01T10:00:00.000Z' } },
      termsDigest: tDigest,
    });
    assert.ok(badApprovalRes.error, 'Mismatched approval.termsDigest must fail');

    // 4. Valid InterfaceActionCall submits through Tasks with resolved FedCommitment.confirm -> ConfirmFederatedBooking!
    const okRes = await sendA2a('msg-valid-call', {
      kind: 'ontology.interface_action_call',
      contractDigest: f.contractDigest,
      interface: 'Commitment',
      action: 'confirm',
      object: bookingRef,
      input: { commitment: bookingRef, approval: { termsDigest: tDigest, approvedAt: '2026-12-01T10:00:00.000Z' } },
      termsDigest: tDigest,
    });
    assert.equal(okRes.error, undefined, JSON.stringify(okRes));
    const taskId = okRes.result?.task?.id;
    assert.ok(taskId);

    const tasks = new Tasks(f.db, f.metadata);
    const task = await tasks.get(principal, taskId);
    assert.equal(task.input.actionInvocation?.action.interface?.type, 'FedCommitment');
    assert.equal(task.input.actionInvocation?.action.interface?.action, 'confirm');

    // Executing the resolved Interface Action updates the booking state!
    const resolved = f.model.resolveAction(bookingRef, 'FedCommitment', 'confirm', {
      commitment: bookingRef,
      approval: { termsDigest: tDigest, approvedAt: '2026-12-01T10:00:00.000Z' },
    });
    await f.capabilities.actions.apply(f.access, f.model, resolved.action, resolved.input, 'req-fed-confirm');
    assert.equal((await graph.read(bookingRef)).properties.state, 'confirmed');
  } finally {
    await new Promise<void>(resolve => (server ? server.close(() => resolve()) : resolve()));
    await f.close();
  }
});

test('P5B.2: JWS/Ed25519 receipt verification enforces JWKS source, expiration, termsDigest binding, and records execution_trace evidence', async () => {
  const f = await wave4Fixture();
  const keys = await generateMerchantKeyPair('merchant-ed25519-k1', 'EdDSA');
  const rogueKeys = await generateMerchantKeyPair('rogue-k1', 'EdDSA');
  const jwksServer = http.createServer((req, res) => {
    if (req.url === '/.well-known/jwks.json') {
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(keys.jwks));
      return;
    }
    res.writeHead(404).end();
  });
  await new Promise<void>(resolve => jwksServer.listen(0, '127.0.0.1', resolve));
  const jwksUri = `http://127.0.0.1:${(jwksServer.address() as AddressInfo).port}/.well-known/jwks.json`;

  try {
    // Merchant Agent Card declares contract + jwksUri cleanly.
    const merchantCard = buildMerchantAgentCard({
      name: 'Bund Bistro Agent',
      description: 'Synthetic restaurant merchant agent',
      url: 'http://127.0.0.1/merchant/a2a',
      contracts: [{
        id: 'FederationContract',
        version: '1',
        digest: f.contractDigest,
        interfaces: ['Commitment'],
        jwksUri,
      }],
    });
    const parsedContracts = readAgentCardContracts(JSON.parse(JSON.stringify(merchantCard)));
    assert.equal(parsedContracts.length, 1);
    assert.equal(parsedContracts[0]!.jwksUri, jwksUri);
    assert.equal(
      merchantCard.capabilities?.extensions.some(e => e.uri === ONTOLOGY_CONTRACT_EXTENSION_URI),
      true,
    );

    const termsDigest = canonicalTermsDigest({ restaurant: 'Bund Bistro', date: '2026-12-20', time: '19:00', partySize: 4 });
    const now = new Date('2026-12-01T10:00:00.000Z');
    const signed = await signCommitmentReceipt(
      {
        step: 'confirm',
        merchantRef: 'BB-20261220-001',
        termsDigest,
        observedAt: '2026-12-01T10:00:00.000Z',
        contractDigest: f.contractDigest,
      },
      keys.privateJwk,
      { kid: keys.kid, alg: 'EdDSA', issuer: 'https://merchant.bundbistro.test', expiresInSeconds: 600, now },
    );

    // 0. Plain HTTP jwksUri is rejected without explicit allowLoopbackHttp, and metadata/private IPs are always blocked!
    await assert.rejects(
      verifyCommitmentReceipt(signed, {
        expectedTermsDigest: termsDigest,
        jwksUri,
        now: new Date('2026-12-01T10:02:00.000Z'),
      }),
      /HTTPS/i,
    );
    await assert.rejects(
      verifyCommitmentReceipt(signed, {
        expectedTermsDigest: termsDigest,
        jwksUri: 'http://169.254.169.254/latest/meta-data/jwks.json',
        allowLoopbackHttp: true,
        now: new Date('2026-12-01T10:02:00.000Z'),
      }),
      /loopback|allowed public networks/i,
    );

    // 1. Valid Ed25519 signature + live JWKS URI + matching termsDigest & contractDigest succeeds!
    const verified = await verifyCommitmentReceipt(signed, {
      expectedTermsDigest: termsDigest,
      expectedStep: 'confirm',
      expectedContractDigest: f.contractDigest,
      expectedIssuer: 'https://merchant.bundbistro.test',
      jwksUri,
      allowLoopbackHttp: true,
      now: new Date('2026-12-01T10:02:00.000Z'),
    });
    assert.equal(verified.verified, true);
    assert.equal(verified.keyId, 'merchant-ed25519-k1');
    assert.equal(verified.alg, 'EdDSA');
    assert.equal(verified.issuer, 'https://merchant.bundbistro.test');

    // 2. Write verification evidence to append-only execution_trace and read it back!
    const tasks = new Tasks(f.db, f.metadata);
    const task = await tasks.submit(principal, { requestId: 'req-trace-receipt', message: 'Record merchant receipt' });
    await recordReceiptVerificationTrace(
      f.db,
      { owner: principal.owner, release: f.model.release, projection: f.model.projection, taskId: task.id },
      verified,
      'https://merchant.bundbistro.test',
    );
    const trace = await new ExecutionTrace(f.db, f.metadata).read(f.access, 'WaveFour', { taskId: task.id });
    const receiptEvent = trace.events.find(ev => ev.kind === 'commitment-receipt');
    assert.ok(receiptEvent, 'commitment-receipt audit event persisted in execution_trace');
    assert.equal(receiptEvent.merchantRef, 'BB-20261220-001');
    assert.equal(receiptEvent.termsDigest, termsDigest);
    assert.equal(receiptEvent.keyId, 'merchant-ed25519-k1');

    // 3. Expired JWS is rejected.
    await assert.rejects(
      verifyCommitmentReceipt(signed, {
        expectedTermsDigest: termsDigest,
        jwksUri,
        allowLoopbackHttp: true,
        now: new Date('2026-12-01T10:15:00.000Z'),
      }),
      /verification failed|exp/i,
    );

    // 4. Tampered outer termsDigest / merchantRef is rejected.
    await assert.rejects(
      verifyCommitmentReceipt({ ...signed, merchantRef: 'TAMPERED-REF' }, {
        expectedTermsDigest: termsDigest,
        jwksUri,
        allowLoopbackHttp: true,
        now,
      }),
      /do not match signed JWS claims/i,
    );

    // 5. Wrong expectedTermsDigest is rejected.
    await assert.rejects(
      verifyCommitmentReceipt(signed, {
        expectedTermsDigest: 'e'.repeat(64),
        jwksUri,
        allowLoopbackHttp: true,
        now,
      }),
      /termsDigest does not match/i,
    );

    // 6. Signature from untrusted rogue key is rejected against merchant JWKS.
    const rogueSigned = await signCommitmentReceipt(
      { step: 'confirm', merchantRef: 'BB-ROGUE', termsDigest, observedAt: '2026-12-01T10:00:00.000Z' },
      rogueKeys.privateJwk,
      { kid: rogueKeys.kid, alg: 'EdDSA', now },
    );
    await assert.rejects(
      verifyCommitmentReceipt(rogueSigned, { expectedTermsDigest: termsDigest, jwksUri, allowLoopbackHttp: true, now }),
      /verification failed/i,
    );
  } finally {
    await new Promise<void>(resolve => jwksServer.close(() => resolve()));
    await f.close();
  }
});
