import assert from 'node:assert/strict';
import { execFileSync, spawn } from 'node:child_process';
import { createHash, randomBytes, randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { tmpdir } from 'node:os';
import { join, relative, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { test } from 'node:test';
import pg from 'pg';
import { createHostApp } from '../apps/gateway/host.js';
import {
  computeHostFingerprint,
  createLicenseGate,
  createLicenseGateFromEnv,
  evaluateEntitlement,
  generateLicenseKeyPair,
  inspectLicense,
  issueLicense,
  LicenseGateError,
  verifyLicense,
} from '../apps/gateway/license-gate.js';
import {
  BundleCryptoError,
  generatePublisherKeyPair,
  generateRecipientKeyPair,
  inspectSealedBundle,
  parseSealedBundle,
  sealBundle,
  sealCommercialSolution,
  serializeSealedBundle,
  unsealBundle,
  unsealBundleToBuffer,
  unsealCommercialSolution,
  verifySealedBundle,
  WASM_CONTENT_TYPE,
} from '../apps/gateway/sealed-bundle.js';
import { readConfig } from '../packages/core/config.js';
import { Ontology } from '../packages/ontology/model.js';
import { fixture, principal } from './platform-fixture.js';

const DEV_RAW_TOKEN = 'commercial-test-token-0123456789abcdef';
const DEV_TOKEN = `Bearer ${DEV_RAW_TOKEN}`;
const MINIMAL_WASM_MODULE = Buffer.from([0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00]);

async function startHostServer(
  env: Awaited<ReturnType<typeof fixture>>,
  options?: Parameters<typeof createHostApp>[6],
) {
  const probe = createServer();
  probe.listen(0, '127.0.0.1');
  await once(probe, 'listening');
  const { port } = probe.address() as AddressInfo;
  await new Promise<void>(resolveClose => probe.close(() => resolveClose()));

  const publicUrl = `http://127.0.0.1:${port}`;
  const config = readConfig({
    DATABASE_URL: process.env.EIGOS_TEST_DATABASE_URL!,
    EIGOS_PG_SCHEMA: env.schema,
    EIGOS_AUTH_MODE: 'development',
    EIGOS_DEV_TOKEN: DEV_RAW_TOKEN,
    HOST: '127.0.0.1',
    PORT: String(port),
    PUBLIC_URL: publicUrl,
  });
  const host = createHostApp(
    config,
    env.db,
    { ...env.capabilities, projectTaskResult: result => result },
    env.model.document.id,
    async () => principal,
    undefined,
    options,
  );
  const server = host.app.listen(port, '127.0.0.1');
  await once(server, 'listening');
  return {
    baseUrl: publicUrl,
    close: () => new Promise<void>(resolveClose => server.close(() => resolveClose())),
  };
}

function listFilesRecursive(rootDir: string): string[] {
  const out: string[] = [];
  const walk = (dir: string) => {
    for (const entry of readdirSync(dir, { withFileTypes: true })) {
      const full = join(dir, entry.name);
      if (entry.isDirectory()) walk(full);
      else if (entry.isFile()) out.push(relative(rootDir, full).replaceAll('\\', '/'));
    }
  };
  walk(rootDir);
  return out.sort();
}

test('Layer 2A — offline mdn-license-v1 Ed25519 verification, key rotation, binding, grace, expiry & entitlements', () => {
  const keyV1 = generateLicenseKeyPair('mdn-2026-q1');
  const keyV2 = generateLicenseKeyPair('mdn-2026-q2');
  const hostFp = computeHostFingerprint({
    machineId: 'synthetic-machine-001',
    hostname: 'foundry-node-01',
    platform: 'linux',
    arch: 'x64',
    macAddresses: ['aa:bb:cc:dd:ee:01'],
  });
  // Deterministic across identical inputs
  assert.equal(
    hostFp,
    computeHostFingerprint({
      machineId: 'synthetic-machine-001',
      hostname: 'foundry-node-01',
      platform: 'linux',
      arch: 'x64',
      macAddresses: ['AA:BB:CC:DD:EE:01'],
    }),
  );

  const issuedAt = '2026-01-01T00:00:00.000Z';
  const expiresAt = '2026-06-01T00:00:00.000Z';
  const license = issueLicense(
    {
      customer: 'Acme Robotics',
      tenantId: 'tenant-acme',
      product: 'mdn-foundry',
      edition: 'enterprise',
      issuedAt,
      notBefore: issuedAt,
      expiresAt,
      gracePeriodHours: 48,
      entitlements: {
        pipelineBuilder: true,
        aiFde: false,
        machinery: true,
        multiOrg: true,
        maxOntologies: 5,
      },
      binding: {
        mode: 'strict',
        machineFingerprint: hostFp,
        clusterUid: 'cluster-acme-prod',
      },
    },
    keyV2.privateKeyPem,
    keyV2.keyId,
  );

  // Unverified inspection works cleanly
  const inspected = inspectLicense(license);
  assert.equal(inspected.verified, false);
  assert.equal(inspected.hasSignature, true);
  assert.equal(inspected.customer, 'Acme Robotics');

  const keyring = {
    keys: {
      [keyV1.keyId]: keyV1.publicKeyPem,
      [keyV2.keyId]: keyV2.publicKeyPem,
    },
    revokedKeyIds: [keyV1.keyId],
  };

  // Valid within active window with multi-key keyring
  const validRes = verifyLicense(license, keyring, {
    now: '2026-03-01T00:00:00.000Z',
    machineFingerprint: hostFp,
    clusterUid: 'cluster-acme-prod',
    expectedProduct: 'mdn-foundry',
  });
  assert.equal(validRes.valid, true);
  assert.equal(validRes.status, 'valid');
  assert.equal(validRes.readOnly, false);
  assert.equal(validRes.inGracePeriod, false);
  assert.equal(validRes.recommendedAccess, 'full');

  // Entitlement checks
  assert.equal(evaluateEntitlement(validRes, 'pipelineBuilder').allowed, true);
  assert.equal(evaluateEntitlement(validRes, 'aiFde').allowed, false);
  assert.equal(evaluateEntitlement(validRes, 'aiFde').reason, 'entitlement_disabled');
  assert.equal(evaluateEntitlement(validRes, 'maxOntologies', 3).allowed, true);
  assert.equal(evaluateEntitlement(validRes, 'maxOntologies', 6).allowed, false);
  assert.equal(evaluateEntitlement(validRes, 'maxOntologies', 6).reason, 'entitlement_limit_exceeded');
  assert.equal(evaluateEntitlement(validRes, 'unknownModule').allowed, false);

  // Grace period (24h past expiresAt, inside 48h grace window)
  const graceRes = verifyLicense(license, keyring, {
    now: '2026-06-02T00:00:00.000Z',
    machineFingerprint: hostFp,
    clusterUid: 'cluster-acme-prod',
  });
  assert.equal(graceRes.valid, true);
  assert.equal(graceRes.status, 'grace_period');
  assert.equal(graceRes.inGracePeriod, true);
  assert.equal(graceRes.readOnly, false);
  assert.equal(graceRes.recommendedAccess, 'grace_warning');

  // Expired past grace period -> read-only degradation
  const expiredRes = verifyLicense(license, keyring, {
    now: '2026-06-05T00:00:00.000Z',
    machineFingerprint: hostFp,
    clusterUid: 'cluster-acme-prod',
  });
  assert.equal(expiredRes.valid, false);
  assert.equal(expiredRes.status, 'expired');
  assert.equal(expiredRes.readOnly, true);
  assert.equal(expiredRes.recommendedAccess, 'read_only');

  // Strict machine fingerprint mismatch -> fail-closed
  const wrongHostRes = verifyLicense(license, keyring, {
    now: '2026-03-01T00:00:00.000Z',
    machineFingerprint: '0'.repeat(64),
    clusterUid: 'cluster-acme-prod',
  });
  assert.equal(wrongHostRes.valid, false);
  assert.equal(wrongHostRes.status, 'binding_mismatch');
  assert.equal(wrongHostRes.readOnly, false);
  assert.equal(wrongHostRes.recommendedAccess, 'deny');

  // Tampered payload -> invalid_signature even with valid key
  const tampered = { ...license, entitlements: { ...license.entitlements, aiFde: true } };
  const tamperedRes = verifyLicense(tampered, keyring, {
    now: '2026-03-01T00:00:00.000Z',
    machineFingerprint: hostFp,
    clusterUid: 'cluster-acme-prod',
  });
  assert.equal(tamperedRes.valid, false);
  assert.equal(tamperedRes.status, 'invalid_signature');

  // Revoked key rotation test: license signed with revoked v1 key must fail closed
  const revokedLicense = issueLicense(
    {
      customer: 'Acme Robotics',
      tenantId: 'tenant-acme',
      product: 'mdn-foundry',
      issuedAt,
      expiresAt,
      binding: { mode: 'unbound' },
    },
    keyV1.privateKeyPem,
    keyV1.keyId,
  );
  const revokedRes = verifyLicense(revokedLicense, keyring, { now: '2026-03-01T00:00:00.000Z' });
  assert.equal(revokedRes.valid, false);
  assert.equal(revokedRes.status, 'invalid_signature');
  assert.match(revokedRes.reason ?? '', /revoked_key_id/);

  // Advisory binding mode warns without denying
  const advisoryLicense = issueLicense(
    {
      customer: 'Acme Robotics',
      tenantId: 'tenant-acme',
      product: 'mdn-foundry',
      issuedAt,
      expiresAt,
      binding: { mode: 'advisory', machineFingerprint: hostFp },
    },
    keyV2.privateKeyPem,
    keyV2.keyId,
  );
  const advisoryRes = verifyLicense(advisoryLicense, keyring, {
    now: '2026-03-01T00:00:00.000Z',
    machineFingerprint: 'f'.repeat(64),
  });
  assert.equal(advisoryRes.valid, true);
  assert.equal(advisoryRes.bindingMatched, false);
  assert.ok(advisoryRes.warnings.includes('machine_fingerprint_mismatch_advisory'));

  // Unconfigured env returns undefined (transparent no-op)
  assert.equal(createLicenseGateFromEnv({}), undefined);
});

test('Layer 2A — Gateway HTTP enforcement: unconfigured no-op, grace, expired read-only, tamper/binding 403 & entitlements', async () => {
  const env = await fixture();
  try {
    // 1. Completely transparent when unconfigured
    {
      const srv = await startHostServer(env, { licenseGate: false });
      try {
        const statusRes = await fetch(`${srv.baseUrl}/license/status`, { headers: { Authorization: DEV_TOKEN } });
        assert.equal(statusRes.status, 200);
        const statusBody = await statusRes.json() as Record<string, unknown>;
        assert.equal(statusBody.configured, false);
        assert.equal(statusBody.status, 'unconfigured');

        const ontoRes = await fetch(`${srv.baseUrl}/ontology`, { headers: { Authorization: DEV_TOKEN } });
        assert.equal(ontoRes.status, 200);
      } finally {
        await srv.close();
      }
    }

    const keys = generateLicenseKeyPair('foundry-prod-2026');
    const hostFp = computeHostFingerprint({
      machineId: 'gateway-host-42',
      hostname: 'gw-1',
      platform: 'linux',
      arch: 'x64',
      macAddresses: ['02:00:00:00:00:42'],
    });

    const license = issueLicense(
      {
        customer: 'Globex Corp',
        tenantId: 'tenant-globex',
        product: 'mdn-foundry',
        edition: 'enterprise',
        issuedAt: '2026-01-01T00:00:00.000Z',
        notBefore: '2026-01-01T00:00:00.000Z',
        expiresAt: '2026-02-01T00:00:00.000Z',
        gracePeriodHours: 24,
        entitlements: {
          aiFde: false,
          pipelineBuilder: false,
          machinery: false,
          multiOrg: false,
          maxOntologies: 2,
        },
        binding: {
          mode: 'strict',
          machineFingerprint: hostFp,
        },
      },
      keys.privateKeyPem,
      keys.keyId,
    );

    let clockIso = '2026-01-15T00:00:00.000Z';
    const gate = createLicenseGate({
      required: true,
      license,
      publicKey: { keys: { [keys.keyId]: keys.publicKeyPem } },
      machineFingerprint: hostFp,
      now: () => clockIso,
    });
    assert.equal(gate.assertStartupAllowed().status, 'valid');

    const srv = await startHostServer(env, { licenseGate: gate });
    try {
      // 2. Valid window: GET /license/status safe non-secret payload + GET /ontology 200
      const licRes = await fetch(`${srv.baseUrl}/license/status`, { headers: { Authorization: DEV_TOKEN } });
      assert.equal(licRes.status, 200);
      const licJson = await licRes.json() as Record<string, unknown>;
      assert.equal(licJson.configured, true);
      assert.equal(licJson.status, 'valid');
      assert.equal(licJson.customer, 'Globex Corp');
      assert.equal('signature' in licJson, false);

      const ontoRes = await fetch(`${srv.baseUrl}/ontology`, { headers: { Authorization: DEV_TOKEN } });
      assert.equal(ontoRes.status, 200);

      // Module entitlement gating: disabled aiFde / pipelineBuilder / machinery / multiOrg -> 403
      const aiFdeRes = await fetch(`${srv.baseUrl}/workbench/aifde/chat`, {
        method: 'POST',
        headers: { Authorization: DEV_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ prompt: 'hello' }),
      });
      assert.equal(aiFdeRes.status, 403);
      const aiFdeBody = await aiFdeRes.json() as Record<string, unknown>;
      assert.equal(aiFdeBody.code, 'license_entitlement_denied');
      assert.equal(aiFdeBody.feature, 'aiFde');

      const pipelineRes = await fetch(`${srv.baseUrl}/ontology/services/register_pipeline`, {
        method: 'POST',
        headers: { Authorization: DEV_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({}),
      });
      assert.equal(pipelineRes.status, 403);
      assert.equal((await pipelineRes.json() as Record<string, unknown>).feature, 'pipelineBuilder');

      const machineryRes = await fetch(`${srv.baseUrl}/ontology/services/machinery_processes`, {
        method: 'POST',
        headers: { Authorization: DEV_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({}),
      });
      assert.equal(machineryRes.status, 403);
      assert.equal((await machineryRes.json() as Record<string, unknown>).feature, 'machinery');

      const multiOrgRes = await fetch(`${srv.baseUrl}/ontology/services/create_organization`, {
        method: 'POST',
        headers: { Authorization: DEV_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({}),
      });
      assert.equal(multiOrgRes.status, 403);
      assert.equal((await multiOrgRes.json() as Record<string, unknown>).feature, 'multiOrg');

      // 3. Grace period (12h past expiresAt, inside 24h grace)
      clockIso = '2026-02-01T12:00:00.000Z';
      const graceGet = await fetch(`${srv.baseUrl}/ontology`, { headers: { Authorization: DEV_TOKEN } });
      assert.equal(graceGet.status, 200);
      assert.equal(graceGet.headers.get('x-foundry-license-status'), 'grace_period');

      // 4. Expired past grace -> read-only degradation (GET & read queries 200; mutating POST 403 license_expired_read_only)
      clockIso = '2026-02-05T00:00:00.000Z';
      assert.equal(gate.assertStartupAllowed().status, 'expired'); // startup still permitted for read-only export

      const expiredGet = await fetch(`${srv.baseUrl}/ontology`, { headers: { Authorization: DEV_TOKEN } });
      assert.equal(expiredGet.status, 200);
      assert.equal(expiredGet.headers.get('x-foundry-license-status'), 'expired_read_only');

      const expiredQuery = await fetch(`${srv.baseUrl}/ontology/query`, {
        method: 'POST',
        headers: { Authorization: DEV_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ query: { type: 'TestRecord' } }),
      });
      assert.equal(expiredQuery.status, 200);

      const expiredMutateScenario = await fetch(`${srv.baseUrl}/ontology/scenarios`, {
        method: 'POST',
        headers: { Authorization: DEV_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ title: 'Blocked during expiry' }),
      });
      assert.equal(expiredMutateScenario.status, 403);
      const expiredMutateBody = await expiredMutateScenario.json() as Record<string, unknown>;
      assert.equal(expiredMutateBody.code, 'license_expired_read_only');
      assert.equal(expiredMutateBody.readOnly, true);

      const expiredMutateTask = await fetch(`${srv.baseUrl}/tasks`, {
        method: 'POST',
        headers: { Authorization: DEV_TOKEN, 'Content-Type': 'application/json' },
        body: JSON.stringify({ requestId: randomUUID(), message: 'blocked' }),
      });
      assert.equal(expiredMutateTask.status, 403);
      assert.equal((await expiredMutateTask.json() as Record<string, unknown>).code, 'license_expired_read_only');
    } finally {
      await srv.close();
    }

    // 5. Tampered license -> fail-closed 403 & startup refusal
    const tamperedGate = createLicenseGate({
      required: true,
      license: { ...license, customer: 'Evil Corp' },
      publicKey: keys.publicKeyPem,
      machineFingerprint: hostFp,
      now: () => '2026-01-15T00:00:00.000Z',
    });
    assert.throws(() => tamperedGate.assertStartupAllowed(), (err: unknown) => {
      assert.ok(err instanceof LicenseGateError);
      assert.equal(err.status, 'invalid_signature');
      return true;
    });
    const tamperedSrv = await startHostServer(env, { licenseGate: tamperedGate });
    try {
      const res = await fetch(`${tamperedSrv.baseUrl}/ontology`, { headers: { Authorization: DEV_TOKEN } });
      assert.equal(res.status, 403);
      assert.equal((await res.json() as Record<string, unknown>).code, 'license_invalid_signature');
    } finally {
      await tamperedSrv.close();
    }

    // 6. Strict machine fingerprint mismatch -> fail-closed 403 & startup refusal
    const mismatchGate = createLicenseGate({
      required: true,
      license,
      publicKey: keys.publicKeyPem,
      machineFingerprint: 'a'.repeat(64),
      now: () => '2026-01-15T00:00:00.000Z',
    });
    assert.throws(() => mismatchGate.assertStartupAllowed(), (err: unknown) => {
      assert.ok(err instanceof LicenseGateError);
      assert.equal(err.status, 'binding_mismatch');
      return true;
    });
    const mismatchSrv = await startHostServer(env, { licenseGate: mismatchGate });
    try {
      const res = await fetch(`${mismatchSrv.baseUrl}/ontology`, { headers: { Authorization: DEV_TOKEN } });
      assert.equal(res.status, 403);
      assert.equal((await res.json() as Record<string, unknown>).code, 'license_binding_mismatch');
    } finally {
      await mismatchSrv.close();
    }
  } finally {
    await env.close();
  }
});

test('Layer 2B — in-memory mdn-sealed-bundle-v1 unsealing (X25519 + KEK) & WASM-first commercial solution loader', () => {
  const publisher = generatePublisherKeyPair('pub-2026-01');
  const otherPublisher = generatePublisherKeyPair('pub-untrusted');
  const siteA = generateRecipientKeyPair('site-a');
  const siteB = generateRecipientKeyPair('site-b');
  const wrongRecipient = generateRecipientKeyPair('site-rogue');
  const kek = randomBytes(32);

  // 1. Dual-mode (X25519 multi-recipient + explicit KEK) bit-for-bit in-memory round-trip
  const secretPayload = randomBytes(4096);
  const sealed = sealBundle(secretPayload, {
    product: 'mdn-foundry',
    version: '0.18.0',
    customer: 'Acme Robotics',
    tenantId: 'tenant-acme',
    contentType: 'application/octet-stream',
    publisherKeyId: publisher.keyId,
    publisherPrivateKeyPem: publisher.privateKeyPem,
    recipients: [
      { recipientId: siteA.recipientId, publicKeyPem: siteA.publicKeyPem },
      { recipientId: siteB.recipientId, publicKeyPem: siteB.publicKeyPem },
      { recipientId: 'vault-kek', kek },
    ],
  });

  const inspected = inspectSealedBundle(sealed.bundle);
  assert.equal(inspected.verified, false);
  assert.equal(inspected.recipients.length, 3);
  assert.equal(inspected.customer, 'Acme Robotics');

  // Unseal with Site A X25519 private key (in-memory Buffer)
  const plainA = unsealBundleToBuffer(sealed.bundle, {
    publisherPublicKeys: { keys: { [publisher.keyId]: publisher.publicKeyPem } },
    recipientPrivateKeyPem: siteA.privateKeyPem,
    expectedCustomer: 'Acme Robotics',
    expectedProduct: 'mdn-foundry',
    expectedTenantId: 'tenant-acme',
    expectedVersion: '0.18.0',
  });
  assert.deepEqual(plainA, secretPayload);

  // Unseal with Site B X25519 private key
  const plainB = unsealBundleToBuffer(sealed.bundle, {
    publisherPublicKeys: publisher.publicKeyPem,
    recipientPrivateKeyPem: siteB.privateKeyPem,
  });
  assert.deepEqual(plainB, secretPayload);

  // Unseal with explicit KEK (hex string form)
  const plainKek = unsealBundleToBuffer(sealed.bundle, {
    publisherPublicKeys: publisher.publicKeyPem,
    kek: kek.toString('hex'),
  });
  assert.deepEqual(plainKek, secretPayload);

  // 2. Rejections BEFORE decryption (encrypt-then-sign fail-closed guarantees)
  // Tampered ciphertext byte -> rejected by verifySealedBundle / unsealBundle BEFORE decryption
  const tamperedCt = Buffer.from(sealed.bundle);
  tamperedCt[tamperedCt.length - 1] = (tamperedCt[tamperedCt.length - 1] ?? 0) ^ 0xff;
  const verifyTampered = verifySealedBundle(tamperedCt, { publisherPublicKeys: publisher.publicKeyPem });
  assert.equal(verifyTampered.valid, false);
  assert.equal(verifyTampered.code, 'CIPHERTEXT_DIGEST_MISMATCH');
  assert.throws(
    () => unsealBundle(tamperedCt, { publisherPublicKeys: publisher.publicKeyPem, recipientPrivateKeyPem: siteA.privateKeyPem }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'CIPHERTEXT_DIGEST_MISMATCH',
  );

  // Tampered envelope metadata -> INVALID_SIGNATURE
  const parsed = parseSealedBundle(sealed.bundle);
  const tamperedEnvelope = serializeSealedBundle({
    envelope: { ...parsed.envelope, customer: 'Other Corp' },
    ciphertext: parsed.ciphertext,
  });
  assert.throws(
    () => unsealBundle(tamperedEnvelope, { publisherPublicKeys: publisher.publicKeyPem, recipientPrivateKeyPem: siteA.privateKeyPem }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'INVALID_SIGNATURE',
  );

  // Wrong customer expectation -> CUSTOMER_MISMATCH
  assert.throws(
    () => unsealBundle(sealed.bundle, {
      publisherPublicKeys: publisher.publicKeyPem,
      recipientPrivateKeyPem: siteA.privateKeyPem,
      expectedCustomer: 'Wrong Customer',
    }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'CUSTOMER_MISMATCH',
  );

  // Wrong publisher key -> INVALID_SIGNATURE
  assert.throws(
    () => unsealBundle(sealed.bundle, {
      publisherPublicKeys: otherPublisher.publicKeyPem,
      recipientPrivateKeyPem: siteA.privateKeyPem,
    }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'INVALID_SIGNATURE',
  );

  // Wrong recipient key -> RECIPIENT_KEY_MISMATCH
  assert.throws(
    () => unsealBundle(sealed.bundle, {
      publisherPublicKeys: publisher.publicKeyPem,
      recipientPrivateKeyPem: wrongRecipient.privateKeyPem,
    }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'RECIPIENT_KEY_MISMATCH',
  );

  // Wrong KEK -> DEK_UNWRAP_FAILED
  assert.throws(
    () => unsealBundle(sealed.bundle, {
      publisherPublicKeys: publisher.publicKeyPem,
      kek: randomBytes(32),
    }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'DEK_UNWRAP_FAILED',
  );

  // 3. WASM-first commercial solution loader (in-memory Ontology + WASM component binaries)
  const model = new Ontology({
    id: 'CommercialSupplyChain',
    version: '1',
    objectTypes: [
      {
        apiName: 'Shipment',
        displayName: 'Shipment',
        description: 'Tracked commercial shipment',
        primaryKey: 'id',
        titleProperty: 'code',
        interfaces: {},
        properties: {
          id: { description: 'ID', required: true, schema: { type: 'string' } },
          code: { description: 'Code', required: true, schema: { type: 'string' } },
        },
      },
    ],
    linkTypes: [],
    interfaceTypes: [],
    functionTypes: [],
    actionTypes: [],
    dataSources: [],
  });
  const sealedSolution = sealCommercialSolution(
    {
      definition: {
        format: 'eigos-ontology-package-v1',
        ontology: 'CommercialSupplyChain',
        version: '1',
        digest: model.digest,
        document: model.document,
      },
      wasmComponents: [{ name: 'pricing-engine.wasm', bytes: MINIMAL_WASM_MODULE }],
      metadata: { channel: 'commercial-lts' },
    },
    {
      product: 'mdn-solution-supply-chain',
      version: '1.0.0',
      customer: 'Acme Robotics',
      tenantId: 'tenant-acme',
      publisherKeyId: publisher.keyId,
      publisherPrivateKeyPem: publisher.privateKeyPem,
      recipientPublicKeyPem: siteA.publicKeyPem,
      recipientId: siteA.recipientId,
    },
  );

  const loaded = unsealCommercialSolution(sealedSolution.bundle, {
    publisherPublicKeys: publisher.publicKeyPem,
    recipientPrivateKeyPem: siteA.privateKeyPem,
    expectedCustomer: 'Acme Robotics',
  });
  assert.equal(loaded.kind, 'solution');
  assert.equal(loaded.ontology.document.id, 'CommercialSupplyChain');
  assert.equal(loaded.definitionDigest, model.digest);
  const wasmComp = loaded.wasmComponents.get('pricing-engine.wasm');
  assert.ok(wasmComp);
  assert.deepEqual(wasmComp.bytes, MINIMAL_WASM_MODULE);
  assert.equal(wasmComp.sha256, createHash('sha256').update(MINIMAL_WASM_MODULE).digest('hex'));

  // Direct sealed WASM binary loading (`application/wasm`)
  const sealedWasm = sealBundle(MINIMAL_WASM_MODULE, {
    product: 'mdn-wasm-component',
    version: '1.0.0',
    customer: 'Acme Robotics',
    tenantId: 'tenant-acme',
    contentType: WASM_CONTENT_TYPE,
    publisherKeyId: publisher.keyId,
    publisherPrivateKeyPem: publisher.privateKeyPem,
    kek,
  });
  const loadedWasm = unsealCommercialSolution(sealedWasm.bundle, {
    publisherPublicKeys: publisher.publicKeyPem,
    kek,
  });
  assert.equal(loadedWasm.kind, 'wasm');
  assert.deepEqual(loadedWasm.wasmBytes, MINIMAL_WASM_MODULE);

  // Reject plaintext JS implementations inside commercial sealed solutions
  const disallowedJs = sealBundle(
    JSON.stringify({ format: 'mdn-commercial-solution-v1', implementationJs: 'export function register() {}' }),
    {
      product: 'mdn-solution-bad',
      version: '1.0.0',
      customer: 'Acme Robotics',
      tenantId: 'tenant-acme',
      contentType: 'application/vnd.mdn.solution+json',
      publisherKeyId: publisher.keyId,
      publisherPrivateKeyPem: publisher.privateKeyPem,
      kek,
    },
  );
  assert.throws(
    () => unsealCommercialSolution(disallowedJs.bundle, { publisherPublicKeys: publisher.publicKeyPem, kek }),
    (err: unknown) => err instanceof BundleCryptoError && err.code === 'DISALLOWED_PLAINTEXT_JS',
  );
});

test('Layer 1 — commercial stripped packaging (V8 bytecode + SEA blob + minified Workbench) & live /health smoke test', async () => {
  const workDir = await mkdtemp(join(tmpdir(), 'foundry-commercial-test-'));
  const packDir = join(workDir, 'pack');
  const deployDir = join(workDir, 'deploy');
  const schema = 'eigos_commercial_' + randomUUID().replaceAll('-', '');
  const dbUrl = process.env.EIGOS_TEST_DATABASE_URL!;
  assert.equal(new URL(dbUrl).hostname, '127.0.0.1');
  assert.equal(new URL(dbUrl).password, 'synthetic-only');

  let gateway: ReturnType<typeof spawn> | undefined;
  const db = new pg.Client({ connectionString: dbUrl });

  try {
    // 1. Run commercial packager into isolated temp directory
    const packStdout = execFileSync(
      process.execPath,
      [resolve('scripts/pack-commercial.mjs'), '--out-dir', packDir],
      { cwd: resolve('.'), encoding: 'utf8' },
    );
    const packSummary = JSON.parse(packStdout) as Record<string, unknown>;
    assert.equal(packSummary.ok, true);
    assert.equal(packSummary.forbiddenFiles, 0);

    const manifest = JSON.parse(readFileSync(join(packDir, 'commercial-manifest.json'), 'utf8')) as {
      format: string;
      engineBundle: { readableEngineJsFiles: number; bytecodeBytes: number; seaBlobBytes: number };
      audit: { stage: { forbiddenFiles: number }; archive: { forbiddenFiles: number } };
      archive: { file: string; sha256: string };
    };
    assert.equal(manifest.format, 'mdn-foundry-commercial-pack-v1');
    assert.equal(manifest.engineBundle.readableEngineJsFiles, 0);
    assert.ok(manifest.engineBundle.bytecodeBytes > 0);
    assert.ok(manifest.engineBundle.seaBlobBytes > 0);
    assert.equal(manifest.audit.stage.forbiddenFiles, 0);
    assert.equal(manifest.audit.archive.forbiddenFiles, 0);

    // 2. Extract tarball into completely clean deploy directory (zero node_modules, zero repo files)
    const archivePath = join(packDir, manifest.archive.file);
    assert.ok(existsSync(archivePath));
    execFileSync('mkdir', ['-p', deployDir]);
    execFileSync('tar', ['-xzf', archivePath, '-C', deployDir]);

    const deployedFiles = listFilesRecursive(deployDir);
    assert.ok(deployedFiles.includes('bin/foundry-engine'));
    assert.ok(deployedFiles.includes('bin/foundry-engine.jsc'));
    assert.ok(deployedFiles.includes('sea/foundry-engine.sea.blob'));
    assert.ok(deployedFiles.includes('implementation.json'));
    assert.ok(deployedFiles.includes('workbench/index.html'));
    assert.ok(deployedFiles.includes('workbench/core.js'));
    assert.ok(deployedFiles.includes('workbench/workbench.css'));

    // Strictly verify ZERO forbidden files exist on customer disk
    for (const file of deployedFiles) {
      assert.equal(file.endsWith('.d.ts'), false, `Unexpected .d.ts: ${file}`);
      assert.equal(file.endsWith('.ts'), false, `Unexpected .ts: ${file}`);
      assert.equal(file.endsWith('.map'), false, `Unexpected .map: ${file}`);
      assert.equal(file.endsWith('.rs'), false, `Unexpected .rs: ${file}`);
      assert.equal(file.includes('.test.'), false, `Unexpected test file: ${file}`);
      assert.equal(file.startsWith('tests/'), false, `Unexpected tests dir: ${file}`);
      assert.equal(file.includes('mdn-foundry-native-src'), false, `Unexpected native src: ${file}`);
      if (/\.(js|mjs|cjs)$/.test(file)) {
        assert.ok(file.startsWith('workbench/'), `Unexpected readable JS outside workbench/: ${file}`);
      }
    }

    // Verify bytecode container header
    const jscHeader = readFileSync(join(deployDir, 'bin/foundry-engine.jsc')).subarray(0, 8).toString('ascii');
    assert.equal(jscHeader, 'MDNJSC01');

    // Verify Workbench assets are minified (strictly smaller, dev header comments stripped)
    const srcGraph = readFileSync(resolve('apps/ontology-workbench/graph-canvas.js'), 'utf8');
    const minGraph = readFileSync(join(deployDir, 'workbench/graph-canvas.js'), 'utf8');
    assert.ok(minGraph.length < srcGraph.length * 0.75, 'Expected minified graph-canvas.js to be >25% smaller');
    assert.equal(minGraph.includes('Zero-SVG 60fps HiDPI'), false, 'Expected dev comments stripped from minified JS');

    const srcCss = readFileSync(resolve('apps/ontology-workbench/workbench.css'), 'utf8');
    const minCss = readFileSync(join(deployDir, 'workbench/workbench.css'), 'utf8');
    assert.ok(minCss.length < srcCss.length * 0.85, 'Expected minified workbench.css to be smaller');
    assert.ok(statSync(join(deployDir, 'sea/foundry-engine.sea.blob')).size > 1024);

    // 3. Smoke-start the commercial sourceless V8 bytecode executable against synthetic Postgres
    await db.connect();
    const model = new Ontology({
      id: 'CommercialSmoke',
      version: '1',
      objectTypes: [],
      linkTypes: [],
      interfaceTypes: [],
      functionTypes: [],
      actionTypes: [],
      dataSources: [],
    });
    await writeFile(
      join(deployDir, 'definition.json'),
      JSON.stringify({
        format: 'eigos-ontology-package-v1',
        ontology: 'CommercialSmoke',
        version: '1',
        digest: model.digest,
        document: model.document,
      }),
    );
    const manifestPath = join(deployDir, 'installation.json');
    await writeFile(
      manifestPath,
      JSON.stringify({
        format: 'ontology-installation-v1',
        definition: 'definition.json',
        definitionDigest: model.digest,
      }),
    );

    const probe = createServer();
    probe.listen(0, '127.0.0.1');
    await once(probe, 'listening');
    const port = (probe.address() as AddressInfo).port;
    await new Promise<void>(resolveClose => probe.close(() => resolveClose()));
    const publicUrl = `http://127.0.0.1:${port}`;

    const runEnv = {
      ...process.env,
      DATABASE_URL: dbUrl,
      EIGOS_PG_SCHEMA: schema,
      FOUNDRY_SOLUTION_MANIFEST: manifestPath,
      FOUNDRY_WORKBENCH_DIR: join(deployDir, 'workbench'),
      HOST: '127.0.0.1',
      PORT: String(port),
      PUBLIC_URL: publicUrl,
      EIGOS_AUTH_MODE: 'development',
      EIGOS_DEV_TOKEN: DEV_RAW_TOKEN,
    };

    // Initialize & publish using the commercial V8 bytecode executable!
    const binPath = join(deployDir, 'bin/foundry-engine');
    execFileSync(process.execPath, [binPath, 'initialize'], { cwd: deployDir, env: runEnv, encoding: 'utf8' });
    execFileSync(process.execPath, [binPath, 'publish'], { cwd: deployDir, env: runEnv, encoding: 'utf8' });

    // Verify fail-closed startup refusal when FOUNDRY_LICENSE_REQUIRED=1 and license is tampered
    const licenseKeys = generateLicenseKeyPair('smoke-2026');
    const badLicensePath = join(deployDir, 'tampered-license.json');
    const badLic = {
      ...issueLicense(
        {
          customer: 'Smoke Test',
          tenantId: 'tenant-smoke',
          expiresAt: '2030-01-01T00:00:00.000Z',
          binding: { mode: 'unbound' },
        },
        licenseKeys.privateKeyPem,
        licenseKeys.keyId,
      ),
      customer: 'Tampered Customer',
    };
    await writeFile(badLicensePath, JSON.stringify(badLic));
    assert.throws(
      () =>
        execFileSync(process.execPath, [binPath, 'gateway'], {
          cwd: deployDir,
          env: {
            ...runEnv,
            FOUNDRY_LICENSE_REQUIRED: '1',
            FOUNDRY_LICENSE_FILE: badLicensePath,
            FOUNDRY_LICENSE_PUBLIC_KEY: licenseKeys.publicKeyPem,
          },
          stdio: 'pipe',
          timeout: 10000,
        }),
      /Commercial license verification failed \(invalid_signature/,
    );

    // Now start with a valid Ed25519 commercial license and verify /health & /workbench/ return 200!
    const goodLicensePath = join(deployDir, 'valid-license.json');
    await writeFile(
      goodLicensePath,
      JSON.stringify(
        issueLicense(
          {
            customer: 'Smoke Test',
            tenantId: 'tenant-smoke',
            product: 'mdn-foundry',
            expiresAt: '2030-01-01T00:00:00.000Z',
            binding: { mode: 'unbound' },
          },
          licenseKeys.privateKeyPem,
          licenseKeys.keyId,
        ),
      ),
    );

    gateway = spawn(process.execPath, [binPath, 'gateway'], {
      cwd: deployDir,
      env: {
        ...runEnv,
        FOUNDRY_LICENSE_REQUIRED: '1',
        FOUNDRY_LICENSE_FILE: goodLicensePath,
        FOUNDRY_LICENSE_PUBLIC_KEY: licenseKeys.publicKeyPem,
      },
      stdio: ['ignore', 'pipe', 'pipe'],
    });
    let logs = '';
    gateway.stdout?.on('data', (chunk: Buffer) => { logs += chunk.toString(); });
    gateway.stderr?.on('data', (chunk: Buffer) => { logs += chunk.toString(); });

    let ready = false;
    for (let i = 0; i < 100; i++) {
      if (gateway.exitCode !== null) throw new Error(`Commercial gateway exited early (${gateway.exitCode}): ${logs}`);
      const ok = await fetch(`${publicUrl}/health`).then(r => r.ok, () => false);
      if (ok) { ready = true; break; }
      await delay(100);
    }
    assert.equal(ready, true, `Commercial gateway failed to start: ${logs}`);

    const healthRes = await fetch(`${publicUrl}/health`);
    assert.equal(healthRes.status, 200);
    const healthJson = await healthRes.json() as Record<string, unknown>;
    assert.equal(healthJson.status, 'ok');
    assert.equal(healthJson.backend, 'postgres');

    const wbHtmlRes = await fetch(`${publicUrl}/workbench/`);
    assert.equal(wbHtmlRes.status, 200);
    const wbHtml = await wbHtmlRes.text();
    assert.match(wbHtml, /CommercialSmoke/);
    assert.match(wbHtml, /\/workbench\/build\/[a-f0-9]{64}\/core\.js/);
  } finally {
    if (gateway && gateway.exitCode === null && gateway.signalCode === null) {
      const exited = once(gateway, 'exit');
      gateway.kill('SIGTERM');
      await exited;
    }
    await db.query(`DROP SCHEMA IF EXISTS "${schema}" CASCADE`).catch(() => {});
    await db.end().catch(() => {});
    await rm(workDir, { recursive: true, force: true });
  }
});
