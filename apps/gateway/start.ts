import { existsSync, readFileSync } from 'node:fs';
import { readFile } from 'node:fs/promises';
import { isAbsolute } from 'node:path';
import type { Database } from '../../packages/runtime/database.js';
import type { Installation, InstalledRuntime } from '../../packages/runtime/installation.js';
import { loadInstallation } from '../../packages/runtime/installation.js';
import { assembleRuntime } from '../../packages/runtime/assembly.js';
import { ComponentFunctions } from '../../packages/runtime/component-functions.js';
import { computeOntologyRuntimeId } from '../../packages/runtime/runtime-id.js';
import type { AgentDriver } from '../../packages/runtime/agent.js';
import { readConfig, type Config } from '../../packages/core/config.js';
import { foundryEnv } from '../../packages/core/env-compat.js';
import { createMetricsHandler, type MetricsHttpResponse } from '../../packages/core/metrics.js';
import { assertOwnerIsolation } from '../../packages/runtime/owner-isolation.js';
import { checkInstallation, openInstallation } from '../../packages/runtime/open-installation.js';
import { createHostApp, type HostAppOptions } from './host.js';
import { createLicenseGateFromEnv } from './license-gate.js';
import {
  BundleCryptoError,
  SEALED_BUNDLE_MAGIC,
  unsealCommercialSolution,
  type PublisherPublicKeysInput,
  type UnsealBundleOptions,
  type UnsealedCommercialSolution,
} from './sealed-bundle.js';

const deterministicDriver: AgentDriver = {
  model: 'unconfigured',
  async run() {
    throw new Error('This installation requires an AgentDriver for model tasks');
  },
};

function loadTextOrInline(value: string): string {
  const trimmed = value.trim();
  if (!trimmed.startsWith('-----BEGIN') && !trimmed.startsWith('{') && existsSync(trimmed)) {
    return readFileSync(trimmed, 'utf8');
  }
  return value;
}

function parsePublisherKeysEnv(env: Record<string, string | undefined>): PublisherPublicKeysInput {
  const keyringRaw = foundryEnv('SEALED_PUBLISHER_KEYRING', env)?.trim();
  if (keyringRaw) {
    try {
      return JSON.parse(loadTextOrInline(keyringRaw)) as PublisherPublicKeysInput;
    } catch (error) {
      throw new BundleCryptoError(
        'INVALID_PUBLISHER_KEYRING',
        `Failed to parse FOUNDRY_SEALED_PUBLISHER_KEYRING: ${(error as Error).message}`,
      );
    }
  }
  const pubKeyRaw = foundryEnv('SEALED_PUBLISHER_PUBLIC_KEY', env)?.trim();
  if (pubKeyRaw) {
    return loadTextOrInline(pubKeyRaw);
  }
  throw new BundleCryptoError(
    'MISSING_PUBLISHER_KEY',
    'Sealed commercial solution requires FOUNDRY_SEALED_PUBLISHER_KEYRING or FOUNDRY_SEALED_PUBLISHER_PUBLIC_KEY',
  );
}

/**
 * Resolves in-memory unseal options for `.mdn-sealed` / `.mdnseal` commercial solutions
 * from `FOUNDRY_SEALED_*` environment variables. Fails closed when verification or decryption keys are absent.
 */
export function resolveSealedBundleUnsealOptions(
  env: Record<string, string | undefined> = process.env,
  overrides?: Partial<UnsealBundleOptions>,
): UnsealBundleOptions {
  const publisherPublicKeys = overrides?.publisherPublicKeys ?? parsePublisherKeysEnv(env);
  const privRaw = foundryEnv('SEALED_RECIPIENT_PRIVATE_KEY', env)?.trim();
  const recipientPrivateKeyPem =
    overrides?.recipientPrivateKeyPem ?? (privRaw ? loadTextOrInline(privRaw) : undefined);
  const kekRaw = foundryEnv('SEALED_KEK', env)?.trim();
  const kek = overrides?.kek ?? (kekRaw ? loadTextOrInline(kekRaw).trim() : undefined);

  if (!recipientPrivateKeyPem && !kek) {
    throw new BundleCryptoError(
      'MISSING_DECRYPTION_KEY',
      'Sealed commercial solution requires FOUNDRY_SEALED_RECIPIENT_PRIVATE_KEY or FOUNDRY_SEALED_KEK',
    );
  }

  const recipientId = overrides?.recipientId ?? foundryEnv('SEALED_RECIPIENT_ID', env)?.trim() ?? undefined;
  const expectedCustomer =
    overrides?.expectedCustomer ?? foundryEnv('SEALED_EXPECTED_CUSTOMER', env)?.trim() ?? undefined;
  const expectedProduct =
    overrides?.expectedProduct ?? foundryEnv('SEALED_EXPECTED_PRODUCT', env)?.trim() ?? undefined;
  const expectedTenantId =
    overrides?.expectedTenantId ?? foundryEnv('SEALED_EXPECTED_TENANT_ID', env)?.trim() ?? undefined;
  const expectedVersion =
    overrides?.expectedVersion ?? foundryEnv('SEALED_EXPECTED_VERSION', env)?.trim() ?? undefined;

  return {
    publisherPublicKeys,
    ...(recipientPrivateKeyPem ? { recipientPrivateKeyPem } : {}),
    ...(kek ? { kek } : {}),
    ...(recipientId ? { recipientId } : {}),
    ...(expectedCustomer ? { expectedCustomer } : {}),
    ...(expectedProduct ? { expectedProduct } : {}),
    ...(expectedTenantId ? { expectedTenantId } : {}),
    ...(expectedVersion ? { expectedVersion } : {}),
  };
}

/** Returns true if `filePath` targets a `.mdn-sealed` / `.mdnseal` commercial bundle. */
export function isSealedSolutionPath(filePath: string): boolean {
  const lower = filePath.trim().toLowerCase();
  if (lower.endsWith('.mdn-sealed') || lower.endsWith('.mdnseal')) return true;
  if (!existsSync(filePath)) return false;
  try {
    const buf = readFileSync(filePath);
    return buf.length >= SEALED_BUNDLE_MAGIC.length
      && buf.subarray(0, SEALED_BUNDLE_MAGIC.length).equals(SEALED_BUNDLE_MAGIC);
  } catch {
    return false;
  }
}

export interface LoadedSealedSolution {
  installation: Installation;
  unsealed: Extract<UnsealedCommercialSolution, { kind: 'solution' }>;
}

/**
 * Unseals a commercial `.mdn-sealed` / `.mdnseal` solution bundle strictly in memory
 * (ZERO plaintext definitions or WASM components written to disk) and builds a runnable `Installation`.
 */
export async function loadSealedCommercialInstallation(
  sealedPath: string,
  env: Record<string, string | undefined> = process.env,
  unsealOverrides?: Partial<UnsealBundleOptions>,
): Promise<LoadedSealedSolution> {
  if (!isAbsolute(sealedPath)) {
    throw new BundleCryptoError('INVALID_SEALED_PATH', 'Use an absolute path for FOUNDRY_SEALED_SOLUTION_PATH');
  }
  const unsealOpts = resolveSealedBundleUnsealOptions(env, unsealOverrides);
  const rawBytes = await readFile(sealedPath);
  const unsealed = unsealCommercialSolution(rawBytes, unsealOpts);
  if (unsealed.kind !== 'solution') {
    throw new BundleCryptoError(
      'UNEXPECTED_BUNDLE_KIND',
      `Expected a sealed commercial solution bundle, got kind="${unsealed.kind}"`,
    );
  }

  const uploadWasmComponents = async (db: Database): Promise<void> => {
    if (unsealed.wasmComponents.size === 0) return;
    const store = new ComponentFunctions(db);
    const publisher = { owner: foundryEnv('PUBLISHER_SUBJECT', env) ?? 'deployment', scopes: ['ontology:write'] };
    for (const component of unsealed.wasmComponents.values()) {
      await store.upload(component.bytes, publisher);
    }
  };

  const installation: Installation = {
    model: unsealed.ontology,
    expectedDefinition: unsealed.definitionDigest,
    runtimeId: core => computeOntologyRuntimeId(core, unsealed.envelope.plaintextSha256),
    assemble: db => ({
      ...assembleRuntime(db, unsealed.ontology.resolvedDocument.functionTypes, new Map()),
      projectTaskResult: result => result,
    }),
    afterActivation: async db => {
      await uploadWasmComponents(db);
    },
    driver: () => deterministicDriver,
  };

  return { installation, unsealed };
}

/**
 * Resolves a Gateway `Installation` from an explicit `Installation`, a manifest or `.mdn-sealed` path,
 * or `FOUNDRY_SEALED_SOLUTION_PATH` / `FOUNDRY_SOLUTION_MANIFEST` environment variables.
 */
export async function resolveGatewayInstallation(
  installation?: Installation | string,
  env: Record<string, string | undefined> = process.env,
  unsealOverrides?: Partial<UnsealBundleOptions>,
): Promise<{ installation: Installation; sealed?: LoadedSealedSolution['unsealed'] }> {
  if (typeof installation === 'string') {
    if (isSealedSolutionPath(installation)) {
      const loaded = await loadSealedCommercialInstallation(installation, env, unsealOverrides);
      return { installation: loaded.installation, sealed: loaded.unsealed };
    }
    return { installation: await loadInstallation(installation) };
  }

  const sealedEnvPath = foundryEnv('SEALED_SOLUTION_PATH', env)?.trim();
  if (sealedEnvPath) {
    const loaded = await loadSealedCommercialInstallation(sealedEnvPath, env, unsealOverrides);
    return { installation: loaded.installation, sealed: loaded.unsealed };
  }

  if (installation) {
    return { installation };
  }

  const manifestPath = foundryEnv('SOLUTION_MANIFEST', env)?.trim();
  if (manifestPath) {
    return resolveGatewayInstallation(manifestPath, env, unsealOverrides);
  }
  throw new Error('Select a solution via Installation argument, FOUNDRY_SEALED_SOLUTION_PATH, or FOUNDRY_SOLUTION_MANIFEST');
}

export function gatewayMetricsOptions(
  config: Pick<Config, 'EIGOS_METRICS_ENABLED' | 'EIGOS_METRICS_REQUIRE_AUTH' | 'EIGOS_METRICS_PATH'>,
): HostAppOptions | undefined {
  if (config.EIGOS_METRICS_ENABLED !== 'true') return undefined;
  const handler = createMetricsHandler();
  return {
    metricsHandler: (req, res) => { handler(req, res as unknown as MetricsHttpResponse); },
    metricsRequireAuth: config.EIGOS_METRICS_REQUIRE_AUTH === 'true',
    ...(config.EIGOS_METRICS_PATH ? { metricsPath: config.EIGOS_METRICS_PATH } : {}),
  };
}

export async function startGateway(
  installationInput?: Installation | string,
  adapter?: (config: ReturnType<typeof readConfig>, db: Database, capabilities: InstalledRuntime, options?: HostAppOptions) => ReturnType<typeof createHostApp>,
  env: Record<string, string | undefined> = process.env,
) {
  const config = readConfig(env);
  const licenseGate = createLicenseGateFromEnv(env);
  licenseGate?.assertStartupAllowed();
  const resolved = await resolveGatewayInstallation(installationInput, env);
  const { installation, sealed } = resolved;
  const { db } = openInstallation(installation);
  await assertOwnerIsolation(db);
  if (sealed && sealed.wasmComponents.size > 0) {
    const store = new ComponentFunctions(db);
    const publisher = { owner: foundryEnv('PUBLISHER_SUBJECT', env) ?? 'deployment', scopes: ['ontology:write'] };
    for (const component of sealed.wasmComponents.values()) {
      await store.upload(component.bytes, publisher);
    }
  }
  const capabilities = installation.assemble(db);
  const metricsOpts = gatewayMetricsOptions(config);
  const options: HostAppOptions | undefined = (metricsOpts || licenseGate)
    ? { ...metricsOpts, ...(licenseGate ? { licenseGate } : {}) }
    : undefined;
  const gateway = adapter
    ? adapter(config, db, capabilities, options)
    : createHostApp(config, db, capabilities, installation.model.document.id, undefined, undefined, options);
  await checkInstallation(installation, gateway.metadata, capabilities);
  const server = gateway.app.listen(config.PORT, config.HOST, () => {
    console.log(`EIGOS listening on ${config.HOST}:${config.PORT}`);
    if (sealed) {
      console.log(`Loaded sealed commercial solution ${sealed.definition.ontology}@${sealed.definition.version} in memory (bundleId=${sealed.envelope.bundleId})`);
    }
    if (config.OAUTH_MEMBER_MCP_CLIENT_ID) console.log(`EIGOS account sign-up mode: ${config.EIGOS_SIGNUP}`);
  });
  const close = () => {
    gateway.closeSubscriptions?.();
    server.close(() => { void db.close(); });
  };
  process.on('SIGTERM', close); process.on('SIGINT', close);
  return { server, gateway, db, installation, sealed };
}
