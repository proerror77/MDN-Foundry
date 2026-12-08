import type { Database } from '../../packages/runtime/database.js';
import type { InstalledRuntime } from '../../packages/runtime/installation.js';
import { readConfig, type Config } from '../../packages/core/config.js';
import { createMetricsHandler, type MetricsHttpResponse } from '../../packages/core/metrics.js';
import { assertOwnerIsolation } from '../../packages/runtime/owner-isolation.js';
import type { Installation } from '../../packages/runtime/installation.js';
import { checkInstallation, openInstallation } from '../../packages/runtime/open-installation.js';
import { createHostApp, type HostAppOptions } from './host.js';
import { createLicenseGateFromEnv } from './license-gate.js';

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
  installation: Installation,
  adapter?: (config: ReturnType<typeof readConfig>, db: Database, capabilities: InstalledRuntime, options?: HostAppOptions) => ReturnType<typeof createHostApp>,
) {
  const config = readConfig();
  const licenseGate = createLicenseGateFromEnv();
  licenseGate?.assertStartupAllowed();
  const { db } = openInstallation(installation);
  await assertOwnerIsolation(db);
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
    if (config.OAUTH_MEMBER_MCP_CLIENT_ID) console.log(`EIGOS account sign-up mode: ${config.EIGOS_SIGNUP}`);
  });
  const close = () => server.close(() => { void db.close(); });
  process.on('SIGTERM', close); process.on('SIGINT', close);
}
