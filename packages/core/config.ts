import { isIP } from 'node:net';
import { z } from 'zod';
import { foundryEnv, foundryEnvNonEmpty, foundryHeader, normalizeFoundryEnv } from './env-compat.js';

export { foundryEnv, foundryEnvNonEmpty, foundryHeader, normalizeFoundryEnv };

// A bare lowercase DNS hostname of at least two labels: no scheme, port, path or trailing dot.
const hostname = /^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/;
const proxyPresets = ['loopback', 'linklocal', 'uniquelocal'];
/**
 * A value for Express's `trust proxy` that names the proxies: a hop count on its own, or a comma-separated list of preset names,
 * addresses and CIDRs. A CIDR prefix of 0 would trust every address. Anything else, such as `true`, never reaches Express.
 */
function trustedProxies(value: string) {
  if (/^\d+$/.test(value)) return true;
  return value.split(',').every(entry => {
    const item = entry.trim();
    if (proxyPresets.includes(item)) return true;
    const [address = '', prefix, ...rest] = item.split('/'), family = isIP(address);
    if (!family || rest.length) return false;
    return prefix === undefined || /^\d{1,3}$/.test(prefix) && Number(prefix) >= 1 && Number(prefix) <= (family === 4 ? 32 : 128);
  });
}

export const connectionConfigSchema = z.object({
  PUBLIC_URL: z.url().optional(),
  EIGOS_AUTH_MODE: z.enum(['jwt', 'development']).optional(),
  EIGOS_DIDI_CONNECTION_FILE: z.string().optional(),
  EIGOS_DIDI_WATCH_SANDBOX_CONNECTION_FILE: z.string().optional(),
  EIGOS_DIDI_PA_READS_ENABLED: z.enum(['true', 'false']).optional(),
  EIGOS_DIDI_PA_ORDERS_ENABLED: z.enum(['true', 'false']).optional(),
  EIGOS_SERVICE_CONNECTION_FILE: z.string().optional(),
  EIGOS_FLIGGY_FLIGHT_CONNECTION_FILE: z.string().optional(),
  EIGOS_FLIGGY_HOTEL_CONNECTION_FILE: z.string().optional(),
  EIGOS_PAOTUI_CONNECTION_FILE: z.string().optional(),
  EIGOS_WAIMAI_CONNECTION_FILE: z.string().optional(),
  EIGOS_TAOBAO_INSTANT_DELIVERY_CONNECTION_FILE: z.string().optional(),
  EIGOS_HEMA_CONNECTION_FILE: z.string().optional(),
  EIGOS_AMAP_CONNECTION_FILE: z.string().optional(),
  EIGOS_BETA_AMAP_CONNECTION_FILE: z.string().optional(),
  EIGOS_BETA_FLYAI_TRIAL_UNTIL: z.iso.datetime().optional(),
  EIGOS_XIAOHONGSHU_CONNECTION_FILE: z.string().optional(),
  EIGOS_DIANPING_CONNECTION_FILE: z.string().optional(),
  EIGOS_TABLECHECK_CONNECTION_FILE: z.string().optional(),
  EIGOS_MEITUAN_DINING_CONNECTION_FILE: z.string().optional(),
  EIGOS_DINING_WEB_CONNECTION_FILE: z.string().optional(),
  EIGOS_DINING_MINIPROGRAM_CONNECTION_FILE: z.string().optional(),
  EIGOS_JOURNEY_CALENDAR_CONNECTION_FILE: z.string().optional(),
  EIGOS_TRAVEL_PA_CONNECTION_FILE: z.string().optional(),
  EIGOS_VARIFLIGHT_CONNECTION_FILE: z.string().optional(),
  EIGOS_FR24_CONNECTION_FILE: z.string().optional(), EIGOS_FR24_MCP_ENTRYPOINT: z.string().optional(),
  EIGOS_STRIPE_SANDBOX_CONNECTION_FILE: z.string().optional(),
});
export type ConnectionConfig = z.infer<typeof connectionConfigSchema>;

export const configSchema = z.object({
  ...connectionConfigSchema.shape,
  DATABASE_URL: z.string().min(1), QUERY_DATABASE_URL: z.string().min(1).optional(), EIGOS_PG_SCHEMA: z.string().default('eigos'),
  HOST: z.string().default('127.0.0.1'), PORT: z.coerce.number().int().default(3000),
  PUBLIC_URL: z.url().default('http://127.0.0.1:3000'),
  EIGOS_AUTH_MODE: z.enum(['jwt', 'development']).default('jwt'), EIGOS_DEV_TOKEN: z.string().min(32).optional(),
  OAUTH_WORKBENCH_CLIENT_ID: z.string().min(1).optional(),
  OAUTH_MEMBER_CLIENT_ID: z.string().regex(/^[a-zA-Z0-9_-]{1,200}$/).optional(),
  OAUTH_MEMBER_CLIENT_SECRET: z.string().min(1).optional(),
  OAUTH_MEMBER_MCP_CLIENT_ID: z.string().regex(/^[a-zA-Z0-9_-]{1,200}$/).optional(),
  OAUTH_EXISTING_CLIENT_IDS: z.string().regex(/^[a-zA-Z0-9_-]+(?:,[a-zA-Z0-9_-]+)*$/).optional(),
  EIGOS_MCP_OPERATOR_CATALOG: z.string().regex(/^[a-zA-Z0-9_-]{1,200}:[a-f0-9]{64}$/).optional(),
  EIGOS_MCP_OPERATOR_MACHINERY: z.string().regex(/^[a-zA-Z0-9_-]{1,200}:[a-f0-9]{64}$/).optional(),
  EIGOS_MCP_DEFAULT_PROFILE: z.enum(['agent-core', 'ingest', 'admin', 'full']).optional(),
  OAUTH_MANAGEMENT_CLIENT_ID: z.string().regex(/^[a-zA-Z0-9_-]{1,200}$/).optional(),
  OAUTH_MANAGEMENT_CLIENT_SECRET: z.string().min(1).optional(),
  // The tenant's own domain. Under an Auth0 custom domain OAUTH_ISSUER is the custom one, but the Management API stays on this one.
  OAUTH_MANAGEMENT_DOMAIN: z.string().regex(hostname, 'Use a bare lowercase hostname such as dev-abc.us.auth0.com, with no scheme, port or path').optional(),
  OAUTH_ISSUER: z.url().optional(), OAUTH_AUDIENCE: z.string().optional(), OAUTH_JWKS_URL: z.url().optional(),
  OAUTH_TENANT_CLAIM: z.string().min(1).default('tenant_id'),
  EIGOS_SIGNUP: z.enum(['open', 'invite', 'closed']).default('invite'),
  EIGOS_ENFORCE_OWNER_RLS: z.enum(['true', 'false']).optional(),
  EIGOS_READ_REPLICA_CONSISTENCY: z.enum(['strong', 'causal']).optional(),
  EIGOS_PORTAL_SECRET: z.string().min(32).optional(), EIGOS_ACCOUNT_LINK_SECRET: z.string().min(32).optional(),
  EIGOS_TRUST_PROXY: z.string().refine(trustedProxies,
    'Use a hop count such as 1, or a comma-separated list of proxy addresses, CIDRs and the presets loopback, linklocal and uniquelocal').optional(),
  EIGOS_EXTENSION_MODULE: z.string().optional(),
  EIGOS_SOURCE_COMMIT: z.string().regex(/^[a-f0-9]{40}$/).optional(),
  EIGOS_METRICS_ENABLED: z.enum(['true', 'false']).optional(),
  EIGOS_METRICS_REQUIRE_AUTH: z.enum(['true', 'false']).optional(),
  EIGOS_METRICS_PATH: z.string().regex(/^\/\S*$/, 'Metrics path must start with /').optional(),
  EIGOS_HARNESS_BIN: z.string().optional(), EIGOS_HARNESS_CREDENTIAL_FILE: z.string().optional(),
  EIGOS_AGENT_SANDBOX_ENABLED: z.enum(['true', 'false']).optional(),
  EIGOS_PIPELINE_INPUT_ROOTS: z.string().optional(),
  EIGOS_PIPELINE_SNAPSHOT_DIR: z.string().optional(),
  EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP: z.string().optional(),
  EIGOS_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS: z.string().optional(),
  MDN_COMPUTE_ALLOW_LOCAL_HTTP: z.string().optional(),
  EIGOS_AGENTS_BUDGET_URL: z.string().min(1).optional(),
  EIGOS_AGENTS_BUDGET_TOKEN: z.string().min(1).optional(),
  EIGOS_AGENTS_BUDGET_TENANT_ID: z.uuid().optional(),
  EIGOS_AGENTS_TENANT_ID: z.uuid().optional(),
  EIGOS_AGENTS_BUDGET_SUBJECT: z.string().min(1).optional(),
  EIGOS_AGENTS_BUDGET_TIMEOUT_MS: z.coerce.number().int().min(100).max(120_000).optional(),
  EIGOS_AGENTS_BUDGET_LEASE_TTL_SECONDS: z.coerce.number().int().min(10).max(3600).optional(),
  EIGOS_AGENTS_BUDGET_ENFORCE: z.enum(['true', 'false']).optional(),
  EIGOS_AI_BUDGET_GATE: z.string().min(1).optional(),
  EIGOS_WORKBENCH_SESSION_IDLE_TTL_SECONDS: z.coerce.number().int().min(300).max(604_800).optional(),
  EIGOS_WORKBENCH_SESSION_MAX_TTL_SECONDS: z.coerce.number().int().min(600).max(2_592_000).optional(),
  EIGOS_WORKBENCH_TOKEN_FALLBACK: z.enum(['true', 'false']).optional(),
  EIGOS_WORKBENCH_TAILSCALE_AUTH: z.enum(['off', 'headers', 'whois']).optional(),
  EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP: z.string().min(2).optional(),
  EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE: z.string().min(1).optional(),
  EIGOS_WORKBENCH_TAILSCALE_TENANT: z.string().min(1).optional(),
  EIGOS_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS: z.string().min(1).optional(),
  EIGOS_WORKBENCH_TAILSCALE_LOCALAPI_SOCKET: z.string().min(1).optional(),
  EIGOS_WORKBENCH_TAILSCALE_AUTO_LOGIN: z.enum(['true', 'false']).optional(),
  EIGOS_WORKBENCH_DEFAULT_ORGANIZATION: z.string().regex(/^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$/).optional(),
  EIGOS_HARNESS_MODEL: z.string().default('gpt-6.1-sol'), EIGOS_HARNESS_REASONING_EFFORT: z.string().default('low'),
});
export type Config = z.infer<typeof configSchema>;
function isLoopbackHost(hostname: string): boolean {
  const lower = hostname.toLowerCase().replace(/^\[|\]$/g, '');
  return lower === '127.0.0.1' || lower === 'localhost' || lower === '::1';
}
export function readConfig(env = process.env): Config {
  const normalizedEnv = normalizeFoundryEnv(env);
  const effectiveAllowLocalHttp = foundryEnvNonEmpty('DATA_CONNECTION_ALLOW_LOCAL_HTTP', env);
  if (effectiveAllowLocalHttp !== undefined) {
    normalizedEnv.EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP = effectiveAllowLocalHttp;
  } else if (normalizedEnv.EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP?.trim() === '') {
    delete normalizedEnv.EIGOS_DATA_CONNECTION_ALLOW_LOCAL_HTTP;
  }
  const effectiveAllowedPrivateHosts = foundryEnvNonEmpty('DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS', env);
  if (effectiveAllowedPrivateHosts !== undefined) {
    normalizedEnv.EIGOS_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS = effectiveAllowedPrivateHosts;
  } else if (normalizedEnv.EIGOS_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS?.trim() === '') {
    delete normalizedEnv.EIGOS_DATA_CONNECTION_ALLOWED_PRIVATE_HOSTS;
  }
  if (normalizedEnv.MDN_COMPUTE_ALLOW_LOCAL_HTTP?.trim() === '') {
    delete normalizedEnv.MDN_COMPUTE_ALLOW_LOCAL_HTTP;
  }
  const config = configSchema.parse(normalizedEnv);
  if (config.EIGOS_DIDI_PA_ORDERS_ENABLED === 'true' && config.EIGOS_DIDI_PA_READS_ENABLED !== 'true')
    throw new Error('DiDi PA ordering requires DiDi PA reads');
  if (config.EIGOS_AUTH_MODE === 'development') {
    if (!config.EIGOS_DEV_TOKEN || env.NODE_ENV === 'production' || !['127.0.0.1', 'localhost'].includes(config.HOST)) throw new Error('Development authentication requires an explicit loopback token');
  } else if (!config.OAUTH_ISSUER || !config.OAUTH_AUDIENCE || !config.OAUTH_JWKS_URL) throw new Error('Configure JWT issuer, audience and verification keys');
  if (
    config.EIGOS_WORKBENCH_SESSION_IDLE_TTL_SECONDS !== undefined &&
    config.EIGOS_WORKBENCH_SESSION_MAX_TTL_SECONDS !== undefined &&
    config.EIGOS_WORKBENCH_SESSION_IDLE_TTL_SECONDS > config.EIGOS_WORKBENCH_SESSION_MAX_TTL_SECONDS
  ) {
    throw new Error('Workbench session idle TTL cannot exceed max TTL');
  }
  const tailscaleAuth = config.EIGOS_WORKBENCH_TAILSCALE_AUTH ?? 'off';
  if (tailscaleAuth !== 'off') {
    if (!config.EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP && !config.EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE) {
      throw new Error('Tailscale workbench authentication requires FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP or FOUNDRY_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE');
    }
    const pub = new URL(config.PUBLIC_URL);
    if (tailscaleAuth === 'headers' && pub.protocol !== 'https:' && !isLoopbackHost(pub.hostname)) {
      throw new Error('Tailscale headers authentication requires an HTTPS PUBLIC_URL (e.g. Tailscale Serve) or loopback host');
    }
    if (config.EIGOS_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS) {
      for (const rawEntry of config.EIGOS_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS.split(',')) {
        const ip = rawEntry.trim();
        if (!ip || isIP(ip) === 0 || ip === '0.0.0.0' || ip === '::') {
          throw new Error(`Invalid FOUNDRY_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS entry: ${rawEntry}`);
        }
      }
    }
    if (config.EIGOS_WORKBENCH_TAILSCALE_LOCALAPI_SOCKET && /^https?:\/\//i.test(config.EIGOS_WORKBENCH_TAILSCALE_LOCALAPI_SOCKET)) {
      const apiUrl = new URL(config.EIGOS_WORKBENCH_TAILSCALE_LOCALAPI_SOCKET);
      if (!isLoopbackHost(apiUrl.hostname)) {
        throw new Error('Tailscale LocalAPI HTTP URL must point to a loopback address');
      }
    }
  }
  if (config.OAUTH_MEMBER_CLIENT_ID || config.OAUTH_MEMBER_CLIENT_SECRET || config.OAUTH_MEMBER_MCP_CLIENT_ID || config.OAUTH_EXISTING_CLIENT_IDS) {
    if (config.EIGOS_AUTH_MODE !== 'jwt' || !config.OAUTH_MEMBER_CLIENT_ID || !config.OAUTH_MEMBER_CLIENT_SECRET ||
        !config.OAUTH_MEMBER_MCP_CLIENT_ID || !config.OAUTH_EXISTING_CLIENT_IDS ||
        config.OAUTH_MEMBER_CLIENT_ID === config.OAUTH_MEMBER_MCP_CLIENT_ID ||
        config.OAUTH_EXISTING_CLIENT_IDS.split(',').some(id => id === config.OAUTH_MEMBER_CLIENT_ID || id === config.OAUTH_MEMBER_MCP_CLIENT_ID) ||
        new URL(config.OAUTH_ISSUER!).protocol !== 'https:' || config.OAUTH_ISSUER !== new URL(config.OAUTH_ISSUER!).origin + '/' ||
        new URL(config.OAUTH_JWKS_URL!).origin !== new URL(config.OAUTH_ISSUER!).origin ||
        new URL(config.PUBLIC_URL).origin !== config.PUBLIC_URL || new URL(config.PUBLIC_URL).protocol !== 'https:') {
      throw new Error('Configure separate HTTPS member portal, MCP and existing OAuth clients');
    }
    if (!config.EIGOS_PORTAL_SECRET || !config.EIGOS_ACCOUNT_LINK_SECRET)
      throw new Error('Configure EIGOS_PORTAL_SECRET and EIGOS_ACCOUNT_LINK_SECRET for the account portal');
    if (config.EIGOS_PORTAL_SECRET === config.EIGOS_ACCOUNT_LINK_SECRET)
      throw new Error('Use separate portal and account link secrets');
    if (config.EIGOS_SIGNUP !== 'closed' && config.EIGOS_ENFORCE_OWNER_RLS !== 'true')
      throw new Error('Self sign-up requires EIGOS_ENFORCE_OWNER_RLS=true');
    if (Boolean(config.OAUTH_MANAGEMENT_CLIENT_ID) !== Boolean(config.OAUTH_MANAGEMENT_CLIENT_SECRET))
      throw new Error('Configure both OAUTH_MANAGEMENT_CLIENT_ID and OAUTH_MANAGEMENT_CLIENT_SECRET');
  }
  const existingClients = config.OAUTH_EXISTING_CLIENT_IDS?.split(',');
  for (const [name, binding] of [['catalog', config.EIGOS_MCP_OPERATOR_CATALOG],
    ['Machinery', config.EIGOS_MCP_OPERATOR_MACHINERY]] as const) {
    if (binding && (!config.OAUTH_MEMBER_MCP_CLIENT_ID || !existingClients?.includes(binding.split(':')[0]!)))
      throw new Error(`The MCP ${name} exception requires an existing operator OAuth client`);
  }
  if (config.EIGOS_AGENT_SANDBOX_ENABLED === 'true' && config.EIGOS_AUTH_MODE !== 'development')
    throw new Error('Agent sandbox capabilities require development authentication');
  return config;
}
