import type { LookupAddress } from 'node:dns';
import { BlockList, isIP } from 'node:net';
import { isAllowedPublicIpAddress, isLoopbackIpAddress } from './component-source-egress.js';

function buildCidrBlockList(cidrs: readonly string[], label: string): BlockList {
  const list = new BlockList();
  for (const rawEntry of cidrs) {
    const entry = rawEntry.trim();
    const parts = entry.split('/');
    if (parts.length !== 2) {
      throw new Error(`Invalid ${label} CIDR entry: expected "<ip>/<prefix>"`);
    }
    const [rawAddress, rawPrefix] = parts;
    const address = rawAddress!.trim().replace(/^\[|\]$/g, '');
    const family = isIP(address);
    if (family === 0 || address.includes('%')) {
      throw new Error(`Invalid ${label} CIDR address`);
    }
    if (!/^\d+$/.test(rawPrefix!.trim())) {
      throw new Error(`Invalid ${label} CIDR prefix length`);
    }
    const prefix = Number(rawPrefix!.trim());
    const maxPrefix = family === 4 ? 32 : 128;
    if (!Number.isInteger(prefix) || prefix < 0 || prefix > maxPrefix) {
      throw new Error(`Invalid ${label} CIDR prefix length (expected 0..${maxPrefix})`);
    }
    list.addSubnet(address, prefix, family === 4 ? 'ipv4' : 'ipv6');
  }
  return list;
}

/**
 * Unconditionally blocked metadata, link-local, unspecified, and multicast ranges.
 * Never overridable by any installation-level `allowedPrivateCidrs` entry (including `0.0.0.0/0` or `::/0`).
 */
const HARD_BLOCKED_EGRESS_NETWORKS = buildCidrBlockList([
  '0.0.0.0/8',
  '169.254.0.0/16',
  '100.100.100.200/32',
  '192.0.0.192/32',
  '224.0.0.0/3',
  '::/128',
  'fe80::/10',
  'fd00:ec2::254/128',
  'ff00::/8',
  '64:ff9b::0.0.0.0/104',
  '64:ff9b::127.0.0.0/104',
  '64:ff9b::169.254.0.0/112',
  '64:ff9b::100.100.100.200/128',
  '64:ff9b::192.0.0.192/128',
], 'hard-blocked');

/** Standard private address space permitted for explicitly allowlisted private hosts when no explicit CIDR filter is set. */
const STANDARD_PRIVATE_NETWORKS = buildCidrBlockList([
  '10.0.0.0/8',
  '172.16.0.0/12',
  '192.168.0.0/16',
  '100.64.0.0/10',
  'fc00::/7',
], 'private');

interface ParsedHostRule {
  kind: 'exact' | 'suffix';
  value: string;
}

interface CompiledPrivateNetworkPolicy {
  readonly cidrList?: BlockList;
  readonly hasCidrs: boolean;
  readonly hostRules: readonly ParsedHostRule[];
  readonly hasHosts: boolean;
  readonly allowPrivateHttp: boolean;
}

const VALID_HOSTNAME_PATTERN = /^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*$/;

function compileHostRules(rawHosts: readonly string[] | undefined): ParsedHostRule[] {
  if (!rawHosts || rawHosts.length === 0) return [];
  const rules: ParsedHostRule[] = [];
  for (const rawEntry of rawHosts) {
    const trimmed = rawEntry.trim().toLowerCase().replace(/\.+$/, '');
    if (!trimmed) {
      throw new Error('Invalid allowedPrivateHosts entry: empty hostname');
    }
    if (trimmed.includes('://') || trimmed.includes('/') || trimmed.includes(':') || /\s/.test(trimmed)) {
      throw new Error('Invalid allowedPrivateHosts entry: must be a hostname or wildcard suffix');
    }
    if (trimmed.startsWith('*.') || trimmed.startsWith('.')) {
      const domain = trimmed.startsWith('*.') ? trimmed.slice(2) : trimmed.slice(1);
      if (!domain || domain.includes('*') || !VALID_HOSTNAME_PATTERN.test(domain)) {
        throw new Error('Invalid allowedPrivateHosts wildcard suffix');
      }
      rules.push({ kind: 'suffix', value: `.${domain}` });
      continue;
    }
    if (trimmed.includes('*') || isIP(trimmed) !== 0 || !VALID_HOSTNAME_PATTERN.test(trimmed)) {
      throw new Error('Invalid allowedPrivateHosts entry: expected exact hostname or "*.<domain>" suffix');
    }
    rules.push({ kind: 'exact', value: trimmed });
  }
  return rules;
}

interface AgentsNetworkOptions {
  allowedPrivateCidrs?: readonly string[];
  allowedPrivateHosts?: readonly string[];
  allowPrivateHttp?: boolean;
}

function compilePrivateNetworkPolicy(options: AgentsNetworkOptions): CompiledPrivateNetworkPolicy {
  const cidrs = options.allowedPrivateCidrs?.map(item => item.trim()).filter(Boolean) ?? [];
  const hostRules = compileHostRules(options.allowedPrivateHosts);
  return {
    cidrList: cidrs.length > 0 ? buildCidrBlockList(cidrs, 'allowedPrivateCidrs') : undefined,
    hasCidrs: cidrs.length > 0,
    hostRules,
    hasHosts: hostRules.length > 0,
    allowPrivateHttp: options.allowPrivateHttp === true,
  };
}

export function isHardBlockedMetadataHostname(hostname: string): boolean {
  return (
    hostname === 'metadata.google.internal'
    || hostname.endsWith('.metadata.google.internal')
    || hostname === 'metadata'
    || hostname === 'metadata.goog'
    || hostname.endsWith('.metadata.goog')
    || hostname === 'instance-data'
    || hostname === 'instance-data.ec2.internal'
  );
}

function isPrivateSpecialHostname(hostname: string): boolean {
  return hostname.endsWith('.local') || hostname.endsWith('.internal');
}

function matchesAllowedPrivateHost(hostname: string, policy: CompiledPrivateNetworkPolicy): boolean {
  if (isHardBlockedMetadataHostname(hostname)) return false;
  for (const rule of policy.hostRules) {
    if (rule.kind === 'exact' && hostname === rule.value) return true;
    if (rule.kind === 'suffix' && hostname.endsWith(rule.value) && hostname.length > rule.value.length) return true;
  }
  return false;
}

export function isHardBlockedEgressIp(address: string, family: number): boolean {
  const actualFamily = isIP(address);
  if (actualFamily === 0 || actualFamily !== family || address.includes('%')) return true;
  const type = actualFamily === 4 ? 'ipv4' : 'ipv6';
  return HARD_BLOCKED_EGRESS_NETWORKS.check(address, type);
}

function isAuthorizedPrivateIp(
  address: string,
  family: number,
  policy: CompiledPrivateNetworkPolicy,
  hostAllowlisted: boolean,
): boolean {
  if (isHardBlockedEgressIp(address, family)) return false;
  // Non-loopback hostnames and private-network allowlists must never reach loopback or public internet interfaces.
  if (isLoopbackIpAddress(address, family)) return false;
  if (isAllowedPublicIpAddress(address, family)) return false;
  const type = family === 4 ? 'ipv4' : 'ipv6';
  // Positively restrict private authorization (including IPv4-mapped IPv6 like ::ffff:93.184.216.34)
  // to recognized private address space so broad CIDRs (0.0.0.0/0, ::/0) cannot authorize public endpoints.
  if (!STANDARD_PRIVATE_NETWORKS.check(address, type)) return false;
  if (policy.cidrList) {
    return policy.cidrList.check(address, type);
  }
  return hostAllowlisted;
}

function isLoopbackHostname(hostname: string): boolean {
  if (hostname === 'localhost' || hostname.endsWith('.localhost')) return true;
  const family = isIP(hostname);
  return family !== 0 && isLoopbackIpAddress(hostname, family);
}

function validateAndNormalizeBaseUrl(
  rawBaseUrl: string,
  policy: CompiledPrivateNetworkPolicy,
): {
  baseUrl: string;
  protocol: 'http:' | 'https:';
  hostname: string;
  isLoopback: boolean;
  hostAllowlisted: boolean;
} {
  let parsedUrl: URL;
  try {
    parsedUrl = new URL(rawBaseUrl);
  } catch {
    throw new Error('Invalid MDN-Agents baseUrl');
  }
  if (parsedUrl.protocol !== 'http:' && parsedUrl.protocol !== 'https:') {
    throw new Error(`MDN-Agents baseUrl must use http: or https: protocol (got ${parsedUrl.protocol})`);
  }
  if (parsedUrl.username || parsedUrl.password) {
    throw new Error('MDN-Agents baseUrl must not embed credentials');
  }
  if (parsedUrl.search || parsedUrl.hash) {
    throw new Error('MDN-Agents baseUrl must not contain query parameters or fragments');
  }
  const hostname = parsedUrl.hostname.replace(/^\[|\]$/g, '').toLowerCase().replace(/\.+$/, '');
  if (!hostname) {
    throw new Error('MDN-Agents baseUrl must include a hostname');
  }
  const isLoopback = isLoopbackHostname(hostname);
  const literalFamily = isIP(hostname);
  const hostAllowlisted = !isLoopback && literalFamily === 0 && matchesAllowedPrivateHost(hostname, policy);

  if (!isLoopback) {
    if (parsedUrl.protocol === 'http:' && !policy.allowPrivateHttp) {
      throw new Error('MDN-Agents baseUrl must use https: for non-loopback hosts');
    }
    if (isHardBlockedMetadataHostname(hostname)) {
      throw new Error('MDN-Agents baseUrl cannot target local or metadata hostnames');
    }
    if (literalFamily !== 0) {
      if (isHardBlockedEgressIp(hostname, literalFamily)) {
        throw new Error('MDN-Agents baseUrl cannot target restricted, private, or metadata IP addresses');
      }
      const allowedPublic = isAllowedPublicIpAddress(hostname, literalFamily);
      const allowedPrivate = !allowedPublic && isAuthorizedPrivateIp(hostname, literalFamily, policy, false);
      if (!allowedPublic && !allowedPrivate) {
        throw new Error('MDN-Agents baseUrl cannot target restricted, private, or metadata IP addresses');
      }
      if (parsedUrl.protocol === 'http:' && !(allowedPrivate && policy.allowPrivateHttp)) {
        throw new Error('MDN-Agents baseUrl must use https: for non-loopback hosts');
      }
    } else {
      if (isPrivateSpecialHostname(hostname) && !hostAllowlisted) {
        throw new Error('MDN-Agents baseUrl cannot target local or metadata hostnames');
      }
      const canUsePrivateHttp = policy.allowPrivateHttp && (hostAllowlisted || policy.hasCidrs);
      if (parsedUrl.protocol === 'http:' && !canUsePrivateHttp) {
        throw new Error('MDN-Agents baseUrl must use https: for non-loopback hosts');
      }
    }
  }
  const cleanPath = parsedUrl.pathname.replace(/\/+$/, '');
  return {
    baseUrl: `${parsedUrl.origin}${cleanPath}`,
    protocol: parsedUrl.protocol,
    hostname,
    isLoopback,
    hostAllowlisted,
  };
}

function readBridgeEnv(
  suffix: string,
  env: Record<string, string | undefined>,
  fallbackSuffix?: string,
): string | undefined {
  const prefixes = ['FOUNDRY_', 'MDN_FOUNDRY_', 'EIGOS_'] as const;
  for (const prefix of prefixes) {
    const primary = env[`${prefix}${suffix}`];
    if (primary !== undefined) return primary;
    if (fallbackSuffix) {
      const secondary = env[`${prefix}${fallbackSuffix}`];
      if (secondary !== undefined) return secondary;
    }
  }
  return undefined;
}

export function parseBooleanEnv(value: string | undefined, defaultValue: boolean): boolean {
  if (value === undefined) return defaultValue;
  const normalized = value.trim().toLowerCase();
  if (['1', 'true', 'yes'].includes(normalized)) return true;
  if (['0', 'false', 'no'].includes(normalized)) return false;
  throw new Error(`Invalid boolean environment value: ${value}`);
}

export function parseOptionalCommaListEnv(value: string | undefined): string[] | undefined {
  if (value === undefined || value.trim() === '') return undefined;
  const items = value.split(',').map(item => item.trim()).filter(Boolean);
  return items.length > 0 ? items : undefined;
}

export function agentsNetworkOptions(env: Record<string, string | undefined>): AgentsNetworkOptions {
  return {
    allowedPrivateCidrs: parseOptionalCommaListEnv(
      readBridgeEnv('AGENTS_ALLOWED_CIDRS', env, 'AGENTS_BRIDGE_ALLOWED_CIDRS'),
    ),
    allowedPrivateHosts: parseOptionalCommaListEnv(
      readBridgeEnv('AGENTS_ALLOWED_HOSTS', env, 'AGENTS_BRIDGE_ALLOWED_HOSTS'),
    ),
    allowPrivateHttp: parseBooleanEnv(
      readBridgeEnv('AGENTS_ALLOW_PRIVATE_HTTP', env, 'AGENTS_BRIDGE_ALLOW_PRIVATE_HTTP'),
      false,
    ),
  };
}

export function agentsEndpoint(baseUrl: string, options: AgentsNetworkOptions) {
  const policy = compilePrivateNetworkPolicy(options);
  return { ...validateAndNormalizeBaseUrl(baseUrl, policy), policy };
}

export type AgentsEndpoint = ReturnType<typeof agentsEndpoint>;

// Callers translate the same network decision into their own delivery errors.
export function agentsAddressDenial(endpoint: AgentsEndpoint, addresses: readonly LookupAddress[]): string | undefined {
  if (!addresses.length) {
    return 'MDN-Agents egress host could not be resolved to an allowed address';
  }
  for (const { address, family } of addresses) {
    const actualFamily = isIP(address);
    if (actualFamily === 0 || actualFamily !== family || address.includes('%')) {
      return 'MDN-Agents egress host resolved to an invalid IP address';
    }
    if (endpoint.isLoopback) {
      if (!isLoopbackIpAddress(address, family)) {
        return endpoint.protocol === 'http:'
          ? 'Plain HTTP MDN-Agents egress is restricted to loopback addresses'
          : 'Loopback MDN-Agents hostname must resolve only to loopback addresses';
      }
      continue;
    }
    if (isHardBlockedEgressIp(address, family)) {
      return 'MDN-Agents egress host resolved to a restricted, private, loopback, or metadata IP address';
    }
    const allowedPrivate = isAuthorizedPrivateIp(address, family, endpoint.policy, endpoint.hostAllowlisted);
    if (endpoint.protocol === 'http:') {
      if (!(endpoint.policy.allowPrivateHttp && allowedPrivate)) {
        return 'Plain HTTP MDN-Agents egress is restricted to loopback or explicitly allowlisted private addresses';
      }
      continue;
    }
    if (!isAllowedPublicIpAddress(address, family) && !allowedPrivate) {
      return 'MDN-Agents egress host resolved to a restricted, private, loopback, or metadata IP address';
    }
  }
}
