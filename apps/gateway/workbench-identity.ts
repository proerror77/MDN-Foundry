import { existsSync, readFileSync } from 'node:fs';
import http from 'node:http';
import { isIP } from 'node:net';
import type express from 'express';
import { z } from 'zod';
import type { Config } from '../../packages/core/config.js';
import { digest, type Principal } from '../../packages/core/identity.js';
import type {
  WorkbenchAuthMethod,
  WorkbenchSessionPublicInfo,
} from '../../packages/runtime/workbench-sessions.js';

export const DEFAULT_WORKBENCH_IDENTITY_SCOPES = [
  'ontology:read',
  'ontology:write',
  'tasks:read',
  'tasks:write',
] as const;

export const RESERVED_WORKBENCH_IDENTITY_PROVIDERS = ['passkey', 'oidc_pkce'] as const;
export type ReservedWorkbenchIdentityProviderKind = (typeof RESERVED_WORKBENCH_IDENTITY_PROVIDERS)[number];

export type WorkbenchIdentityFlow = 'direct' | 'redirect' | 'webauthn' | 'device_code' | 'token';

export interface WorkbenchIdentityAssertion {
  providerId: string;
  authMethod: WorkbenchAuthMethod;
  /** Canonical Foundry principal owner digest (`digest([issuer, tenant, subject])` or explicit owner). */
  owner: string;
  /** Underlying subject identifier (e.g. `operator`). */
  subject: string;
  /** Human-readable display name shown in Workbench identity UI. */
  displayName?: string;
  /** Verified external account identifier (e.g. Tailscale login / email). */
  email?: string;
  /** Granted Workbench scopes for this session. */
  scopes: readonly string[];
  /** Optional client identifier provenance. */
  clientId?: string;
  /** Optional upper expiry bound inherited from upstream credential. */
  maxExpiresAt?: Date;
}

export interface WorkbenchIdentityProbeResult {
  available: boolean;
  unmapped?: boolean;
  login?: string;
  displayName?: string;
  mappedSubject?: string;
  hint?: string;
}

export interface WorkbenchIdentityPublicDescriptor {
  id: string;
  kind: WorkbenchAuthMethod;
  label: string;
  description: string;
  enabled: boolean;
  autoSignIn: boolean;
  flow: WorkbenchIdentityFlow;
  loginPath?: string;
  detected?: WorkbenchIdentityProbeResult;
}

export interface WorkbenchIdentityMountContext {
  app: express.Express;
  checkLoginRateLimit: (req: express.Request, res: express.Response) => boolean;
  issueSession: (
    req: express.Request,
    res: express.Response,
    assertion: WorkbenchIdentityAssertion,
  ) => Promise<{ csrfToken: string; session: WorkbenchSessionPublicInfo }>;
  authorizePrincipal?: (principal: Principal, req: express.Request) => Promise<void>;
}

/**
 * Pluggable Workbench Identity Provider contract.
 * First-party implementations (`tailscale`) and reserved extension slots (`passkey`, `oidc_pkce`)
 * all emit a `WorkbenchIdentityAssertion` and delegate session issuance, cookie hardening,
 * CSRF protection, and revocation to the shared BFF session layer.
 */
export interface WorkbenchIdentityProvider {
  readonly id: string;
  readonly kind: WorkbenchAuthMethod;
  readonly label: string;
  readonly description: string;
  readonly enabled: boolean;
  readonly autoSignIn: boolean;
  readonly flow: WorkbenchIdentityFlow;
  readonly loginPath?: string;
  probe?(req: express.Request): Promise<WorkbenchIdentityProbeResult>;
  mountRoutes?(ctx: WorkbenchIdentityMountContext): void;
}

/** Reserved adapter contract for future WebAuthn / Passkey provider implementations. */
export interface WorkbenchPasskeyProviderAdapter extends WorkbenchIdentityProvider {
  readonly kind: 'passkey';
  readonly flow: 'webauthn';
}

/** Reserved adapter contract for future OIDC Authorization Code + PKCE provider implementations. */
export interface WorkbenchOidcPkceProviderAdapter extends WorkbenchIdentityProvider {
  readonly kind: 'oidc_pkce';
  readonly flow: 'redirect';
}

export interface TailscaleWhoIsResponse {
  UserProfile?: {
    LoginName?: string;
    DisplayName?: string;
    ProfilePicURL?: string;
  };
  Node?: {
    Name?: string;
    ComputedName?: string;
    Tags?: string[];
  };
}

export type TailscaleWhoIsFetcher = (addr: string) => Promise<TailscaleWhoIsResponse | null>;

export interface ResolvedTailscaleIdentityEntry {
  login: string;
  owner: string;
  subject: string;
  displayName?: string;
  scopes: readonly string[];
  clientId: string;
}

const tailscaleEntryObjectSchema = z.strictObject({
  subject: z.string().trim().min(1).max(200).optional(),
  owner: z.string().trim().regex(/^[A-Za-z0-9:_-]{1,128}$/, 'Invalid explicit owner identifier').optional(),
  tenant: z.string().trim().min(1).max(200).optional(),
  displayName: z.string().trim().min(1).max(200).optional(),
  scopes: z.array(z.string().trim().min(1).max(120)).min(1).max(32).optional(),
  clientId: z.string().trim().min(1).max(200).optional(),
});

const tailscaleIdentityMapSchema = z.record(
  z.string(),
  z.union([z.string().trim().min(1).max(200), tailscaleEntryObjectSchema]),
);

const SAFE_LOGIN_RE = /^[^\s\r\n\0*]+@[^\s\r\n\0*]+$/;

function normalizeIp(raw: string | undefined): string | undefined {
  if (!raw) return undefined;
  let cleaned = raw.trim().replace(/^\[|\]$/g, '').split('%')[0] ?? '';
  if (cleaned.toLowerCase().startsWith('::ffff:')) {
    const v4 = cleaned.slice('::ffff:'.length);
    if (isIP(v4) === 4) cleaned = v4;
  }
  return isIP(cleaned) !== 0 ? cleaned.toLowerCase() : undefined;
}

export function isTrustedProxySocket(
  remoteAddress: string | undefined,
  trustedProxyIps: ReadonlySet<string>,
): boolean {
  const normalized = normalizeIp(remoteAddress);
  if (!normalized) return false;
  return trustedProxyIps.has(normalized);
}

export function isTailscaleIp(rawAddress: string | undefined): boolean {
  const ip = normalizeIp(rawAddress);
  if (!ip) return false;
  if (isIP(ip) === 4) {
    const parts = ip.split('.').map(Number);
    return parts.length === 4 && parts[0] === 100 && parts[1]! >= 64 && parts[1]! <= 127;
  }
  return ip.startsWith('fd7a:115c:a1e0:');
}

function readSingleCleanHeader(req: express.Request, headerName: string): { ok: true; value?: string } | { ok: false } {
  const raw = req.headers[headerName.toLowerCase()];
  if (raw === undefined) return { ok: true, value: undefined };
  if (Array.isArray(raw)) return { ok: false };
  if (typeof raw !== 'string' || /[\r\n\0]/.test(raw)) return { ok: false };
  const trimmed = raw.trim();
  return { ok: true, value: trimmed || undefined };
}

/**
 * Decodes RFC 2047 UTF-8 encoded-words (used by Tailscale Serve for non-ASCII display names)
 * while falling back safely to the raw trimmed string.
 */
export function decodeTailscaleHeaderValue(raw: string | undefined): string | undefined {
  if (!raw) return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  try {
    return trimmed.replace(/=\?utf-8\?([bq])\?([^?]+)\?=/gi, (_match, enc: string, payload: string) => {
      if (enc.toLowerCase() === 'b') {
        return Buffer.from(payload, 'base64').toString('utf8');
      }
      const bytes: number[] = [];
      for (let i = 0; i < payload.length; i++) {
        const ch = payload[i]!;
        if (ch === '_') {
          bytes.push(0x20);
        } else if (ch === '=' && i + 2 < payload.length && /^[0-9a-f]{2}$/i.test(payload.slice(i + 1, i + 3))) {
          bytes.push(Number.parseInt(payload.slice(i + 1, i + 3), 16));
          i += 2;
        } else {
          bytes.push(...Buffer.from(ch, 'utf8'));
        }
      }
      return Buffer.from(bytes).toString('utf8');
    });
  } catch {
    return trimmed;
  }
}

export function parseTrustedProxyIps(raw: string | undefined): Set<string> {
  if (!raw || !raw.trim()) {
    return new Set(['127.0.0.1', '::1']);
  }
  const set = new Set<string>();
  for (const part of raw.split(',')) {
    const normalized = normalizeIp(part);
    if (!normalized || normalized === '0.0.0.0' || normalized === '::') {
      throw new Error(`Invalid Tailscale trusted proxy IP: ${part}`);
    }
    set.add(normalized);
  }
  if (set.size === 0) throw new Error('Tailscale trusted proxy IP list cannot be empty');
  return set;
}

export function parseTailscaleIdentityMap(
  config: Pick<
    Config,
    | 'EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP'
    | 'EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE'
    | 'EIGOS_WORKBENCH_TAILSCALE_TENANT'
    | 'OAUTH_ISSUER'
  >,
): Map<string, ResolvedTailscaleIdentityEntry> {
  let rawText = config.EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP?.trim();
  if (!rawText && config.EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE) {
    const filePath = config.EIGOS_WORKBENCH_TAILSCALE_IDENTITY_MAP_FILE.trim();
    if (!existsSync(filePath)) {
      throw new Error(`Tailscale identity map file not found: ${filePath}`);
    }
    rawText = readFileSync(filePath, 'utf8').trim();
  }
  if (!rawText) {
    throw new Error('Tailscale identity map is empty');
  }
  let parsedJson: unknown;
  try {
    parsedJson = JSON.parse(rawText);
  } catch (error) {
    throw new Error(`Tailscale identity map is not valid JSON: ${(error as Error).message}`);
  }
  const rawMap = tailscaleIdentityMapSchema.parse(parsedJson);
  const entries = Object.entries(rawMap);
  if (entries.length === 0) {
    throw new Error('Tailscale identity map must contain at least one explicit login mapping');
  }
  const resolved = new Map<string, ResolvedTailscaleIdentityEntry>();
  for (const [rawKey, rawValue] of entries) {
    const login = rawKey.trim().toLowerCase();
    if (!SAFE_LOGIN_RE.test(login)) {
      throw new Error(`Invalid Tailscale login key in identity map (wildcards are forbidden): ${rawKey}`);
    }
    const spec = typeof rawValue === 'string' ? { subject: rawValue } : rawValue;
    const subject = spec.subject ?? spec.owner;
    if (!subject) {
      throw new Error(`Tailscale identity map entry for ${login} must specify subject or owner`);
    }
    let owner = spec.owner;
    if (!owner) {
      const issuer = config.OAUTH_ISSUER?.trim();
      const tenant = (spec.tenant ?? config.EIGOS_WORKBENCH_TAILSCALE_TENANT)?.trim();
      if (!issuer || !tenant) {
        throw new Error(
          `Tailscale identity map entry for ${login} uses subject "${subject}" without explicit owner; configure OAUTH_ISSUER and FOUNDRY_WORKBENCH_TAILSCALE_TENANT (or per-entry tenant/owner)`,
        );
      }
      owner = digest([issuer, tenant, subject]);
    }
    const scopes = spec.scopes ?? [...DEFAULT_WORKBENCH_IDENTITY_SCOPES];
    if (!scopes.includes('ontology:read')) {
      throw new Error(`Tailscale identity map entry for ${login} must include ontology:read scope`);
    }
    resolved.set(login, {
      login,
      owner,
      subject,
      ...(spec.displayName ? { displayName: spec.displayName } : {}),
      scopes,
      clientId: spec.clientId ?? 'workbench-tailscale',
    });
  }
  return resolved;
}

const whoIsResponseSchema = z
  .object({
    UserProfile: z
      .object({
        LoginName: z.string().optional(),
        DisplayName: z.string().optional(),
        ProfilePicURL: z.string().optional(),
      })
      .optional(),
    Node: z
      .object({
        Name: z.string().optional(),
        ComputedName: z.string().optional(),
        Tags: z.array(z.string()).nullable().optional(),
      })
      .optional(),
  })
  .passthrough();

export function createTailscaleLocalApiWhoIsFetcher(
  socketOrUrl = '/var/run/tailscale/tailscaled.sock',
  timeoutMs = 3_000,
): TailscaleWhoIsFetcher {
  return async (addr: string): Promise<TailscaleWhoIsResponse | null> => {
    const queryPath = `/localapi/v0/whois?addr=${encodeURIComponent(addr)}`;
    if (/^https?:\/\//i.test(socketOrUrl)) {
      const base = new URL(socketOrUrl);
      const target = new URL(queryPath, base.origin);
      const response = await fetch(target, {
        method: 'GET',
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(timeoutMs),
      });
      if (!response.ok) return null;
      const parsed = whoIsResponseSchema.safeParse(await response.json());
      return parsed.success ? (parsed.data as TailscaleWhoIsResponse) : null;
    }

    return new Promise<TailscaleWhoIsResponse | null>((resolve) => {
      let settled = false;
      const finish = (value: TailscaleWhoIsResponse | null) => {
        if (settled) return;
        settled = true;
        resolve(value);
      };
      const req = http.request(
        {
          socketPath: socketOrUrl,
          path: queryPath,
          method: 'GET',
          headers: {
            Host: 'local-tailscaled.sock',
            Accept: 'application/json',
          },
          timeout: timeoutMs,
        },
        (res) => {
          const chunks: Buffer[] = [];
          let total = 0;
          res.on('data', (chunk: Buffer | string) => {
            const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
            total += buf.length;
            if (total > 256 * 1024) {
              req.destroy();
              finish(null);
              return;
            }
            chunks.push(buf);
          });
          res.on('end', () => {
            if ((res.statusCode ?? 500) !== 200) {
              finish(null);
              return;
            }
            try {
              const json = JSON.parse(Buffer.concat(chunks).toString('utf8'));
              const parsed = whoIsResponseSchema.safeParse(json);
              finish(parsed.success ? (parsed.data as TailscaleWhoIsResponse) : null);
            } catch {
              finish(null);
            }
          });
        },
      );
      req.on('timeout', () => {
        req.destroy();
        finish(null);
      });
      req.on('error', () => finish(null));
      req.end();
    });
  };
}

type TailscaleResolveResult =
  | { ok: true; assertion: WorkbenchIdentityAssertion }
  | {
      ok: false;
      reason:
        | 'untrusted_proxy'
        | 'invalid_header'
        | 'missing_identity'
        | 'non_tailscale_peer'
        | 'whois_failed'
        | 'tagged_node_denied'
        | 'unmapped_login';
      login?: string;
    };

export function createTailscaleIdentityProvider(
  config: Config,
  options: { whoIsFetcher?: TailscaleWhoIsFetcher } = {},
): WorkbenchIdentityProvider | undefined {
  const mode = config.EIGOS_WORKBENCH_TAILSCALE_AUTH ?? 'off';
  if (mode === 'off') return undefined;

  const identityMap = parseTailscaleIdentityMap(config);
  const trustedProxyIps = parseTrustedProxyIps(config.EIGOS_WORKBENCH_TAILSCALE_TRUSTED_PROXY_IPS);
  const autoSignIn = config.EIGOS_WORKBENCH_TAILSCALE_AUTO_LOGIN !== 'false';
  const whoIsFetcher =
    mode === 'whois'
      ? (options.whoIsFetcher ?? createTailscaleLocalApiWhoIsFetcher(config.EIGOS_WORKBENCH_TAILSCALE_LOCALAPI_SOCKET))
      : undefined;

  async function resolveRequestIdentity(req: express.Request): Promise<TailscaleResolveResult> {
    if (mode === 'headers') {
      if (!isTrustedProxySocket(req.socket?.remoteAddress, trustedProxyIps)) {
        return { ok: false, reason: 'untrusted_proxy' };
      }
      const loginHeader = readSingleCleanHeader(req, 'tailscale-user-login');
      if (!loginHeader.ok) return { ok: false, reason: 'invalid_header' };
      if (!loginHeader.value) return { ok: false, reason: 'missing_identity' };
      const normalizedLogin = loginHeader.value.toLowerCase();
      if (!SAFE_LOGIN_RE.test(normalizedLogin)) return { ok: false, reason: 'invalid_header' };
      const entry = identityMap.get(normalizedLogin);
      if (!entry) return { ok: false, reason: 'unmapped_login', login: normalizedLogin };

      const nameHeader = readSingleCleanHeader(req, 'tailscale-user-name');
      const headerDisplayName = nameHeader.ok ? decodeTailscaleHeaderValue(nameHeader.value) : undefined;
      return {
        ok: true,
        assertion: {
          providerId: 'tailscale',
          authMethod: 'tailscale',
          owner: entry.owner,
          subject: entry.subject,
          displayName: entry.displayName ?? headerDisplayName ?? normalizedLogin,
          email: normalizedLogin,
          scopes: entry.scopes,
          clientId: entry.clientId,
        },
      };
    }

    // mode === 'whois': cryptographically verify peer IP:port through tailscaled LocalAPI.
    const socketIp = normalizeIp(req.socket?.remoteAddress);
    const socketPort = req.socket?.remotePort;
    let peerIp: string | undefined;
    let peerPort: number | undefined;
    if (socketIp && isTailscaleIp(socketIp) && socketPort) {
      peerIp = socketIp;
      peerPort = socketPort;
    } else if (isTrustedProxySocket(req.socket?.remoteAddress, trustedProxyIps)) {
      const fwdIp = readSingleCleanHeader(req, 'x-real-ip');
      const fwdPort = readSingleCleanHeader(req, 'x-real-port');
      if (fwdIp.ok && fwdIp.value && isTailscaleIp(fwdIp.value) && fwdPort.ok && fwdPort.value && /^\d{1,5}$/.test(fwdPort.value)) {
        const parsedPort = Number(fwdPort.value);
        if (parsedPort >= 1 && parsedPort <= 65535) {
          peerIp = normalizeIp(fwdIp.value);
          peerPort = parsedPort;
        }
      }
    }
    if (!peerIp || !peerPort) {
      return { ok: false, reason: 'non_tailscale_peer' };
    }
    const addr = isIP(peerIp) === 6 ? `[${peerIp}]:${peerPort}` : `${peerIp}:${peerPort}`;
    const info = await whoIsFetcher!(addr).catch(() => null);
    if (!info) return { ok: false, reason: 'whois_failed' };
    if (Array.isArray(info.Node?.Tags) && info.Node.Tags.length > 0) {
      return { ok: false, reason: 'tagged_node_denied' };
    }
    const rawLogin = info.UserProfile?.LoginName?.trim().toLowerCase();
    if (!rawLogin || !SAFE_LOGIN_RE.test(rawLogin)) {
      return { ok: false, reason: 'missing_identity' };
    }
    const entry = identityMap.get(rawLogin);
    if (!entry) return { ok: false, reason: 'unmapped_login', login: rawLogin };

    return {
      ok: true,
      assertion: {
        providerId: 'tailscale',
        authMethod: 'tailscale',
        owner: entry.owner,
        subject: entry.subject,
        displayName: entry.displayName ?? info.UserProfile?.DisplayName?.trim() ?? rawLogin,
        email: rawLogin,
        scopes: entry.scopes,
        clientId: entry.clientId,
      },
    };
  }

  return {
    id: 'tailscale',
    kind: 'tailscale',
    label: 'Tailscale 身份',
    description:
      mode === 'whois'
        ? '通过本机 Tailscale LocalAPI 核验 Tailnet 成员身份并签发安全会话'
        : '通过 Tailscale Serve HTTPS 注入的 Tailnet 身份自动建立安全会话',
    enabled: true,
    autoSignIn,
    flow: 'direct',
    loginPath: '/workbench/auth/tailscale/login',
    async probe(req) {
      const resolved = await resolveRequestIdentity(req);
      if (resolved.ok) {
        return {
          available: true,
          login: resolved.assertion.email,
          displayName: resolved.assertion.displayName,
          mappedSubject: resolved.assertion.subject,
        };
      }
      if (resolved.reason === 'unmapped_login') {
        return {
          available: false,
          unmapped: true,
          login: resolved.login,
          hint: '当前 Tailscale 账号尚未加入控制面身份映射白名单。',
        };
      }
      return {
        available: false,
        hint:
          resolved.reason === 'untrusted_proxy'
            ? '请通过受信任的 Tailscale HTTPS 入口访问工作台。'
            : resolved.reason === 'tagged_node_denied'
              ? '受 Tag 管理的共享节点无法作为个人身份登录工作台。'
              : '当前连接未携带可验证的 Tailscale 成员身份。',
      };
    },
    mountRoutes(ctx) {
      ctx.app.post('/workbench/auth/tailscale/login', async (req, res) => {
        res.setHeader('Cache-Control', 'no-store');
        if (!ctx.checkLoginRateLimit(req, res)) return;
        const resolved = await resolveRequestIdentity(req);
        if (!resolved.ok) {
          const messageByReason: Record<typeof resolved.reason, string> = {
            untrusted_proxy: 'Tailscale 身份校验仅接受来自受信任代理（如 Tailscale Serve）的连接。',
            invalid_header: 'Tailscale 身份请求头格式无效。',
            missing_identity: '当前连接未检测到 Tailscale 成员身份。',
            non_tailscale_peer: '当前连接不是受验证的 Tailscale Tailnet 来源。',
            whois_failed: '本机 Tailscale 身份服务暂不可用，请稍后重试。',
            tagged_node_denied: '受 Tag 管理的节点无法用于人类工作台身份登录。',
            unmapped_login: `Tailscale 账号 ${resolved.login ?? ''} 未在工作台身份白名单中授权。`,
          };
          const status = resolved.reason === 'whois_failed' ? 503 : 403;
          res.status(status).json({ error: messageByReason[resolved.reason], code: resolved.reason });
          return;
        }
        try {
          const issued = await ctx.issueSession(req, res, resolved.assertion);
          res.json({
            authenticated: true,
            csrfToken: issued.csrfToken,
            session: issued.session,
          });
        } catch (error) {
          res.status(403).json({ error: (error as Error).message || '无法建立工作台身份会话。' });
        }
      });
    },
  };
}
