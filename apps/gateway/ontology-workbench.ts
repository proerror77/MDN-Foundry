import { existsSync, readdirSync, readFileSync, statSync } from 'node:fs';
import express from 'express';
import { createHash, randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { dirname, extname, join, posix } from 'node:path';
import type { Config } from '../../packages/core/config.js';
import type { Principal } from '../../packages/core/identity.js';
import type { VerifyToken } from './auth.js';
import { z } from 'zod';
import { implementationDigest } from '../../packages/runtime/implementation.js';
import {
  parseCookieHeader,
  toPublicWorkbenchSession,
  verifyWorkbenchCsrfToken,
  WORKBENCH_CSRF_HEADER,
  workbenchSessionCookieName,
  type WorkbenchSessionStore,
} from '../../packages/runtime/workbench-sessions.js';
import {
  createTailscaleIdentityProvider,
  RESERVED_WORKBENCH_IDENTITY_PROVIDERS,
  type TailscaleWhoIsFetcher,
  type WorkbenchIdentityAssertion,
  type WorkbenchIdentityProvider,
  type WorkbenchIdentityPublicDescriptor,
} from './workbench-identity.js';
import { isWorkbenchAiFdeConfigured } from './workbench-aifde-proxy.js';
import { precompressBuffer, sendPrecompressed, type PrecompressedPayload } from './http-compression.js';

const scopes = 'openid ontology:read ontology:write tasks:read tasks:write';
const deviceGrant = 'urn:ietf:params:oauth:grant-type:device_code';

export const WORKBENCH_MODULES = [
  'core.js',
  'app.js',
  'perf-cache.js',
  'command-palette.js',
  'graph-canvas.js',
  'pipelines.js',
  'pipeline-builder.js',
  'ai-fde-drawer.js',
  'aip-evolve.js',
  'workshop-runtime.js',
] as const;

type LoginRateLimit = { max: number; windowMs: number };

const PRELOAD_WORKBENCH_MODULES = [
  'format.js',
  'solution-views.js',
  'graph-canvas.js',
] as const;

const STATIC_MIME_TYPES: Record<string, string> = {
  '.js': 'text/javascript; charset=utf-8',
  '.mjs': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.json': 'application/json; charset=utf-8',
  '.map': 'application/json; charset=utf-8',
  '.html': 'text/html; charset=utf-8',
  '.txt': 'text/plain; charset=utf-8',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.woff2': 'font/woff2',
};

interface PrecompressedStaticAsset {
  readonly payload: PrecompressedPayload;
  readonly contentType: string;
}

function loadPrecompressedWorkbenchAssets(directory: string): Map<string, PrecompressedStaticAsset> {
  const cache = new Map<string, PrecompressedStaticAsset>();
  if (!existsSync(directory)) return cache;
  const walk = (absDir: string, relPrefix: string) => {
    for (const entry of readdirSync(absDir, { withFileTypes: true })) {
      if (entry.name.startsWith('.')) continue;
      const absPath = join(absDir, entry.name);
      const relPath = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
      if (entry.isDirectory()) {
        walk(absPath, relPath);
      } else if (entry.isFile()) {
        if (relPath === 'index.html') continue;
        const ext = extname(entry.name).toLowerCase();
        const contentType = STATIC_MIME_TYPES[ext];
        if (!contentType) continue;
        try {
          if (!statSync(absPath).isFile()) continue;
          const raw = readFileSync(absPath);
          cache.set('/' + relPath, {
            payload: precompressBuffer(raw, { brotliQuality: 6, gzipLevel: 6 }),
            contentType,
          });
        } catch {
          // Fall back to express.static if a file cannot be pre-read.
        }
      }
    }
  };
  walk(directory, '');
  return cache;
}
export type WorkbenchOptions = {
  brand?: string;
  pages?: ReadonlyArray<{ id: string; label: string }>;
  imports?: Record<string, string>;
  geolocation?: boolean;
  /** Explicit trusted-host opt-in for WebAssembly compilation. Never permits JS eval. */
  wasm?: boolean;
  stylesheet?: string;
  mountAssets?(app: express.Express): void;
  /** Persisted server-side BFF session store (automatically wired by createHostApp). */
  sessions?: WorkbenchSessionStore;
  /** Additional pluggable identity providers (e.g. Passkey/WebAuthn or OIDC Authorization Code + PKCE). */
  identityProviders?: readonly WorkbenchIdentityProvider[];
  /** Optional authorization hook enforced before minting a Workbench BFF session (e.g. account portal checks). */
  authorizePrincipal?: (principal: Principal, req: express.Request) => Promise<void>;
  /** Optional Tailscale LocalAPI WhoIs fetcher override for deterministic testing. */
  tailscaleWhoIsFetcher?: TailscaleWhoIsFetcher;
  loginLimits?: {
    startRateLimit?: LoginRateLimit;
    pollRateLimit?: LoginRateLimit;
    maxPendingTotal?: number;
    maxPendingPerIp?: number;
  };
};
const escapeHtml = (text: string) => text.replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

function createIpRateLimiter(limit: LoginRateLimit, maxEntries = 10_000) {
  const buckets = new Map<string, { count: number; resetAt: number }>();
  return (ip: string, now = Date.now()): { allowed: true } | { allowed: false; retryAfterSeconds: number } => {
    const existing = buckets.get(ip);
    if (existing && existing.resetAt > now) {
      if (existing.count >= limit.max) {
        return { allowed: false, retryAfterSeconds: Math.max(1, Math.ceil((existing.resetAt - now) / 1000)) };
      }
      existing.count++;
      buckets.delete(ip);
      buckets.set(ip, existing);
      return { allowed: true };
    }
    if (buckets.size >= maxEntries) {
      for (const [key, bucket] of buckets) {
        if (bucket.resetAt <= now) buckets.delete(key);
        if (buckets.size < maxEntries) break;
      }
      while (buckets.size >= maxEntries) {
        const oldest = buckets.keys().next().value;
        if (oldest === undefined) break;
        buckets.delete(oldest);
      }
    }
    buckets.delete(ip);
    buckets.set(ip, { count: 1, resetAt: now + limit.windowMs });
    return { allowed: true };
  };
}

function resolveWorkbenchDirectory(): string {
  const envDir = process.env.FOUNDRY_WORKBENCH_DIR?.trim();
  if (envDir && existsSync(join(envDir, 'index.html'))) return envDir;
  const candidates: string[] = [];
  try {
    if (typeof import.meta !== 'undefined' && typeof import.meta.url === 'string' && import.meta.url) {
      candidates.push(fileURLToPath(new URL('../ontology-workbench/', import.meta.url)));
    }
  } catch {
    // Bundled CJS / Node SEA runtime without file-backed import.meta.url.
  }
  if (process.argv[1]) {
    candidates.push(
      join(dirname(process.argv[1]), 'workbench'),
      join(dirname(dirname(process.argv[1])), 'workbench'),
      join(dirname(dirname(process.argv[1])), 'apps/ontology-workbench'),
    );
  }
  candidates.push(
    join(dirname(process.execPath), 'workbench'),
    join(dirname(dirname(process.execPath)), 'workbench'),
    join(process.cwd(), 'workbench'),
    join(process.cwd(), 'apps/ontology-workbench'),
  );
  for (const candidate of candidates) {
    if (existsSync(join(candidate, 'index.html'))) return candidate;
  }
  return candidates[0] ?? join(process.cwd(), 'apps/ontology-workbench');
}

export function mountOntologyWorkbench(app: express.Express, config: Config, verify: VerifyToken, ontology: string, options: WorkbenchOptions = {}) {
  const directory = resolveWorkbenchDirectory();
  // A cached EIGOS app.js can be an older, monolithic application. Keep the shell,
  // solution entry and its relative imports in the same release namespace.
  const assetRoot = '/workbench/build/' + (config.EIGOS_SOURCE_COMMIT ?? implementationDigest());
  const assetUrl = (path: string) => path.startsWith('/workbench/') ? assetRoot + path.slice('/workbench'.length) : path;
  const imports = options.imports && Object.fromEntries(Object.entries(options.imports).map(([key, path]) => [key, assetUrl(path)]));
  const importMap = imports && JSON.stringify({ imports }).replace(/</g, '\\u003c');
  const precompressedAssets = loadPrecompressedWorkbenchAssets(directory);
  const modulePreloadTags = PRELOAD_WORKBENCH_MODULES
    .filter(file => precompressedAssets.has('/' + file))
    .map(file => `<link rel="modulepreload" href="${escapeHtml(assetUrl('/workbench/' + file))}" />`)
    .join('\n    ');
  const html = readFileSync(join(directory, 'index.html'), 'utf8')
    .replace(/(src|href)="(\/workbench\/[^"]+\.(?:js|css))"/g, (_match, attr: string, path: string) => attr + '="' + assetUrl(path) + '"')
    .replaceAll('<!-- brand -->', () => escapeHtml(options.brand ?? 'MDN Foundry'))
    .replace('__INSTALLATION_ONTOLOGY__', () => escapeHtml(ontology))
    .replace('<!-- solution-style -->', () => options.stylesheet ? '<link rel="stylesheet" href="' + escapeHtml(assetUrl(options.stylesheet)) + '">' : '')
    .replace('<!-- importmap -->', () => importMap ? '<script type="importmap">' + importMap + '</script>' : '')
    .replace('<!-- solution-pages -->', () => (options.pages ?? []).map(page =>
      '<button data-page="' + escapeHtml(page.id) + '">' + escapeHtml(page.label) + '</button>').join(''))
    .replace('</head>', () => (modulePreloadTags ? `    ${modulePreloadTags}\n  </head>` : '</head>'));
  const htmlPayload = precompressBuffer(Buffer.from(html, 'utf8'), { brotliQuality: 6, gzipLevel: 6 });
  const issuer = config.OAUTH_ISSUER;
  const clientId = config.EIGOS_AUTH_MODE === 'jwt' ? config.OAUTH_WORKBENCH_CLIENT_ID : undefined;
  const isHttps = new URL(config.PUBLIC_URL).protocol === 'https:';
  const cookieOptions = {
    httpOnly: true, secure: isHttps,
    sameSite: 'strict', path: '/workbench/login',
  } as const;
  const sessions = options.sessions;
  const sessionCookieName = workbenchSessionCookieName(isHttps);
  const sessionCookieOptions = {
    httpOnly: true,
    secure: isHttps,
    sameSite: 'strict',
    path: '/',
  } as const;
  const maxPendingTotal = Math.max(1, options.loginLimits?.maxPendingTotal ?? 100);
  const maxPendingPerIp = Math.max(1, Math.min(maxPendingTotal, options.loginLimits?.maxPendingPerIp ?? 5));
  const startLimiter = createIpRateLimiter(options.loginLimits?.startRateLimit ?? { max: 10, windowMs: 60_000 });
  const pollLimiter = createIpRateLimiter(options.loginLimits?.pollRateLimit ?? { max: 60, windowMs: 60_000 });
  const clientIp = (req: express.Request) => req.ip || req.socket?.remoteAddress || 'unknown';
  const readHeader = (req: express.Request, name: string): string | undefined => {
    const val = req.headers[name.toLowerCase()];
    if (Array.isArray(val)) return val[0];
    return typeof val === 'string' ? val : undefined;
  };
  const checkLoginRateLimit = (req: express.Request, res: express.Response): boolean => {
    const check = startLimiter(clientIp(req));
    if (!check.allowed) {
      res.setHeader('Retry-After', String(check.retryAfterSeconds));
      res.status(429).json({ error: '当前登录请求过多，请稍后重试。' });
      return false;
    }
    return true;
  };
  const setSessionCookie = (res: express.Response, sessionToken: string, idleExpiresAt: Date) => {
    const maxAgeMs = Math.max(1000, idleExpiresAt.getTime() - Date.now());
    res.cookie(sessionCookieName, sessionToken, { ...sessionCookieOptions, maxAge: maxAgeMs });
  };
  const issueSession = async (
    req: express.Request,
    res: express.Response,
    assertion: WorkbenchIdentityAssertion,
  ) => {
    if (!sessions) {
      throw new Error('当前实例未启用服务端工作台会话存储。');
    }
    if (options.authorizePrincipal) {
      await options.authorizePrincipal(
        {
          owner: assertion.owner,
          scopes: assertion.scopes,
          subject: assertion.subject,
          clientId: assertion.clientId,
          issuedAt: Math.floor(Date.now() / 1000),
        },
        req,
      );
    }
    const created = await sessions.create({
      owner: assertion.owner,
      subject: assertion.subject,
      displayName: assertion.displayName,
      email: assertion.email,
      authMethod: assertion.authMethod,
      providerId: assertion.providerId,
      clientId: assertion.clientId,
      scopes: assertion.scopes,
      maxExpiresAt: assertion.maxExpiresAt,
      userAgent: readHeader(req, 'user-agent'),
      ipAddress: clientIp(req),
    });
    setSessionCookie(res, created.sessionToken, created.session.idleExpiresAt);
    return {
      csrfToken: created.csrfToken,
      session: toPublicWorkbenchSession(created.session, created.session.id),
    };
  };
  const identityProviders: WorkbenchIdentityProvider[] = [];
  const tailscaleProvider = createTailscaleIdentityProvider(config, {
    whoIsFetcher: options.tailscaleWhoIsFetcher,
  });
  if (tailscaleProvider) identityProviders.push(tailscaleProvider);
  for (const extra of options.identityProviders ?? []) {
    if (extra.enabled && !identityProviders.some((existing) => existing.id === extra.id)) {
      identityProviders.push(extra);
    }
  }
  const hasPrimaryIdentityProvider = identityProviders.length > 0 || Boolean(clientId && issuer);
  const tokenFallbackEnabled =
    config.EIGOS_AUTH_MODE === 'development'
      ? true
      : config.EIGOS_WORKBENCH_TOKEN_FALLBACK !== undefined
        ? config.EIGOS_WORKBENCH_TOKEN_FALLBACK === 'true'
        : true;
  let starting = 0;
  const startingByIp = new Map<string, number>();
  const logins = new Map<
    string,
    { device: string; expires: number; interval: number; next: number; cookie: string; ip: string; polling?: boolean }
  >();
  const cookie = (req: express.Request) =>
    req.headers.cookie
      ?.split(';')
      .map((s) => s.trim())
      .find((s) => s.startsWith('eigos_login='))
      ?.slice(12);
  const deviceSchema = z
    .strictObject({
      device_code: z.string(),
      user_code: z.string(),
      verification_uri_complete: z.url(),
      expires_in: z.number().int().positive(),
      interval: z.number().int().positive().optional(),
    })
    .passthrough();
  app.use('/workbench', (_req, res, next) => {
    res.setHeader(
      'Content-Security-Policy',
      `default-src 'self'; script-src 'self' ${options.wasm ? "'wasm-unsafe-eval' " : ''}${importMap ? "'sha256-" + createHash('sha256').update(importMap).digest('base64') + "'" : ''}; style-src 'self' 'unsafe-inline'; img-src 'self' blob: data:; connect-src 'self'; worker-src 'self' blob:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'`,
    );
    res.setHeader('Permissions-Policy', options.geolocation ? 'geolocation=(self)' : 'geolocation=()');
    res.setHeader('Referrer-Policy', 'no-referrer');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    next();
  });
  app.get('/workbench/config', async (req, res) => {
    res.setHeader('Cache-Control', 'no-store');
    const providers: WorkbenchIdentityPublicDescriptor[] = [];
    for (const provider of identityProviders) {
      const detected = provider.probe ? await provider.probe(req).catch(() => ({ available: false })) : undefined;
      providers.push({
        id: provider.id,
        kind: provider.kind,
        label: provider.label,
        description: provider.description,
        enabled: provider.enabled,
        autoSignIn: provider.autoSignIn,
        flow: provider.flow,
        ...(provider.loginPath ? { loginPath: provider.loginPath } : {}),
        ...(detected ? { detected } : {}),
      });
    }
    if (clientId && issuer) {
      providers.push({
        id: 'device_oauth',
        kind: 'device_oauth',
        label: 'OAuth 账户登录',
        description: '通过外部账户服务授权并建立工作台会话',
        enabled: true,
        autoSignIn: false,
        flow: 'device_code',
        loginPath: '/workbench/login/start',
      });
    }
    if (tokenFallbackEnabled) {
      providers.push({
        id: 'token',
        kind: 'token',
        label: config.EIGOS_AUTH_MODE === 'development' ? '本地访问密钥' : hasPrimaryIdentityProvider ? '访问令牌（降级模式）' : '已有账户访问令牌',
        description: sessions
          ? '验证一次性访问令牌并换取服务端 HttpOnly 会话'
          : '使用已有访问令牌连接工作台',
        enabled: true,
        autoSignIn: false,
        flow: 'token',
        ...(sessions ? { loginPath: '/workbench/auth/token' } : {}),
      });
    }
    const autoProvider = sessions
      ? providers.find((item) => item.enabled && item.autoSignIn && item.detected?.available)?.id ?? null
      : null;
    const configuredKinds = new Set(providers.map((item) => item.kind));
    const reservedProviders = RESERVED_WORKBENCH_IDENTITY_PROVIDERS.filter((kind) => !configuredKinds.has(kind));
    res.json({
      development: config.EIGOS_AUTH_MODE === 'development',
      deviceLogin: Boolean(clientId && issuer),
      scopes,
      aiFdeConfigured: isWorkbenchAiFdeConfigured(),
      sessionsEnabled: Boolean(sessions),
      tokenFallbackEnabled,
      autoLoginProvider: autoProvider,
      providers,
      reservedProviders,
    });
  });
  app.use(['/workbench/login', '/workbench/auth', '/workbench/session'], (_req, res, next) => {
    res.setHeader('Cache-Control', 'no-store');
    next();
  });
  app.get('/workbench/session', async (req, res) => {
    if (!sessions) {
      res.json({ authenticated: false, sessionsEnabled: false });
      return;
    }
    const sessionToken = parseCookieHeader(req.headers.cookie, sessionCookieName);
    if (!sessionToken) {
      res.json({ authenticated: false, sessionsEnabled: true });
      return;
    }
    const verified = await sessions.verify(sessionToken, { touch: true });
    if (!verified) {
      res.clearCookie(sessionCookieName, sessionCookieOptions);
      res.json({ authenticated: false, sessionsEnabled: true });
      return;
    }
    if (verified.touched) {
      setSessionCookie(res, sessionToken, verified.session.idleExpiresAt);
    }
    res.json({
      authenticated: true,
      sessionsEnabled: true,
      csrfToken: verified.csrfToken,
      session: toPublicWorkbenchSession(verified.session, verified.session.id),
    });
  });
  app.post('/workbench/session/logout', async (req, res) => {
    const sessionToken = parseCookieHeader(req.headers.cookie, sessionCookieName);
    if (sessions && sessionToken) {
      const secFetchSite = readHeader(req, 'sec-fetch-site')?.toLowerCase();
      if (secFetchSite === 'cross-site') {
        res.status(403).json({ error: '拒绝跨站退出请求。', code: 'csrf_rejected' });
        return;
      }
      const csrfHeader = readHeader(req, WORKBENCH_CSRF_HEADER);
      if (!verifyWorkbenchCsrfToken(sessionToken, csrfHeader)) {
        res.status(403).json({ error: '缺少或无效的工作台 CSRF 校验令牌。', code: 'csrf_invalid' });
        return;
      }
      await sessions.revokeByToken(sessionToken, 'user_logout');
    }
    res.clearCookie(sessionCookieName, sessionCookieOptions);
    res.json({ ok: true, revoked: Boolean(sessions && sessionToken) });
  });
  const tokenLoginSchema = z.strictObject({
    token: z.string().trim().min(1).max(16_384),
  });
  app.post('/workbench/auth/token', async (req, res) => {
    if (!sessions) {
      res.status(503).json({ error: '当前实例未启用服务端会话存储。' });
      return;
    }
    if (!tokenFallbackEnabled) {
      res.status(403).json({
        error: '管理员已禁用手动访问令牌登录，请使用已配置的身份认证方式连接。',
        code: 'token_fallback_disabled',
      });
      return;
    }
    if (!checkLoginRateLimit(req, res)) return;
    const parsed = tokenLoginSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: '请输入有效的访问令牌。' });
      return;
    }
    const identity = await verify(parsed.data.token).catch(() => null);
    if (!identity) {
      res.status(401).json({ error: '访问令牌无效或已过期。' });
      return;
    }
    if (!identity.scopes.includes('ontology:read') && !identity.scopes.includes('tasks:read')) {
      res.status(403).json({ error: '此令牌没有可用于工作台的访问权限。' });
      return;
    }
    const isDev = config.EIGOS_AUTH_MODE === 'development';
    const subject = identity.subject ?? (isDev ? 'local-developer' : identity.owner.slice(0, 12));
    try {
      const issued = await issueSession(req, res, {
        providerId: isDev ? 'development-token' : 'token',
        authMethod: 'token',
        owner: identity.owner,
        subject,
        displayName: isDev ? '本地开发身份' : identity.subject ?? undefined,
        scopes: identity.scopes,
        clientId: identity.clientId,
        ...(identity.expiresAt ? { maxExpiresAt: new Date(identity.expiresAt * 1000) } : {}),
      });
      res.json({
        authenticated: true,
        csrfToken: issued.csrfToken,
        session: issued.session,
      });
    } catch (error) {
      res.status(403).json({ error: (error as Error).message || '无法为该令牌建立工作台会话。' });
    }
  });
  for (const provider of identityProviders) {
    provider.mountRoutes?.({
      app,
      checkLoginRateLimit,
      issueSession,
      authorizePrincipal: options.authorizePrincipal,
    });
  }
  const providerRequest = (path: string, fields: Record<string, string>) => fetch(new URL(path, issuer), {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: new URLSearchParams(fields),
    redirect: 'error',
    signal: AbortSignal.timeout(15000),
  });
  app.post('/workbench/login/start', async (req, res) => {
    if (!clientId || !issuer) {
      res.status(503).json({ error: '请先配置工作台登录。' });
      return;
    }
    const now = Date.now(), ip = clientIp(req);
    const startCheck = startLimiter(ip, now);
    if (!startCheck.allowed) {
      res.setHeader('Retry-After', String(startCheck.retryAfterSeconds));
      res.status(429).json({ error: '当前登录请求过多，请稍后重试。' });
      return;
    }
    const previous = cookie(req);
    const ipSessionIds: string[] = [];
    for (const [id, session] of logins) {
      if (session.expires <= now || (previous && session.cookie === previous)) {
        logins.delete(id);
      } else if (session.ip === ip) {
        ipSessionIds.push(id);
      }
    }
    const ipStarting = startingByIp.get(ip) ?? 0;
    if (ipStarting >= maxPendingPerIp) {
      res.setHeader('Retry-After', '5');
      res.status(429).json({ error: '当前登录请求过多，请稍后重试。' });
      return;
    }
    while (ipSessionIds.length + ipStarting >= maxPendingPerIp && ipSessionIds.length > 0) {
      logins.delete(ipSessionIds.shift()!);
    }
    if (logins.size + starting >= maxPendingTotal) {
      res.setHeader('Retry-After', '15');
      res.status(429).json({ error: '当前登录请求过多，请稍后重试。' });
      return;
    }
    starting++;
    startingByIp.set(ip, ipStarting + 1);
    try {
      const response = await providerRequest('oauth/device/code', {
        client_id: clientId, audience: config.OAUTH_AUDIENCE!, scope: scopes,
      });
      if (!response.ok) throw new Error('Device authorization failed');
      const data = deviceSchema.parse(await response.json());
      if (new URL(data.verification_uri_complete).origin !== new URL(issuer).origin)
        throw new Error('Unexpected login provider URL');
      const id = randomUUID(), secret = randomUUID();
      const interval = Math.max(5, data.interval ?? 5), expiresIn = Math.min(data.expires_in, 900);
      const issued = Date.now();
      const activeForIp: string[] = [];
      for (const [existingId, existingSession] of logins) {
        if (existingSession.expires <= issued) logins.delete(existingId);
        else if (existingSession.ip === ip) activeForIp.push(existingId);
      }
      while (activeForIp.length >= maxPendingPerIp) {
        logins.delete(activeForIp.shift()!);
      }
      logins.set(id, {
        device: data.device_code, cookie: secret, interval, ip,
        expires: issued + expiresIn * 1000, next: issued + interval * 1000,
      });
      res.cookie('eigos_login', secret, { ...cookieOptions, maxAge: expiresIn * 1000 });
      res.json({ id, userCode: data.user_code, url: data.verification_uri_complete, interval, expiresIn });
    } catch {
      res.status(502).json({ error: '账户服务无法开始登录，请稍后重试。' });
    } finally {
      starting--;
      const remaining = (startingByIp.get(ip) ?? 1) - 1;
      if (remaining > 0) startingByIp.set(ip, remaining);
      else startingByIp.delete(ip);
    }
  });
  app.post('/workbench/login/poll', async (req, res) => {
    const pollCheck = pollLimiter(clientIp(req));
    if (!pollCheck.allowed) {
      res.setHeader('Retry-After', String(pollCheck.retryAfterSeconds));
      res.status(429).json({ error: '登录轮询请求过多，请稍后重试。' });
      return;
    }
    const id = z.uuid().parse(req.body?.id), session = logins.get(id);
    if (!clientId || !session || session.expires <= Date.now() || session.cookie !== cookie(req)) {
      res.status(403).json({ error: '登录会话已失效，请重新开始。' });
      return;
    }
    if (session.polling || Date.now() < session.next) {
      res.status(202).json({ pending: true, interval: session.interval });
      return;
    }
    session.polling = true;
    try {
      const response = await providerRequest('oauth/token', {
        client_id: clientId, device_code: session.device, grant_type: deviceGrant,
      });
      const data = z.object({
        error: z.string().optional(), access_token: z.string().optional(), expires_in: z.number().optional(),
      }).parse(await response.json());
      if (data.error === 'authorization_pending' || data.error === 'slow_down') {
        if (data.error === 'slow_down') session.interval += 5;
        res.status(202).json({ pending: true, interval: session.interval });
        return;
      }
      logins.delete(id);
      res.clearCookie('eigos_login', cookieOptions);
      if (!response.ok || !data.access_token || session.expires <= Date.now()) {
        res.status(403).json({ error: '登录已被拒绝或过期，请重新开始。' });
        return;
      }
      const identity = await verify(data.access_token).catch(() => null);
      if (identity?.clientId !== clientId || !identity.scopes.includes('ontology:read')) {
        res.status(403).json({ error: '此账户没有可用于工作台的访问权限。' });
        return;
      }
      if (sessions) {
        const issued = await issueSession(req, res, {
          providerId: 'device_oauth',
          authMethod: 'device_oauth',
          owner: identity.owner,
          subject: identity.subject ?? identity.owner.slice(0, 12),
          displayName: identity.subject,
          scopes: identity.scopes,
          clientId: identity.clientId,
          ...(identity.expiresAt ? { maxExpiresAt: new Date(identity.expiresAt * 1000) } : {}),
        });
        res.json({
          authenticated: true,
          csrfToken: issued.csrfToken,
          session: issued.session,
          accessToken: data.access_token,
          expiresIn: data.expires_in,
        });
        return;
      }
      res.json({ accessToken: data.access_token, expiresIn: data.expires_in });
    } catch {
      res.status(502).json({ error: '账户服务暂时无法验证登录，请重试。' });
    } finally {
      session.polling = false;
      session.next = Date.now() + session.interval * 1000;
    }
  });
  app.get(['/workbench/', '/workbench/index.html'], (req, res) => {
    sendPrecompressed(req, res, htmlPayload, 'text/html; charset=utf-8', {
      cacheControl: 'no-store',
      allowNotModified: false,
    });
  });
  const assets = express();
  assets.disable('x-powered-by');
  options.mountAssets?.(assets);
  assets.use('/workbench', (req, res, next) => {
    if (req.method !== 'GET' && req.method !== 'HEAD') {
      next();
      return;
    }
    let decoded: string;
    try {
      decoded = decodeURIComponent(req.path);
    } catch {
      next();
      return;
    }
    if (decoded.includes('\0') || decoded.includes('\\')) {
      next();
      return;
    }
    const normalized = posix.normalize(decoded);
    if (!normalized.startsWith('/') || normalized.includes('..') || normalized.split('/').some(seg => seg.startsWith('.'))) {
      next();
      return;
    }
    const cached = precompressedAssets.get(normalized);
    if (!cached) {
      next();
      return;
    }
    sendPrecompressed(req, res, cached.payload, cached.contentType, {
      ...(res.locals.immutableAsset ? { cacheControl: 'public, max-age=31536000, immutable' } : {}),
    });
  });
  assets.use(
    '/workbench',
    express.static(directory, {
      dotfiles: 'deny',
      index: false,
      setHeaders: (res) => {
        if (res.locals.immutableAsset) {
          res.setHeader('Cache-Control', 'public, max-age=31536000, immutable');
        }
      },
    }),
  );
  app.use(assetRoot, (req, res, next) => {
    res.locals.immutableAsset = true;
    const original = req.url;
    req.url = '/workbench' + original;
    assets(req, res, (error?: unknown) => {
      req.url = original;
      delete res.locals.immutableAsset;
      next(error);
    });
  });
  app.use(assets);
}
