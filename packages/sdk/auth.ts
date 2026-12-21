/**
 * Zero-dependency OAuth 2.0 PKCE (RFC 7636) and Token Auto-Refresh utilities for the MDN Foundry OSDK.
 *
 * Uses standard Web Crypto (`crypto.getRandomValues`, `crypto.subtle.digest`) and Fetch APIs so it
 * works identically in Node.js (>= 22) and browser environments without external dependencies.
 */

export interface PkceChallenge {
  readonly codeVerifier: string;
  readonly codeChallenge: string;
  readonly codeChallengeMethod: 'S256';
}

export interface AuthorizeUrlOptions {
  authorizeEndpoint: string;
  clientId: string;
  redirectUri: string;
  codeChallenge: string;
  codeChallengeMethod?: 'S256';
  scope?: string | readonly string[];
  state?: string;
  nonce?: string;
  audience?: string;
  prompt?: string;
  extraParams?: Readonly<Record<string, string>>;
}

export interface ExchangeAuthorizationCodeOptions {
  tokenEndpoint: string;
  clientId: string;
  code: string;
  redirectUri: string;
  codeVerifier: string;
  clientSecret?: string;
  scope?: string | readonly string[];
  fetch?: typeof fetch;
  signal?: AbortSignal;
  now?: () => number;
}

export interface RefreshAccessTokenOptions {
  tokenEndpoint: string;
  clientId: string;
  refreshToken: string;
  clientSecret?: string;
  scope?: string | readonly string[];
  fetch?: typeof fetch;
  signal?: AbortSignal;
  now?: () => number;
}

export interface OAuthTokenSet {
  readonly accessToken: string;
  readonly tokenType: string;
  readonly expiresIn?: number;
  /** Absolute epoch milliseconds when `accessToken` expires. */
  readonly expiresAt?: number;
  readonly refreshToken?: string;
  readonly scope?: string;
  readonly idToken?: string;
}

export interface TokenManagerOptions {
  tokenEndpoint?: string;
  clientId?: string;
  clientSecret?: string;
  scope?: string | readonly string[];
  /** Initial token set (if already acquired via PKCE or device flow). */
  initialToken?: OAuthTokenSet;
  /** Optional custom refresh function (overrides built-in `refresh_token` exchange). */
  refresh?: (current: OAuthTokenSet | null, signal?: AbortSignal) => Promise<OAuthTokenSet>;
  /** Milliseconds before `expiresAt` to proactively refresh (default: 30_000 ms). */
  refreshLeewayMs?: number;
  /** Invoked whenever a new token set is stored or refreshed. */
  onTokenUpdate?: (token: OAuthTokenSet) => void;
  fetch?: typeof fetch;
  now?: () => number;
}

export class OAuthError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly oauthError?: string,
    readonly oauthErrorDescription?: string,
  ) {
    super(message);
    this.name = 'OAuthError';
  }
}

const PKCE_VERIFIER_MIN_BYTES = 32;
const PKCE_VERIFIER_MAX_BYTES = 96;
const PKCE_VERIFIER_REGEX = /^[A-Za-z0-9._~-]{43,128}$/;

function bytesToBase64Url(bytes: Uint8Array): string {
  let binary = '';
  for (let i = 0; i < bytes.length; i++) {
    binary += String.fromCharCode(bytes[i]!);
  }
  return btoa(binary).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
}

function normalizeScope(scope?: string | readonly string[]): string | undefined {
  if (scope === undefined) return undefined;
  if (typeof scope === 'string') {
    const trimmed = scope.trim();
    return trimmed || undefined;
  }
  const joined = scope.map(s => s.trim()).filter(Boolean).join(' ');
  return joined || undefined;
}

function isLocalhostHost(hostname: string): boolean {
  const lower = hostname.toLowerCase().replace(/^\[|\]$/g, '');
  return lower === 'localhost' || lower === '127.0.0.1' || lower === '::1';
}

function validateOAuthEndpointUrl(raw: string, label: string): URL {
  let parsed: URL;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error(`Invalid ${label} URL`);
  }
  if (parsed.protocol !== 'https:' && !(parsed.protocol === 'http:' && isLocalhostHost(parsed.hostname))) {
    throw new Error(`${label} must use https:// (plain http:// is only allowed for localhost/loopback)`);
  }
  if (parsed.username || parsed.password) {
    throw new Error(`${label} must not embed credentials`);
  }
  return parsed;
}

function requireNonEmpty(value: string, label: string): string {
  const trimmed = value.trim();
  if (!trimmed) throw new Error(`${label} is required`);
  return trimmed;
}

/**
 * Generates an RFC 7636 PKCE verifier and S256 challenge using Web Crypto.
 * @param byteLength Entropy in bytes (32..96; default 32 -> 43-char base64url verifier).
 */
export async function createPkceChallenge(byteLength = 32): Promise<PkceChallenge> {
  if (!Number.isInteger(byteLength) || byteLength < PKCE_VERIFIER_MIN_BYTES || byteLength > PKCE_VERIFIER_MAX_BYTES) {
    throw new Error(`PKCE verifier byteLength must be an integer between ${PKCE_VERIFIER_MIN_BYTES} and ${PKCE_VERIFIER_MAX_BYTES}`);
  }
  const cryptoObj = globalThis.crypto;
  if (!cryptoObj?.getRandomValues || !cryptoObj?.subtle) {
    throw new Error('Web Crypto API (crypto.getRandomValues + crypto.subtle) is required for PKCE');
  }
  const verifierBytes = new Uint8Array(byteLength);
  cryptoObj.getRandomValues(verifierBytes);
  const codeVerifier = bytesToBase64Url(verifierBytes);
  const digestBuffer = await cryptoObj.subtle.digest('SHA-256', new TextEncoder().encode(codeVerifier));
  const codeChallenge = bytesToBase64Url(new Uint8Array(digestBuffer));
  return {
    codeVerifier,
    codeChallenge,
    codeChallengeMethod: 'S256',
  };
}

/**
 * Generates a cryptographically random opaque `state` parameter for CSRF protection.
 */
export function createOAuthState(byteLength = 24): string {
  if (!Number.isInteger(byteLength) || byteLength < 16 || byteLength > 64) {
    throw new Error('OAuth state byteLength must be an integer between 16 and 64');
  }
  const bytes = new Uint8Array(byteLength);
  globalThis.crypto.getRandomValues(bytes);
  return bytesToBase64Url(bytes);
}

/**
 * Builds an OAuth 2.0 Authorization Code + PKCE URL (`response_type=code`, `code_challenge_method=S256`).
 */
export function buildAuthorizeUrl(options: AuthorizeUrlOptions): string {
  const url = validateOAuthEndpointUrl(options.authorizeEndpoint, 'authorizeEndpoint');
  const clientId = requireNonEmpty(options.clientId, 'clientId');
  const redirectUri = requireNonEmpty(options.redirectUri, 'redirectUri');
  const codeChallenge = requireNonEmpty(options.codeChallenge, 'codeChallenge');
  const method = options.codeChallengeMethod ?? 'S256';
  if (method !== 'S256') {
    throw new Error('Only PKCE codeChallengeMethod "S256" is supported');
  }

  url.searchParams.set('response_type', 'code');
  url.searchParams.set('client_id', clientId);
  url.searchParams.set('redirect_uri', redirectUri);
  url.searchParams.set('code_challenge', codeChallenge);
  url.searchParams.set('code_challenge_method', 'S256');
  const scope = normalizeScope(options.scope);
  if (scope) url.searchParams.set('scope', scope);
  if (options.state) url.searchParams.set('state', options.state);
  if (options.nonce) url.searchParams.set('nonce', options.nonce);
  if (options.audience) url.searchParams.set('audience', options.audience);
  if (options.prompt) url.searchParams.set('prompt', options.prompt);
  if (options.extraParams) {
    for (const [key, val] of Object.entries(options.extraParams)) {
      if (
        key === 'response_type'
        || key === 'client_id'
        || key === 'redirect_uri'
        || key === 'code_challenge'
        || key === 'code_challenge_method'
      ) {
        continue;
      }
      url.searchParams.set(key, val);
    }
  }
  return url.toString();
}

function parseTokenResponsePayload(raw: unknown, nowMs: number, fallbackRefreshToken?: string): OAuthTokenSet {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) {
    throw new OAuthError('OAuth token endpoint returned a non-object response', 502, 'invalid_response');
  }
  const record = raw as Record<string, unknown>;
  const accessToken = typeof record.access_token === 'string' ? record.access_token.trim() : '';
  if (!accessToken) {
    throw new OAuthError('OAuth token response is missing access_token', 502, 'invalid_response');
  }
  const tokenType = typeof record.token_type === 'string' && record.token_type.trim()
    ? record.token_type.trim()
    : 'Bearer';
  const rawExpiresIn = record.expires_in;
  const expiresIn =
    typeof rawExpiresIn === 'number' && Number.isFinite(rawExpiresIn) && rawExpiresIn >= 0
      ? rawExpiresIn
      : typeof rawExpiresIn === 'string' && /^\d+(?:\.\d+)?$/.test(rawExpiresIn.trim())
        ? Number(rawExpiresIn.trim())
        : undefined;
  const expiresAt = expiresIn !== undefined ? nowMs + Math.floor(expiresIn * 1000) : undefined;
  const refreshToken =
    typeof record.refresh_token === 'string' && record.refresh_token.trim()
      ? record.refresh_token.trim()
      : fallbackRefreshToken;
  const scope = typeof record.scope === 'string' && record.scope.trim() ? record.scope.trim() : undefined;
  const idToken = typeof record.id_token === 'string' && record.id_token.trim() ? record.id_token.trim() : undefined;
  return {
    accessToken,
    tokenType,
    ...(expiresIn !== undefined ? { expiresIn } : {}),
    ...(expiresAt !== undefined ? { expiresAt } : {}),
    ...(refreshToken ? { refreshToken } : {}),
    ...(scope ? { scope } : {}),
    ...(idToken ? { idToken } : {}),
  };
}

async function postTokenEndpoint(
  tokenEndpoint: string,
  form: URLSearchParams,
  fetcher: typeof fetch,
  signal: AbortSignal | undefined,
  nowMs: number,
  fallbackRefreshToken?: string,
): Promise<OAuthTokenSet> {
  const url = validateOAuthEndpointUrl(tokenEndpoint, 'tokenEndpoint');
  const response = await fetcher(url, {
    method: 'POST',
    signal,
    headers: {
      'Content-Type': 'application/x-www-form-urlencoded',
      Accept: 'application/json',
    },
    body: form.toString(),
  });
  const body = await response.json().catch(() => null);
  if (!response.ok) {
    const rec = body && typeof body === 'object' && !Array.isArray(body) ? (body as Record<string, unknown>) : null;
    const oauthErr = typeof rec?.error === 'string' ? rec.error : undefined;
    const oauthDesc = typeof rec?.error_description === 'string' ? rec.error_description : undefined;
    const msg = oauthErr
      ? `OAuth token exchange failed (${response.status}): ${oauthErr}${oauthDesc ? ` — ${oauthDesc}` : ''}`
      : `OAuth token exchange failed (${response.status})`;
    throw new OAuthError(msg, response.status, oauthErr, oauthDesc);
  }
  return parseTokenResponsePayload(body, nowMs, fallbackRefreshToken);
}

/**
 * Exchanges an OAuth 2.0 authorization code + PKCE `code_verifier` for an access token set.
 */
export async function exchangeAuthorizationCode(options: ExchangeAuthorizationCodeOptions): Promise<OAuthTokenSet> {
  const clientId = requireNonEmpty(options.clientId, 'clientId');
  const code = requireNonEmpty(options.code, 'code');
  const redirectUri = requireNonEmpty(options.redirectUri, 'redirectUri');
  const codeVerifier = requireNonEmpty(options.codeVerifier, 'codeVerifier');
  if (!PKCE_VERIFIER_REGEX.test(codeVerifier)) {
    throw new Error('codeVerifier must be 43..128 RFC 7636 unreserved characters');
  }
  const form = new URLSearchParams();
  form.set('grant_type', 'authorization_code');
  form.set('client_id', clientId);
  form.set('code', code);
  form.set('redirect_uri', redirectUri);
  form.set('code_verifier', codeVerifier);
  if (options.clientSecret) form.set('client_secret', options.clientSecret);
  const scope = normalizeScope(options.scope);
  if (scope) form.set('scope', scope);

  const fetcher = options.fetch ?? fetch;
  const nowMs = (options.now ?? Date.now)();
  return postTokenEndpoint(options.tokenEndpoint, form, fetcher, options.signal, nowMs);
}

/**
 * Exchanges a refresh token for a fresh OAuth 2.0 token set (`grant_type=refresh_token`).
 */
export async function refreshAccessToken(options: RefreshAccessTokenOptions): Promise<OAuthTokenSet> {
  const clientId = requireNonEmpty(options.clientId, 'clientId');
  const refreshToken = requireNonEmpty(options.refreshToken, 'refreshToken');
  const form = new URLSearchParams();
  form.set('grant_type', 'refresh_token');
  form.set('client_id', clientId);
  form.set('refresh_token', refreshToken);
  if (options.clientSecret) form.set('client_secret', options.clientSecret);
  const scope = normalizeScope(options.scope);
  if (scope) form.set('scope', scope);

  const fetcher = options.fetch ?? fetch;
  const nowMs = (options.now ?? Date.now)();
  return postTokenEndpoint(options.tokenEndpoint, form, fetcher, options.signal, nowMs, refreshToken);
}

/**
 * Concurrency-safe OAuth 2.0 token manager with single-flight proactive auto-refresh.
 * Plugs directly into `OntologyClient` via `token: tokenManager.asTokenProvider()`.
 */
export class TokenManager {
  private token: OAuthTokenSet | null;
  private inflight: Promise<OAuthTokenSet> | null = null;
  private generation = 0;
  private readonly refreshLeewayMs: number;
  private readonly fetcher: typeof fetch;
  private readonly now: () => number;

  constructor(private readonly options: TokenManagerOptions) {
    this.token = options.initialToken ? { ...options.initialToken } : null;
    this.refreshLeewayMs = Math.max(0, options.refreshLeewayMs ?? 30_000);
    this.fetcher = options.fetch ?? fetch;
    this.now = options.now ?? Date.now;
  }

  /** Replace the cached token set (e.g. after completing interactive PKCE sign-in). */
  setToken(token: OAuthTokenSet): void {
    this.generation++;
    this.token = { ...token };
    this.inflight = null;
    this.options.onTokenUpdate?.(this.token);
  }

  /** Clear cached tokens (e.g. on logout). */
  clear(): void {
    this.generation++;
    this.token = null;
    this.inflight = null;
  }

  /** Non-secret diagnostic metadata (safe for logging). */
  status(): { hasAccessToken: boolean; hasRefreshToken: boolean; expiresAt?: number; expired: boolean } {
    const nowMs = this.now();
    const hasAccessToken = Boolean(this.token?.accessToken);
    const expiresAt = this.token?.expiresAt;
    const expired = !hasAccessToken || (expiresAt !== undefined && nowMs >= expiresAt - this.refreshLeewayMs);
    return {
      hasAccessToken,
      hasRefreshToken: Boolean(this.token?.refreshToken),
      ...(expiresAt !== undefined ? { expiresAt } : {}),
      expired,
    };
  }

  /** Prevent accidental secret leakage via `JSON.stringify(tokenManager)`. */
  toJSON() {
    return this.status();
  }

  private needsRefresh(): boolean {
    if (!this.token?.accessToken) return true;
    if (this.token.expiresAt === undefined) return false;
    return this.now() >= this.token.expiresAt - this.refreshLeewayMs;
  }

  private async runRefresh(signal?: AbortSignal): Promise<OAuthTokenSet> {
    if (this.options.refresh) {
      return this.options.refresh(this.token, signal);
    }
    const refreshToken = this.token?.refreshToken;
    if (!refreshToken) {
      throw new OAuthError('Access token expired and no refresh token is available', 401, 'refresh_token_missing');
    }
    if (!this.options.tokenEndpoint || !this.options.clientId) {
      throw new OAuthError('TokenManager requires tokenEndpoint and clientId to refresh tokens', 400, 'invalid_configuration');
    }
    return refreshAccessToken({
      tokenEndpoint: this.options.tokenEndpoint,
      clientId: this.options.clientId,
      clientSecret: this.options.clientSecret,
      refreshToken,
      scope: this.options.scope,
      fetch: this.fetcher,
      signal,
      now: this.now,
    });
  }

  /**
   * Returns a valid access token, transparently refreshing if expired or within `refreshLeewayMs`.
   * Concurrent callers share a single in-flight refresh request (single-flight).
   */
  async getAccessToken(options: { forceRefresh?: boolean; signal?: AbortSignal } = {}): Promise<string> {
    if (options.signal?.aborted) {
      throw options.signal.reason ?? new DOMException('The operation was aborted', 'AbortError');
    }
    if (!options.forceRefresh && !this.needsRefresh() && this.token) {
      return this.token.accessToken;
    }
    if (!this.inflight) {
      const gen = this.generation;
      const pending = this.runRefresh(undefined)
        .then(next => {
          if (this.generation !== gen) {
            throw new OAuthError(
              'Token refresh invalidated by concurrent token update or logout',
              401,
              'token_generation_invalidated',
            );
          }
          this.token = { ...next };
          this.options.onTokenUpdate?.(this.token);
          return next;
        })
        .finally(() => {
          if (this.inflight === pending) {
            this.inflight = null;
          }
        });
      this.inflight = pending;
    }
    const shared = this.inflight;
    const signal = options.signal;
    const updated = signal
      ? await new Promise<OAuthTokenSet>((resolve, reject) => {
          const onAbort = () => reject(signal.reason ?? new DOMException('The operation was aborted', 'AbortError'));
          if (signal.aborted) {
            onAbort();
            return;
          }
          signal.addEventListener('abort', onAbort, { once: true });
          shared.then(
            val => {
              signal.removeEventListener('abort', onAbort);
              resolve(val);
            },
            err => {
              signal.removeEventListener('abort', onAbort);
              reject(err);
            },
          );
        })
      : await shared;
    return updated.accessToken;
  }

  /** Returns a `() => Promise<string>` callback compatible with `OntologyClient({ token })`. */
  asTokenProvider(): () => Promise<string> {
    return () => this.getAccessToken();
  }
}
