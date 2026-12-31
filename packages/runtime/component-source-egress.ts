import { lookup } from 'node:dns/promises';
import { readFileSync } from 'node:fs';
import { request as httpRequest } from 'node:http';
import { request } from 'node:https';
import { BlockList, isIP } from 'node:net';
import { z } from 'zod';
import { foundryEnv } from '../core/env-compat.js';
import { InvalidInput, PermissionDenied, SourceReadFailure, digest } from '../core/identity.js';
import { ontologyName, webhookMethod, webhookPath } from '../ontology/schema.js';
import { allowsClassification, classificationSchema, type Classification } from '../ontology/classification.js';
import { ComponentSourceSecrets } from './component-source-secrets.js';
import { ComponentOAuthGrants, SourceOAuthReauthorization, SourceOAuthRejection } from './component-source-oauth.js';
import type { Database } from './database.js';
import { activeProviderResilienceScope } from './external-operations.js';
import { ProviderBudgetExceeded, ProviderResilience } from './provider-budgets.js';

const method = z.enum(['GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE']);
const httpsUrl = z.url().transform(value => new URL(value)).refine(url =>
  url.protocol === 'https:' && !url.username && !url.password && !url.hash, 'An HTTPS URL without credentials or fragment is required');
const secretName = z.string().regex(/^[A-Za-z0-9_-]{1,100}$/);
const oauthClient = {
  tokenUrl: httpsUrl.refine(url => !url.search, 'The token URL must have no query'),
  clientId: z.string().min(1).max(200),
  clientSecret: secretName,
};
const oauthSchema = z.discriminatedUnion('grant', [
  z.strictObject({ ...oauthClient, grant: z.literal('client_credentials'), scope: z.string().min(1).max(1000).optional() }),
  z.strictObject({ ...oauthClient, grant: z.literal('refresh_token'), refreshTokenSecret: secretName }),
]);
type OAuth = z.infer<typeof oauthSchema>;
const tokenResponse = z.object({
  access_token: z.string().min(1).max(32768).regex(/^[^\r\n]+$/),
  token_type: z.string().refine(value => value.toLowerCase() === 'bearer'),
  expires_in: z.number().int().positive().max(86400).optional(),
  refresh_token: z.string().min(1).max(64 * 1024).optional(),
});
const knownRejections = new Set(['invalid_request', 'invalid_client', 'unauthorized_client', 'unsupported_grant_type',
  'invalid_scope', 'temporarily_unavailable', 'server_error']);
const connectionSchema = z.strictObject({
  baseUrl: httpsUrl.refine(url => !url.search && url.pathname.endsWith('/'), 'The base must end with / and have no query'),
  methods: z.array(method).min(1).max(6),
  networks: z.array(z.string().min(3).max(90)).max(32).optional(),
  bearerSecret: secretName.optional(),
  oauth: oauthSchema.optional(),
  webhooks: z.array(z.strictObject({ method: webhookMethod, path: webhookPath, clearance: classificationSchema }))
    .min(1).max(50).optional(),
  // POST endpoints that only compute an answer at the provider, such as embeddings or search, and change nothing there.
  // A read-only Function may POST to exactly these paths; any other write is an Action effect.
  readPostPaths: z.array(webhookPath).min(1).max(50).optional(),
}).refine(value => !value.bearerSecret || !value.oauth, 'Configure one Source credential mechanism');
export const componentHttpConnections = z.record(ontologyName, connectionSchema);
type Method = z.infer<typeof method>;
type Connection = z.infer<typeof connectionSchema>;
const outboundRequest = z.strictObject({
  path: z.string().min(1).max(4096),
  method: method.default('GET'),
  body: z.string().max(256 * 1024).optional(),
  contentType: z.enum(['application/json', 'text/plain']).default('application/json'),
});
const responseLimit = 1 << 20;
type OutboundContext = ({ mode: 'read' } | { mode: 'effect'; idempotencyKey: string; classification: Classification }) & {
  signal: AbortSignal;
  owner?: string;
  allowReadReconcile?: boolean;
  /** Revalidates the current source permission and, for effects, the persisted dispatch authorization. */
  authorize: (source: string, method: Method) => Promise<void>;
  secret: (name: string) => Promise<string>;
};
type RequestOptions = {
  method: Method; body?: string; headers: Record<string, string>; networks?: string[]; signal: AbortSignal;
};
type ReadResponse = { status: number; contentType: string | null; body: string; retryAfter?: string | null };
type Transport = (url: URL, options: RequestOptions) => Promise<ReadResponse>;
type TimedToken = { value: string; validUntil: number };
type EgressRecord = { source: string; outcome: 'returned' | 'denied' | 'failed'; status?: number };

function networkList(networks: readonly string[]) {
  const rules = new BlockList();
  for (const configured of networks) {
    const [address, length, extra] = configured.split('/');
    const family = isIP(address ?? ''), prefix = Number(length);
    if (!family || extra !== undefined || !length || !/^\d+$/.test(length) || prefix > (family === 4 ? 32 : 128))
      throw new InvalidInput('Invalid Source network');
    rules.addSubnet(address!, prefix, family === 4 ? 'ipv4' : 'ipv6');
  }
  return rules;
}

const restricted = networkList([
  '0.0.0.0/8', '10.0.0.0/8', '100.64.0.0/10', '127.0.0.0/8', '169.254.0.0/16', '172.16.0.0/12',
  '192.0.0.0/24', '192.0.2.0/24', '192.168.0.0/16', '198.18.0.0/15', '198.51.100.0/24', '203.0.113.0/24',
  '224.0.0.0/3', '2001:db8::/32', '2002::/16',
]);
const globalV6 = networkList(['2000::/3']);
const reservedMetadata = networkList(['169.254.0.0/16', '100.100.100.200/32', 'fd00:ec2::254/128']);
const loopbackNetworks = networkList(['127.0.0.0/8', '::1/128']);

function isLoopbackAddress(address: string, family: number) {
  return loopbackNetworks.check(address, family === 4 ? 'ipv4' : 'ipv6');
}

export function isLoopbackIpAddress(address: string, family: number): boolean {
  return isLoopbackAddress(address, family);
}

function allowedAddress(address: string, family: number, networks?: BlockList) {
  const type = family === 4 ? 'ipv4' : 'ipv6';
  if (reservedMetadata.check(address, type)) return false;
  if (networks) return networks.check(address, type);
  return !restricted.check(address, type) && (family === 4 || globalV6.check(address, 'ipv6'));
}

export function isAllowedPublicIpAddress(address: string, family: number): boolean {
  return allowedAddress(address, family);
}

export interface SafeOutboundHttpOptions {
  method?: 'GET' | 'POST';
  headers?: Record<string, string>;
  body?: string;
  allowLoopbackHttp?: boolean;
  timeoutMs?: number;
  maxBytes?: number;
  signal?: AbortSignal;
}

/**
 * DNS-pinned, redirect-denying, size-bounded outbound HTTP(S) request reusing EIGOS's public egress blocklist.
 * Plain HTTP is strictly refused unless `allowLoopbackHttp: true` AND every resolved address is loopback.
 */
export async function safeOutboundHttpRequest(
  rawUrl: string,
  options: SafeOutboundHttpOptions = {},
): Promise<{ status: number; contentType: string | null; body: string }> {
  let url: URL;
  try {
    url = new URL(rawUrl);
  } catch {
    throw new InvalidInput('Invalid outbound URL');
  }
  if (url.username || url.password || url.hash) {
    throw new InvalidInput('Outbound URL must not contain credentials or fragment');
  }
  const allowLoopback = options.allowLoopbackHttp === true;
  if (url.protocol !== 'https:' && !(allowLoopback && url.protocol === 'http:')) {
    throw new PermissionDenied('Outbound URL must use HTTPS');
  }
  const hostname = url.hostname.replace(/^\[|\]$/g, '');
  const literal = isIP(hostname);
  const addresses = literal
    ? [{ address: hostname, family: literal }]
    : await lookup(hostname, { all: true }).catch(() => {
        throw new SourceRequestNotDispatched();
      });
  const combinedSignal = options.signal
    ? AbortSignal.any([options.signal, AbortSignal.timeout(options.timeoutMs ?? 8_000)])
    : AbortSignal.timeout(options.timeoutMs ?? 8_000);
  if (combinedSignal.aborted) throw new SourceRequestNotDispatched();
  if (!addresses.length) throw new PermissionDenied('Outbound URL could not be resolved');
  for (const { address, family } of addresses) {
    if (url.protocol === 'http:') {
      if (!isLoopbackAddress(address, family)) {
        throw new PermissionDenied('Plain HTTP outbound requests are restricted to loopback addresses');
      }
    } else if (!(allowedAddress(address, family) || (allowLoopback && isLoopbackAddress(address, family)))) {
      throw new PermissionDenied('Outbound URL resolved outside allowed public networks');
    }
  }
  const pinned = addresses[0]!;
  const maxBytes = options.maxBytes ?? 256 * 1024;
  const doRequest = url.protocol === 'http:' ? httpRequest : request;
  const reply = await new Promise<{ status: number; contentType: string | null; body: string }>((resolve, reject) => {
    const outgoing = doRequest(
      url,
      {
        method: options.method ?? 'GET',
        headers: options.headers ?? {},
        signal: combinedSignal,
        agent: false,
        family: pinned.family,
        lookup: (_hostname, _opts, callback) => callback(null, pinned.address, pinned.family),
      },
      response => {
        const status = response.statusCode ?? 502;
        if (status >= 300 && status < 400) {
          response.resume();
          reject(new PermissionDenied('Outbound redirects are not allowed'));
          return;
        }
        const chunks: Buffer[] = [];
        let bytes = 0;
        response.on('error', reject);
        response.on('data', (chunk: Buffer) => {
          bytes += chunk.length;
          if (bytes > maxBytes) {
            response.destroy(new SourceReadFailure('Outbound response exceeds maximum allowed size'));
          } else {
            chunks.push(chunk);
          }
        });
        response.once('end', () => {
          resolve({
            status,
            contentType: response.headers['content-type'] ?? null,
            body: Buffer.concat(chunks).toString('utf8'),
          });
        });
      },
    );
    outgoing.once('error', reject);
    outgoing.end(options.body);
  });
  return reply;
}

class SourceRequestNotDispatched extends SourceReadFailure {
  constructor() { super('Source connection could not be resolved'); }
}

async function httpsTransport(url: URL, options: RequestOptions): Promise<ReadResponse> {
  const hostname = url.hostname.replace(/^\[|\]$/g, '');
  const literal = isIP(hostname);
  const addresses = literal ? [{ address: hostname, family: literal }]
    : await lookup(hostname, { all: true }).catch(() => { throw new SourceRequestNotDispatched(); });
  if (options.signal.aborted) throw new SourceRequestNotDispatched();
  const networks = options.networks && networkList(options.networks);
  if (!addresses.length || addresses.some(({ address, family }) => !allowedAddress(address, family, networks)))
    throw new PermissionDenied('Source resolved outside its egress network');
  const pinned = addresses[0]!;
  return await new Promise<ReadResponse>((resolve, reject) => {
    // Resolve once, then connect to the checked address. Retain the HTTPS hostname for certificate checks.
    const outgoing = request(url, {
      method: options.method, headers: options.headers, signal: options.signal, agent: false, family: pinned.family,
      lookup: (_hostname, _options, callback) => callback(null, pinned.address, pinned.family),
    }, response => {
      const chunks: Buffer[] = [];
      let bytes = 0;
      response.on('error', reject);
      response.on('data', (chunk: Buffer) => {
        bytes += chunk.length;
        if (bytes > responseLimit) response.destroy(new SourceReadFailure('Source response is too large'));
        else chunks.push(chunk);
      });
      response.once('end', () => {
        const rawRetryAfter = response.headers['retry-after'];
        const retryAfter = Array.isArray(rawRetryAfter) ? rawRetryAfter[0] ?? null : rawRetryAfter ?? null;
        resolve({
          status: response.statusCode ?? 502,
          contentType: response.headers['content-type'] ?? null,
          body: Buffer.concat(chunks).toString(),
          ...(retryAfter !== null ? { retryAfter } : {}),
        });
      });
    });
    outgoing.once('error', reject);
    outgoing.end(options.body);
  });
}

function targetUrl(connection: Connection, path: string) {
  if (!path.startsWith('/') || path.startsWith('//') || /[\\#\u0000-\u001f]/u.test(path))
    throw new PermissionDenied('Source request must use a relative path within its base');
  const target = new URL(path, connection.baseUrl);
  if (target.origin !== connection.baseUrl.origin || !target.pathname.startsWith(connection.baseUrl.pathname))
    throw new PermissionDenied('Source request is outside its allowed base');
  return target;
}

/** A Function receives access to one declared Source. The runtime owns authorization, connection details and credentials. */
export class ComponentSourceEgress {
  private readonly connections: z.infer<typeof componentHttpConnections>;
  private readonly tokens = new Map<string, Promise<TimedToken>>();

  constructor(configuration: unknown, private readonly transport: Transport = httpsTransport,
    private readonly audit: (entry: EgressRecord) => void = entry => { console.info(JSON.stringify({ event: 'function_source_egress', ...entry })); },
    private readonly grants?: ComponentOAuthGrants,
    private readonly resilience: ProviderResilience = new ProviderResilience()) {
    this.connections = componentHttpConnections.parse(configuration);
    for (const connection of Object.values(this.connections)) {
      if (connection.networks) networkList(connection.networks);
      const destinations = new Set<string>();
      for (const webhook of connection.webhooks ?? []) {
        const target = targetUrl(connection, webhook.path), key = webhook.method + ' ' + target.href;
        if (!connection.methods.includes(webhook.method) || destinations.has(key))
          throw new InvalidInput('Webhook targets need unique allowed methods and paths');
        destinations.add(key);
      }
      const readPosts = new Set<string>();
      for (const path of connection.readPostPaths ?? []) {
        const target = targetUrl(connection, path).href;
        if (!connection.methods.includes('POST') || readPosts.has(target))
          throw new InvalidInput('Read POST paths need POST among the Source methods and unique paths');
        readPosts.add(target);
      }
      if (connection.oauth?.grant === 'refresh_token' && !this.grants)
        throw new Error('Configure encrypted Source OAuth grant storage');
    }
  }

  get providerResilience(): ProviderResilience {
    return this.resilience;
  }

  binding(source: string) {
    const connection = Object.hasOwn(this.connections, source) ? this.connections[source] : undefined;
    if (!connection) throw new PermissionDenied('The declared Source has no HTTP connection');
    const { oauth, ...transport } = connection;
    return digest({ ...transport, baseUrl: connection.baseUrl.href, ...(oauth ? { oauth: { ...oauth, tokenUrl: oauth.tokenUrl.href } } : {}) });
  }

  /** Whether a read-only Function may POST to `path`: one of the Source's read POST paths, compared as resolved URLs. */
  private readPost(connection: Connection, path: string) {
    if (!connection.readPostPaths) return false;
    let target: string;
    try { target = targetUrl(connection, path).href; } catch { return false; }
    return connection.readPostPaths.some(allowed => targetUrl(connection, allowed).href === target);
  }

  webhookBinding(source: string, method: Method, path: string, label?: Classification) {
    const binding = this.binding(source), connection = this.connections[source]!;
    const target = targetUrl(connection, path);
    const permission = connection.webhooks?.find(rule => rule.method === method && targetUrl(connection, rule.path).href === target.href);
    if (!permission || label && !allowsClassification(permission.clearance, label))
      throw new PermissionDenied('Source webhook exceeds its destination policy');
    return binding;
  }

  private async clientToken(source: string, oauth: Extract<OAuth, { grant: 'client_credentials' }>, context: OutboundContext,
    networks: string[] | undefined): Promise<TimedToken> {
    const current = this.tokens.get(source);
    if (current) {
      const known = await current;
      if (known.validUntil > Date.now()) return known;
    }
    // Deduplicate refreshes within a process. A canceled Function must not cancel another caller's pending token exchange.
    const replacement = this.tokens.get(source);
    if (replacement && replacement !== current) return replacement;
    const refresh = context.secret(oauth.clientSecret).then(credential => this.exchangeToken(oauth, credential, networks));
    this.tokens.set(source, refresh);
    try {
      return await refresh;
    } catch (error) {
      if (this.tokens.get(source) === refresh) this.tokens.delete(source);
      throw error;
    }
  }

  private async refreshToken(source: string, method: Method, oauth: Extract<OAuth, { grant: 'refresh_token' }>,
    context: OutboundContext, networks: string[] | undefined, signal: AbortSignal) {
    // Alias or egress policy changes may reuse the same provider grant. A new seed name creates a new grant.
    const identity = digest({ endpoint: oauth.tokenUrl.href, client: oauth.clientId, secret: oauth.refreshTokenSecret });
    return this.grants!.token(identity, () => context.secret(oauth.refreshTokenSecret), async refreshToken => {
      let credential: string;
      try {
        await context.authorize(source, method);
        signal.throwIfAborted();
        credential = await context.secret(oauth.clientSecret);
        signal.throwIfAborted();
      } catch (error) { throw new SourceOAuthRejection(error); }
      const result = await this.exchangeToken(oauth, credential, networks, refreshToken);
      return { accessToken: result.value, validUntil: result.validUntil, refreshToken: result.refreshToken ?? refreshToken };
    }, signal);
  }

  private async exchangeToken(oauth: OAuth, credential: string, networks?: string[], refreshToken?: string) {
    const body = new URLSearchParams({ grant_type: oauth.grant });
    if (oauth.grant === 'client_credentials' && oauth.scope) body.set('scope', oauth.scope);
    if (refreshToken !== undefined) body.set('refresh_token', refreshToken);
    const encode = (value: string) => new URLSearchParams({ v: value }).toString().slice(2);
    const header = Buffer.from(encode(oauth.clientId) + ':' + encode(credential)).toString('base64');
    const reply = await this.transport(oauth.tokenUrl, {
      method: 'POST', body: body.toString(), networks, signal: AbortSignal.timeout(10000),
      headers: { authorization: 'Basic ' + header, accept: 'application/json', 'content-type': 'application/x-www-form-urlencoded' },
    }).catch((error: unknown) => {
      if (oauth.grant === 'refresh_token' && (error instanceof PermissionDenied || error instanceof SourceRequestNotDispatched))
        throw new SourceOAuthRejection(error);
      throw error;
    });
    let raw: unknown;
    try { raw = JSON.parse(reply.body); } catch { throw new SourceReadFailure('Source OAuth token response is invalid'); }
    if (reply.status < 200 || reply.status >= 300) {
      const error = z.object({ error: z.string() }).safeParse(raw);
      if (reply.status >= 400 && reply.status < 500 && error.success && knownRejections.has(error.data.error))
        throw new SourceOAuthRejection();
      throw Object.assign(new SourceReadFailure('Source OAuth token exchange failed'), {
        status: reply.status,
        ...(reply.retryAfter ? { retryAfter: reply.retryAfter } : {}),
      });
    }
    const parsed = tokenResponse.safeParse(raw);
    if (!parsed.success) throw new SourceReadFailure('Source OAuth token is invalid');
    return { value: parsed.data.access_token, validUntil: Date.now() + Math.max(0, (parsed.data.expires_in ?? 0) - 5) * 1000,
      refreshToken: parsed.data.refresh_token };
  }

  async send(source: string, expectedBinding: string, raw: unknown, context: OutboundContext): Promise<ReadResponse> {
    try {
      if (this.binding(source) !== expectedBinding) throw new PermissionDenied('The published Source connection changed');
      const connection = this.connections[source]!;
      const parsed = outboundRequest.safeParse(raw);
      if (!parsed.success) throw new InvalidInput('Invalid Source request');
      const { path, method, body, contentType } = parsed.data;
      const readOnly = ['GET', 'HEAD'].includes(method) || method === 'POST' && this.readPost(connection, path);
      if (!connection.methods.includes(method) || context.mode === 'read' && !readOnly)
        throw new PermissionDenied('The Source request method is not allowed');
      if (body !== undefined && ['GET', 'HEAD'].includes(method)) throw new InvalidInput('A read request cannot have a body');
      const url = targetUrl(connection, path);
      if (context.mode === 'effect') {
        this.webhookBinding(source, method, path, context.classification);
        if (!/^[0-9a-f]{64}$/.test(context.idempotencyKey)) throw new PermissionDenied('An Action effect requires a committed idempotency key');
      }
      await context.authorize(source, method);
      const headers: Record<string, string> = { accept: 'application/json, text/plain' };
      if (context.mode === 'effect') headers['idempotency-key'] = context.idempotencyKey;
      if (body !== undefined) headers['content-type'] = contentType;
      const signal = AbortSignal.any([context.signal, AbortSignal.timeout(15_000)]);
      const permitOptions = {
        owner: context.owner,
        allowReadReconcile: context.mode === 'read' && context.allowReadReconcile === true,
        operation: context.mode,
      };
      // Only one matching read at a time can use the slot held by the enclosing source or Function.
      const scope = activeProviderResilienceScope.getStore();
      const held = context.mode === 'read' && scope?.permitHeld && scope.provider === source
        && scope.resilience === this.resilience ? scope.sourcePermit : undefined;
      const borrowed = held && held.owner === context.owner && !held.busy ? held : undefined;
      if (borrowed) borrowed.busy = true;
      const permit = borrowed?.permit ?? (this.resilience.isDistributed
        ? await this.resilience.acquireAsync(source, permitOptions)
        : this.resilience.acquire(source, permitOptions));
      let response: ReadResponse;
      try {
        const oauth = connection.oauth;
        let credential: string | undefined;
        if (oauth) {
          credential = oauth.grant === 'refresh_token'
            ? await this.refreshToken(source, method, oauth, context, connection.networks, signal)
            : (await this.clientToken(source, oauth, context, connection.networks)).value;
        } else if (connection.bearerSecret) credential = await context.secret(connection.bearerSecret);
        if (oauth || context.mode === 'effect') await context.authorize(source, method);
        if ((connection.bearerSecret || connection.oauth) && (!credential || /[\r\n]/.test(credential)))
          throw new PermissionDenied('Source credential is unavailable');
        if (credential) headers.authorization = 'Bearer ' + credential;
        signal.throwIfAborted();
        response = await this.transport(url, { method, body, headers, networks: connection.networks, signal });
        if (response.status >= 300 && response.status < 400) {
          permit.recordNeutral();
          throw new PermissionDenied('Source redirects are not allowed');
        }
        if (credential && (response.body.includes(credential) || response.contentType?.includes(credential))) {
          permit.recordNeutral();
          throw new SourceReadFailure('Source response cannot be returned');
        }
        // Leave success to the outer call. A later callback can still fail.
        if (!borrowed || response.status >= 300) permit.recordHttpStatus(response.status, response.retryAfter);
      } catch (transportError) {
        if (context.signal.aborted) {
          permit.recordNeutral();
        } else if (signal.aborted) {
          permit.recordFailure({ kind: 'timeout' });
        } else if (transportError instanceof SourceOAuthRejection || transportError instanceof SourceOAuthReauthorization) {
          permit.recordNeutral();
        } else {
          permit.recordError(transportError, context.signal);
        }
        throw transportError;
      } finally {
        if (borrowed) {
          borrowed.busy = false;
        } else if (permit.releaseAsync) {
          await permit.releaseAsync();
        } else {
          permit.release();
        }
      }
      this.audit({ source, outcome: 'returned', status: response.status });
      return response;
    } catch (error) {
      const denied = error instanceof PermissionDenied || error instanceof InvalidInput || error instanceof ProviderBudgetExceeded;
      this.audit({ source, outcome: denied ? 'denied' : 'failed' });
      if (context.signal.aborted) throw context.signal.reason;
      if (denied || error instanceof SourceOAuthReauthorization) throw error;
      throw new SourceReadFailure('Source request failed');
    }
  }
}

export type ConfiguredComponentSources = {
  egress: ComponentSourceEgress;
  secrets?: Pick<ComponentSourceSecrets, 'get'>;
};

export function configuredComponentSources(
  db: Database,
  env = process.env,
  resilience: ProviderResilience = new ProviderResilience(undefined, { db }),
): ConfiguredComponentSources | undefined {
  const file = foundryEnv('COMPONENT_SOURCES_FILE', env);
  if (!file) return undefined;
  const bundle = foundryEnv('COMPONENT_SOURCE_SECRETS_FILE', env), key = foundryEnv('COMPONENT_SOURCE_SECRETS_KEY_FILE', env);
  if (Boolean(bundle) !== Boolean(key)) throw new Error('Configure both component Source secrets files');
  const secrets = bundle && key ? new ComponentSourceSecrets(bundle, key) : undefined;
  return {
    egress: new ComponentSourceEgress(JSON.parse(readFileSync(file, 'utf8')), undefined, undefined,
      secrets && new ComponentOAuthGrants(db, secrets), resilience),
    ...(secrets ? { secrets } : {}),
  };
}
