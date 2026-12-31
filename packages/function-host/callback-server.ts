import { AsyncResource } from 'node:async_hooks';
import { randomBytes } from 'node:crypto';
import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import type { AddressInfo } from 'node:net';

type Arguments = Record<string, unknown>;
export type CallbackFailure = { code: string; message: string };
export type CallbackResult = { result: unknown } | { error: CallbackFailure };
type Dispatch = (operation: string, args: Arguments) => Promise<CallbackResult>;

const KEEP_ALIVE_TIMEOUT_MS = 30_000;
const HEADERS_TIMEOUT_MS = 35_000;
const REQUEST_TIMEOUT_MS = 35_000;

const isRecord = (value: unknown): value is Arguments =>
  value !== null && typeof value === 'object' && !Array.isArray(value);

/** Loopback transport shared by the runtime's authorized Ontology callbacks and offline test stubs. */
export class FunctionCallbackServer {
  private server?: Promise<{ url: string; server: Server }>;
  private readonly sessions = new Map<string, { dispatch: Dispatch; maxResponseBytes: number }>();

  async open(dispatch: Dispatch, maxResponseBytes: number) {
    const { url } = await this.listen();
    const token = randomBytes(24).toString('base64url');
    // The shared HTTP listener belongs to its first call. Each callback must
    // run in the async context that opened this particular session.
    this.sessions.set(token, { dispatch: AsyncResource.bind(dispatch), maxResponseBytes });
    return { callback: { url, token }, close: () => { this.sessions.delete(token); } };
  }

  async close() {
    const listener = this.server;
    if (!listener) return;
    this.server = undefined;
    this.sessions.clear();
    let server: Server;
    try {
      ({ server } = await listener);
    } catch {
      return;
    }
    const closed = new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
    // Proactively tear down pooled keep-alive sockets so shutdown never stalls waiting on keepAliveTimeout.
    server.closeIdleConnections();
    server.closeAllConnections();
    await closed;
  }

  private listen() {
    return this.server ??= new Promise((resolve, reject) => {
      const server = createServer((request, response) => {
        void this.handle(request, response).catch(() => response.destroy());
      });
      server.keepAliveTimeout = KEEP_ALIVE_TIMEOUT_MS;
      server.headersTimeout = HEADERS_TIMEOUT_MS;
      server.requestTimeout = REQUEST_TIMEOUT_MS;
      server.maxRequestsPerSocket = 0;
      server.on('connection', socket => {
        socket.setNoDelay(true);
      });
      server.once('error', error => {
        this.server = undefined;
        reject(error);
      });
      server.listen(0, '127.0.0.1', () => {
        server.unref();
        resolve({ url: `http://127.0.0.1:${(server.address() as AddressInfo).port}/ontology`, server });
      });
    });
  }

  private async handle(request: IncomingMessage, response: ServerResponse) {
    const clientRequestsClose = typeof request.headers.connection === 'string' &&
      request.headers.connection.toLowerCase().split(',').some(token => token.trim() === 'close');
    const reply = (status: number, body: CallbackResult, maxResponseBytes?: number, forceClose = false) => {
      if (response.writableEnded || response.destroyed) return;
      let text = JSON.stringify(body);
      if ('result' in body && maxResponseBytes !== undefined && Buffer.byteLength(text) > maxResponseBytes) {
        text = JSON.stringify({ error: { code: 'limit', message: `An Ontology answer is at most ${maxResponseBytes} bytes` } });
      }
      const close = forceClose || clientRequestsClose;
      const headers: Record<string, string | number> = {
        'content-type': 'application/json',
        'content-length': Buffer.byteLength(text),
        connection: close ? 'close' : 'keep-alive',
      };
      if (!close) headers['keep-alive'] = `timeout=${Math.floor(KEEP_ALIVE_TIMEOUT_MS / 1000)}`;
      response.writeHead(status, headers);
      response.end(text);
    };
    if (request.method !== 'POST' || request.url !== '/ontology')
      return reply(404, { error: { code: 'not-found', message: 'Unknown callback' } }, undefined, true);
    const chunks: Buffer[] = [];
    let size = 0;
    for await (const chunk of request) {
      size += (chunk as Buffer).length;
      if (size > 1 << 20)
        return reply(413, { error: { code: 'invalid', message: 'The request is too large' } }, undefined, true);
      chunks.push(chunk as Buffer);
    }
    let parsed: unknown;
    try { parsed = JSON.parse(Buffer.concat(chunks).toString()); } catch { /* Refuse malformed input. */ }
    if (!isRecord(parsed) || Object.keys(parsed).length !== 3 || typeof parsed.token !== 'string' ||
      parsed.token.length < 32 || parsed.token.length > 64 || typeof parsed.operation !== 'string' || !isRecord(parsed.arguments))
      return reply(400, { error: { code: 'invalid', message: 'Malformed callback' } });
    const session = this.sessions.get(parsed.token);
    if (!session) return reply(404, { error: { code: 'not-found', message: 'The call has ended' } });
    reply(200, await session.dispatch(parsed.operation, parsed.arguments), session.maxResponseBytes);
  }
}
