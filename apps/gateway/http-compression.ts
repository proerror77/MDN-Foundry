import { createHash } from 'node:crypto';
import { brotliCompress, brotliCompressSync, constants, gzip, gzipSync } from 'node:zlib';
import type { NextFunction, Request, RequestHandler, Response } from 'express';

export type NegotiatedEncoding = 'br' | 'gzip' | 'identity';

export interface PrecompressedPayload {
  readonly raw: Buffer;
  readonly br: Buffer;
  readonly gzip: Buffer;
  readonly etag: string;
}

export interface CompressionOptions {
  /** Minimum uncompressed byte length to compress (default: 1024). */
  thresholdBytes?: number;
  /** Brotli quality level 0–11 (default: 4 for dynamic responses, 6 for startup pre-compression). */
  brotliQuality?: number;
  /** Gzip compression level 1–9 (default: 6). */
  gzipLevel?: number;
}

const DEFAULT_THRESHOLD_BYTES = 1024;
const DEFAULT_DYNAMIC_BROTLI_QUALITY = 4;
const DEFAULT_STATIC_BROTLI_QUALITY = 6;
const DEFAULT_GZIP_LEVEL = 6;

const COMPRESSIBLE_CONTENT_TYPE = /^(?:text\/(?!event-stream\b)|application\/(?:json|javascript|ecmascript|xml|xhtml\+xml|manifest\+json|ld\+json)|image\/svg\+xml|[^;\s]+\+(?:json|xml))(?:;|$)/i;

/**
 * Negotiates HTTP `Accept-Encoding` per RFC 9110, preferring `br` over `gzip` on equal positive quality
 * and strictly respecting `q=0` exclusions.
 */
export function negotiateEncoding(acceptEncoding: string | string[] | undefined): NegotiatedEncoding {
  if (!acceptEncoding) return 'identity';
  const raw = Array.isArray(acceptEncoding) ? acceptEncoding.join(',') : acceptEncoding;
  if (!raw.trim()) return 'identity';

  let brQ: number | undefined;
  let gzipQ: number | undefined;
  let wildcardQ: number | undefined;

  for (const part of raw.split(',')) {
    const trimmed = part.trim();
    if (!trimmed) continue;
    const segments = trimmed.split(';');
    const coding = segments[0]!.trim().toLowerCase();
    let q = 1;
    let valid = true;
    for (let i = 1; i < segments.length; i++) {
      const param = segments[i]!.trim();
      if (!param.toLowerCase().startsWith('q=')) continue;
      const parsed = Number(param.slice(2).trim());
      if (!Number.isFinite(parsed) || parsed < 0 || parsed > 1) {
        valid = false;
        break;
      }
      q = parsed;
    }
    if (!valid) continue;
    if (coding === 'br') {
      brQ = brQ === undefined ? q : Math.max(brQ, q);
    } else if (coding === 'gzip' || coding === 'x-gzip') {
      gzipQ = gzipQ === undefined ? q : Math.max(gzipQ, q);
    } else if (coding === '*') {
      wildcardQ = wildcardQ === undefined ? q : Math.max(wildcardQ, q);
    }
  }

  const effectiveBr = brQ ?? wildcardQ ?? 0;
  const effectiveGzip = gzipQ ?? wildcardQ ?? 0;
  if (effectiveBr > 0 && effectiveBr >= effectiveGzip) return 'br';
  if (effectiveGzip > 0) return 'gzip';
  return 'identity';
}

/** Computes a strong quoted SHA-256 ETag for `raw`. */
export function computeEtag(raw: Buffer): string {
  return '"' + createHash('sha256').update(raw).digest('hex').slice(0, 32) + '"';
}

/** Checks whether an HTTP `If-None-Match` header matches `etag` (weak comparison per RFC 9110 §13.1.2). */
export function matchesIfNoneMatch(header: string | string[] | undefined, etag: string): boolean {
  if (!header) return false;
  const raw = Array.isArray(header) ? header.join(',') : header;
  if (!raw.trim()) return false;
  const normalize = (value: string) => value.trim().replace(/^W\//i, '');
  const target = normalize(etag);
  for (const candidate of raw.split(',')) {
    const token = candidate.trim();
    if (!token) continue;
    if (token === '*' || normalize(token) === target) return true;
  }
  return false;
}

/** Pre-compresses `raw` synchronously into `{ raw, br, gzip, etag }` for zero-overhead serving. */
export function precompressBuffer(raw: Buffer, options: CompressionOptions = {}): PrecompressedPayload {
  const threshold = options.thresholdBytes ?? DEFAULT_THRESHOLD_BYTES;
  const brotliQuality = options.brotliQuality ?? DEFAULT_STATIC_BROTLI_QUALITY;
  const gzipLevel = options.gzipLevel ?? DEFAULT_GZIP_LEVEL;
  const etag = computeEtag(raw);
  if (raw.length < threshold) {
    return { raw, br: raw, gzip: raw, etag };
  }
  const br = brotliCompressSync(raw, {
    params: {
      [constants.BROTLI_PARAM_QUALITY]: brotliQuality,
      [constants.BROTLI_PARAM_SIZE_HINT]: raw.length,
    },
  });
  const gz = gzipSync(raw, { level: gzipLevel });
  return { raw, br, gzip: gz, etag };
}

export interface SendPrecompressedOptions {
  cacheControl?: string;
  allowNotModified?: boolean;
  thresholdBytes?: number;
}

/**
 * Serves a pre-compressed `{ raw, br, gzip, etag }` payload with `Vary: Accept-Encoding`,
 * optional `304 Not Modified` revalidation, and `br` > `gzip` > `identity` negotiation.
 */
export function sendPrecompressed(
  req: Request,
  res: Response,
  payload: PrecompressedPayload,
  contentType: string,
  options: SendPrecompressedOptions = {},
): void {
  const threshold = options.thresholdBytes ?? DEFAULT_THRESHOLD_BYTES;
  res.locals.skipDynamicCompression = true;
  res.vary('Accept-Encoding');
  if (options.cacheControl) {
    res.setHeader('Cache-Control', options.cacheControl);
  }
  if (options.allowNotModified !== false) {
    res.setHeader('ETag', payload.etag);
    if (matchesIfNoneMatch(req.headers['if-none-match'], payload.etag)) {
      res.status(304).end();
      return;
    }
  }
  const encoding = negotiateEncoding(req.headers['accept-encoding']);
  let body = payload.raw;
  if (encoding === 'br' && payload.raw.length >= threshold && payload.br.length < payload.raw.length) {
    res.setHeader('Content-Encoding', 'br');
    body = payload.br;
  } else if (encoding === 'gzip' && payload.raw.length >= threshold && payload.gzip.length < payload.raw.length) {
    res.setHeader('Content-Encoding', 'gzip');
    body = payload.gzip;
  }
  res.setHeader('Content-Type', contentType);
  res.setHeader('Content-Length', String(body.length));
  if (req.method === 'HEAD') {
    res.status(200).end();
    return;
  }
  res.status(200).end(body);
}

/** Checks whether a MIME Content-Type is safe and worthwhile to compress. */
export function isCompressibleContentType(contentType: string | number | string[] | undefined): boolean {
  if (!contentType) return false;
  const value = Array.isArray(contentType) ? contentType[0] ?? '' : String(contentType);
  return COMPRESSIBLE_CONTENT_TYPE.test(value.trim());
}

function appendVaryAcceptEncoding(res: Response): void {
  const current = res.getHeader('vary');
  if (!current) {
    res.setHeader('Vary', 'Accept-Encoding');
    return;
  }
  const text = Array.isArray(current) ? current.join(', ') : String(current);
  if (text.split(',').some(part => part.trim().toLowerCase() === 'accept-encoding' || part.trim() === '*')) {
    return;
  }
  res.setHeader('Vary', `${text}, Accept-Encoding`);
}

/**
 * Lightweight zero-dependency Express compression middleware using native `node:zlib` (`br` > `gzip`).
 * Strictly skips SSE/streaming responses (anything that calls `res.write`), tiny payloads (< 1024 B),
 * already-encoded/pre-compressed responses, and non-compressible binary MIME types.
 */
export function httpCompressionMiddleware(options: CompressionOptions = {}): RequestHandler {
  const threshold = options.thresholdBytes ?? DEFAULT_THRESHOLD_BYTES;
  const brotliQuality = options.brotliQuality ?? DEFAULT_DYNAMIC_BROTLI_QUALITY;
  const gzipLevel = options.gzipLevel ?? DEFAULT_GZIP_LEVEL;

  return (req: Request, res: Response, next: NextFunction) => {
    const encoding = negotiateEncoding(req.headers['accept-encoding']);
    const origWrite = res.write.bind(res);
    const origEnd = res.end.bind(res);
    let streamed = false;

    res.write = ((...args: Parameters<typeof res.write>) => {
      streamed = true;
      return origWrite(...args);
    }) as typeof res.write;

    res.end = ((...args: unknown[]) => {
      if (
        streamed ||
        res.locals.skipDynamicCompression ||
        req.method === 'HEAD' ||
        res.headersSent ||
        res.statusCode < 200 ||
        res.statusCode === 204 ||
        res.statusCode === 304 ||
        res.getHeader('content-encoding')
      ) {
        return (origEnd as (...a: unknown[]) => Response)(...args);
      }

      const contentType = res.getHeader('content-type');
      if (!isCompressibleContentType(contentType)) {
        return (origEnd as (...a: unknown[]) => Response)(...args);
      }

      const cacheControl = String(res.getHeader('cache-control') ?? '');
      if (/\bno-transform\b/i.test(cacheControl)) {
        return (origEnd as (...a: unknown[]) => Response)(...args);
      }

      appendVaryAcceptEncoding(res);

      let chunk: unknown;
      let chunkEncoding: BufferEncoding | undefined;
      let cb: (() => void) | undefined;

      if (typeof args[0] === 'function') {
        cb = args[0] as () => void;
      } else {
        chunk = args[0];
        if (typeof args[1] === 'function') {
          cb = args[1] as () => void;
        } else {
          if (typeof args[1] === 'string') chunkEncoding = args[1] as BufferEncoding;
          if (typeof args[2] === 'function') cb = args[2] as () => void;
        }
      }

      if (encoding === 'identity' || chunk === undefined || chunk === null) {
        return (origEnd as (...a: unknown[]) => Response)(...args);
      }

      const raw = Buffer.isBuffer(chunk)
        ? chunk
        : typeof chunk === 'string'
          ? Buffer.from(chunk, chunkEncoding ?? 'utf8')
          : chunk instanceof Uint8Array
            ? Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength)
            : null;

      if (!raw || raw.length < threshold) {
        return (origEnd as (...a: unknown[]) => Response)(...args);
      }

      const finish = (err: Error | null, compressed?: Buffer) => {
        if (res.writableEnded || res.destroyed) return;
        if (err || !compressed || compressed.length >= raw.length) {
          res.setHeader('Content-Length', String(raw.length));
          origEnd(raw, cb);
          return;
        }
        const etag = res.getHeader('etag');
        if (typeof etag === 'string' && !etag.startsWith('W/')) {
          res.setHeader('ETag', `W/${etag}`);
        }
        res.setHeader('Content-Encoding', encoding);
        res.setHeader('Content-Length', String(compressed.length));
        origEnd(compressed, cb);
      };

      if (encoding === 'br') {
        brotliCompress(
          raw,
          {
            params: {
              [constants.BROTLI_PARAM_QUALITY]: brotliQuality,
              [constants.BROTLI_PARAM_SIZE_HINT]: raw.length,
            },
          },
          finish,
        );
      } else {
        gzip(raw, { level: gzipLevel }, finish);
      }
      return res;
    }) as typeof res.end;

    next();
  };
}

/** Bounded LRU cache with hit/miss metrics for security-scoped response & hot-read caching. */
export class BoundedLruCache<K, V> {
  private readonly entries = new Map<K, V>();
  private hitCount = 0;
  private missCount = 0;

  constructor(readonly maxEntries: number) {
    if (!Number.isInteger(maxEntries) || maxEntries < 0) {
      throw new Error('BoundedLruCache maxEntries must be a non-negative integer');
    }
  }

  get(key: K): V | undefined {
    const value = this.entries.get(key);
    if (value === undefined) {
      this.missCount++;
      return undefined;
    }
    this.hitCount++;
    this.entries.delete(key);
    this.entries.set(key, value);
    return value;
  }

  set(key: K, value: V): void {
    if (this.maxEntries <= 0) return;
    this.entries.delete(key);
    this.entries.set(key, value);
    while (this.entries.size > this.maxEntries) {
      const oldest = this.entries.keys().next().value;
      if (oldest === undefined) break;
      this.entries.delete(oldest);
    }
  }

  clear(): void {
    this.entries.clear();
  }

  get size(): number {
    return this.entries.size;
  }

  stats() {
    return {
      hits: this.hitCount,
      misses: this.missCount,
      size: this.entries.size,
      maxEntries: this.maxEntries,
    };
  }
}
