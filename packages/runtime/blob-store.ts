import { createHash, createHmac, randomUUID } from 'node:crypto';
import { createReadStream, createWriteStream } from 'node:fs';
import { copyFile, mkdir, open, readdir, readFile, rename, rm, stat, unlink } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, relative, resolve, sep } from 'node:path';
import { Readable } from 'node:stream';
import { pipeline } from 'node:stream/promises';
import type { ReadableStream as WebReadableStream } from 'node:stream/web';
import { foundryEnv } from '../core/env-compat.js';
import { Conflict, InvalidInput, NotFound } from '../core/identity.js';
import { hashFileStreaming } from './snapshot-payload.js';

/**
 * Unified immutable/content-addressed BlobStore abstraction backing Versioned Datasets
 * (Zstd Parquet blobs), Staged SQL input snapshots, and distributed result partitions.
 *
 * Implementations:
 * - `LocalFsBlobStore` (default single-node / shared POSIX volume store; zero-copy file materialization)
 * - `HttpS3CompatibleBlobStore` (zero-SDK native `node:crypto` AWS Signature Version 4 client
 *   compatible with AWS S3, Alibaba Cloud OSS, MinIO, Cloudflare R2, and Ceph RGW)
 */

const SAFE_BLOB_KEY_RE = /^[A-Za-z0-9][A-Za-z0-9_./:@=-]{0,511}$/;
const DEFAULT_MAX_GET_BYTES = 512 * 1024 * 1024; // 512 MiB guard for in-memory getBytes()

export interface BlobObjectMeta {
  key: string;
  byteSize: number;
  sha256?: string;
  lastModifiedAt?: string;
}

export interface BlobPutResult {
  key: string;
  byteSize: number;
  sha256: string;
}

export interface MaterializedBlobFile {
  localPath: string;
  /** True when `localPath` is an ephemeral temp file that the caller may delete after reading. */
  temporary: boolean;
  byteSize: number;
  sha256: string;
}

export interface BlobStore {
  readonly kind: 'local_fs' | 's3_compatible';
  putBytes(
    key: string,
    data: Uint8Array,
    options?: { contentType?: string; expectedSha256?: string },
  ): Promise<BlobPutResult>;
  putFile(
    key: string,
    localPath: string,
    options?: { contentType?: string; expectedSha256?: string },
  ): Promise<BlobPutResult>;
  getBytes(
    key: string,
    options?: { expectedSha256?: string; maxBytes?: number },
  ): Promise<Uint8Array>;
  materializeToFile(
    key: string,
    options?: { expectedSha256?: string; targetPath?: string; cacheDir?: string },
  ): Promise<MaterializedBlobFile>;
  head(key: string): Promise<BlobObjectMeta | null>;
  delete(key: string): Promise<boolean>;
  list(prefix?: string): Promise<BlobObjectMeta[]>;
}

export function assertSafeBlobKey(key: string): string {
  if (!SAFE_BLOB_KEY_RE.test(key) || key.includes('\\') || key.includes('\0')) {
    throw new InvalidInput(`Unsafe or invalid blob key: "${key}"`);
  }
  const segments = key.split('/');
  for (const seg of segments) {
    if (!seg || seg === '.' || seg === '..') {
      throw new InvalidInput(`Unsafe path segment in blob key: "${key}"`);
    }
  }
  return key;
}

function normalizeSha256(expected: string | undefined): string | undefined {
  if (expected === undefined) return undefined;
  const norm = expected.trim().toLowerCase();
  if (!/^[0-9a-f]{64}$/.test(norm)) {
    throw new InvalidInput(`Invalid expectedSha256 digest: "${expected}"`);
  }
  return norm;
}

export class LocalFsBlobStore implements BlobStore {
  readonly kind = 'local_fs' as const;
  readonly rootDir: string;

  constructor(rootDir: string) {
    this.rootDir = resolve(rootDir);
  }

  private resolveKeyPath(key: string): string {
    const safeKey = assertSafeBlobKey(key);
    const full = resolve(this.rootDir, ...safeKey.split('/'));
    const rel = relative(this.rootDir, full);
    if (!rel || rel.startsWith('..') || rel.includes(`..${sep}`)) {
      throw new InvalidInput(`Blob key escapes root directory: "${key}"`);
    }
    return full;
  }

  async putBytes(
    key: string,
    data: Uint8Array,
    options?: { contentType?: string; expectedSha256?: string },
  ): Promise<BlobPutResult> {
    const dest = this.resolveKeyPath(key);
    const expected = normalizeSha256(options?.expectedSha256);
    const sha256 = createHash('sha256').update(data).digest('hex');
    if (expected && sha256 !== expected) {
      throw new Conflict(`Blob SHA-256 mismatch for "${key}": expected ${expected}, computed ${sha256}`);
    }
    await mkdir(dirname(dest), { recursive: true, mode: 0o700 });
    const tmpPath = `${dest}.tmp-${process.pid}-${randomUUID()}`;
    const fh = await open(tmpPath, 'wx', 0o600);
    try {
      await fh.writeFile(data);
      await fh.sync();
    } finally {
      await fh.close();
    }
    await rename(tmpPath, dest);
    return { key, byteSize: data.byteLength, sha256 };
  }

  async putFile(
    key: string,
    localPath: string,
    options?: { contentType?: string; expectedSha256?: string },
  ): Promise<BlobPutResult> {
    const dest = this.resolveKeyPath(key);
    const expected = normalizeSha256(options?.expectedSha256);
    const { sha256, byteLength } = await hashFileStreaming(localPath);
    if (expected && sha256 !== expected) {
      throw new Conflict(`Blob file SHA-256 mismatch for "${key}": expected ${expected}, computed ${sha256}`);
    }
    await mkdir(dirname(dest), { recursive: true, mode: 0o700 });
    const tmpPath = `${dest}.tmp-${process.pid}-${randomUUID()}`;
    await copyFile(localPath, tmpPath);
    await rename(tmpPath, dest);
    return { key, byteSize: byteLength, sha256 };
  }

  async getBytes(
    key: string,
    options?: { expectedSha256?: string; maxBytes?: number },
  ): Promise<Uint8Array> {
    const full = this.resolveKeyPath(key);
    const expected = normalizeSha256(options?.expectedSha256);
    const maxBytes = options?.maxBytes ?? DEFAULT_MAX_GET_BYTES;
    let info;
    try {
      info = await stat(full);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new NotFound(`Blob not found: "${key}"`);
      }
      throw err;
    }
    if (!info.isFile()) {
      throw new NotFound(`Blob is not a regular file: "${key}"`);
    }
    if (info.size > maxBytes) {
      throw new Conflict(`Blob "${key}" (${info.size} bytes) exceeds maxBytes (${maxBytes}); use materializeToFile`);
    }
    const buf = await readFile(full);
    if (expected) {
      const actual = createHash('sha256').update(buf).digest('hex');
      if (actual !== expected) {
        throw new Conflict(`Blob integrity check failed for "${key}": expected ${expected}, got ${actual}`);
      }
    }
    return new Uint8Array(buf.buffer, buf.byteOffset, buf.byteLength);
  }

  async materializeToFile(
    key: string,
    options?: { expectedSha256?: string; targetPath?: string; cacheDir?: string },
  ): Promise<MaterializedBlobFile> {
    const full = this.resolveKeyPath(key);
    const expected = normalizeSha256(options?.expectedSha256);
    let info;
    try {
      info = await stat(full);
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') {
        throw new NotFound(`Blob not found: "${key}"`);
      }
      throw err;
    }
    if (!info.isFile()) {
      throw new NotFound(`Blob is not a regular file: "${key}"`);
    }
    const { sha256, byteLength } = await hashFileStreaming(full);
    if (expected && sha256 !== expected) {
      throw new Conflict(`Blob integrity check failed for "${key}": expected ${expected}, got ${sha256}`);
    }
    if (options?.targetPath) {
      await mkdir(dirname(options.targetPath), { recursive: true, mode: 0o700 });
      const tmp = `${options.targetPath}.tmp-${process.pid}-${randomUUID()}`;
      await copyFile(full, tmp);
      await rename(tmp, options.targetPath);
      return { localPath: options.targetPath, temporary: false, byteSize: byteLength, sha256 };
    }
    return { localPath: full, temporary: false, byteSize: byteLength, sha256 };
  }

  async head(key: string): Promise<BlobObjectMeta | null> {
    const full = this.resolveKeyPath(key);
    try {
      const info = await stat(full);
      if (!info.isFile()) return null;
      return {
        key,
        byteSize: info.size,
        lastModifiedAt: info.mtime.toISOString(),
      };
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return null;
      throw err;
    }
  }

  async delete(key: string): Promise<boolean> {
    const full = this.resolveKeyPath(key);
    try {
      await unlink(full);
      return true;
    } catch (err) {
      if ((err as NodeJS.ErrnoException).code === 'ENOENT') return false;
      throw err;
    }
  }

  async list(prefix?: string): Promise<BlobObjectMeta[]> {
    const cleanPrefix = prefix ? prefix.replace(/^\/+/, '') : '';
    if (cleanPrefix && (cleanPrefix.includes('..') || cleanPrefix.includes('\\') || cleanPrefix.includes('\0'))) {
      throw new InvalidInput(`Unsafe blob list prefix: "${prefix}"`);
    }
    const results: BlobObjectMeta[] = [];
    const walk = async (dir: string): Promise<void> => {
      let entries;
      try {
        entries = await readdir(dir, { withFileTypes: true });
      } catch (err) {
        if ((err as NodeJS.ErrnoException).code === 'ENOENT') return;
        throw err;
      }
      for (const entry of entries) {
        if (entry.name.includes('.tmp-')) continue;
        const full = join(dir, entry.name);
        if (entry.isDirectory()) {
          await walk(full);
        } else if (entry.isFile()) {
          const relKey = relative(this.rootDir, full).split(sep).join('/');
          if (!cleanPrefix || relKey.startsWith(cleanPrefix)) {
            const info = await stat(full);
            results.push({
              key: relKey,
              byteSize: info.size,
              lastModifiedAt: info.mtime.toISOString(),
            });
          }
        }
      }
    };
    await walk(this.rootDir);
    results.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    return results;
  }
}

// --- Pure node:crypto AWS Signature Version 4 (S3 / Alibaba Cloud OSS / MinIO / R2) ---

function hmacSha256(key: Buffer | string, data: string): Buffer {
  return createHmac('sha256', key).update(data, 'utf8').digest();
}

function sha256Hex(data: Uint8Array | string): string {
  return createHash('sha256').update(data).digest('hex');
}

function encodeRfc3986(str: string): string {
  return encodeURIComponent(str).replace(/[!'()*]/g, c => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}

function encodeS3UriPath(pathname: string): string {
  return pathname
    .split('/')
    .map(seg => encodeRfc3986(decodeURIComponent(seg)))
    .join('/');
}

function formatAmzDate(now: Date): { amzDate: string; dateStamp: string } {
  const iso = now.toISOString().replace(/[:-]|\.\d{3}/g, '');
  // iso is YYYYMMDDTHHMMSSZ
  return {
    amzDate: iso,
    dateStamp: iso.slice(0, 8),
  };
}

export interface AwsSigV4SignParams {
  method: 'GET' | 'PUT' | 'HEAD' | 'DELETE';
  url: URL;
  region: string;
  service?: string;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  payloadSha256: string;
  headers?: Record<string, string>;
  now?: Date;
}

export function signAwsSigV4Request(params: AwsSigV4SignParams): Record<string, string> {
  const service = params.service ?? 's3';
  const { amzDate, dateStamp } = formatAmzDate(params.now ?? new Date());
  const canonicalUri = encodeS3UriPath(params.url.pathname || '/');

  const queryPairs: [string, string][] = [];
  params.url.searchParams.forEach((val, key) => {
    queryPairs.push([encodeRfc3986(key), encodeRfc3986(val)]);
  });
  queryPairs.sort((a, b) => (a[0] === b[0] ? (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0) : a[0] < b[0] ? -1 : 1));
  const canonicalQuery = queryPairs.map(([k, v]) => `${k}=${v}`).join('&');

  const rawHeaders: Record<string, string> = {
    host: params.url.host,
    'x-amz-content-sha256': params.payloadSha256,
    'x-amz-date': amzDate,
  };
  if (params.sessionToken) {
    rawHeaders['x-amz-security-token'] = params.sessionToken;
  }
  for (const [k, v] of Object.entries(params.headers ?? {})) {
    rawHeaders[k.toLowerCase()] = v.trim().replace(/\s+/g, ' ');
  }

  const sortedHeaderNames = Object.keys(rawHeaders).sort();
  const canonicalHeaders = sortedHeaderNames.map(k => `${k}:${rawHeaders[k]}\n`).join('');
  const signedHeaders = sortedHeaderNames.join(';');

  const canonicalRequest = [
    params.method,
    canonicalUri,
    canonicalQuery,
    canonicalHeaders,
    signedHeaders,
    params.payloadSha256,
  ].join('\n');

  const credentialScope = `${dateStamp}/${params.region}/${service}/aws4_request`;
  const stringToSign = [
    'AWS4-HMAC-SHA256',
    amzDate,
    credentialScope,
    sha256Hex(canonicalRequest),
  ].join('\n');

  const kDate = hmacSha256(`AWS4${params.secretAccessKey}`, dateStamp);
  const kRegion = hmacSha256(kDate, params.region);
  const kService = hmacSha256(kRegion, service);
  const kSigning = hmacSha256(kService, 'aws4_request');
  const signature = createHmac('sha256', kSigning).update(stringToSign, 'utf8').digest('hex');

  const outHeaders: Record<string, string> = { ...rawHeaders };
  delete outHeaders.host; // fetch sets Host automatically from URL
  outHeaders.authorization = `AWS4-HMAC-SHA256 Credential=${params.accessKeyId}/${credentialScope}, SignedHeaders=${signedHeaders}, Signature=${signature}`;
  return outHeaders;
}

function decodeXmlEntities(raw: string): string {
  return raw
    .replaceAll('&amp;', '&')
    .replaceAll('&lt;', '<')
    .replaceAll('&gt;', '>')
    .replaceAll('&quot;', '"')
    .replaceAll('&apos;', "'");
}

export interface HttpS3CompatibleBlobStoreOptions {
  endpoint: string;
  bucket: string;
  region?: string;
  accessKeyId: string;
  secretAccessKey: string;
  sessionToken?: string;
  keyPrefix?: string;
  forcePathStyle?: boolean;
  timeoutMs?: number;
  now?: () => Date;
}

export class HttpS3CompatibleBlobStore implements BlobStore {
  readonly kind = 's3_compatible' as const;
  private readonly endpoint: URL;
  private readonly bucket: string;
  private readonly region: string;
  private readonly accessKeyId: string;
  private readonly secretAccessKey: string;
  private readonly sessionToken?: string;
  private readonly keyPrefix: string;
  private readonly forcePathStyle: boolean;
  private readonly timeoutMs: number;
  private readonly clock: () => Date;

  constructor(options: HttpS3CompatibleBlobStoreOptions) {
    this.endpoint = new URL(options.endpoint);
    if (!options.bucket || !/^[A-Za-z0-9][A-Za-z0-9.-]{1,61}[A-Za-z0-9]$/.test(options.bucket)) {
      throw new InvalidInput(`Invalid S3 bucket name: "${options.bucket}"`);
    }
    if (!options.accessKeyId || !options.secretAccessKey) {
      throw new InvalidInput('HttpS3CompatibleBlobStore requires accessKeyId and secretAccessKey');
    }
    this.bucket = options.bucket;
    this.region = options.region ?? 'us-east-1';
    this.accessKeyId = options.accessKeyId;
    this.secretAccessKey = options.secretAccessKey;
    this.sessionToken = options.sessionToken;
    this.keyPrefix = options.keyPrefix ? options.keyPrefix.replace(/^\/+|\/+$/g, '') : '';
    this.forcePathStyle = options.forcePathStyle ?? true;
    this.timeoutMs = options.timeoutMs ?? 120_000;
    this.clock = options.now ?? (() => new Date());
  }

  private fullObjectKey(key: string): string {
    const safe = assertSafeBlobKey(key);
    return this.keyPrefix ? `${this.keyPrefix}/${safe}` : safe;
  }

  private stripKeyPrefix(objectKey: string): string {
    if (!this.keyPrefix) return objectKey;
    return objectKey.startsWith(`${this.keyPrefix}/`)
      ? objectKey.slice(this.keyPrefix.length + 1)
      : objectKey;
  }

  private buildObjectUrl(objectKey?: string, query?: Record<string, string>): URL {
    const base = new URL(this.endpoint.toString());
    const basePath = base.pathname.replace(/\/+$/, '');
    const encodedKey = objectKey
      ? objectKey.split('/').map(encodeRfc3986).join('/')
      : '';
    if (this.forcePathStyle) {
      base.pathname = encodedKey
        ? `${basePath}/${encodeRfc3986(this.bucket)}/${encodedKey}`
        : `${basePath}/${encodeRfc3986(this.bucket)}`;
    } else {
      base.hostname = `${this.bucket}.${base.hostname}`;
      base.pathname = encodedKey ? `${basePath}/${encodedKey}` : `${basePath}/`;
    }
    for (const [k, v] of Object.entries(query ?? {})) {
      base.searchParams.set(k, v);
    }
    return base;
  }

  async putBytes(
    key: string,
    data: Uint8Array,
    options?: { contentType?: string; expectedSha256?: string },
  ): Promise<BlobPutResult> {
    const objectKey = this.fullObjectKey(key);
    const expected = normalizeSha256(options?.expectedSha256);
    const sha256 = sha256Hex(data);
    if (expected && sha256 !== expected) {
      throw new Conflict(`Blob SHA-256 mismatch for "${key}": expected ${expected}, computed ${sha256}`);
    }
    const url = this.buildObjectUrl(objectKey);
    const extraHeaders: Record<string, string> = {
      'content-type': options?.contentType ?? 'application/octet-stream',
      'x-amz-meta-sha256': sha256,
    };
    const headers = signAwsSigV4Request({
      method: 'PUT',
      url,
      region: this.region,
      accessKeyId: this.accessKeyId,
      secretAccessKey: this.secretAccessKey,
      sessionToken: this.sessionToken,
      payloadSha256: sha256,
      headers: extraHeaders,
      now: this.clock(),
    });
    const bodyCopy = new Uint8Array(data.byteLength);
    bodyCopy.set(data);
    const res = await fetch(url, {
      method: 'PUT',
      headers,
      body: bodyCopy,
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) {
      const errBody = await res.text().catch(() => '');
      throw new Conflict(`S3 PUT failed for "${key}" (HTTP ${res.status}): ${errBody.slice(0, 300)}`);
    }
    return { key, byteSize: data.byteLength, sha256 };
  }

  async putFile(
    key: string,
    localPath: string,
    options?: { contentType?: string; expectedSha256?: string },
  ): Promise<BlobPutResult> {
    const objectKey = this.fullObjectKey(key);
    const expected = normalizeSha256(options?.expectedSha256);
    const { sha256, byteLength } = await hashFileStreaming(localPath);
    if (expected && sha256 !== expected) {
      throw new Conflict(`Blob file SHA-256 mismatch for "${key}": expected ${expected}, computed ${sha256}`);
    }
    const url = this.buildObjectUrl(objectKey);
    const extraHeaders: Record<string, string> = {
      'content-type': options?.contentType ?? 'application/octet-stream',
      'content-length': String(byteLength),
      'x-amz-meta-sha256': sha256,
    };
    const headers = signAwsSigV4Request({
      method: 'PUT',
      url,
      region: this.region,
      accessKeyId: this.accessKeyId,
      secretAccessKey: this.secretAccessKey,
      sessionToken: this.sessionToken,
      payloadSha256: sha256,
      headers: extraHeaders,
      now: this.clock(),
    });
    const webStream = Readable.toWeb(createReadStream(localPath, { highWaterMark: 256 * 1024 }));
    const res = await fetch(url, {
      method: 'PUT',
      headers,
      body: webStream as unknown as RequestInit['body'],
      // @ts-expect-error Node.js undici fetch requires duplex: 'half' for streaming request bodies
      duplex: 'half',
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!res.ok) {
      const errBody = await res.text().catch(() => '');
      throw new Conflict(`S3 streaming PUT failed for "${key}" (HTTP ${res.status}): ${errBody.slice(0, 300)}`);
    }
    return { key, byteSize: byteLength, sha256 };
  }

  async getBytes(
    key: string,
    options?: { expectedSha256?: string; maxBytes?: number },
  ): Promise<Uint8Array> {
    const objectKey = this.fullObjectKey(key);
    const expected = normalizeSha256(options?.expectedSha256);
    const maxBytes = options?.maxBytes ?? DEFAULT_MAX_GET_BYTES;
    const url = this.buildObjectUrl(objectKey);
    const emptyHash = sha256Hex('');
    const headers = signAwsSigV4Request({
      method: 'GET',
      url,
      region: this.region,
      accessKeyId: this.accessKeyId,
      secretAccessKey: this.secretAccessKey,
      sessionToken: this.sessionToken,
      payloadSha256: emptyHash,
      now: this.clock(),
    });
    const res = await fetch(url, {
      method: 'GET',
      headers,
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (res.status === 404) {
      throw new NotFound(`Blob not found in S3 store: "${key}"`);
    }
    if (!res.ok) {
      const errBody = await res.text().catch(() => '');
      throw new Conflict(`S3 GET failed for "${key}" (HTTP ${res.status}): ${errBody.slice(0, 300)}`);
    }
    const contentLen = Number(res.headers.get('content-length') ?? 0);
    if (Number.isFinite(contentLen) && contentLen > maxBytes) {
      throw new Conflict(`Blob "${key}" (${contentLen} bytes) exceeds maxBytes (${maxBytes})`);
    }
    const buf = new Uint8Array(await res.arrayBuffer());
    if (buf.byteLength > maxBytes) {
      throw new Conflict(`Blob "${key}" (${buf.byteLength} bytes) exceeds maxBytes (${maxBytes})`);
    }
    if (expected) {
      const actual = sha256Hex(buf);
      if (actual !== expected) {
        throw new Conflict(`S3 blob integrity check failed for "${key}": expected ${expected}, got ${actual}`);
      }
    }
    return buf;
  }

  async materializeToFile(
    key: string,
    options?: { expectedSha256?: string; targetPath?: string; cacheDir?: string },
  ): Promise<MaterializedBlobFile> {
    const objectKey = this.fullObjectKey(key);
    const expected = normalizeSha256(options?.expectedSha256);
    const extMatch = /\.[A-Za-z0-9]{1,16}$/.exec(key);
    const safeExt = extMatch ? extMatch[0] : '.blob';

    // Content-addressed local disk cache hit when both cacheDir and expectedSha256 are known
    if (!options?.targetPath && options?.cacheDir && expected) {
      const cachedPath = join(options.cacheDir, `${expected}${safeExt}`);
      try {
        const info = await stat(cachedPath);
        if (info.isFile()) {
          const verified = await hashFileStreaming(cachedPath);
          if (verified.sha256 === expected) {
            return {
              localPath: cachedPath,
              temporary: false,
              byteSize: verified.byteLength,
              sha256: verified.sha256,
            };
          }
        }
      } catch {
        // Cache miss; fetch from S3 below
      }
    }

    const url = this.buildObjectUrl(objectKey);
    const headers = signAwsSigV4Request({
      method: 'GET',
      url,
      region: this.region,
      accessKeyId: this.accessKeyId,
      secretAccessKey: this.secretAccessKey,
      sessionToken: this.sessionToken,
      payloadSha256: sha256Hex(''),
      now: this.clock(),
    });
    const res = await fetch(url, {
      method: 'GET',
      headers,
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (res.status === 404) {
      throw new NotFound(`Blob not found in S3 store: "${key}"`);
    }
    if (!res.ok || !res.body) {
      const errBody = await res.text().catch(() => '');
      throw new Conflict(`S3 streaming GET failed for "${key}" (HTTP ${res.status}): ${errBody.slice(0, 300)}`);
    }

    const destDir = options?.targetPath
      ? dirname(options.targetPath)
      : options?.cacheDir ?? join(tmpdir(), 'foundry-s3-blob-stage');
    await mkdir(destDir, { recursive: true, mode: 0o700 });
    const tmpPath = join(destDir, `.stage-${process.pid}-${randomUUID()}.tmp`);

    try {
      const nodeStream = Readable.fromWeb(res.body as unknown as WebReadableStream);
      await pipeline(nodeStream, createWriteStream(tmpPath, { mode: 0o600 }));
      const { sha256, byteLength } = await hashFileStreaming(tmpPath);
      if (expected && sha256 !== expected) {
        throw new Conflict(`S3 blob integrity check failed for "${key}": expected ${expected}, got ${sha256}`);
      }
      if (options?.targetPath) {
        await rename(tmpPath, options.targetPath);
        return { localPath: options.targetPath, temporary: false, byteSize: byteLength, sha256 };
      }
      if (options?.cacheDir) {
        const finalCached = join(options.cacheDir, `${sha256}${safeExt}`);
        await rename(tmpPath, finalCached);
        return { localPath: finalCached, temporary: false, byteSize: byteLength, sha256 };
      }
      const tempFinal = join(destDir, `blob-${randomUUID()}${safeExt}`);
      await rename(tmpPath, tempFinal);
      return { localPath: tempFinal, temporary: true, byteSize: byteLength, sha256 };
    } catch (err) {
      await rm(tmpPath, { force: true }).catch(() => {});
      throw err;
    }
  }

  async head(key: string): Promise<BlobObjectMeta | null> {
    const objectKey = this.fullObjectKey(key);
    const url = this.buildObjectUrl(objectKey);
    const headers = signAwsSigV4Request({
      method: 'HEAD',
      url,
      region: this.region,
      accessKeyId: this.accessKeyId,
      secretAccessKey: this.secretAccessKey,
      sessionToken: this.sessionToken,
      payloadSha256: sha256Hex(''),
      now: this.clock(),
    });
    const res = await fetch(url, {
      method: 'HEAD',
      headers,
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (res.status === 404) return null;
    if (!res.ok) {
      throw new Conflict(`S3 HEAD failed for "${key}" (HTTP ${res.status})`);
    }
    const byteSize = Number(res.headers.get('content-length') ?? 0);
    const sha256 = res.headers.get('x-amz-meta-sha256') ?? undefined;
    const lastMod = res.headers.get('last-modified');
    return {
      key,
      byteSize: Number.isFinite(byteSize) ? byteSize : 0,
      ...(sha256 ? { sha256 } : {}),
      ...(lastMod ? { lastModifiedAt: new Date(lastMod).toISOString() } : {}),
    };
  }

  async delete(key: string): Promise<boolean> {
    const existing = await this.head(key);
    if (!existing) return false;
    const objectKey = this.fullObjectKey(key);
    const url = this.buildObjectUrl(objectKey);
    const headers = signAwsSigV4Request({
      method: 'DELETE',
      url,
      region: this.region,
      accessKeyId: this.accessKeyId,
      secretAccessKey: this.secretAccessKey,
      sessionToken: this.sessionToken,
      payloadSha256: sha256Hex(''),
      now: this.clock(),
    });
    const res = await fetch(url, {
      method: 'DELETE',
      headers,
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (res.status === 404) return false;
    if (!res.ok) {
      throw new Conflict(`S3 DELETE failed for "${key}" (HTTP ${res.status})`);
    }
    return true;
  }

  async list(prefix?: string): Promise<BlobObjectMeta[]> {
    const clean = prefix ? prefix.replace(/^\/+/, '') : '';
    const fullPrefix = this.keyPrefix
      ? clean ? `${this.keyPrefix}/${clean}` : `${this.keyPrefix}/`
      : clean;
    const results: BlobObjectMeta[] = [];
    let continuationToken: string | undefined;

    for (let page = 0; page < 100; page++) {
      const query: Record<string, string> = { 'list-type': '2' };
      if (fullPrefix) query.prefix = fullPrefix;
      if (continuationToken) query['continuation-token'] = continuationToken;
      const url = this.buildObjectUrl(undefined, query);
      const headers = signAwsSigV4Request({
        method: 'GET',
        url,
        region: this.region,
        accessKeyId: this.accessKeyId,
        secretAccessKey: this.secretAccessKey,
        sessionToken: this.sessionToken,
        payloadSha256: sha256Hex(''),
        now: this.clock(),
      });
      const res = await fetch(url, {
        method: 'GET',
        headers,
        signal: AbortSignal.timeout(this.timeoutMs),
      });
      if (!res.ok) {
        const errBody = await res.text().catch(() => '');
        throw new Conflict(`S3 ListObjectsV2 failed (HTTP ${res.status}): ${errBody.slice(0, 300)}`);
      }
      const xml = await res.text();
      const contentsRe = /<Contents>([\s\S]*?)<\/Contents>/g;
      let match: RegExpExecArray | null;
      while ((match = contentsRe.exec(xml)) !== null) {
        const block = match[1]!;
        const keyMatch = /<Key>([\s\S]*?)<\/Key>/.exec(block);
        const sizeMatch = /<Size>(\d+)<\/Size>/.exec(block);
        const modMatch = /<LastModified>([\s\S]*?)<\/LastModified>/.exec(block);
        if (!keyMatch) continue;
        const rawKey = decodeXmlEntities(keyMatch[1]!.trim());
        results.push({
          key: this.stripKeyPrefix(rawKey),
          byteSize: sizeMatch ? Number(sizeMatch[1]) : 0,
          ...(modMatch ? { lastModifiedAt: new Date(decodeXmlEntities(modMatch[1]!.trim())).toISOString() } : {}),
        });
      }
      const truncated = /<IsTruncated>\s*true\s*<\/IsTruncated>/i.test(xml);
      const nextTokenMatch = /<NextContinuationToken>([\s\S]*?)<\/NextContinuationToken>/.exec(xml);
      if (!truncated || !nextTokenMatch) break;
      continuationToken = decodeXmlEntities(nextTokenMatch[1]!.trim());
    }

    results.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    return results;
  }
}

export function hasDurableBlobStoreConfig(options?: {
  rootDir?: string;
  env?: NodeJS.ProcessEnv;
}): boolean {
  const env = options?.env ?? process.env;
  const driver = (foundryEnv('BLOB_STORE_DRIVER', env) ?? 'local').trim().toLowerCase();
  if (driver === 's3' || driver === 'oss' || driver === 'minio') {
    return Boolean(
      foundryEnv('BLOB_S3_ENDPOINT', env) &&
        foundryEnv('BLOB_S3_BUCKET', env) &&
        foundryEnv('BLOB_S3_ACCESS_KEY_ID', env) &&
        foundryEnv('BLOB_S3_SECRET_ACCESS_KEY', env),
    );
  }
  return Boolean(
    options?.rootDir ?? foundryEnv('BLOB_STORE_DIR', env) ?? foundryEnv('DATASET_STORAGE_DIR', env),
  );
}

export function configuredBlobStore(options?: {
  rootDir?: string;
  namespace?: string;
  env?: NodeJS.ProcessEnv;
}): BlobStore {
  const env = options?.env ?? process.env;
  const driver = (foundryEnv('BLOB_STORE_DRIVER', env) ?? 'local').trim().toLowerCase();
  const ns = options?.namespace ? options.namespace.replace(/^\/+|\/+$/g, '') : '';

  if (driver === 's3' || driver === 'oss' || driver === 'minio') {
    const endpoint = foundryEnv('BLOB_S3_ENDPOINT', env);
    const bucket = foundryEnv('BLOB_S3_BUCKET', env);
    const accessKeyId = foundryEnv('BLOB_S3_ACCESS_KEY_ID', env);
    const secretAccessKey = foundryEnv('BLOB_S3_SECRET_ACCESS_KEY', env);
    if (!endpoint || !bucket || !accessKeyId || !secretAccessKey) {
      throw new InvalidInput(
        'FOUNDRY_BLOB_STORE_DRIVER=s3 requires FOUNDRY_BLOB_S3_ENDPOINT, FOUNDRY_BLOB_S3_BUCKET, FOUNDRY_BLOB_S3_ACCESS_KEY_ID, and FOUNDRY_BLOB_S3_SECRET_ACCESS_KEY',
      );
    }
    const basePrefix = foundryEnv('BLOB_S3_PREFIX', env)?.replace(/^\/+|\/+$/g, '') ?? '';
    const keyPrefix = [basePrefix, ns].filter(Boolean).join('/');
    const forcePathStyleRaw = foundryEnv('BLOB_S3_FORCE_PATH_STYLE', env)?.trim().toLowerCase();
    const forcePathStyle = forcePathStyleRaw === undefined
      ? true
      : !(forcePathStyleRaw === 'false' || forcePathStyleRaw === '0');
    return new HttpS3CompatibleBlobStore({
      endpoint,
      bucket,
      region: foundryEnv('BLOB_S3_REGION', env) ?? 'us-east-1',
      accessKeyId,
      secretAccessKey,
      sessionToken: foundryEnv('BLOB_S3_SESSION_TOKEN', env),
      keyPrefix,
      forcePathStyle,
    });
  }

  const baseRoot =
    options?.rootDir ??
    foundryEnv('BLOB_STORE_DIR', env) ??
    foundryEnv('DATASET_STORAGE_DIR', env) ??
    join(tmpdir(), 'eigos-foundry-blobs');
  return new LocalFsBlobStore(ns ? join(baseRoot, ns) : baseRoot);
}
