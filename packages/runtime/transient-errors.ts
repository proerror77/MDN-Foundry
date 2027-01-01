import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, PermissionDenied } from '../core/identity.js';

const TRANSIENT_PG_CODES = new Set([
  '40001', '40P01', '55P03', '57014', '53300', '57P01', '57P02', '57P03',
  '08000', '08001', '08003', '08004', '08006',
]);
const TRANSIENT_NET_CODES = new Set([
  'ECONNRESET', 'ECONNREFUSED', 'ETIMEDOUT', 'EPIPE', 'EAI_AGAIN', 'ENOTFOUND',
  'EHOSTUNREACH', 'ENETUNREACH', 'UND_ERR_CONNECT_TIMEOUT', 'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_BODY_TIMEOUT', 'UND_ERR_SOCKET',
]);
const TRANSIENT_HTTP_STATUSES = new Set([408, 429, 500, 502, 503, 504]);

export function isTransientError(error: unknown): boolean {
  if (
    error instanceof Conflict ||
    error instanceof PermissionDenied ||
    error instanceof NotFound ||
    error instanceof InvalidInput ||
    error instanceof z.ZodError
  ) return false;
  const candidates = [error, (error as { cause?: unknown } | null)?.cause];
  for (const candidate of candidates) {
    if (!candidate || typeof candidate !== 'object') continue;
    const record = candidate as { code?: unknown; retryable?: unknown; status?: unknown; statusCode?: unknown; name?: unknown };
    if (record.retryable === true) return true;
    if (typeof record.code === 'string' && (TRANSIENT_PG_CODES.has(record.code) || TRANSIENT_NET_CODES.has(record.code))) return true;
    const status = typeof record.status === 'number' ? record.status : typeof record.statusCode === 'number' ? record.statusCode : undefined;
    if (status !== undefined && TRANSIENT_HTTP_STATUSES.has(status)) return true;
    if (record.name === 'TimeoutError') return true;
  }
  return false;
}
