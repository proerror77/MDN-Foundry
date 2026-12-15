export type FoundryErrorCode =
  | 'LIMIT_EXCEEDED'
  | 'OPTIMISTIC_LOCK_CONFLICT'
  | 'BUDGET_EXCEEDED'
  | 'RATE_LIMITED'
  | 'OUTCOME_UNKNOWN'
  | 'BUDGET_RECONCILE_PENDING'
  | 'INVALID_INPUT'
  | 'UNAUTHORIZED'
  | 'FORBIDDEN'
  | 'NOT_FOUND'
  | 'CONFLICT'
  | 'UNAVAILABLE'
  | 'TIMEOUT'
  | 'INTERNAL_ERROR';

export interface StructuredErrorOptions extends ErrorOptions {
  code?: FoundryErrorCode;
  retryable?: boolean;
  /** Suggested wait time before retrying, in whole seconds. */
  retryAfter?: number;
  /** Safe structured error metadata (never secrets or internal SQL). */
  details?: Record<string, unknown>;
}

const SENSITIVE_DETAIL_KEY = /(secret|token|password|passwd|authorization|cookie|credential|private.?key|api.?key|^sql$|^query$|^stack$)/i;

function sanitizeDetailValue(value: unknown, depth: number): unknown {
  if (value === null || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : undefined;
  if (typeof value === 'string') return value.length > 256 ? value.slice(0, 256) : value;
  if (depth >= 2) return undefined;
  if (Array.isArray(value)) {
    const out: unknown[] = [];
    for (const item of value.slice(0, 16)) {
      const clean = sanitizeDetailValue(item, depth + 1);
      if (clean !== undefined) out.push(clean);
    }
    return out;
  }
  if (typeof value === 'object') {
    const out: Record<string, unknown> = {};
    let count = 0;
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (count >= 16) break;
      if (SENSITIVE_DETAIL_KEY.test(k)) continue;
      const clean = sanitizeDetailValue(v, depth + 1);
      if (clean !== undefined) {
        out[k] = clean;
        count++;
      }
    }
    return Object.keys(out).length ? out : undefined;
  }
  return undefined;
}

export function sanitizeErrorDetails(details?: Record<string, unknown>): Record<string, unknown> | undefined {
  if (!details || typeof details !== 'object' || Array.isArray(details)) return undefined;
  const sanitized = sanitizeDetailValue(details, 0);
  if (!sanitized || typeof sanitized !== 'object' || Array.isArray(sanitized)) return undefined;
  return Object.keys(sanitized as Record<string, unknown>).length ? (sanitized as Record<string, unknown>) : undefined;
}

export function normalizeRetryAfterSeconds(value?: number | string): number | undefined {
  if (typeof value === 'number') {
    if (!Number.isFinite(value) || value < 0) return undefined;
    return Math.ceil(value) || 0;
  }
  if (typeof value === 'string' && value.trim()) {
    const trimmed = value.trim();
    // Date.parse also accepts some negative decimals as calendar dates.
    if (trimmed.startsWith('-')) return undefined;
    if (/^\+?\d+(?:\.\d+)?$/.test(trimmed)) {
      const parsedNum = Number(trimmed);
      if (Number.isFinite(parsedNum) && parsedNum >= 0) return Math.ceil(parsedNum) || 0;
      return undefined;
    }
    const parsedMs = Date.parse(trimmed);
    if (Number.isFinite(parsedMs)) {
      return Math.max(1, Math.ceil((parsedMs - Date.now()) / 1000));
    }
  }
  return undefined;
}

export class StructuredError extends Error {
  readonly code: FoundryErrorCode;
  readonly retryable: boolean;
  readonly retryAfter?: number;
  readonly details?: Record<string, unknown>;

  constructor(
    message: string,
    defaultCode: FoundryErrorCode,
    defaultRetryable: boolean,
    options?: StructuredErrorOptions,
  ) {
    super(message, options?.cause !== undefined ? { cause: options.cause } : undefined);
    this.code = options?.code ?? defaultCode;
    this.retryable = options?.retryable ?? defaultRetryable;
    const retryAfter = normalizeRetryAfterSeconds(options?.retryAfter);
    if (retryAfter !== undefined) this.retryAfter = retryAfter;
    const details = sanitizeErrorDetails(options?.details);
    if (details !== undefined) this.details = details;
  }
}

export class InvalidInput extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'INVALID_INPUT', false, options);
  }
}

export class Unauthorized extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'UNAUTHORIZED', false, options);
  }
}

export class PermissionDenied extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'FORBIDDEN', false, options);
  }
}

export class Conflict extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'CONFLICT', false, options);
  }
}

export class SolutionActivationConflict extends Conflict {
  constructor(
    readonly reason: 'SOLUTION_EVALUATION_STALE' | 'SOLUTION_ROLLBACK_DATA_CONFLICT',
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

export class WorkflowCandidateConflict extends Conflict {
  constructor(
    readonly reason: 'stale_base' | 'candidate_mismatch' | 'structural_change_forbidden',
    message: string,
    options?: ErrorOptions,
  ) {
    super(message, options);
  }
}

/** Non-retryable cardinality, budget, or complete-read limit exceeded conflict (HTTP 409). */
export class LimitExceededError extends Conflict {
  constructor(message: string, options?: Omit<StructuredErrorOptions, 'code' | 'retryable'> & { code?: 'LIMIT_EXCEEDED'; retryable?: false }) {
    super(message, { ...options, code: 'LIMIT_EXCEEDED', retryable: false });
  }
}

/** Retryable optimistic concurrency / expected-revision conflict (HTTP 409). */
export class OptimisticLockConflict extends Conflict {
  constructor(message: string, options?: Omit<StructuredErrorOptions, 'code' | 'retryable'> & { code?: 'OPTIMISTIC_LOCK_CONFLICT'; retryable?: true }) {
    super(message, { ...options, code: 'OPTIMISTIC_LOCK_CONFLICT', retryable: true });
  }
}

export class NotFound extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'NOT_FOUND', false, options);
  }
}

/** A local runtime dependency is temporarily saturated. The same request can be retried later. */
export class ServiceUnavailable extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'UNAVAILABLE', true, options);
  }
}

/** A request or dependency operation exceeded its execution deadline (HTTP 504, retryable). */
export class TimeoutError extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'TIMEOUT', true, options);
  }
}

/** Temporary throttling / rate limit exceeded (HTTP 429, retryable with optional retryAfter seconds). */
export class RateLimitedError extends StructuredError {
  constructor(message: string, options?: StructuredErrorOptions) {
    super(message, 'RATE_LIMITED', true, options);
  }
}

/** Hard AI/token/cost budget cap or kill switch tripped (HTTP 429, non-retryable). */
export class BudgetExceededError extends StructuredError {
  readonly reason?: string;
  readonly scopeLevel?: string;

  constructor(
    message: string,
    options?: StructuredErrorOptions & { reason?: string; scopeLevel?: string },
  ) {
    const mergedDetails =
      options?.reason !== undefined || options?.scopeLevel !== undefined
        ? {
            ...(options?.details ?? {}),
            ...(options?.reason !== undefined ? { reason: options.reason } : {}),
            ...(options?.scopeLevel !== undefined ? { scopeLevel: options.scopeLevel } : {}),
          }
        : options?.details;
    super(message, 'BUDGET_EXCEEDED', false, {
      ...options,
      ...(mergedDetails !== undefined ? { details: mergedDetails } : {}),
    });
    if (options?.reason !== undefined) this.reason = options.reason;
    if (options?.scopeLevel !== undefined) this.scopeLevel = options.scopeLevel;
  }
}

/**
 * Post-send model egress outcome is ambiguous (response lost, mid-stream abort, read timeout,
 * or reconcile timeout after outbound dispatch). Strictly non-retryable to prevent duplicate
 * provider sends and double billing; reservation stays conservatively held until late settlement.
 */
export class OutcomeUnknownError extends StructuredError {
  readonly reservationId: string;
  readonly idempotencyKey: string;
  readonly reason: string;
  readonly ledgerStatus?: string;

  constructor(
    message: string,
    options: StructuredErrorOptions & {
      reservationId: string;
      idempotencyKey: string;
      reason?: string;
      ledgerStatus?: string;
    },
  ) {
    const code: FoundryErrorCode =
      options.code === 'BUDGET_RECONCILE_PENDING' ? 'BUDGET_RECONCILE_PENDING' : 'OUTCOME_UNKNOWN';
    const reason = options.reason ?? (code === 'BUDGET_RECONCILE_PENDING' ? 'budget_reconcile_pending' : 'outcome_unknown');
    const mergedDetails = {
      ...(options.details ?? {}),
      reservationId: options.reservationId,
      reservation_id: options.reservationId,
      idempotencyKey: options.idempotencyKey,
      idempotency_key: options.idempotencyKey,
      reason,
      ...(options.ledgerStatus !== undefined ? { ledgerStatus: options.ledgerStatus } : {}),
    };
    super(message, code, false, {
      ...options,
      code,
      retryable: false,
      details: mergedDetails,
    });
    this.reservationId = options.reservationId;
    this.idempotencyKey = options.idempotencyKey;
    this.reason = reason;
    if (options.ledgerStatus !== undefined) this.ledgerStatus = options.ledgerStatus;
  }
}

/** A component Function stopped at one of its published limits. */
export class ResourceExhausted extends Error {
  constructor(message: string, readonly limit: 'fuel' | 'memory' | 'deadline' | 'output', options?: ErrorOptions) {
    super(message, options);
  }
}

/**
 * A component Function failed: with its own failure and the code it chose, with a trap (code `trap`), or with an output
 * outside its contract (code `contract`).
 */
export class FunctionFailed extends Error {
  constructor(message: string, readonly code: string, options?: ErrorOptions) {
    super(message, options);
  }
}

export class SourceReadFailure extends Error {
  readonly unavailable: boolean;
  constructor(message: string, options?: ErrorOptions & { unavailable?: boolean }) {
    super(message, options);
    this.unavailable = options?.unavailable ?? false;
  }
}
