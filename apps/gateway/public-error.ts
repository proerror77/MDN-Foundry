import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import {
  BudgetExceededError,
  Conflict,
  FunctionFailed,
  InvalidInput,
  NotFound,
  OutcomeUnknownError,
  PermissionDenied,
  RateLimitedError,
  ResourceExhausted,
  ServiceUnavailable,
  SolutionActivationConflict,
  SourceReadFailure,
  TimeoutError,
  Unauthorized,
  WorkflowCandidateConflict,
  normalizeRetryAfterSeconds,
  sanitizeErrorDetails,
  type FoundryErrorCode,
} from '../../packages/core/errors.js';
import { Clarification } from '../../packages/runtime/clarification.js';
import { DataHealthDeliveryConflictError, DataHealthDeliveryProofError, UnresolvedDataHealthDeliveriesError } from '../../packages/runtime/data-health.js';
import { ProviderBudgetExceeded } from '../../packages/runtime/provider-budgets.js';

export interface PublicErrorResponse {
  status: number;
  message: string;
  code: FoundryErrorCode;
  retryable: boolean;
  /** Optional stable machine reason code (e.g. SolutionActivationConflict). */
  reason?: string;
  requestId?: string;
  /** Retry delay in seconds when applicable (rate limits / temporary throttling). */
  retryAfter?: number;
  /** Optional ISO timestamp preserved for A2A JSON-RPC backward compatibility. */
  retryAfterAt?: string;
  /** Safe structured metadata (e.g. `{ limit, returned, truncated }`). Never contains SQL or secrets. */
  details?: Record<string, unknown>;
}

function structuredFields(error: {
  code: FoundryErrorCode;
  retryable: boolean;
  retryAfter?: number;
  details?: Record<string, unknown>;
}) {
  const details = sanitizeErrorDetails(error.details);
  return {
    code: error.code,
    retryable: error.retryable,
    ...(error.retryAfter !== undefined ? { retryAfter: error.retryAfter } : {}),
    ...(details ? { details } : {}),
  };
}

export function publicError(error: unknown): PublicErrorResponse {
  if (error instanceof Unauthorized) {
    return { status: 401, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof PermissionDenied) {
    return { status: 403, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof NotFound) {
    return { status: 404, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof SolutionActivationConflict || error instanceof WorkflowCandidateConflict) {
    return { status: 409, message: error.message, ...structuredFields(error), reason: error.reason };
  }
  if (error instanceof UnresolvedDataHealthDeliveriesError) {
    return { status: 409, message: error.message, ...structuredFields(error), reason: error.reason };
  }
  if (error instanceof DataHealthDeliveryConflictError) {
    return { status: 409, message: error.message, ...structuredFields(error), reason: error.reason };
  }
  if (error instanceof Conflict) {
    return { status: 409, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof Clarification) {
    return { status: 409, message: error.message, code: 'CONFLICT', retryable: false };
  }
  if (error instanceof DataHealthDeliveryProofError) {
    return { status: 422, message: error.message, ...structuredFields(error), reason: error.reason };
  }
  if (error instanceof InvalidInput) {
    return { status: 400, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof ServiceUnavailable) {
    return { status: 503, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof TimeoutError) {
    return { status: 504, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof BudgetExceededError) {
    return {
      status: 429,
      message: error.message,
      ...structuredFields(error),
      ...(error.reason ? { reason: error.reason } : {}),
    };
  }
  if (error instanceof RateLimitedError) {
    return { status: 429, message: error.message, ...structuredFields(error) };
  }
  if (error instanceof OutcomeUnknownError) {
    return {
      status: 502,
      message: error.message,
      ...structuredFields(error),
      reason: error.reason,
    };
  }
  if (error instanceof ProviderBudgetExceeded) {
    const isHardBudget = error.reason === 'budget';
    const retryAfter = normalizeRetryAfterSeconds(error.until);
    const details = sanitizeErrorDetails({
      ...(error.reason ? { reason: error.reason } : {}),
    });
    return {
      status: 429,
      message: error.message,
      code: isHardBudget ? 'BUDGET_EXCEEDED' : 'RATE_LIMITED',
      retryable: !isHardBudget,
      ...(retryAfter !== undefined ? { retryAfter } : {}),
      ...(error.until ? { retryAfterAt: error.until } : {}),
      ...(details ? { details } : {}),
    };
  }
  // A component Function's own failure or limit: the request reached the Function, which could not complete it.
  if (error instanceof ResourceExhausted) {
    return {
      status: 422,
      message: error.message,
      code: 'LIMIT_EXCEEDED',
      retryable: false,
      details: { limit: error.limit },
    };
  }
  if (error instanceof FunctionFailed) {
    const details = sanitizeErrorDetails({ functionCode: error.code });
    return {
      status: 422,
      message: error.message,
      code: 'CONFLICT',
      retryable: false,
      ...(details ? { details } : {}),
    };
  }
  if (error instanceof SourceReadFailure) {
    return error.unavailable
      ? { status: 503, message: 'Source temporarily unavailable', code: 'UNAVAILABLE', retryable: true }
      : { status: 502, message: 'Source request failed', code: 'UNAVAILABLE', retryable: false };
  }
  if (error instanceof z.ZodError) {
    return { status: 400, message: 'Invalid request', code: 'INVALID_INPUT', retryable: false };
  }
  if (error instanceof SyntaxError && 'type' in error && error.type === 'entity.parse.failed') {
    return { status: 400, message: 'Invalid JSON', code: 'INVALID_INPUT', retryable: false };
  }
  if (error instanceof URIError) {
    return { status: 400, message: 'Invalid request path encoding', code: 'INVALID_INPUT', retryable: false };
  }
  if (error instanceof Error && 'type' in error && error.type === 'entity.too.large') {
    return { status: 413, message: 'Request body is too large', code: 'LIMIT_EXCEEDED', retryable: false };
  }
  const requestId = randomUUID();
  console.error('Gateway request failed', { requestId, error });
  return {
    status: 500,
    message: 'Internal server error',
    code: 'INTERNAL_ERROR',
    retryable: false,
    requestId,
  };
}
