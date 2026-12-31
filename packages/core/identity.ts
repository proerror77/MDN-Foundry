import { createHash } from 'node:crypto';
import { PermissionDenied } from './errors.js';

export {
  BudgetExceededError,
  Conflict,
  FunctionFailed,
  InvalidInput,
  LimitExceededError,
  NotFound,
  OptimisticLockConflict,
  PermissionDenied,
  RateLimitedError,
  ResourceExhausted,
  ServiceUnavailable,
  SolutionActivationConflict,
  SourceReadFailure,
  StructuredError,
  TimeoutError,
  Unauthorized,
  WorkflowCandidateConflict,
  normalizeRetryAfterSeconds,
  sanitizeErrorDetails,
  type FoundryErrorCode,
  type StructuredErrorOptions,
} from './errors.js';

export type McpProfileName = 'agent-core' | 'ingest' | 'admin';

/**
 * Frozen internal identity serialization: keys ordered with `localeCompare(…, 'en')` and integer-like
 * keys enumerated first by JavaScript. Persisted ontology definition digests, release ids and candidate
 * bundle digests depend on this exact output, so it is not RFC 8785 and must not change in place.
 * Cross-repository digests use `canonical-json.ts` (`mdn-jcs-v1`) instead.
 */
export function canonical(value: unknown): string {
  const normalize = (item: unknown): unknown => {
    if (Array.isArray(item)) return item.map(normalize);
    if (item && typeof item === 'object') return Object.fromEntries(Object.entries(item)
      .filter(([, value]) => value !== undefined).sort(([left], [right]) => left.localeCompare(right, 'en'))
      .map(([key, value]) => [key, normalize(value)]));
    return item;
  };
  return JSON.stringify(normalize(value));
}

export const digest = (value: unknown) => createHash('sha256').update(canonical(value)).digest('hex');
export interface Principal {
  owner: string;
  scopes: readonly string[];
  subject?: string;
  clientId?: string;
  issuedAt?: number;
  expiresAt?: number;
  memberAudience?: true;
  memberAccess?: true;
  /** A signed MCP request for a person. Deferred access derives the restriction from client registration. */
  onBehalfOf?: true;
  /** Optional MCP tool profile restriction carried by the authenticated principal. */
  mcpProfile?: McpProfileName;
}
export type ExecutionActor = {
  kind: 'client' | 'agent' | 'workflow' | 'scheduled' | 'indexer' | 'system';
  id: string;
};
export function requireScope(principal: Principal, scope: string): void {
  if (!principal.owner || !principal.scopes.includes(scope)) throw new PermissionDenied(`Permission required: ${scope}`);
}
