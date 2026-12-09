import { randomUUID } from 'node:crypto';
import type { LookupAddress } from 'node:dns';
import http from 'node:http';
import https from 'node:https';
import { isIP, type LookupFunction } from 'node:net';
import type { TLSSocket } from 'node:tls';
import { z } from 'zod';
import { Conflict, InvalidInput, NotFound, digest } from '../core/identity.js';
import { foundryComputeEndpointRid } from '../core/rid.js';
import {
  classificationSchema,
  combineClassification,
  internalClassification,
  type Classification,
} from '../ontology/classification.js';
import { Access } from './access.js';
import { listAppliedFunctionNames } from './component-packages.js';
import {
  type DataConnectionDnsLookup,
  type DataConnectionSecretResolver,
  defaultDnsLookup,
  resolveValidatedAddresses,
  validateHttpJsonUrlBase,
} from './data-connections.js';
import type { Database, Sql } from './database.js';
import { appendTrace } from './execution-trace.js';
import type { FunctionInvocationMetrics } from './function-invocations.js';
import type { PublishedOntology } from './metadata.js';

/**
 * Governed External Compute & Model Endpoint Registry.
 *
 * Registers external ML models (e.g., FWA scoring), route/schedule optimizers, LLM inference endpoints,
 * GPU compute jobs, and external vector services as first-class Foundry resources (`compute-endpoint` RIDs)
 * with strict RLS isolation, data classification enforcement, Vault secretRef auth, DNS-pinned SSRF
 * protection (zero redirects), intent-first outbox persistence, idempotency, `'unknown'` timeout
 * reconciliation, callback deduplication, JSON Schema contract validation, and ResourceCatalog / Impact linkage.
 */

export const computeEndpointKindSchema = z.enum([
  'ml_model',
  'llm_model',
  'optimizer',
  'gpu_compute',
  'vector_service',
]);
export type ComputeEndpointKind = z.infer<typeof computeEndpointKindSchema>;

export const computeExecutionModeSchema = z.enum(['sync', 'async_callback']);
export type ComputeExecutionMode = z.infer<typeof computeExecutionModeSchema>;

export const computeEndpointStatusSchema = z.enum(['active', 'deprecated', 'disabled']);
export type ComputeEndpointStatus = z.infer<typeof computeEndpointStatusSchema>;

export const computeInvocationStatusSchema = z.enum([
  'pending',
  'queued',
  'running',
  'succeeded',
  'failed',
  'unknown',
]);
export type ComputeInvocationStatus = z.infer<typeof computeInvocationStatusSchema>;

const endpointNameSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.-]{0,79}$/);
const versionSchema = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$/);
const secretRefSchema = z.string().regex(/^[A-Za-z0-9_./:@#-]{1,200}$/);
const authHeaderSchema = z.string().regex(/^[A-Za-z0-9-]{1,64}$/);
const FORBIDDEN_HEADERS = new Set(['host', 'content-length', 'transfer-encoding', 'connection', 'proxy-authorization']);

export const registerComputeEndpointSchema = z.strictObject({
  name: endpointNameSchema,
  version: versionSchema.default('1.0.0'),
  kind: computeEndpointKindSchema,
  executionMode: computeExecutionModeSchema.default('sync'),
  endpointUrl: z.url().max(2048),
  secretRef: secretRefSchema.optional(),
  authHeader: authHeaderSchema.default('Authorization'),
  authPrefix: z.string().max(32).default('Bearer '),
  timeoutMs: z.number().int().min(500).max(60_000).default(15_000),
  maxResponseBytes: z.number().int().min(1024).max(10 * 1024 * 1024).default(2 * 1024 * 1024),
  classification: classificationSchema.default(internalClassification),
  inputSchema: z.record(z.string(), z.unknown()).default({ type: 'object' }),
  outputSchema: z.record(z.string(), z.unknown()).default({ type: 'object' }),
  boundFunctions: z.array(z.string().min(1).max(120)).max(64).default([]),
});

export const listComputeEndpointsSchema = z.strictObject({
  kind: computeEndpointKindSchema.optional(),
  status: computeEndpointStatusSchema.optional(),
  name: endpointNameSchema.optional(),
  limit: z.number().int().min(1).max(200).default(100),
});

export const setComputeEndpointStatusSchema = z.strictObject({
  endpointId: z.uuid(),
  status: computeEndpointStatusSchema,
});

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export const invokeComputeEndpointSchema = z.strictObject({
  endpointId: z.uuid().optional(),
  name: endpointNameSchema.optional(),
  version: versionSchema.optional(),
  functionName: z.string().min(1).max(120).optional(),
  input: z.record(z.string(), z.unknown()),
  idempotencyKey: z.string().min(1).max(128).optional(),
}).refine(
  v => Boolean(v.endpointId || v.name),
  { message: 'Invoke compute endpoint requires either endpointId or name' },
);

export interface FunctionComputeInvokeRequest {
  endpointId?: string;
  name?: string;
  version?: string;
  input: Record<string, unknown>;
  idempotencyKey?: string;
}

export interface FunctionComputeBridge {
  invoke(request: FunctionComputeInvokeRequest): Promise<ComputeInvocationRecord>;
  invoke(
    endpointNameOrId: string,
    input: Record<string, unknown>,
    options?: { version?: string; idempotencyKey?: string },
  ): Promise<ComputeInvocationRecord>;
}

export interface ComputeInvokeAuditOptions {
  taskId?: string;
  scenarioId?: string;
  requestId?: string;
  metrics?: FunctionInvocationMetrics;
  recordTrace?: boolean;
}

export const getComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
});

export const completeComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
  status: z.enum(['succeeded', 'failed']),
  result: z.unknown().optional(),
  error: z.string().min(1).max(2000).optional(),
  callbackId: z.string().min(1).max(128).optional(),
  externalJobId: z.string().min(1).max(256).optional(),
}).refine(
  v => (v.status === 'failed' ? Boolean(v.error) : v.error === undefined),
  { message: 'Failed completions require an error message; succeeded completions must not include error' },
);

export const reconcileComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
  status: z.enum(['queued', 'running', 'succeeded', 'failed']),
  result: z.unknown().optional(),
  error: z.string().min(1).max(2000).optional(),
  callbackId: z.string().min(1).max(128).optional(),
  externalJobId: z.string().min(1).max(256).optional(),
}).refine(
  v => (v.status === 'failed' ? Boolean(v.error) : (v.status === 'succeeded' ? v.error === undefined : true)),
  { message: 'Failed reconciliations require an error message; succeeded reconciliations must not include error' },
);

export interface ComputeEndpointRecord {
  id: string;
  rid: string;
  owner: string;
  ontology: string;
  name: string;
  version: string;
  kind: ComputeEndpointKind;
  executionMode: ComputeExecutionMode;
  endpointUrl: string;
  secretRef: string | null;
  authHeader: string;
  authPrefix: string;
  timeoutMs: number;
  maxResponseBytes: number;
  classification: Classification;
  inputSchema: Record<string, unknown>;
  outputSchema: Record<string, unknown>;
  boundFunctions: string[];
  configDigest: string;
  status: ComputeEndpointStatus;
  createdBy: string;
  createdAt: string;
  updatedAt: string;
}

export interface ComputeInvocationRecord {
  id: string;
  owner: string;
  ontology: string;
  endpointId: string;
  endpointRid: string;
  functionName: string | null;
  externalJobId: string | null;
  status: ComputeInvocationStatus;
  classification: Classification;
  inputDigest: string;
  outputDigest: string | null;
  endpointConfigDigest: string | null;
  idempotencyKey: string | null;
  durationMs: number;
  result: unknown;
  error: string | null;
  actor: string;
  createdAt: string;
  completedAt: string | null;
}

export interface ComputeRegistryOptions {
  secrets?: DataConnectionSecretResolver;
  allowLocalHttp?: boolean;
  dnsLookup?: DataConnectionDnsLookup;
}

const VALID_JSON_SCHEMA_TYPES = new Set([
  'object',
  'array',
  'string',
  'number',
  'integer',
  'boolean',
  'null',
]);

function assertValidSchemaDefinition(schema: unknown, path = '$', depth = 0): void {
  if (depth > 32) {
    throw new InvalidInput(`Compute schema exceeds maximum nesting depth at ${path}`);
  }
  if (typeof schema === 'boolean') return;
  if (!schema || typeof schema !== 'object' || Array.isArray(schema)) {
    throw new InvalidInput(`Compute schema at ${path} must be a JSON Schema object or boolean`);
  }
  const obj = schema as Record<string, unknown>;
  if (obj.type !== undefined) {
    const types = Array.isArray(obj.type) ? obj.type : [obj.type];
    if (types.length === 0 || types.some(t => typeof t !== 'string' || !VALID_JSON_SCHEMA_TYPES.has(t))) {
      throw new InvalidInput(`Invalid JSON Schema "type" at ${path}`);
    }
  }
  if (obj.pattern !== undefined) {
    if (typeof obj.pattern !== 'string') {
      throw new InvalidInput(`JSON Schema "pattern" at ${path} must be a string`);
    }
    try {
      new RegExp(obj.pattern, 'u');
    } catch {
      try {
        new RegExp(obj.pattern);
      } catch {
        throw new InvalidInput(`Invalid JSON Schema regex pattern at ${path}`);
      }
    }
  }
  if (obj.required !== undefined) {
    if (!Array.isArray(obj.required) || obj.required.some(k => typeof k !== 'string')) {
      throw new InvalidInput(`JSON Schema "required" at ${path} must be an array of strings`);
    }
  }
  if (obj.properties !== undefined) {
    if (!obj.properties || typeof obj.properties !== 'object' || Array.isArray(obj.properties)) {
      throw new InvalidInput(`JSON Schema "properties" at ${path} must be an object`);
    }
    for (const [key, propSchema] of Object.entries(obj.properties as Record<string, unknown>)) {
      assertValidSchemaDefinition(propSchema, `${path}.properties.${key}`, depth + 1);
    }
  }
  if (obj.additionalProperties !== undefined && typeof obj.additionalProperties !== 'boolean') {
    assertValidSchemaDefinition(obj.additionalProperties, `${path}.additionalProperties`, depth + 1);
  }
  if (obj.items !== undefined) {
    if (Array.isArray(obj.items)) {
      obj.items.forEach((item, idx) => assertValidSchemaDefinition(item, `${path}.items[${idx}]`, depth + 1));
    } else {
      assertValidSchemaDefinition(obj.items, `${path}.items`, depth + 1);
    }
  }
  for (const combinator of ['anyOf', 'oneOf', 'allOf'] as const) {
    const branchList = obj[combinator];
    if (branchList !== undefined) {
      if (!Array.isArray(branchList) || branchList.length === 0) {
        throw new InvalidInput(`JSON Schema "${combinator}" at ${path} must be a non-empty array`);
      }
      branchList.forEach((branch, idx) => assertValidSchemaDefinition(branch, `${path}.${combinator}[${idx}]`, depth + 1));
    }
  }
}

function matchesJsonType(expectedType: string, value: unknown): boolean {
  switch (expectedType) {
    case 'null':
      return value === null;
    case 'boolean':
      return typeof value === 'boolean';
    case 'string':
      return typeof value === 'string';
    case 'number':
      return typeof value === 'number' && Number.isFinite(value);
    case 'integer':
      return typeof value === 'number' && Number.isInteger(value);
    case 'array':
      return Array.isArray(value);
    case 'object':
      return typeof value === 'object' && value !== null && !Array.isArray(value);
    default:
      return false;
  }
}

export function validateComputeJsonSchema(
  schema: unknown,
  value: unknown,
  label: 'input' | 'output' = 'input',
  path = '$',
  depth = 0,
): void {
  if (depth > 64) {
    throw new InvalidInput(`Compute ${label} exceeded maximum validation depth at ${path}`);
  }
  if (schema === true) return;
  if (schema === false) {
    throw new InvalidInput(`Compute ${label} rejected by schema=false at ${path}`);
  }
  if (!schema || typeof schema !== 'object' || Array.isArray(schema)) {
    return;
  }
  const s = schema as Record<string, unknown>;

  if (s.type !== undefined) {
    const allowedTypes = Array.isArray(s.type) ? s.type.map(String) : [String(s.type)];
    if (!allowedTypes.some(t => matchesJsonType(t, value))) {
      const actual = value === null ? 'null' : (Array.isArray(value) ? 'array' : typeof value);
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: expected ${allowedTypes.join('|')}, got ${actual}`,
      );
    }
  }

  if (Object.hasOwn(s, 'const')) {
    if (digest(value) !== digest(s.const)) {
      throw new InvalidInput(`Compute ${label} validation failed at ${path}: value does not match const`);
    }
  }

  if (Array.isArray(s.enum)) {
    const valDigest = digest(value);
    if (!s.enum.some(candidate => digest(candidate) === valDigest)) {
      throw new InvalidInput(`Compute ${label} validation failed at ${path}: value is not in enum`);
    }
  }

  if (typeof value === 'string') {
    const charLen = Array.from(value).length;
    if (typeof s.minLength === 'number' && charLen < s.minLength) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: string length ${charLen} is less than minLength ${s.minLength}`,
      );
    }
    if (typeof s.maxLength === 'number' && charLen > s.maxLength) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: string length ${charLen} exceeds maxLength ${s.maxLength}`,
      );
    }
    if (typeof s.pattern === 'string') {
      let regex: RegExp;
      try {
        regex = new RegExp(s.pattern, 'u');
      } catch {
        regex = new RegExp(s.pattern);
      }
      if (!regex.test(value)) {
        throw new InvalidInput(
          `Compute ${label} validation failed at ${path}: string does not match pattern "${s.pattern}"`,
        );
      }
    }
  }

  if (typeof value === 'number' && Number.isFinite(value)) {
    if (typeof s.minimum === 'number' && value < s.minimum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} is less than minimum ${s.minimum}`,
      );
    }
    if (typeof s.maximum === 'number' && value > s.maximum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} exceeds maximum ${s.maximum}`,
      );
    }
    if (typeof s.exclusiveMinimum === 'number' && value <= s.exclusiveMinimum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} must be > ${s.exclusiveMinimum}`,
      );
    }
    if (typeof s.exclusiveMaximum === 'number' && value >= s.exclusiveMaximum) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: ${value} must be < ${s.exclusiveMaximum}`,
      );
    }
  }

  if (Array.isArray(value)) {
    if (typeof s.minItems === 'number' && value.length < s.minItems) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: array length ${value.length} is less than minItems ${s.minItems}`,
      );
    }
    if (typeof s.maxItems === 'number' && value.length > s.maxItems) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: array length ${value.length} exceeds maxItems ${s.maxItems}`,
      );
    }
    if (Array.isArray(s.items)) {
      for (let i = 0; i < Math.min(value.length, s.items.length); i++) {
        validateComputeJsonSchema(s.items[i], value[i], label, `${path}[${i}]`, depth + 1);
      }
    } else if (s.items !== undefined) {
      for (let i = 0; i < value.length; i++) {
        validateComputeJsonSchema(s.items, value[i], label, `${path}[${i}]`, depth + 1);
      }
    }
  }

  if (typeof value === 'object' && value !== null && !Array.isArray(value)) {
    const rec = value as Record<string, unknown>;
    if (Array.isArray(s.required)) {
      for (const reqKey of s.required) {
        if (typeof reqKey === 'string' && (!Object.hasOwn(rec, reqKey) || rec[reqKey] === undefined)) {
          throw new InvalidInput(
            `Compute ${label} validation failed at ${path}: missing required property "${reqKey}"`,
          );
        }
      }
    }
    const props = (s.properties && typeof s.properties === 'object' && !Array.isArray(s.properties))
      ? (s.properties as Record<string, unknown>)
      : undefined;
    for (const [key, propVal] of Object.entries(rec)) {
      if (propVal === undefined) continue;
      if (props && Object.hasOwn(props, key)) {
        validateComputeJsonSchema(props[key], propVal, label, `${path}.${key}`, depth + 1);
      } else if (s.additionalProperties === false) {
        throw new InvalidInput(
          `Compute ${label} validation failed at ${path}: unexpected additional property "${key}"`,
        );
      } else if (s.additionalProperties && typeof s.additionalProperties === 'object') {
        validateComputeJsonSchema(s.additionalProperties, propVal, label, `${path}.${key}`, depth + 1);
      }
    }
  }

  if (Array.isArray(s.allOf)) {
    for (const sub of s.allOf) {
      validateComputeJsonSchema(sub, value, label, path, depth + 1);
    }
  }

  if (Array.isArray(s.anyOf)) {
    let matched = false;
    for (const sub of s.anyOf) {
      try {
        validateComputeJsonSchema(sub, value, label, path, depth + 1);
        matched = true;
        break;
      } catch {
        // Try next branch
      }
    }
    if (!matched) {
      throw new InvalidInput(`Compute ${label} validation failed at ${path}: value did not match anyOf schemas`);
    }
  }

  if (Array.isArray(s.oneOf)) {
    let matches = 0;
    for (const sub of s.oneOf) {
      try {
        validateComputeJsonSchema(sub, value, label, path, depth + 1);
        matches += 1;
      } catch {
        // Not matching this branch
      }
    }
    if (matches !== 1) {
      throw new InvalidInput(
        `Compute ${label} validation failed at ${path}: expected value to match exactly 1 oneOf schema, matched ${matches}`,
      );
    }
  }
}

export async function initializeComputeRegistry(db: Database): Promise<void> {
  const s = db.schema;
  await db.query(`
    CREATE TABLE IF NOT EXISTS ${s}.compute_endpoints (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      name text NOT NULL,
      version text NOT NULL,
      kind text NOT NULL CHECK (kind IN ('ml_model', 'llm_model', 'optimizer', 'gpu_compute', 'vector_service')),
      execution_mode text NOT NULL CHECK (execution_mode IN ('sync', 'async_callback')),
      endpoint_url text NOT NULL,
      secret_ref text,
      auth_header text NOT NULL DEFAULT 'Authorization',
      auth_prefix text NOT NULL DEFAULT 'Bearer ',
      timeout_ms integer NOT NULL DEFAULT 15000,
      max_response_bytes integer NOT NULL DEFAULT 2097152,
      classification jsonb NOT NULL,
      input_schema jsonb NOT NULL DEFAULT '{"type":"object"}'::jsonb,
      output_schema jsonb NOT NULL DEFAULT '{"type":"object"}'::jsonb,
      bound_functions jsonb NOT NULL DEFAULT '[]'::jsonb,
      config_digest text NOT NULL,
      status text NOT NULL CHECK (status IN ('active', 'deprecated', 'disabled')) DEFAULT 'active',
      created_by text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      updated_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, name, version)
    );
    CREATE INDEX IF NOT EXISTS compute_endpoints_lookup
      ON ${s}.compute_endpoints (owner, ontology, kind, status);

    CREATE TABLE IF NOT EXISTS ${s}.compute_invocations (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      endpoint_id uuid NOT NULL REFERENCES ${s}.compute_endpoints(id) ON DELETE CASCADE,
      endpoint_rid text NOT NULL,
      function_name text,
      external_job_id text,
      status text NOT NULL CHECK (status IN ('pending', 'queued', 'running', 'succeeded', 'failed', 'unknown')),
      classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
      input_digest text NOT NULL,
      output_digest text,
      output_schema jsonb,
      endpoint_config_digest text,
      idempotency_key text,
      request_payload jsonb,
      duration_ms integer NOT NULL DEFAULT 0,
      result jsonb,
      error text,
      actor text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      reconciled_at timestamptz,
      completed_at timestamptz
    );
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS output_schema jsonb;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS endpoint_config_digest text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS idempotency_key text;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS request_payload jsonb;
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS reconciled_at timestamptz;

    DO $ci_status$
    DECLARE
      rec record;
      has_valid boolean := false;
    BEGIN
      FOR rec IN
        SELECT c.conname, pg_get_constraintdef(c.oid) AS def
        FROM pg_constraint c
        WHERE c.conrelid = to_regclass('${s}.compute_invocations')
          AND c.contype = 'c'
          AND pg_get_constraintdef(c.oid) LIKE '%status%'
      LOOP
        IF rec.def LIKE '%pending%' AND rec.def LIKE '%unknown%' THEN
          has_valid := true;
        ELSE
          EXECUTE format('ALTER TABLE ${s}.compute_invocations DROP CONSTRAINT IF EXISTS %I', rec.conname);
        END IF;
      END LOOP;
      IF NOT has_valid THEN
        ALTER TABLE ${s}.compute_invocations
          ADD CONSTRAINT compute_invocations_status_check
          CHECK (status IN ('pending', 'queued', 'running', 'succeeded', 'failed', 'unknown')) NOT VALID;
        ALTER TABLE ${s}.compute_invocations
          VALIDATE CONSTRAINT compute_invocations_status_check;
      END IF;
    END $ci_status$;

    CREATE INDEX IF NOT EXISTS compute_invocations_lookup
      ON ${s}.compute_invocations (owner, ontology, endpoint_id, created_at DESC);
    CREATE UNIQUE INDEX IF NOT EXISTS compute_invocations_idempotency_key_idx
      ON ${s}.compute_invocations (owner, ontology, endpoint_id, idempotency_key)
      WHERE idempotency_key IS NOT NULL;

    CREATE TABLE IF NOT EXISTS ${s}.compute_callback_receipts (
      id uuid PRIMARY KEY,
      owner text NOT NULL,
      ontology text NOT NULL,
      invocation_id uuid NOT NULL REFERENCES ${s}.compute_invocations(id) ON DELETE CASCADE,
      callback_key text NOT NULL,
      payload_digest text NOT NULL,
      status text NOT NULL CHECK (status IN ('succeeded', 'failed')),
      received_at timestamptz NOT NULL DEFAULT now(),
      UNIQUE (owner, ontology, invocation_id, callback_key)
    );
  `);
}

function mapEndpointRow(row: Record<string, unknown>): ComputeEndpointRecord {
  const id = String(row.id);
  return {
    id,
    rid: foundryComputeEndpointRid(id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    name: String(row.name),
    version: String(row.version),
    kind: row.kind as ComputeEndpointKind,
    executionMode: row.execution_mode as ComputeExecutionMode,
    endpointUrl: String(row.endpoint_url),
    secretRef: row.secret_ref ? String(row.secret_ref) : null,
    authHeader: String(row.auth_header),
    authPrefix: String(row.auth_prefix),
    timeoutMs: Number(row.timeout_ms),
    maxResponseBytes: Number(row.max_response_bytes),
    classification: row.classification as Classification,
    inputSchema: (row.input_schema as Record<string, unknown>) ?? { type: 'object' },
    outputSchema: (row.output_schema as Record<string, unknown>) ?? { type: 'object' },
    boundFunctions: Array.isArray(row.bound_functions) ? row.bound_functions.map(String) : [],
    configDigest: String(row.config_digest),
    status: row.status as ComputeEndpointStatus,
    createdBy: String(row.created_by),
    createdAt: new Date(String(row.created_at)).toISOString(),
    updatedAt: new Date(String(row.updated_at)).toISOString(),
  };
}

function mapInvocationRow(row: Record<string, unknown>): ComputeInvocationRecord {
  return {
    id: String(row.id),
    owner: String(row.owner),
    ontology: String(row.ontology),
    endpointId: String(row.endpoint_id),
    endpointRid: String(row.endpoint_rid),
    functionName: row.function_name ? String(row.function_name) : null,
    externalJobId: row.external_job_id ? String(row.external_job_id) : null,
    status: row.status as ComputeInvocationStatus,
    classification: (row.classification as Classification) ?? internalClassification,
    inputDigest: String(row.input_digest),
    outputDigest: row.output_digest ? String(row.output_digest) : null,
    endpointConfigDigest: row.endpoint_config_digest ? String(row.endpoint_config_digest) : null,
    idempotencyKey: row.idempotency_key ? String(row.idempotency_key) : null,
    durationMs: Number(row.duration_ms),
    result: row.result ?? null,
    error: row.error ? String(row.error) : null,
    actor: String(row.actor),
    createdAt: new Date(String(row.created_at)).toISOString(),
    completedAt: row.completed_at ? new Date(String(row.completed_at)).toISOString() : null,
  };
}

class ComputeTransportError extends Error {
  constructor(
    message: string,
    readonly requestSent: boolean,
    readonly definitiveFailure: boolean,
    options?: ErrorOptions,
  ) {
    super(message, options);
    this.name = 'ComputeTransportError';
  }
}

async function pinnedHttpPostJson(
  url: URL,
  headers: Record<string, string>,
  bodyBytes: Buffer,
  options: {
    timeoutMs: number;
    maxBytes: number;
    allowLocalHttp: boolean;
    dnsLookup: DataConnectionDnsLookup;
  },
): Promise<{ statusCode: number; body: Buffer; requestSent: boolean }> {
  const cleanHost = url.hostname.replace(/^\[|\]$/g, '');
  const transport = url.protocol === 'https:' ? https : http;
  const customLookup: LookupFunction = (hostname, lookupOpts, cb) => {
    const opts = typeof lookupOpts === 'number' ? { family: lookupOpts } : lookupOpts;
    resolveValidatedAddresses(hostname, options.allowLocalHttp, options.dnsLookup).then(records => {
      const filtered = opts.family && opts.family !== 0
        ? records.filter(r => r.family === opts.family)
        : records;
      if (!filtered.length) {
        cb(new InvalidInput('Compute endpoint host did not resolve to a compatible IP address') as NodeJS.ErrnoException, '', 4);
        return;
      }
      if (opts.all) {
        (cb as (err: NodeJS.ErrnoException | null, addresses: LookupAddress[]) => void)(null, filtered);
      } else {
        cb(null, filtered[0]!.address, filtered[0]!.family);
      }
    }, err => {
      cb(err as NodeJS.ErrnoException, '', 4);
    });
  };

  return new Promise((resolvePromise, rejectPromise) => {
    let settled = false;
    let requestSent = false;
    const finish = (err?: unknown, result?: { statusCode: number; body: Buffer; requestSent: boolean }) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      if (err !== undefined) rejectPromise(err);
      else resolvePromise(result!);
    };

    const req = transport.request(
      {
        protocol: url.protocol,
        hostname: cleanHost,
        port: url.port ? Number(url.port) : undefined,
        path: `${url.pathname}${url.search}`,
        method: 'POST',
        headers: {
          ...headers,
          'content-type': 'application/json',
          'content-length': String(bodyBytes.byteLength),
          accept: 'application/json',
        },
        agent: false,
        lookup: customLookup,
        ...(url.protocol === 'https:'
          ? {
            rejectUnauthorized: true,
            ...(isIP(cleanHost) ? {} : { servername: cleanHost }),
          }
          : {}),
      },
      res => {
        requestSent = true;
        const statusCode = res.statusCode ?? 0;
        if (statusCode >= 300 && statusCode < 400) {
          res.destroy();
          req.destroy();
          finish(new ComputeTransportError(`Compute endpoint returned redirect (${statusCode}); redirects are forbidden`, true, true));
          return;
        }
        const chunks: Buffer[] = [];
        let total = 0;
        res.on('data', (chunk: Buffer) => {
          if (settled) return;
          total += chunk.byteLength;
          if (total > options.maxBytes) {
            res.destroy();
            req.destroy();
            finish(
              new ComputeTransportError(
                `Compute endpoint response exceeded maxResponseBytes (${options.maxBytes})`,
                true,
                true,
              ),
            );
            return;
          }
          chunks.push(chunk);
        });
        res.on('aborted', () => {
          finish(new ComputeTransportError('Compute endpoint response stream aborted before completion', true, false));
        });
        res.on('end', () => {
          if (!res.complete) {
            finish(new ComputeTransportError('Compute endpoint closed connection before completing response', true, false));
            return;
          }
          finish(undefined, { statusCode, body: Buffer.concat(chunks), requestSent: true });
        });
        res.on('error', err => {
          finish(new ComputeTransportError(err.message, true, false, { cause: err }));
        });
      },
    );

    req.on('socket', socket => {
      if (url.protocol === 'https:') {
        const tlsSocket = socket as TLSSocket;
        if (tlsSocket.authorized || (!tlsSocket.connecting && tlsSocket.encrypted)) {
          requestSent = true;
        } else {
          socket.once('secureConnect', () => {
            requestSent = true;
          });
        }
      } else if (!socket.connecting) {
        requestSent = true;
      } else {
        socket.once('connect', () => {
          requestSent = true;
        });
      }
      if ((socket.bytesWritten ?? 0) > 0) {
        requestSent = true;
      }
    });

    const timer = setTimeout(() => {
      const msg = `Compute endpoint timed out after ${options.timeoutMs}ms`;
      const err = new ComputeTransportError(msg, requestSent, !requestSent);
      finish(err);
      req.destroy(err);
    }, options.timeoutMs);
    timer.unref();

    req.on('error', err => {
      if (err instanceof ComputeTransportError) {
        finish(err);
        return;
      }
      const sent = requestSent || ((req.socket?.bytesWritten ?? 0) > 0);
      finish(new ComputeTransportError(err.message, sent, !sent, { cause: err }));
    });
    req.write(bodyBytes);
    req.end();
  });
}

export class ComputeRegistry {
  private readonly secrets?: DataConnectionSecretResolver;
  private readonly allowLocalHttp: boolean;
  private readonly dnsLookup: DataConnectionDnsLookup;

  constructor(private readonly db: Database, options: ComputeRegistryOptions = {}) {
    this.secrets = options.secrets;
    this.allowLocalHttp = options.allowLocalHttp ?? false;
    this.dnsLookup = options.dnsLookup ?? defaultDnsLookup;
  }

  async register(access: Access, model: PublishedOntology, raw: unknown, client?: Sql): Promise<ComputeEndpointRecord> {
    const input = registerComputeEndpointSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const effectiveClassification = combineClassification(
      model.document.classification ?? internalClassification,
      input.classification,
    );
    access.requireDataClassification(effectiveClassification);

    if (FORBIDDEN_HEADERS.has(input.authHeader.toLowerCase())) {
      throw new InvalidInput(`Header "${input.authHeader}" cannot be configured as authHeader`);
    }

    assertValidSchemaDefinition(input.inputSchema, '$.inputSchema');
    assertValidSchemaDefinition(input.outputSchema, '$.outputSchema');

    const parsedUrl = validateHttpJsonUrlBase(input.endpointUrl, this.allowLocalHttp);
    if (!this.allowLocalHttp) {
      await resolveValidatedAddresses(parsedUrl.hostname, this.allowLocalHttp, this.dnsLookup);
    }

    const appliedFunctionNames = await listAppliedFunctionNames(this.db, model.document.id, client);
    const knownFunctions = new Set([
      ...model.resolvedDocument.functionTypes.map(fn => fn.apiName),
      ...appliedFunctionNames,
    ]);
    const boundFunctions = [...new Set(input.boundFunctions)].sort();
    for (const fn of boundFunctions) {
      if (!knownFunctions.has(fn)) {
        throw new InvalidInput(`Bound function "${fn}" does not exist in Ontology "${model.document.id}"`);
      }
    }

    const configDigest = digest({
      ontology: model.document.id,
      name: input.name,
      version: input.version,
      kind: input.kind,
      executionMode: input.executionMode,
      endpointUrl: input.endpointUrl,
      secretRef: input.secretRef ?? null,
      authHeader: input.authHeader,
      authPrefix: input.authPrefix,
      timeoutMs: input.timeoutMs,
      maxResponseBytes: input.maxResponseBytes,
      classification: effectiveClassification,
      inputSchema: input.inputSchema,
      outputSchema: input.outputSchema,
      boundFunctions,
    });

    const id = randomUUID();
    const runUpsert = async (tx: Sql) => {
      const existing = (await this.db.query<{ classification: Classification }>(
        `SELECT classification FROM ${this.db.schema}.compute_endpoints
         WHERE owner=$1 AND ontology=$2 AND name=$3 AND version=$4
         FOR UPDATE`,
        [scopeOwner, model.document.id, input.name, input.version],
        tx,
      )).rows[0];
      if (existing) {
        access.requireDataClassification(existing.classification);
      }

      const { rows: [row] } = await this.db.query(
        `INSERT INTO ${this.db.schema}.compute_endpoints
          (id, owner, ontology, name, version, kind, execution_mode, endpoint_url, secret_ref,
           auth_header, auth_prefix, timeout_ms, max_response_bytes, classification,
           input_schema, output_schema, bound_functions, config_digest, status, created_by)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,'active',$19)
         ON CONFLICT (owner, ontology, name, version) DO UPDATE SET
           kind=excluded.kind,
           execution_mode=excluded.execution_mode,
           endpoint_url=excluded.endpoint_url,
           secret_ref=excluded.secret_ref,
           auth_header=excluded.auth_header,
           auth_prefix=excluded.auth_prefix,
           timeout_ms=excluded.timeout_ms,
           max_response_bytes=excluded.max_response_bytes,
           classification=excluded.classification,
           input_schema=excluded.input_schema,
           output_schema=excluded.output_schema,
           bound_functions=excluded.bound_functions,
           config_digest=excluded.config_digest,
           updated_at=now()
         RETURNING *`,
        [
          id,
          scopeOwner,
          model.document.id,
          input.name,
          input.version,
          input.kind,
          input.executionMode,
          input.endpointUrl,
          input.secretRef ?? null,
          input.authHeader,
          input.authPrefix,
          input.timeoutMs,
          input.maxResponseBytes,
          JSON.stringify(effectiveClassification),
          JSON.stringify(input.inputSchema),
          JSON.stringify(input.outputSchema),
          JSON.stringify(boundFunctions),
          configDigest,
          access.actorOwner,
        ],
        tx,
      );
      return mapEndpointRow(row!);
    };
    return this.db.withOwner(access.actorOwner, () => (client ? runUpsert(client) : this.db.transaction(runUpsert)));
  }

  async list(
    access: Access,
    model: PublishedOntology,
    raw: unknown = {},
    client?: Sql,
  ): Promise<ComputeEndpointRecord[]> {
    const input = listComputeEndpointsSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);

    const params: unknown[] = [scopeOwner, model.document.id];
    let sql = `SELECT * FROM ${this.db.schema}.compute_endpoints WHERE owner=$1 AND ontology=$2`;
    if (input.kind) {
      params.push(input.kind);
      sql += ` AND kind=$${params.length}`;
    }
    if (input.status) {
      params.push(input.status);
      sql += ` AND status=$${params.length}`;
    }
    if (input.name) {
      params.push(input.name);
      sql += ` AND name=$${params.length}`;
    }
    sql += ' ORDER BY name, version';

    const { rows } = await this.db.withOwner(access.actorOwner, () => this.db.query(sql, params, client));
    return rows
      .map(mapEndpointRow)
      .filter(ep => {
        try {
          access.requireDataClassification(ep.classification);
          return true;
        } catch {
          return false;
        }
      })
      .slice(0, input.limit);
  }

  async get(access: Access, model: PublishedOntology, endpointId: string, client?: Sql): Promise<ComputeEndpointRecord> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `SELECT * FROM ${this.db.schema}.compute_endpoints WHERE id=$1 AND owner=$2 AND ontology=$3`,
        [endpointId, scopeOwner, model.document.id],
        client,
      ),
    );
    if (!row) throw new NotFound('Compute endpoint not found');
    const ep = mapEndpointRow(row);
    access.requireDataClassification(ep.classification);
    return ep;
  }

  async resolveEndpoint(
    access: Access,
    model: PublishedOntology,
    target: { endpointId?: string; name?: string; version?: string },
    client?: Sql,
  ): Promise<ComputeEndpointRecord> {
    if (target.endpointId) {
      const ep = await this.get(access, model, target.endpointId, client);
      if (target.name && ep.name !== target.name) {
        throw new InvalidInput(`Compute endpoint ${target.endpointId} name "${ep.name}" does not match requested "${target.name}"`);
      }
      if (target.version && ep.version !== target.version) {
        throw new InvalidInput(`Compute endpoint ${target.endpointId} version "${ep.version}" does not match requested "${target.version}"`);
      }
      return ep;
    }
    if (!target.name) {
      throw new InvalidInput('Compute endpoint lookup requires endpointId or name');
    }
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const params: unknown[] = [scopeOwner, model.document.id, target.name];
    let sql = `SELECT * FROM ${this.db.schema}.compute_endpoints WHERE owner=$1 AND ontology=$2 AND name=$3`;
    if (target.version) {
      params.push(target.version);
      sql += ` AND version=$${params.length}`;
    } else {
      sql += ` ORDER BY CASE WHEN status='active' THEN 0 ELSE 1 END, updated_at DESC, version DESC`;
    }
    sql += ' LIMIT 1';
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () => this.db.query(sql, params, client));
    if (!row) {
      throw new NotFound(
        target.version
          ? `Compute endpoint "${target.name}@${target.version}" not found`
          : `Compute endpoint "${target.name}" not found`,
      );
    }
    const ep = mapEndpointRow(row);
    access.requireDataClassification(ep.classification);
    return ep;
  }

  /**
   * Builds a governed `context.compute` bridge scoped to a single Ontology Function invocation,
   * enforcing RLS, classification, `boundFunctions`, secretRef auth, SSRF protection, and audit-trace emission.
   */
  createFunctionComputeBridge(
    access: Access,
    model: PublishedOntology,
    functionName: string,
    audit?: ComputeInvokeAuditOptions,
  ): FunctionComputeBridge {
    const invokeImpl = async (
      arg0: FunctionComputeInvokeRequest | string,
      arg1?: Record<string, unknown>,
      arg2?: { version?: string; idempotencyKey?: string },
    ): Promise<ComputeInvocationRecord> => {
      let request: FunctionComputeInvokeRequest;
      if (typeof arg0 === 'string') {
        const trimmed = arg0.trim();
        if (!trimmed) {
          throw new InvalidInput('Compute endpoint name or ID must be a non-empty string');
        }
        if (!arg1 || typeof arg1 !== 'object' || Array.isArray(arg1)) {
          throw new InvalidInput('Compute endpoint input must be a JSON object');
        }
        request = UUID_RE.test(trimmed)
          ? { endpointId: trimmed, input: arg1, ...(arg2?.version ? { version: arg2.version } : {}), ...(arg2?.idempotencyKey ? { idempotencyKey: arg2.idempotencyKey } : {}) }
          : { name: trimmed, input: arg1, ...(arg2?.version ? { version: arg2.version } : {}), ...(arg2?.idempotencyKey ? { idempotencyKey: arg2.idempotencyKey } : {}) };
      } else if (arg0 && typeof arg0 === 'object' && !Array.isArray(arg0)) {
        request = arg0;
      } else {
        throw new InvalidInput('compute.invoke requires a request object or (endpointName, input)');
      }
      return this.invoke(
        access,
        model,
        {
          ...(request.endpointId ? { endpointId: request.endpointId } : {}),
          ...(request.name ? { name: request.name } : {}),
          ...(request.version ? { version: request.version } : {}),
          functionName,
          input: request.input,
          ...(request.idempotencyKey ? { idempotencyKey: request.idempotencyKey } : {}),
        },
        undefined,
        { ...audit, recordTrace: true },
      );
    };
    return Object.freeze({
      invoke: invokeImpl as FunctionComputeBridge['invoke'],
    });
  }

  async setStatus(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeEndpointRecord> {
    const input = setComputeEndpointStatusSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);
    const runUpdate = async (tx: Sql) => {
      const existing = (await this.db.query<{ classification: Classification }>(
        `SELECT classification FROM ${this.db.schema}.compute_endpoints
         WHERE id=$1 AND owner=$2 AND ontology=$3
         FOR UPDATE`,
        [input.endpointId, scopeOwner, model.document.id],
        tx,
      )).rows[0];
      if (!existing) throw new NotFound('Compute endpoint not found');
      access.requireDataClassification(existing.classification);
      const { rows: [row] } = await this.db.query(
        `UPDATE ${this.db.schema}.compute_endpoints
         SET status=$4, updated_at=now()
         WHERE id=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [input.endpointId, scopeOwner, model.document.id, input.status],
        tx,
      );
      if (!row) throw new NotFound('Compute endpoint not found');
      return mapEndpointRow(row);
    };
    return this.db.withOwner(access.actorOwner, () => (client ? runUpdate(client) : this.db.transaction(runUpdate)));
  }

  async invoke(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
    audit?: ComputeInvokeAuditOptions,
  ): Promise<ComputeInvocationRecord> {
    const input = invokeComputeEndpointSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);

    const ep = await this.resolveEndpoint(
      access,
      model,
      { endpointId: input.endpointId, name: input.name, version: input.version },
      client,
    );
    if (ep.status !== 'active') {
      throw new Conflict(`Compute endpoint "${ep.name}@${ep.version}" is ${ep.status} and cannot be invoked`);
    }

    if (input.functionName) {
      if (!ep.boundFunctions.includes(input.functionName)) {
        throw new Conflict(`Compute endpoint "${ep.name}" is not bound to function "${input.functionName}"`);
      }
      const hasExecGrant = access.allows({
        ontology: model.document.id,
        permission: 'execute_function',
        resource: `${model.document.id}/function/${input.functionName}`,
      });
      if (model.functions.has(input.functionName) || hasExecGrant) {
        access.require(model.document.id, 'execute_function', `${model.document.id}/function/${input.functionName}`);
      } else {
        // Dynamically applied FDE component functions may be executed by authorized editors/admins or explicit grantees.
        access.require(model.document.id, 'edit_definition', model.document.id);
      }
    } else {
      access.require(model.document.id, 'edit_definition', model.document.id);
    }

    // Validate input payload against ep.inputSchema BEFORE persisting intent or calling HTTP!
    validateComputeJsonSchema(ep.inputSchema, input.input, 'input');

    const parsedUrl = validateHttpJsonUrlBase(ep.endpointUrl, this.allowLocalHttp);
    const invocationId = randomUUID();
    const headers: Record<string, string> = {
      'x-mdn-ontology': model.document.id,
      'x-mdn-compute-endpoint-rid': ep.rid,
      'x-mdn-compute-invocation-id': invocationId,
    };
    if (input.idempotencyKey) {
      headers['x-idempotency-key'] = input.idempotencyKey;
    }
    if (ep.secretRef) {
      if (!this.secrets) {
        throw new Conflict(`Compute endpoint "${ep.name}" requires secretRef "${ep.secretRef}" but no secret resolver is configured`);
      }
      const secretVal = await this.secrets.get(ep.secretRef);
      if (!secretVal) {
        throw new Conflict(`Secret "${ep.secretRef}" for compute endpoint "${ep.name}" could not be resolved`);
      }
      headers[ep.authHeader] = `${ep.authPrefix}${secretVal}`;
    }

    const requestPayload = {
      invocationId,
      ontology: model.document.id,
      ontologyRelease: model.release,
      endpointRid: ep.rid,
      functionName: input.functionName ?? null,
      executionMode: ep.executionMode,
      input: input.input,
    };
    const requestBody = Buffer.from(JSON.stringify(requestPayload), 'utf8');
    const inputDigest = digest(input.input);

    // 1. Persist intent BEFORE any outbound HTTP call! If this DB write fails, ZERO HTTP calls occur.
    const persistIntent = async (tx: Sql): Promise<{ replay?: ComputeInvocationRecord }> => {
      if (input.idempotencyKey) {
        const inserted = await this.db.query<Record<string, unknown>>(
          `INSERT INTO ${this.db.schema}.compute_invocations
            (id, owner, ontology, endpoint_id, endpoint_rid, function_name, status,
             classification, input_digest, output_schema, endpoint_config_digest, idempotency_key,
             request_payload, duration_ms, actor)
           VALUES ($1,$2,$3,$4,$5,$6,'pending',$7,$8,$9,$10,$11,$12,0,$13)
           ON CONFLICT (owner, ontology, endpoint_id, idempotency_key) WHERE idempotency_key IS NOT NULL
           DO NOTHING
           RETURNING *`,
          [
            invocationId,
            scopeOwner,
            model.document.id,
            ep.id,
            ep.rid,
            input.functionName ?? null,
            JSON.stringify(ep.classification),
            inputDigest,
            JSON.stringify(ep.outputSchema),
            ep.configDigest,
            input.idempotencyKey,
            JSON.stringify(requestPayload),
            access.actorOwner,
          ],
          tx,
        );
        if (!inserted.rows[0]) {
          const existingRow = (
            await this.db.query<Record<string, unknown>>(
              `SELECT * FROM ${this.db.schema}.compute_invocations
               WHERE owner=$1 AND ontology=$2 AND endpoint_id=$3 AND idempotency_key=$4`,
              [scopeOwner, model.document.id, ep.id, input.idempotencyKey],
              tx,
            )
          ).rows[0];
          if (!existingRow) {
            throw new Conflict('Concurrent idempotency claim could not be resolved');
          }
          const existing = mapInvocationRow(existingRow);
          access.requireDataClassification(existing.classification);
          if (existing.inputDigest !== inputDigest || existing.functionName !== (input.functionName ?? null)) {
            throw new Conflict('Idempotency key already used with different input');
          }
          return { replay: existing };
        }
        return {};
      }

      await this.db.query(
        `INSERT INTO ${this.db.schema}.compute_invocations
          (id, owner, ontology, endpoint_id, endpoint_rid, function_name, status,
           classification, input_digest, output_schema, endpoint_config_digest, idempotency_key,
           request_payload, duration_ms, actor)
         VALUES ($1,$2,$3,$4,$5,$6,'pending',$7,$8,$9,$10,NULL,$11,0,$12)`,
        [
          invocationId,
          scopeOwner,
          model.document.id,
          ep.id,
          ep.rid,
          input.functionName ?? null,
          JSON.stringify(ep.classification),
          inputDigest,
          JSON.stringify(ep.outputSchema),
          ep.configDigest,
          JSON.stringify(requestPayload),
          access.actorOwner,
        ],
        tx,
      );
      return {};
    };

    const intentOutcome = await this.db.withOwner(access.actorOwner, () =>
      client ? persistIntent(client) : this.db.transaction(persistIntent),
    );
    if (intentOutcome.replay) {
      return intentOutcome.replay;
    }

    // 2. Dispatch HTTP call and track whether bytes reached the socket.
    const startedAt = Date.now();
    let status: ComputeInvocationStatus = 'failed';
    let externalJobId: string | null = null;
    let parsedResult: unknown = null;
    let outputDigest: string | null = null;
    let errorMessage: string | null = null;
    let outputSchemaError: InvalidInput | undefined;

    try {
      const resp = await pinnedHttpPostJson(parsedUrl, headers, requestBody, {
        timeoutMs: ep.timeoutMs,
        maxBytes: ep.maxResponseBytes,
        allowLocalHttp: this.allowLocalHttp,
        dnsLookup: this.dnsLookup,
      });
      if (resp.statusCode < 200 || resp.statusCode >= 300) {
        status = 'failed';
        errorMessage = `Compute endpoint responded with HTTP ${resp.statusCode}`;
      } else {
        const text = resp.body.toString('utf8');
        let jsonValue: unknown;
        try {
          jsonValue = text.length > 0 ? JSON.parse(text) : {};
        } catch (parseErr) {
          if (ep.executionMode === 'async_callback') {
            status = 'unknown';
            errorMessage = `Compute endpoint returned invalid JSON on 2xx response: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`;
          } else {
            status = 'failed';
            errorMessage = `Compute endpoint returned invalid JSON: ${parseErr instanceof Error ? parseErr.message : String(parseErr)}`;
          }
          jsonValue = undefined;
        }
        if (jsonValue !== undefined) {
          if (ep.executionMode === 'async_callback') {
            const obj = jsonValue && typeof jsonValue === 'object' ? (jsonValue as Record<string, unknown>) : {};
            externalJobId = typeof obj.jobId === 'string'
              ? obj.jobId
              : (typeof obj.externalJobId === 'string' ? obj.externalJobId : null);
            status = obj.status === 'succeeded' ? 'succeeded' : (obj.status === 'running' ? 'running' : 'queued');
            if (status === 'succeeded') {
              try {
                validateComputeJsonSchema(ep.outputSchema, jsonValue, 'output');
                parsedResult = jsonValue;
                outputDigest = digest(parsedResult);
              } catch (schemaErr) {
                status = 'failed';
                outputSchemaError = schemaErr instanceof InvalidInput
                  ? schemaErr
                  : new InvalidInput(schemaErr instanceof Error ? schemaErr.message : String(schemaErr));
                errorMessage = outputSchemaError.message;
              }
            } else {
              parsedResult = jsonValue;
              outputDigest = digest(parsedResult);
            }
          } else {
            try {
              validateComputeJsonSchema(ep.outputSchema, jsonValue, 'output');
              status = 'succeeded';
              parsedResult = jsonValue;
              outputDigest = digest(parsedResult);
            } catch (schemaErr) {
              status = 'failed';
              outputSchemaError = schemaErr instanceof InvalidInput
                ? schemaErr
                : new InvalidInput(schemaErr instanceof Error ? schemaErr.message : String(schemaErr));
              errorMessage = outputSchemaError.message;
            }
          }
        }
      }
    } catch (err) {
      errorMessage = err instanceof Error ? err.message : String(err);
      if (err instanceof ComputeTransportError && err.requestSent && !err.definitiveFailure) {
        // Post-send timeout or socket drop: remote job may be running; require explicit reconciliation!
        status = 'unknown';
      } else {
        status = 'failed';
      }
    }

    const durationMs = Math.max(0, Date.now() - startedAt);
    const completedAt = status === 'succeeded' || status === 'failed' ? new Date().toISOString() : null;

    // 3. Settle invocation row (preserving any early async_callback terminal completion!).
    const settleInvocation = async (tx: Sql): Promise<ComputeInvocationRecord> => {
      const locked = (
        await this.db.query<Record<string, unknown>>(
          `SELECT * FROM ${this.db.schema}.compute_invocations
           WHERE id=$1 AND owner=$2 AND ontology=$3
           FOR UPDATE`,
          [invocationId, scopeOwner, model.document.id],
          tx,
        )
      ).rows[0];
      if (!locked) {
        throw new NotFound('Compute invocation record disappeared before settlement');
      }
      const currentStatus = String(locked.status) as ComputeInvocationStatus;
      if (currentStatus !== 'pending' || (locked.reconciled_at !== null && locked.reconciled_at !== undefined)) {
        outputSchemaError = undefined;
        const { rows: [backfilled] } = await this.db.query<Record<string, unknown>>(
          `UPDATE ${this.db.schema}.compute_invocations
           SET external_job_id = COALESCE(external_job_id, $4),
               duration_ms = GREATEST(duration_ms, $5)
           WHERE id=$1 AND owner=$2 AND ontology=$3
           RETURNING *`,
          [invocationId, scopeOwner, model.document.id, externalJobId, durationMs],
          tx,
        );
        return mapInvocationRow(backfilled!);
      }

      const { rows: [updated] } = await this.db.query<Record<string, unknown>>(
        `UPDATE ${this.db.schema}.compute_invocations
         SET external_job_id=$4,
             status=$5,
             output_digest=$6,
             duration_ms=$7,
             result=$8,
             error=$9,
             completed_at=$10
         WHERE id=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [
          invocationId,
          scopeOwner,
          model.document.id,
          externalJobId,
          status,
          outputDigest,
          durationMs,
          parsedResult !== null ? JSON.stringify(parsedResult) : null,
          errorMessage,
          completedAt,
        ],
        tx,
      );
      return mapInvocationRow(updated!);
    };

    const settledRecord = await this.db.withOwner(access.actorOwner, () =>
      client ? settleInvocation(client) : this.db.transaction(settleInvocation),
    );
    if (audit?.metrics) {
      const cbKey = `compute:${ep.name}`;
      const prev = audit.metrics.callbacks[cbKey] ?? { count: 0, durationMs: 0 };
      audit.metrics.callbacks[cbKey] = {
        count: prev.count + 1,
        durationMs: prev.durationMs + settledRecord.durationMs,
      };
    }
    if (audit?.recordTrace || audit?.taskId || audit?.scenarioId || audit?.requestId) {
      const scenarioId = audit?.scenarioId ?? model.scenario;
      const taskId = audit?.taskId;
      const requestId = !taskId && !scenarioId ? (audit?.requestId ?? `compute:${settledRecord.id}`) : undefined;
      await appendTrace(
        this.db,
        {
          owner: scopeOwner,
          release: model.release,
          projection: model.projection,
          ...(taskId ? { taskId } : {}),
          ...(scenarioId ? { scenarioId } : {}),
          ...(requestId ? { requestId } : {}),
        },
        {
          kind: 'compute',
          invocationId: settledRecord.id,
          endpointRid: ep.rid,
          endpointName: ep.name,
          endpointKind: ep.kind,
          ...(input.functionName ? { functionName: input.functionName } : {}),
          status: settledRecord.status,
          inputDigest: settledRecord.inputDigest,
          ...(settledRecord.outputDigest ? { outputDigest: settledRecord.outputDigest } : {}),
          durationMs: settledRecord.durationMs,
        },
        client,
        access.dataRequirements(),
      );
    }
    if (outputSchemaError) {
      throw outputSchemaError;
    }
    return settledRecord;
  }

  async getInvocation(
    access: Access,
    model: PublishedOntology,
    invocationId: string,
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const scopeOwner = access.principal.owner;
    access.requireReadScope(scopeOwner);
    access.require(model.document.id, 'view_definition', model.document.id);
    const { rows: [row] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `SELECT * FROM ${this.db.schema}.compute_invocations WHERE id=$1 AND owner=$2 AND ontology=$3`,
        [invocationId, scopeOwner, model.document.id],
        client,
      ),
    );
    if (!row) throw new NotFound('Compute invocation not found');
    const record = mapInvocationRow(row);
    access.requireDataClassification(record.classification);
    return record;
  }

  async completeInvocation(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const input = completeComputeInvocationSchema.parse(raw);
    return this.transitionInvocation(access, model, input, client);
  }

  async reconcileInvocation(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const input = reconcileComputeInvocationSchema.parse(raw);
    return this.transitionInvocation(access, model, input, client);
  }

  private async transitionInvocation(
    access: Access,
    model: PublishedOntology,
    input: {
      invocationId: string;
      status: 'queued' | 'running' | 'succeeded' | 'failed';
      result?: unknown;
      error?: string;
      callbackId?: string;
      externalJobId?: string;
    },
    client?: Sql,
  ): Promise<ComputeInvocationRecord> {
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const runTransition = async (tx: Sql): Promise<ComputeInvocationRecord> => {
      const existingRow = (await this.db.query<Record<string, unknown>>(
        `SELECT * FROM ${this.db.schema}.compute_invocations
         WHERE id=$1 AND owner=$2 AND ontology=$3
         FOR UPDATE`,
        [input.invocationId, scopeOwner, model.document.id],
        tx,
      )).rows[0];
      if (!existingRow) throw new NotFound('Compute invocation not found');
      const existing = mapInvocationRow(existingRow);
      access.requireDataClassification(existing.classification);

      const isTerminalTarget = input.status === 'succeeded' || input.status === 'failed';
      const resultVal = input.status === 'succeeded' ? (input.result ?? {}) : null;
      const outputDigest = resultVal !== null ? digest(resultVal) : null;
      const errorMessage = input.status === 'failed' ? (input.error ?? 'Async compute job failed') : null;
      const payloadDigest = digest({
        status: input.status,
        outputDigest,
        error: errorMessage,
      });

      if (input.callbackId && isTerminalTarget) {
        const receiptRow = (await this.db.query<{ payload_digest: string; status: string }>(
          `SELECT payload_digest, status FROM ${this.db.schema}.compute_callback_receipts
           WHERE owner=$1 AND ontology=$2 AND invocation_id=$3 AND callback_key=$4`,
          [scopeOwner, model.document.id, input.invocationId, input.callbackId],
          tx,
        )).rows[0];
        if (receiptRow) {
          if (receiptRow.payload_digest !== payloadDigest) {
            throw new Conflict(`Callback "${input.callbackId}" was already recorded with a different payload`);
          }
          if (existing.status === 'succeeded' || existing.status === 'failed') {
            return existing;
          }
        }
      }

      if (existing.status === 'succeeded' || existing.status === 'failed') {
        const isIdenticalTerminal =
          isTerminalTarget
          && existing.status === input.status
          && (input.status === 'succeeded'
            ? existing.outputDigest === outputDigest
            : existing.error === errorMessage);
        if (!isIdenticalTerminal) {
          throw new Conflict(`Compute invocation "${existing.id}" is already terminal (${existing.status})`);
        }
        if (input.callbackId) {
          await this.db.query(
            `INSERT INTO ${this.db.schema}.compute_callback_receipts
              (id, owner, ontology, invocation_id, callback_key, payload_digest, status)
             VALUES ($1,$2,$3,$4,$5,$6,$7)
             ON CONFLICT (owner, ontology, invocation_id, callback_key) DO NOTHING`,
            [
              randomUUID(),
              scopeOwner,
              model.document.id,
              input.invocationId,
              input.callbackId,
              payloadDigest,
              input.status,
            ],
            tx,
          );
        }
        return existing;
      }

      if (!isTerminalTarget) {
        const { rows: [reconciled] } = await this.db.query<Record<string, unknown>>(
          `UPDATE ${this.db.schema}.compute_invocations
           SET status=$4,
               external_job_id=COALESCE($5, external_job_id),
               reconciled_at=now(),
               error=NULL
           WHERE id=$1 AND owner=$2 AND ontology=$3
           RETURNING *`,
          [input.invocationId, scopeOwner, model.document.id, input.status, input.externalJobId ?? null],
          tx,
        );
        return mapInvocationRow(reconciled!);
      }

      if (input.status === 'succeeded') {
        let schemaToValidate: unknown = existingRow.output_schema;
        if (schemaToValidate === null || schemaToValidate === undefined) {
          const epRow = (await this.db.query<Record<string, unknown>>(
            `SELECT output_schema FROM ${this.db.schema}.compute_endpoints
             WHERE id=$1 AND owner=$2 AND ontology=$3`,
            [existing.endpointId, scopeOwner, model.document.id],
            tx,
          )).rows[0];
          schemaToValidate = epRow?.output_schema;
        }
        if (schemaToValidate !== null && schemaToValidate !== undefined) {
          validateComputeJsonSchema(schemaToValidate, resultVal, 'output');
        }
      }

      if (input.callbackId) {
        await this.db.query(
          `INSERT INTO ${this.db.schema}.compute_callback_receipts
            (id, owner, ontology, invocation_id, callback_key, payload_digest, status)
           VALUES ($1,$2,$3,$4,$5,$6,$7)
           ON CONFLICT (owner, ontology, invocation_id, callback_key) DO NOTHING`,
          [
            randomUUID(),
            scopeOwner,
            model.document.id,
            input.invocationId,
            input.callbackId,
            payloadDigest,
            input.status,
          ],
          tx,
        );
      }

      const completedAt = new Date().toISOString();
      const totalDurationMs = Math.max(existing.durationMs, Date.now() - Date.parse(existing.createdAt));

      const { rows: [updated] } = await this.db.query(
        `UPDATE ${this.db.schema}.compute_invocations
         SET status=$4,
             result=$5,
             output_digest=$6,
             error=$7,
             duration_ms=$8,
             completed_at=$9,
             external_job_id=COALESCE($10, external_job_id)
         WHERE id=$1 AND owner=$2 AND ontology=$3
         RETURNING *`,
        [
          input.invocationId,
          scopeOwner,
          model.document.id,
          input.status,
          resultVal !== null ? JSON.stringify(resultVal) : null,
          outputDigest,
          errorMessage,
          totalDurationMs,
          completedAt,
          input.externalJobId ?? null,
        ],
        tx,
      );
      return mapInvocationRow(updated!);
    };
    return this.db.withOwner(access.actorOwner, () => (client ? runTransition(client) : this.db.transaction(runTransition)));
  }
}
