import { randomUUID } from 'node:crypto';
import type { LookupAddress } from 'node:dns';
import http from 'node:http';
import https from 'node:https';
import { isIP, type LookupFunction } from 'node:net';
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
import {
  type DataConnectionDnsLookup,
  type DataConnectionSecretResolver,
  defaultDnsLookup,
  resolveValidatedAddresses,
  validateHttpJsonUrlBase,
} from './data-connections.js';
import type { Database, Sql } from './database.js';
import type { PublishedOntology } from './metadata.js';

/**
 * Governed External Compute & Model Endpoint Registry.
 *
 * Registers external ML models (e.g., FWA scoring), route/schedule optimizers, LLM inference endpoints,
 * GPU compute jobs, and external vector services as first-class Foundry resources (`compute-endpoint` RIDs)
 * with strict RLS isolation, data classification enforcement, Vault secretRef auth, DNS-pinned SSRF
 * protection (zero redirects), invocation audit receipts, and ResourceCatalog / Impact Analysis linkage.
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

export const invokeComputeEndpointSchema = z.strictObject({
  endpointId: z.uuid(),
  functionName: z.string().min(1).max(120).optional(),
  input: z.record(z.string(), z.unknown()),
  idempotencyKey: z.string().min(1).max(128).optional(),
});

export const getComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
});

export const completeComputeInvocationSchema = z.strictObject({
  invocationId: z.uuid(),
  status: z.enum(['succeeded', 'failed']),
  result: z.unknown().optional(),
  error: z.string().min(1).max(2000).optional(),
}).refine(
  v => (v.status === 'failed' ? Boolean(v.error) : v.error === undefined),
  { message: 'Failed completions require an error message; succeeded completions must not include error' },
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
  status: 'succeeded' | 'failed' | 'queued' | 'running';
  classification: Classification;
  inputDigest: string;
  outputDigest: string | null;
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
      status text NOT NULL CHECK (status IN ('succeeded', 'failed', 'queued', 'running')),
      classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb,
      input_digest text NOT NULL,
      output_digest text,
      duration_ms integer NOT NULL DEFAULT 0,
      result jsonb,
      error text,
      actor text NOT NULL,
      created_at timestamptz NOT NULL DEFAULT now(),
      completed_at timestamptz
    );
    ALTER TABLE ${s}.compute_invocations
      ADD COLUMN IF NOT EXISTS classification jsonb NOT NULL DEFAULT '{"sensitivity":"INTERNAL","compartments":[]}'::jsonb;
    CREATE INDEX IF NOT EXISTS compute_invocations_lookup
      ON ${s}.compute_invocations (owner, ontology, endpoint_id, created_at DESC);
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
    status: row.status as ComputeInvocationRecord['status'],
    classification: (row.classification as Classification) ?? internalClassification,
    inputDigest: String(row.input_digest),
    outputDigest: row.output_digest ? String(row.output_digest) : null,
    durationMs: Number(row.duration_ms),
    result: row.result ?? null,
    error: row.error ? String(row.error) : null,
    actor: String(row.actor),
    createdAt: new Date(String(row.created_at)).toISOString(),
    completedAt: row.completed_at ? new Date(String(row.completed_at)).toISOString() : null,
  };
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
): Promise<{ statusCode: number; body: Buffer }> {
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
    const finish = (err?: unknown, result?: { statusCode: number; body: Buffer }) => {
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
        const statusCode = res.statusCode ?? 0;
        if (statusCode >= 300 && statusCode < 400) {
          res.destroy();
          req.destroy();
          finish(new Conflict(`Compute endpoint returned redirect (${statusCode}); redirects are forbidden`));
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
            finish(new Conflict(`Compute endpoint response exceeded maxResponseBytes (${options.maxBytes})`));
            return;
          }
          chunks.push(chunk);
        });
        res.on('aborted', () => {
          finish(new Conflict('Compute endpoint response stream aborted before completion'));
        });
        res.on('end', () => {
          if (!res.complete) {
            finish(new Conflict('Compute endpoint closed connection before completing response'));
            return;
          }
          finish(undefined, { statusCode, body: Buffer.concat(chunks) });
        });
        res.on('error', err => finish(err));
      },
    );

    const timer = setTimeout(() => {
      req.destroy(new Conflict(`Compute endpoint timed out after ${options.timeoutMs}ms`));
    }, options.timeoutMs);
    timer.unref();

    req.on('error', err => finish(err));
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

    const parsedUrl = validateHttpJsonUrlBase(input.endpointUrl, this.allowLocalHttp);
    if (!this.allowLocalHttp) {
      await resolveValidatedAddresses(parsedUrl.hostname, this.allowLocalHttp, this.dnsLookup);
    }

    const knownFunctions = new Set(model.resolvedDocument.functionTypes.map(fn => fn.apiName));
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
  ): Promise<ComputeInvocationRecord> {
    const input = invokeComputeEndpointSchema.parse(raw);
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);

    const ep = await this.get(access, model, input.endpointId, client);
    if (ep.status !== 'active') {
      throw new Conflict(`Compute endpoint "${ep.name}@${ep.version}" is ${ep.status} and cannot be invoked`);
    }

    if (input.functionName) {
      if (!ep.boundFunctions.includes(input.functionName)) {
        throw new Conflict(`Compute endpoint "${ep.name}" is not bound to function "${input.functionName}"`);
      }
      access.require(model.document.id, 'execute_function', `${model.document.id}/function/${input.functionName}`);
    } else {
      access.require(model.document.id, 'edit_definition', model.document.id);
    }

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

    const requestBody = Buffer.from(
      JSON.stringify({
        invocationId,
        ontology: model.document.id,
        ontologyRelease: model.release,
        endpointRid: ep.rid,
        functionName: input.functionName ?? null,
        executionMode: ep.executionMode,
        input: input.input,
      }),
      'utf8',
    );
    const inputDigest = digest(input.input);
    const parsedUrl = validateHttpJsonUrlBase(ep.endpointUrl, this.allowLocalHttp);
    const startedAt = Date.now();

    let status: ComputeInvocationRecord['status'] = 'failed';
    let externalJobId: string | null = null;
    let parsedResult: unknown = null;
    let outputDigest: string | null = null;
    let errorMessage: string | null = null;

    try {
      const resp = await pinnedHttpPostJson(parsedUrl, headers, requestBody, {
        timeoutMs: ep.timeoutMs,
        maxBytes: ep.maxResponseBytes,
        allowLocalHttp: this.allowLocalHttp,
        dnsLookup: this.dnsLookup,
      });
      if (resp.statusCode < 200 || resp.statusCode >= 300) {
        errorMessage = `Compute endpoint responded with HTTP ${resp.statusCode}`;
      } else {
        const text = resp.body.toString('utf8');
        parsedResult = text.length > 0 ? JSON.parse(text) : {};
        outputDigest = digest(parsedResult);
        if (ep.executionMode === 'async_callback') {
          const obj = parsedResult && typeof parsedResult === 'object' ? (parsedResult as Record<string, unknown>) : {};
          externalJobId = typeof obj.jobId === 'string'
            ? obj.jobId
            : (typeof obj.externalJobId === 'string' ? obj.externalJobId : null);
          status = obj.status === 'succeeded' ? 'succeeded' : (obj.status === 'running' ? 'running' : 'queued');
        } else {
          status = 'succeeded';
        }
      }
    } catch (err) {
      errorMessage = err instanceof Error ? err.message : String(err);
    }

    const durationMs = Math.max(0, Date.now() - startedAt);
    const completedAt = status === 'succeeded' || status === 'failed' ? new Date().toISOString() : null;

    const { rows: [invRow] } = await this.db.withOwner(access.actorOwner, () =>
      this.db.query(
        `INSERT INTO ${this.db.schema}.compute_invocations
          (id, owner, ontology, endpoint_id, endpoint_rid, function_name, external_job_id,
           status, classification, input_digest, output_digest, duration_ms, result, error, actor, completed_at)
         VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)
         RETURNING *`,
        [
          invocationId,
          scopeOwner,
          model.document.id,
          ep.id,
          ep.rid,
          input.functionName ?? null,
          externalJobId,
          status,
          JSON.stringify(ep.classification),
          inputDigest,
          outputDigest,
          durationMs,
          parsedResult !== null ? JSON.stringify(parsedResult) : null,
          errorMessage,
          access.actorOwner,
          completedAt,
        ],
        client,
      ),
    );
    return mapInvocationRow(invRow!);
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
    const scopeOwner = access.principal.owner;
    access.requireWriteScope(scopeOwner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const runComplete = async (tx: Sql) => {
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
      if (existing.status !== 'queued' && existing.status !== 'running') {
        throw new Conflict(`Compute invocation "${existing.id}" is already terminal (${existing.status})`);
      }

      const resultVal = input.status === 'succeeded' ? (input.result ?? {}) : null;
      const outputDigest = resultVal !== null ? digest(resultVal) : null;
      const errorMessage = input.status === 'failed' ? (input.error ?? 'Async compute job failed') : null;
      const completedAt = new Date().toISOString();
      const totalDurationMs = Math.max(existing.durationMs, Date.now() - Date.parse(existing.createdAt));

      const { rows: [updated] } = await this.db.query(
        `UPDATE ${this.db.schema}.compute_invocations
         SET status=$4, result=$5, output_digest=$6, error=$7, duration_ms=$8, completed_at=$9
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
        ],
        tx,
      );
      return mapInvocationRow(updated!);
    };
    return this.db.withOwner(access.actorOwner, () => (client ? runComplete(client) : this.db.transaction(runComplete)));
  }
}
