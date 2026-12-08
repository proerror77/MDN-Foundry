import { createHash, timingSafeEqual } from 'node:crypto';
import http from 'node:http';
import express, { type Request, type Response } from 'express';
import { z } from 'zod';
import { foundryEnv } from '../../packages/core/env-compat.js';
import type { Principal } from '../../packages/core/identity.js';

export type GovernedOntologyServiceOperation =
  | 'workbench_access'
  | 'get_branch'
  | 'review_branch'
  | 'merge_branch'
  | 'register_pipeline';

export interface OntologyServiceInvocationResult {
  status: number;
  data: unknown;
}

export interface WorkbenchAiFdeProxyOptions {
  /** Override upstream MDN-Agents base URL (defaults to FOUNDRY_AIFDE_URL / MDN_FOUNDRY_AIFDE_URL). */
  baseUrl?: string;
  /** Override operator bearer token (defaults to FOUNDRY_AIFDE_TOKEN / MDN_FOUNDRY_AIFDE_TOKEN). */
  token?: string;
  /** Override distinct reviewer bearer token (defaults to FOUNDRY_AIFDE_REVIEWER_TOKEN / MDN_FOUNDRY_AIFDE_REVIEWER_TOKEN). */
  reviewerToken?: string;
  /** Default MCP Server ID injected when drafting proposals (FOUNDRY_AIFDE_DEFAULT_MCP_SERVER_ID). */
  defaultMcpServerId?: string;
  /** Default Project ID injected when drafting proposals (FOUNDRY_AIFDE_PROJECT_ID). */
  defaultProjectId?: string;
  /** Default Agent ID injected when creating chat sessions (FOUNDRY_AIFDE_DEFAULT_AGENT_ID). */
  defaultAgentId?: string;
  /** Custom environment map for deterministic testing. */
  env?: Record<string, string | undefined>;
  /** Upstream request timeout in milliseconds (default 15000). */
  timeoutMs?: number;
  /** Health probe timeout in milliseconds (default 4000). */
  statusTimeoutMs?: number;
  /** Optional internal Foundry ontology service invoker override (defaults to loopback HTTP on the current listener). */
  invokeOntologyService?: (
    req: Request,
    operation: GovernedOntologyServiceOperation,
    body: Record<string, unknown>,
  ) => Promise<OntologyServiceInvocationResult>;
}

export interface ResolvedAiFdeConfig {
  configured: boolean;
  baseUrl?: URL;
  basePathPrefix: string;
  configError?: string;
  operatorToken?: string;
  reviewerToken?: string;
  defaultMcpServerId?: string;
  defaultProjectId?: string;
  defaultAgentId?: string;
  timeoutMs: number;
  statusTimeoutMs: number;
}

export type AiFdeModeId =
  | 'data_integration'
  | 'ontology_editing'
  | 'governance_triage'
  | 'exploration';

export interface AiFdeModeDefinition {
  id: AiFdeModeId;
  label: string;
  enLabel: string;
  scopePill: string;
  description: string;
  isolation: 'draft_dry_run_only' | 'isolated_branch_only' | 'read_only';
  readOnly: boolean;
  allowedTools: readonly string[];
  blockedTools: readonly string[];
}

export const AIFDE_MODES: readonly AiFdeModeDefinition[] = [
  {
    id: 'data_integration',
    label: '数据集成',
    enLabel: 'Data Integration',
    scopePill: '隔离草稿 · 仅干跑',
    description: '围绕暂存 CSV/JSON 样本生成 Pipeline Builder DAG 草案，自动执行干跑校验与隔离行自修，再一键载入画布或提交四眼提案。',
    isolation: 'draft_dry_run_only',
    readOnly: false,
    allowedTools: ['preview_pipeline', 'list_pipelines', 'list_data_connections', 'list_input_snapshots'],
    blockedTools: ['register_pipeline', 'run_pipeline', 'merge_branch'],
  },
  {
    id: 'ontology_editing',
    label: '本体建模',
    enLabel: 'Ontology Editing',
    scopePill: '隔离分支 · 不直写主干',
    description: '根据自然语言意图起草本体 Schema 补丁，仅在隔离 Branch 上创建、校验与自修，绝不直写主干 main，校验通过后提交四眼提案。',
    isolation: 'isolated_branch_only',
    readOnly: false,
    allowedTools: ['raw_definition', 'create_branch', 'update_branch', 'prepare_branch', 'get_branch', 'proposal_diff', 'analyze_change_impact'],
    blockedTools: ['merge_branch', 'register_pipeline', 'run_pipeline'],
  },
  {
    id: 'governance_triage',
    label: '治理排查',
    enLabel: 'Governance Triage',
    scopePill: '只读分析 · 根因定位',
    description: '只读排查 Machinery 流程 SLA 违规、数据管道隔离行根因与下游依赖影响分析，定位问题并生成可审计治理提案。',
    isolation: 'read_only',
    readOnly: true,
    allowedTools: [
      'analyze_change_impact',
      'list_pipelines',
      'list_pipeline_builds',
      'list_quarantined_rows',
      'list_data_connections',
      'machinery_processes',
      'machinery_analysis',
    ],
    blockedTools: ['merge_branch', 'register_pipeline', 'run_pipeline'],
  },
  {
    id: 'exploration',
    label: '只读探索',
    enLabel: 'Exploration',
    scopePill: '只读探索 · 问答/SQL',
    description: '只读问答、本体对象与关系结构解读，并支持生成只读 Ontology SQL 草案且一键载入 SQL Studio。',
    isolation: 'read_only',
    readOnly: true,
    allowedTools: ['analyze_change_impact', 'raw_definition', 'list_pipelines'],
    blockedTools: ['merge_branch', 'register_pipeline', 'run_pipeline'],
  },
] as const;

export const AIFDE_MODE_ALLOWLIST = new Set<string>(AIFDE_MODES.map((m) => m.id));

const SAFE_RESOURCE_ID = /^[A-Za-z0-9_-]{1,128}$/;
const SHA256_HEX_RE = /^[0-9a-f]{64}$/i;
const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const SAFE_ONTOLOGY_NAME_RE = /^[A-Za-z][A-Za-z0-9]{0,79}$/;
const ALLOWED_PROPOSAL_ACTIONS = new Set(['approve', 'reject', 'continue', 'cancel']);
const ALLOWED_STATUS_FILTERS = new Set([
  'draft',
  'awaiting_human_approval',
  'approved',
  'rejected',
  'continued',
  'applied',
  'completed',
  'cancelled',
  'blocked',
  'gate_blocked',
  'failed',
  'execution_failed',
]);
const LOCAL_CAPABILITIES = [
  'local_impact_analysis',
  'local_pipeline_preview',
  'local_upload_staging',
  'local_context_assist',
  'multi_mode_builder',
  'autonomous_pipeline_loop',
  'autonomous_branch_loop',
] as const;
const GOVERNED_CAPABILITIES = [
  ...LOCAL_CAPABILITIES,
  'fde_proposals',
  'four_eyes_approval',
  'governed_sessions',
  'structured_diff_review',
  'governed_apply',
] as const;

const FORBIDDEN_OVERRIDE_KEYS = new Set([
  'upstreamUrl',
  'upstream_url',
  'targetUrl',
  'target_url',
  'aifdeUrl',
  'aifde_url',
  'baseUrl',
  'base_url',
]);

const MAX_CREATOR_TRACKING = 1000;

function trimOptional(value: string | undefined): string | undefined {
  const trimmed = value?.trim();
  return trimmed ? trimmed : undefined;
}

export function isLoopbackHostname(hostname: string): boolean {
  const lower = hostname.toLowerCase();
  return lower === '127.0.0.1' || lower === 'localhost' || lower === '::1' || lower === '[::1]';
}

function isForbiddenMetadataHost(hostname: string): boolean {
  const lower = hostname.toLowerCase().replace(/^\[|\]$/g, '');
  if (lower === '0.0.0.0' || lower === '::') return true;
  if (lower.startsWith('169.254.')) return true;
  if (lower.startsWith('fe80:') || lower.startsWith('fc') || lower.startsWith('fd')) return true;
  if (lower === 'metadata.google.internal' || lower === 'metadata') return true;
  return false;
}

/**
 * Fail-closed validation of the configured AI FDE upstream base URL.
 * Only permits explicit http/https origins from server configuration (loopback or explicit non-metadata origin)
 * and rejects credentials, query strings, fragments, and link-local/metadata addresses.
 */
export function parseConfiguredAiFdeUrl(raw: string | undefined): { url?: URL; error?: string } {
  const trimmed = trimOptional(raw);
  if (!trimmed) return {};
  let parsed: URL;
  try {
    parsed = new URL(trimmed);
  } catch {
    return { error: 'FOUNDRY_AIFDE_URL is not a valid URL' };
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    return { error: 'FOUNDRY_AIFDE_URL must use http: or https:' };
  }
  if (parsed.username || parsed.password) {
    return { error: 'FOUNDRY_AIFDE_URL must not contain embedded credentials' };
  }
  if (parsed.search || parsed.hash) {
    return { error: 'FOUNDRY_AIFDE_URL must not contain query parameters or fragments' };
  }
  if (isForbiddenMetadataHost(parsed.hostname)) {
    return { error: 'FOUNDRY_AIFDE_URL points to a blocked metadata or unspecified host' };
  }
  return { url: parsed };
}

export function resolveAiFdeConfig(options?: WorkbenchAiFdeProxyOptions): ResolvedAiFdeConfig {
  const env = options?.env ?? process.env;
  const rawUrl = options?.baseUrl !== undefined ? options.baseUrl : foundryEnv('AIFDE_URL', env);
  const { url, error } = parseConfiguredAiFdeUrl(rawUrl);
  const operatorToken = trimOptional(
    options?.token !== undefined ? options.token : foundryEnv('AIFDE_TOKEN', env),
  );
  const reviewerToken = trimOptional(
    options?.reviewerToken !== undefined ? options.reviewerToken : foundryEnv('AIFDE_REVIEWER_TOKEN', env),
  );
  const defaultMcpServerId = trimOptional(
    options?.defaultMcpServerId !== undefined
      ? options.defaultMcpServerId
      : foundryEnv('AIFDE_DEFAULT_MCP_SERVER_ID', env),
  );
  const defaultProjectId = trimOptional(
    options?.defaultProjectId !== undefined
      ? options.defaultProjectId
      : foundryEnv('AIFDE_PROJECT_ID', env),
  );
  const defaultAgentId = trimOptional(
    options?.defaultAgentId !== undefined
      ? options.defaultAgentId
      : foundryEnv('AIFDE_DEFAULT_AGENT_ID', env),
  );
  const basePathPrefix = url ? url.pathname.replace(/\/+$/, '') : '';
  return {
    configured: Boolean(url),
    baseUrl: url,
    basePathPrefix,
    ...(error ? { configError: error } : {}),
    operatorToken,
    reviewerToken,
    defaultMcpServerId,
    defaultProjectId,
    defaultAgentId,
    timeoutMs: Math.max(1000, Math.min(60_000, options?.timeoutMs ?? 15_000)),
    statusTimeoutMs: Math.max(500, Math.min(15_000, options?.statusTimeoutMs ?? 4_000)),
  };
}

export function isWorkbenchAiFdeConfigured(options?: WorkbenchAiFdeProxyOptions): boolean {
  return resolveAiFdeConfig(options).configured;
}

function normalizeBearerHeader(raw: string | undefined): string | undefined {
  const trimmed = trimOptional(raw);
  if (!trimmed) return undefined;
  if (/[\r\n]/.test(trimmed)) return undefined;
  if (/^Bearer\s+\S+$/i.test(trimmed)) {
    return 'Bearer ' + trimmed.replace(/^Bearer\s+/i, '').trim();
  }
  if (/\s/.test(trimmed)) return undefined;
  return 'Bearer ' + trimmed;
}

function extractBearerToken(headerValue: string | undefined): string | undefined {
  const normalized = normalizeBearerHeader(headerValue);
  if (!normalized) return undefined;
  return normalized.slice('Bearer '.length);
}

function constantTimeEqualStrings(a: string | undefined, b: string | undefined): boolean {
  if (!a || !b) return false;
  const bufA = Buffer.from(a);
  const bufB = Buffer.from(b);
  if (bufA.length !== bufB.length) return false;
  return timingSafeEqual(bufA, bufB);
}

/**
 * Deterministic canonical JSON serialization with lexicographically sorted object keys
 * (matching MDN-Agents canonical artifact digest serialization).
 */
export function canonicalizeArtifactJson(value: unknown): string {
  const normalize = (item: unknown): unknown => {
    if (Array.isArray(item)) return item.map(normalize);
    if (item && typeof item === 'object') {
      const record = item as Record<string, unknown>;
      const sorted: Record<string, unknown> = {};
      for (const key of Object.keys(record).sort()) {
        const val = record[key];
        if (val !== undefined) {
          sorted[key] = normalize(val);
        }
      }
      return sorted;
    }
    return item;
  };
  return JSON.stringify(normalize(value));
}

/**
 * Compute the lowercase 64-hex SHA-256 canonical digest of a proposal artifact.
 */
export function computeCanonicalArtifactDigest(artifact: unknown): string {
  return createHash('sha256').update(canonicalizeArtifactJson(artifact), 'utf8').digest('hex');
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return Boolean(value) && typeof value === 'object' && !Array.isArray(value);
}

function extractOptionalSha256(value: unknown): string | undefined {
  if (typeof value !== 'string') return undefined;
  const trimmed = value.trim().toLowerCase();
  return SHA256_HEX_RE.test(trimmed) ? trimmed : undefined;
}

const MAX_LOCAL_SERVICE_RESPONSE_BYTES = 4 * 1024 * 1024;

function invokeLocalFoundryOntologyService(
  req: Request,
  operation: GovernedOntologyServiceOperation,
  body: Record<string, unknown>,
  timeoutMs: number,
): Promise<OntologyServiceInvocationResult> {
  const localPort = req.socket?.localPort;
  if (!localPort || !Number.isInteger(localPort) || localPort <= 0) {
    return Promise.resolve({
      status: 500,
      data: { error: '无法定位本地 Foundry 服务端口。', code: 'local_foundry_unavailable' },
    });
  }
  const rawLocalAddr = req.socket?.localAddress ?? '';
  let connectHost = '127.0.0.1';
  if (rawLocalAddr === '::1') {
    connectHost = '::1';
  } else if (rawLocalAddr.startsWith('::ffff:')) {
    connectHost = rawLocalAddr.slice('::ffff:'.length);
  } else if (rawLocalAddr && rawLocalAddr !== '0.0.0.0' && rawLocalAddr !== '::') {
    connectHost = rawLocalAddr;
  }

  const serialized = JSON.stringify(body ?? {});
  const authHeader = readSingleHeader(req, 'authorization');
  const hostHeader = readSingleHeader(req, 'host') ?? `127.0.0.1:${localPort}`;
  const headers: Record<string, string | number> = {
    Host: hostHeader,
    Accept: 'application/json',
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(serialized, 'utf8'),
  };
  if (authHeader) {
    headers.Authorization = authHeader;
  }

  return new Promise<OntologyServiceInvocationResult>((resolve) => {
    let settled = false;
    const finish = (result: OntologyServiceInvocationResult) => {
      if (settled) return;
      settled = true;
      resolve(result);
    };

    const localReq = http.request(
      {
        host: connectHost,
        port: localPort,
        path: `/ontology/services/${operation}`,
        method: 'POST',
        headers,
        timeout: timeoutMs,
      },
      (localRes) => {
        const chunks: Buffer[] = [];
        let totalBytes = 0;
        localRes.on('data', (chunk: Buffer | string) => {
          const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
          totalBytes += buf.length;
          if (totalBytes > MAX_LOCAL_SERVICE_RESPONSE_BYTES) {
            localReq.destroy(new Error('Foundry service response exceeded size bound'));
            return;
          }
          chunks.push(buf);
        });
        localRes.on('end', () => {
          const status = localRes.statusCode ?? 500;
          const rawText = Buffer.concat(chunks).toString('utf8');
          if (!rawText) {
            finish({ status, data: {} });
            return;
          }
          try {
            finish({ status, data: JSON.parse(rawText) });
          } catch {
            finish({ status, data: { error: rawText.slice(0, 500) } });
          }
        });
      },
    );

    localReq.on('timeout', () => {
      localReq.destroy();
      finish({ status: 504, data: { error: `Foundry 内部服务 ${operation} 执行超时。` } });
    });
    localReq.on('error', (error) => {
      finish({
        status: 502,
        data: { error: `调用本地 Foundry 服务 ${operation} 失败：${error.message}` },
      });
    });

    localReq.write(serialized);
    localReq.end();
  });
}

function hasPathTraversal(rawPath: string): boolean {
  if (!rawPath) return false;
  const lowered = rawPath.toLowerCase();
  if (
    rawPath.includes('..') ||
    rawPath.includes('\\') ||
    rawPath.includes('\0') ||
    lowered.includes('%2e') ||
    lowered.includes('%2f') ||
    lowered.includes('%5c') ||
    lowered.includes('%00')
  ) {
    return true;
  }
  return false;
}

function assertValidResourceId(raw: unknown): string | null {
  if (typeof raw !== 'string') return null;
  if (!SAFE_RESOURCE_ID.test(raw)) return null;
  if (hasPathTraversal(raw)) return null;
  return raw;
}

function buildSafeUpstreamUrl(
  config: ResolvedAiFdeConfig,
  apiPath: string,
  searchParams?: URLSearchParams,
): URL {
  if (!config.baseUrl) {
    throw new Error('AI FDE upstream is not configured');
  }
  if (!apiPath.startsWith('/') || hasPathTraversal(apiPath)) {
    throw new Error('Invalid upstream API path');
  }
  const combinedPath = `${config.basePathPrefix}${apiPath}`;
  const target = new URL(combinedPath, config.baseUrl.origin);
  if (searchParams) {
    for (const [k, v] of searchParams.entries()) {
      target.searchParams.set(k, v);
    }
  }
  // Fail-closed SSRF invariant: origin and path prefix must never escape configured upstream.
  if (target.origin !== config.baseUrl.origin) {
    throw new Error('Upstream origin mismatch');
  }
  if (!target.pathname.startsWith(config.basePathPrefix + '/')) {
    throw new Error('Upstream path prefix escape rejected');
  }
  return target;
}

function hasForbiddenUrlOverride(req: Request): boolean {
  for (const key of Object.keys(req.query ?? {})) {
    if (FORBIDDEN_OVERRIDE_KEYS.has(key)) return true;
  }
  if (req.body && typeof req.body === 'object' && !Array.isArray(req.body)) {
    for (const key of Object.keys(req.body as Record<string, unknown>)) {
      if (FORBIDDEN_OVERRIDE_KEYS.has(key)) return true;
    }
  }
  if (
    req.headers['x-aifde-url'] !== undefined ||
    req.headers['x-upstream-url'] !== undefined ||
    req.headers['x-target-url'] !== undefined
  ) {
    return true;
  }
  return false;
}

function readSingleHeader(req: Request, name: string): string | undefined {
  const val = req.headers[name.toLowerCase()];
  if (Array.isArray(val)) return val[0];
  return typeof val === 'string' ? val : undefined;
}

const jsonObjectSchema = z.record(z.string(), z.unknown());

const aifdeModeSchema = z.enum([
  'data_integration',
  'ontology_editing',
  'governance_triage',
  'exploration',
]);

const createSessionBodySchema = z
  .object({
    agent_id: z.string().min(1).max(128).optional(),
    environment_id: z.string().min(1).max(128).optional(),
    title: z.string().min(1).max(200).optional(),
    message: z.string().max(64_000).optional(),
    mode: aifdeModeSchema.optional(),
  })
  .passthrough();

const addMessageBodySchema = z
  .object({
    message: z.string().min(1).max(64_000),
    mode: aifdeModeSchema.optional(),
  })
  .passthrough();

const createProposalBodySchema = z
  .object({
    mode: aifdeModeSchema.optional(),
    artifact: jsonObjectSchema.optional(),
    diff_summary: jsonObjectSchema.optional(),
    verification_receipt: jsonObjectSchema.optional(),
  })
  .passthrough();

const applyProposalBodySchema = z.strictObject({
  expectedArtifactDigest: z
    .string()
    .regex(SHA256_HEX_RE, 'expectedArtifactDigest 必须是 64 位 SHA-256 十六进制字符串。'),
  expectedBaseReleaseDigest: z
    .string()
    .regex(SHA256_HEX_RE, 'expectedBaseReleaseDigest 必须是 64 位 SHA-256 十六进制字符串。')
    .optional(),
  note: z.string().max(1000).optional(),
});

export function mountWorkbenchAiFdeProxy(
  app: express.Express,
  principal: (req: Request) => Principal,
  options?: WorkbenchAiFdeProxyOptions,
) {
  const router = express.Router();
  const proposalCreators = new Map<string, string>();
  const appliedProposalReceipts = new Map<string, Record<string, unknown>>();
  const inFlightApplies = new Set<string>();

  const recordProposalCreator = (proposalId: string, owner: string) => {
    if (proposalCreators.size >= MAX_CREATOR_TRACKING) {
      const oldest = proposalCreators.keys().next().value;
      if (oldest !== undefined) proposalCreators.delete(oldest);
    }
    proposalCreators.set(proposalId, owner);
  };

  const recordLocalAppliedReceipt = (proposalId: string, receipt: Record<string, unknown>) => {
    if (appliedProposalReceipts.size >= MAX_CREATOR_TRACKING) {
      const oldest = appliedProposalReceipts.keys().next().value;
      if (oldest !== undefined) appliedProposalReceipts.delete(oldest);
    }
    appliedProposalReceipts.set(proposalId, receipt);
  };

  const callFoundryService = (
    req: Request,
    operation: GovernedOntologyServiceOperation,
    body: Record<string, unknown>,
    timeoutMs: number,
  ): Promise<OntologyServiceInvocationResult> => {
    if (options?.invokeOntologyService) {
      return options.invokeOntologyService(req, operation, body);
    }
    return invokeLocalFoundryOntologyService(req, operation, body, timeoutMs);
  };

  const getConfig = () => resolveAiFdeConfig(options);

  router.use((req, res, next) => {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    const rawPathOnly = (req.originalUrl ?? req.url).split('?')[0] ?? '';
    if (hasPathTraversal(rawPathOnly)) {
      res.status(400).json({ error: 'Invalid AI FDE request path' });
      return;
    }
    if (hasForbiddenUrlOverride(req)) {
      res.status(400).json({ error: 'Arbitrary upstream URL overrides are forbidden' });
      return;
    }
    next();
  });

  const resolveOperatorAuthHeader = (req: Request, config: ResolvedAiFdeConfig): string | undefined => {
    if (config.operatorToken) {
      return normalizeBearerHeader(config.operatorToken);
    }
    return normalizeBearerHeader(readSingleHeader(req, 'authorization'));
  };

  const resolveReviewerAuthForAction = (
    req: Request,
    config: ResolvedAiFdeConfig,
    proposalId: string,
    action: string,
    actor: Principal,
  ): { ok: true; authHeader?: string; reviewerMode: 'explicit_header' | 'configured_reviewer' | 'caller_bearer' | 'operator' } | { ok: false; status: number; error: string; code: string } => {
    const explicitReviewerRaw = readSingleHeader(req, 'x-reviewer-authorization');
    const operatorAuth = resolveOperatorAuthHeader(req, config);
    const operatorToken = extractBearerToken(operatorAuth);
    const callerToken = extractBearerToken(readSingleHeader(req, 'authorization'));

    // Non-review actions (continue / cancel) use operator auth unless caller explicitly supplies reviewer auth
    if (action === 'continue' || action === 'cancel') {
      if (explicitReviewerRaw !== undefined) {
        const normalized = normalizeBearerHeader(explicitReviewerRaw);
        if (!normalized) {
          return {
            ok: false,
            status: 400,
            error: 'X-Reviewer-Authorization 格式无效。',
            code: 'invalid_reviewer_authorization',
          };
        }
        return { ok: true, authHeader: normalized, reviewerMode: 'explicit_header' };
      }
      return { ok: true, authHeader: operatorAuth, reviewerMode: 'operator' };
    }

    // Strict four-eyes separation for approve / reject:
    if (explicitReviewerRaw !== undefined) {
      const reviewerAuth = normalizeBearerHeader(explicitReviewerRaw);
      const reviewerToken = extractBearerToken(reviewerAuth);
      if (!reviewerAuth || !reviewerToken) {
        return {
          ok: false,
          status: 400,
          error: 'X-Reviewer-Authorization 必须是有效的 Bearer 凭证。',
          code: 'invalid_reviewer_authorization',
        };
      }
      if (
        constantTimeEqualStrings(reviewerToken, operatorToken) ||
        constantTimeEqualStrings(reviewerToken, callerToken)
      ) {
        return {
          ok: false,
          status: 403,
          error: '四眼原则禁止使用与操作人相同的凭证进行审批，请提供独立审阅人凭证。',
          code: 'four_eyes_same_credential',
        };
      }
      return { ok: true, authHeader: reviewerAuth, reviewerMode: 'explicit_header' };
    }

    // No explicit X-Reviewer-Authorization header:
    // If a shared operator service token is configured, NEVER silently approve/reject using the operator token!
    if (config.operatorToken) {
      const configuredReviewerAuth = normalizeBearerHeader(config.reviewerToken);
      const configuredReviewerToken = extractBearerToken(configuredReviewerAuth);
      const creatorOwner = proposalCreators.get(proposalId);
      const distinctKnownActor = Boolean(creatorOwner && creatorOwner !== actor.owner);
      const reviewerTokenIsDistinct =
        Boolean(configuredReviewerToken) && !constantTimeEqualStrings(configuredReviewerToken, operatorToken);
      if (distinctKnownActor && reviewerTokenIsDistinct && configuredReviewerAuth) {
        return { ok: true, authHeader: configuredReviewerAuth, reviewerMode: 'configured_reviewer' };
      }
      return {
        ok: false,
        status: 403,
        error: '四眼原则要求独立审阅人凭证（X-Reviewer-Authorization），禁止以操作人身份静默自审。',
        code: 'four_eyes_reviewer_required',
      };
    }

    // Per-user bearer forwarding mode (no shared FOUNDRY_AIFDE_TOKEN):
    // Block obvious same-owner self-approval early if we recorded this proposal's creator,
    // and otherwise forward the caller's own Bearer token so MDN-Agents enforces subject-level four-eyes.
    const creatorOwner = proposalCreators.get(proposalId);
    if (creatorOwner && creatorOwner === actor.owner && action === 'approve') {
      return {
        ok: false,
        status: 403,
        error: '四眼原则禁止提案发起人自审，请由独立审阅人提供凭证审批。',
        code: 'four_eyes_self_approval_blocked',
      };
    }
    return { ok: true, authHeader: operatorAuth, reviewerMode: 'caller_bearer' };
  };

  const forwardUpstream = async (
    req: Request,
    res: Response,
    config: ResolvedAiFdeConfig,
    opts: {
      method: 'GET' | 'POST';
      apiPath: string;
      searchParams?: URLSearchParams;
      body?: unknown;
      authHeader?: string;
      actor: Principal;
      onSuccessJson?: (data: unknown) => void;
    },
  ) => {
    if (!config.configured || !config.baseUrl) {
      res.status(503).json({
        error: config.configError ?? 'AI FDE 桥接未配置（未设置 FOUNDRY_AIFDE_URL）。',
        configured: false,
      });
      return;
    }
    let upstreamUrl: URL;
    try {
      upstreamUrl = buildSafeUpstreamUrl(config, opts.apiPath, opts.searchParams);
    } catch (error) {
      res.status(400).json({ error: (error as Error).message });
      return;
    }

    const headers: Record<string, string> = {
      Accept: 'application/json',
      'X-Foundry-Actor': opts.actor.owner,
    };
    if (opts.authHeader) {
      headers.Authorization = opts.authHeader;
    }
    let serializedBody: string | undefined;
    if (opts.method === 'POST') {
      headers['Content-Type'] = 'application/json';
      serializedBody = JSON.stringify(opts.body ?? {});
    }

    try {
      const upstream = await fetch(upstreamUrl, {
        method: opts.method,
        headers,
        body: serializedBody,
        redirect: 'error',
        signal: AbortSignal.timeout(config.timeoutMs),
      });
      const contentType = upstream.headers.get('content-type') ?? '';
      const rawText = await upstream.text();
      if (contentType.includes('application/json')) {
        let parsed: unknown;
        try {
          parsed = rawText ? JSON.parse(rawText) : {};
        } catch {
          res.status(502).json({ error: '上游 AI FDE 服务返回了无效 JSON 响应。' });
          return;
        }
        if (upstream.ok) {
          opts.onSuccessJson?.(parsed);
        }
        res.status(upstream.status).json(parsed);
        return;
      }
      if (upstream.ok) {
        res.status(upstream.status).json({ ok: true, body: rawText });
      } else {
        res.status(upstream.status).json({
          error: rawText.slice(0, 500) || `上游 AI FDE 服务返回 HTTP ${upstream.status}`,
        });
      }
    } catch (error) {
      const isTimeout = error instanceof Error && (error.name === 'TimeoutError' || error.name === 'AbortError');
      res.status(isTimeout ? 504 : 502).json({
        error: isTimeout ? 'AI FDE 上游服务响应超时，请稍后重试。' : '无法连接到已配置的 AI FDE 上游服务。',
      });
    }
  };

  router.get('/status', async (req, res) => {
    const config = getConfig();
    if (!config.configured || !config.baseUrl) {
      res.json({
        configured: false,
        healthy: false,
        mode: 'local_foundry_only',
        ...(config.configError ? { configError: config.configError } : {}),
        capabilities: [...LOCAL_CAPABILITIES],
        defaults: {
          mcpServerId: config.defaultMcpServerId ?? null,
          projectId: config.defaultProjectId ?? null,
          agentId: config.defaultAgentId ?? null,
        },
      });
      return;
    }

    let healthy = false;
    let providersCount: number | undefined;
    try {
      const probe = async (path: string) =>
        fetch(buildSafeUpstreamUrl(config, path), {
          method: 'GET',
          headers: { Accept: 'application/json' },
          redirect: 'error',
          signal: AbortSignal.timeout(config.statusTimeoutMs),
        });
      let healthRes = await probe('/healthz');
      if (healthRes.status === 404) {
        healthRes = await probe('/health');
      }
      healthy = healthRes.ok;
      if (healthy) {
        const authHeader = resolveOperatorAuthHeader(req, config);
        try {
          const provRes = await fetch(buildSafeUpstreamUrl(config, '/api/providers'), {
            method: 'GET',
            headers: {
              Accept: 'application/json',
              ...(authHeader ? { Authorization: authHeader } : {}),
            },
            redirect: 'error',
            signal: AbortSignal.timeout(config.statusTimeoutMs),
          });
          if (provRes.ok) {
            const payload = (await provRes.json()) as unknown;
            if (Array.isArray(payload)) {
              providersCount = payload.length;
            } else if (payload && typeof payload === 'object' && Array.isArray((payload as { items?: unknown }).items)) {
              providersCount = (payload as { items: unknown[] }).items.length;
            }
          }
        } catch {
          // Providers count is best-effort metadata; health check already succeeded.
        }
      }
    } catch {
      healthy = false;
    }

    res.json({
      configured: true,
      healthy,
      mode: healthy ? 'mdn_agents_governed' : 'mdn_agents_unreachable',
      ...(providersCount !== undefined ? { providersCount } : {}),
      reviewerTokenConfigured: Boolean(
        config.reviewerToken && !constantTimeEqualStrings(config.reviewerToken, config.operatorToken),
      ),
      capabilities: healthy ? [...GOVERNED_CAPABILITIES] : [...LOCAL_CAPABILITIES],
      defaults: {
        mcpServerId: config.defaultMcpServerId ?? null,
        projectId: config.defaultProjectId ?? null,
        agentId: config.defaultAgentId ?? null,
      },
    });
  });

  router.get('/modes', async (req, res) => {
    const config = getConfig();
    if (!config.configured || !config.baseUrl) {
      res.json({
        modes: [...AIFDE_MODES],
        source: 'foundry_builtin',
      });
      return;
    }

    let upstreamUrl: URL;
    try {
      upstreamUrl = buildSafeUpstreamUrl(config, '/api/fde/modes');
    } catch (error) {
      res.status(400).json({ error: (error as Error).message });
      return;
    }

    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    try {
      const upstream = await fetch(upstreamUrl, {
        method: 'GET',
        headers: {
          Accept: 'application/json',
          'X-Foundry-Actor': actor.owner,
          ...(authHeader ? { Authorization: authHeader } : {}),
        },
        redirect: 'error',
        signal: AbortSignal.timeout(config.statusTimeoutMs),
      });
      if (upstream.status === 404 || upstream.status === 501) {
        res.json({
          modes: [...AIFDE_MODES],
          source: 'foundry_fallback',
        });
        return;
      }
      const contentType = upstream.headers.get('content-type') ?? '';
      const rawText = await upstream.text();
      if (upstream.ok && contentType.includes('application/json')) {
        try {
          const parsed = rawText ? (JSON.parse(rawText) as unknown) : {};
          if (Array.isArray(parsed)) {
            res.json({ modes: parsed, source: 'mdn_agents' });
            return;
          }
          if (parsed && typeof parsed === 'object') {
            res.json({ ...(parsed as Record<string, unknown>), source: 'mdn_agents' });
            return;
          }
        } catch {
          // Fall back cleanly if upstream returned malformed JSON on /api/fde/modes
        }
      }
      if (!upstream.ok) {
        res.json({
          modes: [...AIFDE_MODES],
          source: 'foundry_fallback',
        });
        return;
      }
      res.json({
        modes: [...AIFDE_MODES],
        source: 'foundry_fallback',
      });
    } catch {
      res.json({
        modes: [...AIFDE_MODES],
        source: 'foundry_fallback',
      });
    }
  });

  router.get('/proposals', async (req, res) => {
    const config = getConfig();
    const search = new URLSearchParams();
    if (typeof req.query.status === 'string' && req.query.status.trim()) {
      const status = req.query.status.trim();
      if (!ALLOWED_STATUS_FILTERS.has(status)) {
        res.status(400).json({ error: '无效的提案状态过滤参数。' });
        return;
      }
      search.set('status', status);
    }
    if (typeof req.query.team_id === 'string' && req.query.team_id.trim()) {
      const teamId = assertValidResourceId(req.query.team_id.trim());
      if (!teamId) {
        res.status(400).json({ error: '无效的 team_id 参数。' });
        return;
      }
      search.set('team_id', teamId);
    }
    if (typeof req.query.mcp_server_id === 'string' && req.query.mcp_server_id.trim()) {
      const serverId = assertValidResourceId(req.query.mcp_server_id.trim());
      if (!serverId) {
        res.status(400).json({ error: '无效的 mcp_server_id 参数。' });
        return;
      }
      search.set('mcp_server_id', serverId);
    }
    const reviewerHeader = readSingleHeader(req, 'x-reviewer-authorization');
    const authHeader = reviewerHeader !== undefined
      ? normalizeBearerHeader(reviewerHeader)
      : resolveOperatorAuthHeader(req, config);
    if (reviewerHeader !== undefined && !authHeader) {
      res.status(400).json({ error: 'X-Reviewer-Authorization 格式无效。' });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: '/api/fde/proposals',
      searchParams: search,
      authHeader,
      actor: principal(req),
    });
  });

  router.get('/proposals/:id', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的提案 ID。' });
      return;
    }
    const reviewerHeader = readSingleHeader(req, 'x-reviewer-authorization');
    const authHeader = reviewerHeader !== undefined
      ? normalizeBearerHeader(reviewerHeader)
      : resolveOperatorAuthHeader(req, config);
    if (reviewerHeader !== undefined && !authHeader) {
      res.status(400).json({ error: 'X-Reviewer-Authorization 格式无效。' });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: `/api/fde/proposals/${id}`,
      authHeader,
      actor: principal(req),
    });
  });

  router.post('/proposals', async (req, res) => {
    const config = getConfig();
    const parsed = createProposalBodySchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({ error: '提案请求体无效（需为 JSON 对象，且 mode/artifact/diff_summary/verification_receipt 格式需符合规范）。' });
      return;
    }
    const payload: Record<string, unknown> = { ...parsed.data };
    if (!payload.mcp_server_id && config.defaultMcpServerId) {
      payload.mcp_server_id = config.defaultMcpServerId;
    }
    if (!payload.project_id && config.defaultProjectId) {
      payload.project_id = config.defaultProjectId;
    }
    const actor = principal(req);
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: '/api/fde/proposals',
      body: payload,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor,
      onSuccessJson: (data) => {
        if (data && typeof data === 'object') {
          const obj = data as Record<string, unknown>;
          const createdId = typeof obj.id === 'string' ? obj.id : typeof obj.proposal_id === 'string' ? obj.proposal_id : undefined;
          if (createdId) {
            recordProposalCreator(createdId, actor.owner);
          }
        }
      },
    });
  });

  const fetchUpstreamJson = async (
    config: ResolvedAiFdeConfig,
    opts: {
      method: 'GET' | 'POST';
      apiPath: string;
      body?: unknown;
      authHeader?: string;
      actor: Principal;
    },
  ): Promise<
    | { ok: true; status: number; data: unknown }
    | { ok: false; status: number; error: string; code: string; data?: unknown }
  > => {
    if (!config.configured || !config.baseUrl) {
      return {
        ok: false,
        status: 503,
        error: config.configError ?? 'AI FDE 桥接未配置（未设置 FOUNDRY_AIFDE_URL）。',
        code: 'aifde_not_configured',
      };
    }
    let upstreamUrl: URL;
    try {
      upstreamUrl = buildSafeUpstreamUrl(config, opts.apiPath);
    } catch (error) {
      return { ok: false, status: 400, error: (error as Error).message, code: 'invalid_upstream_path' };
    }
    const headers: Record<string, string> = {
      Accept: 'application/json',
      'X-Foundry-Actor': opts.actor.owner,
    };
    if (opts.authHeader) {
      headers.Authorization = opts.authHeader;
    }
    let serializedBody: string | undefined;
    if (opts.method === 'POST') {
      headers['Content-Type'] = 'application/json';
      serializedBody = JSON.stringify(opts.body ?? {});
    }
    try {
      const upstream = await fetch(upstreamUrl, {
        method: opts.method,
        headers,
        body: serializedBody,
        redirect: 'error',
        signal: AbortSignal.timeout(config.timeoutMs),
      });
      const contentType = upstream.headers.get('content-type') ?? '';
      const rawText = await upstream.text();
      let parsed: unknown;
      if (contentType.includes('application/json') || rawText.trim().startsWith('{') || rawText.trim().startsWith('[')) {
        try {
          parsed = rawText ? JSON.parse(rawText) : {};
        } catch {
          return {
            ok: false,
            status: 502,
            error: '上游 AI FDE 服务返回了无效 JSON 响应。',
            code: 'upstream_invalid_json',
          };
        }
      } else {
        parsed = rawText ? { body: rawText } : {};
      }
      if (!upstream.ok) {
        const msg =
          isPlainObject(parsed) && typeof parsed.error === 'string'
            ? parsed.error
            : `上游 AI FDE 服务返回 HTTP ${upstream.status}`;
        return {
          ok: false,
          status: upstream.status,
          error: msg,
          code: upstream.status === 404 ? 'proposal_not_found' : 'upstream_error',
          data: parsed,
        };
      }
      return { ok: true, status: upstream.status, data: parsed };
    } catch (error) {
      const isTimeout = error instanceof Error && (error.name === 'TimeoutError' || error.name === 'AbortError');
      return {
        ok: false,
        status: isTimeout ? 504 : 502,
        error: isTimeout ? 'AI FDE 上游服务响应超时，请稍后重试。' : '无法连接到已配置的 AI FDE 上游服务。',
        code: isTimeout ? 'upstream_timeout' : 'upstream_unreachable',
      };
    }
  };

  const recordApplyReceiptUpstream = async (
    config: ResolvedAiFdeConfig,
    proposalId: string,
    receiptPayload: Record<string, unknown>,
    authHeader: string | undefined,
    actor: Principal,
  ): Promise<{ recorded: boolean; endpoint: 'apply-receipt' | 'continue' | null }> => {
    const primary = await fetchUpstreamJson(config, {
      method: 'POST',
      apiPath: `/api/fde/proposals/${proposalId}/apply-receipt`,
      body: receiptPayload,
      authHeader,
      actor,
    });
    if (primary.ok) {
      return { recorded: true, endpoint: 'apply-receipt' };
    }
    if (primary.status === 404 || primary.status === 405 || primary.status === 501) {
      const fallback = await fetchUpstreamJson(config, {
        method: 'POST',
        apiPath: `/api/fde/proposals/${proposalId}/continue`,
        body: {
          note:
            typeof receiptPayload.note === 'string' && receiptPayload.note.trim()
              ? receiptPayload.note.trim()
              : `Governed apply ${String(receiptPayload.outcome ?? 'applied')} (digest ${String(receiptPayload.artifact_digest ?? '').slice(0, 12)})`,
          apply_receipt: receiptPayload,
        },
        authHeader,
        actor,
      });
      if (fallback.ok) {
        return { recorded: true, endpoint: 'continue' };
      }
    }
    return { recorded: false, endpoint: null };
  };

  router.post('/proposals/:id/apply', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的提案 ID。', code: 'invalid_proposal_id' });
      return;
    }
    if (!config.configured || !config.baseUrl) {
      res.status(503).json({
        error: config.configError ?? 'AI FDE 桥接未配置（未设置 FOUNDRY_AIFDE_URL）。',
        code: 'aifde_not_configured',
        configured: false,
      });
      return;
    }

    const parsed = applyProposalBodySchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        error: '受控落地请求参数无效（需要合法的 64 位 SHA-256 expectedArtifactDigest）。',
        code: 'invalid_apply_request',
        issues: parsed.error.issues.map((i) => i.message),
      });
      return;
    }

    if (inFlightApplies.has(id)) {
      res.status(409).json({
        error: '该提案正在执行受控落地，请勿重复并发提交。',
        code: 'proposal_apply_in_progress',
      });
      return;
    }

    const actor = principal(req);
    const operatorAuth = resolveOperatorAuthHeader(req, config);
    const expectedArtifactDigest = parsed.data.expectedArtifactDigest.toLowerCase();
    const expectedBaseReleaseDigest = parsed.data.expectedBaseReleaseDigest?.toLowerCase();

    inFlightApplies.add(id);
    try {
      // Pre-Flight 1: Fetch authoritative proposal from upstream MDN-Agents (fail-closed on unreachable/404).
      const upstreamFetch = await fetchUpstreamJson(config, {
        method: 'GET',
        apiPath: `/api/fde/proposals/${id}`,
        authHeader: operatorAuth,
        actor,
      });
      if (!upstreamFetch.ok) {
        const failStatus =
          upstreamFetch.status === 404
            ? 404
            : upstreamFetch.status === 401 || upstreamFetch.status === 403 || upstreamFetch.status === 504
              ? upstreamFetch.status
              : 502;
        res.status(failStatus).json({
          error: upstreamFetch.error,
          code: upstreamFetch.code,
        });
        return;
      }
      if (!isPlainObject(upstreamFetch.data)) {
        res.status(502).json({
          error: '上游 AI FDE 返回的提案数据结构无效。',
          code: 'upstream_invalid_proposal',
        });
        return;
      }
      const proposal = upstreamFetch.data;

      // Pre-Flight 2: Verify proposal.status === 'approved' and reject replay of already-applied proposals.
      const proposalStatus = typeof proposal.status === 'string' ? proposal.status.trim() : '';
      const existingReceipt = isPlainObject(proposal.apply_receipt) ? proposal.apply_receipt : undefined;
      if (
        proposalStatus === 'applied' ||
        proposalStatus === 'completed' ||
        existingReceipt?.outcome === 'applied' ||
        appliedProposalReceipts.has(id)
      ) {
        res.status(409).json({
          error: '该提案已完成受控落地，禁止重复执行（防重放保护）。',
          code: 'proposal_already_applied',
          status: proposalStatus || 'applied',
        });
        return;
      }
      if (proposalStatus !== 'approved') {
        res.status(409).json({
          error: `提案当前状态为「${proposalStatus || '未知'}」，仅允许对四眼批准（approved）的提案执行受控落地。`,
          code: 'proposal_not_approved',
          status: proposalStatus || 'unknown',
        });
        return;
      }

      // Pre-Flight 3: Verify Four-Eyes Separation Evidence (non-empty reviewer identity distinct from creator).
      const createdBy = trimOptional(
        typeof proposal.created_by === 'string'
          ? proposal.created_by
          : typeof proposal.creator_id === 'string'
            ? proposal.creator_id
            : proposalCreators.get(id),
      );
      const approvedBy = trimOptional(
        typeof proposal.approved_by === 'string'
          ? proposal.approved_by
          : typeof proposal.reviewed_by === 'string'
            ? proposal.reviewed_by
            : typeof proposal.reviewer_id === 'string'
              ? proposal.reviewer_id
              : undefined,
      );
      if (!approvedBy) {
        res.status(403).json({
          error: '提案缺少独立审阅人批准身份记录（approved_by），拒绝执行受控落地。',
          code: 'four_eyes_missing_approver',
        });
        return;
      }
      const trackedCreator = proposalCreators.get(id);
      if (
        (createdBy && constantTimeEqualStrings(createdBy, approvedBy)) ||
        (trackedCreator && constantTimeEqualStrings(trackedCreator, approvedBy))
      ) {
        res.status(403).json({
          error: '四眼原则冲突：批准人（approved_by）与发起人（created_by）相同，拒绝执行受控落地。',
          code: 'four_eyes_violation',
        });
        return;
      }

      // Pre-Flight 4: Anti-TOCTOU Canonical Artifact Digest Check.
      if (!isPlainObject(proposal.artifact)) {
        res.status(409).json({
          error: '提案缺少结构化产物（artifact），无法执行防篡改摘要校验。',
          code: 'artifact_digest_mismatch',
        });
        return;
      }
      const artifact = proposal.artifact;
      const upstreamArtifactDigest = extractOptionalSha256(proposal.artifact_digest);
      const recomputedDigest = computeCanonicalArtifactDigest(artifact);
      if (
        !upstreamArtifactDigest ||
        !constantTimeEqualStrings(expectedArtifactDigest, upstreamArtifactDigest) ||
        !constantTimeEqualStrings(recomputedDigest, expectedArtifactDigest)
      ) {
        res.status(409).json({
          error: '防篡改摘要校验失败（Anti-TOCTOU）：提案产物摘要与预期摘要或本地重算摘要不匹配，已中止落地。',
          code: 'artifact_digest_mismatch',
          expectedArtifactDigest,
          recomputedArtifactDigest: recomputedDigest,
          upstreamArtifactDigest: upstreamArtifactDigest ?? null,
        });
        return;
      }

      // Pre-Flight 5: Anti-TOCTOU Base Release Drift Check against live Foundry ontology release.
      let targetOntology: string | undefined;
      if (typeof artifact.ontology === 'string' && artifact.ontology.trim()) {
        const ont = artifact.ontology.trim();
        if (!SAFE_ONTOLOGY_NAME_RE.test(ont)) {
          res.status(400).json({ error: '产物中的目标本体名称格式无效。', code: 'invalid_ontology_name' });
          return;
        }
        targetOntology = ont;
      }
      let targetOrganization: string | undefined;
      if (typeof artifact.organization === 'string' && artifact.organization.trim()) {
        const org = assertValidResourceId(artifact.organization.trim());
        if (!org) {
          res.status(400).json({ error: '产物中的组织标识格式无效。', code: 'invalid_organization_id' });
          return;
        }
        targetOrganization = org;
      }

      const artifactBaseReleaseRaw =
        artifact.base_release_digest ??
        artifact.base_release ??
        proposal.base_release_digest ??
        proposal.ontology_release;
      const artifactBaseRelease = extractOptionalSha256(artifactBaseReleaseRaw);
      if (
        typeof artifactBaseReleaseRaw === 'string' &&
        artifactBaseReleaseRaw.trim() !== '' &&
        !artifactBaseRelease
      ) {
        res.status(409).json({
          error: '提案产物中的 base_release_digest 格式无效，已拒绝落地。',
          code: 'base_release_drifted',
        });
        return;
      }
      if (
        artifactBaseRelease &&
        expectedBaseReleaseDigest &&
        !constantTimeEqualStrings(artifactBaseRelease, expectedBaseReleaseDigest)
      ) {
        res.status(409).json({
          error: '请求中的预期基线版本与提案产物记录的基线版本不一致。',
          code: 'base_release_drifted',
          expectedBaseReleaseDigest,
          artifactBaseReleaseDigest: artifactBaseRelease,
        });
        return;
      }
      const requiredBaseRelease = artifactBaseRelease ?? expectedBaseReleaseDigest;

      const accessRes = await callFoundryService(
        req,
        'workbench_access',
        { ...(targetOntology ? { _ontology: targetOntology } : {}) },
        config.timeoutMs,
      );
      if (accessRes.status < 200 || accessRes.status >= 300 || !isPlainObject(accessRes.data)) {
        const errMsg =
          isPlainObject(accessRes.data) && typeof accessRes.data.error === 'string'
            ? accessRes.data.error
            : '无法读取当前 Foundry 主干本体发布状态。';
        res.status(accessRes.status >= 400 && accessRes.status < 500 ? accessRes.status : 502).json({
          error: errMsg,
          code: 'foundry_access_check_failed',
        });
        return;
      }
      const liveReleaseDigest = extractOptionalSha256(accessRes.data.release);
      if (!liveReleaseDigest) {
        res.status(502).json({
          error: 'Foundry 未返回有效的主干发布摘要（release）。',
          code: 'foundry_release_unavailable',
        });
        return;
      }
      if (requiredBaseRelease && !constantTimeEqualStrings(requiredBaseRelease, liveReleaseDigest)) {
        res.status(409).json({
          error: '主干本体基线版本已发生漂移（Base Release Drifted），请重新验证并更新提案后再执行落地。',
          code: 'base_release_drifted',
          expectedBaseReleaseDigest: requiredBaseRelease,
          liveBaseReleaseDigest: liveReleaseDigest,
        });
        return;
      }

      // Pre-Flight 6: Strict Artifact Kind Allowlist & Deterministic Governed Foundry Execution.
      const artifactKind = typeof artifact.kind === 'string' ? artifact.kind.trim() : '';
      if (artifactKind !== 'pipeline_draft' && artifactKind !== 'ontology_branch') {
        res.status(400).json({
          error: `不支持的受控落地产物类型「${artifactKind || '未指定'}」，仅允许 pipeline_draft 或 ontology_branch。`,
          code: 'unsupported_apply_artifact_kind',
          artifactKind: artifactKind || null,
        });
        return;
      }

      const appliedAt = new Date().toISOString();

      if (artifactKind === 'pipeline_draft') {
        const specObj = isPlainObject(artifact.spec) ? artifact.spec : artifact;
        const name = typeof specObj.name === 'string' ? specObj.name.trim() : '';
        const version = typeof specObj.version === 'string' ? specObj.version.trim() : '';
        const targetDatasourceRaw = specObj.targetDatasource ?? specObj.target_datasource;
        const targetDatasource = typeof targetDatasourceRaw === 'string' ? targetDatasourceRaw.trim() : '';
        const definition = specObj.definition;
        if (!name || !version || !targetDatasource || !isPlainObject(definition)) {
          res.status(400).json({
            error: '管道草案产物缺少必要字段（name / version / targetDatasource / definition）。',
            code: 'invalid_pipeline_artifact',
          });
          return;
        }

        const registerPayload: Record<string, unknown> = {
          ...(targetOntology ? { _ontology: targetOntology } : {}),
          ...(targetOrganization ? { _organization: targetOrganization } : {}),
          name,
          version,
          targetDatasource,
          definition,
        };
        const regRes = await callFoundryService(req, 'register_pipeline', registerPayload, config.timeoutMs);
        if (regRes.status < 200 || regRes.status >= 300 || !isPlainObject(regRes.data)) {
          const errMsg =
            isPlainObject(regRes.data) && typeof regRes.data.error === 'string'
              ? regRes.data.error
              : `Foundry register_pipeline 执行失败（HTTP ${regRes.status}）。`;
          const failedReceipt = {
            outcome: 'execution_failed' as const,
            artifact_digest: recomputedDigest,
            base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
            applied_by: actor.owner,
            approved_by: approvedBy,
            applied_at: appliedAt,
            ...(parsed.data.note ? { note: parsed.data.note } : {}),
            result: {},
            error: errMsg,
          };
          const rec = await recordApplyReceiptUpstream(config, id, failedReceipt, operatorAuth, actor);
          res.status(regRes.status >= 400 && regRes.status < 600 ? regRes.status : 502).json({
            ok: false,
            proposalId: id,
            outcome: 'execution_failed',
            code: 'foundry_register_pipeline_failed',
            error: errMsg,
            artifactDigest: recomputedDigest,
            receiptRecorded: rec.recorded,
          });
          return;
        }

        const pipelineId = typeof regRes.data.id === 'string' ? regRes.data.id : undefined;
        const regVersion = typeof regRes.data.version === 'string' ? regRes.data.version : version;
        const regName = typeof regRes.data.name === 'string' ? regRes.data.name : name;
        const regTarget = typeof regRes.data.targetDatasource === 'string' ? regRes.data.targetDatasource : targetDatasource;
        const defDigest = typeof regRes.data.definitionDigest === 'string' ? regRes.data.definitionDigest : undefined;

        const resultObj = {
          pipeline_id: pipelineId,
          pipelineId,
          name: regName,
          version: regVersion,
          target_datasource: regTarget,
          ...(defDigest ? { definition_digest: defDigest } : {}),
        };
        const successReceipt = {
          outcome: 'applied' as const,
          artifact_digest: recomputedDigest,
          base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
          applied_by: actor.owner,
          approved_by: approvedBy,
          applied_at: appliedAt,
          ...(parsed.data.note ? { note: parsed.data.note } : {}),
          result: resultObj,
        };
        recordLocalAppliedReceipt(id, successReceipt);
        const rec = await recordApplyReceiptUpstream(config, id, successReceipt, operatorAuth, actor);
        res.status(200).json({
          ok: true,
          proposalId: id,
          outcome: 'applied',
          artifactKind: 'pipeline_draft',
          artifactDigest: recomputedDigest,
          baseReleaseDigest: requiredBaseRelease ?? liveReleaseDigest,
          appliedBy: actor.owner,
          approvedBy,
          appliedAt,
          result: resultObj,
          receipt: successReceipt,
          receiptRecorded: rec.recorded,
          receiptEndpoint: rec.endpoint,
        });
        return;
      }

      // artifactKind === 'ontology_branch'
      const branchIdRaw = artifact.branch_id ?? artifact.branchId;
      const branchId = typeof branchIdRaw === 'string' ? branchIdRaw.trim() : '';
      if (!UUID_RE.test(branchId)) {
        res.status(400).json({
          error: '本体分支产物缺少合法的 UUID 格式 branch_id。',
          code: 'invalid_branch_artifact',
        });
        return;
      }
      const expectedCandidateRaw = artifact.candidate_digest ?? artifact.candidate_release;
      const expectedCandidateDigest = extractOptionalSha256(expectedCandidateRaw);
      if (
        typeof expectedCandidateRaw === 'string' &&
        expectedCandidateRaw.trim() !== '' &&
        !expectedCandidateDigest
      ) {
        res.status(409).json({
          error: '提案产物中的 candidate_digest 格式无效，已拒绝落地。',
          code: 'branch_drifted',
        });
        return;
      }

      const branchRes = await callFoundryService(
        req,
        'get_branch',
        { id: branchId, ...(targetOntology ? { _ontology: targetOntology } : {}) },
        config.timeoutMs,
      );
      if (branchRes.status < 200 || branchRes.status >= 300 || !isPlainObject(branchRes.data)) {
        const errMsg =
          isPlainObject(branchRes.data) && typeof branchRes.data.error === 'string'
            ? branchRes.data.error
            : `无法读取目标本体分支 ${branchId}。`;
        res.status(branchRes.status >= 400 && branchRes.status < 600 ? branchRes.status : 502).json({
          error: errMsg,
          code: branchRes.status === 404 ? 'branch_not_found' : 'foundry_get_branch_failed',
        });
        return;
      }

      const branch = branchRes.data;
      const branchState = typeof branch.state === 'string' ? branch.state : '';
      const branchCandidate = extractOptionalSha256(branch.candidate);
      const branchBaseRelease = extractOptionalSha256(branch.base_release);
      let branchRevision = Number(branch.revision);

      if (branchState === 'merged') {
        res.status(409).json({
          error: '目标本体分支已完成合并，禁止重复执行。',
          code: 'branch_already_merged',
        });
        return;
      }
      if ((branchState !== 'submitted' && branchState !== 'approved') || !branchCandidate || !Number.isInteger(branchRevision) || branchRevision <= 0) {
        res.status(409).json({
          error: `目标本体分支当前状态为「${branchState || '未知'}」，尚未完成 prepare_branch 候选构建。`,
          code: 'branch_not_ready',
          branchState,
        });
        return;
      }
      if (branchBaseRelease && !constantTimeEqualStrings(branchBaseRelease, liveReleaseDigest)) {
        res.status(409).json({
          error: '目标本体分支的基线版本与当前主干发布版本不一致（主干已漂移），请先 rebase 并重新校验。',
          code: 'base_release_drifted',
          branchBaseRelease,
          liveBaseReleaseDigest: liveReleaseDigest,
        });
        return;
      }
      if (expectedCandidateDigest && !constantTimeEqualStrings(expectedCandidateDigest, branchCandidate)) {
        res.status(409).json({
          error: '防篡改校验失败：本体分支当前候选发布摘要已漂移（Branch Drifted），与已批准提案不一致。',
          code: 'branch_drifted',
          expectedCandidateDigest,
          liveCandidateDigest: branchCandidate,
        });
        return;
      }

      // If branch is in 'submitted' state after prepare_branch, transition to 'approved' via review_branch first.
      if (branchState === 'submitted') {
        const reviewRes = await callFoundryService(
          req,
          'review_branch',
          {
            id: branchId,
            revision: branchRevision,
            release: branchCandidate,
            ...(targetOntology ? { _ontology: targetOntology } : {}),
          },
          config.timeoutMs,
        );
        if (reviewRes.status < 200 || reviewRes.status >= 300 || !isPlainObject(reviewRes.data)) {
          const errMsg =
            isPlainObject(reviewRes.data) && typeof reviewRes.data.error === 'string'
              ? reviewRes.data.error
              : `Foundry review_branch 校验失败（HTTP ${reviewRes.status}）。`;
          const failedReceipt = {
            outcome: 'execution_failed' as const,
            artifact_digest: recomputedDigest,
            base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
            applied_by: actor.owner,
            approved_by: approvedBy,
            applied_at: appliedAt,
            ...(parsed.data.note ? { note: parsed.data.note } : {}),
            result: { branch_id: branchId },
            error: errMsg,
          };
          const rec = await recordApplyReceiptUpstream(config, id, failedReceipt, operatorAuth, actor);
          res.status(reviewRes.status >= 400 && reviewRes.status < 600 ? reviewRes.status : 502).json({
            ok: false,
            proposalId: id,
            outcome: 'execution_failed',
            code: 'foundry_review_branch_failed',
            error: errMsg,
            artifactDigest: recomputedDigest,
            receiptRecorded: rec.recorded,
          });
          return;
        }
        const nextRev = Number(reviewRes.data.revision);
        if (Number.isInteger(nextRev) && nextRev > 0) {
          branchRevision = nextRev;
        }
      }

      const mergeRes = await callFoundryService(
        req,
        'merge_branch',
        {
          id: branchId,
          revision: branchRevision,
          release: branchCandidate,
          ...(targetOntology ? { _ontology: targetOntology } : {}),
        },
        config.timeoutMs,
      );
      if (mergeRes.status < 200 || mergeRes.status >= 300 || !isPlainObject(mergeRes.data)) {
        const errMsg =
          isPlainObject(mergeRes.data) && typeof mergeRes.data.error === 'string'
            ? mergeRes.data.error
            : `Foundry merge_branch 执行失败（HTTP ${mergeRes.status}）。`;
        const failedReceipt = {
          outcome: 'execution_failed' as const,
          artifact_digest: recomputedDigest,
          base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
          applied_by: actor.owner,
          approved_by: approvedBy,
          applied_at: appliedAt,
          ...(parsed.data.note ? { note: parsed.data.note } : {}),
          result: { branch_id: branchId },
          error: errMsg,
        };
        const rec = await recordApplyReceiptUpstream(config, id, failedReceipt, operatorAuth, actor);
        res.status(mergeRes.status >= 400 && mergeRes.status < 600 ? mergeRes.status : 502).json({
          ok: false,
          proposalId: id,
          outcome: 'execution_failed',
          code: 'foundry_merge_branch_failed',
          error: errMsg,
          artifactDigest: recomputedDigest,
          receiptRecorded: rec.recorded,
        });
        return;
      }

      const mergedRelease = typeof mergeRes.data.release === 'string' ? mergeRes.data.release : branchCandidate;
      const mergedRevision = Number(mergeRes.data.revision) || branchRevision + 1;
      const resultObj = {
        branch_id: branchId,
        branchId,
        revision: mergedRevision,
        state: typeof mergeRes.data.state === 'string' ? mergeRes.data.state : 'merged',
        release_digest: mergedRelease,
        releaseDigest: mergedRelease,
      };
      const successReceipt = {
        outcome: 'applied' as const,
        artifact_digest: recomputedDigest,
        base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
        applied_by: actor.owner,
        approved_by: approvedBy,
        applied_at: appliedAt,
        ...(parsed.data.note ? { note: parsed.data.note } : {}),
        result: resultObj,
      };
      recordLocalAppliedReceipt(id, successReceipt);
      const rec = await recordApplyReceiptUpstream(config, id, successReceipt, operatorAuth, actor);
      res.status(200).json({
        ok: true,
        proposalId: id,
        outcome: 'applied',
        artifactKind: 'ontology_branch',
        artifactDigest: recomputedDigest,
        baseReleaseDigest: requiredBaseRelease ?? liveReleaseDigest,
        appliedBy: actor.owner,
        approvedBy,
        appliedAt,
        result: resultObj,
        receipt: successReceipt,
        receiptRecorded: rec.recorded,
        receiptEndpoint: rec.endpoint,
      });
    } finally {
      inFlightApplies.delete(id);
    }
  });

  router.post('/proposals/:id/:action', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的提案 ID。' });
      return;
    }
    const action = String(req.params.action ?? '');
    if (!ALLOWED_PROPOSAL_ACTIONS.has(action)) {
      res.status(400).json({ error: `不支持的提案操作：${action}` });
      return;
    }
    const body = req.body === undefined || req.body === '' ? {} : req.body;
    const parsed = jsonObjectSchema.safeParse(body);
    if (!parsed.success) {
      res.status(400).json({ error: '操作请求体必须是 JSON 对象。' });
      return;
    }
    const actor = principal(req);
    const resolvedAuth = resolveReviewerAuthForAction(req, config, id, action, actor);
    if (!resolvedAuth.ok) {
      res.status(resolvedAuth.status).json({ error: resolvedAuth.error, code: resolvedAuth.code });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: `/api/fde/proposals/${id}/${action}`,
      body: parsed.data,
      authHeader: resolvedAuth.authHeader,
      actor,
    });
  });

  router.get('/sessions', async (req, res) => {
    const config = getConfig();
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: '/api/sessions',
      authHeader: resolveOperatorAuthHeader(req, config),
      actor: principal(req),
    });
  });

  router.post('/sessions', async (req, res) => {
    const config = getConfig();
    const parsed = createSessionBodySchema.safeParse(req.body ?? {});
    if (!parsed.success) {
      res.status(400).json({ error: '会话创建参数无效。' });
      return;
    }
    const payload: Record<string, unknown> = { ...parsed.data };
    if (!payload.agent_id && config.defaultAgentId) {
      payload.agent_id = config.defaultAgentId;
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: '/api/sessions',
      body: payload,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor: principal(req),
    });
  });

  router.get('/sessions/:id/events', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的会话 ID。' });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: `/api/sessions/${id}/events`,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor: principal(req),
    });
  });

  router.post('/sessions/:id/messages', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的会话 ID。' });
      return;
    }
    const parsed = addMessageBodySchema.safeParse(req.body ?? {});
    if (!parsed.success) {
      res.status(400).json({ error: '消息内容不能为空且必须为有效字符串。' });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: `/api/sessions/${id}/messages`,
      body: parsed.data,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor: principal(req),
    });
  });

  router.use((_req, res) => {
    res.status(404).json({ error: 'Unknown AI FDE proxy endpoint' });
  });

  app.use('/workbench/aifde', router);
}
