import { timingSafeEqual } from 'node:crypto';
import express, { type Request, type Response } from 'express';
import { z } from 'zod';
import { foundryEnv } from '../../packages/core/env-compat.js';
import type { Principal } from '../../packages/core/identity.js';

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
const ALLOWED_PROPOSAL_ACTIONS = new Set(['approve', 'reject', 'continue', 'cancel']);
const ALLOWED_STATUS_FILTERS = new Set([
  'draft',
  'awaiting_human_approval',
  'approved',
  'rejected',
  'continued',
  'completed',
  'cancelled',
  'blocked',
  'failed',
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

export function mountWorkbenchAiFdeProxy(
  app: express.Express,
  principal: (req: Request) => Principal,
  options?: WorkbenchAiFdeProxyOptions,
) {
  const router = express.Router();
  const proposalCreators = new Map<string, string>();

  const recordProposalCreator = (proposalId: string, owner: string) => {
    if (proposalCreators.size >= MAX_CREATOR_TRACKING) {
      const oldest = proposalCreators.keys().next().value;
      if (oldest !== undefined) proposalCreators.delete(oldest);
    }
    proposalCreators.set(proposalId, owner);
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
