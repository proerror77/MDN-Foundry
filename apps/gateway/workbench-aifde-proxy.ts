import { createHash, timingSafeEqual } from 'node:crypto';
import http from 'node:http';
import { isIP } from 'node:net';
import { isDeepStrictEqual } from 'node:util';
import express, { type Request, type Response } from 'express';
import { z } from 'zod';
import { jcsCanonicalJson } from '../../packages/core/canonical-json.js';
import { foundryEnv } from '../../packages/core/env-compat.js';
import type { Principal } from '../../packages/core/identity.js';
import {
  buildApplyReceiptIdempotencyKey,
  InMemoryAiFdeApplyOutboxStore,
  PgAiFdeApplyOutboxStore,
  SqliteAiFdeApplyOutboxStore,
  SUPPORTED_AIFDE_APPLY_ARTIFACT_KINDS,
  type AiFdeApplyArtifactKind,
  type AiFdeApplyOutboxStore,
  type AiFdeApplyReceiptStatus,
} from '../../packages/runtime/aifde-apply-outbox.js';
import type { Database } from '../../packages/runtime/database.js';
import {
  deriveWorkbenchCsrfToken,
  parseCookieHeader,
} from '../../packages/runtime/workbench-sessions.js';
import {
  checkFunctionSourceSafety,
  functionSandboxTestCaseSchema,
  functionSandboxTestSchema,
  runIsolatedFunctionSandbox,
  verifyFunctionInQuickJsSandbox,
  type FunctionSandboxDiagnostic,
  type FunctionSandboxResult,
} from '../../packages/runtime/sandbox-function-runner.js';

export {
  checkFunctionSourceSafety,
  functionSandboxTestCaseSchema,
  functionSandboxTestSchema,
  runIsolatedFunctionSandbox,
  verifyFunctionInQuickJsSandbox,
  type FunctionSandboxDiagnostic,
  type FunctionSandboxResult,
};

export type GovernedOntologyServiceOperation =
  | 'workbench_access'
  | 'get_branch'
  | 'review_branch'
  | 'merge_branch'
  | 'register_pipeline'
  | 'register_function_component'
  | 'save_workshop_view'
  | 'object_view'
  | 'save_object_view'
  | 'publish_workflow_candidate'
  | 'inspect_workflow_revisions';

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
  /** Default Ontology ID scoped to this Foundry gateway instance (FOUNDRY_AIFDE_DEFAULT_ONTOLOGY). */
  defaultOntology?: string;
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
  /** Optional internal Foundry ontology document reader override (defaults to loopback GET /ontology). */
  fetchOntologyDocument?: (
    req: Request,
    ontology?: string,
  ) => Promise<OntologyServiceInvocationResult>;
  /** Foundry PostgreSQL Database used to persist durable `aifde_apply_outbox` rows across restarts. */
  db?: Database;
  /** Optional explicit durable outbox store override (PostgreSQL, SQLite, or custom). */
  outboxStore?: AiFdeApplyOutboxStore;
  /** Optional SQLite database file path for durable `aifde_apply_outbox` persistence when PG `db` is not supplied. */
  outboxSqlitePath?: string;
  /** Background periodic reconciler interval in milliseconds (default 30000; set 0 to disable timer). */
  outboxReconcileIntervalMs?: number;
  /** Base exponential backoff delay in milliseconds after an upstream receipt failure (default 2000). */
  outboxBaseBackoffMs?: number;
  /** Maximum exponential backoff delay in milliseconds (default 300000). */
  outboxMaxBackoffMs?: number;
  /** Number of failed attempts before transitioning receipt_status from `pending` to `failed_retryable` (default 5). */
  outboxMaxAttemptsBeforeFailedRetryable?: number;
  /** Explicit feature gate enabling POST /workbench/aifde/functions/sandbox-test (overrides env). */
  functionSandboxEnabled?: boolean;
  /** Fallback feature gate default when neither option nor env specifies function sandbox opt-in (default false). */
  defaultFunctionSandboxEnabled?: boolean;
}

export interface ResolvedAiFdeConfig {
  configured: boolean;
  baseUrl?: URL;
  basePathPrefix: string;
  configError?: string;
  operatorToken?: string;
  reviewerToken?: string;
  defaultMcpServerId?: string;
  /** Undefined inherits chat routing. Null rejects invalid explicit configuration. */
  evolveMcpServerId?: string | null;
  defaultOntology?: string;
  defaultProjectId?: string;
  defaultAgentId?: string;
  timeoutMs: number;
  statusTimeoutMs: number;
  functionSandboxEnabled: boolean;
}

export type AiFdeModeId =
  | 'ontology_assistant'
  | 'data_integration'
  | 'ontology_editing'
  | 'functions_editing'
  | 'workshop_builder'
  | 'governance_triage'
  | 'exploration'
  | 'evolve';

export interface AiFdeModeDefinition {
  id: AiFdeModeId;
  label: string;
  enLabel: string;
  scopePill: string;
  description: string;
  isolation:
    | 'governed_action_confirm'
    | 'draft_dry_run_only'
    | 'isolated_branch_only'
    | 'sandbox_only'
    | 'preview_only'
    | 'trial_scenario_only'
    | 'read_only';
  readOnly: boolean;
  allowedTools: readonly string[];
  blockedTools: readonly string[];
}

export const TERMINAL_TURN_STATUSES = new Set<string>([
  'requires_action',
  'blocked',
  'completed',
  'failed',
  'cancelled',
  'idle',
]);

export function isTerminalTurnStatus(status: unknown): boolean {
  const normalized = String(status ?? '').trim().toLowerCase();
  if (normalized === 'canceled') return true;
  return TERMINAL_TURN_STATUSES.has(normalized);
}

export const AIFDE_MODES: readonly AiFdeModeDefinition[] = [
  {
    id: 'ontology_assistant',
    label: '本体业务助手',
    enLabel: 'Ontology Assistant',
    scopePill: '业务查改 · 受控确认',
    description: '面向日常业务对象的自然语言查询、关系补充与受控 Action 操作（所有写入变更执行前先人工确认）。',
    isolation: 'governed_action_confirm',
    readOnly: false,
    allowedTools: [
      'query_ontology',
      'query_ontology_sql',
      'describe_ontology',
      'read_object',
      'follow_links',
      'explore_graph',
      'apply_ontology_action',
      'execute_ontology',
    ],
    blockedTools: ['merge_branch', 'register_pipeline', 'run_pipeline', 'register_function_component'],
  },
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
    id: 'functions_editing',
    label: '函数编写',
    enLabel: 'Functions Editing',
    scopePill: '隔离沙箱 · 仅单测',
    description: '对话式起草 Foundry 行变换或查询函数与单元测试用例，在零副作用隔离沙箱编译验证并自动自修，通过后提交四眼提案。',
    isolation: 'sandbox_only',
    readOnly: false,
    allowedTools: ['raw_definition', 'function_versions', 'list_applied_components', 'sandbox_test_function'],
    blockedTools: ['merge_branch', 'register_pipeline', 'run_pipeline', 'register_function_component'],
  },
  {
    id: 'workshop_builder',
    label: '应用构建',
    enLabel: 'Workshop Builder',
    scopePill: '只读预览 · 不落库',
    description: '对话式起草声明式 Workshop SolutionView（KPI、列表、筛选、检视器与绑定操作），对照真实本体校验自修并支持一键实时只读预览。',
    isolation: 'preview_only',
    readOnly: false,
    allowedTools: ['raw_definition', 'installed_solution_views', 'object_view', 'aggregate_set', 'validate_workshop_view'],
    blockedTools: ['merge_branch', 'register_pipeline', 'run_pipeline', 'save_object_view', 'save_workshop_view', 'install_solution_package'],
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
  {
    id: 'evolve',
    label: 'AIP 演进',
    enLabel: 'AIP Evolve',
    scopePill: '隔离试验 · 候选版本',
    description: '协调多专家 AI FDE 团队在隔离 Scenario 中对已发布工作流认知步骤执行真实基线与候选对比试验，生成带完整证据的四眼提案并受控发布候选版本。',
    isolation: 'trial_scenario_only',
    readOnly: false,
    allowedTools: [
      'ontology_workflows',
      'ontology_published_workflows',
      'ontology_workflow_runs',
      'ontology_inspect_workflow_revisions',
      'ontology_preview_workflow_structure',
      'ontology_inspect_workflow_adoption',
      'ontology_inspect_workflow_evidence',
      'ontology_execution_trace',
      'ontology_evaluation_cases_from_set',
      'ontology_check_model_clearance',
      'ontology_list_cleared_models',
      'ontology_trial_workflow_step',
      'ontology_get_trial_workflow_receipt',
      'ontology_create_workflow_candidate_revision',
    ],
    blockedTools: [
      'ontology_stage_workflow_structure_draft',
      'ontology_prepare_evolve_ontology_branch',
      'ontology_configure_workflow_monitor',
      'ontology_adjudicate_workflow_outcome',
      'ontology_adjudicate_published_workflow_run',
      'ontology_promote_workflow_graph',
      'ontology_publish_workflow',
      'ontology_rollback_workflow',
      'ontology_withdraw_workflow',
      'merge_branch',
      'register_pipeline',
      'run_pipeline',
    ],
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
  'requires_action',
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
  'autonomous_functions_loop',
  'autonomous_workshop_loop',
  'functions_sandbox_test',
  'workshop_view_validation',
  'workshop_readonly_preview',
] as const;
const GOVERNED_CAPABILITIES = [
  ...LOCAL_CAPABILITIES,
  'fde_proposals',
  'four_eyes_approval',
  'governed_sessions',
  'structured_diff_review',
  'governed_apply',
  'aip_evolve',
  'workflow_revision_apply',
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
  const lower = hostname.toLowerCase().replace(/^\[|\]$/g, '').split('%')[0] ?? '';
  if (!lower) return true;
  if (lower === '0.0.0.0' || lower === '::') return true;
  if (lower === 'metadata.google.internal' || lower === 'metadata') return true;
  const ipVersion = isIP(lower);
  if (ipVersion === 4) {
    if (lower.startsWith('169.254.')) return true;
    return false;
  }
  if (ipVersion === 6) {
    const v4Mapped = /^::ffff:(\d+\.\d+\.\d+\.\d+)$/i.exec(lower);
    if (v4Mapped) {
      return v4Mapped[1] === '0.0.0.0' || v4Mapped[1]!.startsWith('169.254.');
    }
    const hexMapped = /^::ffff:([0-9a-f]{1,4}):([0-9a-f]{1,4})$/i.exec(lower);
    if (hexMapped) {
      const hi = Number.parseInt(hexMapped[1]!, 16);
      const lo = Number.parseInt(hexMapped[2]!, 16);
      if ((hi === 0 && lo === 0) || hi === 0xa9fe) return true;
    }
    const firstGroup = lower.split(':')[0] ?? '';
    if (firstGroup && /^[0-9a-f]{1,4}$/.test(firstGroup)) {
      const val = Number.parseInt(firstGroup, 16);
      if ((val & 0xffc0) === 0xfe80) return true; // fe80::/10 link-local
      if ((val & 0xfe00) === 0xfc00) return true; // fc00::/7 IPv6 ULA
    }
  }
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
  const evolveId = foundryEnv('AIFDE_EVOLVE_MCP_SERVER_ID', env)?.trim();
  const rawDefaultOntology = trimOptional(
    options?.defaultOntology !== undefined
      ? options.defaultOntology
      : foundryEnv('AIFDE_DEFAULT_ONTOLOGY', env) ?? foundryEnv('ONTOLOGY', env),
  );
  const defaultOntology =
    rawDefaultOntology && SAFE_ONTOLOGY_NAME_RE.test(rawDefaultOntology) ? rawDefaultOntology : undefined;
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
  const sandboxEnvRaw = (
    foundryEnv('AIFDE_FUNCTION_SANDBOX_ENABLED', env)
    ?? foundryEnv('FUNCTION_SANDBOX_ENABLED', env)
  )?.trim().toLowerCase();
  const functionSandboxEnabled = options?.functionSandboxEnabled !== undefined
    ? Boolean(options.functionSandboxEnabled)
    : sandboxEnvRaw === 'true' || sandboxEnvRaw === '1' || sandboxEnvRaw === 'yes'
      ? true
      : sandboxEnvRaw === 'false' || sandboxEnvRaw === '0' || sandboxEnvRaw === 'no'
        ? false
        : Boolean(options?.defaultFunctionSandboxEnabled);
  return {
    configured: Boolean(url),
    baseUrl: url,
    basePathPrefix,
    ...(error ? { configError: error } : {}),
    operatorToken,
    reviewerToken,
    defaultMcpServerId,
    ...(evolveId !== undefined ? { evolveMcpServerId: UUID_RE.test(evolveId) ? evolveId.toLowerCase() : null } : {}),
    defaultOntology,
    defaultProjectId,
    defaultAgentId,
    timeoutMs: Math.max(1000, Math.min(60_000, options?.timeoutMs ?? 15_000)),
    statusTimeoutMs: Math.max(500, Math.min(15_000, options?.statusTimeoutMs ?? 4_000)),
    functionSandboxEnabled,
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
 * `mdn-jcs-v1` (RFC 8785) canonical JSON of a proposal artifact. MDN-Agents computes the upstream
 * `artifact_digest` with the same contract, so the anti-TOCTOU check compares like with like.
 */
export function canonicalizeArtifactJson(value: unknown): string {
  return jcsCanonicalJson(value);
}

/**
 * Compute the lowercase 64-hex SHA-256 canonical digest of a proposal artifact.
 */
export function computeCanonicalArtifactDigest(artifact: unknown): string {
  return createHash('sha256').update(canonicalizeArtifactJson(artifact), 'utf8').digest('hex');
}

class LegacyArtifactNumber {
  constructor(readonly value: number, readonly source: string) {}
}

function serializeLegacyArtifact(value: unknown): string {
  if (value instanceof LegacyArtifactNumber) {
    // Agents serializes floats as round-trippable doubles. An integer outside JS's
    // safe range may instead be an exact i64/u64 that Foundry cannot apply faithfully.
    if (!Number.isFinite(value.value) || (!/[.eE]/.test(value.source) && !Number.isSafeInteger(value.value))) {
      throw new Error('Legacy artifact number cannot be applied losslessly');
    }
    return value.source;
  }
  if (Array.isArray(value)) return `[${value.map(serializeLegacyArtifact).join(',')}]`;
  if (isPlainObject(value)) {
    const keys = Object.keys(value).sort((a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    return `{${keys.map((key) => `${JSON.stringify(key)}:${serializeLegacyArtifact(value[key])}`).join(',')}}`;
  }
  return JSON.stringify(value);
}

function matchesLegacyArtifactDigest(rawProposal: string, expectedDigest: string): boolean {
  try {
    // Use number tokens from the authenticated Agents proposal detail response.
    // JSON.parse followed by JSON.stringify cannot recover serde_json's 1.0 or 1e+20.
    const proposal = JSON.parse(rawProposal, (_key, value: unknown, context?: { source: string }) => {
      if (typeof value !== 'number') return value;
      if (!context) throw new Error('Legacy artifact lost its numeric source');
      return new LegacyArtifactNumber(value, context.source);
    });
    if (!isPlainObject(proposal) || !isPlainObject(proposal.artifact)) return false;
    const serialized = serializeLegacyArtifact(proposal.artifact);
    const digest = createHash('sha256').update(serialized, 'utf8').digest('hex');
    return constantTimeEqualStrings(digest, expectedDigest);
  } catch {
    return false;
  }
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
  const cookieHeader = readSingleHeader(req, 'cookie');
  const csrfHeader = readSingleHeader(req, 'x-foundry-csrf');
  const hostHeader = readSingleHeader(req, 'host') ?? `127.0.0.1:${localPort}`;
  const headers: Record<string, string | number> = {
    Host: hostHeader,
    Accept: 'application/json',
    'Content-Type': 'application/json',
    'Content-Length': Buffer.byteLength(serialized, 'utf8'),
  };
  if (authHeader) {
    headers.Authorization = authHeader;
  } else {
    if (cookieHeader) headers.Cookie = cookieHeader;
    const effectiveCsrf =
      csrfHeader ??
      (() => {
        const wbToken =
          parseCookieHeader(cookieHeader, '__Host-foundry_wb') ??
          parseCookieHeader(cookieHeader, 'foundry_wb');
        return wbToken ? deriveWorkbenchCsrfToken(wbToken) : undefined;
      })();
    if (effectiveCsrf) headers['X-Foundry-CSRF'] = effectiveCsrf;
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

function containsForbiddenOverrideKey(value: unknown, depth = 0, budget = { remaining: 1024 }): boolean {
  if (value === null || typeof value !== 'object') {
    return false;
  }
  if (depth > 12 || budget.remaining <= 0) {
    return true;
  }
  budget.remaining -= 1;
  if (Array.isArray(value)) {
    for (const item of value) {
      if (containsForbiddenOverrideKey(item, depth + 1, budget)) return true;
    }
    return false;
  }
  for (const [key, nested] of Object.entries(value as Record<string, unknown>)) {
    if (FORBIDDEN_OVERRIDE_KEYS.has(key)) return true;
    if (containsForbiddenOverrideKey(nested, depth + 1, budget)) return true;
  }
  return false;
}

function hasForbiddenUrlOverride(req: Request): boolean {
  for (const key of Object.keys(req.query ?? {})) {
    if (FORBIDDEN_OVERRIDE_KEYS.has(key)) return true;
  }
  if (containsForbiddenOverrideKey(req.body)) {
    return true;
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

const evolveModelRefSchema = z.strictObject({
  provider: z.string().trim().min(1).max(120),
  name: z.string().trim().min(1).max(200),
});

const evolveTargetSchema = z.strictObject({
  workflow_id: z.string().trim().min(1).max(128).refine((v) => assertValidResourceId(v) !== null, '无效的 workflow_id。').optional(),
  base_revision: z.union([
    z.string().trim().regex(/^[1-9][0-9]{0,9}$/, '无效的 base_revision。'),
    z.number().int().positive(),
  ]).optional(),
  step_id: z.string().trim().min(1).max(128).optional(),
  mcp_server_id: z.string().trim().min(1).max(128).refine((v) => assertValidResourceId(v) !== null, '无效的 mcp_server_id。').optional(),
  target_ontology: z.string().trim().regex(SAFE_ONTOLOGY_NAME_RE, '无效的 target_ontology。').optional(),
});

const evolveGoalSchema = z.strictObject({
  kind: z.string().trim().min(1).max(80),
  text: z.string().max(4000).optional(),
  target_model: evolveModelRefSchema.optional(),
});

const evolveValidationSchema = z.strictObject({
  kind: z.string().trim().min(1).max(80),
  dataset_id: z.string().trim().min(1).max(128).refine((v) => assertValidResourceId(v) !== null, '无效的 dataset_id。').optional(),
  object_set: z.string().trim().min(1).max(128).refine((v) => assertValidResourceId(v) !== null, '无效的 object_set。').optional(),
  count: z.number().int().min(1).max(100).optional(),
});

const evolveLimitsSchema = z.strictObject({
  specialist_model: evolveModelRefSchema.optional(),
  allowed_models: z.array(evolveModelRefSchema).max(32).optional(),
  allowed_prompt_fields: z.array(z.string().trim().min(1).max(64)).max(16).optional(),
  max_iterations: z.number().int().min(1).max(50).optional(),
  max_cases: z.number().int().min(1).max(100).optional(),
  max_spend_usd: z.number().positive().finite().max(1000).optional(),
});

const evolvePreviewBriefBodySchema = z.strictObject({
  title: z.string().max(300).optional(),
  target: evolveTargetSchema.optional(),
  goal: evolveGoalSchema.optional(),
  validation: evolveValidationSchema.optional(),
  limits: evolveLimitsSchema.optional(),
  brief: z.string().max(16_000).optional(),
  pack_installation_id: z.string().trim().min(1).max(128).refine((v) => assertValidResourceId(v) !== null, '无效的 pack_installation_id。').optional(),
});

const evolveCreateRunBodySchema = evolvePreviewBriefBodySchema.extend({
  target: evolveTargetSchema,
  auto_execute: z.boolean().optional(),
});

const evolveRunExecuteBodySchema = z.strictObject({
  max_iterations: z.number().int().min(1).max(50).optional(),
  note: z.string().max(2000).optional(),
});

const evolveRunCancelBodySchema = z.strictObject({
  reason: z.string().trim().min(1).max(2000).optional(),
  note: z.string().max(2000).optional(),
});

const evolveRunResumeBodySchema = z.strictObject({
  instructions: z.string().trim().min(1).max(4000).optional(),
  instruction: z.string().trim().min(1).max(4000).optional(),
  reason: z.string().max(2000).optional(),
  note: z.string().max(2000).optional(),
  rebase_base_revision: z.union([
    z.string().trim().regex(/^[1-9][0-9]{0,9}$/, '无效的 rebase_base_revision。'),
    z.number().int().positive(),
  ]).optional(),
  auto_execute: z.boolean().optional(),
});

const verifyApplyBodySchema = z.strictObject({
  expected_artifact_digest: z.string().regex(/^[a-f0-9]{64}$/i, '无效的 expected_artifact_digest。').optional(),
  expectedArtifactDigest: z.string().regex(/^[a-f0-9]{64}$/i, '无效的 expectedArtifactDigest。').optional(),
  note: z.string().max(2000).optional(),
  reason: z.string().max(2000).optional(),
});

const aifdeModeSchema = z.enum([
  'ontology_assistant',
  'data_integration',
  'ontology_editing',
  'functions_editing',
  'workshop_builder',
  'governance_triage',
  'exploration',
  'evolve',
]);

const createSessionBodySchema = z
  .object({
    agent_id: z.string().min(1).max(128).optional(),
    environment_id: z.string().min(1).max(128).optional(),
    title: z.string().min(1).max(200).optional(),
    message: z.string().max(64_000).optional(),
    mode: aifdeModeSchema.optional(),
    mcp_server_id: z.string().regex(SAFE_RESOURCE_ID, '无效的 mcp_server_id。').optional(),
    target_ontology: z.string().regex(SAFE_ONTOLOGY_NAME_RE, '无效的 target_ontology。').optional(),
    ontology: z.string().regex(SAFE_ONTOLOGY_NAME_RE, '无效的 ontology。').optional(),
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
    mcp_server_id: z.string().regex(SAFE_RESOURCE_ID, '无效的 mcp_server_id。').optional(),
    target_ontology: z.string().regex(SAFE_ONTOLOGY_NAME_RE, '无效的 target_ontology。').optional(),
    ontology: z.string().regex(SAFE_ONTOLOGY_NAME_RE, '无效的 ontology。').optional(),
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

const SAFE_VIEW_SLUG_RE = /^[a-z0-9][a-z0-9_-]{0,63}$/;
const SEMVER_RE = /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[A-Za-z0-9.-]+)?$/;
const ALLOWED_OUTBOX_STATUSES = new Set<AiFdeApplyReceiptStatus>(['pending', 'recorded', 'failed_retryable']);

const reconcileOutboxBodySchema = z.strictObject({
  proposalId: z.string().regex(SAFE_RESOURCE_ID, '无效的 proposalId。').optional(),
  dueOnly: z.boolean().default(false),
  limit: z.number().int().min(1).max(200).default(50),
  allOwners: z.boolean().default(false),
});

export interface WorkshopValidationError {
  path: string;
  code: string;
  message: string;
}

export interface NormalizedWorkshopSolutionView {
  id: string;
  title: string;
  kind: 'list' | 'detail' | 'action_form' | 'approval_queue' | 'metric';
  objectType: string;
  columns?: string[];
  where?: Record<string, string | number | boolean | null>;
  action?: string;
}

export interface NormalizedWorkshopViewSpec {
  id: string;
  title: string;
  version: string;
  description?: string;
  objectType: string;
  columns: string[];
  inspectorFields: string[];
  filters: Array<{ property: string; label: string; op: 'eq' | 'in' | 'contains'; values?: Array<string | number | boolean | null> }>;
  where: Record<string, string | number | boolean | null>;
  kpis: Array<{
    id: string;
    title: string;
    objectType: string;
    metric: 'count' | 'sum' | 'avg';
    property?: string;
    where: Record<string, string | number | boolean | null>;
  }>;
  actions: string[];
  views: NormalizedWorkshopSolutionView[];
  previewActions: Record<string, { name: string; description?: string; parameters: Record<string, unknown>; objectInputs: string[] }>;
}

export interface WorkshopValidationResult {
  ok: boolean;
  errors: WorkshopValidationError[];
  warnings: string[];
  diffSummary: Record<string, unknown> | null;
  normalizedViewSpec: NormalizedWorkshopViewSpec | null;
}

const ALLOWED_SOLUTION_VIEW_KINDS = new Set(['list', 'detail', 'action_form', 'approval_queue', 'metric']);

function isValidScalar(v: unknown): v is string | number | boolean | null {
  return v === null || typeof v === 'string' || typeof v === 'boolean' || (typeof v === 'number' && Number.isFinite(v));
}

function slugifyId(raw: string, fallback: string): string {
  const cleaned = raw
    .trim()
    .toLowerCase()
    .replace(/[^a-z0-9_-]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, 64);
  if (cleaned && SAFE_VIEW_SLUG_RE.test(cleaned)) return cleaned;
  return fallback;
}

/**
 * Pure read-only validation and normalization of a declarative Foundry Workshop `SolutionView`
 * specification against the live Ontology's real `objectTypes`, `properties`, and `actionTypes`.
 */
export function validateWorkshopViewAgainstOntology(
  rawViewSpec: unknown,
  ontologyDoc: unknown,
): WorkshopValidationResult {
  const errors: WorkshopValidationError[] = [];
  const warnings: string[] = [];

  if (!isPlainObject(rawViewSpec)) {
    return {
      ok: false,
      errors: [{ path: 'viewSpec', code: 'invalid_schema', message: 'viewSpec 必须是 JSON 对象。' }],
      warnings,
      diffSummary: null,
      normalizedViewSpec: null,
    };
  }
  if (!isPlainObject(ontologyDoc)) {
    return {
      ok: false,
      errors: [{ path: 'ontology', code: 'ontology_unavailable', message: '无法读取当前实时本体 Schema。' }],
      warnings,
      diffSummary: null,
      normalizedViewSpec: null,
    };
  }

  const rawObjectTypes = Array.isArray(ontologyDoc.objectTypes) ? ontologyDoc.objectTypes : [];
  const rawActionTypes = Array.isArray(ontologyDoc.actionTypes) ? ontologyDoc.actionTypes : [];
  const objectTypesByName = new Map<string, { apiName: string; displayName?: string; properties: Record<string, unknown> }>();
  for (const ot of rawObjectTypes) {
    if (isPlainObject(ot) && typeof ot.apiName === 'string') {
      objectTypesByName.set(ot.apiName, {
        apiName: ot.apiName,
        displayName: typeof ot.displayName === 'string' ? ot.displayName : undefined,
        properties: isPlainObject(ot.properties) ? ot.properties : {},
      });
    }
  }
  const actionTypesByName = new Map<
    string,
    { apiName: string; description?: string; parameters: Record<string, unknown>; objectParameters: Record<string, string> }
  >();
  for (const act of rawActionTypes) {
    if (isPlainObject(act) && typeof act.apiName === 'string') {
      actionTypesByName.set(act.apiName, {
        apiName: act.apiName,
        description: typeof act.description === 'string' ? act.description : undefined,
        parameters: isPlainObject(act.parameters) ? act.parameters : { type: 'object', properties: {} },
        objectParameters: isPlainObject(act.objectParameters)
          ? Object.fromEntries(
              Object.entries(act.objectParameters).filter(([, v]) => typeof v === 'string') as Array<[string, string]>,
            )
          : {},
      });
    }
  }

  const rawId = typeof rawViewSpec.id === 'string' ? rawViewSpec.id.trim() : '';
  if (!rawId || !SAFE_VIEW_SLUG_RE.test(rawId)) {
    errors.push({
      path: 'id',
      code: 'invalid_view_id',
      message: `视图标识 id「${rawId || ''}」无效，必须匹配 ^[a-z0-9][a-z0-9_-]{0,63}$。`,
    });
  }
  const title = typeof rawViewSpec.title === 'string' ? rawViewSpec.title.trim() : '';
  if (!title || title.length > 120) {
    errors.push({
      path: 'title',
      code: 'invalid_title',
      message: '视图标题 title 不能为空且不超过 120 字符。',
    });
  }
  const version = typeof rawViewSpec.version === 'string' && rawViewSpec.version.trim() ? rawViewSpec.version.trim() : '1.0.0';
  if (!SEMVER_RE.test(version)) {
    errors.push({
      path: 'version',
      code: 'invalid_version',
      message: `版本号「${version}」必须是合法 SemVer（如 1.0.0）。`,
    });
  }
  const description = typeof rawViewSpec.description === 'string' ? rawViewSpec.description.trim().slice(0, 1000) : undefined;

  const rawViews = Array.isArray(rawViewSpec.views) ? rawViewSpec.views : [];
  const primaryObjectTypeRaw =
    typeof rawViewSpec.objectType === 'string' && rawViewSpec.objectType.trim()
      ? rawViewSpec.objectType.trim()
      : isPlainObject(rawViews[0]) && typeof rawViews[0].objectType === 'string'
        ? rawViews[0].objectType.trim()
        : '';

  if (!primaryObjectTypeRaw) {
    errors.push({
      path: 'objectType',
      code: 'missing_object_type',
      message: '缺少主对象类型 objectType。',
    });
  }
  const primaryOt = primaryObjectTypeRaw ? objectTypesByName.get(primaryObjectTypeRaw) : undefined;
  if (primaryObjectTypeRaw && !primaryOt) {
    errors.push({
      path: 'objectType',
      code: 'unknown_object_type',
      message: `Unknown ObjectType ${primaryObjectTypeRaw}（当前本体可用：${[...objectTypesByName.keys()].join(', ') || '无'}）`,
    });
  }

  const checkProperty = (otName: string, propName: string, path: string): boolean => {
    const ot = objectTypesByName.get(otName);
    if (!ot) return false;
    if (!Object.hasOwn(ot.properties, propName)) {
      errors.push({
        path,
        code: 'unknown_property',
        message: `Unknown property ${otName}.${propName}（可用字段：${Object.keys(ot.properties).join(', ') || '无'}）`,
      });
      return false;
    }
    return true;
  };

  const checkWhere = (otName: string, rawWhere: unknown, path: string): Record<string, string | number | boolean | null> => {
    const out: Record<string, string | number | boolean | null> = {};
    if (rawWhere === undefined || rawWhere === null) return out;
    if (!isPlainObject(rawWhere)) {
      errors.push({ path, code: 'invalid_where', message: `${path} 必须是键值过滤对象。` });
      return out;
    }
    for (const [k, v] of Object.entries(rawWhere)) {
      checkProperty(otName, k, `${path}.${k}`);
      if (!isValidScalar(v)) {
        errors.push({
          path: `${path}.${k}`,
          code: 'invalid_where_value',
          message: `过滤条件 ${path}.${k} 必须是标量值（string / number / boolean / null）。`,
        });
      } else {
        out[k] = v;
      }
    }
    return out;
  };

  // Validate shorthand columns
  const columns: string[] = [];
  if (rawViewSpec.columns !== undefined) {
    if (!Array.isArray(rawViewSpec.columns)) {
      errors.push({ path: 'columns', code: 'invalid_columns', message: 'columns 必须是字段名数组。' });
    } else {
      if (rawViewSpec.columns.length > 32) {
        errors.push({ path: 'columns', code: 'too_many_columns', message: 'columns 最多支持 32 个字段。' });
      }
      rawViewSpec.columns.forEach((col, i) => {
        if (typeof col !== 'string' || !col.trim()) {
          errors.push({ path: `columns[${i}]`, code: 'invalid_column', message: '列名必须为非空字符串。' });
          return;
        }
        const trimmed = col.trim();
        if (primaryOt) checkProperty(primaryOt.apiName, trimmed, `columns[${i}]`);
        if (!columns.includes(trimmed)) columns.push(trimmed);
      });
    }
  }

  // Validate inspectorFields
  const inspectorFields: string[] = [];
  if (rawViewSpec.inspectorFields !== undefined) {
    if (!Array.isArray(rawViewSpec.inspectorFields)) {
      errors.push({ path: 'inspectorFields', code: 'invalid_inspector_fields', message: 'inspectorFields 必须是字段名数组。' });
    } else {
      rawViewSpec.inspectorFields.forEach((fld, i) => {
        if (typeof fld !== 'string' || !fld.trim()) {
          errors.push({ path: `inspectorFields[${i}]`, code: 'invalid_inspector_field', message: '检视字段名必须为非空字符串。' });
          return;
        }
        const trimmed = fld.trim();
        if (primaryOt) checkProperty(primaryOt.apiName, trimmed, `inspectorFields[${i}]`);
        if (!inspectorFields.includes(trimmed)) inspectorFields.push(trimmed);
      });
    }
  }

  // Validate top-level where
  const topWhere = primaryOt ? checkWhere(primaryOt.apiName, rawViewSpec.where, 'where') : {};

  // Validate filters
  const filters: NormalizedWorkshopViewSpec['filters'] = [];
  if (rawViewSpec.filters !== undefined) {
    if (!Array.isArray(rawViewSpec.filters)) {
      errors.push({ path: 'filters', code: 'invalid_filters', message: 'filters 必须是数组。' });
    } else {
      rawViewSpec.filters.forEach((f, i) => {
        if (!isPlainObject(f) || typeof f.property !== 'string' || !f.property.trim()) {
          errors.push({ path: `filters[${i}].property`, code: 'invalid_filter', message: '筛选器缺少有效的 property 字段。' });
          return;
        }
        const prop = f.property.trim();
        if (primaryOt) checkProperty(primaryOt.apiName, prop, `filters[${i}].property`);
        const rawOp = typeof f.op === 'string' ? f.op.trim() : 'eq';
        const op = rawOp === 'in' || rawOp === 'contains' ? rawOp : 'eq';
        const values = Array.isArray(f.values) ? f.values.filter(isValidScalar) : undefined;
        filters.push({
          property: prop,
          label: typeof f.label === 'string' && f.label.trim() ? f.label.trim() : prop,
          op,
          ...(values?.length ? { values } : {}),
        });
      });
    }
  }

  // Validate kpis
  const kpis: NormalizedWorkshopViewSpec['kpis'] = [];
  if (rawViewSpec.kpis !== undefined) {
    if (!Array.isArray(rawViewSpec.kpis)) {
      errors.push({ path: 'kpis', code: 'invalid_kpis', message: 'kpis 必须是数组。' });
    } else {
      rawViewSpec.kpis.forEach((kpi, i) => {
        if (!isPlainObject(kpi)) {
          errors.push({ path: `kpis[${i}]`, code: 'invalid_kpi', message: 'KPI 项必须是对象。' });
          return;
        }
        const kpiTitle = typeof kpi.title === 'string' ? kpi.title.trim() : '';
        if (!kpiTitle) {
          errors.push({ path: `kpis[${i}].title`, code: 'invalid_kpi_title', message: 'KPI 缺少 title。' });
        }
        const kpiOtName =
          typeof kpi.objectType === 'string' && kpi.objectType.trim() ? kpi.objectType.trim() : primaryObjectTypeRaw;
        if (!kpiOtName || !objectTypesByName.has(kpiOtName)) {
          errors.push({
            path: `kpis[${i}].objectType`,
            code: 'unknown_object_type',
            message: `Unknown ObjectType ${kpiOtName || '(empty)'}`,
          });
        }
        const kpiProp = typeof kpi.property === 'string' && kpi.property.trim() ? kpi.property.trim() : undefined;
        if (kpiProp && objectTypesByName.has(kpiOtName)) {
          checkProperty(kpiOtName, kpiProp, `kpis[${i}].property`);
        }
        const kpiWhere = objectTypesByName.has(kpiOtName) ? checkWhere(kpiOtName, kpi.where, `kpis[${i}].where`) : {};
        const metricRaw = typeof kpi.metric === 'string' ? kpi.metric.trim() : 'count';
        const metric = metricRaw === 'sum' || metricRaw === 'avg' ? metricRaw : 'count';
        kpis.push({
          id: slugifyId(typeof kpi.id === 'string' ? kpi.id : `kpi-${i + 1}`, `kpi-${i + 1}`),
          title: kpiTitle || `指标 ${i + 1}`,
          objectType: kpiOtName,
          metric,
          ...(kpiProp ? { property: kpiProp } : {}),
          where: kpiWhere,
        });
      });
    }
  }

  // Validate top-level actions
  const boundActions: string[] = [];
  if (rawViewSpec.actions !== undefined) {
    if (!Array.isArray(rawViewSpec.actions)) {
      errors.push({ path: 'actions', code: 'invalid_actions', message: 'actions 必须是操作名称数组。' });
    } else {
      rawViewSpec.actions.forEach((actName, i) => {
        if (typeof actName !== 'string' || !actName.trim()) {
          errors.push({ path: `actions[${i}]`, code: 'invalid_action', message: '操作名必须为非空字符串。' });
          return;
        }
        const trimmed = actName.trim();
        if (!actionTypesByName.has(trimmed)) {
          errors.push({
            path: `actions[${i}]`,
            code: 'unknown_action',
            message: `Unknown Action ${trimmed}（当前本体可用：${[...actionTypesByName.keys()].join(', ') || '无'}）`,
          });
        } else if (!boundActions.includes(trimmed)) {
          boundActions.push(trimmed);
        }
      });
    }
  }

  // Validate explicit Foundry SolutionView[] if provided
  const canonicalViews: NormalizedWorkshopSolutionView[] = [];
  const seenViewIds = new Set<string>();
  rawViews.forEach((v, i) => {
    if (!isPlainObject(v)) {
      errors.push({ path: `views[${i}]`, code: 'invalid_view', message: 'views 元素必须是对象。' });
      return;
    }
    const vid = typeof v.id === 'string' ? v.id.trim() : '';
    if (!vid || !SAFE_VIEW_SLUG_RE.test(vid)) {
      errors.push({ path: `views[${i}].id`, code: 'invalid_view_id', message: `子视图 id「${vid}」格式无效。` });
    } else if (seenViewIds.has(vid)) {
      errors.push({ path: `views[${i}].id`, code: 'duplicate_view_id', message: `重复的子视图 id「${vid}」。` });
    }
    const vTitle = typeof v.title === 'string' ? v.title.trim() : '';
    if (!vTitle || vTitle.length > 120) {
      errors.push({ path: `views[${i}].title`, code: 'invalid_view_title', message: '子视图 title 不能为空且 ≤ 120 字符。' });
    }
    const vKind = typeof v.kind === 'string' ? v.kind.trim() : '';
    if (!ALLOWED_SOLUTION_VIEW_KINDS.has(vKind)) {
      errors.push({
        path: `views[${i}].kind`,
        code: 'invalid_view_kind',
        message: `不支持的视图类型「${vKind}」，仅允许 list / detail / action_form / approval_queue / metric。`,
      });
    }
    const vOtName = typeof v.objectType === 'string' && v.objectType.trim() ? v.objectType.trim() : primaryObjectTypeRaw;
    if (!vOtName || !objectTypesByName.has(vOtName)) {
      errors.push({
        path: `views[${i}].objectType`,
        code: 'unknown_object_type',
        message: `Unknown ObjectType ${vOtName || '(empty)'}`,
      });
    }
    const vCols: string[] = [];
    if (Array.isArray(v.columns)) {
      v.columns.forEach((c, ci) => {
        if (typeof c === 'string' && c.trim()) {
          const trimmed = c.trim();
          if (objectTypesByName.has(vOtName)) checkProperty(vOtName, trimmed, `views[${i}].columns[${ci}]`);
          if (!vCols.includes(trimmed)) vCols.push(trimmed);
        }
      });
    }
    const vWhere = objectTypesByName.has(vOtName) ? checkWhere(vOtName, v.where, `views[${i}].where`) : {};
    const vAction = typeof v.action === 'string' && v.action.trim() ? v.action.trim() : undefined;
    if (vKind === 'action_form' && !vAction) {
      errors.push({ path: `views[${i}].action`, code: 'missing_action', message: `action_form 视图「${vid || i}」必须绑定 action。` });
    }
    if (vAction) {
      if (!actionTypesByName.has(vAction)) {
        errors.push({
          path: `views[${i}].action`,
          code: 'unknown_action',
          message: `Unknown Action ${vAction}（当前本体可用：${[...actionTypesByName.keys()].join(', ') || '无'}）`,
        });
      } else if (!boundActions.includes(vAction)) {
        boundActions.push(vAction);
      }
    }
    if (vid && SAFE_VIEW_SLUG_RE.test(vid) && !seenViewIds.has(vid) && ALLOWED_SOLUTION_VIEW_KINDS.has(vKind) && vOtName) {
      seenViewIds.add(vid);
      canonicalViews.push({
        id: vid,
        title: vTitle || vid,
        kind: vKind as NormalizedWorkshopSolutionView['kind'],
        objectType: vOtName,
        ...(vCols.length ? { columns: vCols } : {}),
        ...(Object.keys(vWhere).length ? { where: vWhere } : {}),
        ...(vAction ? { action: vAction } : {}),
      });
    }
  });

  if (errors.length > 0 || !primaryOt) {
    return {
      ok: false,
      errors,
      warnings,
      diffSummary: null,
      normalizedViewSpec: null,
    };
  }

  const allPrimaryProps = Object.keys(primaryOt.properties);
  const resolvedColumns = columns.length
    ? columns
    : canonicalViews.find((v) => v.kind === 'list' || v.kind === 'approval_queue')?.columns ?? allPrimaryProps.slice(0, 6);
  const resolvedInspectorFields = inspectorFields.length
    ? inspectorFields
    : canonicalViews.find((v) => v.kind === 'detail')?.columns ?? allPrimaryProps.slice(0, 12);

  // Synthesize canonical Foundry SolutionView[] from shorthand KPIs / table / inspector / actions when not already declared
  const addUniqueView = (view: NormalizedWorkshopSolutionView) => {
    let vid = view.id;
    let suffix = 2;
    while (seenViewIds.has(vid)) {
      vid = `${view.id.slice(0, 56)}-${suffix++}`;
    }
    seenViewIds.add(vid);
    canonicalViews.push({ ...view, id: vid });
  };

  for (const kpi of kpis) {
    const alreadyMetric = canonicalViews.some(
      (v) => v.kind === 'metric' && v.title === kpi.title && v.objectType === kpi.objectType,
    );
    if (!alreadyMetric) {
      addUniqueView({
        id: kpi.id,
        title: kpi.title,
        kind: 'metric',
        objectType: kpi.objectType,
        ...(Object.keys(kpi.where).length ? { where: kpi.where } : {}),
      });
    }
  }
  if (!canonicalViews.some((v) => v.kind === 'list' || v.kind === 'approval_queue')) {
    addUniqueView({
      id: slugifyId(`${rawId}-list`, 'primary-list'),
      title: `${title} · 列表`,
      kind: 'list',
      objectType: primaryOt.apiName,
      columns: resolvedColumns,
      ...(Object.keys(topWhere).length ? { where: topWhere } : {}),
    });
  }
  if (!canonicalViews.some((v) => v.kind === 'detail') && resolvedInspectorFields.length > 0) {
    addUniqueView({
      id: slugifyId(`${rawId}-detail`, 'primary-detail'),
      title: `${primaryOt.displayName || primaryOt.apiName}详情`,
      kind: 'detail',
      objectType: primaryOt.apiName,
      columns: resolvedInspectorFields,
    });
  }
  for (const actName of boundActions) {
    if (!canonicalViews.some((v) => v.kind === 'action_form' && v.action === actName)) {
      const actDef = actionTypesByName.get(actName);
      addUniqueView({
        id: slugifyId(`act-${actName}`, 'action-form'),
        title: actDef?.description ? `${actName} · ${actDef.description.slice(0, 24)}` : actName,
        kind: 'action_form',
        objectType: primaryOt.apiName,
        action: actName,
      });
    }
  }

  if (canonicalViews.length === 0) {
    warnings.push('未声明子视图，已自动生成默认对象列表视图。');
  }

  const previewActions: NormalizedWorkshopViewSpec['previewActions'] = {};
  for (const actName of boundActions) {
    const actDef = actionTypesByName.get(actName);
    if (!actDef) continue;
    previewActions[actName] = {
      name: actDef.apiName,
      ...(actDef.description ? { description: actDef.description } : {}),
      parameters: actDef.parameters,
      objectInputs: Object.entries(actDef.objectParameters)
        .filter(([, targetType]) => targetType === primaryOt.apiName)
        .map(([paramName]) => paramName),
    };
  }

  const normalizedViewSpec: NormalizedWorkshopViewSpec = {
    id: rawId,
    title,
    version,
    ...(description ? { description } : {}),
    objectType: primaryOt.apiName,
    columns: resolvedColumns,
    inspectorFields: resolvedInspectorFields,
    filters,
    where: topWhere,
    kpis,
    actions: boundActions,
    views: canonicalViews,
    previewActions,
  };

  const metricViews = canonicalViews.filter((v) => v.kind === 'metric');
  const diffEntries: Array<{ op: 'add'; kind: string; name: string; detail: string }> = [
    ...metricViews.map((m) => ({
      op: 'add' as const,
      kind: 'kpi',
      name: m.title,
      detail: `${m.objectType}${m.where && Object.keys(m.where).length ? ` (${JSON.stringify(m.where)})` : ''}`,
    })),
    ...canonicalViews
      .filter((v) => v.kind !== 'metric' && v.kind !== 'action_form')
      .map((v) => ({
        op: 'add' as const,
        kind: v.kind,
        name: `${v.title} (${v.id})`,
        detail: `${v.objectType} · 列 [${(v.columns ?? []).join(', ')}]`,
      })),
    ...boundActions.map((act) => ({
      op: 'add' as const,
      kind: 'action',
      name: act,
      detail: `绑定到 ${primaryOt.apiName}`,
    })),
  ];

  const diffSummary = {
    kind: 'workshop_view',
    id: rawId,
    title,
    version,
    object_type: primaryOt.apiName,
    views_count: canonicalViews.length,
    kpi_count: metricViews.length,
    columns_count: resolvedColumns.length,
    filters_count: filters.length,
    actions_count: boundActions.length,
    summary: `Workshop 视图「${title}」(${rawId}@${version}) → ${primaryOt.apiName}（${metricViews.length} 项 KPI，${canonicalViews.length} 个视图，${boundActions.length} 项绑定操作）`,
    entries: diffEntries,
  };

  return {
    ok: true,
    errors: [],
    warnings,
    diffSummary,
    normalizedViewSpec,
  };
}

function fetchLocalFoundryOntology(
  req: Request,
  ontology: string | undefined,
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

  const queryPath = ontology ? `/ontology?ontology=${encodeURIComponent(ontology)}` : '/ontology';
  const authHeader = readSingleHeader(req, 'authorization');
  const cookieHeader = readSingleHeader(req, 'cookie');
  const hostHeader = readSingleHeader(req, 'host') ?? `127.0.0.1:${localPort}`;
  const headers: Record<string, string> = {
    Host: hostHeader,
    Accept: 'application/json',
  };
  if (authHeader) {
    headers.Authorization = authHeader;
  } else if (cookieHeader) {
    headers.Cookie = cookieHeader;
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
        path: queryPath,
        method: 'GET',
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
            localReq.destroy(new Error('Foundry ontology response exceeded size bound'));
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
      finish({ status: 504, data: { error: '读取本地 Foundry 本体 Schema 超时。' } });
    });
    localReq.on('error', (error) => {
      finish({ status: 502, data: { error: `读取本地 Foundry 本体 Schema 失败：${error.message}` } });
    });
    localReq.end();
  });
}

const workshopValidateBodySchema = z.strictObject({
  viewSpec: z.unknown(),
  ontology: z.string().regex(SAFE_ONTOLOGY_NAME_RE, '本体名称格式无效。').optional(),
  organization: z.string().regex(SAFE_RESOURCE_ID, '组织标识格式无效。').optional(),
});

export interface AiFdeScopeFilter {
  requireEvolveTarget?: boolean;
  mcpServerId?: string;
  ontology?: string;
}

function readOptionalTrimmedString(obj: unknown, ...keys: string[]): string | undefined {
  if (!isPlainObject(obj)) return undefined;
  for (const key of keys) {
    const val = obj[key];
    if (typeof val === 'string' && val.trim()) return val.trim();
  }
  return undefined;
}

function readOptionalStringArray(obj: unknown, ...keys: string[]): string[] {
  if (!isPlainObject(obj)) return [];
  for (const key of keys) {
    const val = obj[key];
    if (Array.isArray(val)) {
      const items = val
        .filter((entry): entry is string => typeof entry === 'string' && entry.trim().length > 0)
        .map((entry) => entry.trim());
      if (items.length > 0) return items;
    }
  }
  return [];
}

export function extractRecordScopeMetadata(record: unknown): {
  mcpServerId?: string;
  mcpServerIds: string[];
  ontology?: string;
} {
  if (!isPlainObject(record)) return { mcpServerIds: [] };
  const metadata = isPlainObject(record.metadata) ? record.metadata : undefined;
  const context = isPlainObject(record.context) ? record.context : undefined;
  const target = isPlainObject(record.target) ? record.target : undefined;
  const artifact = isPlainObject(record.artifact) ? record.artifact : undefined;
  const inputSamples = isPlainObject(record.input_samples) ? record.input_samples : undefined;
  const workbenchCtx = isPlainObject(inputSamples?.workbench_context) ? inputSamples.workbench_context : undefined;

  const mcpServerId =
    readOptionalTrimmedString(record, 'mcp_server_id', 'mcpServerId') ??
    readOptionalTrimmedString(target, 'mcp_server_id', 'mcpServerId') ??
    readOptionalTrimmedString(metadata, 'mcp_server_id', 'mcpServerId') ??
    readOptionalTrimmedString(context, 'mcp_server_id', 'mcpServerId');

  const mcpServerIds =
    readOptionalStringArray(record, 'mcp_server_ids', 'mcpServerIds').length > 0
      ? readOptionalStringArray(record, 'mcp_server_ids', 'mcpServerIds')
      : readOptionalStringArray(metadata, 'mcp_server_ids', 'mcpServerIds');

  const ontology =
    readOptionalTrimmedString(record, 'target_ontology', 'targetOntology', 'ontology') ??
    readOptionalTrimmedString(target, 'target_ontology', 'targetOntology', 'ontology') ??
    readOptionalTrimmedString(metadata, 'target_ontology', 'targetOntology', 'ontology') ??
    readOptionalTrimmedString(context, 'target_ontology', 'targetOntology', 'ontology') ??
    readOptionalTrimmedString(artifact, 'target_ontology', 'targetOntology', 'ontology') ??
    readOptionalTrimmedString(workbenchCtx, 'target_ontology', 'targetOntology', 'ontology');

  return { mcpServerId, mcpServerIds, ontology };
}

export function matchesAiFdeScope(record: unknown, scope: AiFdeScopeFilter): boolean {
  if (!isPlainObject(record)) return false;
  if (scope.requireEvolveTarget && (!isPlainObject(record.target)
      || record.target.mcp_server_id !== scope.mcpServerId
      || (scope.ontology && record.target.target_ontology !== scope.ontology))) return false;
  const { mcpServerId, mcpServerIds, ontology } = extractRecordScopeMetadata(record);
  if (scope.mcpServerId) {
    if (mcpServerId && mcpServerId !== scope.mcpServerId) return false;
    if (!mcpServerId && mcpServerIds.length > 0 && !mcpServerIds.includes(scope.mcpServerId)) return false;
  }
  if (scope.ontology && ontology && ontology.toLowerCase() !== scope.ontology.toLowerCase()) {
    return false;
  }
  return true;
}

export function filterScopedAiFdeResponse(
  data: unknown,
  scope: AiFdeScopeFilter,
  arrayKeys: readonly string[] = ['items', 'proposals', 'sessions'],
): unknown {
  if (!scope.mcpServerId && !scope.ontology) return data;
  if (Array.isArray(data)) {
    return data.filter((item) => matchesAiFdeScope(item, scope));
  }
  if (isPlainObject(data)) {
    for (const key of arrayKeys) {
      if (Array.isArray(data[key])) {
        return {
          ...data,
          [key]: (data[key] as unknown[]).filter((item) => matchesAiFdeScope(item, scope)),
        };
      }
    }
  }
  return data;
}

function mergeWithBuiltinModes(incoming: unknown[]): unknown[] {
  const byId = new Map<string, Record<string, unknown>>();
  for (const item of incoming) {
    if (isPlainObject(item) && typeof item.id === 'string' && item.id.trim()) {
      byId.set(item.id.trim(), item);
    }
  }
  const merged: unknown[] = AIFDE_MODES.map((builtin) => {
    const remote = byId.get(builtin.id);
    return remote ? { ...builtin, ...remote } : { ...builtin };
  });
  for (const item of incoming) {
    if (isPlainObject(item) && typeof item.id === 'string' && !AIFDE_MODE_ALLOWLIST.has(item.id.trim())) {
      merged.push(item);
    }
  }
  return merged;
}

export function mountWorkbenchAiFdeProxy(
  app: express.Express,
  principal: (req: Request) => Principal,
  options?: WorkbenchAiFdeProxyOptions,
) {
  const router = express.Router();
  const proposalCreators = new Map<string, string>();
  const sessionCreators = new Map<string, string>();
  const evolveRunCreators = new Map<string, string>();
  const inFlightApplies = new Set<string>();
  const reconcilingKeys = new Set<string>();

  const outboxStore: AiFdeApplyOutboxStore =
    options?.outboxStore
    ?? (options?.db ? new PgAiFdeApplyOutboxStore(options.db) : undefined)
    ?? (options?.outboxSqlitePath ? new SqliteAiFdeApplyOutboxStore(options.outboxSqlitePath) : undefined)
    ?? new InMemoryAiFdeApplyOutboxStore();

  const recordBoundedCreator = (store: Map<string, string>, id: string, owner: string) => {
    if (store.size >= MAX_CREATOR_TRACKING) {
      const oldest = store.keys().next().value;
      if (oldest !== undefined) store.delete(oldest);
    }
    store.set(id, owner);
  };

  const recordProposalCreator = (proposalId: string, owner: string) =>
    recordBoundedCreator(proposalCreators, proposalId, owner);
  const recordSessionCreator = (sessionId: string, owner: string) =>
    recordBoundedCreator(sessionCreators, sessionId, owner);
  const recordEvolveRunCreator = (runId: string, owner: string) =>
    recordBoundedCreator(evolveRunCreators, runId, owner);

  const extractResourceCreator = (record: unknown): string | undefined => {
    if (!isPlainObject(record)) return undefined;
    for (const key of ['created_by', 'creator_id', 'owner', 'user_id', 'actor'] as const) {
      if (typeof record[key] === 'string' && record[key]!.trim()) {
        return record[key]!.trim();
      }
    }
    if (isPlainObject(record.metadata)) {
      for (const key of ['created_by', 'foundry_actor', 'owner'] as const) {
        if (typeof record.metadata[key] === 'string' && record.metadata[key]!.trim()) {
          return record.metadata[key]!.trim();
        }
      }
    }
    return undefined;
  };

  const checkWorkbenchRbac = async (
    req: Request,
    config: ResolvedAiFdeConfig,
    ontology?: string,
  ): Promise<
    | { ok: true; role: string; canAuthorWorkflows: boolean; canPublishWorkflows: boolean }
    | { ok: false; status: number; error: string }
  > => {
    const targetOntology = ontology && SAFE_ONTOLOGY_NAME_RE.test(ontology) ? ontology : config.defaultOntology;
    const accessRes = await callFoundryService(
      req,
      'workbench_access',
      { ...(targetOntology ? { _ontology: targetOntology } : {}) },
      config.timeoutMs,
    );
    if (accessRes.status < 200 || accessRes.status >= 300 || !isPlainObject(accessRes.data)) {
      const msg =
        isPlainObject(accessRes.data) && typeof accessRes.data.error === 'string'
          ? accessRes.data.error
          : '无法验证当前账户的 Workbench RBAC 权限。';
      return {
        ok: false,
        status: accessRes.status === 401 || accessRes.status === 403 ? accessRes.status : 403,
        error: msg,
      };
    }
    const role = typeof accessRes.data.role === 'string' ? accessRes.data.role : 'member';
    return {
      ok: true,
      role,
      canAuthorWorkflows: accessRes.data.canAuthorWorkflows === true,
      canPublishWorkflows: accessRes.data.canPublishWorkflows === true,
    };
  };

  const hasExplicitReviewerRole = async (
    req: Request,
    config: ResolvedAiFdeConfig,
    ontology?: string,
  ): Promise<boolean> => {
    const rbac = await checkWorkbenchRbac(req, config, ontology);
    return rbac.ok && (rbac.role === 'admin' || rbac.canPublishWorkflows);
  };

  const sanitizeSpoofableCreatorFields = (payload: Record<string, unknown>): void => {
    for (const key of ['created_by', 'creator_id', 'owner', 'user_id', 'actor'] as const) {
      delete payload[key];
    }
  };

  const sanitizeSpoofableCreatorMetadata = (rawMeta: unknown): Record<string, unknown> => {
    const meta = isPlainObject(rawMeta) ? { ...rawMeta } : {};
    for (const key of ['created_by', 'creator_id', 'owner', 'user_id', 'actor', 'foundry_actor'] as const) {
      delete meta[key];
    }
    return meta;
  };

  const filterOwnedItems = (
    data: unknown,
    actorOwner: string,
    arrayKeys: readonly string[],
    trackedCreators: ReadonlyMap<string, string>,
  ): unknown => {
    const matchesOwner = (item: unknown): boolean => {
      if (!isPlainObject(item)) return false;
      const itemId = typeof item.id === 'string' ? item.id : undefined;
      const creator = extractResourceCreator(item) ?? (itemId ? trackedCreators.get(itemId) : undefined);
      return creator !== undefined && creator === actorOwner;
    };
    if (Array.isArray(data)) {
      return data.filter(matchesOwner);
    }
    if (isPlainObject(data)) {
      for (const key of arrayKeys) {
        if (Array.isArray(data[key])) {
          return {
            ...data,
            [key]: (data[key] as unknown[]).filter(matchesOwner),
          };
        }
      }
    }
    return data;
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

  const readFoundryOntology = (
    req: Request,
    ontology: string | undefined,
    timeoutMs: number,
  ): Promise<OntologyServiceInvocationResult> => {
    if (options?.fetchOntologyDocument) {
      return options.fetchOntologyDocument(req, ontology);
    }
    return fetchLocalFoundryOntology(req, ontology, timeoutMs);
  };

  const getConfig = () => resolveAiFdeConfig(options);

  router.use((req, res, next) => {
    res.setHeader('Cache-Control', 'no-store');
    res.setHeader('X-Content-Type-Options', 'nosniff');
    const rawPathOnly = (req.originalUrl ?? req.url).split('?')[0] ?? '';
    let decodedPath: string;
    try {
      decodedPath = decodeURIComponent(rawPathOnly);
    } catch {
      res.status(400).json({ error: 'Invalid percent-encoding in AI FDE request path', code: 'INVALID_INPUT' });
      return;
    }
    if (hasPathTraversal(rawPathOnly) || hasPathTraversal(decodedPath)) {
      res.status(400).json({ error: 'Invalid AI FDE request path', code: 'INVALID_INPUT' });
      return;
    }
    if (hasForbiddenUrlOverride(req)) {
      res.status(400).json({ error: 'Arbitrary upstream URL overrides are forbidden', code: 'INVALID_INPUT' });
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

  // Agents authenticates the ingress peer and resolves membership from this subject.
  // Never pass browser-supplied identity or roles through the shared operator bridge.
  const evolveSubject = (path: string, actor: Principal): Record<string, string> =>
    path.startsWith('/api/evolve/') ? { 'X-Mdn-Agents-Subject': actor.owner } : {};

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
      transformSuccessJson?: (data: unknown) => unknown;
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
      ...evolveSubject(opts.apiPath, opts.actor),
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
          if (opts.transformSuccessJson) {
            parsed = opts.transformSuccessJson(parsed);
          }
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

  // Several Workbench clients can share an owner. Only the authenticated client
  // ID may select the dedicated bearer. It is never used for chat or approval.
  const evolveBinding = (req: Request, config: ResolvedAiFdeConfig) => {
    const env = options?.env ?? process.env;
    const token = foundryEnv('AIFDE_EVOLVE_TOKEN', env);
    const clientId = foundryEnv('AIFDE_EVOLVE_CLIENT_ID', env);
    if (token === undefined && clientId === undefined) {
      return { access: 'legacy' as const };
    }
    if (!config.evolveMcpServerId || !token || !/^[a-zA-Z0-9._~+/-]+=*$/.test(token)
        || !clientId || /[\s\x00-\x1F\x7F]/.test(clientId)
        || constantTimeEqualStrings(token, extractBearerToken(config.operatorToken))
        || constantTimeEqualStrings(token, extractBearerToken(config.reviewerToken))) {
      return { access: 'invalid' as const };
    }
    if (principal(req).clientId !== clientId) return { access: 'forbidden' as const };
    return { access: 'paired' as const, token };
  };

  router.get('/status', async (req, res) => {
    const config = getConfig();
    const { access } = evolveBinding(req, config);
    const fleetDefaults = access === 'invalid' || access === 'forbidden'
      ? { evolveMcpServerId: null, evolveAccess: access }
      : {
          ...(config.evolveMcpServerId !== undefined ? { evolveMcpServerId: config.evolveMcpServerId } : {}),
          ...(access === 'paired' ? { evolveCatalog: true } : {}),
        };
    if (!config.configured || !config.baseUrl) {
      res.json({
        configured: false,
        healthy: false,
        mode: 'local_foundry_only',
        ...(config.configError ? { configError: config.configError } : {}),
        capabilities: [...LOCAL_CAPABILITIES],
        defaults: {
          mcpServerId: config.defaultMcpServerId ?? null,
          ...fleetDefaults,
          ontology: config.defaultOntology ?? null,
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
        ...fleetDefaults,
        ontology: config.defaultOntology ?? null,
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
            res.json({ modes: mergeWithBuiltinModes(parsed), source: 'mdn_agents' });
            return;
          }
          if (parsed && typeof parsed === 'object') {
            const obj = parsed as Record<string, unknown>;
            res.json({
              ...obj,
              ...(Array.isArray(obj.modes) ? { modes: mergeWithBuiltinModes(obj.modes) } : {}),
              source: 'mdn_agents',
            });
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

  /**
   * Isolated pure-function compilation & unit test sandbox (worker_threads + QuickJS WASM,
   * zero host I/O, zero production write; requires explicit feature gate + ontology:write + edit_definition).
   */
  router.post('/functions/sandbox-test', async (req, res) => {
    const config = getConfig();
    if (!config.functionSandboxEnabled) {
      res.status(403).json({
        ok: false,
        compiled: false,
        code: 'function_sandbox_disabled',
        error: '函数沙箱测试未启用（需要显式开启 FOUNDRY_AIFDE_FUNCTION_SANDBOX_ENABLED=true）。',
      });
      return;
    }
    const actor = principal(req);
    if (!actor.scopes.includes('ontology:write')) {
      res.status(403).json({
        ok: false,
        compiled: false,
        code: 'insufficient_scope',
        error: '运行函数沙箱测试需要 ontology:write 权限。',
      });
      return;
    }
    const requestedOntology =
      isPlainObject(req.body) && typeof req.body.ontology === 'string' && SAFE_ONTOLOGY_NAME_RE.test(req.body.ontology.trim())
        ? req.body.ontology.trim()
        : config.defaultOntology;
    const rbac = await checkWorkbenchRbac(req, config, requestedOntology);
    if (!rbac.ok || !rbac.canAuthorWorkflows) {
      res.status(403).json({
        ok: false,
        compiled: false,
        code: 'forbidden',
        error: '运行函数沙箱测试需要 ontology:write 与 edit_definition 权限。',
      });
      return;
    }

    const parsed = functionSandboxTestSchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        ok: false,
        compiled: false,
        code: 'invalid_sandbox_request',
        error: parsed.error.issues[0]?.message ?? '沙箱测试请求参数无效。',
        issues: parsed.error.issues.map((i) => ({ path: i.path.join('.'), message: i.message })),
      });
      return;
    }
    const result = await verifyFunctionInQuickJsSandbox(parsed.data);
    if (result.securityRejected) {
      res.status(400).json({
        ok: false,
        compiled: false,
        code: 'unsafe_function_source',
        error: result.diagnostics[0]?.error ?? '函数源码包含受限全局对象或危险导入，已拒绝在沙箱执行。',
        passedCount: result.passedCount,
        failedCount: result.failedCount,
        totalCount: result.totalCount,
        diagnostics: result.diagnostics,
        sourceDigest: result.sourceDigest,
      });
      return;
    }
    res.status(200).json({
      ok: result.ok,
      compiled: result.compiled,
      passedCount: result.passedCount,
      failedCount: result.failedCount,
      totalCount: result.totalCount,
      diagnostics: result.diagnostics,
      sourceDigest: result.sourceDigest,
    });
  });

  /**
   * Strictly read-only Workshop SolutionView validator against the live Ontology's real
   * objectTypes, properties, and actionTypes (ZERO persistence / ZERO mutations).
   */
  router.post('/workshop/validate-view', async (req, res) => {
    const config = getConfig();
    const parsed = workshopValidateBodySchema.safeParse(req.body);
    if (!parsed.success) {
      res.status(400).json({
        ok: false,
        code: 'invalid_validate_view_request',
        error: parsed.error.issues[0]?.message ?? '视图校验请求参数无效。',
        errors: parsed.error.issues.map((i) => ({
          path: i.path.join('.') || 'body',
          code: 'invalid_request',
          message: i.message,
        })),
        warnings: [],
        diffSummary: null,
        normalizedViewSpec: null,
      });
      return;
    }
    const ontologyRes = await readFoundryOntology(req, parsed.data.ontology, config.timeoutMs);
    if (ontologyRes.status < 200 || ontologyRes.status >= 300 || !isPlainObject(ontologyRes.data)) {
      const errMsg =
        isPlainObject(ontologyRes.data) && typeof ontologyRes.data.error === 'string'
          ? ontologyRes.data.error
          : '无法读取当前实时本体定义以校验 Workshop 视图。';
      res.status(ontologyRes.status >= 400 && ontologyRes.status < 500 ? ontologyRes.status : 502).json({
        ok: false,
        code: 'foundry_ontology_unavailable',
        error: errMsg,
        errors: [{ path: 'ontology', code: 'foundry_ontology_unavailable', message: errMsg }],
        warnings: [],
        diffSummary: null,
        normalizedViewSpec: null,
      });
      return;
    }
    const result = validateWorkshopViewAgainstOntology(parsed.data.viewSpec, ontologyRes.data);
    res.status(200).json(result);
  });

  const resolveListScope = (
    req: Request,
    config: ResolvedAiFdeConfig,
  ):
    | { ok: true; mcpServerId?: string; ontology?: string }
    | { ok: false; error: string } => {
    let mcpServerId: string | undefined;
    if (typeof req.query.mcp_server_id === 'string' && req.query.mcp_server_id.trim()) {
      const serverId = assertValidResourceId(req.query.mcp_server_id.trim());
      if (!serverId) {
        return { ok: false, error: '无效的 mcp_server_id 参数。' };
      }
      mcpServerId = serverId;
    } else if (config.defaultMcpServerId) {
      mcpServerId = config.defaultMcpServerId;
    }

    const rawOntology =
      typeof req.query.target_ontology === 'string' && req.query.target_ontology.trim()
        ? req.query.target_ontology.trim()
        : typeof req.query.ontology === 'string' && req.query.ontology.trim()
          ? req.query.ontology.trim()
          : undefined;
    let ontology: string | undefined;
    if (rawOntology !== undefined) {
      if (!SAFE_ONTOLOGY_NAME_RE.test(rawOntology)) {
        return { ok: false, error: '无效的 target_ontology 参数。' };
      }
      ontology = rawOntology;
    } else if (config.defaultOntology) {
      ontology = config.defaultOntology;
    }

    return { ok: true, mcpServerId, ontology };
  };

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
    const scope = resolveListScope(req, config);
    if (!scope.ok) {
      res.status(400).json({ error: scope.error });
      return;
    }
    if (scope.mcpServerId) {
      search.set('mcp_server_id', scope.mcpServerId);
    }
    if (scope.ontology) {
      search.set('target_ontology', scope.ontology);
    }
    const reviewerHeader = readSingleHeader(req, 'x-reviewer-authorization');
    const authHeader = reviewerHeader !== undefined
      ? normalizeBearerHeader(reviewerHeader)
      : resolveOperatorAuthHeader(req, config);
    if (reviewerHeader !== undefined && !authHeader) {
      res.status(400).json({ error: 'X-Reviewer-Authorization 格式无效。' });
      return;
    }
    const actor = principal(req);
    // Only skip local ownership filtering when upstream authenticates a caller-supplied
    // X-Reviewer-Authorization token (never forwarding config.operatorToken) or when
    // authenticated Foundry Workbench RBAC grants reviewer/admin permissions.
    const isReviewer = config.operatorToken
      ? (reviewerHeader !== undefined || (await hasExplicitReviewerRole(req, config, scope.ontology)))
      : true;
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: '/api/fde/proposals',
      searchParams: search,
      authHeader,
      actor,
      transformSuccessJson: (data) => {
        const scoped = filterScopedAiFdeResponse(data, { mcpServerId: scope.mcpServerId, ontology: scope.ontology }, [
          'items',
          'proposals',
        ]);
        if (config.operatorToken && !isReviewer) {
          return filterOwnedItems(scoped, actor.owner, ['items', 'proposals'], proposalCreators);
        }
        return scoped;
      },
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
    const actor = principal(req);
    if (config.operatorToken && reviewerHeader === undefined) {
      const read = await fetchUpstreamJson(config, {
        method: 'GET',
        apiPath: `/api/fde/proposals/${id}`,
        authHeader,
        actor,
      });
      if (!read.ok) {
        res.status(read.status).json({ error: read.error, code: read.code });
        return;
      }
      const proposalObj = isPlainObject(read.data) && isPlainObject(read.data.proposal)
        ? read.data.proposal
        : read.data;
      const creator = extractResourceCreator(proposalObj) ?? proposalCreators.get(id);
      const scopeMeta = extractRecordScopeMetadata(proposalObj);
      if (creator !== actor.owner && !(await hasExplicitReviewerRole(req, config, scopeMeta.ontology))) {
        res.status(403).json({ error: '仅提案发起人或具备审阅权限的角色可查看该提案。', code: 'forbidden' });
        return;
      }
      res.status(read.status).json(read.data);
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: `/api/fde/proposals/${id}`,
      authHeader,
      actor,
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
    const inferredScope = extractRecordScopeMetadata(payload);
    const resolvedOntology =
      inferredScope.ontology && SAFE_ONTOLOGY_NAME_RE.test(inferredScope.ontology)
        ? inferredScope.ontology
        : config.defaultOntology;
    if (resolvedOntology) {
      if (!payload.target_ontology) payload.target_ontology = resolvedOntology;
      if (!payload.ontology) payload.ontology = resolvedOntology;
    }
    const actor = principal(req);
    if (config.operatorToken) {
      sanitizeSpoofableCreatorFields(payload);
    }
    if (resolvedOntology || payload.mcp_server_id || config.operatorToken) {
      const existingMeta = config.operatorToken
        ? sanitizeSpoofableCreatorMetadata(payload.metadata)
        : (isPlainObject(payload.metadata) ? payload.metadata : {});
      payload.metadata = {
        ...existingMeta,
        ...(resolvedOntology && !existingMeta.target_ontology ? { target_ontology: resolvedOntology } : {}),
        ...(resolvedOntology && !existingMeta.ontology ? { ontology: resolvedOntology } : {}),
        ...(typeof payload.mcp_server_id === 'string' && !existingMeta.mcp_server_id
          ? { mcp_server_id: payload.mcp_server_id }
          : {}),
        ...(config.operatorToken ? { created_by: actor.owner } : {}),
      };
    }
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
      extraHeaders?: Record<string, string>;
    },
  ): Promise<
    | { ok: true; status: number; data: unknown; rawText: string }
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
      ...(opts.extraHeaders ?? {}),
      ...evolveSubject(opts.apiPath, opts.actor),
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
      return { ok: true, status: upstream.status, data: parsed, rawText };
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
    artifactDigest: string,
    receiptPayload: Record<string, unknown>,
    authHeader: string | undefined,
    actor: Principal,
    idempotencyKey?: string,
  ): Promise<{ recorded: boolean; endpoint: 'apply-receipt' | null; status?: number; error?: string }> => {
    const extraHeaders = idempotencyKey
      ? { 'Idempotency-Key': idempotencyKey, 'X-Idempotency-Key': idempotencyKey }
      : undefined;
    // Keep the stored payload and its identity stable, including rows written by
    // older gateways. Translate the digest field on every delivery attempt.
    const { artifact_digest: storedDigest, ...receipt } = receiptPayload;
    if (storedDigest !== artifactDigest || (receipt.outcome !== 'applied' && receipt.outcome !== 'execution_failed')) {
      return { recorded: false, endpoint: null, error: 'Invalid Foundry apply receipt' };
    }
    const result = JSON.parse(JSON.stringify(receipt.result ?? null));
    const confirmsReceipt = (data: unknown): boolean => {
      if (!isPlainObject(data) || data.id !== proposalId) return false;
      const executionReceipt = data.execution_receipt;
      if (!isPlainObject(executionReceipt)) return false;
      const statusAccepted =
        data.status === receipt.outcome ||
        (receipt.outcome === 'applied' &&
          data.status === 'awaiting_verification' &&
          (executionReceipt.verification_status === 'awaiting_verification' ||
            executionReceipt.verification_status === 'verification_mismatch'));
      if (!statusAccepted) return false;
      return executionReceipt.outcome === receipt.outcome
        && executionReceipt.digest_verified === true
        && executionReceipt.artifact_digest === artifactDigest
        && executionReceipt.expected_artifact_digest === artifactDigest
        && isDeepStrictEqual(executionReceipt.result, result);
    };
    const proposalPath = `/api/fde/proposals/${proposalId}`;
    const primary = await fetchUpstreamJson(config, {
      method: 'POST',
      apiPath: `${proposalPath}/apply-receipt`,
      body: { ...receipt, expected_artifact_digest: artifactDigest },
      authHeader,
      actor,
      extraHeaders,
    });
    if (primary.ok && confirmsReceipt(primary.data)) {
      return { recorded: true, endpoint: 'apply-receipt', status: primary.status };
    }
    if (primary.ok || primary.status === 409) {
      // The write may have committed before the response was lost. Agents rejects
      // a repeated POST, so reconcile by reading the same immutable receipt.
      const readback = await fetchUpstreamJson(config, {
        method: 'GET',
        apiPath: proposalPath,
        authHeader,
        actor,
      });
      if (readback.ok && confirmsReceipt(readback.data)) {
        return { recorded: true, endpoint: 'apply-receipt', status: readback.status };
      }
    }
    return {
      recorded: false,
      endpoint: null,
      status: primary.status,
      error: primary.ok ? 'Agents did not confirm the matching apply receipt' : `HTTP ${primary.status}: ${primary.error}`,
    };
  };

  const finalizeAppliedProposal = async (params: {
    proposalId: string;
    artifactKind: AiFdeApplyArtifactKind;
    artifactDigest: string;
    baseReleaseDigest: string;
    appliedBy: string;
    approvedBy: string;
    appliedAt: string;
    resultObj: Record<string, unknown>;
    receiptPayload: Record<string, unknown>;
    config: ResolvedAiFdeConfig;
    operatorAuth: string | undefined;
    actor: Principal;
  }) => {
    const idempotencyKey = buildApplyReceiptIdempotencyKey(params.proposalId, params.artifactDigest);

    // 1. Durably persist outbox row immediately after local apply success BEFORE returning or delivering upstream!
    await outboxStore.recordApplied({
      proposalId: params.proposalId,
      artifactDigest: params.artifactDigest,
      artifactKind: params.artifactKind,
      appliedBy: params.appliedBy,
      applyResult: params.resultObj,
      receiptPayload: params.receiptPayload,
      idempotencyKey,
      appliedAt: params.appliedAt,
    });

    // 2. Attempt immediate upstream receipt delivery with deterministic idempotency key.
    const rec = await recordApplyReceiptUpstream(
      params.config,
      params.proposalId,
      params.artifactDigest,
      params.receiptPayload,
      params.operatorAuth,
      params.actor,
      idempotencyKey,
    );

    if (rec.recorded) {
      const updated = await outboxStore.markRecorded(params.proposalId, params.artifactDigest, rec.endpoint);
      return {
        ok: true,
        proposalId: params.proposalId,
        outcome: 'applied' as const,
        artifactKind: params.artifactKind,
        artifactDigest: params.artifactDigest,
        baseReleaseDigest: params.baseReleaseDigest,
        appliedBy: params.appliedBy,
        approvedBy: params.approvedBy,
        appliedAt: params.appliedAt,
        result: params.resultObj,
        receipt: params.receiptPayload,
        receiptRecorded: true,
        receiptStatus: updated?.receiptStatus ?? ('recorded' as const),
        receiptEndpoint: rec.endpoint,
        receiptIdempotencyKey: idempotencyKey,
        outboxPersisted: true,
        outboxBackend: outboxStore.backend,
      };
    }

    const failed = await outboxStore.markAttemptFailed(
      params.proposalId,
      params.artifactDigest,
      rec.error ?? `Upstream apply-receipt delivery failed (HTTP ${rec.status ?? 502})`,
      {
        baseBackoffMs: options?.outboxBaseBackoffMs,
        maxBackoffMs: options?.outboxMaxBackoffMs,
        maxAttemptsBeforeFailedRetryable: options?.outboxMaxAttemptsBeforeFailedRetryable,
      },
    );
    return {
      ok: true,
      proposalId: params.proposalId,
      outcome: 'applied' as const,
      artifactKind: params.artifactKind,
      artifactDigest: params.artifactDigest,
      baseReleaseDigest: params.baseReleaseDigest,
      appliedBy: params.appliedBy,
      approvedBy: params.approvedBy,
      appliedAt: params.appliedAt,
      result: params.resultObj,
      receipt: params.receiptPayload,
      receiptRecorded: false,
      receiptStatus: failed?.receiptStatus ?? ('pending' as const),
      receiptEndpoint: null,
      receiptIdempotencyKey: idempotencyKey,
      attemptCount: failed?.attemptCount ?? 1,
      nextRetryAt: failed?.nextRetryAt ?? null,
      lastError: failed?.lastError ?? rec.error ?? null,
      outboxPersisted: true,
      outboxBackend: outboxStore.backend,
    };
  };

  const reconcileApplyOutbox = async (params: {
    config: ResolvedAiFdeConfig;
    authHeader: string | undefined;
    actor: Principal;
    dueOnly: boolean;
    proposalId?: string;
    appliedBy?: string;
    limit?: number;
  }) => {
    const candidates = await outboxStore.listRetryable({
      dueOnly: params.dueOnly,
      proposalId: params.proposalId,
      appliedBy: params.appliedBy,
      limit: params.limit ?? 50,
    });
    let attempted = 0;
    let recorded = 0;
    let failed = 0;
    const results: Array<{
      proposalId: string;
      artifactDigest: string;
      receiptStatus: AiFdeApplyReceiptStatus;
      attemptCount: number;
      receiptEndpoint: 'apply-receipt' | 'continue' | null;
      nextRetryAt: string | null;
      lastError: string | null;
    }> = [];

    for (const row of candidates) {
      const lockKey = `${row.proposalId}:${row.artifactDigest}`;
      if (reconcilingKeys.has(lockKey)) continue;
      reconcilingKeys.add(lockKey);
      attempted += 1;
      try {
        const rec = await recordApplyReceiptUpstream(
          params.config,
          row.proposalId,
          row.artifactDigest,
          row.receiptPayload,
          params.authHeader,
          params.actor,
          row.idempotencyKey,
        );
        if (rec.recorded) {
          const updated = await outboxStore.markRecorded(row.proposalId, row.artifactDigest, rec.endpoint);
          recorded += 1;
          results.push({
            proposalId: row.proposalId,
            artifactDigest: row.artifactDigest,
            receiptStatus: updated?.receiptStatus ?? 'recorded',
            attemptCount: updated?.attemptCount ?? row.attemptCount + 1,
            receiptEndpoint: updated?.receiptEndpoint ?? rec.endpoint,
            nextRetryAt: null,
            lastError: null,
          });
        } else {
          const updated = await outboxStore.markAttemptFailed(
            row.proposalId,
            row.artifactDigest,
            rec.error ?? `Upstream apply-receipt delivery failed (HTTP ${rec.status ?? 502})`,
            {
              baseBackoffMs: options?.outboxBaseBackoffMs,
              maxBackoffMs: options?.outboxMaxBackoffMs,
              maxAttemptsBeforeFailedRetryable: options?.outboxMaxAttemptsBeforeFailedRetryable,
            },
          );
          failed += 1;
          results.push({
            proposalId: row.proposalId,
            artifactDigest: row.artifactDigest,
            receiptStatus: updated?.receiptStatus ?? 'pending',
            attemptCount: updated?.attemptCount ?? row.attemptCount + 1,
            receiptEndpoint: null,
            nextRetryAt: updated?.nextRetryAt ?? null,
            lastError: updated?.lastError ?? rec.error ?? null,
          });
        }
      } finally {
        reconcilingKeys.delete(lockKey);
      }
    }

    const summary = await outboxStore.summary(
      params.appliedBy !== undefined ? { appliedBy: params.appliedBy } : undefined,
    );
    return {
      attempted,
      recorded,
      failed,
      summary,
      results,
    };
  };

  // Lightweight periodic background reconciler for pending/failed_retryable apply receipts (unref'd).
  const reconcileIntervalMs = options?.outboxReconcileIntervalMs ?? 30_000;
  if (reconcileIntervalMs > 0) {
    let periodicInFlight = false;
    const timer = setInterval(() => {
      if (periodicInFlight) return;
      const cfg = getConfig();
      if (!cfg.configured || !cfg.baseUrl || !cfg.operatorToken) return;
      periodicInFlight = true;
      void reconcileApplyOutbox({
        config: cfg,
        authHeader: normalizeBearerHeader(cfg.operatorToken),
        actor: { owner: 'system:aifde-outbox-reconciler', scopes: ['ontology:write'] },
        dueOnly: true,
        limit: 20,
      })
        .catch(() => {
          // Best-effort background reconciliation; transient DB/shutdown/network errors retry next tick.
        })
        .finally(() => {
          periodicInFlight = false;
        });
    }, Math.max(200, reconcileIntervalMs));
    timer.unref();
  }

  /**
   * Read-only inspection endpoint for the durable cross-repo apply receipt outbox.
   * Scoped to the authenticated actor/owner (or all owners for explicit admin RBAC with `?all_owners=true`).
   */
  router.get('/apply-outbox', async (req, res) => {
    const config = getConfig();
    const actor = principal(req);
    if (!actor.scopes.includes('ontology:read') && !actor.scopes.includes('ontology:write')) {
      res.status(403).json({ error: '读取 apply-outbox 需要 ontology:read 权限。', code: 'insufficient_scope' });
      return;
    }
    const rbac = await checkWorkbenchRbac(req, config);
    if (!rbac.ok) {
      res.status(rbac.status).json({ error: rbac.error, code: 'forbidden' });
      return;
    }
    const wantsAllOwners = req.query.all_owners === 'true' || req.query.scope === 'all';
    if (wantsAllOwners && rbac.role !== 'admin' && !rbac.canPublishWorkflows) {
      res.status(403).json({ error: '仅管理员可跨账户查看 apply-outbox。', code: 'forbidden' });
      return;
    }
    const appliedByFilter = wantsAllOwners ? undefined : actor.owner;

    const rawStatus = typeof req.query.status === 'string' && req.query.status.trim() ? req.query.status.trim() : undefined;
    let statusFilter: AiFdeApplyReceiptStatus | undefined;
    if (rawStatus !== undefined) {
      if (!ALLOWED_OUTBOX_STATUSES.has(rawStatus as AiFdeApplyReceiptStatus)) {
        res.status(400).json({ error: '无效的 outbox 状态过滤参数（仅允许 pending / recorded / failed_retryable）。' });
        return;
      }
      statusFilter = rawStatus as AiFdeApplyReceiptStatus;
    }
    let proposalId: string | undefined;
    if (typeof req.query.proposal_id === 'string' && req.query.proposal_id.trim()) {
      const validId = assertValidResourceId(req.query.proposal_id.trim());
      if (!validId) {
        res.status(400).json({ error: '无效的 proposal_id 参数。' });
        return;
      }
      proposalId = validId;
    }
    const rawLimit = typeof req.query.limit === 'string' && req.query.limit.trim() ? Number(req.query.limit) : 100;
    if (!Number.isInteger(rawLimit) || rawLimit < 1 || rawLimit > 200) {
      res.status(400).json({ error: 'limit 必须是 1 到 200 之间的整数。' });
      return;
    }
    const [summary, items] = await Promise.all([
      outboxStore.summary(appliedByFilter !== undefined ? { appliedBy: appliedByFilter } : undefined),
      outboxStore.list({ status: statusFilter, proposalId, appliedBy: appliedByFilter, limit: rawLimit }),
    ]);
    res.status(200).json({
      ok: true,
      durable: outboxStore.durable,
      backend: outboxStore.backend,
      pendingCount: summary.unrecorded,
      recordedCount: summary.recorded,
      failedRetryableCount: summary.failedRetryable,
      summary,
      items,
    });
  });

  /**
   * On-demand reconciler endpoint to flush pending/retryable cross-repo apply receipts to MDN-Agents.
   * Requires ontology:write + edit_definition/admin RBAC and scopes rows to the authenticated actor/owner.
   */
  router.post('/apply-outbox/reconcile', async (req, res) => {
    const config = getConfig();
    const actor = principal(req);
    if (!actor.scopes.includes('ontology:write')) {
      res.status(403).json({ ok: false, error: '执行 apply-outbox reconcile 需要 ontology:write 权限。', code: 'insufficient_scope' });
      return;
    }
    const rbac = await checkWorkbenchRbac(req, config);
    if (!rbac.ok || (!rbac.canAuthorWorkflows && rbac.role !== 'admin' && !rbac.canPublishWorkflows)) {
      res.status(403).json({ ok: false, error: '执行 apply-outbox reconcile 需要 edit_definition 或管理员权限。', code: 'forbidden' });
      return;
    }
    if (!config.configured || !config.baseUrl) {
      res.status(503).json({
        ok: false,
        error: config.configError ?? 'AI FDE 桥接未配置（未设置 FOUNDRY_AIFDE_URL）。',
        code: 'aifde_not_configured',
        configured: false,
      });
      return;
    }
    const rawBody = req.body === undefined || req.body === '' ? {} : req.body;
    const parsed = reconcileOutboxBodySchema.safeParse(rawBody);
    if (!parsed.success) {
      res.status(400).json({
        ok: false,
        error: parsed.error.issues[0]?.message ?? 'reconcile 请求参数无效。',
        code: 'invalid_reconcile_request',
      });
      return;
    }
    if (parsed.data.allOwners && rbac.role !== 'admin' && !rbac.canPublishWorkflows) {
      res.status(403).json({ ok: false, error: '仅管理员可跨账户触发 apply-outbox reconcile。', code: 'forbidden' });
      return;
    }
    const appliedByFilter = parsed.data.allOwners ? undefined : actor.owner;
    const outcome = await reconcileApplyOutbox({
      config,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor,
      dueOnly: parsed.data.dueOnly,
      proposalId: parsed.data.proposalId,
      appliedBy: appliedByFilter,
      limit: parsed.data.limit,
    });
    res.status(200).json({
      ok: true,
      durable: outboxStore.durable,
      backend: outboxStore.backend,
      attempted: outcome.attempted,
      recorded: outcome.recorded,
      failed: outcome.failed,
      pendingCount: outcome.summary.unrecorded,
      recordedCount: outcome.summary.recorded,
      failedRetryableCount: outcome.summary.failedRetryable,
      summary: outcome.summary,
      results: outcome.results,
    });
  });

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
      // Pre-Flight 0 (Durable Replay Protection): Check durable `aifde_apply_outbox` FIRST before any
      // upstream fetch or local mutation so replays are deterministically rejected even across restarts!
      const existingOutbox = await outboxStore.findExisting(id, expectedArtifactDigest);
      if (existingOutbox) {
        if (existingOutbox.appliedBy !== actor.owner && !(await hasExplicitReviewerRole(req, config))) {
          res.status(403).json({
            error: '仅原落地操作人或具备审阅权限的角色可访问该提案落地状态。',
            code: 'forbidden',
          });
          return;
        }
        res.status(409).json({
          error: '该提案已完成受控落地，禁止重复执行（持久化防重放保护）。',
          code: 'proposal_already_applied',
          status: existingOutbox.receiptStatus === 'recorded' ? 'applied' : 'applied_pending_receipt',
          proposalId: existingOutbox.proposalId,
          artifactDigest: existingOutbox.artifactDigest,
          receiptStatus: existingOutbox.receiptStatus,
          appliedAt: existingOutbox.appliedAt,
          recordedAt: existingOutbox.recordedAt,
          attemptCount: existingOutbox.attemptCount,
          outboxDurable: outboxStore.durable,
          outboxBackend: outboxStore.backend,
        });
        return;
      }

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

      // Pre-Flight 1b: Enforce creator ownership (or explicit reviewer/admin role) before exposing/applying
      // proposals through a shared FOUNDRY_AIFDE_TOKEN.
      if (config.operatorToken) {
        const proposalOwner = extractResourceCreator(proposal) ?? proposalCreators.get(id);
        const proposalScope = extractRecordScopeMetadata(proposal);
        if (proposalOwner !== actor.owner && !(await hasExplicitReviewerRole(req, config, proposalScope.ontology))) {
          res.status(403).json({
            error: '仅提案发起人或具备审阅权限的角色可执行该提案受控落地。',
            code: 'forbidden',
          });
          return;
        }
      }

      // Pre-Flight 2: Verify proposal.status === 'approved' and reject replay of already-applied proposals.
      const proposalStatus = typeof proposal.status === 'string' ? proposal.status.trim() : '';
      const existingReceipt = proposal.execution_receipt ?? proposal.apply_receipt;
      if (
        proposalStatus === 'applied' ||
        proposalStatus === 'completed' ||
        (isPlainObject(existingReceipt) && existingReceipt.outcome === 'applied')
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
        !createdBy ||
        createdBy.toLowerCase() === approvedBy.toLowerCase() ||
        trackedCreator?.toLowerCase() === approvedBy.toLowerCase()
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
        (!constantTimeEqualStrings(recomputedDigest, expectedArtifactDigest) &&
          (proposal.id !== id || !matchesLegacyArtifactDigest(upstreamFetch.rawText, expectedArtifactDigest)))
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
      const rawArtifactOntology =
        typeof artifact.ontology === 'string' && artifact.ontology.trim()
          ? artifact.ontology.trim()
          : typeof artifact.target_ontology === 'string' && artifact.target_ontology.trim()
            ? artifact.target_ontology.trim()
            : typeof artifact.targetOntology === 'string' && artifact.targetOntology.trim()
              ? artifact.targetOntology.trim()
              : undefined;
      if (rawArtifactOntology) {
        if (!SAFE_ONTOLOGY_NAME_RE.test(rawArtifactOntology)) {
          res.status(400).json({ error: '产物中的目标本体名称格式无效。', code: 'invalid_ontology_name' });
          return;
        }
        targetOntology = rawArtifactOntology;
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
      if (!(SUPPORTED_AIFDE_APPLY_ARTIFACT_KINDS as readonly string[]).includes(artifactKind)) {
        res.status(400).json({
          error: `不支持的受控落地产物类型「${artifactKind || '未指定'}」，仅允许 pipeline_draft、ontology_branch、wasm_function、workshop_view 或 workflow_revision。`,
          code: 'unsupported_apply_artifact_kind',
          artifactKind: artifactKind || null,
        });
        return;
      }

      const appliedAt = new Date().toISOString();

      if (artifactKind === 'workflow_revision') {
        const workflowIdRaw = artifact.workflowId ?? artifact.workflow_id;
        const workflowId = typeof workflowIdRaw === 'string' ? workflowIdRaw.trim().toLowerCase() : '';
        if (!UUID_RE.test(workflowId)) {
          res.status(400).json({
            error: '工作流版本产物缺少合法的 UUID 格式 workflowId。',
            code: 'invalid_workflow_revision_artifact',
          });
          return;
        }
        const parsePositiveInt = (raw: unknown): number | undefined => {
          if (typeof raw === 'number' && Number.isInteger(raw) && raw > 0 && raw <= 2_147_483_647) return raw;
          if (typeof raw === 'string' && /^[1-9][0-9]{0,9}$/.test(raw.trim())) {
            const n = Number(raw.trim());
            if (Number.isInteger(n) && n > 0 && n <= 2_147_483_647) return n;
          }
          return undefined;
        };
        const baseRevision = parsePositiveInt(artifact.baseRevision ?? artifact.base_revision);
        if (baseRevision === undefined) {
          res.status(400).json({
            error: '工作流版本产物缺少合法的正整数 baseRevision。',
            code: 'invalid_workflow_revision_artifact',
          });
          return;
        }
        const rawCandidateRev = artifact.candidateRevision ?? artifact.candidate_revision;
        const candidateRevision = parsePositiveInt(rawCandidateRev);
        if (
          rawCandidateRev !== undefined &&
          rawCandidateRev !== null &&
          typeof rawCandidateRev === 'number' &&
          candidateRevision === undefined
        ) {
          res.status(400).json({
            error: '工作流版本产物中的 candidateRevision 不是有效的正整数。',
            code: 'invalid_workflow_revision_artifact',
          });
          return;
        }
        const rawStepConfig = artifact.candidateStepConfig ?? artifact.candidate_step_config;
        const candidateStepConfig = isPlainObject(rawStepConfig) ? rawStepConfig : undefined;
        if (candidateRevision === undefined && !candidateStepConfig) {
          res.status(400).json({
            error: '工作流版本产物必须提供 candidateRevision 或 candidateStepConfig。',
            code: 'invalid_workflow_revision_artifact',
          });
          return;
        }
        const targetTypeRaw = artifact.targetType ?? artifact.target_type;
        const targetType =
          typeof targetTypeRaw === 'string' && SAFE_ONTOLOGY_NAME_RE.test(targetTypeRaw.trim())
            ? targetTypeRaw.trim()
            : undefined;
        const expectedBodyDigest = extractOptionalSha256(
          artifact.candidateBodyDigest ?? artifact.candidate_body_digest ?? artifact.bodyDigest ?? artifact.body_digest,
        );
        const expectedConfigDigest = extractOptionalSha256(
          artifact.expectedConfigDigest ?? artifact.expected_config_digest ?? artifact.configDigest ?? artifact.config_digest,
        );

        // Fail-closed actor role check: publishing a workflow candidate requires manage_definition.
        if (accessRes.data.canPublishWorkflows !== true) {
          res.status(403).json({
            ok: false,
            proposalId: id,
            outcome: 'blocked',
            code: 'insufficient_workflow_publish_permission',
            error: '当前账户缺少发布工作流版本所需的 manage_definition / ontology:write 权限。',
          });
          return;
        }

        const publishPayload: Record<string, unknown> = {
          ...(targetOntology ? { _ontology: targetOntology } : {}),
          ...(targetOrganization ? { _organization: targetOrganization } : {}),
          workflowId,
          baseRevision,
          ...(candidateRevision !== undefined ? { candidateRevision } : {}),
          ...(candidateStepConfig ? { candidateStepConfig } : {}),
          ...(targetType ? { targetType } : {}),
          ...(expectedBodyDigest ? { expectedBodyDigest } : {}),
          ...(expectedConfigDigest ? { expectedConfigDigest } : {}),
          sourceRef: id,
        };
        const pubRes = await callFoundryService(req, 'publish_workflow_candidate', publishPayload, config.timeoutMs);
        if (pubRes.status < 200 || pubRes.status >= 300 || !isPlainObject(pubRes.data)) {
          const reason = isPlainObject(pubRes.data) && typeof pubRes.data.reason === 'string' ? pubRes.data.reason : '';
          const errMsg =
            isPlainObject(pubRes.data) && typeof pubRes.data.error === 'string'
              ? pubRes.data.error
              : `Foundry publish_workflow_candidate 执行失败（HTTP ${pubRes.status}）。`;
          const isStaleBase = reason === 'stale_base' || /stale/i.test(errMsg);
          const failureReason = isStaleBase ? 'stale_base' : (reason || 'publish_failed');
          const failedReceipt = {
            outcome: 'execution_failed' as const,
            failure_reason: failureReason,
            artifact_digest: expectedArtifactDigest,
            base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
            applied_by: actor.owner,
            approved_by: approvedBy,
            applied_at: appliedAt,
            workflow_id: workflowId,
            base_revision: baseRevision,
            ...(candidateRevision !== undefined ? { candidate_revision: candidateRevision } : {}),
            ...(parsed.data.note ? { note: parsed.data.note } : {}),
            result: {
              workflow_id: workflowId,
              workflowId,
              base_revision: baseRevision,
              baseRevision,
              ...(candidateRevision !== undefined
                ? { candidate_revision: candidateRevision, candidateRevision }
                : {}),
              reason: failureReason,
            },
            error: errMsg,
          };
          const rec = await recordApplyReceiptUpstream(config, id, expectedArtifactDigest, failedReceipt, operatorAuth, actor);
          res.status(pubRes.status >= 400 && pubRes.status < 600 ? pubRes.status : 502).json({
            ok: false,
            proposalId: id,
            outcome: 'execution_failed',
            code: isStaleBase ? 'stale_base' : 'foundry_publish_workflow_candidate_failed',
            reason: failureReason,
            error: errMsg,
            workflowId,
            baseRevision,
            ...(candidateRevision !== undefined ? { candidateRevision } : {}),
            artifactDigest: expectedArtifactDigest,
            receiptRecorded: rec.recorded,
          });
          return;
        }

        const publishedRev =
          parsePositiveInt(pubRes.data.publishedRevision ?? pubRes.data.candidateRevision) ?? candidateRevision ?? baseRevision;
        const resolvedCandidateRev = parsePositiveInt(pubRes.data.candidateRevision) ?? publishedRev;
        const bodyDigest = typeof pubRes.data.bodyDigest === 'string' ? pubRes.data.bodyDigest : undefined;
        const configDigest = typeof pubRes.data.configDigest === 'string' ? pubRes.data.configDigest : undefined;
        const configurationDigest =
          typeof pubRes.data.configurationDigest === 'string' ? pubRes.data.configurationDigest : undefined;
        const publishedTarget = typeof pubRes.data.targetType === 'string' ? pubRes.data.targetType : targetType;
        const publicationGeneration =
          typeof pubRes.data.publicationGeneration === 'string' ? pubRes.data.publicationGeneration : undefined;
        const publishedRelease = typeof pubRes.data.release === 'string' ? pubRes.data.release : liveReleaseDigest;

        const resultObj: Record<string, unknown> = {
          workflow_id: workflowId,
          workflowId,
          base_revision: baseRevision,
          baseRevision,
          candidate_revision: resolvedCandidateRev,
          candidateRevision: resolvedCandidateRev,
          published_revision: publishedRev,
          publishedRevision: publishedRev,
          ...(bodyDigest ? { body_digest: bodyDigest, bodyDigest } : {}),
          ...(configDigest ? { config_digest: configDigest, configDigest } : {}),
          ...(configurationDigest ? { configuration_digest: configurationDigest, configurationDigest } : {}),
          ...(publishedTarget ? { target_type: publishedTarget, targetType: publishedTarget } : {}),
          ...(publicationGeneration
            ? { publication_generation: publicationGeneration, publicationGeneration }
            : {}),
          release_digest: publishedRelease,
          releaseDigest: publishedRelease,
        };
        const successReceipt = {
          outcome: 'applied' as const,
          artifact_digest: expectedArtifactDigest,
          base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
          applied_by: actor.owner,
          approved_by: approvedBy,
          applied_at: appliedAt,
          workflow_id: workflowId,
          base_revision: baseRevision,
          candidate_revision: resolvedCandidateRev,
          published_revision: publishedRev,
          ...(parsed.data.note ? { note: parsed.data.note } : {}),
          result: resultObj,
        };
        const responseBody = await finalizeAppliedProposal({
          proposalId: id,
          artifactKind: 'workflow_revision',
          artifactDigest: expectedArtifactDigest,
          baseReleaseDigest: requiredBaseRelease ?? liveReleaseDigest,
          appliedBy: actor.owner,
          approvedBy,
          appliedAt,
          resultObj,
          receiptPayload: successReceipt,
          config,
          operatorAuth,
          actor,
        });
        res.status(200).json(responseBody);
        return;
      }

      if (artifactKind === 'wasm_function') {
        const specObj = isPlainObject(artifact.spec) ? artifact.spec : artifact;
        const fnName = typeof specObj.name === 'string' ? specObj.name.trim() : '';
        const fnKindRaw = specObj.functionKind ?? specObj.function_kind ?? specObj.kind;
        const fnKind = fnKindRaw === 'query_function' ? 'query_function' : 'row_transform';
        const fnLang = specObj.language === 'typescript' ? 'typescript' : 'javascript';
        const fnVersion = typeof specObj.version === 'string' && SEMVER_RE.test(specObj.version.trim()) ? specObj.version.trim() : '1.0.0';
        const fnDesc = typeof specObj.description === 'string' && specObj.description.trim()
          ? specObj.description.trim().slice(0, 1000)
          : `AI FDE 沙箱校验通过的函数 ${fnName}`;
        const fnSource = typeof specObj.source === 'string' ? specObj.source : '';
        const wasmBase64Raw = specObj.wasmBase64 ?? specObj.wasm_base64;
        const wasmBase64 = typeof wasmBase64Raw === 'string' && wasmBase64Raw.trim() ? wasmBase64Raw.trim() : undefined;
        const wasmSha256 = extractOptionalSha256(specObj.wasmSha256 ?? specObj.wasm_sha256);
        const wasmLimits = isPlainObject(specObj.wasmLimits ?? specObj.wasm_limits)
          ? ((specObj.wasmLimits ?? specObj.wasm_limits) as Record<string, unknown>)
          : undefined;
        const rawTestCases = (
          Array.isArray(specObj.testCases)
            ? specObj.testCases
            : Array.isArray(specObj.test_cases)
              ? specObj.test_cases
              : []
        ).map((tc) => {
          if (!isPlainObject(tc)) return tc;
          const mockCompute = isPlainObject(tc.mockCompute)
            ? tc.mockCompute
            : isPlainObject(tc.mock_compute)
              ? tc.mock_compute
              : undefined;
          return {
            name: tc.name,
            input: tc.input,
            expectedOutput: tc.expectedOutput !== undefined ? tc.expectedOutput : tc.expected_output,
            ...(mockCompute ? { mockCompute } : {}),
          };
        });
        const targetObjectTypeRaw = specObj.targetObjectType ?? specObj.target_object_type;
        const targetObjectType =
          typeof targetObjectTypeRaw === 'string' && SAFE_ONTOLOGY_NAME_RE.test(targetObjectTypeRaw.trim())
            ? targetObjectTypeRaw.trim()
            : undefined;

        let verifiedSourceDigest: string | undefined;
        let testsPassed = 0;
        let testsTotal = 0;

        if (wasmBase64) {
          if (!wasmSha256) {
            res.status(400).json({
              error: 'Wasm 函数产物缺少合法的 64 位 SHA-256 wasm_sha256 摘要。',
              code: 'invalid_function_artifact',
            });
            return;
          }
          const wasmBytes = Buffer.from(wasmBase64, 'base64');
          const computedWasmSha = createHash('sha256').update(wasmBytes).digest('hex');
          if (!constantTimeEqualStrings(computedWasmSha, wasmSha256)) {
            res.status(409).json({
              ok: false,
              proposalId: id,
              outcome: 'blocked',
              code: 'artifact_digest_mismatch',
              error: 'Wasm 函数二进制摘要（wasm_sha256）与字节内容不一致，已中止落地。',
            });
            return;
          }
        }

        if (!wasmBase64 || fnSource) {
          const sandboxParsed = functionSandboxTestSchema.safeParse({
            name: fnName,
            kind: fnKind,
            language: fnLang,
            source: fnSource,
            testCases: rawTestCases,
          });
          if (!sandboxParsed.success) {
            res.status(400).json({
              error: `函数产物缺少合法字段：${sandboxParsed.error.issues[0]?.message ?? '无效函数定义'}`,
              code: 'invalid_function_artifact',
            });
            return;
          }

          // Fail-closed re-verification: re-run lexical safety check + worker-isolated QuickJS sandbox unit tests prior to applying!
          const sandboxVerification = await verifyFunctionInQuickJsSandbox(sandboxParsed.data);
          if (!sandboxVerification.ok) {
            res.status(409).json({
              ok: false,
              proposalId: id,
              outcome: 'blocked',
              code: sandboxVerification.securityRejected ? 'unsafe_function_source' : 'function_sandbox_verification_failed',
              error:
                sandboxVerification.diagnostics[0]?.error ??
                `函数沙箱复检未通过（${sandboxVerification.passedCount}/${sandboxVerification.totalCount}），已中止落地。`,
              diagnostics: sandboxVerification.diagnostics,
            });
            return;
          }

          const expectedSourceDigest = extractOptionalSha256(specObj.sourceDigest ?? specObj.source_digest);
          if (expectedSourceDigest && !constantTimeEqualStrings(expectedSourceDigest, sandboxVerification.sourceDigest)) {
            res.status(409).json({
              ok: false,
              proposalId: id,
              outcome: 'blocked',
              code: 'artifact_digest_mismatch',
              error: '函数源码摘要（source_digest）与源码内容不一致，已中止落地。',
            });
            return;
          }
          verifiedSourceDigest = sandboxVerification.sourceDigest;
          testsPassed = sandboxVerification.passedCount;
          testsTotal = sandboxVerification.totalCount;
        }

        const regFnRes = await callFoundryService(
          req,
          'register_function_component',
          {
            ...(targetOntology ? { _ontology: targetOntology } : {}),
            ...(targetOrganization ? { _organization: targetOrganization } : {}),
            name: fnName,
            functionKind: fnKind,
            language: fnLang,
            version: fnVersion,
            description: fnDesc,
            ...(fnSource && verifiedSourceDigest
              ? {
                  source: fnSource,
                  sourceDigest: verifiedSourceDigest,
                  testCases: rawTestCases,
                }
              : {}),
            ...(wasmBase64 && wasmSha256
              ? {
                  wasmBase64,
                  wasmSha256,
                  ...(wasmLimits ? { wasmLimits } : {}),
                }
              : {}),
            ...(targetObjectType ? { targetObjectType } : {}),
            proposalId: id,
          },
          config.timeoutMs,
        );
        if (regFnRes.status < 200 || regFnRes.status >= 300 || !isPlainObject(regFnRes.data)) {
          const errMsg =
            isPlainObject(regFnRes.data) && typeof regFnRes.data.error === 'string'
              ? regFnRes.data.error
              : `Foundry register_function_component 执行失败（HTTP ${regFnRes.status}）。`;
          const failedReceipt = {
            outcome: 'execution_failed' as const,
            artifact_digest: expectedArtifactDigest,
            base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
            applied_by: actor.owner,
            approved_by: approvedBy,
            applied_at: appliedAt,
            ...(parsed.data.note ? { note: parsed.data.note } : {}),
            result: { name: fnName },
            error: errMsg,
          };
          const rec = await recordApplyReceiptUpstream(config, id, expectedArtifactDigest, failedReceipt, operatorAuth, actor);
          res.status(regFnRes.status >= 400 && regFnRes.status < 600 ? regFnRes.status : 502).json({
            ok: false,
            proposalId: id,
            outcome: 'execution_failed',
            code: 'foundry_register_function_failed',
            error: errMsg,
            artifactDigest: expectedArtifactDigest,
            receiptRecorded: rec.recorded,
          });
          return;
        }

        const functionDigest =
          typeof regFnRes.data.functionDigest === 'string' ? regFnRes.data.functionDigest : undefined;
        const runtimeKind =
          typeof regFnRes.data.runtimeKind === 'string' ? regFnRes.data.runtimeKind : 'sandbox_js';
        const resultObj: Record<string, unknown> = {
          name: fnName,
          product: typeof regFnRes.data.product === 'string' ? regFnRes.data.product : `fn-${fnName.toLowerCase()}`,
          version: typeof regFnRes.data.version === 'string' ? regFnRes.data.version : fnVersion,
          function_kind: fnKind,
          language: fnLang,
          runtime_kind: runtimeKind,
          callable: regFnRes.data.callable !== false,
          ...(verifiedSourceDigest ? { source_digest: verifiedSourceDigest } : {}),
          ...(wasmSha256 ? { wasm_sha256: wasmSha256 } : {}),
          ...(functionDigest ? { function_digest: functionDigest, functionDigest } : {}),
          package_digest: typeof regFnRes.data.packageDigest === 'string' ? regFnRes.data.packageDigest : undefined,
          tests_passed: testsPassed,
          tests_total: testsTotal,
        };
        const successReceipt = {
          outcome: 'applied' as const,
          artifact_digest: expectedArtifactDigest,
          base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
          applied_by: actor.owner,
          approved_by: approvedBy,
          applied_at: appliedAt,
          ...(parsed.data.note ? { note: parsed.data.note } : {}),
          result: resultObj,
        };
        const responseBody = await finalizeAppliedProposal({
          proposalId: id,
          artifactKind: 'wasm_function',
          artifactDigest: expectedArtifactDigest,
          baseReleaseDigest: requiredBaseRelease ?? liveReleaseDigest,
          appliedBy: actor.owner,
          approvedBy,
          appliedAt,
          resultObj,
          receiptPayload: successReceipt,
          config,
          operatorAuth,
          actor,
        });
        res.status(200).json(responseBody);
        return;
      }

      if (artifactKind === 'workshop_view') {
        const rawSpec = isPlainObject(artifact.view_spec)
          ? artifact.view_spec
          : isPlainObject(artifact.viewSpec)
            ? artifact.viewSpec
            : isPlainObject(artifact.spec)
              ? artifact.spec
              : artifact;

        const ontologyRes = await readFoundryOntology(req, targetOntology, config.timeoutMs);
        if (ontologyRes.status < 200 || ontologyRes.status >= 300 || !isPlainObject(ontologyRes.data)) {
          res.status(502).json({
            ok: false,
            proposalId: id,
            code: 'foundry_ontology_unavailable',
            error: '无法读取实时本体 Schema 以复核 Workshop 视图。',
          });
          return;
        }
        const validation = validateWorkshopViewAgainstOntology(rawSpec, ontologyRes.data);
        if (!validation.ok || !validation.normalizedViewSpec) {
          res.status(409).json({
            ok: false,
            proposalId: id,
            outcome: 'blocked',
            code: 'workshop_view_validation_failed',
            error:
              validation.errors[0]?.message ??
              'Workshop 视图对照实时本体 Schema 复核未通过，已中止落地。',
            errors: validation.errors,
          });
          return;
        }

        const norm = validation.normalizedViewSpec;
        const saveRes = await callFoundryService(
          req,
          'save_workshop_view',
          {
            ...(targetOntology ? { _ontology: targetOntology } : {}),
            ...(targetOrganization ? { _organization: targetOrganization } : {}),
            id: norm.id,
            title: norm.title,
            version: norm.version,
            ...(norm.description ? { description: norm.description } : {}),
            views: norm.views,
          },
          config.timeoutMs,
        );
        if (saveRes.status < 200 || saveRes.status >= 300 || !isPlainObject(saveRes.data)) {
          const errMsg =
            isPlainObject(saveRes.data) && typeof saveRes.data.error === 'string'
              ? saveRes.data.error
              : `Foundry save_workshop_view 执行失败（HTTP ${saveRes.status}）。`;
          const failedReceipt = {
            outcome: 'execution_failed' as const,
            artifact_digest: expectedArtifactDigest,
            base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
            applied_by: actor.owner,
            approved_by: approvedBy,
            applied_at: appliedAt,
            ...(parsed.data.note ? { note: parsed.data.note } : {}),
            result: { solution_id: norm.id },
            error: errMsg,
          };
          const rec = await recordApplyReceiptUpstream(config, id, expectedArtifactDigest, failedReceipt, operatorAuth, actor);
          res.status(saveRes.status >= 400 && saveRes.status < 600 ? saveRes.status : 502).json({
            ok: false,
            proposalId: id,
            outcome: 'execution_failed',
            code: 'foundry_save_workshop_view_failed',
            error: errMsg,
            artifactDigest: expectedArtifactDigest,
            receiptRecorded: rec.recorded,
          });
          return;
        }

        // Best-effort sync of primary ObjectType's Object View via Foundry's real save_object_view contract
        let objectViewRevision: number | undefined;
        try {
          const currentOv = await callFoundryService(
            req,
            'object_view',
            {
              ...(targetOntology ? { _ontology: targetOntology } : {}),
              ...(targetOrganization ? { _organization: targetOrganization } : {}),
              type: norm.objectType,
            },
            config.timeoutMs,
          );
          if (currentOv.status >= 200 && currentOv.status < 300 && isPlainObject(currentOv.data)) {
            const existingLinks = Array.isArray(currentOv.data.links)
              ? currentOv.data.links.filter((l): l is string => typeof l === 'string')
              : [];
            const currentRev = typeof currentOv.data.revision === 'number' ? currentOv.data.revision : 0;
            const savedOv = await callFoundryService(
              req,
              'save_object_view',
              {
                ...(targetOntology ? { _ontology: targetOntology } : {}),
                ...(targetOrganization ? { _organization: targetOrganization } : {}),
                type: norm.objectType,
                title: norm.title,
                properties: norm.inspectorFields.slice(0, 30),
                links: existingLinks.slice(0, 20),
                actions: norm.actions.slice(0, 20),
                revision: currentRev,
              },
              config.timeoutMs,
            );
            if (savedOv.status >= 200 && savedOv.status < 300 && isPlainObject(savedOv.data) && typeof savedOv.data.revision === 'number') {
              objectViewRevision = savedOv.data.revision;
            }
          }
        } catch {
          // Workshop SolutionView is already durably installed; object_view sync is best-effort.
        }

        const installationId = typeof saveRes.data.installationId === 'string' ? saveRes.data.installationId : undefined;
        const resultObj = {
          installation_id: installationId,
          installationId,
          solution_id: norm.id,
          title: norm.title,
          version: norm.version,
          object_type: norm.objectType,
          view_count: norm.views.length,
          ...(objectViewRevision !== undefined ? { object_view_revision: objectViewRevision } : {}),
          ...(typeof saveRes.data.packageDigest === 'string' ? { package_digest: saveRes.data.packageDigest } : {}),
        };
        const successReceipt = {
          outcome: 'applied' as const,
          artifact_digest: expectedArtifactDigest,
          base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
          applied_by: actor.owner,
          approved_by: approvedBy,
          applied_at: appliedAt,
          ...(parsed.data.note ? { note: parsed.data.note } : {}),
          result: resultObj,
        };
        const responseBody = await finalizeAppliedProposal({
          proposalId: id,
          artifactKind: 'workshop_view',
          artifactDigest: expectedArtifactDigest,
          baseReleaseDigest: requiredBaseRelease ?? liveReleaseDigest,
          appliedBy: actor.owner,
          approvedBy,
          appliedAt,
          resultObj,
          receiptPayload: successReceipt,
          config,
          operatorAuth,
          actor,
        });
        res.status(200).json(responseBody);
        return;
      }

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
            artifact_digest: expectedArtifactDigest,
            base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
            applied_by: actor.owner,
            approved_by: approvedBy,
            applied_at: appliedAt,
            ...(parsed.data.note ? { note: parsed.data.note } : {}),
            result: {},
            error: errMsg,
          };
          const rec = await recordApplyReceiptUpstream(config, id, expectedArtifactDigest, failedReceipt, operatorAuth, actor);
          res.status(regRes.status >= 400 && regRes.status < 600 ? regRes.status : 502).json({
            ok: false,
            proposalId: id,
            outcome: 'execution_failed',
            code: 'foundry_register_pipeline_failed',
            error: errMsg,
            artifactDigest: expectedArtifactDigest,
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
          artifact_digest: expectedArtifactDigest,
          base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
          applied_by: actor.owner,
          approved_by: approvedBy,
          applied_at: appliedAt,
          ...(parsed.data.note ? { note: parsed.data.note } : {}),
          result: resultObj,
        };
        const responseBody = await finalizeAppliedProposal({
          proposalId: id,
          artifactKind: 'pipeline_draft',
          artifactDigest: expectedArtifactDigest,
          baseReleaseDigest: requiredBaseRelease ?? liveReleaseDigest,
          appliedBy: actor.owner,
          approvedBy,
          appliedAt,
          resultObj,
          receiptPayload: successReceipt,
          config,
          operatorAuth,
          actor,
        });
        res.status(200).json(responseBody);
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
            artifact_digest: expectedArtifactDigest,
            base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
            applied_by: actor.owner,
            approved_by: approvedBy,
            applied_at: appliedAt,
            ...(parsed.data.note ? { note: parsed.data.note } : {}),
            result: { branch_id: branchId },
            error: errMsg,
          };
          const rec = await recordApplyReceiptUpstream(config, id, expectedArtifactDigest, failedReceipt, operatorAuth, actor);
          res.status(reviewRes.status >= 400 && reviewRes.status < 600 ? reviewRes.status : 502).json({
            ok: false,
            proposalId: id,
            outcome: 'execution_failed',
            code: 'foundry_review_branch_failed',
            error: errMsg,
            artifactDigest: expectedArtifactDigest,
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
          artifact_digest: expectedArtifactDigest,
          base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
          applied_by: actor.owner,
          approved_by: approvedBy,
          applied_at: appliedAt,
          ...(parsed.data.note ? { note: parsed.data.note } : {}),
          result: { branch_id: branchId },
          error: errMsg,
        };
        const rec = await recordApplyReceiptUpstream(config, id, expectedArtifactDigest, failedReceipt, operatorAuth, actor);
        res.status(mergeRes.status >= 400 && mergeRes.status < 600 ? mergeRes.status : 502).json({
          ok: false,
          proposalId: id,
          outcome: 'execution_failed',
          code: 'foundry_merge_branch_failed',
          error: errMsg,
          artifactDigest: expectedArtifactDigest,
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
        artifact_digest: expectedArtifactDigest,
        base_release_digest: requiredBaseRelease ?? liveReleaseDigest,
        applied_by: actor.owner,
        approved_by: approvedBy,
        applied_at: appliedAt,
        ...(parsed.data.note ? { note: parsed.data.note } : {}),
        result: resultObj,
      };
      const responseBody = await finalizeAppliedProposal({
        proposalId: id,
        artifactKind: 'ontology_branch',
        artifactDigest: expectedArtifactDigest,
        baseReleaseDigest: requiredBaseRelease ?? liveReleaseDigest,
        appliedBy: actor.owner,
        approvedBy,
        appliedAt,
        resultObj,
        receiptPayload: successReceipt,
        config,
        operatorAuth,
        actor,
      });
      res.status(200).json(responseBody);
    } finally {
      inFlightApplies.delete(id);
    }
  });

  router.post('/proposals/:id/verify-apply', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的提案 ID。' });
      return;
    }
    const body = req.body === undefined || req.body === '' ? {} : req.body;
    const parsed = verifyApplyBodySchema.safeParse(body);
    if (!parsed.success) {
      res.status(400).json({ error: 'verify-apply 请求体参数无效。', code: 'INVALID_INPUT' });
      return;
    }
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    if (config.operatorToken) {
      const read = await fetchUpstreamJson(config, {
        method: 'GET',
        apiPath: `/api/fde/proposals/${id}`,
        authHeader,
        actor,
      });
      if (!read.ok) {
        res.status(read.status).json({ error: read.error, code: read.code });
        return;
      }
      const proposalObj = isPlainObject(read.data) && isPlainObject(read.data.proposal)
        ? read.data.proposal
        : read.data;
      const creator = extractResourceCreator(proposalObj) ?? proposalCreators.get(id);
      const scopeMeta = extractRecordScopeMetadata(proposalObj);
      if (creator !== actor.owner && !(await hasExplicitReviewerRole(req, config, scopeMeta.ontology))) {
        res.status(403).json({ error: '仅提案发起人或具备审阅权限的角色可校验该提案。', code: 'forbidden' });
        return;
      }
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: `/api/fde/proposals/${id}/verify-apply`,
      body: parsed.data,
      authHeader,
      actor,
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
    if (config.operatorToken && resolvedAuth.reviewerMode === 'operator') {
      const read = await fetchUpstreamJson(config, {
        method: 'GET',
        apiPath: `/api/fde/proposals/${id}`,
        authHeader: resolvedAuth.authHeader,
        actor,
      });
      if (!read.ok) {
        res.status(read.status).json({ error: read.error, code: read.code });
        return;
      }
      const proposalObj = isPlainObject(read.data) && isPlainObject(read.data.proposal)
        ? read.data.proposal
        : read.data;
      const creator = extractResourceCreator(proposalObj) ?? proposalCreators.get(id);
      const scopeMeta = extractRecordScopeMetadata(proposalObj);
      if (creator !== actor.owner && !(await hasExplicitReviewerRole(req, config, scopeMeta.ontology))) {
        res.status(403).json({ error: '仅提案发起人或具备审阅权限的角色可操作该提案。', code: 'forbidden' });
        return;
      }
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: `/api/fde/proposals/${id}/${action}`,
      body: parsed.data,
      authHeader: resolvedAuth.authHeader,
      actor,
    });
  });

  const verifySessionOwnership = async (
    req: Request,
    config: ResolvedAiFdeConfig,
    id: string,
    actor: Principal,
    authHeader: string | undefined,
    allowReviewerRead = false,
  ): Promise<
    | { ok: true; data?: unknown; status?: number }
    | { ok: false; status: number; error: string; code: string }
  > => {
    if (!config.operatorToken) {
      return { ok: true };
    }
    const trackedOwner = sessionCreators.get(id);
    if (trackedOwner !== undefined) {
      if (trackedOwner === actor.owner) {
        return { ok: true };
      }
      if (allowReviewerRead && (await hasExplicitReviewerRole(req, config))) {
        return { ok: true };
      }
      return { ok: false, status: 403, error: '仅会话发起人可访问或操作该会话。', code: 'forbidden' };
    }
    const read = await fetchUpstreamJson(config, {
      method: 'GET',
      apiPath: `/api/sessions/${id}`,
      authHeader,
      actor,
    });
    if (!read.ok) {
      return { ok: false, status: read.status, error: read.error, code: read.code };
    }
    const sessionObj = isPlainObject(read.data) && isPlainObject(read.data.session)
      ? read.data.session
      : read.data;
    const owner = extractResourceCreator(sessionObj);
    const scopeMeta = extractRecordScopeMetadata(sessionObj);
    if (owner && owner === actor.owner) {
      recordSessionCreator(id, actor.owner);
      return { ok: true, data: read.data, status: read.status };
    }
    if (allowReviewerRead && (await hasExplicitReviewerRole(req, config, scopeMeta.ontology))) {
      return { ok: true, data: read.data, status: read.status };
    }
    return { ok: false, status: 403, error: '仅会话发起人可访问或操作该会话。', code: 'forbidden' };
  };

  router.get('/sessions', async (req, res) => {
    const config = getConfig();
    const search = new URLSearchParams();
    const scope = resolveListScope(req, config);
    if (!scope.ok) {
      res.status(400).json({ error: scope.error });
      return;
    }
    if (scope.mcpServerId) {
      search.set('mcp_server_id', scope.mcpServerId);
    }
    if (scope.ontology) {
      search.set('target_ontology', scope.ontology);
    }
    if (typeof req.query.agent_id === 'string' && req.query.agent_id.trim()) {
      const agentId = assertValidResourceId(req.query.agent_id.trim());
      if (!agentId) {
        res.status(400).json({ error: '无效的 agent_id 参数。' });
        return;
      }
      search.set('agent_id', agentId);
    }
    if (typeof req.query.status === 'string' && req.query.status.trim()) {
      const status = req.query.status.trim();
      if (!/^[a-z0-9_-]{1,40}$/i.test(status)) {
        res.status(400).json({ error: '无效的会话状态过滤参数。' });
        return;
      }
      search.set('status', status);
    }
    const actor = principal(req);
    const isReviewer = config.operatorToken ? await hasExplicitReviewerRole(req, config, scope.ontology) : true;
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: '/api/sessions',
      searchParams: search,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor,
      transformSuccessJson: (data) => {
        const scoped = filterScopedAiFdeResponse(data, { mcpServerId: scope.mcpServerId, ontology: scope.ontology }, [
          'items',
          'sessions',
        ]);
        if (config.operatorToken && !isReviewer) {
          return filterOwnedItems(scoped, actor.owner, ['items', 'sessions'], sessionCreators);
        }
        return scoped;
      },
    });
  });

  router.get('/sessions/:id', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的会话 ID。' });
      return;
    }
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    const check = await verifySessionOwnership(req, config, id, actor, authHeader, true);
    if (!check.ok) {
      res.status(check.status).json({ error: check.error, code: check.code });
      return;
    }
    if (check.data !== undefined) {
      res.status(check.status ?? 200).json(check.data);
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: `/api/sessions/${id}`,
      authHeader,
      actor,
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
    if (!payload.mcp_server_id && config.defaultMcpServerId) {
      payload.mcp_server_id = config.defaultMcpServerId;
    }
    const inferredScope = extractRecordScopeMetadata(payload);
    const resolvedOntology =
      inferredScope.ontology && SAFE_ONTOLOGY_NAME_RE.test(inferredScope.ontology)
        ? inferredScope.ontology
        : config.defaultOntology;
    if (resolvedOntology) {
      if (!payload.target_ontology) payload.target_ontology = resolvedOntology;
      if (!payload.ontology) payload.ontology = resolvedOntology;
    }
    const actor = principal(req);
    if (config.operatorToken) {
      sanitizeSpoofableCreatorFields(payload);
    }
    if (resolvedOntology || payload.mcp_server_id || config.operatorToken) {
      const existingMeta = config.operatorToken
        ? sanitizeSpoofableCreatorMetadata(payload.metadata)
        : (isPlainObject(payload.metadata) ? payload.metadata : {});
      payload.metadata = {
        ...existingMeta,
        ...(resolvedOntology && !existingMeta.target_ontology ? { target_ontology: resolvedOntology } : {}),
        ...(resolvedOntology && !existingMeta.ontology ? { ontology: resolvedOntology } : {}),
        ...(typeof payload.mcp_server_id === 'string' && !existingMeta.mcp_server_id
          ? { mcp_server_id: payload.mcp_server_id }
          : {}),
        ...(config.operatorToken ? { created_by: actor.owner } : {}),
      };
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: '/api/sessions',
      body: payload,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor,
      onSuccessJson: (data) => {
        if (isPlainObject(data)) {
          const createdId =
            typeof data.id === 'string'
              ? data.id
              : typeof data.session_id === 'string'
                ? data.session_id
                : isPlainObject(data.session) && typeof data.session.id === 'string'
                  ? data.session.id
                  : undefined;
          if (createdId) {
            recordSessionCreator(createdId, actor.owner);
          }
        }
      },
    });
  });

  router.get('/sessions/:id/events', async (req, res) => {
    const config = getConfig();
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的会话 ID。' });
      return;
    }
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    const check = await verifySessionOwnership(req, config, id, actor, authHeader, true);
    if (!check.ok) {
      res.status(check.status).json({ error: check.error, code: check.code });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: `/api/sessions/${id}/events`,
      authHeader,
      actor,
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
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    const check = await verifySessionOwnership(req, config, id, actor, authHeader, false);
    if (!check.ok) {
      res.status(check.status).json({ error: check.error, code: check.code });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: `/api/sessions/${id}/messages`,
      body: parsed.data,
      authHeader,
      actor,
    });
  });

  // AIP Evolve Fleet & Eval Dataset governed proxy routes (Phase 3 Workbench -> MDN-Agents).
  for (const [path, apiPath] of [
    ['/eval/datasets', '/api/eval/datasets'],
    ['/packs', '/api/workflow-packs/installations'],
  ] as const) {
    router.get(path, async (req, res) => {
      const config = getConfig();
      // Never fall back to the operator's raw lists for a partial or paired binding.
      if (evolveBinding(req, config).access !== 'legacy') {
        res.status(403).json({ error: '请通过受限演进目录读取数据集和技能包。', code: 'forbidden' });
        return;
      }
      await forwardUpstream(req, res, config, {
        method: 'GET',
        apiPath,
        authHeader: resolveOperatorAuthHeader(req, config),
        actor: principal(req),
      });
    });
  }

  const getEvolveConfig = (req: Request, res: Response, catalog = false): ResolvedAiFdeConfig | null => {
    const config = getConfig();
    const binding = evolveBinding(req, config);
    if (binding.access === 'invalid' || config.evolveMcpServerId === null) {
      res.status(503).json({ error: '演进专用配置无效。', code: 'invalid_evolve_binding' });
      return null;
    }
    if (binding.access === 'forbidden') {
      res.status(403).json({ error: '当前客户端未获授权使用演进。', code: 'forbidden' });
      return null;
    }
    if (catalog && binding.access !== 'paired') {
      res.status(404).json({ error: '未启用专用演进目录。' });
      return null;
    }
    return {
      ...config,
      defaultMcpServerId: config.evolveMcpServerId ?? config.defaultMcpServerId,
      ...(binding.access === 'paired' ? { operatorToken: binding.token } : {}),
    };
  };

  // Return only selection metadata. Never fall back to the administrative catalog.
  const catalogSchema = z.object({
    datasets: z.array(z.object({ id: z.string(), name: z.string() })),
    packs: z.array(z.object({ pack_id: z.string(), status: z.string() })),
  });
  router.get('/evolve/catalog', async (req, res) => {
    const config = getEvolveConfig(req, res, true);
    if (!config) return;
    const read = await fetchUpstreamJson(config, {
      method: 'GET',
      apiPath: '/api/evolve/catalog',
      authHeader: resolveOperatorAuthHeader(req, config),
      actor: principal(req),
    });
    if (!read.ok) {
      res.status(read.status).json({ error: '演进目录读取失败。', code: read.code });
      return;
    }
    const parsed = catalogSchema.safeParse(read.data);
    if (!parsed.success) {
      res.status(502).json({ error: '演进目录响应格式异常。' });
      return;
    }
    res.json(parsed.data);
  });

  const bindEvolveTargetScope = (
    target: z.output<typeof evolveTargetSchema> | undefined,
    config: ResolvedAiFdeConfig,
  ): { ok: true; target?: z.output<typeof evolveTargetSchema> } | { ok: false; error: string } => {
    if (!target && !config.evolveMcpServerId) return { ok: true };
    const next = { ...target };
    if (config.evolveMcpServerId && config.defaultOntology && next.target_ontology
        && next.target_ontology !== config.defaultOntology) {
      return { ok: false, error: '不允许跨本体重定向演进目标。' };
    }
    if (config.defaultMcpServerId) {
      if (next.mcp_server_id && next.mcp_server_id !== config.defaultMcpServerId) {
        return { ok: false, error: '不允许跨 MCP Server 重定向 target.mcp_server_id。' };
      }
      next.mcp_server_id = config.defaultMcpServerId;
    }
    if (!next.target_ontology && config.defaultOntology) {
      next.target_ontology = config.defaultOntology;
    }
    return { ok: true, target: next };
  };

  router.post('/evolve/runs/preview-brief', async (req, res) => {
    const config = getEvolveConfig(req, res);
    if (!config) return;
    const parsed = evolvePreviewBriefBodySchema.safeParse(req.body ?? {});
    if (!parsed.success) {
      res.status(400).json({ error: '生成 Brief 请求体参数无效。', code: 'INVALID_INPUT' });
      return;
    }
    const scoped = bindEvolveTargetScope(parsed.data.target, config);
    if (!scoped.ok) {
      res.status(400).json({ error: scoped.error, code: 'INVALID_INPUT' });
      return;
    }
    const payload: Record<string, unknown> = {
      ...parsed.data,
      ...(scoped.target ? { target: scoped.target } : {}),
    };
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: '/api/evolve/runs/preview-brief',
      body: payload,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor: principal(req),
    });
  });

  const verifyEvolveRunOwnership = async (
    req: Request,
    config: ResolvedAiFdeConfig,
    id: string,
    actor: Principal,
    authHeader: string | undefined,
    allowReviewerRead = false,
  ): Promise<
    | { ok: true; data?: unknown; status?: number }
    | { ok: false; status: number; error: string; code: string }
  > => {
    if (!config.operatorToken && config.evolveMcpServerId === undefined) {
      return { ok: true };
    }
    const read = await fetchUpstreamJson(config, {
      method: 'GET',
      apiPath: `/api/evolve/runs/${id}`,
      authHeader,
      actor,
    });
    if (!read.ok) {
      return { ok: false, status: read.status, error: read.error, code: read.code };
    }
    const run = isPlainObject(read.data) && isPlainObject(read.data.run)
      ? read.data.run
      : isPlainObject(read.data)
        ? read.data
        : undefined;
    const target = isPlainObject(run) && isPlainObject(run.target) ? run.target : undefined;
    if (
      target
      && ((config.defaultMcpServerId && typeof target.mcp_server_id === 'string' && target.mcp_server_id !== config.defaultMcpServerId)
        || (config.defaultOntology && typeof target.target_ontology === 'string' && target.target_ontology !== config.defaultOntology))
    ) {
      return { ok: false, status: 403, error: '目标演进运行不在当前 MCP 服务和本体范围内。', code: 'forbidden' };
    }
    if (config.evolveMcpServerId && (run?.id !== id || !matchesAiFdeScope(run, {
      mcpServerId: config.evolveMcpServerId, ontology: config.defaultOntology, requireEvolveTarget: true,
    }))) {
      return { ok: false, status: 403, error: '演进运行缺少匹配的目标范围。', code: 'forbidden' };
    }
    if (!config.operatorToken) return { ok: true, data: read.data, status: read.status };
    const owner = extractResourceCreator(run) ?? evolveRunCreators.get(id);
    const targetOntology =
      target && typeof target.target_ontology === 'string' ? target.target_ontology : config.defaultOntology;
    if (owner && owner === actor.owner) {
      recordEvolveRunCreator(id, actor.owner);
      return { ok: true, data: read.data, status: read.status };
    }
    if (allowReviewerRead && (await hasExplicitReviewerRole(req, config, targetOntology))) {
      return { ok: true, data: read.data, status: read.status };
    }
    return { ok: false, status: 403, error: '仅原发起人可访问或操作该 AIP Evolve 运行。', code: 'forbidden' };
  };

  router.get('/evolve/runs', async (req, res) => {
    const config = getEvolveConfig(req, res);
    if (!config) return;
    const search = new URLSearchParams();
    const scope = resolveListScope(req, config);
    if (!scope.ok) {
      res.status(400).json({ error: scope.error });
      return;
    }
    if (config.evolveMcpServerId && (scope.mcpServerId !== config.evolveMcpServerId
        || (config.defaultOntology && scope.ontology !== config.defaultOntology))) {
      res.status(400).json({ error: '不允许跨 MCP 服务或本体查询演进运行。' });
      return;
    }
    if (scope.mcpServerId) {
      search.set('mcp_server_id', scope.mcpServerId);
    }
    if (scope.ontology) {
      search.set('target_ontology', scope.ontology);
    }
    if (typeof req.query.workflow_id === 'string' && req.query.workflow_id.trim()) {
      const wfId = assertValidResourceId(req.query.workflow_id.trim());
      if (!wfId) {
        res.status(400).json({ error: '无效的 workflow_id 参数。' });
        return;
      }
      search.set('workflow_id', wfId);
    }
    if (typeof req.query.status === 'string' && req.query.status.trim()) {
      const st = req.query.status.trim();
      if (!/^[a-z0-9_-]{1,40}$/i.test(st)) {
        res.status(400).json({ error: '无效的演进运行状态过滤参数。' });
        return;
      }
      search.set('status', st);
    }
    const actor = principal(req);
    const isReviewer = config.operatorToken ? await hasExplicitReviewerRole(req, config, scope.ontology) : true;
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: '/api/evolve/runs',
      searchParams: search,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor,
      transformSuccessJson: (data) => {
        const scoped = filterScopedAiFdeResponse(data, {
          mcpServerId: scope.mcpServerId, ontology: scope.ontology, requireEvolveTarget: Boolean(config.evolveMcpServerId),
        }, ['items', 'runs']);
        if (config.operatorToken && !isReviewer) {
          return filterOwnedItems(scoped, actor.owner, ['items', 'runs'], evolveRunCreators);
        }
        return scoped;
      },
    });
  });

  router.post('/evolve/runs', async (req, res) => {
    const config = getEvolveConfig(req, res);
    if (!config) return;
    const parsed = evolveCreateRunBodySchema.safeParse(req.body ?? {});
    if (!parsed.success) {
      res.status(400).json({ error: '创建 AIP Evolve 运行参数无效。', code: 'INVALID_INPUT' });
      return;
    }
    const scoped = bindEvolveTargetScope(parsed.data.target, config);
    if (!scoped.ok) {
      res.status(400).json({ error: scoped.error, code: 'INVALID_INPUT' });
      return;
    }
    const payload: Record<string, unknown> = {
      ...parsed.data,
      target: scoped.target,
    };
    const actor = principal(req);
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: '/api/evolve/runs',
      body: payload,
      authHeader: resolveOperatorAuthHeader(req, config),
      actor,
      onSuccessJson: (data) => {
        if (isPlainObject(data)) {
          const createdId =
            typeof data.id === 'string'
              ? data.id
              : isPlainObject(data.run) && typeof data.run.id === 'string'
                ? data.run.id
                : undefined;
          if (createdId) {
            recordEvolveRunCreator(createdId, actor.owner);
          }
        }
      },
    });
  });

  router.get('/evolve/runs/:id', async (req, res) => {
    const config = getEvolveConfig(req, res);
    if (!config) return;
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的 AIP Evolve 运行 ID。' });
      return;
    }
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    const check = await verifyEvolveRunOwnership(req, config, id, actor, authHeader, true);
    if (!check.ok) {
      res.status(check.status).json({ error: check.error, code: check.code });
      return;
    }
    if (check.data !== undefined) {
      res.status(check.status ?? 200).json(check.data);
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: `/api/evolve/runs/${id}`,
      authHeader,
      actor,
    });
  });

  router.get('/evolve/runs/:id/graph', async (req, res) => {
    const config = getEvolveConfig(req, res);
    if (!config) return;
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的 AIP Evolve 运行 ID。' });
      return;
    }
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    const check = await verifyEvolveRunOwnership(req, config, id, actor, authHeader, true);
    if (!check.ok) {
      res.status(check.status).json({ error: check.error, code: check.code });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'GET',
      apiPath: `/api/evolve/runs/${id}/graph`,
      authHeader,
      actor,
    });
  });

  router.post('/evolve/runs/:id/recommendations/:action', async (req, res) => {
    const config = getEvolveConfig(req, res);
    if (!config) return;
    const { id, action } = req.params;
    const schema = action === 'handoff-ontology' || action === 'prepare-ontology'
      ? z.strictObject({ session_id: z.uuid() })
      : action === 'preview-structure' || action === 'inspect-adoption'
        ? z.strictObject({})
        : null;
    const parsed = schema?.safeParse(req.body);
    if (!UUID_RE.test(id) || !parsed?.success) {
      res.status(400).json({ error: '无效的运行 ID、建议操作或参数。', code: 'INVALID_INPUT' });
      return;
    }
    // The proxy may hold a shared operator token. Bind the human and installation
    // to the stored run before requesting a preview, handoff or adoption report.
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    const apiPath = `/api/evolve/runs/${id}`;
    const read = await fetchUpstreamJson(config, { method: 'GET', apiPath, authHeader, actor });
    if (!read.ok) {
      res.status(read.status).json({ error: read.error, code: read.code });
      return;
    }
    const run = isPlainObject(read.data) ? read.data.run : undefined;
    const target = isPlainObject(run) && isPlainObject(run.target) ? run.target : undefined;
    if (!isPlainObject(run) || run.id !== id || run.created_by !== actor.owner || !target
        || (config.defaultMcpServerId && target.mcp_server_id !== config.defaultMcpServerId)
        || (config.defaultOntology && target.target_ontology !== config.defaultOntology)) {
      res.status(403).json({ error: '仅原发起人可操作当前 MCP 服务和本体范围内的建议。' });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: `${apiPath}/recommendations/${action}`,
      body: parsed.data,
      authHeader,
      actor,
    });
  });

  router.post('/evolve/runs/:id/:action', async (req, res) => {
    const config = getEvolveConfig(req, res);
    if (!config) return;
    const id = assertValidResourceId(req.params.id);
    if (!id) {
      res.status(400).json({ error: '无效的 AIP Evolve 运行 ID。' });
      return;
    }
    const action = String(req.params.action ?? '');
    if (action !== 'execute' && action !== 'resume' && action !== 'cancel') {
      res.status(400).json({ error: `不支持的 AIP Evolve 运行操作：${action}` });
      return;
    }
    const body = req.body === undefined || req.body === '' ? {} : req.body;
    const actionSchema = action === 'execute'
      ? evolveRunExecuteBodySchema
      : action === 'cancel'
        ? evolveRunCancelBodySchema
        : evolveRunResumeBodySchema;
    const parsed = actionSchema.safeParse(body);
    if (!parsed.success) {
      res.status(400).json({ error: '操作请求体参数无效。', code: 'INVALID_INPUT' });
      return;
    }
    const actor = principal(req);
    const authHeader = resolveOperatorAuthHeader(req, config);
    const check = await verifyEvolveRunOwnership(req, config, id, actor, authHeader, false);
    if (!check.ok) {
      res.status(check.status).json({ error: check.error, code: check.code });
      return;
    }
    await forwardUpstream(req, res, config, {
      method: 'POST',
      apiPath: `/api/evolve/runs/${id}/${action}`,
      body: parsed.data,
      authHeader,
      actor,
    });
  });

  router.use((_req, res) => {
    res.status(404).json({ error: 'Unknown AI FDE proxy endpoint' });
  });

  router.use((error: unknown, _req: Request, res: Response, next: express.NextFunction) => {
    if (res.headersSent) {
      next(error);
      return;
    }
    if (error instanceof URIError) {
      res.status(400).json({ error: 'Invalid percent-encoding in AI FDE request path', code: 'INVALID_INPUT' });
      return;
    }
    next(error);
  });

  app.use('/workbench/aifde', router);
}
