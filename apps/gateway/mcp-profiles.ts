import type { Request } from 'express';
import { foundryEnv } from '../../packages/core/env-compat.js';
import { InvalidInput, PermissionDenied, type McpProfileName, type Principal } from '../../packages/core/identity.js';

export type McpProfileInput = McpProfileName | 'full';

/**
 * Core daily Agent profile: ontology discovery, query, published Function reads, SQL,
 * paginated link traversal, graph exploration, semantic search, object view,
 * governed actions and their task lifecycle, Code Mode, and Scenario what-if simulation.
 */
export const MCP_AGENT_CORE_TOOLS: ReadonlySet<string> = new Set([
  'describe_ontology',
  'query_ontology',
  'evaluate_ontology',
  'ontology_check_model_clearance',
  'query_ontology_sql',
  'apply_ontology_action',
  'execute_ontology',
  'execute_ontology_action',
  'get_task',
  'respond_to_task',
  'ontology_read_object',
  'ontology_follow_links',
  'ontology_explore_graph',
  'ontology_semantic_search',
  'ontology_object_view',
  'ontology_evaluate_set',
  'ontology_aggregate_set',
  'ontology_execute_interface_action',
  'ontology_analyze_scenario_impact',
  'create_scenario',
  'inspect_scenario',
  'list_scenarios',
  'discard_scenario',
]);

/**
 * Ingestion & data-plane profile (30 tools): core read/describe plus indexing,
 * stream batch, inbound listener, data connection, snapshot, pipeline/quarantine,
 * time-series, entity-resolution, and consumer lag tools.
 */
export const MCP_INGEST_TOOLS: ReadonlySet<string> = new Set([
  // Core read / discovery
  'describe_ontology',
  'query_ontology',
  'ontology_read_object',
  // Indexing
  'ontology_submit_index',
  'ontology_index_status',
  'ontology_retry_index',
  'ontology_cancel_index',
  // Inbound listeners & stream batch
  'ontology_create_inbound_listener',
  'ontology_list_inbound_listeners',
  'ontology_revoke_inbound_listener',
  'ontology_inbound_listener_deliveries',
  'ontology_submit_stream_batch',
  // Data connections & input snapshots
  'ontology_register_data_connection',
  'ontology_list_data_connections',
  'ontology_probe_data_connection',
  'ontology_capture_input_snapshot',
  'ontology_list_input_snapshots',
  // Pipelines & quarantined rows
  'ontology_register_pipeline',
  'ontology_get_pipeline',
  'ontology_list_pipelines',
  'ontology_run_pipeline',
  'ontology_get_pipeline_build',
  'ontology_upsert_object',
  'ontology_upsert_objects',
  'ontology_list_quarantined_rows',
  'ontology_get_quarantined_row',
  'ontology_replay_quarantined_row',
  'ontology_dismiss_quarantined_row',
  'ontology_replay_quarantined_rows',
  // Time-series
  'ontology_ingest_time_series',
  'ontology_read_time_series',
  // Entity resolution
  'ontology_bind_entity',
  'ontology_lookup_entity',
  'ontology_entity_history',
  // Consumer lag
  'ontology_change_consumer_lag',
]);

export function parseMcpProfile(raw: string, source = 'MCP profile'): McpProfileName {
  const normalized = raw.trim();
  if (normalized === 'agent-core') return 'agent-core';
  if (normalized === 'ingest') return 'ingest';
  if (normalized === 'admin' || normalized === 'full') return 'admin';
  throw new InvalidInput(
    `Invalid ${source}: '${raw}'. Allowed profiles: agent-core, ingest, admin (alias: full).`,
    { code: 'INVALID_INPUT', retryable: false, details: { source, profile: raw } },
  );
}

export function isMcpPath(path: string): boolean {
  return path === '/mcp' || path === '/mcp/' || /^\/mcp\/[^/]+\/?$/.test(path);
}

export function isToolAllowedInProfile(profile: McpProfileName, toolName: string): boolean {
  if (profile === 'admin') return true;
  if (profile === 'agent-core') return MCP_AGENT_CORE_TOOLS.has(toolName);
  return MCP_INGEST_TOOLS.has(toolName);
}

function readStrictHeader(req: Request, name: string): string | undefined {
  const raw = req.headers[name];
  if (raw === undefined) return undefined;
  if (Array.isArray(raw)) {
    const distinct = [...new Set(raw.map(v => v.trim()))];
    if (distinct.length > 1) {
      throw new InvalidInput(`Conflicting values for header ${name}`, {
        code: 'INVALID_INPUT',
        retryable: false,
        details: { header: name },
      });
    }
    return distinct[0] ?? '';
  }
  return raw;
}

function readRequestHeaderProfile(req: Request): McpProfileName | undefined {
  const foundryRaw = readStrictHeader(req, 'x-foundry-mcp-profile');
  const legacyRaw = readStrictHeader(req, 'x-eigos-mcp-profile');
  const foundryParsed = foundryRaw !== undefined ? parseMcpProfile(foundryRaw, 'x-foundry-mcp-profile header') : undefined;
  const legacyParsed = legacyRaw !== undefined ? parseMcpProfile(legacyRaw, 'x-eigos-mcp-profile header') : undefined;
  if (foundryParsed && legacyParsed && foundryParsed !== legacyParsed) {
    throw new InvalidInput('Conflicting MCP profile headers (x-foundry-mcp-profile vs x-eigos-mcp-profile)', {
      code: 'INVALID_INPUT',
      retryable: false,
      details: { headerProfile: foundryParsed, legacyHeaderProfile: legacyParsed },
    });
  }
  return foundryParsed ?? legacyParsed;
}

function readRequestQueryProfile(req: Request): McpProfileName | undefined {
  const raw = req.query.profile;
  if (raw === undefined) return undefined;
  if (Array.isArray(raw)) {
    const distinct = [...new Set(raw.map(item => (typeof item === 'string' ? parseMcpProfile(item, 'profile query parameter') : (() => { throw new InvalidInput('Invalid profile query parameter'); })())))];
    if (distinct.length > 1) {
      throw new InvalidInput('Conflicting profile query parameter values', {
        code: 'INVALID_INPUT',
        retryable: false,
      });
    }
    return distinct[0];
  }
  if (typeof raw !== 'string') {
    throw new InvalidInput('Invalid profile query parameter', { code: 'INVALID_INPUT', retryable: false });
  }
  return parseMcpProfile(raw, 'profile query parameter');
}

function principalAllowedProfiles(principal: Principal, member: boolean): ReadonlySet<McpProfileName> | undefined {
  const constraints: Set<McpProfileName>[] = [];
  if (member) {
    constraints.push(new Set<McpProfileName>(['agent-core']));
  }
  if (principal.mcpProfile) {
    if (principal.mcpProfile !== 'admin') {
      constraints.push(new Set<McpProfileName>([principal.mcpProfile]));
    }
  }
  const scopeProfiles: McpProfileName[] = [];
  for (const scope of principal.scopes) {
    if (!scope.startsWith('mcp:profile:')) continue;
    const raw = scope.slice('mcp:profile:'.length);
    const parsed = parseMcpProfile(raw, 'principal scope');
    if (parsed === 'admin') {
      scopeProfiles.push('agent-core', 'ingest', 'admin');
    } else {
      scopeProfiles.push(parsed);
    }
  }
  if (scopeProfiles.length) {
    constraints.push(new Set(scopeProfiles));
  }
  if (!constraints.length) return undefined;
  let intersection = new Set<McpProfileName>(constraints[0]!);
  for (let i = 1; i < constraints.length; i++) {
    intersection = new Set([...intersection].filter(p => constraints[i]!.has(p)));
  }
  return intersection;
}

export function resolveMcpProfile(
  req: Request,
  principal: Principal,
  options: { member: boolean; defaultProfile?: string },
): McpProfileName {
  const rawPathParam = typeof req.params.profile === 'string' ? req.params.profile : undefined;
  const pathProfile = rawPathParam !== undefined ? parseMcpProfile(rawPathParam, 'MCP path profile') : undefined;
  const queryProfile = readRequestQueryProfile(req);
  const headerProfile = readRequestHeaderProfile(req);

  const specified: Array<{ source: string; profile: McpProfileName }> = [];
  if (pathProfile !== undefined) specified.push({ source: 'path', profile: pathProfile });
  if (queryProfile !== undefined) specified.push({ source: 'query', profile: queryProfile });
  if (headerProfile !== undefined) specified.push({ source: 'header', profile: headerProfile });

  for (let i = 1; i < specified.length; i++) {
    if (specified[i]!.profile !== specified[0]!.profile) {
      throw new InvalidInput(
        `Conflicting MCP profile specifications: ${specified[0]!.source}='${specified[0]!.profile}' vs ${specified[i]!.source}='${specified[i]!.profile}'`,
        {
          code: 'INVALID_INPUT',
          retryable: false,
          details: {
            firstSource: specified[0]!.source,
            firstProfile: specified[0]!.profile,
            secondSource: specified[i]!.source,
            secondProfile: specified[i]!.profile,
          },
        },
      );
    }
  }

  const requested = specified[0]?.profile;
  const allowed = principalAllowedProfiles(principal, options.member);
  if (allowed) {
    if (requested !== undefined) {
      if (!allowed.has(requested)) {
        throw new PermissionDenied(
          `MCP profile '${requested}' exceeds the authenticated principal's allowed profile restriction`,
          {
            code: 'FORBIDDEN',
            retryable: false,
            details: { requested, allowed: [...allowed] },
          },
        );
      }
      return requested;
    }
    // No explicit request profile: pick the narrowest allowed profile (never escalate to admin!).
    if (allowed.has('agent-core')) return 'agent-core';
    if (allowed.has('ingest')) return 'ingest';
    if (allowed.has('admin')) return 'admin';
    throw new PermissionDenied('Authenticated principal has no permitted MCP profile', {
      code: 'FORBIDDEN',
      retryable: false,
    });
  }

  if (requested !== undefined) return requested;

  const configuredDefault = options.defaultProfile ?? foundryEnv('MCP_DEFAULT_PROFILE');
  if (configuredDefault !== undefined && configuredDefault.trim() !== '') {
    return parseMcpProfile(configuredDefault, 'FOUNDRY_MCP_DEFAULT_PROFILE');
  }
  return 'agent-core';
}
