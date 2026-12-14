import { z } from 'zod';
import {
  ProtocolError,
  ProtocolErrorCode,
  RELATED_TASK_META_KEY,
  ResourceNotFoundError,
  type McpServer,
  type Task as McpTask,
  type TaskStatus as McpTaskStatus,
} from '@modelcontextprotocol/server';
import {
  SkillsExtension,
  skillEntry,
  type Skill,
  type SkillReadResult,
  type SkillSource,
} from '@modelcontextprotocol/server/ext/skills';
import {
  Conflict,
  InvalidInput,
  NotFound,
  PermissionDenied,
  requireScope,
  type McpProfileName,
  type Principal,
} from '../../packages/core/identity.js';
import { isToolAllowedInProfile } from './mcp-profiles.js';
import { isSandboxResource } from '../../packages/ontology/sandbox.js';
import type { OntologyDocument } from '../../packages/ontology/schema.js';
import { Access } from '../../packages/runtime/access.js';
import type { Database, Sql } from '../../packages/runtime/database.js';
import type { Metadata, PublishedOntology } from '../../packages/runtime/metadata.js';
import type { Task, Tasks } from '../../packages/runtime/tasks.js';
import { publicError } from './public-error.js';

export interface McpExtensionsContext {
  server: McpServer;
  db: Database;
  metadata: Metadata;
  tasks: Tasks;
  ontologyId: string;
  principal: Principal;
  member: boolean;
  activeProfile: McpProfileName;
  readScope: boolean;
  operatorCatalogAllowed: (ontology?: string) => boolean;
  authorizeMember?: (client: Sql) => Promise<void>;
  publicTask: (task: Task) => unknown;
}

const taskIdParamsSchema = z.strictObject({
  taskId: z.uuid(),
});

const listTasksParamsSchema = z.strictObject({
  cursor: z.string().min(1).max(512).optional(),
  limit: z.number().int().min(1).max(100).optional(),
});

const skillsReadParamsSchema = z.strictObject({
  uri: z.string().min(1).max(512).optional(),
  name: z.string().min(1).max(160).optional(),
  ontology: z.string().min(1).max(80).optional(),
});

const listPromptsParamsSchema = z.strictObject({
  cursor: z.string().min(1).max(512).optional(),
});

const getPromptParamsSchema = z.strictObject({
  name: z.string().min(1).max(160),
  arguments: z.record(z.string(), z.string()).optional(),
});

function rethrowAsMcpError(error: unknown): never {
  if (error instanceof ProtocolError || error instanceof ResourceNotFoundError) {
    throw error;
  }
  const { status, message, code, retryable, reason, requestId, retryAfter, details } = publicError(error);
  const formatted = requestId ? `${message} (request ID: ${requestId})` : message;
  const data = {
    status,
    code,
    retryable,
    ...(reason ? { reason } : {}),
    ...(requestId ? { requestId } : {}),
    ...(retryAfter !== undefined ? { retryAfter } : {}),
    ...(details ? { details } : {}),
  };
  if (error instanceof InvalidInput || error instanceof z.ZodError || status === 400) {
    throw new ProtocolError(ProtocolErrorCode.InvalidParams, formatted, data);
  }
  if (error instanceof NotFound || error instanceof PermissionDenied || error instanceof Conflict || status < 500) {
    throw new ProtocolError(ProtocolErrorCode.InvalidRequest, formatted, data);
  }
  throw new ProtocolError(ProtocolErrorCode.InternalError, formatted, data);
}

function mapFoundryStateToMcpStatus(state: string): McpTaskStatus {
  switch (state) {
    case 'submitted':
    case 'working':
      return 'working';
    case 'input-required':
      return 'input_required';
    case 'completed':
      return 'completed';
    case 'failed':
      return 'failed';
    case 'canceled':
    case 'cancelled':
      return 'cancelled';
    default:
      return 'working';
  }
}

function toIsoTimestamp(value: unknown): string {
  if (value instanceof Date) return value.toISOString();
  if (typeof value === 'string') {
    const parsed = Date.parse(value);
    if (Number.isFinite(parsed)) return new Date(parsed).toISOString();
  }
  return new Date().toISOString();
}

function toMcpTask(task: Task, projectedRaw: unknown): McpTask {
  const projected = (projectedRaw && typeof projectedRaw === 'object' ? projectedRaw : {}) as {
    error?: unknown;
    inputRequest?: { purpose?: unknown };
  };
  let statusMessage: string | undefined;
  if (typeof projected.error === 'string' && projected.error.length > 0) {
    statusMessage = projected.error;
  } else if (typeof projected.inputRequest?.purpose === 'string' && projected.inputRequest.purpose.length > 0) {
    statusMessage = projected.inputRequest.purpose;
  } else if (task.state === 'submitted') {
    statusMessage = 'Queued for execution';
  }
  return {
    taskId: task.id,
    status: mapFoundryStateToMcpStatus(task.state),
    ttl: null,
    createdAt: toIsoTimestamp(task.created_at),
    lastUpdatedAt: toIsoTimestamp(task.updated_at),
    pollInterval: 1000,
    ...(statusMessage !== undefined ? { statusMessage } : {}),
  };
}

const PG_UTC_TIMESTAMP_RE = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?Z$/;

function encodeTaskCursor(cursorCreatedAt: string, id: string): string {
  return Buffer.from(JSON.stringify({ createdAt: cursorCreatedAt, id }), 'utf8').toString('base64url');
}

function decodeTaskCursor(cursor: string): { createdAt: string; id: string } {
  try {
    const decoded = JSON.parse(Buffer.from(cursor, 'base64url').toString('utf8')) as unknown;
    const parsed = z
      .strictObject({
        createdAt: z.string().regex(PG_UTC_TIMESTAMP_RE),
        id: z.uuid(),
      })
      .parse(decoded);
    if (!Number.isFinite(Date.parse(parsed.createdAt))) {
      throw new InvalidInput('Invalid task pagination cursor');
    }
    return parsed;
  } catch {
    throw new InvalidInput('Invalid task pagination cursor');
  }
}

function toSkillSlug(raw: string, fallback: string, maxLen = 56): string {
  const normalized = raw
    .replace(/([a-z0-9])([A-Z])/g, '$1-$2')
    .replace(/([A-Z]+)([A-Z][a-z])/g, '$1-$2')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-+|-+$/g, '')
    .slice(0, maxLen)
    .replace(/-+$/g, '');
  return normalized.length > 0 && /^[\da-z]+(?:-[\da-z]+)*$/.test(normalized) ? normalized : fallback;
}

function sanitizeDescription(raw: string | undefined, fallback: string): string {
  const collapsed = (raw ?? '').replace(/\s+/g, ' ').trim();
  const chosen = collapsed.length > 0 ? collapsed : fallback;
  return chosen.length > 1000 ? `${chosen.slice(0, 997)}...` : chosen;
}

function formatSkillFrontmatter(params: {
  name: string;
  description: string;
  metadata: Record<string, string>;
}): string {
  const lines = [
    '---',
    `name: ${JSON.stringify(params.name)}`,
    `description: ${JSON.stringify(params.description)}`,
    'metadata:',
  ];
  for (const [k, v] of Object.entries(params.metadata)) {
    lines.push(`  ${k}: ${JSON.stringify(v)}`);
  }
  lines.push('---');
  return lines.join('\n');
}

interface GovernedSkillRecord {
  name: string;
  apiName: string;
  description: string;
  skill: Skill;
  markdown: string;
  contractsJson: string;
  filesByUri: Map<string, { text: string; mimeType: string }>;
}

interface GovernedSkillCatalogSnapshot {
  ontology: string;
  skills: GovernedSkillRecord[];
  byManifestUri: Map<string, GovernedSkillRecord>;
  byName: Map<string, GovernedSkillRecord>;
  filesByUri: Map<string, { text: string; mimeType: string }>;
}

async function loadGovernedOntologyDocument(
  ctx: McpExtensionsContext,
  requestedOntology?: string,
): Promise<{ model: PublishedOntology; document: OntologyDocument }> {
  const targetOntology = requestedOntology ?? ctx.ontologyId;
  if (ctx.member && requestedOntology && requestedOntology !== 'Eigos') {
    throw new PermissionDenied('Account Skills use the live Eigos Ontology');
  }
  if (!ctx.member && !ctx.readScope) {
    if (!ctx.operatorCatalogAllowed(requestedOntology)) {
      requireScope(ctx.principal, 'ontology:read');
    }
  }
  if (ctx.member && ctx.authorizeMember) {
    await ctx.db.transaction(ctx.authorizeMember);
  }
  const model = await ctx.metadata.active(targetOntology);
  const access = await Access.load(ctx.db, ctx.principal, undefined, [model.document.id]);
  if (!ctx.member && !ctx.readScope) {
    access.require('Eigos', 'view_definition', 'Eigos');
  }
  const canAdminister = access.allows({
    ontology: model.document.id,
    resource: model.document.id,
    permission: 'edit_definition',
  });
  const document = access.describe(model, true, (kind, name) => {
    if (!ctx.db.sandboxEnabled && isSandboxResource(model, kind, name)) return false;
    if (kind === 'object' && !canAdminister && !access.canRead(model, name)) return false;
    return true;
  });
  const requirements = access.dataRequirements();
  const ontologies = [...new Set(requirements.map(req => req.ontology))];
  await access.refresh(undefined, ontologies.length ? ontologies : undefined);
  if (!(await access.checkReturnRequirements(requirements))) {
    throw new PermissionDenied('Result permissions changed');
  }
  return { model, document };
}

async function buildGovernedSkillsCatalog(
  ctx: McpExtensionsContext,
  requestedOntology?: string,
): Promise<GovernedSkillCatalogSnapshot> {
  const { model, document } = await loadGovernedOntologyDocument(ctx, requestedOntology);
  const ontologySlug = toSkillSlug(document.id, 'ontology', 48);
  const usedNames = new Set<string>();
  const allocName = (candidate: string, fallback: string): string => {
    const base = toSkillSlug(candidate, fallback, 56);
    if (!usedNames.has(base)) {
      usedNames.add(base);
      return base;
    }
    for (let idx = 2; idx < 1000; idx++) {
      const next = `${base.slice(0, 58)}-${idx}`;
      if (!usedNames.has(next)) {
        usedNames.add(next);
        return next;
      }
    }
    throw new Conflict(`Duplicate governed skill name: ${base}`);
  };

  const objectByName = new Map(document.objectTypes.map(o => [o.apiName, o]));
  const interfaceByName = new Map(document.interfaceTypes.map(i => [i.apiName, i]));
  const linkByName = new Map(document.linkTypes.map(l => [l.apiName, l]));
  const functionByName = new Map(document.functionTypes.filter(fn => !fn.edits).map(fn => [fn.apiName, fn]));
  const actionByName = new Map(document.actionTypes.map(a => [a.apiName, a]));

  const records: GovernedSkillRecord[] = [];
  const allFilesByUri = new Map<string, { text: string; mimeType: string }>();

  const registerSkillRecord = async (spec: {
    skillName: string;
    apiName: string;
    description: string;
    metadata: Record<string, string>;
    bodyLines: string[];
    contracts: Record<string, unknown>;
  }) => {
    const frontmatter = formatSkillFrontmatter({
      name: spec.skillName,
      description: spec.description,
      metadata: spec.metadata,
    });
    const markdown = `${frontmatter}\n\n${spec.bodyLines.join('\n')}\n`;
    const contractsJson = JSON.stringify(spec.contracts, null, 2);
    const skillPath = `${ontologySlug}/${spec.skillName}`;
    const built = await skillEntry(skillPath, {
      'SKILL.md': markdown,
      'references/contracts.json': contractsJson,
    });
    const filesByUri = new Map<string, { text: string; mimeType: string }>();
    const manifestUri = `skill://${skillPath}/SKILL.md`;
    const contractsUri = `skill://${skillPath}/references/contracts.json`;
    filesByUri.set(manifestUri, { text: markdown, mimeType: 'text/markdown' });
    filesByUri.set(contractsUri, { text: contractsJson, mimeType: 'application/json' });
    for (const [uri, file] of filesByUri) allFilesByUri.set(uri, file);
    records.push({
      name: spec.skillName,
      apiName: spec.apiName,
      description: spec.description,
      skill: built,
      markdown,
      contractsJson,
      filesByUri,
    });
  };

  const overviewName = allocName(`${ontologySlug}-overview`, 'ontology-overview');
  const overviewDescription = sanitizeDescription(
    `Governed ${document.id} Ontology capability index (version ${document.version}) scoped to the caller's authorized objects, functions, and actions.`,
    `Governed ${document.id} Ontology capability index.`,
  );
  const overviewLines: string[] = [
    `# ${document.id} Ontology Skill Overview`,
    '',
    `- **Ontology**: \`${document.id}\` (version \`${document.version}\`, definition \`${model.digest}\`)`,
    `- **Authorized Object Types (${document.objectTypes.length})**: ${document.objectTypes.map(o => `\`${o.apiName}\``).join(', ') || '_none_'}`,
    `- **Authorized Interfaces (${document.interfaceTypes.length})**: ${document.interfaceTypes.map(i => `\`${i.apiName}\``).join(', ') || '_none_'}`,
    `- **Authorized Functions (${functionByName.size})**: ${[...functionByName.keys()].map(f => `\`${f}\``).join(', ') || '_none_'}`,
    `- **Authorized Actions (${document.actionTypes.length})**: ${document.actionTypes.map(a => `\`${a.apiName}\``).join(', ') || '_none_'}`,
  ];
  if (document.actionTypes.length > 0) {
    overviewLines.push('', '## Authorized Actions');
    for (const action of document.actionTypes) {
      const params = [
        ...Object.keys(action.parameters ?? {}),
        ...Object.keys(action.objectParameters ?? {}),
      ];
      overviewLines.push(
        `- \`${action.apiName}\`${action.description ? `: ${action.description}` : ''}${params.length ? ` (inputs: ${params.map(p => `\`${p}\``).join(', ')})` : ''}`,
      );
    }
  }
  if (functionByName.size > 0) {
    overviewLines.push('', '## Authorized Read Functions');
    for (const fn of functionByName.values()) {
      const params = Object.keys(fn.parameters ?? {});
      overviewLines.push(
        `- \`${fn.apiName}\`${fn.description ? `: ${fn.description}` : ''}${params.length ? ` (inputs: ${params.map(p => `\`${p}\``).join(', ')})` : ''}`,
      );
    }
  }

  await registerSkillRecord({
    skillName: overviewName,
    apiName: 'overview',
    description: overviewDescription,
    metadata: {
      ontology: document.id,
      version: String(document.version),
      definition: model.digest,
      kind: 'ontology-overview',
    },
    bodyLines: overviewLines,
    contracts: {
      ontology: document.id,
      version: document.version,
      definition: model.digest,
      objects: document.objectTypes.map(({ apiName, description, primaryKey, properties, interfaces }) => ({
        apiName,
        description,
        primaryKey,
        properties: Object.keys(properties),
        interfaces: Object.keys(interfaces),
      })),
      interfaces: document.interfaceTypes.map(({ apiName, description, properties, actions, links }) => ({
        apiName,
        description,
        properties: Object.keys(properties),
        actions: Object.keys(actions),
        links: Object.keys(links),
      })),
      links: document.linkTypes.map(({ apiName, description, from, to }) => ({
        apiName,
        description,
        from,
        to,
      })),
      functions: [...functionByName.values()].map(({ apiName, description, parameters, returns }) => ({
        apiName,
        description,
        parameters,
        returns,
      })),
      actions: document.actionTypes.map(({ apiName, description, parameters, objectParameters, submissionCriteria, result }) => ({
        apiName,
        description,
        parameters,
        objectParameters,
        submissionCriteria,
        result,
      })),
    },
  });

  for (const profile of document.agentProfiles ?? []) {
    const profileObjects = (profile.objects ?? []).flatMap(n => (objectByName.has(n) ? [objectByName.get(n)!] : []));
    const profileInterfaces = (profile.interfaces ?? []).flatMap(n => (interfaceByName.has(n) ? [interfaceByName.get(n)!] : []));
    const profileLinks = (profile.links ?? []).flatMap(n => (linkByName.has(n) ? [linkByName.get(n)!] : []));
    const profileFunctions = (profile.functions ?? []).flatMap(n => (functionByName.has(n) ? [functionByName.get(n)!] : []));
    const profileActions = (profile.actions ?? []).flatMap(n => (actionByName.has(n) ? [actionByName.get(n)!] : []));
    const profileInstructions = profile.instructions ?? [];
    if (
      profileObjects.length === 0 &&
      profileInterfaces.length === 0 &&
      profileFunctions.length === 0 &&
      profileActions.length === 0 &&
      profileInstructions.length === 0
    ) {
      continue;
    }

    const skillName = allocName(profile.apiName, 'agent-profile');
    const description = sanitizeDescription(
      `${document.id} ${profile.apiName} domain skill (${profile.terms.slice(0, 6).join(', ') || profile.apiName}).`,
      `${document.id} ${profile.apiName} domain skill.`,
    );
    const lines: string[] = [
      `# ${profile.apiName}`,
      '',
      `- **Ontology**: \`${document.id}\` (version \`${document.version}\`)`,
      `- **Profile**: \`${profile.apiName}\``,
      ...(profile.terms.length > 0 ? [`- **Trigger Terms**: ${profile.terms.join(', ')}`] : []),
    ];
    if (profileObjects.length > 0) {
      lines.push('', '## Object Types');
      for (const obj of profileObjects) {
        lines.push(`- \`${obj.apiName}\`${obj.description ? `: ${obj.description}` : ''}`);
      }
    }
    if (profileActions.length > 0) {
      lines.push('', '## Actions');
      for (const act of profileActions) {
        lines.push(`- \`${act.apiName}\`${act.description ? `: ${act.description}` : ''}`);
      }
    }
    if (profileFunctions.length > 0) {
      lines.push('', '## Functions');
      for (const fn of profileFunctions) {
        lines.push(`- \`${fn.apiName}\`${fn.description ? `: ${fn.description}` : ''}`);
      }
    }
    if (profileInstructions.length > 0) {
      lines.push('', '## Operational Guidance');
      for (const hint of profileInstructions) {
        const target = hint.action ? `Action \`${hint.action}\`: ` : hint.function ? `Function \`${hint.function}\`: ` : '';
        lines.push(`- ${target}${hint.text}`);
      }
    }

    await registerSkillRecord({
      skillName,
      apiName: profile.apiName,
      description,
      metadata: {
        ontology: document.id,
        version: String(document.version),
        definition: model.digest,
        kind: 'agent-profile',
        profile: profile.apiName,
      },
      bodyLines: lines,
      contracts: {
        ontology: document.id,
        version: document.version,
        definition: model.digest,
        profile: profile.apiName,
        terms: profile.terms,
        objects: profileObjects.map(({ apiName, description: desc, primaryKey, properties }) => ({
          apiName,
          description: desc,
          primaryKey,
          properties: Object.keys(properties),
        })),
        interfaces: profileInterfaces.map(({ apiName, description: desc, properties, actions }) => ({
          apiName,
          description: desc,
          properties: Object.keys(properties),
          actions: Object.keys(actions),
        })),
        links: profileLinks.map(({ apiName, description: desc, from, to }) => ({
          apiName,
          description: desc,
          from,
          to,
        })),
        functions: profileFunctions.map(({ apiName, description: desc, parameters, returns }) => ({
          apiName,
          description: desc,
          parameters,
          returns,
        })),
        actions: profileActions.map(({ apiName, description: desc, parameters, objectParameters, submissionCriteria, result }) => ({
          apiName,
          description: desc,
          parameters,
          objectParameters,
          submissionCriteria,
          result,
        })),
        instructions: profileInstructions,
      },
    });
  }

  records.sort((a, b) => (a.skill.uri < b.skill.uri ? -1 : a.skill.uri > b.skill.uri ? 1 : 0));
  const byManifestUri = new Map<string, GovernedSkillRecord>();
  const byName = new Map<string, GovernedSkillRecord>();
  for (const rec of records) {
    byManifestUri.set(rec.skill.uri, rec);
    byName.set(rec.name, rec);
    byName.set(rec.apiName, rec);
    byName.set(rec.apiName.toLowerCase(), rec);
  }
  return {
    ontology: document.id,
    skills: records,
    byManifestUri,
    byName,
    filesByUri: allFilesByUri,
  };
}

/**
 * Attaches standard MCP Tasks (`tasks/get`, `tasks/list`, `tasks/result`, `tasks/cancel`)
 * and governed Ontology Skills (`io.modelcontextprotocol/skills`, `skills/list`, `skills/get`,
 * `skills/read`, `resources/read`, and `prompts/list` + `prompts/get`) onto an `McpServer`
 * while keeping existing `submit_task` and `get_task` tools unchanged.
 */
export function attachMcpTasksAndSkills(ctx: McpExtensionsContext): void {
  const { server, db, tasks, ontologyId, principal, member, activeProfile, authorizeMember, publicTask } = ctx;
  const underlying = server.server;
  const allowTaskRead = member || isToolAllowedInProfile(activeProfile, 'get_task');
  const allowTaskManage = member || activeProfile === 'admin';
  const denyTaskMethod = (method: string): never => {
    rethrowAsMcpError(
      new PermissionDenied(
        `MCP method '${method}' is not allowed under profile '${activeProfile}'`,
        { code: 'FORBIDDEN', retryable: false, details: { method, profile: activeProfile } },
      ),
    );
  };

  let cachedDefaultCatalog: Promise<GovernedSkillCatalogSnapshot> | undefined;
  const getCatalog = (requestedOntology?: string): Promise<GovernedSkillCatalogSnapshot> => {
    if (!requestedOntology || requestedOntology === ontologyId) {
      cachedDefaultCatalog ??= buildGovernedSkillsCatalog(ctx, undefined);
      return cachedDefaultCatalog;
    }
    return buildGovernedSkillsCatalog(ctx, requestedOntology);
  };

  const skillSource: SkillSource = {
    async list({ cursor }) {
      try {
        const snapshot = await getCatalog();
        let startIndex = 0;
        if (cursor !== undefined) {
          const found = snapshot.skills.findIndex(entry => entry.skill.uri > cursor);
          startIndex = found === -1 ? snapshot.skills.length : found;
        }
        const pageSize = 50;
        const slice = snapshot.skills.slice(startIndex, startIndex + pageSize).map(entry => entry.skill);
        const hasMore = startIndex + pageSize < snapshot.skills.length;
        return {
          skills: slice,
          ...(hasMore && slice.length > 0 ? { nextCursor: slice[slice.length - 1]!.uri } : {}),
        };
      } catch (error) {
        rethrowAsMcpError(error);
      }
    },
    async get(uri) {
      try {
        const snapshot = await getCatalog();
        const canonical = new URL(uri).href;
        return snapshot.byManifestUri.get(canonical)?.skill;
      } catch (error) {
        rethrowAsMcpError(error);
      }
    },
    async read(uri): Promise<SkillReadResult | undefined> {
      try {
        const snapshot = await getCatalog();
        const canonical = new URL(uri).href;
        return snapshot.filesByUri.get(canonical);
      } catch (error) {
        rethrowAsMcpError(error);
      }
    },
    async listResources() {
      try {
        const snapshot = await getCatalog();
        return snapshot.skills.map(entry => ({
          uri: entry.skill.uri,
          name: entry.name,
          description: entry.description,
          mimeType: 'text/markdown',
        }));
      } catch (error) {
        rethrowAsMcpError(error);
      }
    },
  };

  new SkillsExtension({ source: skillSource, strict: true }).attach(server);

  if (allowTaskRead) {
    underlying.registerCapabilities({
      tasks: {
        ...(allowTaskManage ? { list: {}, cancel: {} } : {}),
        requests: {
          tools: {
            call: {},
          },
        },
      },
    });
  }

  let canAttachPrompts = true;
  try {
    underlying.assertCanSetRequestHandler('prompts/list');
    underlying.assertCanSetRequestHandler('prompts/get');
  } catch {
    canAttachPrompts = false;
  }
  if (canAttachPrompts) {
    underlying.registerCapabilities({ prompts: {} });
  }

  if (allowTaskRead) {
    underlying.setRequestHandler('tasks/get', { params: taskIdParamsSchema }, async params => {
      try {
        if (member && authorizeMember) await db.transaction(authorizeMember);
        const task = await tasks.get(principal, params.taskId);
        if (!allowTaskManage && task.input.paClient && task.input.paClient !== principal.clientId) {
          throw new NotFound('Task is unavailable');
        }
        const projected = publicTask(task);
        return toMcpTask(task, projected);
      } catch (error) {
        rethrowAsMcpError(error);
      }
    });

    underlying.setRequestHandler('tasks/result', { params: taskIdParamsSchema }, async params => {
      try {
        if (member && authorizeMember) await db.transaction(authorizeMember);
        const task = await tasks.get(principal, params.taskId);
        if (!allowTaskManage && task.input.paClient && task.input.paClient !== principal.clientId) {
          throw new NotFound('Task is unavailable');
        }
        const projected = publicTask(task);
        const text = JSON.stringify(projected);
        const structuredContent = JSON.parse(text) as Record<string, unknown>;
        const projectedError = (projected as { error?: unknown } | null)?.error;
        const isError = task.state === 'failed' || (typeof projectedError === 'string' && projectedError.length > 0);
        return {
          content: [{ type: 'text' as const, text }],
          structuredContent,
          ...(isError ? { isError: true } : {}),
          _meta: {
            [RELATED_TASK_META_KEY]: { taskId: task.id },
          },
        };
      } catch (error) {
        rethrowAsMcpError(error);
      }
    });
  } else {
    underlying.setRequestHandler('tasks/get', { params: z.unknown() }, async () => denyTaskMethod('tasks/get'));
    underlying.setRequestHandler('tasks/result', { params: z.unknown() }, async () => denyTaskMethod('tasks/result'));
  }

  if (allowTaskManage) {
    underlying.setRequestHandler('tasks/list', { params: listTasksParamsSchema }, async (params = {}) => {
      try {
        requireScope(principal, 'tasks:read');
        if (member && authorizeMember) await db.transaction(authorizeMember);
        const pageSize = params.limit ?? 50;
        const cursor = params.cursor ? decodeTaskCursor(params.cursor) : undefined;
        const table = `${db.schema}.tasks`;
        type CursorTaskRow = Task & { cursor_created_at: string };
        const queryResult = cursor
          ? await db.query<CursorTaskRow>(
              `SELECT *, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cursor_created_at
                 FROM ${table}
                WHERE owner = $1 AND ontology = $2
                  AND (created_at, id) < ($3::timestamptz, $4::uuid)
                ORDER BY created_at DESC, id DESC
                LIMIT $5`,
              [principal.owner, ontologyId, cursor.createdAt, cursor.id, pageSize + 1],
            )
          : await db.query<CursorTaskRow>(
              `SELECT *, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"Z"') AS cursor_created_at
                 FROM ${table}
                WHERE owner = $1 AND ontology = $2
                ORDER BY created_at DESC, id DESC
                LIMIT $3`,
              [principal.owner, ontologyId, pageSize + 1],
            );

        const hasMore = queryResult.rows.length > pageSize;
        const pageRows = hasMore ? queryResult.rows.slice(0, pageSize) : queryResult.rows;
        const mapped: McpTask[] = [];
        for (const rawRow of pageRows) {
          const visible = await tasks.visible(principal, rawRow);
          mapped.push(toMcpTask(visible, publicTask(visible)));
        }
        const lastRow = pageRows[pageRows.length - 1];
        return {
          tasks: mapped,
          ...(hasMore && lastRow ? { nextCursor: encodeTaskCursor(lastRow.cursor_created_at, lastRow.id) } : {}),
        };
      } catch (error) {
        rethrowAsMcpError(error);
      }
    });

    underlying.setRequestHandler('tasks/cancel', { params: taskIdParamsSchema }, async params => {
      try {
        if (member && authorizeMember) await db.transaction(authorizeMember);
        const canceled = await tasks.cancel(principal, params.taskId);
        const projected = publicTask(canceled);
        return toMcpTask(canceled, projected);
      } catch (error) {
        rethrowAsMcpError(error);
      }
    });
  } else {
    underlying.setRequestHandler('tasks/list', { params: z.unknown() }, async () => denyTaskMethod('tasks/list'));
    underlying.setRequestHandler('tasks/cancel', { params: z.unknown() }, async () => denyTaskMethod('tasks/cancel'));
  }

  underlying.setRequestHandler('skills/read', { params: skillsReadParamsSchema }, async params => {
    try {
      if (!params.uri && !params.name) {
        throw new InvalidInput('Supply either uri or name to read a governed Ontology skill');
      }
      const snapshot = await getCatalog(params.ontology);
      if (params.uri) {
        let canonical: string;
        try {
          canonical = new URL(params.uri).href;
        } catch {
          throw new InvalidInput(`Invalid skill URI: ${params.uri}`);
        }
        const directSkill = snapshot.byManifestUri.get(canonical);
        if (directSkill) {
          return {
            uri: directSkill.skill.uri,
            name: directSkill.name,
            description: directSkill.description,
            mimeType: 'text/markdown',
            text: directSkill.markdown,
            frontmatter: directSkill.skill.frontmatter,
            resources: directSkill.skill.resources,
          };
        }
        const file = snapshot.filesByUri.get(canonical);
        if (!file) throw new NotFound(`Skill resource not found: ${params.uri}`);
        return {
          uri: canonical,
          mimeType: file.mimeType,
          text: file.text,
        };
      }
      const matched =
        snapshot.byName.get(params.name!) ??
        snapshot.byName.get(params.name!.toLowerCase()) ??
        snapshot.byName.get(toSkillSlug(params.name!, '', 64));
      if (!matched) {
        throw new NotFound(`Skill is unavailable or unauthorized: ${params.name}`);
      }
      return {
        uri: matched.skill.uri,
        name: matched.name,
        description: matched.description,
        mimeType: 'text/markdown',
        text: matched.markdown,
        frontmatter: matched.skill.frontmatter,
        resources: matched.skill.resources,
      };
    } catch (error) {
      rethrowAsMcpError(error);
    }
  });

  if (canAttachPrompts) {
    underlying.setRequestHandler('prompts/list', { params: listPromptsParamsSchema }, async (params = {}) => {
      try {
        const snapshot = await getCatalog();
        let startIndex = 0;
        if (params.cursor !== undefined) {
          const found = snapshot.skills.findIndex(entry => entry.name > params.cursor!);
          startIndex = found === -1 ? snapshot.skills.length : found;
        }
        const prompts = snapshot.skills.slice(startIndex).map(entry => ({
          name: entry.name,
          title: entry.apiName === 'overview' ? `${snapshot.ontology} Overview` : entry.apiName,
          description: entry.description,
          arguments: [
            {
              name: 'ontology',
              description: 'Optional Ontology ID override',
              required: false,
            },
          ],
        }));
        return { prompts };
      } catch (error) {
        rethrowAsMcpError(error);
      }
    });

    underlying.setRequestHandler('prompts/get', { params: getPromptParamsSchema }, async params => {
      try {
        const snapshot = await getCatalog(params.arguments?.ontology);
        const matched =
          snapshot.byName.get(params.name) ??
          snapshot.byName.get(params.name.toLowerCase()) ??
          snapshot.byName.get(toSkillSlug(params.name, '', 64));
        if (!matched) {
          throw new InvalidInput(`Unknown or unauthorized Ontology prompt: ${params.name}`);
        }
        return {
          description: matched.description,
          messages: [
            {
              role: 'user' as const,
              content: {
                type: 'text' as const,
                text: matched.markdown,
              },
            },
          ],
        };
      } catch (error) {
        rethrowAsMcpError(error);
      }
    });
  }
}
