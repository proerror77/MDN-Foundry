import { AgentCard, Task as A2ATask, type SendMessageRequest, type GetTaskRequest, type CancelTaskRequest, type ListTasksRequest, type StreamResponse } from '@a2a-js/sdk';
import type { A2ARequestHandler, ServerCallContext, User } from '@a2a-js/sdk/server';
import { UnsupportedOperationError, PushNotificationNotSupportedError, ExtendedAgentCardNotConfiguredError, RequestMalformedError, TaskNotFoundError, TaskNotCancelableError, JsonRpcTransportError, A2AError } from '@a2a-js/sdk/errors';
import { PermissionDenied, Unauthorized, type Principal } from '../../packages/core/identity.js';
import { z } from 'zod';
import { actionCallSchema, actionResultReadSchema } from '../../packages/ontology/invocation.js';
import {
  a2aInterfaceActionCallSchema,
  buildOntologyContractExtension,
  ONTOLOGY_CONTRACT_EXTENSION_URI,
  type OntologyContractDeclaration,
} from '../../packages/ontology/network-federation.js';
import type { Sql } from '../../packages/runtime/database.js';
import type { Metadata } from '../../packages/runtime/metadata.js';
import { extractOntologyContracts } from '../../packages/runtime/network-federation.js';
import { PARequests } from '../../packages/runtime/pa.js';
import { publicTaskError, publicTaskResult, Tasks, type Task, type TaskResultProjection } from '../../packages/runtime/tasks.js';
import { publicError } from './public-error.js';

export class AgentUser implements User {
  readonly isAuthenticated = true;
  constructor(readonly principal: Principal, readonly authorizeSubmission?: (client: Sql) => Promise<void>) {}
  get userName() { return this.principal.owner; }
}
const states: Record<string, string> = { submitted: 'TASK_STATE_SUBMITTED', working: 'TASK_STATE_WORKING', completed: 'TASK_STATE_COMPLETED', failed: 'TASK_STATE_FAILED', canceled: 'TASK_STATE_CANCELED', 'input-required': 'TASK_STATE_INPUT_REQUIRED' };
const memberAction = z.strictObject({
  action: actionCallSchema.safeExtend({ scenarioId: z.never().optional() }),
  read: actionResultReadSchema.optional(),
});
const taskView = (task: Task, projectResult: TaskResultProjection) => {
  const result = publicTaskResult(task, projectResult);
  return A2ATask.fromJSON({ id: task.id, contextId: task.conversation_id ?? task.id, status: { state: states[task.state], timestamp: task.updated_at.toISOString() },
    artifacts: result ? [{ artifactId: task.id, name: 'Task result', parts: [{ data: result, mediaType: 'application/json' }] }] : [], metadata: { error: publicTaskError(task) } });
};
export function agentCard(
  url: string,
  profile?: {
    name: string;
    description: string;
    skills: Pick<AgentCard['skills'][number], 'id' | 'name' | 'description' | 'tags'>[];
    ontologyContracts?: readonly OntologyContractDeclaration[];
  },
): AgentCard {
  const { ontologyContracts, ...rest } = profile ?? {};
  return AgentCard.fromJSON({
    name: 'EIGOS',
    description: 'Source-backed inquiries and calendar-backed scenario scheduling through Ontology queries, functions and actions.',
    version: '0.2.0',
    supportedInterfaces: [{ url: url + '/a2a', protocolBinding: 'JSONRPC', protocolVersion: '1.0' }],
    capabilities: {
      streaming: false,
      pushNotifications: false,
      ...(ontologyContracts?.length ? { extensions: [buildOntologyContractExtension(ontologyContracts)] } : {}),
    },
    defaultInputModes: ['text/plain', 'application/json'],
    defaultOutputModes: ['application/json'],
    skills: [
      { id: 'rideEstimate', name: 'Ride estimate', description: 'Find route endpoints and return provider price estimates.', tags: ['ride', 'estimate'] },
      { id: 'calendarPlanning', name: 'Calendar planning', description: 'Request calendar availability from the original PA and compare scheduling scenarios without external calendar writes.', tags: ['calendar', 'scheduling', 'scenario'] },
    ],
    ...rest,
    securitySchemes: { bearer: { httpAuthSecurityScheme: { scheme: 'Bearer' } } },
    securityRequirements: [{ schemes: { bearer: { list: [] } } }],
  });
}

/** Return an AgentCard JSON object enriched with active Ontology contract extensions when absent. */
export function agentCardJsonWithContracts(card: AgentCard, contracts: readonly OntologyContractDeclaration[]) {
  const json = AgentCard.toJSON(card) as Record<string, unknown>;
  if (!contracts.length) return json;
  const capabilities = (json.capabilities && typeof json.capabilities === 'object' ? { ...(json.capabilities as Record<string, unknown>) } : {}) as Record<string, unknown>;
  const existing = Array.isArray(capabilities.extensions) ? [...capabilities.extensions] : [];
  const hasContractExt = existing.some(
    ext => ext && typeof ext === 'object' && (ext as { uri?: unknown }).uri === ONTOLOGY_CONTRACT_EXTENSION_URI,
  );
  if (!hasContractExt) existing.push(buildOntologyContractExtension(contracts));
  capabilities.extensions = existing;
  return { ...json, capabilities };
}

export const A2A_GATEWAY_ERROR_CODE = {
  UNAUTHENTICATED: -32011,
  PERMISSION_DENIED: -32013,
  CONFLICT: -32019,
  UNPROCESSABLE_ENTITY: -32022,
  RATE_LIMITED: -32029,
  SERVICE_UNAVAILABLE: -32053,
} as const;

function a2aStatusError(
  code: number,
  status: number,
  message: string,
  extra?: Record<string, unknown>,
) {
  return new JsonRpcTransportError({
    jsonrpc: '2.0',
    id: null,
    error: {
      code,
      message,
      data: { status, ...extra },
    },
  });
}

export class A2A implements A2ARequestHandler {
  constructor(
    private readonly tasks: Tasks,
    private readonly card: AgentCard,
    private readonly projectResult: TaskResultProjection,
    private readonly metadata?: Metadata,
  ) {}
  private user(context: ServerCallContext) {
    if (!(context.user instanceof AgentUser)) throw new Unauthorized('Authenticated user required');
    return context.user;
  }
  async getAgentCard(): Promise<AgentCard> {
    if (!this.metadata) return this.card;
    try {
      const model = await this.metadata.active();
      return AgentCard.fromJSON(agentCardJsonWithContracts(this.card, extractOntologyContracts(model)));
    } catch {
      return this.card;
    }
  }
  private async task(operation: () => Promise<Task>, cancel = false) {
    try {
      return taskView(await operation(), this.projectResult);
    } catch (error) {
      if (error instanceof A2AError) throw error;
      const { status, message, code, retryable, requestId, retryAfter, retryAfterAt, details } = publicError(error);
      const extra: Record<string, unknown> = {
        code,
        retryable,
        ...(details ? { details } : {}),
      };
      if (status === 404) throw new TaskNotFoundError(message);
      if (status === 409 && cancel) throw new TaskNotCancelableError(message);
      if (status === 401) throw a2aStatusError(A2A_GATEWAY_ERROR_CODE.UNAUTHENTICATED, status, message, extra);
      if (status === 403) throw a2aStatusError(A2A_GATEWAY_ERROR_CODE.PERMISSION_DENIED, status, message, extra);
      if (status === 409) throw a2aStatusError(A2A_GATEWAY_ERROR_CODE.CONFLICT, status, message, extra);
      if (status === 422) throw a2aStatusError(A2A_GATEWAY_ERROR_CODE.UNPROCESSABLE_ENTITY, status, message, extra);
      if (status === 429) {
        const a2aRetryAfter = retryAfterAt ?? retryAfter;
        const detail = a2aRetryAfter !== undefined ? `${message} (retry after ${a2aRetryAfter})` : message;
        throw a2aStatusError(A2A_GATEWAY_ERROR_CODE.RATE_LIMITED, status, detail, {
          ...extra,
          ...(a2aRetryAfter !== undefined ? { retryAfter: a2aRetryAfter } : {}),
          ...(retryAfter !== undefined ? { retryAfterSeconds: retryAfter } : {}),
        });
      }
      if (status === 503 || status === 504) throw a2aStatusError(A2A_GATEWAY_ERROR_CODE.SERVICE_UNAVAILABLE, status, message, extra);
      if (status < 500) throw new RequestMalformedError(message);
      throw new Error(requestId ? `${message} (request ID: ${requestId})` : message);
    }
  }
  async sendMessage(params: SendMessageRequest, context: ServerCallContext): Promise<A2ATask> {
    return this.task(async () => {
      const message = params.message;
      if (!message?.messageId) throw new RequestMalformedError('Message ID is required');
      const text = message.parts.flatMap(part => part.content?.$case === 'text' ? [part.content.value] : []).join('\n');
      const { principal, authorizeSubmission } = this.user(context);
      const dataParts = message.parts.filter(part => part.content?.$case === 'data');
      const hasUnsupportedPart = message.parts.some(part => part.content?.$case !== 'text' && part.content?.$case !== 'data');
      if (dataParts.length > 1) throw new RequestMalformedError('At most one structured data part may be sent per message');
      const dataPart = dataParts[0]?.content;
      const data = dataPart?.$case === 'data' ? dataPart.value as Record<string, unknown> : undefined;
      if (message.taskId) {
        if (!data?.paResponse) throw new RequestMalformedError('Continuation requires the PA response for the original task');
        return new PARequests(this.tasks).respond(principal, message.taskId, data.paResponse, message.contextId || undefined, authorizeSubmission);
      }
      if (data?.kind === 'ontology.interface_action_call') {
        if (hasUnsupportedPart) throw new RequestMalformedError('Unsupported message part in InterfaceActionCall');
        if (!principal.scopes.includes('ontology:write')) {
          throw new PermissionDenied('ontology:write scope is required for InterfaceActionCall');
        }
        if (!this.metadata) {
          throw new RequestMalformedError('Ontology metadata is required to verify InterfaceActionCall contracts');
        }
        const parsed = a2aInterfaceActionCallSchema.safeParse(data);
        if (!parsed.success) throw new RequestMalformedError('Invalid Ontology InterfaceActionCall payload');
        const call = parsed.data;
        if (call.read && !principal.scopes.includes('ontology:read')) {
          throw new PermissionDenied('ontology:read scope is required when InterfaceActionCall specifies read');
        }
        if (call.termsDigest && call.input.approval !== undefined) {
          const approvalDigest =
            call.input.approval && typeof call.input.approval === 'object'
              ? (call.input.approval as { termsDigest?: unknown }).termsDigest
              : undefined;
          if (typeof approvalDigest !== 'string' || approvalDigest !== call.termsDigest) {
            throw new RequestMalformedError('InterfaceActionCall approval.termsDigest must match termsDigest');
          }
        }
        const model = await this.metadata.active();
        let resolvedInterface = call.interface;
        const matchedImport = (model.document.imports ?? []).find(item => item.digest === call.contractDigest);
        if (matchedImport) {
          const declaredInterfaces = new Set(
            ((matchedImport.document as { interfaceTypes?: { apiName: string }[] } | undefined)?.interfaceTypes ?? []).map(
              iface => iface.apiName,
            ),
          );
          const stripped =
            matchedImport.namespace && call.interface.startsWith(matchedImport.namespace)
              ? call.interface.slice(matchedImport.namespace.length)
              : call.interface;
          if (!declaredInterfaces.has(stripped)) {
            throw new RequestMalformedError(`Interface ${call.interface} is not part of contract ${call.contractDigest}`);
          }
          const namespaced = matchedImport.namespace + stripped;
          if (!model.interfaces.has(namespaced)) {
            throw new RequestMalformedError(`Interface ${namespaced} is not mounted in active Ontology`);
          }
          resolvedInterface = namespaced;
        } else if (call.contractDigest !== model.digest) {
          throw new RequestMalformedError(`Unknown or mismatched Ontology contract digest: ${call.contractDigest}`);
        } else if (!model.interfaces.has(call.interface)) {
          throw new RequestMalformedError(`Interface ${call.interface} is not published in active Ontology`);
        }
        return this.tasks.submit(
          principal,
          {
            requestId: message.messageId,
            message: `Execute contract Interface Action ${resolvedInterface}.${call.action}`,
            conversationId: message.contextId || undefined,
          },
          {
            expectedRelease: model.release,
            actionInvocation: {
              action: {
                interface: {
                  type: resolvedInterface,
                  action: call.action,
                  ...(call.object ? { object: call.object } : { implementation: call.implementation! }),
                },
                input: call.input,
              },
              ...(call.read ? { read: call.read } : {}),
            },
            authorize: authorizeSubmission,
          },
        );
      }
      if (principal.memberAccess || (data?.action && principal.scopes.includes('ontology:write'))) {
        if (data) {
          if (hasUnsupportedPart) {
            throw new RequestMalformedError('Send a text request, a published Action, or a response to the original task');
          }
          const invocation = memberAction.safeParse(data);
          if (!invocation.success) throw new RequestMalformedError('Provide a published Action and optional result Function');
          if (!principal.memberAccess && invocation.data.read && !principal.scopes.includes('ontology:read')) {
            throw new PermissionDenied('ontology:read scope is required when specifying a read Function');
          }
          return this.tasks.submit(principal, { requestId: message.messageId, message: text.trim() || 'Execute the selected published Action',
            conversationId: message.contextId || undefined }, {
            actionInvocation: invocation.data, authorize: authorizeSubmission,
          });
        }
        if (!text.trim() || hasUnsupportedPart)
          throw new RequestMalformedError('Send a text request, a published Action, or a response to the original task');
        return this.tasks.submit(principal, { requestId: message.messageId, message: text,
          conversationId: message.contextId || undefined }, { assignConversation: true, authorize: authorizeSubmission });
      }
      if (data?.paResponse) throw new RequestMalformedError('PA response requires the original taskId');
      return this.tasks.submit(principal, { requestId: message.messageId, message: text || data?.message,
        route: data?.route, classification: data?.classification, conversationId: message.contextId || undefined },
        { assignConversation: true });
    });
  }
  async getTask(params: GetTaskRequest, context: ServerCallContext): Promise<A2ATask> {
    return this.task(() => this.tasks.get(this.user(context).principal, params.id));
  }
  async cancelTask(params: CancelTaskRequest, context: ServerCallContext): Promise<A2ATask> {
    return this.task(() => this.tasks.cancel(this.user(context).principal, params.id), true);
  }
  async listTasks(_params: ListTasksRequest): Promise<never> { throw new UnsupportedOperationError('Use GetTask with the submitted task ID'); }
  async getAuthenticatedExtendedAgentCard(): Promise<never> { throw new ExtendedAgentCardNotConfiguredError(); }
  async *sendMessageStream(): AsyncGenerator<StreamResponse, void, undefined> { throw new UnsupportedOperationError('Streaming is unavailable'); }
  async *resubscribe(): AsyncGenerator<StreamResponse, void, undefined> { throw new UnsupportedOperationError('Subscriptions are unavailable'); }
  async createTaskPushNotificationConfig(): Promise<never> { throw new PushNotificationNotSupportedError(); }
  async getTaskPushNotificationConfig(): Promise<never> { throw new PushNotificationNotSupportedError(); }
  async listTaskPushNotificationConfigs(): Promise<never> { throw new PushNotificationNotSupportedError(); }
  async deleteTaskPushNotificationConfig(): Promise<never> { throw new PushNotificationNotSupportedError(); }
}
