import { Client, StreamableHTTPClientTransport } from '@modelcontextprotocol/client';
import { OntologyClient, type ClientOptions } from './client.js';
import type { OntologyBindings as OntologyBindingsForPA } from './typed-client.js';
import type { ActionCall } from '../ontology/invocation.js';

export interface AgentTask<T = unknown> {
  id: string;
  contextId: string;
  status: { state: string; timestamp?: string };
  artifacts?: { parts: { data?: T }[] }[];
  metadata?: { error?: string };
}
export class PersonalAgentClient<B extends OntologyBindingsForPA = OntologyBindingsForPA> {
  private readonly http: OntologyClient;
  constructor(private readonly options: ClientOptions) { this.http = new OntologyClient(options); }

  private async rpc<T>(method: string, params: unknown, signal?: AbortSignal): Promise<T> {
    const id = crypto.randomUUID();
    const body = await this.http.request<{ id: string; result?: T; error?: { code: number; message: string } }>(
      'a2a', { jsonrpc: '2.0', id, method, params }, signal, { 'A2A-Version': '1.0' });
    if (body.id !== id || body.error || body.result === undefined)
      throw new Error(body.error?.message ?? 'Invalid Agent response');
    return body.result;
  }
  private async send(messageId: string, contextId: string|undefined, parts: unknown[], taskId?: string, signal?: AbortSignal) {
    return (await this.rpc<{ task: AgentTask }>('SendMessage', {
      message: { messageId, role:'ROLE_USER', contextId, taskId, parts },
    },signal)).task;
  }
  submit(messageId:string, text:string, contextId?:string, signal?:AbortSignal) {
    return this.send(messageId,contextId,[{text}],undefined,signal);
  }
  submitAction<K extends keyof B['actions'] & string>(messageId:string, action:K, input:B['actions'][NoInfer<K>], contextId?:string, signal?:AbortSignal) {
    return this.send(messageId,contextId,[{data:{action:{action,input}}}],undefined,signal);
  }
  completeWithAction(messageId:string, action:ActionCall, read:{function:string; resultParameter:string}, contextId?:string, signal?:AbortSignal) {
    return this.send(messageId,contextId,[{data:{action,read}}],undefined,signal);
  }
  get<T=unknown>(id:string, signal?:AbortSignal) { return this.rpc<AgentTask<T>>('GetTask',{id},signal); }
  respond(task:Pick<AgentTask,'id'|'contextId'>, messageId:string, requestId:string, response:Record<string,unknown>, signal?:AbortSignal, dispatchToken?:string) {
    return this.send(messageId,task.contextId,[{data:{paResponse:{requestId,response,dispatchToken}}}],task.id,signal);
  }
  cancel(id:string, signal?:AbortSignal) { return this.rpc<AgentTask>('CancelTask',{id},signal); }

  /** Member credentials use the permission-filtered MCP surface for Ontology reads. */
  async query<K extends keyof B['objects'] & string>(
    type: K,
    where: Record<string, string | number | boolean | null> = {},
    options: { limit?: number; cursor?: string; select?: string[]; signal?: AbortSignal } = {},
  ) {
    const mcp = new Client({ name: 'mdn-foundry-sdk', version: '0.9.0' });
    const token = typeof this.options.token === 'function' ? await this.options.token() : this.options.token;
    try {
      await mcp.connect(new StreamableHTTPClientTransport(new URL('mcp', this.options.baseUrl.replace(/\/?$/, '/')), {
        requestInit: { headers: { Authorization: 'Bearer ' + token } }, fetch: this.options.fetch,
      }));
      const queryPayload = {
        type,
        where,
        ...(options.limit !== undefined ? { limit: options.limit } : {}),
        ...(options.cursor !== undefined ? { cursor: options.cursor } : {}),
        ...(options.select !== undefined ? { select: options.select } : {}),
      };
      const res = await mcp.callTool(
        { name: 'query_ontology', arguments: { query: queryPayload } },
        options.signal ? { signal: options.signal } : undefined,
      );
      const first = res.content[0];
      if (res.isError || first?.type !== 'text') throw new Error(first?.type === 'text' ? first.text : 'Invalid query response');
      return JSON.parse(first.text) as { items: {ref:{type:K;id:string};revision:number;properties:Partial<B['objects'][K]>}[]; cursor?:string };
    } finally { await mcp.close(); }
  }
}
