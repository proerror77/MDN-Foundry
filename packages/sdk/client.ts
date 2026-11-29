import { sseData } from './event-stream.js';
import type { ObjectData, ObjectRef, OntologyDocument } from '../ontology/schema.js';
import type { ActionBatchInput, ActionCall, ActionInput } from '../ontology/invocation.js';
import type { ActionLogInput, ActionLogEntry } from './contracts.js';
import type { Query } from './contracts.js';
import type { ScenarioComparisonInput, ScenarioComparison, ScenarioTrialInput, ScenarioTrial } from './contracts.js';

export type { ScenarioComparisonInput, ScenarioComparison, ScenarioTrialInput, ScenarioTrial };

export type { ActionInput } from '../ontology/invocation.js';
export type { ActionBatchInput, ActionCall, ActionLogInput, ActionLogEntry };

export interface OntologyHttpErrorOptions {
  requestId?: string;
  retryAfter?: string;
  headers?: Headers;
}

function normalizeRetryAfterHeader(header: string | null): string | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  if (!trimmed) return undefined;
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (Number.isFinite(seconds) && seconds >= 0) {
      return new Date(Date.now() + Math.ceil(seconds * 1000)).toISOString();
    }
  }
  const parsed = Date.parse(trimmed);
  if (Number.isFinite(parsed)) return new Date(parsed).toISOString();
  return trimmed;
}

export class OntologyHttpError extends Error {
  readonly requestId?: string;
  readonly retryAfter?: string;

  constructor(
    readonly status: number,
    readonly detail: unknown,
    options?: OntologyHttpErrorOptions,
  ) {
    const record = typeof detail === 'object' && detail !== null ? detail as Record<string, unknown> : undefined;
    const requestId = (typeof record?.requestId === 'string' && record.requestId ? record.requestId : undefined)
      ?? options?.requestId
      ?? options?.headers?.get('x-request-id')
      ?? undefined;
    const retryAfter = (typeof record?.retryAfter === 'string' && record.retryAfter ? record.retryAfter : undefined)
      ?? options?.retryAfter
      ?? normalizeRetryAfterHeader(options?.headers?.get('retry-after') ?? null);
    super(
      record && 'error' in record
        ? String(record.error)
        : `Ontology request failed (${status})`,
    );
    this.name = 'OntologyHttpError';
    if (requestId !== undefined) this.requestId = requestId;
    if (retryAfter !== undefined) this.retryAfter = retryAfter;
  }
}
export interface ClientOptions {
  baseUrl: string;
  token: string | (() => string | Promise<string>);
  ontology?: string;
  fetch?: typeof fetch;
}
export interface QueryResult<T = ObjectData> {
  items: T[];
  cursor?: string;
}
export interface ScenarioInfo {
  id: string;
  name: string;
  revision: number;
  state: string;
  expiresAt: string;
}
export interface ScenarioInspection extends ScenarioInfo {
  review?: { reviewers: string[]; canInvite: boolean };
  objects: {
    ref: ObjectRef;
    before: Record<string, unknown> | null;
    after: Record<string, unknown> | null;
    editedFields?: string[];
    conflict: boolean;
  }[];
  links: { type: string; from: ObjectRef; to: ObjectRef; removed: boolean; conflict: boolean }[];
}
export interface ScenarioReview<Memory = unknown> extends Pick<ScenarioInspection, 'id' | 'name' | 'revision' | 'objects' | 'links'> {
  conflicts: boolean;
  snapshot: string;
  commit?: {
    action: string;
    input: Record<string, unknown>;
    effects: { name: string; handler: string; payload: Record<string, unknown> }[];
  };
  evidence?: { ref: ObjectRef; revision: number }[];
  evidenceVersion?: string;
  evidenceChanged?: boolean;
  decisionMemory?: Memory;
}
export interface ScenarioReviewItem {
  id: string;
  name: string;
  revision: number;
  conflicts: boolean;
  evidenceChanged?: boolean;
  approved: boolean;
}
export interface ScenarioInput {
  requestId: string;
  name: string;
  description?: string;
  ttlSeconds?: number;
  kind?: 'persisted' | 'temporary';
  sessionId?: string;
}
/** Authenticated HTTP client. Credentials are supplied by the host and remain in its control. */
export class OntologyClient {
  private readonly base: URL;
  private readonly fetcher: typeof fetch;
  constructor(private readonly options: ClientOptions) {
    this.base = new URL(options.baseUrl.endsWith('/') ? options.baseUrl : options.baseUrl + '/');
    if (!['https:', 'http:'].includes(this.base.protocol))
      throw new Error('Ontology URL must use HTTP or HTTPS');
    this.fetcher = options.fetch ?? globalThis.fetch;
  }
  get ontology() {
    return this.options.ontology;
  }
  async request<T>(path: string, body?: unknown, signal?: AbortSignal, headers?: Record<string,string>): Promise<T> {
    const url = new URL(path, this.base);
    if (url.origin !== this.base.origin || !url.pathname.startsWith(this.base.pathname))
      throw new Error('Request must target the configured gateway');
    const token = typeof this.options.token === 'function' ? await this.options.token() : this.options.token;
    const response = await this.fetcher(url, {
      method: body === undefined ? 'GET' : 'POST',
      headers: {
        ...headers,
        Authorization: `Bearer ${token}`,
        Accept: 'application/json',
        ...(body === undefined ? {} : { 'Content-Type': 'application/json' }),
      },
      body: body === undefined ? undefined : JSON.stringify(body),
      signal,
    });
    const text = await response.text();
    let value: unknown;
    try {
      value = text ? JSON.parse(text) : null;
    } catch {
      throw new OntologyHttpError(response.status, { error: 'Ontology response was not JSON' }, { headers: response.headers });
    }
    if (!response.ok) throw new OntologyHttpError(response.status, value, { headers: response.headers });
    return value as T;
  }
  query<T = ObjectData>(
    query: Query,
    options: { scenarioId?: string; taskId?: string; signal?: AbortSignal } = {},
  ): Promise<QueryResult<T>> {
    const { signal, ...scope } = options;
    return this.request('ontology/query', { query, ontology: this.ontology, ...scope }, signal);
  }
  async *evaluateStream<T>(name: string, input: Record<string, unknown>,
    options: { scenarioId?:string; taskId?:string; signal?:AbortSignal } = {}): AsyncGenerator<{type:'chunk';text:string}|{type:'result';value:T}> {
    const token = typeof this.options.token === 'function' ? await this.options.token() : this.options.token;
    const response = await this.fetcher(new URL('ontology/functions',this.base), {
      method:'POST',signal:options.signal,headers:{Authorization:`Bearer ${token}`,Accept:'text/event-stream','Content-Type':'application/json'},
      body:JSON.stringify({function:name,input,ontology:this.ontology,taskId:options.taskId,scenarioId:options.scenarioId}),
    });
    if (!response.ok) throw new OntologyHttpError(response.status, await response.json().catch(()=>({})), { headers: response.headers });
    for await (const raw of sseData(response,16<<20)) {
      const item=JSON.parse(raw);
      if (item.type==='chunk' && typeof item.text==='string') yield {type:'chunk',text:item.text};
      else if (item.type==='result' && Object.hasOwn(item,'value')) { yield {type:'result',value:item.value as T}; return; }
      else throw new Error('Function stream failed');
    }
    throw new Error('Incomplete Function stream');
  }
  evaluate<T>(
    name: string,
    input: Record<string, unknown>,
    options: { scenarioId?: string; taskId?: string; signal?: AbortSignal } = {},
  ): Promise<T> {
    const { signal, ...scope } = options;
    return this.request(
      'ontology/functions',
      { function: name, input, ontology: this.ontology, ...scope },
      signal,
    );
  }
  apply(input: ActionInput, options: { scenarioId?: string; signal?: AbortSignal } = {}): Promise<ObjectRef> {
    const { signal, ...scope } = options;
    return this.request('ontology/actions', { ...input, ontology: this.ontology, ...scope }, signal);
  }
  validateAction(input: ActionCall, signal?: AbortSignal) {
    return this.service<{ valid: true; phase: 'submission'; action: string; release: string }>('validate_action', input, signal);
  }
  applyActionBatch(input: ActionBatchInput, signal?: AbortSignal) {
    return this.service<{ release: string; items: { requestId: string; result: ObjectRef }[] }>('apply_action_batch', input, signal);
  }
  listActionLog(input: ActionLogInput = {}, signal?: AbortSignal) {
    return this.service<QueryResult<ActionLogEntry> & { release: string }>('list_action_log', input, signal);
  }
  service<T>(operation: string, input: Record<string, unknown>, signal?: AbortSignal): Promise<T> {
    return this.request(
      `ontology/services/${encodeURIComponent(operation)}`,
      { ...input, _ontology: this.ontology },
      signal,
    );
  }
  async createScenario(input: ScenarioInput, signal?: AbortSignal): Promise<ScenarioClient> {
    const result = await this.request<{ id: string }>(
      'ontology/scenarios',
      { ...input, ontology: this.ontology },
      signal,
    );
    return this.scenario(result.id, input.sessionId);
  }
  compareScenarios(input: ScenarioComparisonInput, signal?: AbortSignal) {
    return this.service<ScenarioComparison>('compare_scenarios', input, signal);
  }
  trialScenarios(input: ScenarioTrialInput, signal?: AbortSignal) {
    return this.service<ScenarioTrial>('trial_scenarios', input, signal);
  }
  pendingScenarioReviews(page = 1, signal?: AbortSignal) {
    return this.service<{ items: ScenarioReviewItem[]; nextPage?: number }>('pending_scenario_reviews', { page }, signal);
  }
  scenario(id: string, sessionId?: string) {
    return new ScenarioClient(this, id, sessionId);
  }
  describe(signal?: AbortSignal) {
    return this.request<OntologyDocument>(
      'ontology' + (this.ontology ? '?ontology=' + encodeURIComponent(this.ontology) : ''),
      undefined,
      signal,
    );
  }
  async listScenarios(cursor?: string, signal?: AbortSignal): Promise<QueryResult<ScenarioInfo>> {
    const parameters = new URLSearchParams();
    if (this.ontology) parameters.set('ontology', this.ontology);
    if (cursor) parameters.set('cursor', cursor);
    const result = await this.request<
      QueryResult<{ id: string; name: string; revision: string | number; state: string; expiresAt?: string; expires_at: string }>
    >('ontology/scenarios' + (parameters.size ? '?' + parameters : ''), undefined, signal);
    return {
      ...result,
      items: result.items.map((row) => ({
        id: row.id,
        name: row.name,
        revision: Number(row.revision),
        state: row.state,
        expiresAt: row.expiresAt ?? row.expires_at,
      })),
    };
  }
  async openSession(ttlSeconds = 3600, signal?: AbortSignal) {
    return this.service<{ id: string; expiresAt: string }>('open_scenario_session', { ttlSeconds }, signal);
  }
  closeSession(sessionId: string, signal?: AbortSignal) {
    return this.service<{ sessionId: string; closed: boolean }>(
      'close_scenario_session',
      { sessionId },
      signal,
    );
  }
  undo(originalRequestId: string, requestId: string, signal?: AbortSignal) {
    return this.service<{
      requestId: string;
      originalRequestId: string;
      result: ObjectRef;
      externalEffectsReversed: false;
    }>('undo_action', { originalRequestId, requestId }, signal);
  }
}

export class ScenarioClient {
  constructor(
    private readonly client: OntologyClient,
    readonly id: string,
    readonly sessionId?: string,
  ) {}
  query<T = ObjectData>(query: Query, signal?: AbortSignal) {
    return this.client.query<T>(query, { scenarioId: this.id, signal });
  }
  evaluate<T>(name: string, input: Record<string, unknown>, signal?: AbortSignal) {
    return this.client.evaluate<T>(name, input, { scenarioId: this.id, signal });
  }
  apply(input: ActionInput, signal?: AbortSignal) {
    return this.client.apply(input, { scenarioId: this.id, signal });
  }
  inspect(signal?: AbortSignal) {
    const search = this.client.ontology ? '?ontology=' + encodeURIComponent(this.client.ontology) : '';
    return this.client.request<ScenarioInspection>(
      `ontology/scenarios/${encodeURIComponent(this.id)}${search}`,
      undefined,
      signal,
    );
  }
  discard(revision: number, signal?: AbortSignal) {
    return this.client.request<ScenarioInfo>(
      `ontology/scenarios/${encodeURIComponent(this.id)}/discard`,
      { revision, ontology: this.client.ontology },
      signal,
    );
  }
  share(revision: number, readers: string[], signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number; readers: string[] }>(
      'share_scenario',
      { id: this.id, revision, readers },
      signal,
    );
  }
  rebase(revision: number, signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number }>('rebase_scenario', { id: this.id, revision }, signal);
  }
  inviteReviewers(revision: number, reviewers: string[], signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number; reviewers: string[] }>(
      'invite_scenario_reviewers', { id: this.id, revision, reviewers }, signal,
    );
  }
  inspectReview<Memory = unknown>(signal?: AbortSignal) {
    return this.client.service<ScenarioReview<Memory>>('inspect_scenario_review', { id: this.id }, signal);
  }
  approveReview(revision: number, snapshot: string, options?: AbortSignal | { signal?: AbortSignal; decision: Record<string,unknown> }) {
    const review: { signal?: AbortSignal; decision?: Record<string,unknown> } =
      options && 'decision' in options ? options : { signal: options };
    return this.client.service<{ id: string; revision: number; reviewer: string; approved: true }>(
      'approve_scenario_review', { id: this.id, revision, snapshot, decision: review.decision }, review.signal,
    );
  }
  rejectReview(revision: number, snapshot: string, signal?: AbortSignal) {
    return this.client.service<{ id: string; revision: number; reviewer: string; rejected: true }>(
      'reject_scenario_review', { id: this.id, revision, snapshot }, signal,
    );
  }
  /** Authorize one exact published merge. Its input must target the revision created by this submission. */
  submitForMerge(revision: number, reviewers: string[], merge: { action:string; input:Record<string,unknown> }, requestId: string, signal?: AbortSignal) {
    return this.client.apply({action:'SubmitScenarioReviewForMerge', requestId, input:{id:this.id,revision,reviewers,merge}}, {signal});
  }
  approveAndMerge(revision: number, snapshot: string, requestId: string,
    options: { signal?: AbortSignal; decision?: Record<string,unknown> } = {}) {
    return this.client.apply({action:'ApproveAndMergeScenarioReview', requestId,
      input:{id:this.id,revision,snapshot,...(options.decision ? {decision:options.decision} : {})}}, {signal:options.signal});
  }
  /** Merge Actions conventionally bind scenarioId and the explicitly reviewed revision. */
  merge(
    action: string,
    requestId: string,
    revision: number,
    input: Record<string, unknown> = {},
    signal?: AbortSignal,
  ) {
    return this.client.apply(
      { action, requestId, input: { ...input, scenarioId: this.id, revision } },
      { signal },
    );
  }
  closeSession(signal?: AbortSignal) {
    if (!this.sessionId) throw new Error('This scenario is not attached to a temporary session');
    return this.client.closeSession(this.sessionId, signal);
  }
}
