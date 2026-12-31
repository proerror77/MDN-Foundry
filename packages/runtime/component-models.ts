import { combineClassification } from '../ontology/classification.js';
import { sseData } from '../sdk/event-stream.js';
import { readFileSync } from 'node:fs';
import { z } from 'zod';
import { Conflict, InvalidInput, PermissionDenied, ServiceUnavailable, digest } from '../core/identity.js';
import { foundryEnv } from '../core/env-compat.js';
import { ontologyName } from '../ontology/schema.js';
import type { Database } from './database.js';
import type { ComponentImplementation } from './component-functions.js';
import { appendTrace } from './execution-trace.js';
import type { FunctionContext } from './functions.js';
import type { FunctionInvocationMetrics } from './function-invocations.js';
import {
  ModelEgress,
  ModelEgressDenied,
  modelClearanceDenial,
  ModelEgressGateway,
  OutcomeUnknownError,
  configuredModelEgress,
  estimateCostMicrousd,
  estimateTokensFromText,
  estimateTokensFromUnknown,
  type BudgetReconcileOutcome,
  type BudgetReservationStatus,
} from './model-egress.js';
import { ComponentSourceSecrets } from './component-source-secrets.js';

function createDestinationSchema(allowLocalHttp: boolean) {
  return z.strictObject({
    provider: z.string().regex(/^[A-Za-z0-9_.:/-]{1,160}$/),
    model: z.string().regex(/^[A-Za-z0-9_.:/-]{1,160}$/),
    endpoint: z.url().refine(value => {
      const url = new URL(value);
      const protocolAllowed = url.protocol === 'https:'
        || (allowLocalHttp && url.protocol === 'http:' && ['127.0.0.1', 'localhost', '[::1]', '::1'].includes(url.hostname));
      return protocolAllowed && !url.username && !url.password && !url.hash && !url.search;
    }),
    secret: z.string().min(1).max(128),
    maxTokens: z.number().int().min(1).max(32768),
  });
}

const destination = createDestinationSchema(false);
type Destination = z.output<typeof destination>;
const messages = z.array(z.strictObject({ role: z.enum(['system', 'user', 'assistant']), content: z.string().max(131072) })).min(1).max(100);
const usage = z.object({ prompt_tokens: z.number().int().nonnegative(), completion_tokens: z.number().int().nonnegative() });
const event = z.object({ choices: z.array(z.object({ delta: z.object({ content: z.string().nullish() }).optional() })), usage: usage.nullish() });

export interface ComponentModelsOptions {
  modelEgress?: ModelEgressGateway;
  allowLocalHttp?: boolean;
}

export class ComponentModels {
  private readonly entries: Record<string, Destination>;
  private readonly modelEgress: ModelEgressGateway;

  constructor(
    private readonly db: Database,
    raw: unknown,
    private readonly secrets: Pick<ComponentSourceSecrets, 'get'>,
    private readonly transport: typeof fetch = fetch,
    optionsOrEgress?: ModelEgressGateway | ComponentModelsOptions,
  ) {
    const opts: ComponentModelsOptions = optionsOrEgress instanceof ModelEgressGateway
      ? { modelEgress: optionsOrEgress }
      : (optionsOrEgress ?? {});
    const registry = z.record(ontologyName, createDestinationSchema(opts.allowLocalHttp === true));
    this.entries = registry.parse(raw);
    this.modelEgress = opts.modelEgress ?? configuredModelEgress(db);
  }

  binding(aliases: readonly string[]) {
    return digest(aliases.map(alias => [alias, this.destination(alias)]));
  }

  private destination(alias: string) {
    if (!Object.hasOwn(this.entries, alias)) throw new Conflict('Unknown component model alias');
    return this.entries[alias]!;
  }

  async *generate(alias: string, input: unknown, context: FunctionContext, signal: AbortSignal, metrics?: FunctionInvocationMetrics) {
    const config = this.destination(alias), access = context.objects.access;
    const body = messages.parse(input);
    const authorize = async () => {
      await context.assertCurrent?.();
      await access.refresh();
      signal.throwIfAborted();
      if (!await access.canDisclose(access.requirements())) throw new PermissionDenied('Model input permissions changed');
      const decision = await new ModelEgress(this.db, access, config.model, config.provider, this.modelEgress)
        .decide(combineClassification(access.exportedClassification(), context.execution?.task.input.classification), true);
      if (!decision.allowed) throw new PermissionDenied(decision.deniedBy ? modelClearanceDenial(decision.deniedBy) : 'Model egress is not authorized');
    };
    await authorize();
    const credential = await this.secrets.get(config.secret);
    await authorize();

    let measurement = metrics?.modelUsage?.find(row => row.alias === alias);
    if (metrics && !measurement) {
      measurement = { alias, provider: config.provider, model: config.model, calls: 0, reportedCalls: 0, inputTokens: 0, outputTokens: 0 };
      (metrics.modelUsage ??= []).push(measurement);
    }
    const callIndex = (measurement?.calls ?? 0) + 1;
    const estimatedInputTokens = estimateTokensFromUnknown(body);
    const estimatedCostMicrousd = estimateCostMicrousd(estimatedInputTokens, config.maxTokens);
    const correlationId = context.operationId ?? context.taskId;
    const invocationScope = (
      context.invocationKey
      ?? metrics?.invocationKey
      ?? (metrics?.functionName ? `fn:${metrics.functionName}` : undefined)
    )?.trim() || undefined;
    const idempotencyKey = correlationId
      ? (invocationScope
        ? `foundry:component_model:${context.principal.owner}:${context.objects.model.document.id}:${correlationId}:${invocationScope}:${alias}:${callIndex}`
        : `foundry:component_model:${context.principal.owner}:${context.objects.model.document.id}:${correlationId}:${alias}:${callIndex}`)
      : undefined;

    // Step 1 & 2: Local AiBudgetGate + synchronous fail-closed MDN-Agents ledger reservation BEFORE provider HTTP call!
    const egressSession = await this.modelEgress.begin({
      route: 'component_model',
      provider: config.provider,
      model: config.model,
      owner: context.principal.owner,
      ontologyId: context.objects.model.document.id,
      stepId: alias,
      actorId: context.principal.owner,
      agentId: `component-model:${alias}`,
      runId: correlationId ?? null,
      idempotencyKey,
      estimate: {
        input_tokens: estimatedInputTokens,
        max_output_tokens: config.maxTokens,
        estimated_cost_microusd: estimatedCostMicrousd,
      },
      operation: alias,
      signal,
    });

    if (measurement) measurement.calls++;

    const recordEgressTrace = async (params: {
      outcome: BudgetReconcileOutcome;
      reservationId?: string | null;
      ledgerStatus?: BudgetReservationStatus;
      reconcilePending?: boolean;
      ledgerEntryId?: string | null;
      inputTokens?: number;
      outputTokens?: number;
      actualCostMicrousd?: number;
    }) => {
      const taskId = context.taskId;
      const scenarioId = context.objects.model.scenario;
      const requestId = !taskId && !scenarioId ? context.operationId : undefined;
      if (!taskId && !scenarioId && !requestId) return;
      await appendTrace(
        this.db,
        {
          owner: context.principal.owner,
          release: context.objects.model.release,
          projection: context.objects.model.projection,
          ...(taskId ? { taskId } : {}),
          ...(scenarioId ? { scenarioId } : {}),
          ...(requestId ? { requestId, externalRunId: requestId } : {}),
        },
        {
          kind: 'model-egress',
          route: 'component_model',
          provider: config.provider,
          model: config.model,
          outcome: params.outcome,
          ...(params.reservationId ? { budgetReservationId: params.reservationId } : {}),
          idempotencyKey: egressSession.idempotencyKey,
          ...(params.ledgerStatus ? { ledgerStatus: params.ledgerStatus } : {}),
          ...(params.reconcilePending ? { reconcilePending: true } : {}),
          ...(params.ledgerEntryId ? { ledgerEntryId: params.ledgerEntryId } : {}),
          ...(params.inputTokens !== undefined ? { inputTokens: params.inputTokens } : {}),
          ...(params.outputTokens !== undefined ? { outputTokens: params.outputTokens } : {}),
          ...(params.actualCostMicrousd !== undefined ? { actualCostMicrousd: params.actualCostMicrousd } : {}),
        },
        undefined,
        access.dataRequirements(),
      ).catch(() => {});
    };

    let httpStatus: number | undefined;
    let providerRequestId: string | null = null;
    let reported: z.output<typeof usage> | undefined;
    let chunksEmitted = false;
    let emittedOutput = '';
    let responseReceived = false;

    try {
      // Step 2b: Pre-send dispatch fence (fail-closed BEFORE outbound provider HTTP call -> releases as unsent on error).
      await egressSession.markDispatching(signal);

      const response = await this.transport(config.endpoint, {
        method: 'POST',
        redirect: 'error',
        signal,
        headers: { authorization: 'Bearer ' + credential, 'content-type': 'application/json', accept: 'text/event-stream' },
        body: JSON.stringify({ model: config.model, messages: body, max_tokens: config.maxTokens, stream: true, stream_options: { include_usage: true } }),
      }).catch(err => {
        signal.throwIfAborted();
        throw new ServiceUnavailable('The configured model endpoint could not be reached', { cause: err });
      });

      responseReceived = true;
      httpStatus = response.status;
      providerRequestId = response.headers.get('x-request-id') ?? response.headers.get('request-id') ?? null;

      if (!response.ok) {
        egressSession.permit.recordHttpStatus(response.status, response.headers.get('retry-after'));
        throw Object.assign(
          new ServiceUnavailable(`The configured model endpoint returned HTTP ${response.status}`),
          { status: response.status },
        );
      }

      for await (const data of sseData(response, 4 << 20)) {
        if (data === '[DONE]') {
          if (reported && measurement) measurement.reportedCalls++;
          const finalInputTokens = reported?.prompt_tokens ?? estimatedInputTokens;
          const finalOutputTokens = reported?.completion_tokens ?? (emittedOutput.length > 0 ? estimateTokensFromText(emittedOutput) : 0);
          const finalCostMicrousd = estimateCostMicrousd(finalInputTokens, finalOutputTokens);
          const settlement = await egressSession.succeed({
            input_tokens: finalInputTokens,
            output_tokens: finalOutputTokens,
            actual_cost_microusd: finalCostMicrousd,
            providerRequestId,
          });
          if (settlement.ledgerEntryId) {
            if (measurement) {
              (measurement.ledgerEntryIds ??= []).push(settlement.ledgerEntryId);
            }
            await recordEgressTrace({
              outcome: 'succeeded',
              reservationId: settlement.reservationId,
              ledgerStatus: settlement.ledgerStatus,
              ledgerEntryId: settlement.ledgerEntryId,
              inputTokens: finalInputTokens,
              outputTokens: finalOutputTokens,
              actualCostMicrousd: finalCostMicrousd,
            });
          }
          return;
        }
        let raw: unknown;
        try { raw = JSON.parse(data); } catch { throw new ServiceUnavailable('The model returned a malformed event'); }
        const parsed = event.safeParse(raw);
        if (!parsed.success) throw new ServiceUnavailable('The model returned an invalid event');
        const frame = parsed.data;
        if (frame.usage) {
          if (reported && (frame.usage.prompt_tokens < reported.prompt_tokens || frame.usage.completion_tokens < reported.completion_tokens))
            throw new ServiceUnavailable('The model returned inconsistent usage');
          if (measurement) {
            measurement.inputTokens += frame.usage.prompt_tokens - (reported?.prompt_tokens ?? 0);
            measurement.outputTokens += frame.usage.completion_tokens - (reported?.completion_tokens ?? 0);
          }
          reported = frame.usage;
        }
        const chunk = frame.choices[0]?.delta?.content;
        if (chunk) {
          chunksEmitted = true;
          await authorize();
          emittedOutput += chunk;
          yield chunk;
        }
      }
      throw new ServiceUnavailable('Incomplete model response');
    } catch (error) {
      if (error instanceof OutcomeUnknownError) {
        if (egressSession.ledgerActive) {
          await recordEgressTrace({
            outcome: 'outcome_unknown',
            reservationId: error.reservationId,
            ledgerStatus: (error.ledgerStatus as BudgetReservationStatus | undefined) ?? 'dispatched',
            reconcilePending: error.code === 'BUDGET_RECONCILE_PENDING',
          });
        }
        throw error;
      }
      const settlement = await egressSession.fail(error, {
        canceled: signal.aborted,
        callerSignal: signal,
        recordProviderError: !(error instanceof PermissionDenied || error instanceof ModelEgressDenied),
        httpStatus,
        chunksEmitted,
        reportedUsageTokens: (reported?.prompt_tokens ?? 0) + (reported?.completion_tokens ?? 0),
        providerRequestId,
        ...(responseReceived ? { requestSent: true } : {}),
      });
      if (egressSession.ledgerActive) {
        await recordEgressTrace({
          outcome: settlement.outcome,
          reservationId: settlement.reservationId,
          ledgerStatus: settlement.ledgerStatus,
          reconcilePending: settlement.reconcilePending,
          ledgerEntryId: settlement.ledgerEntryId,
        });
      }
      if (egressSession.ledgerActive && settlement.unknownError) {
        throw settlement.unknownError;
      }
      throw error;
    } finally {
      await egressSession.release();
    }
  }
}

export class ComponentModelSession {
  private readonly controller = new AbortController();
  private readonly signal: AbortSignal;
  private readonly activeMetrics: FunctionInvocationMetrics;
  private generation?: AsyncGenerator<string>;
  private calls = 0;
  private emittedBytes = 0;

  constructor(private readonly implementation: ComponentImplementation, private readonly context: FunctionContext,
    private readonly models: ComponentModels | undefined, outer: AbortSignal, private readonly metrics?: FunctionInvocationMetrics) {
    this.signal = AbortSignal.any([outer, this.controller.signal, AbortSignal.timeout(implementation.limits.deadlineMs)]);
    this.activeMetrics = metrics ?? {
      callbacks: {},
      ...(context.invocationKey ? { invocationKey: context.invocationKey } : {}),
    };
  }

  generate(alias: string, messages: unknown) {
    if (!this.implementation.models?.includes(alias) || !this.models || this.context.objects.model.scenario || this.context.scenarioEvaluation)
      throw new PermissionDenied('Model capability is unavailable');
    if (this.generation || ++this.calls > 8) throw new Conflict('Model call limit reached');
    this.generation = this.models.generate(alias, messages, this.context, this.signal, this.activeMetrics);
  }

  async next() {
    if (!this.generation) throw new InvalidInput('No model generation in progress');
    const segment = await this.generation.next();
    if (!segment.done) return segment.value;
    this.generation = undefined;
    return null;
  }

  async emit(text: string) {
    if (!this.implementation.stream) throw new PermissionDenied('Streaming is not declared');
    if (!text) return;
    this.emittedBytes += Buffer.byteLength(text);
    const limit = this.implementation.limits.outputBytes ?? (1 << 20);
    if (this.emittedBytes > limit) throw new InvalidInput('Stream exceeded its output byte limit');
    this.signal.throwIfAborted();
    await this.context.assertCurrent?.();
    const access = this.context.objects.access;
    await access.refresh();
    this.signal.throwIfAborted();
    if (!await access.canDisclose(access.requirements())) throw new PermissionDenied('Result permissions changed');
    await this.context.onChunk?.(text);
  }

  async close() {
    this.controller.abort();
    await this.generation?.return(undefined).catch(() => {});
  }
}

export function configuredComponentModels(
  db: Database,
  env = process.env,
  modelEgress?: ModelEgressGateway,
) {
  const file = foundryEnv('FUNCTION_MODELS_FILE', env);
  if (!file) return;
  const bundle = foundryEnv('COMPONENT_SOURCE_SECRETS_FILE', env), key = foundryEnv('COMPONENT_SOURCE_SECRETS_KEY_FILE', env);
  if (!bundle || !key) throw new Error('Component model aliases require encrypted credentials');
  return new ComponentModels(db, JSON.parse(readFileSync(file, 'utf8')), new ComponentSourceSecrets(bundle, key), fetch, modelEgress);
}
