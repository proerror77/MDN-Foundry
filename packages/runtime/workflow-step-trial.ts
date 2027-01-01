import { randomUUID } from 'node:crypto';
import { z } from 'zod';
import {
  BudgetExceededError,
  Conflict,
  NotFound,
  RateLimitedError,
  ServiceUnavailable,
  TimeoutError,
  digest,
  requireScope,
} from '../core/identity.js';
import { classificationSchema, combineClassification } from '../ontology/classification.js';
import { actionCallSchema, functionCallSchema } from '../ontology/invocation.js';
import { objectRefSchema } from '../ontology/schema.js';
import type { Access } from './access.js';
import type { Actions } from './actions.js';
import type { AgentDriver, AgentTool } from './agent.js';
import { buildCognitivePromptCatalogue, checkAgentCapability, ontologyPathInstruction } from './agent-catalogue.js';
import {
  authorizeCognitive,
  cognitiveStepSchema,
  validateCognitive,
} from './cognitive-workflow.js';
import { admitWorkflowLlm, workflowLlmClassification } from './configured-workflow.js';
import type { Database } from './database.js';
import { appendTrace } from './execution-trace.js';
import { runWithoutComputeBridge, type Functions } from './functions.js';
import type { PublishedOntology } from './published-ontology.js';
import {
  ModelEgress,
  ModelEgressDenied,
  ModelEgressGateway,
  OutcomeUnknownError,
  configuredModelEgress,
  estimateCostMicrousd,
  estimateTokensFromText,
  extractErrorHttpStatus,
  type BudgetReservationStatus,
  type ModelEgressSession,
  type ModelUsageReport,
} from './model-egress.js';
import { Objects } from './objects.js';
import { ProviderBudgetExceeded } from './provider-budgets.js';
import { Scenarios } from './scenarios.js';
import {
  toModelUsageReport,
  workflowLlmSchema,
  type WorkflowLlm,
  type WorkflowLlmDriver,
  type WorkflowLlmDriverConfiguration,
} from './workflow-llm.js';
import { readWorkflowRevision } from './workflow-records.js';

export const EVOLVE_WORKFLOW_STEP_TRIAL_KIND = 'evolve-workflow-step-trial-v1';

export const trialWorkflowStepSchema = z.strictObject({
  workflowId: z.uuid(),
  revision: z.number().int().positive(),
  object: objectRefSchema,
  classification: classificationSchema.optional(),
  requestId: z.string().min(1).max(128).optional(),
  llmOverride: workflowLlmSchema.optional(),
  persistReceipt: z.boolean().default(true),
});
export type TrialWorkflowStepInput = z.input<typeof trialWorkflowStepSchema>;

export const getWorkflowStepTrialReceiptSchema = z.strictObject({
  trialId: z.uuid(),
});

const trialReceiptStoredSchema = z.strictObject({
  kind: z.literal(EVOLVE_WORKFLOW_STEP_TRIAL_KIND),
  classification: classificationSchema.optional(),
  trialId: z.uuid(),
  workflowId: z.uuid(),
  workflowRevision: z.number().int().positive(),
  step: z.string().min(1).max(128),
  release: z.string().min(1).max(128),
  object: objectRefSchema,
  status: z.enum(['completed', 'failed']),
  effectiveModel: z.strictObject({
    provider: z.string().min(1).max(160),
    name: z.string().min(1).max(160),
  }),
  configurationDigest: z.string().regex(/^[a-f0-9]{64}$/).nullable(),
  budgetReservationId: z.string().min(1).max(200).nullable(),
  ledgerEntryId: z.string().min(1).max(200).nullable(),
  usage: z.strictObject({
    inputTokens: z.number().int().nonnegative(),
    outputTokens: z.number().int().nonnegative(),
    actualCostMicrousd: z.number().int().nonnegative(),
  }),
  changes: z.strictObject({
    objectsCreated: z.number().int().nonnegative(),
    objectsEdited: z.number().int().nonnegative(),
    objectsDeleted: z.number().int().nonnegative(),
    linksAdded: z.number().int().nonnegative(),
    linksRemoved: z.number().int().nonnegative(),
    conflicts: z.number().int().nonnegative(),
  }),
  proposalSubmitted: z.boolean(),
  durationMs: z.number().int().nonnegative(),
  recordedAt: z.iso.datetime({ offset: true }),
  error: z.string().max(500).nullable(),
});
export type WorkflowStepTrialReceipt = z.output<typeof trialReceiptStoredSchema>;

export interface WorkflowStepTrialsOptions {
  driver?: WorkflowLlmDriver | AgentDriver;
  modelEgress?: ModelEgressGateway;
  sandbox?: boolean;
}

/**
 * Governed Evolve offline trial runner for cognitive Workflow steps (`trial_workflow_step`).
 *
 * Executes a candidate or saved workflow cognitive step against an isolated temporary Scenario
 * (always discarded before returning; never mutates live Ontology state), traverses Foundry's
 * unified fail-closed `ModelEgress` boundary with `route: 'trial_workflow_step'`, and persists
 * an immutable trial receipt (including `ledgerEntryId` and `budgetReservationId`) in
 * `scenario_evaluation_runs` alongside `execution_trace` readback.
 */
export class WorkflowStepTrials {
  private readonly scenarios: Scenarios;
  private readonly modelEgress: ModelEgressGateway;
  private readonly driver?: WorkflowLlmDriver | AgentDriver;
  private readonly sandbox: boolean;

  constructor(
    private readonly db: Database,
    private readonly actions: Actions,
    private readonly functions: Functions,
    options: WorkflowStepTrialsOptions = {},
  ) {
    this.scenarios = new Scenarios(db);
    this.driver = options.driver;
    this.sandbox = options.sandbox === true;
    this.modelEgress = options.modelEgress ?? configuredModelEgress(db, { resilience: functions.providerResilience });
  }

  async trialStep(
    access: Access,
    model: PublishedOntology,
    raw: unknown,
    outerSignal?: AbortSignal,
  ): Promise<WorkflowStepTrialReceipt> {
    if (model.scenario) throw new Conflict('Select the live Ontology publication for a workflow step trial');
    requireScope(access.principal, 'ontology:read');
    requireScope(access.principal, 'ontology:write');
    const owner = access.principal.owner;
    access.requireWriteScope(owner);
    access.require(model.document.id, 'edit_definition', model.document.id);

    const input = trialWorkflowStepSchema.parse(raw);
    if (input.classification) access.requireDataClassification(input.classification);
    const snapshot = await this.db.withOwner(access.actorOwner, () =>
      readWorkflowRevision(this.db, { id: input.workflowId, owner, ontology: model.document.id }, input.revision),
    );
    if (!snapshot) throw new NotFound('Workflow revision is unavailable for trial');
    const rawProposal = (snapshot.body as { proposal?: unknown } | null)?.proposal;
    const parsedProposal = cognitiveStepSchema.safeParse(rawProposal);
    if (!parsedProposal.success) {
      throw new Conflict('Selected Workflow revision has no cognitive proposal step to trial');
    }
    const baseProposal = parsedProposal.data;
    const effectiveLlm: WorkflowLlm | undefined = input.llmOverride ?? baseProposal.llm;
    const effectiveProposal = effectiveLlm ? { ...baseProposal, llm: effectiveLlm } : baseProposal;

    authorizeCognitive(access, model, effectiveProposal);

    let configured: {
      driver: WorkflowLlmDriver & { runConfigured: NonNullable<WorkflowLlmDriver['runConfigured']> };
      configuration: WorkflowLlmDriverConfiguration;
      configurationDigest: string;
    } | undefined;
    if (effectiveLlm) {
      const installed = await admitWorkflowLlm(
        this.db,
        model,
        access,
        effectiveLlm,
        this.driver as WorkflowLlmDriver | undefined,
        undefined,
        input.object.type,
        undefined,
        input.classification,
      );
      configured = {
        driver: installed,
        configuration: Object.freeze({
          ...effectiveLlm,
          model: Object.freeze(effectiveLlm.model),
          workflow: Object.freeze({ id: input.workflowId, revision: input.revision, step: effectiveProposal.name }),
        }),
        configurationDigest: digest(effectiveLlm),
      };
    } else if (!this.driver) {
      throw new Conflict('Workflow step trial requires an installed AgentDriver');
    }

    const effectiveModelName = configured?.configuration.model.name ?? this.driver!.model;
    const effectiveProvider = configured?.configuration.model.provider ?? this.driver!.provider ?? 'local-runtime';
    const staticRequiredClassification = workflowLlmClassification(model, input.object.type);
    const currentRequiredClassification = () =>
      combineClassification(staticRequiredClassification, access.exportedClassification());
    const egress = new ModelEgress(this.db, access, effectiveModelName, effectiveProvider, this.modelEgress);
    const initialDecision = await egress.decide(currentRequiredClassification(), Boolean(configured));
    if (!initialDecision.allowed) throw new ModelEgressDenied(initialDecision.deniedBy);

    const objects = new Objects(this.db, model, access);
    const targetObject = await objects.read(input.object);
    const postReadDecision = await egress.decide(currentRequiredClassification(), Boolean(configured));
    if (!postReadDecision.allowed || !await access.canDisclose(access.dataRequirements())) throw new ModelEgressDenied(postReadDecision.deniedBy);

    const measured = await access.measureEgress(async () => buildCognitivePromptCatalogue(model, access,
      this.sandbox, { ...effectiveProposal, object: input.object }), postReadDecision.clearance);
    const visibleCatalogue = measured.result;
    const catalogueDecision = await egress.decide(combineClassification(currentRequiredClassification(), measured.classification), Boolean(configured));
    if (!catalogueDecision.allowed || !await access.canDisclose(measured.requirements)) throw new ModelEgressDenied(catalogueDecision.deniedBy);

    const trialId = randomUUID();
    const attempt = randomUUID();
    const session = await this.scenarios.openSession(access, 120);
    const trialScenario = await this.scenarios.create(access, model, {
      requestId: `trial-workflow-step:${trialId}`,
      name: `trial:${effectiveProposal.name}`,
      kind: 'temporary',
      sessionId: session.id,
    });

    const stopped = new AbortController();
    const signal = outerSignal
      ? AbortSignal.any([outerSignal, stopped.signal, AbortSignal.timeout(60_000)])
      : AbortSignal.any([stopped.signal, AbortSignal.timeout(60_000)]);

    const started = performance.now();
    let egressSession: ModelEgressSession | undefined;
    let driverUsage: ModelUsageReport | undefined;
    let execution: Promise<void> = Promise.resolve();
    let toolCalls = 0;
    let closing = false;
    let proposalSubmitted = false;
    let complete!: (result: unknown) => void;
    let reject!: (error: unknown) => void;
    const completed = new Promise<unknown>((yes, no) => { complete = yes; reject = no; });

    const prompt = [
      ontologyPathInstruction,
      'Use only the assigned Scenario and listed Ontology tools. Stage edits in order, read the resulting view, then call submit_workflow_proposal.',
      'Use the provided object reference. Include scenarioId in every Action and Function tool call. The proposal is submitted for independent review.',
      JSON.stringify({
        trialId,
        workflowId: input.workflowId,
        workflowRevision: input.revision,
        release: model.release,
        projection: model.projection,
        scenarioId: trialScenario.id,
        object: input.object,
        revision: targetObject.revision,
        goal: effectiveProposal.goal,
        ontology: visibleCatalogue,
      }),
    ].join('\n');

    const anchor = {
      owner,
      release: model.release,
      projection: model.projection,
      scenarioId: trialScenario.id,
      requestId: `trial-workflow-step:${trialId}`,
      externalRunId: trialId,
    };

    const view = async (scenarioId?: string) => {
      if (scenarioId !== trialScenario.id) throw new Conflict('Workflow trial tools require the assigned Scenario');
      return this.scenarios.view(access, model, trialScenario.id);
    };

    const tools = new Map<string, AgentTool>();
    const registerTool = <S extends z.ZodType>(
      name: string,
      description: string,
      schema: S,
      run: (parsed: z.output<S>) => Promise<unknown>,
    ) => {
      tools.set(name, {
        description,
        schema,
        invoke: async rawInput => {
          signal.throwIfAborted();
          if (closing) throw new Error('The workflow trial response has already been selected');
          if (++toolCalls > effectiveProposal.maxToolCalls) {
            throw new Conflict('Workflow trial tool budget exhausted');
          }
          const parsed = schema.parse(rawInput);
          const check = await egress.decide(currentRequiredClassification(), Boolean(configured));
          if (!check.allowed) throw new ModelEgressDenied(check.deniedBy);
          try {
            const toolResult = await runWithoutComputeBridge(() => run(parsed));
            const postToolCheck = await egress.decide(currentRequiredClassification(), Boolean(configured));
            if (!postToolCheck.allowed || !await access.canDisclose(access.dataRequirements())) {
              throw new ModelEgressDenied(postToolCheck.deniedBy);
            }
            return toolResult;
          } catch (error) {
            if (error instanceof ProviderBudgetExceeded || error instanceof BudgetExceededError || error instanceof RateLimitedError) {
              closing = true;
              reject(error);
            }
            throw error;
          }
        },
      });
    };

    registerTool(
      'evaluate_function',
      'Evaluate a published read or computation Function inside the isolated trial Scenario.',
      functionCallSchema,
      async ({ function: fnName, input: fnInput, scenarioId }) => {
        checkAgentCapability(model, this.sandbox, 'function', fnName);
        if (!visibleCatalogue.functions.some(fn => fn.apiName === fnName)) {
          throw new Conflict('Function is outside the workflow capability list');
        }
        const activeView = await view(scenarioId);
        return this.functions.invoke(activeView, fnName, fnInput, {
          principal: access.principal,
          objects: new Objects(this.db, activeView, access),
          signal,
          offlineTrial: true,
          compute: undefined,
        });
      },
    );

    registerTool(
      'apply_action',
      'Apply a published Action inside the isolated trial Scenario.',
      actionCallSchema,
      async call => {
        const selected = this.actions.resolve(access, model, call);
        checkAgentCapability(model, this.sandbox, 'action', selected.action);
        if (!visibleCatalogue.actions.some(action => action.apiName === selected.action)) {
          throw new Conflict('Action is outside the workflow capability list');
        }
        const activeView = await view(call.scenarioId);
        const reqId = digest(['trial-workflow-step', trialId, call.scenarioId, selected, toolCalls]);
        return this.actions.apply(access, activeView, selected.action, selected.input, reqId, undefined, undefined, signal);
      },
    );

    registerTool(
      'submit_workflow_proposal',
      'Validate the assigned trial Scenario and complete the trial.',
      z.strictObject({}),
      async () => {
        const activeView = await view(trialScenario.id);
        const { revision } = await this.scenarios.inspect(access, model, trialScenario.id);
        await validateCognitive(
          this.functions,
          {
            principal: access.principal,
            objects: new Objects(this.db, activeView, access),
            signal,
            offlineTrial: true,
            compute: undefined,
          },
          effectiveProposal.validation,
          input.object,
        );
        const current = await this.scenarios.inspect(access, model, trialScenario.id);
        if (current.conflicts || current.revision !== revision || (!current.objects.length && !current.links.length)) {
          throw new Conflict('Workflow trial proposal has no stable, conflict-free edits');
        }
        proposalSubmitted = true;
        closing = true;
        complete({ proposal: { scenarioId: trialScenario.id, revision } });
        return { completed: true };
      },
    );

    const authorizeSend = async () => {
      await access.refresh();
      const decision = await egress.decide(currentRequiredClassification(), Boolean(configured));
      if (!decision.allowed || !await access.canDisclose(access.dataRequirements())) {
        await appendTrace(this.db, anchor, {
          kind: 'egress',
          state: 'blocked',
          policyDigest: decision.policyDigest,
          code: decision.allowed ? 'access_revoked' : 'egress_policy_denied',
        }).catch(() => {});
        throw new ModelEgressDenied(decision.deniedBy);
      }
      signal.throwIfAborted();
      if (configured && closing) throw new ModelEgressDenied();
    };

    const estimatedInputTokens = estimateTokensFromText(prompt);
    const estimatedMaxOutputTokens = 4096;
    const budgetIdempotencyKey = input.requestId
      ? `foundry:trial_workflow_step:${owner}:${input.workflowId}:rev:${input.revision}:${input.requestId}`
      : `foundry:trial_workflow_step:${trialId}`;

    try {
      await authorizeSend();
      // Step 1 & 2: Local AiBudgetGate + synchronous fail-closed MDN-Agents ledger reservation BEFORE provider call!
      egressSession = await egress.begin({
        route: 'trial_workflow_step',
        provider: effectiveProvider,
        ontologyId: model.document.id,
        workflowId: input.workflowId,
        stepId: effectiveProposal.name,
        actorId: owner,
        agentId: 'eigos-evolve-trial:' + effectiveModelName,
        sessionId: null,
        runId: trialId,
        idempotencyKey: budgetIdempotencyKey,
        estimate: {
          input_tokens: estimatedInputTokens,
          max_output_tokens: estimatedMaxOutputTokens,
          estimated_cost_microusd: estimateCostMicrousd(estimatedInputTokens, estimatedMaxOutputTokens),
        },
        operation: effectiveProposal.name,
        signal,
      });
      // Step 2b: Pre-send dispatch fence (fail-closed BEFORE driver invocation -> releases as unsent on error).
      await egressSession.markDispatching(signal);

      if (configured) {
        await appendTrace(this.db, anchor, {
          kind: 'workflow-model',
          attempt,
          workflow: configured.configuration.workflow,
          configurationDigest: configured.configurationDigest,
          effectiveModel: configured.configuration.model,
          ...(egressSession.reservation?.reservation_id ? { budgetReservationId: egressSession.reservation.reservation_id } : {}),
        });
      }
      await appendTrace(this.db, anchor, { kind: 'model', state: 'started', model: effectiveModelName, attempt });

      execution = Promise.resolve().then(async () => {
        if (configured) {
          try {
            const report = await configured.driver.runConfigured(prompt, tools, signal, configured.configuration, authorizeSend);
            const normalized = toModelUsageReport(report);
            if (normalized) driverUsage = normalized;
          } catch (error) {
            if (
              error instanceof ProviderBudgetExceeded
              || error instanceof ModelEgressDenied
              || error instanceof BudgetExceededError
              || error instanceof RateLimitedError
              || error instanceof OutcomeUnknownError
              || error instanceof ServiceUnavailable
              || error instanceof TimeoutError
            ) throw error;
            signal.throwIfAborted();
            const status = extractErrorHttpStatus(error);
            throw Object.assign(new Error('Configured Workflow trial model session failed', { cause: error }), {
              ...(status !== undefined ? { status } : {}),
            });
          }
          return;
        }
        const report = await this.driver!.run(prompt, tools, signal);
        const normalized = toModelUsageReport(report);
        if (normalized) driverUsage = normalized;
      });

      await Promise.race([
        completed,
        execution.then(() => {
          throw new Error('Workflow trial ended without calling submit_workflow_proposal');
        }),
      ]);
      // Allow the driver a brief grace window to return its final ModelUsageReport before aborting.
      let usageGraceTimer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        execution.catch(() => {}),
        new Promise<void>(resolve => {
          usageGraceTimer = setTimeout(resolve, 250);
          usageGraceTimer.unref?.();
        }),
      ]);
      if (usageGraceTimer) clearTimeout(usageGraceTimer);
      stopped.abort();
      await execution.catch(() => {});

      const diff = await this.scenarios.inspect(access, model, trialScenario.id);
      const actualInputTokens = driverUsage?.inputTokens ?? estimatedInputTokens;
      const actualOutputTokens = driverUsage?.outputTokens ?? Math.max(1, estimateTokensFromText(JSON.stringify(diff)));
      const actualCostMicrousd = driverUsage?.actualCostMicrousd ?? estimateCostMicrousd(actualInputTokens, actualOutputTokens);

      const settlement = await egressSession.succeed({
        input_tokens: actualInputTokens,
        output_tokens: actualOutputTokens,
        actual_cost_microusd: actualCostMicrousd,
        providerRequestId: driverUsage?.providerRequestId ?? null,
      });

      const durationMs = Math.max(0, Math.round(performance.now() - started));
      await appendTrace(this.db, anchor, {
        kind: 'model',
        state: 'completed',
        model: effectiveModelName,
        attempt,
        durationMs,
        ...(settlement.ledgerEntryId ? { ledgerEntryId: settlement.ledgerEntryId } : {}),
        ...(settlement.reservationId ? { budgetReservationId: settlement.reservationId } : {}),
      });
      if (settlement.ledgerEntryId) {
        await appendTrace(this.db, anchor, {
          kind: 'model-egress',
          route: 'trial_workflow_step',
          provider: effectiveProvider,
          model: effectiveModelName,
          outcome: 'succeeded',
          ...(settlement.reservationId ? { budgetReservationId: settlement.reservationId } : {}),
          idempotencyKey: egressSession.idempotencyKey,
          ...(settlement.ledgerStatus ? { ledgerStatus: settlement.ledgerStatus } : {}),
          ledgerEntryId: settlement.ledgerEntryId,
          inputTokens: actualInputTokens,
          outputTokens: actualOutputTokens,
          actualCostMicrousd,
        });
      }

      const conflictCount =
        diff.objects.filter(item => item.conflict).length
        + diff.links.filter(item => item.conflict).length;

      const receipt: WorkflowStepTrialReceipt = trialReceiptStoredSchema.parse({
        kind: EVOLVE_WORKFLOW_STEP_TRIAL_KIND,
        ...(input.classification && { classification: currentRequiredClassification() }),
        trialId,
        workflowId: input.workflowId,
        workflowRevision: input.revision,
        step: effectiveProposal.name,
        release: model.release,
        object: input.object,
        status: 'completed',
        effectiveModel: { provider: effectiveProvider, name: effectiveModelName },
        configurationDigest: configured?.configurationDigest ?? null,
        budgetReservationId: settlement.reservationId,
        ledgerEntryId: settlement.ledgerEntryId,
        usage: {
          inputTokens: actualInputTokens,
          outputTokens: actualOutputTokens,
          actualCostMicrousd,
        },
        changes: {
          objectsCreated: diff.objects.filter(item => !item.before).length,
          objectsEdited: diff.objects.filter(item => item.before && item.after).length,
          objectsDeleted: diff.objects.filter(item => !item.after).length,
          linksAdded: diff.links.filter(item => !item.removed).length,
          linksRemoved: diff.links.filter(item => item.removed).length,
          conflicts: conflictCount,
        },
        proposalSubmitted,
        durationMs,
        recordedAt: new Date().toISOString(),
        error: null,
      });

      if (receipt.classification) {
        await access.refresh();
        access.requireDataClassification(receipt.classification);
      }
      if (input.persistReceipt) {
        await this.db.withOwner(access.actorOwner, () =>
          this.db.query(
            `INSERT INTO ${this.db.schema}.scenario_evaluation_runs
              (id, owner, ontology, suite_id, suite_revision, release, result, created_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, clock_timestamp())`,
            [trialId, owner, model.document.id, input.workflowId, input.revision, model.release, JSON.stringify(receipt)],
          ),
        );
      }

      return receipt;
    } catch (error) {
      stopped.abort();
      await execution.catch(() => {});
      let thrownError: unknown = error;
      if (error instanceof OutcomeUnknownError) {
        if (egressSession?.ledgerActive || error.reservationId) {
          await appendTrace(this.db, anchor, {
            kind: 'model-egress',
            route: 'trial_workflow_step',
            provider: effectiveProvider,
            model: effectiveModelName,
            outcome: 'outcome_unknown',
            budgetReservationId: error.reservationId,
            idempotencyKey: error.idempotencyKey,
            ledgerStatus: (error.ledgerStatus as BudgetReservationStatus | undefined) ?? 'dispatched',
            reconcilePending: error.code === 'BUDGET_RECONCILE_PENDING',
          }).catch(() => {});
        }
        await appendTrace(this.db, anchor, {
          kind: 'model',
          state: 'failed',
          model: effectiveModelName,
          attempt,
          durationMs: Math.max(0, Math.round(performance.now() - started)),
          budgetReservationId: error.reservationId,
        }).catch(() => {});
      } else if (egressSession) {
        const settlement = await egressSession.fail(error, {
          canceled: Boolean(outerSignal?.aborted),
          callerSignal: outerSignal,
          httpStatus: extractErrorHttpStatus(error),
          recordProviderError: !(
            error instanceof ModelEgressDenied
            || error instanceof ProviderBudgetExceeded
            || error instanceof BudgetExceededError
            || error instanceof RateLimitedError
          ),
        }).catch(() => undefined);
        if (egressSession.ledgerActive && settlement) {
          await appendTrace(this.db, anchor, {
            kind: 'model-egress',
            route: 'trial_workflow_step',
            provider: effectiveProvider,
            model: effectiveModelName,
            outcome: settlement.outcome,
            ...(settlement.reservationId ? { budgetReservationId: settlement.reservationId } : {}),
            idempotencyKey: egressSession.idempotencyKey,
            ...(settlement.ledgerStatus ? { ledgerStatus: settlement.ledgerStatus } : {}),
            ...(settlement.reconcilePending ? { reconcilePending: true } : {}),
            ...(settlement.ledgerEntryId ? { ledgerEntryId: settlement.ledgerEntryId } : {}),
          }).catch(() => {});
          if (settlement.unknownError) {
            thrownError = settlement.unknownError;
          }
        }
        await appendTrace(this.db, anchor, {
          kind: 'model',
          state: thrownError instanceof OutcomeUnknownError ? 'failed' : (outerSignal?.aborted ? 'canceled' : 'failed'),
          model: effectiveModelName,
          attempt,
          durationMs: Math.max(0, Math.round(performance.now() - started)),
          ...(settlement?.ledgerEntryId ? { ledgerEntryId: settlement.ledgerEntryId } : {}),
          ...(settlement?.reservationId ? { budgetReservationId: settlement.reservationId } : {}),
        }).catch(() => {});
      }
      throw thrownError;
    } finally {
      stopped.abort();
      await execution.catch(() => {});
      await egressSession?.release();
      // Always clean up the temporary Scenario so offline trials never leave residual drafts or mutate live Ontology state.
      await this.scenarios.closeSession(access, session.id).catch(() => {});
    }
  }

  /** Reads back a persisted immutable Evolve workflow-step trial receipt by `trialId`. */
  async getReceipt(access: Access, model: PublishedOntology, raw: unknown): Promise<WorkflowStepTrialReceipt> {
    requireScope(access.principal, 'ontology:read');
    const owner = access.principal.owner;
    access.require(model.document.id, 'edit_definition', model.document.id);
    const { trialId } = getWorkflowStepTrialReceiptSchema.parse(raw);
    const row = await this.db.withOwner(access.actorOwner, async () =>
      (await this.db.query<{ result: unknown }>(
        `SELECT result FROM ${this.db.schema}.scenario_evaluation_runs
          WHERE id=$1 AND owner=$2 AND ontology=$3 AND result->>'kind'=$4`,
        [trialId, owner, model.document.id, EVOLVE_WORKFLOW_STEP_TRIAL_KIND],
      )).rows[0],
    );
    if (!row) throw new NotFound('Workflow step trial receipt not found');
    const receipt = trialReceiptStoredSchema.parse(row.result);
    if (receipt.classification) access.requireDataClassification(receipt.classification);
    return receipt;
  }
}
